package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/ent/paymentorder"
	"github.com/Wei-Shaw/sub2api/ent/user"
	"github.com/Wei-Shaw/sub2api/internal/payment"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/shopspring/decimal"
)

// Membership tiers: every subscription plan is one rung of a single ladder
// (Plus → Pro → Max). A user holds at most one active rung. Buying the rung
// they already hold or a lower one is refused; buying a higher one is an
// upgrade that charges the price difference, tops up the points difference,
// and keeps the current expiry, so the term ends up exactly as if the higher
// rung had been bought on day one.

const (
	MembershipModeNew     = "new"
	MembershipModeUpgrade = "upgrade"

	// Quote states for plans the user cannot buy.
	MembershipModeCurrent   = "current"
	MembershipModeDowngrade = "downgrade"

	snapMembershipMode         = "membership_mode"
	snapMembershipPlanPrice    = "membership_plan_price"
	snapMembershipPlanPoints   = "membership_plan_points"
	snapMembershipFromSubID    = "membership_from_subscription_id"
	snapMembershipFromGroupID  = "membership_from_group_id"
	snapMembershipFromPlanID   = "membership_from_plan_id"
	snapMembershipFromPlanName = "membership_from_plan_name"
	snapMembershipFromPrice    = "membership_from_price"
	snapMembershipFromPoints   = "membership_from_points"
	snapMembershipExpiresAt    = "membership_expires_at"
)

// MembershipQuote is what buying a plan means for one user right now.
type MembershipQuote struct {
	Mode   string
	Plan   *dbent.SubscriptionPlan
	Points float64 // full points of the target plan
	// PayPrice is in plan price units (same unit as plan.Price).
	PayPrice     float64
	GrantPoints  float64
	ValidityDays int

	From      *MembershipState
	ExpiresAt *time.Time // upgrade keeps the current term's expiry
}

// Purchasable reports whether an order may be created for this quote.
func (q *MembershipQuote) Purchasable() bool {
	return q != nil && (q.Mode == MembershipModeNew || q.Mode == MembershipModeUpgrade)
}

// MembershipState is the rung a user currently holds.
type MembershipState struct {
	Sub    *UserSubscription
	Plan   *dbent.SubscriptionPlan
	Price  float64
	Points float64
}

func (m *MembershipState) planName() string {
	if m == nil {
		return ""
	}
	if m.Plan != nil && strings.TrimSpace(m.Plan.Name) != "" {
		return strings.TrimSpace(m.Plan.Name)
	}
	if m.Sub != nil && m.Sub.Group != nil {
		return strings.TrimSpace(m.Sub.Group.Name)
	}
	return ""
}

func membershipRound2(v float64) float64 {
	return decimal.NewFromFloat(v).Round(2).InexactFloat64()
}

// currentMembership returns the highest active rung the user holds, or nil.
// ctx may carry a transaction; client must be the matching client.
func (s *PaymentService) currentMembership(ctx context.Context, client *dbent.Client, userID int64) (*MembershipState, error) {
	if s.subscriptionSvc == nil {
		return nil, errors.New("subscription service is unavailable")
	}
	if s.configService == nil {
		// No plan catalog wired (narrow test harnesses): no ladder to climb.
		return nil, nil
	}
	plans, err := s.configService.ListPlans(ctx)
	if err != nil {
		return nil, fmt.Errorf("list plans: %w", err)
	}
	groupPlans := make(map[int64][]*dbent.SubscriptionPlan)
	planByID := make(map[int64]*dbent.SubscriptionPlan)
	for _, p := range plans {
		groupPlans[p.GroupID] = append(groupPlans[p.GroupID], p)
		planByID[p.ID] = p
	}
	for _, ps := range groupPlans {
		sort.SliceStable(ps, func(i, j int) bool { return ps[i].Price < ps[j].Price })
	}
	subs, err := s.subscriptionSvc.userSubRepo.ListActiveByUserID(ctx, userID)
	if err != nil {
		return nil, fmt.Errorf("list active subscriptions: %w", err)
	}
	var best *MembershipState
	for i := range subs {
		sub := subs[i]
		candidates := groupPlans[sub.GroupID]
		if len(candidates) == 0 {
			continue
		}
		st := &MembershipState{Sub: &sub, Plan: candidates[0]}
		st.Price = candidates[0].Price
		st.Points = SubscriptionPlanIncludedPoints(candidates[0])
		last, qerr := client.PaymentOrder.Query().
			Where(
				paymentorder.UserIDEQ(userID),
				paymentorder.OrderTypeEQ(payment.OrderTypeSubscription),
				paymentorder.SubscriptionGroupIDEQ(sub.GroupID),
				paymentorder.StatusEQ(OrderStatusCompleted),
			).
			Order(dbent.Desc(paymentorder.FieldID)).
			First(ctx)
		if qerr != nil && !dbent.IsNotFound(qerr) {
			return nil, fmt.Errorf("lookup membership order: %w", qerr)
		}
		if last != nil {
			if last.PlanID != nil {
				if p := planByID[*last.PlanID]; p != nil {
					st.Plan = p
					st.Points = SubscriptionPlanIncludedPoints(p)
				}
			}
			st.Price = last.Amount
			if v := rhNumber(last.ProviderSnapshot[snapMembershipPlanPrice]); v != nil && *v > 0 {
				st.Price = *v
			}
			if v := rhNumber(last.ProviderSnapshot[snapMembershipPlanPoints]); v != nil && *v > 0 {
				st.Points = *v
			} else if v := rhNumber(last.ProviderSnapshot["rh_total_points"]); v != nil && *v > 0 {
				st.Points = *v
			}
		}
		if best == nil || st.Price > best.Price || (st.Price == best.Price && st.Points > best.Points) {
			best = st
		}
	}
	return best, nil
}

func quoteMembership(plan *dbent.SubscriptionPlan, cur *MembershipState) *MembershipQuote {
	q := &MembershipQuote{
		Plan:         plan,
		Points:       SubscriptionPlanIncludedPoints(plan),
		ValidityDays: psComputeValidityDays(plan.ValidityDays, plan.ValidityUnit),
		From:         cur,
	}
	if cur == nil {
		q.Mode = MembershipModeNew
		q.PayPrice = plan.Price
		q.GrantPoints = q.Points
		return q
	}
	if cur.Sub.GroupID == plan.GroupID {
		q.Mode = MembershipModeCurrent
		return q
	}
	diff := membershipRound2(plan.Price - cur.Price)
	if diff <= 0 {
		q.Mode = MembershipModeDowngrade
		return q
	}
	q.Mode = MembershipModeUpgrade
	q.PayPrice = diff
	q.GrantPoints = math.Max(0, rhRound6(q.Points-cur.Points))
	exp := cur.Sub.ExpiresAt
	q.ExpiresAt = &exp
	q.ValidityDays = int(math.Ceil(time.Until(exp).Hours() / 24))
	if q.ValidityDays < 1 {
		q.ValidityDays = 1
	}
	return q
}

// QuoteMembership prices buying plan for userID against their current rung.
func (s *PaymentService) QuoteMembership(ctx context.Context, userID int64, plan *dbent.SubscriptionPlan) (*MembershipQuote, error) {
	cur, err := s.currentMembership(ctx, s.entClient, userID)
	if err != nil {
		return nil, err
	}
	return quoteMembership(plan, cur), nil
}

// QuoteMemberships prices every plan for userID in one pass.
func (s *PaymentService) QuoteMemberships(ctx context.Context, userID int64, plans []*dbent.SubscriptionPlan) (map[int64]*MembershipQuote, error) {
	cur, err := s.currentMembership(ctx, s.entClient, userID)
	if err != nil {
		return nil, err
	}
	out := make(map[int64]*MembershipQuote, len(plans))
	for _, p := range plans {
		out[p.ID] = quoteMembership(p, cur)
	}
	return out, nil
}

func membershipQuoteError(q *MembershipQuote) error {
	switch q.Mode {
	case MembershipModeCurrent:
		return infraerrors.Conflict("MEMBERSHIP_ALREADY_ACTIVE", "你已开通「"+q.From.planName()+"」，有效期内无需重复购买").
			WithMetadata(map[string]string{"current_plan": q.From.planName()})
	case MembershipModeDowngrade:
		return infraerrors.Conflict("MEMBERSHIP_DOWNGRADE_UNSUPPORTED", "当前会员「"+q.From.planName()+"」高于所选方案，有效期内不支持降级").
			WithMetadata(map[string]string{"current_plan": q.From.planName()})
	}
	return nil
}

// applyMembershipQuoteToSnapshot records the quote on the order so that
// fulfillment can re-check it and grant exactly what was paid for.
func applyMembershipQuoteToSnapshot(snap map[string]any, q *MembershipQuote) {
	snap[snapMembershipMode] = q.Mode
	snap[snapMembershipPlanPrice] = q.Plan.Price
	snap[snapMembershipPlanPoints] = q.Points
	snap["rh_points"] = q.GrantPoints
	snap["rh_bonus_points"] = float64(0)
	snap["rh_total_points"] = q.GrantPoints
	snap["rh_validity_days"] = q.ValidityDays
	if q.Mode == MembershipModeUpgrade && q.From != nil {
		snap[snapMembershipFromSubID] = q.From.Sub.ID
		snap[snapMembershipFromGroupID] = q.From.Sub.GroupID
		if q.From.Plan != nil {
			snap[snapMembershipFromPlanID] = q.From.Plan.ID
		}
		snap[snapMembershipFromPlanName] = q.From.planName()
		snap[snapMembershipFromPrice] = q.From.Price
		snap[snapMembershipFromPoints] = q.From.Points
		snap[snapMembershipExpiresAt] = q.ExpiresAt.UTC().Format(time.RFC3339)
	}
}

func membershipOrderMode(o *dbent.PaymentOrder) string {
	if o == nil || o.ProviderSnapshot == nil {
		return MembershipModeNew
	}
	if m, ok := o.ProviderSnapshot[snapMembershipMode].(string); ok && m == MembershipModeUpgrade {
		return MembershipModeUpgrade
	}
	return MembershipModeNew
}

func snapshotInt64(snap map[string]any, key string) int64 {
	if snap == nil {
		return 0
	}
	switch v := snap[key].(type) {
	case float64:
		return int64(v)
	case int64:
		return v
	case int:
		return int64(v)
	case string:
		n, _ := strconv.ParseInt(v, 10, 64)
		return n
	}
	return 0
}

// cancelSupersededMembershipOrders closes the user's other pending
// subscription orders before a new one is quoted, so two open QR codes cannot
// both be paid against the same starting rung. An order the gateway reports
// as already paid is fulfilled by cancelCore instead of being cancelled.
func (s *PaymentService) cancelSupersededMembershipOrders(ctx context.Context, userID int64) {
	pending, err := s.entClient.PaymentOrder.Query().
		Where(
			paymentorder.UserIDEQ(userID),
			paymentorder.OrderTypeEQ(payment.OrderTypeSubscription),
			paymentorder.StatusEQ(OrderStatusPending),
		).
		All(ctx)
	if err != nil {
		slog.Warn("list pending membership orders", "userID", userID, "error", err)
		return
	}
	for _, o := range pending {
		if _, err := s.cancelCore(ctx, o, OrderStatusCancelled, "system", "superseded by a newer membership order"); err != nil {
			slog.Warn("cancel superseded membership order", "orderID", o.ID, "error", err)
		}
	}
}

// lockMembershipUser serializes membership fulfillment for one user so two
// paid orders cannot both start from the same rung.
func lockMembershipUser(ctx context.Context, txClient *dbent.Client, userID int64) error {
	_, err := txClient.User.Query().Where(user.IDEQ(userID)).ForUpdate().Only(ctx)
	// SQLite (unit-test harness only) has no row locks and serializes writers anyway.
	if err != nil && strings.Contains(err.Error(), "not supported in SQLite") {
		return nil
	}
	return err
}

// errMembershipChanged marks a paid order whose starting rung no longer
// matches; it is left FAILED for an administrator to refund.
func errMembershipChanged(detail string) error {
	return fmt.Errorf("会员状态已变化，订单未履约，需人工退款：%s", detail)
}

// checkNewMembershipPurchaseTx refuses to fulfill a fresh purchase while the
// user already holds a rung (a second QR code paid late, or a pre-upgrade-era
// pending order).
func (s *PaymentService) checkNewMembershipPurchaseTx(ctx context.Context, txClient *dbent.Client, o *dbent.PaymentOrder) error {
	if err := lockMembershipUser(ctx, txClient, o.UserID); err != nil {
		return fmt.Errorf("lock user for membership: %w", err)
	}
	cur, err := s.currentMembership(ctx, txClient, o.UserID)
	if err != nil {
		return err
	}
	if cur != nil {
		return errMembershipChanged("用户已持有「" + cur.planName() + "」")
	}
	return nil
}

// ensurePaymentSubscriptionUpgraded moves the user from the rung recorded on
// the order to the order's target group, keeping the current expiry.
// It returns the expiry of the upgraded term.
func (s *PaymentService) ensurePaymentSubscriptionUpgraded(ctx context.Context, o *dbent.PaymentOrder, groupID int64) (time.Time, error) {
	if s.subscriptionSvc == nil {
		return time.Time{}, errors.New("subscription service is unavailable")
	}
	tx, err := s.entClient.Tx(ctx)
	if err != nil {
		return time.Time{}, fmt.Errorf("begin subscription upgrade tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	txCtx := dbent.NewTxContext(ctx, tx)
	txClient := tx.Client()
	repo := s.subscriptionSvc.userSubRepo

	alreadyAssigned, err := hasPaymentSubscriptionAssignmentAudit(txCtx, txClient, o.ID)
	if err != nil {
		return time.Time{}, fmt.Errorf("check subscription assignment audit: %w", err)
	}
	if alreadyAssigned {
		_ = tx.Rollback()
		sub, gerr := repo.GetByUserIDAndGroupID(ctx, o.UserID, groupID)
		if gerr != nil {
			return time.Time{}, fmt.Errorf("load upgraded subscription: %w", gerr)
		}
		return sub.ExpiresAt, nil
	}

	if err := lockMembershipUser(txCtx, txClient, o.UserID); err != nil {
		return time.Time{}, fmt.Errorf("lock user for membership: %w", err)
	}
	fromSubID := snapshotInt64(o.ProviderSnapshot, snapMembershipFromSubID)
	cur, err := s.currentMembership(txCtx, txClient, o.UserID)
	if err != nil {
		return time.Time{}, err
	}
	if cur == nil || cur.Sub.ID != fromSubID {
		got := "无有效会员"
		if cur != nil {
			got = "当前为「" + cur.planName() + "」"
		}
		return time.Time{}, errMembershipChanged("升级起点订阅 " + strconv.FormatInt(fromSubID, 10) + " 已失效，" + got)
	}
	fromSub, err := repo.GetByIDForUpdate(txCtx, fromSubID)
	if err != nil {
		return time.Time{}, fmt.Errorf("lock upgrade source subscription: %w", err)
	}
	now := time.Now()
	expiresAt := fromSub.ExpiresAt
	if !expiresAt.After(now) {
		return time.Time{}, errMembershipChanged("升级起点订阅已到期")
	}
	note := paymentSubscriptionOrderNote(o.ID)

	existing, lookupErr := repo.GetByUserIDAndGroupID(txCtx, o.UserID, groupID)
	switch {
	case lookupErr == nil && existing != nil:
		renewed := renewedSubscriptionTerm(existing, note, now, expiresAt)
		if err := repo.Update(txCtx, renewed); err != nil {
			return time.Time{}, fmt.Errorf("activate upgraded subscription: %w", err)
		}
	case lookupErr != nil && !errors.Is(lookupErr, ErrSubscriptionNotFound):
		return time.Time{}, fmt.Errorf("check upgrade target subscription: %w", lookupErr)
	default:
		sub := &UserSubscription{
			UserID: o.UserID, GroupID: groupID,
			StartsAt: now, ExpiresAt: expiresAt,
			Status: SubscriptionStatusActive, AssignedAt: now,
			Notes: note, CreatedAt: now, UpdatedAt: now,
		}
		if err := repo.Create(txCtx, sub); err != nil {
			return time.Time{}, fmt.Errorf("create upgraded subscription: %w", err)
		}
	}

	// End the source term now; it is replaced, not stacked.
	if err := repo.ExtendExpiry(txCtx, fromSub.ID, now); err != nil {
		return time.Time{}, fmt.Errorf("close upgrade source subscription: %w", err)
	}
	if err := repo.UpdateStatus(txCtx, fromSub.ID, SubscriptionStatusExpired); err != nil {
		return time.Time{}, fmt.Errorf("expire upgrade source subscription: %w", err)
	}
	if err := repo.UpdateNotes(txCtx, fromSub.ID, appendSubscriptionNotes(fromSub.Notes, fmt.Sprintf("upgraded by payment order %d", o.ID))); err != nil {
		return time.Time{}, fmt.Errorf("note upgrade source subscription: %w", err)
	}

	detail := fmt.Sprintf(`{"groupID":%d,"mode":"upgrade","fromSubscriptionID":%d,"fromGroupID":%d,"expiresAt":%q}`,
		groupID, fromSub.ID, fromSub.GroupID, expiresAt.UTC().Format(time.RFC3339))
	if _, err := txClient.PaymentAuditLog.Create().
		SetOrderID(strconv.FormatInt(o.ID, 10)).
		SetAction("SUBSCRIPTION_ASSIGNED").
		SetDetail(detail).
		SetOperator("system").
		Save(txCtx); err != nil {
		return time.Time{}, fmt.Errorf("record subscription upgrade audit: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return time.Time{}, fmt.Errorf("commit subscription upgrade tx: %w", err)
	}
	for _, gid := range []int64{groupID, fromSub.GroupID} {
		if err := s.subscriptionSvc.invalidateSubscriptionCaches(o.UserID, gid); err != nil {
			return time.Time{}, fmt.Errorf("invalidate subscription cache after upgrade: %w", err)
		}
	}
	return expiresAt, nil
}
