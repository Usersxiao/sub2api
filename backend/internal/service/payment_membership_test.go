//go:build unit

package service

import (
	"testing"
	"time"

	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/stretchr/testify/require"
)

func membershipTestPlan(id, groupID int64, name string, price float64, points string) *dbent.SubscriptionPlan {
	return &dbent.SubscriptionPlan{
		ID: id, GroupID: groupID, Name: name, Price: price,
		ValidityDays: 30, ValidityUnit: "day",
		Features: `["每月立赠 ` + points + ` 全局创作积分（有效期 30 天）"]`,
	}
}

func TestQuoteMembershipLadder(t *testing.T) {
	plus := membershipTestPlan(1, 2, "Plus 创作版", 39, "3,500")
	pro := membershipTestPlan(2, 3, "Pro 专业版", 99, "10,000")
	max := membershipTestPlan(3, 4, "Max 旗舰版", 299, "35,000")
	exp := time.Now().Add(20 * 24 * time.Hour)
	holding := func(p *dbent.SubscriptionPlan, price, points float64) *MembershipState {
		return &MembershipState{Sub: &UserSubscription{ID: 77, GroupID: p.GroupID, ExpiresAt: exp}, Plan: p, Price: price, Points: points}
	}

	q := quoteMembership(pro, nil)
	require.Equal(t, MembershipModeNew, q.Mode)
	require.Equal(t, 99.0, q.PayPrice)
	require.Equal(t, 10000.0, q.GrantPoints)
	require.Equal(t, 30, q.ValidityDays)

	q = quoteMembership(plus, holding(plus, 39, 3500))
	require.Equal(t, MembershipModeCurrent, q.Mode)
	require.False(t, q.Purchasable())
	require.Error(t, membershipQuoteError(q))

	q = quoteMembership(plus, holding(pro, 99, 10000))
	require.Equal(t, MembershipModeDowngrade, q.Mode)
	require.False(t, q.Purchasable())

	q = quoteMembership(pro, holding(plus, 39, 3500))
	require.Equal(t, MembershipModeUpgrade, q.Mode)
	require.Equal(t, 60.0, q.PayPrice)
	require.Equal(t, 6500.0, q.GrantPoints)
	require.Equal(t, exp, *q.ExpiresAt)
	require.Equal(t, 20, q.ValidityDays)

	// Pro reached through an upgrade is valued at the full Pro price.
	q = quoteMembership(max, holding(pro, 99, 10000))
	require.Equal(t, 200.0, q.PayPrice)
	require.Equal(t, 25000.0, q.GrantPoints)
}

func TestQuoteMembershipRoundsCentPrices(t *testing.T) {
	plus := membershipTestPlan(1, 2, "Plus", 0.1, "3,500")
	pro := membershipTestPlan(2, 3, "Pro", 0.2, "10,000")
	max := membershipTestPlan(3, 4, "Max", 0.3, "35,000")
	cur := &MembershipState{Sub: &UserSubscription{ID: 1, GroupID: 3, ExpiresAt: time.Now().Add(time.Hour)}, Plan: pro, Price: 0.2, Points: 10000}
	q := quoteMembership(max, cur)
	require.Equal(t, 0.1, q.PayPrice)
	require.Equal(t, 1, q.ValidityDays)
	cur.Plan, cur.Sub.GroupID, cur.Price = plus, 2, 0.1
	require.Equal(t, 0.1, quoteMembership(pro, cur).PayPrice)
}

func TestApplyMembershipQuoteToSnapshotRecordsUpgradeSource(t *testing.T) {
	plus := membershipTestPlan(1, 2, "Plus 创作版", 39, "3,500")
	pro := membershipTestPlan(2, 3, "Pro 专业版", 99, "10,000")
	cur := &MembershipState{Sub: &UserSubscription{ID: 42, GroupID: 2, ExpiresAt: time.Now().Add(48 * time.Hour)}, Plan: plus, Price: 39, Points: 3500}
	snap := map[string]any{}
	applyMembershipQuoteToSnapshot(snap, quoteMembership(pro, cur))
	o := &dbent.PaymentOrder{ProviderSnapshot: snap}
	require.Equal(t, MembershipModeUpgrade, membershipOrderMode(o))
	require.Equal(t, int64(42), snapshotInt64(snap, snapMembershipFromSubID))
	require.Equal(t, 6500.0, PaymentOrderIncludedPoints(o))
	require.Equal(t, 99.0, snap[snapMembershipPlanPrice])
	require.Equal(t, MembershipModeNew, membershipOrderMode(&dbent.PaymentOrder{}))
}
