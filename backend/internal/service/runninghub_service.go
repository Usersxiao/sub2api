package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
)

const (
	RunningHubTierConsumer   = "consumer"
	RunningHubTierEnterprise = "enterprise"
)

var (
	ErrRunningHubNoDB           = errors.New("RunningHub requires a database")
	ErrRunningHubPoolBusy       = errors.New("all RunningHub accounts are busy, please retry later")
	ErrRunningHubInsufficient   = errors.New("insufficient RH credits")
	ErrRunningHubNotFound       = errors.New("not found")
	ErrRunningHubInvalidInput   = errors.New("invalid input")
	ErrRunningHubDailyLimit     = errors.New("daily points limit exceeded")
	ErrRunningHubAppUnavailable = errors.New("app unavailable")
	ErrRunningHubForbidden      = errors.New("forbidden")
	ErrRunningHubSalePaused     = errors.New("point package sale is paused")
)

// RunningHubAccount is the public/admin view of a pool entry (never exposes full API key).
type RunningHubAccount struct {
	ID                 int64      `json:"id"`
	Name               string     `json:"name"`
	Tier               string     `json:"tier"`
	APIKeyLast4        string     `json:"api_key_last4"`
	MaxConcurrency     int        `json:"max_concurrency"`
	Enabled            bool       `json:"enabled"`
	InFlight           int        `json:"in_flight"`
	UpstreamTaskCounts int        `json:"upstream_task_counts"`
	PointBalance       *float64   `json:"point_balance,omitempty"`
	PointCheckedAt     *time.Time `json:"point_checked_at,omitempty"`
	MemberPlan         string     `json:"member_plan,omitempty"`
	MemberExpiresAt    *time.Time `json:"member_expires_at,omitempty"`
	PausedReason       string     `json:"paused_reason,omitempty"`
	SevenDayPoints     float64    `json:"seven_day_points"`
}

type RunningHubSettings struct {
	ConsumerEnabled           bool    `json:"consumer_enabled"`
	EnterpriseEnabled         bool    `json:"enterprise_enabled"`
	YuanToCoin                float64 `json:"yuan_to_coin"`
	PointCostCNY              float64 `json:"point_cost_cny"`
	PointMarkup               float64 `json:"point_markup"`
	DailyPlatformLimit        float64 `json:"daily_platform_limit"`
	DefaultUserDailyLimit     float64 `json:"default_user_daily_limit"`
	LowAccountPointsThreshold float64 `json:"low_account_points_threshold"`
	FeatureEnabled            bool    `json:"feature_enabled"`
	FeatureGroupIDs           []int64 `json:"feature_group_ids"`
	WebhookBaseURL            string  `json:"webhook_base_url"`
	// Platform model calls billed in points: points = USD cost x ModelUSDToCNY x ModelPointsPerCNY.
	ModelPointsEnabled bool    `json:"model_points_enabled"`
	ModelPointsPerCNY  float64 `json:"model_points_per_cny"`
	ModelUSDToCNY      float64 `json:"model_usd_to_cny"`
}

func defaultRunningHubSettings() RunningHubSettings {
	return RunningHubSettings{
		ConsumerEnabled:           true,
		EnterpriseEnabled:         false,
		YuanToCoin:                1.0,
		PointCostCNY:              0.010,
		PointMarkup:               0.20,
		DailyPlatformLimit:        0,
		DefaultUserDailyLimit:     0,
		LowAccountPointsThreshold: 500,
		FeatureEnabled:            true,
		FeatureGroupIDs:           []int64{},
		WebhookBaseURL:            strings.TrimRight(strings.TrimSpace(os.Getenv("RUNNINGHUB_WEBHOOK_BASE_URL")), "/"),
		ModelPointsEnabled:        false,
		ModelPointsPerCNY:         defaultModelPointsPerCNY,
		ModelUSDToCNY:             defaultModelUSDToCNY,
	}
}

func (st RunningHubSettings) SuggestedPricePerPointCNY() float64 {
	cost := st.PointCostCNY
	if cost <= 0 {
		cost = 0.010
	}
	markup := st.PointMarkup
	if markup < 0 {
		markup = 0
	}
	return cost * (1.0 + markup)
}

// internal pool entry – includes the decrypted key in memory, never serialised to clients.
type rhAccountRow struct {
	RunningHubAccount
	APIKey string `json:"-"`
}

type rhMetricsCounters struct {
	submits           atomic.Int64
	code605           atomic.Int64
	code421           atomic.Int64
	webhooksReceived  atomic.Int64
	pollsSettled      atomic.Int64
	mirrorFailures    atomic.Int64
	externalOccupancy atomic.Int64
}

type RunningHubService struct {
	modelPointsRate modelPointsRateCache

	db         *sql.DB
	baseURL    string
	mediaDir   string
	httpClient *http.Client
	cipher     *rhCipher
	now        func() time.Time

	storageMu            sync.Mutex
	outputStorage        RunningHubOutputStorage
	cfg                  *config.Config
	publicBaseURL        string
	allowLoopbackOutputs bool
	moderationHook       RunningHubMediaModerationHook
	opsRepo              OpsRepository

	metrics  rhMetricsCounters
	wakeCh   chan struct{}
	stopOnce sync.Once
	stop     chan struct{}
}

func NewRunningHubService(db *sql.DB) *RunningHubService {
	base := strings.TrimRight(os.Getenv("RUNNINGHUB_BASE_URL"), "/")
	if base == "" {
		base = "https://www.runninghub.cn"
	}
	mediaDir := os.Getenv("RUNNINGHUB_MEDIA_DIR")
	if mediaDir == "" {
		dataDir := os.Getenv("DATA_DIR")
		if dataDir == "" {
			dataDir = "data"
		}
		mediaDir = filepath.Join(dataDir, "runninghub-media")
	}
	// RunningHub is a domestic service; bypass ambient HTTP_PROXY/HTTPS_PROXY by default
	// so proxy variables configured for foreign LLM providers do not break TLS to runninghub.cn.
	transport := &http.Transport{
		Proxy:                 nil,
		MaxIdleConns:          64,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   15 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	return &RunningHubService{
		db:            db,
		baseURL:       base,
		mediaDir:      mediaDir,
		httpClient:    &http.Client{Transport: transport, Timeout: 5 * time.Minute},
		cipher:        resolveDefaultRHCipher(db),
		publicBaseURL: strings.TrimRight(strings.TrimSpace(os.Getenv("RUNNINGHUB_PUBLIC_BASE_URL")), "/"),
		wakeCh:        make(chan struct{}, 1),
		stop:          make(chan struct{}),
	}
}

// SetConfig binds the runtime Config so output mirroring automatically reuses EditingTemplates.S3.
func (s *RunningHubService) SetConfig(cfg *config.Config) {
	if s == nil {
		return
	}
	s.storageMu.Lock()
	s.cfg = cfg
	s.outputStorage = nil
	s.storageMu.Unlock()
}

// SetOutputStorage overrides output storage explicitly (used by tests or custom deployments).
func (s *RunningHubService) SetOutputStorage(st RunningHubOutputStorage) {
	if s == nil {
		return
	}
	s.storageMu.Lock()
	s.outputStorage = st
	s.storageMu.Unlock()
}

// SetOpsRepository attaches OpsRepository for writing final task errors into ops_error_logs (§3.12).
func (s *RunningHubService) SetOpsRepository(repo OpsRepository) {
	if s != nil {
		s.opsRepo = repo
	}
}

// SetModerationHook attaches an optional content-moderation hook on media uploads (§3.9).
func (s *RunningHubService) SetModerationHook(fn RunningHubMediaModerationHook) {
	if s != nil {
		s.moderationHook = fn
	}
}

func (s *RunningHubService) ensureOutputStorage() RunningHubOutputStorage {
	s.storageMu.Lock()
	defer s.storageMu.Unlock()
	if s.outputStorage != nil {
		return s.outputStorage
	}
	var signKey []byte
	if s.cipher != nil {
		signKey = s.cipher.key[:]
	}
	st, err := ProvideRunningHubOutputStorage(s.cfg, filepath.Join(s.mediaDir, "mirrored"), signKey, s.publicBaseURL)
	if err != nil {
		st = NewLocalRunningHubOutputStorage(filepath.Join(s.mediaDir, "mirrored"), signKey, s.publicBaseURL)
	}
	s.outputStorage = st
	return st
}

// SetEncryptionKey replaces the 32-byte AES-256-GCM master key (used by config/tests).
func (s *RunningHubService) SetEncryptionKey(key []byte) error {
	c, err := newRHCipher(key)
	if err != nil {
		return err
	}
	s.cipher = c
	return nil
}

func (s *RunningHubService) nowUTC() time.Time {
	if s != nil && s.now != nil {
		return s.now().UTC()
	}
	return time.Now().UTC()
}

func (s *RunningHubService) notifyDispatcher() {
	if s == nil || s.wakeCh == nil {
		return
	}
	select {
	case s.wakeCh <- struct{}{}:
	default:
	}
}

// ProvideRunningHubService builds the service, migrates plaintext keys to encrypted
// storage, bootstraps env accounts, expires overdue lots and starts background workers.
func ProvideRunningHubService(db *sql.DB, cfg *config.Config, opsRepo OpsRepository, billingCache *BillingCacheService) *RunningHubService {
	s := NewRunningHubService(db)
	s.SetConfig(cfg)
	s.SetOpsRepository(opsRepo)
	if billingCache != nil {
		billingCache.SetModelPointsGate(s)
	}
	SetDefaultModelPointsGate(s)
	if db != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		_ = s.MigrateAccountKeys(ctx)
		s.bootstrapEnvAccounts(ctx)
		s.reconcileInFlight(ctx)
		_, _ = s.ExpireLots(ctx, s.nowUTC())
		cancel()
		go s.runSettler()
	}
	return s
}

func (s *RunningHubService) Stop() {
	s.stopOnce.Do(func() { close(s.stop) })
}

// Optional bootstrap via env: RUNNINGHUB_ACCOUNTS=name:tier:key[:concurrency],...
func (s *RunningHubService) bootstrapEnvAccounts(ctx context.Context) {
	for _, raw := range strings.Split(os.Getenv("RUNNINGHUB_ACCOUNTS"), ",") {
		p := strings.SplitN(strings.TrimSpace(raw), ":", 4)
		if len(p) < 3 || strings.TrimSpace(p[2]) == "" {
			continue
		}
		maxConc := 3
		if len(p) == 4 {
			if n, err := strconv.Atoi(p[3]); err == nil && n > 0 {
				maxConc = n
			}
		}
		key := strings.TrimSpace(p[2])
		enc, err := s.cipher.Encrypt(key)
		if err != nil {
			continue
		}
		_, _ = s.db.ExecContext(ctx,
			`INSERT INTO runninghub_accounts(name, tier, api_key, api_key_enc, api_key_last4, max_concurrency)
			 SELECT $1, $2, '', $3, $4, $5
			 WHERE NOT EXISTS (SELECT 1 FROM runninghub_accounts WHERE name = $1 AND tier = $2)`,
			strings.TrimSpace(p[0]), strings.TrimSpace(p[1]), enc, rhKeyLast4(key), maxConc)
	}
}

// reconcileInFlight rebuilds in_flight from unsettled dispatched tasks, fixing drift left by a crash.
func (s *RunningHubService) reconcileInFlight(ctx context.Context) {
	_, _ = s.db.ExecContext(ctx,
		`UPDATE runninghub_accounts a
		 SET in_flight = (SELECT COUNT(*) FROM runninghub_tasks t
		                  WHERE t.account_id = a.id AND t.settled_at IS NULL AND COALESCE(t.queue_state, 'dispatched') = 'dispatched')`)
}

// IsFeatureEnabledForUser evaluates runninghub_settings.feature_enabled and feature_group_ids
// to populate bootstrap.features.runninghub (§4.1, §8).
func (s *RunningHubService) IsFeatureEnabledForUser(ctx context.Context, userID int64) bool {
	if s == nil || s.db == nil {
		return false
	}
	st, err := s.GetSettings(ctx)
	if err != nil || !st.FeatureEnabled {
		return false
	}
	if len(st.FeatureGroupIDs) == 0 {
		return true
	}
	userGroups := s.userGroupIDs(ctx, userID)
	for _, allowed := range st.FeatureGroupIDs {
		for _, ug := range userGroups {
			if allowed == ug {
				return true
			}
		}
	}
	return false
}

func (s *RunningHubService) userGroupIDs(ctx context.Context, userID int64) []int64 {
	if s == nil || s.db == nil || userID <= 0 {
		return nil
	}
	seen := map[int64]struct{}{}
	var out []int64
	add := func(gid int64) {
		if gid <= 0 {
			return
		}
		if _, ok := seen[gid]; ok {
			return
		}
		seen[gid] = struct{}{}
		out = append(out, gid)
	}
	// Active user_subscriptions groups (if table exists in schema)
	if rows, err := s.db.QueryContext(ctx,
		`SELECT group_id FROM user_subscriptions WHERE user_id = $1 AND status = 'active' AND deleted_at IS NULL`, userID); err == nil {
		for rows.Next() {
			var gid int64
			if rows.Scan(&gid) == nil {
				add(gid)
			}
		}
		_ = rows.Close()
	}
	// Allowed groups on users (user_allowed_groups join table if present)
	if rows, err := s.db.QueryContext(ctx,
		`SELECT group_id FROM user_allowed_groups WHERE user_id = $1`, userID); err == nil {
		for rows.Next() {
			var gid int64
			if rows.Scan(&gid) == nil {
				add(gid)
			}
		}
		_ = rows.Close()
	}
	// API keys bound groups
	if rows, err := s.db.QueryContext(ctx,
		`SELECT DISTINCT group_id FROM api_keys WHERE user_id = $1 AND group_id IS NOT NULL AND deleted_at IS NULL`, userID); err == nil {
		for rows.Next() {
			var gid int64
			if rows.Scan(&gid) == nil {
				add(gid)
			}
		}
		_ = rows.Close()
	}
	return out
}

// ── Settings ──────────────────────────────────────────────────────────────────

func (s *RunningHubService) GetSettings(ctx context.Context) (RunningHubSettings, error) {
	st := defaultRunningHubSettings()
	if s.db == nil {
		return st, ErrRunningHubNoDB
	}
	var groupRaw []byte
	var webhookURL string
	err := s.db.QueryRowContext(ctx,
		`SELECT consumer_enabled, enterprise_enabled, yuan_to_coin,
		        COALESCE(point_cost_cny, 0.010), COALESCE(point_markup, 0.20),
		        COALESCE(daily_platform_limit, 0), COALESCE(default_user_daily_limit, 0),
		        COALESCE(low_account_points_threshold, 500),
		        COALESCE(feature_enabled, true), COALESCE(feature_group_ids, '[]'::jsonb),
		        COALESCE(webhook_base_url, ''),
		        COALESCE(model_points_enabled, false), COALESCE(model_points_per_cny, 80), COALESCE(model_usd_to_cny, 7.2)
		 FROM runninghub_settings WHERE id=1`).
		Scan(
			&st.ConsumerEnabled,
			&st.EnterpriseEnabled,
			&st.YuanToCoin,
			&st.PointCostCNY,
			&st.PointMarkup,
			&st.DailyPlatformLimit,
			&st.DefaultUserDailyLimit,
			&st.LowAccountPointsThreshold,
			&st.FeatureEnabled,
			&groupRaw,
			&webhookURL,
			&st.ModelPointsEnabled,
			&st.ModelPointsPerCNY,
			&st.ModelUSDToCNY,
		)
	if errors.Is(err, sql.ErrNoRows) {
		return st, nil
	}
	if err != nil {
		return st, err
	}
	if len(groupRaw) > 0 {
		_ = json.Unmarshal(groupRaw, &st.FeatureGroupIDs)
	}
	if st.FeatureGroupIDs == nil {
		st.FeatureGroupIDs = []int64{}
	}
	if strings.TrimSpace(webhookURL) != "" {
		st.WebhookBaseURL = strings.TrimRight(strings.TrimSpace(webhookURL), "/")
	}
	return st, nil
}

func (s *RunningHubService) UpdateSettings(ctx context.Context, st RunningHubSettings) (RunningHubSettings, error) {
	if s.db == nil {
		return st, ErrRunningHubNoDB
	}
	if st.YuanToCoin <= 0 {
		st.YuanToCoin = 1.0
	}
	if st.PointCostCNY <= 0 {
		st.PointCostCNY = 0.010
	}
	if st.PointMarkup < 0 {
		return st, errors.New("point_markup cannot be negative")
	}
	if st.LowAccountPointsThreshold <= 0 {
		st.LowAccountPointsThreshold = 500
	}
	if st.FeatureGroupIDs == nil {
		st.FeatureGroupIDs = []int64{}
	}
	if st.ModelPointsPerCNY <= 0 {
		st.ModelPointsPerCNY = defaultModelPointsPerCNY
	}
	if st.ModelUSDToCNY <= 0 {
		st.ModelUSDToCNY = defaultModelUSDToCNY
	}
	groupRaw, _ := json.Marshal(st.FeatureGroupIDs)
	st.WebhookBaseURL = strings.TrimRight(strings.TrimSpace(st.WebhookBaseURL), "/")
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO runninghub_settings(
		     id, consumer_enabled, enterprise_enabled, yuan_to_coin,
		     point_cost_cny, point_markup, daily_platform_limit, default_user_daily_limit,
		     low_account_points_threshold, feature_enabled, feature_group_ids, webhook_base_url,
		     model_points_enabled, model_points_per_cny, model_usd_to_cny, updated_at
		 )
		 VALUES (1, $1, $2, $3, $4, $5, $6, $7, $8, $9, $10::jsonb, $11, $12, $13, $14, NOW())
		 ON CONFLICT (id) DO UPDATE SET
		     consumer_enabled             = EXCLUDED.consumer_enabled,
		     enterprise_enabled           = EXCLUDED.enterprise_enabled,
		     yuan_to_coin                 = EXCLUDED.yuan_to_coin,
		     point_cost_cny               = EXCLUDED.point_cost_cny,
		     point_markup                 = EXCLUDED.point_markup,
		     daily_platform_limit         = EXCLUDED.daily_platform_limit,
		     default_user_daily_limit     = EXCLUDED.default_user_daily_limit,
		     low_account_points_threshold = EXCLUDED.low_account_points_threshold,
		     feature_enabled              = EXCLUDED.feature_enabled,
		     feature_group_ids            = EXCLUDED.feature_group_ids,
		     webhook_base_url             = EXCLUDED.webhook_base_url,
		     model_points_enabled         = EXCLUDED.model_points_enabled,
		     model_points_per_cny         = EXCLUDED.model_points_per_cny,
		     model_usd_to_cny             = EXCLUDED.model_usd_to_cny,
		     updated_at                   = NOW()`,
		st.ConsumerEnabled,
		st.EnterpriseEnabled,
		st.YuanToCoin,
		st.PointCostCNY,
		st.PointMarkup,
		st.DailyPlatformLimit,
		st.DefaultUserDailyLimit,
		st.LowAccountPointsThreshold,
		st.FeatureEnabled,
		string(groupRaw),
		st.WebhookBaseURL,
		st.ModelPointsEnabled,
		st.ModelPointsPerCNY,
		st.ModelUSDToCNY,
	)
	return st, err
}
