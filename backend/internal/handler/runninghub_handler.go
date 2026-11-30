package handler

import (
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/payment"
	"github.com/Wei-Shaw/sub2api/internal/pkg/response"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
)

// RunningHubHandler bridges the RunningHub service and payment subsystem to the Gin router.
type RunningHubHandler struct {
	svc           *service.RunningHubService
	paymentSvc    *service.PaymentService
	paymentCfgSvc *service.PaymentConfigService

	webhookMu   sync.Mutex
	webhookHits map[string]*rhWebhookBucket
}

type rhWebhookBucket struct {
	windowStart time.Time
	count       int
}

func NewRunningHubHandler(svc *service.RunningHubService) *RunningHubHandler {
	return &RunningHubHandler{
		svc:         svc,
		webhookHits: make(map[string]*rhWebhookBucket),
	}
}

func (h *RunningHubHandler) Service() *service.RunningHubService {
	if h == nil {
		return nil
	}
	return h.svc
}

func (h *RunningHubHandler) SetPaymentDeps(paymentSvc *service.PaymentService, paymentCfgSvc *service.PaymentConfigService) {
	if h == nil {
		return
	}
	h.paymentSvc = paymentSvc
	h.paymentCfgSvc = paymentCfgSvc
}

func (h *RunningHubHandler) allowWebhookIP(ip string) bool {
	const maxPerMinute = 120
	now := time.Now()
	h.webhookMu.Lock()
	defer h.webhookMu.Unlock()
	if len(h.webhookHits) > 4096 {
		for k, v := range h.webhookHits {
			if now.Sub(v.windowStart) > time.Minute {
				delete(h.webhookHits, k)
			}
		}
	}
	b, ok := h.webhookHits[ip]
	if !ok || now.Sub(b.windowStart) > time.Minute {
		h.webhookHits[ip] = &rhWebhookBucket{windowStart: now, count: 1}
		return true
	}
	if b.count >= maxPerMinute {
		return false
	}
	b.count++
	return true
}

func sanitizeUserRHErrorMessage(raw string, fallback string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return fallback
	}
	lower := strings.ToLower(s)
	if strings.Contains(lower, "resource not found") || lower == "not found" {
		return "该 AI 应用暂不可用或已下架，请更换其他应用重试"
	}
	if strings.Contains(lower, "pool is currently busy") || strings.Contains(lower, "accounts are busy") || strings.Contains(lower, "no enabled runninghub account") {
		return "当前生成通道繁忙，请稍后重试"
	}
	if strings.Contains(lower, "access forbidden") {
		return "当前账号暂无权限使用该 AI 应用"
	}
	if strings.Contains(lower, "runninghub") {
		return fallback
	}
	return s
}

// rhError maps service errors to HTTP status + fixed machine-readable reason codes (§3.7).
func rhError(c *gin.Context, err error) {
	var ue *service.RunningHubUpstreamError
	switch {
	case errors.Is(err, service.ErrRunningHubNotFound):
		response.ErrorWithDetails(c, http.StatusNotFound, sanitizeUserRHErrorMessage(err.Error(), "该 AI 应用暂不可用或已下架"), "not_found", nil)
	case errors.Is(err, service.ErrRunningHubForbidden):
		response.ErrorWithDetails(c, http.StatusForbidden, sanitizeUserRHErrorMessage(err.Error(), "当前账号无权执行该操作"), "forbidden", nil)
	case errors.Is(err, service.ErrRunningHubInvalidInput):
		response.ErrorWithDetails(c, http.StatusBadRequest, sanitizeUserRHErrorMessage(err.Error(), "提交参数无效，请检查后重试"), "invalid_input", nil)
	case errors.Is(err, service.ErrRunningHubInsufficient):
		response.ErrorWithDetails(c, http.StatusPaymentRequired, "积分余额不足，请先购买积分", "insufficient_points", nil)
	case errors.Is(err, service.ErrRunningHubDailyLimit):
		response.ErrorWithDetails(c, http.StatusTooManyRequests, "已达到今日生成积分上限，请明日再试", "daily_limit", nil)
	case errors.Is(err, service.ErrRunningHubAppUnavailable):
		response.ErrorWithDetails(c, http.StatusServiceUnavailable, "该 AI 应用当前不可用", "app_unavailable", nil)
	case errors.Is(err, service.ErrRunningHubPoolBusy):
		response.ErrorWithDetails(c, http.StatusTooManyRequests, "当前生成通道繁忙，请稍后重试", "upstream_busy", nil)
	case errors.Is(err, service.ErrRunningHubSalePaused):
		response.ErrorWithDetails(c, http.StatusForbidden, "当前积分包暂时停售", "sale_paused", nil)
	case errors.Is(err, service.ErrRunningHubNoDB):
		response.ErrorWithDetails(c, http.StatusServiceUnavailable, "AI 应用服务暂不可用", "service_unavailable", nil)
	case errors.As(err, &ue):
		response.ErrorWithDetails(c, http.StatusBadGateway, sanitizeUserRHErrorMessage(err.Error(), "当前生成通道繁忙，请稍后重试"), "upstream_busy", nil)
	default:
		if response.ErrorFrom(c, err) {
			return
		}
		response.ErrorWithDetails(c, http.StatusBadRequest, sanitizeUserRHErrorMessage(err.Error(), "请求处理失败，请稍后重试"), "invalid_input", nil)
	}
}

func (h *RunningHubHandler) userID(c *gin.Context) (int64, bool) {
	sub, ok := middleware.GetAuthSubjectFromContext(c)
	if !ok || sub.UserID <= 0 {
		response.Unauthorized(c, "authentication required")
		return 0, false
	}
	return sub.UserID, true
}

func (h *RunningHubHandler) applyCallerRateAndGroup(c *gin.Context, req *service.RunningHubSubmitRequest) {
	if req == nil {
		return
	}
	if key, exists := middleware.GetAPIKeyFromContext(c); exists && key != nil && key.GroupID != nil {
		gid := *key.GroupID
		req.GroupID = &gid
		if key.User != nil {
			if rate, ok := key.User.GroupRates[gid]; ok && rate >= 0 {
				req.RateMultiplier = rate
				req.RateMultiplierPtr = &rate
			}
		}
	}
}

func pathID(c *gin.Context) (int64, bool) {
	id, err := strconv.ParseInt(c.Param("id"), 10, 64)
	if err != nil || id <= 0 {
		response.BadRequest(c, "invalid id")
		return 0, false
	}
	return id, true
}

// ── Credits & Point Packages / Orders (§3.7, §3.11) ───────────────────────────

func (h *RunningHubHandler) Credits(c *gin.Context) {
	uid, ok := h.userID(c)
	if !ok {
		return
	}
	v, err := h.svc.Credits(c.Request.Context(), uid)
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, v)
}

func (h *RunningHubHandler) ListCreditLedger(c *gin.Context) {
	uid, ok := h.userID(c)
	if !ok {
		return
	}
	page, pageSize := response.ParsePagination(c)
	offset := (page - 1) * pageSize
	items, total, err := h.svc.ListCreditLedger(c.Request.Context(), uid, pageSize, offset)
	if err != nil {
		rhError(c, err)
		return
	}
	response.Paginated(c, items, int64(total), page, pageSize)
}

func (h *RunningHubHandler) ListPointPackages(c *gin.Context) {
	if _, ok := h.userID(c); !ok {
		return
	}
	pkgs, err := h.svc.ListPointPackages(c.Request.Context(), true)
	if err != nil {
		rhError(c, err)
		return
	}
	var methods any = []any{}
	paymentEnabled := false
	if h.paymentCfgSvc != nil {
		if cfg, cerr := h.paymentCfgSvc.GetPaymentConfig(c.Request.Context()); cerr == nil && cfg != nil {
			paymentEnabled = cfg.Enabled
		}
		if lim, lerr := h.paymentCfgSvc.GetAvailableMethodLimits(c.Request.Context()); lerr == nil && lim != nil && lim.Methods != nil {
			methods = lim.Methods
		}
	}
	response.Success(c, gin.H{
		"packages":        pkgs,
		"payment_enabled": paymentEnabled,
		"payment_methods": methods,
	})
}

type rhCreatePointsOrderReq struct {
	PackageID   int64  `json:"package_id"`
	PaymentType string `json:"payment_type"`
	ReturnURL   string `json:"return_url,omitempty"`
	OpenID      string `json:"open_id,omitempty"`
	IsMobile    *bool  `json:"is_mobile,omitempty"`
}

func (h *RunningHubHandler) CreatePointsOrder(c *gin.Context) {
	uid, ok := h.userID(c)
	if !ok {
		return
	}
	if h.paymentSvc == nil {
		response.ErrorWithDetails(c, http.StatusServiceUnavailable, "支付服务暂未启用", "payment_unavailable", nil)
		return
	}
	var req rhCreatePointsOrderReq
	if err := c.ShouldBindJSON(&req); err != nil {
		response.BadRequest(c, err.Error())
		return
	}
	if req.PackageID <= 0 {
		response.BadRequest(c, "package_id is required")
		return
	}
	if strings.TrimSpace(req.PaymentType) == "" {
		req.PaymentType = payment.TypeAlipay
	}
	mobile := isMobile(c)
	if req.IsMobile != nil {
		mobile = *req.IsMobile
	}
	res, err := h.paymentSvc.CreateOrder(c.Request.Context(), service.CreateOrderRequest{
		UserID:          uid,
		PaymentType:     req.PaymentType,
		OpenID:          req.OpenID,
		ClientIP:        c.ClientIP(),
		IsMobile:        mobile,
		IsWeChatBrowser: isWeChatBrowser(c),
		SrcHost:         c.Request.Host,
		SrcURL:          c.Request.Referer(),
		ReturnURL:       req.ReturnURL,
		PaymentSource:   "client_ai_apps",
		OrderType:       payment.OrderTypeRHPoints,
		PlanID:          req.PackageID,
		Locale:          c.GetHeader("Accept-Language"),
	})
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, res)
}

func (h *RunningHubHandler) ListMyPointsOrders(c *gin.Context) {
	uid, ok := h.userID(c)
	if !ok {
		return
	}
	if h.paymentSvc == nil {
		response.Paginated(c, []any{}, 0, 1, 20)
		return
	}
	page, pageSize := response.ParsePagination(c)
	orders, total, err := h.paymentSvc.GetUserOrders(c.Request.Context(), uid, service.OrderListParams{
		Page:      page,
		PageSize:  pageSize,
		Status:    c.Query("status"),
		OrderType: c.Query("order_type"),
	})
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Paginated(c, sanitizePaymentOrdersForResponse(orders), int64(total), page, pageSize)
}

func (h *RunningHubHandler) GetPointsOrder(c *gin.Context) {
	uid, ok := h.userID(c)
	if !ok {
		return
	}
	if h.paymentSvc == nil {
		response.NotFound(c, "payment service unavailable")
		return
	}
	oid, ok := pathID(c)
	if !ok {
		return
	}
	order, err := h.paymentSvc.GetOrder(c.Request.Context(), oid, uid)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	if order.Status == service.OrderStatusPending && strings.TrimSpace(order.OutTradeNo) != "" {
		if verified, verr := h.paymentSvc.VerifyOrderByOutTradeNo(c.Request.Context(), order.OutTradeNo, uid); verr == nil && verified != nil {
			order = verified
		}
	}
	response.Success(c, sanitizePaymentOrderForResponse(order))
}

// ── Apps, Media, Estimate & Tasks (§3.7) ──────────────────────────────────────

func (h *RunningHubHandler) ListApps(c *gin.Context) {
	uid, ok := h.userID(c)
	if !ok {
		return
	}
	if strings.TrimSpace(c.Query("official")) == "1" {
		page, _ := strconv.Atoi(c.Query("page"))
		pageSize, _ := strconv.Atoi(c.Query("page_size"))
		catPage, err := h.svc.BrowseOfficialCatalog(c.Request.Context(), uid, service.RunningHubCatalogQuery{
			Category:    c.Query("category"),
			SubCategory: c.Query("sub_category"),
			Sort:        c.Query("sort"),
			Search:      c.Query("search"),
			Page:        page,
			PageSize:    pageSize,
			Refresh:     c.Query("refresh") == "1",
		})
		if err != nil {
			rhError(c, err)
			return
		}
		response.Success(c, catPage)
		return
	}
	apps, err := h.svc.ListUserApps(c.Request.Context(), uid)
	if err != nil {
		rhError(c, err)
		return
	}
	if cat := strings.TrimSpace(c.Query("category")); cat != "" && cat != "all" {
		filtered := make([]service.RunningHubUserApp, 0, len(apps))
		for _, a := range apps {
			if strings.EqualFold(a.Category, cat) || strings.EqualFold(a.SubCategory, cat) {
				filtered = append(filtered, a)
			}
		}
		apps = filtered
	}
	response.Success(c, apps)
}

func (h *RunningHubHandler) ListCategories(c *gin.Context) {
	if _, ok := h.userID(c); !ok {
		return
	}
	cats, err := h.svc.ListOfficialCategories(c.Request.Context(), c.Query("refresh") == "1")
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, cats)
}

func (h *RunningHubHandler) BrowseCatalog(c *gin.Context) {
	uid, ok := h.userID(c)
	if !ok {
		return
	}
	page, _ := strconv.Atoi(c.Query("page"))
	pageSize, _ := strconv.Atoi(c.Query("page_size"))
	catPage, err := h.svc.BrowseOfficialCatalog(c.Request.Context(), uid, service.RunningHubCatalogQuery{
		Category:    c.Query("category"),
		SubCategory: c.Query("sub_category"),
		Sort:        c.Query("sort"),
		Search:      c.Query("search"),
		Page:        page,
		PageSize:    pageSize,
		Refresh:     c.Query("refresh") == "1",
	})
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, catPage)
}

func (h *RunningHubHandler) GetApp(c *gin.Context) {
	uid, ok := h.userID(c)
	if !ok {
		return
	}
	app, err := h.svc.GetUserApp(c.Request.Context(), uid, c.Param("id"))
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, app)
}

// ListWorkflows preserves legacy GET /rh/v1/workflows compatibility.
func (h *RunningHubHandler) ListWorkflows(c *gin.Context) {
	h.ListApps(c)
}

func (h *RunningHubHandler) Estimate(c *gin.Context) {
	uid, ok := h.userID(c)
	if !ok {
		return
	}
	var req service.RunningHubSubmitRequest
	if c.Request.ContentLength != 0 {
		if err := c.ShouldBindJSON(&req); err != nil {
			response.ErrorWithDetails(c, http.StatusBadRequest, err.Error(), "invalid_input", nil)
			return
		}
	}
	h.applyCallerRateAndGroup(c, &req)
	est, err := h.svc.EstimateTask(c.Request.Context(), uid, c.Param("id"), req)
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, est)
}

func (h *RunningHubHandler) SubmitAppTask(c *gin.Context) {
	h.submitForAppParam(c, "id")
}

func (h *RunningHubHandler) Submit(c *gin.Context) {
	h.submitForAppParam(c, "app_id")
}

func (h *RunningHubHandler) submitForAppParam(c *gin.Context, paramName string) {
	uid, ok := h.userID(c)
	if !ok {
		return
	}
	var req service.RunningHubSubmitRequest
	if c.Request.ContentLength != 0 {
		if err := c.ShouldBindJSON(&req); err != nil {
			response.ErrorWithDetails(c, http.StatusBadRequest, err.Error(), "invalid_input", nil)
			return
		}
	}
	if hdrKey := strings.TrimSpace(c.GetHeader("Idempotency-Key")); hdrKey != "" && req.IdempotencyKey == "" {
		req.IdempotencyKey = hdrKey
	}
	h.applyCallerRateAndGroup(c, &req)
	appID := c.Param(paramName)
	t, err := h.svc.Submit(c.Request.Context(), uid, appID, req)
	if err != nil {
		rhError(c, err)
		return
	}
	response.Accepted(c, t)
}

func (h *RunningHubHandler) ListTasks(c *gin.Context) {
	uid, ok := h.userID(c)
	if !ok {
		return
	}
	limit, _ := strconv.Atoi(c.Query("limit"))
	v, err := h.svc.ListTasks(c.Request.Context(), uid, limit)
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, v)
}

func (h *RunningHubHandler) Query(c *gin.Context) {
	uid, ok := h.userID(c)
	if !ok {
		return
	}
	t, err := h.svc.Query(c.Request.Context(), uid, c.Param("id"))
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, t)
}

func (h *RunningHubHandler) Cancel(c *gin.Context) {
	uid, ok := h.userID(c)
	if !ok {
		return
	}
	t, err := h.svc.Cancel(c.Request.Context(), uid, c.Param("id"))
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, t)
}

// DownloadTaskOutput verifies task ownership and responds with 302 redirect to a short-lived
// presigned URL (or JSON when ?redirect=false is requested) (§3.6, §3.7).
func (h *RunningHubHandler) DownloadTaskOutput(c *gin.Context) {
	uid, ok := h.userID(c)
	if !ok {
		return
	}
	idx, err := strconv.Atoi(strings.TrimSpace(c.Param("n")))
	if err != nil || idx < 0 {
		response.BadRequest(c, "invalid output index")
		return
	}
	signedURL, err := h.svc.PresignTaskOutput(c.Request.Context(), uid, c.Param("id"), idx)
	if err != nil {
		rhError(c, err)
		return
	}
	if strings.EqualFold(strings.TrimSpace(c.Query("redirect")), "false") {
		response.Success(c, gin.H{"url": signedURL, "expires_in": 900})
		return
	}
	c.Redirect(http.StatusFound, signedURL)
}

// ServeSignedLocalOutput serves HMAC-signed local output files in dev/test when S3 is not configured.
func (h *RunningHubHandler) ServeSignedLocalOutput(c *gin.Context) {
	key := strings.TrimSpace(c.Query("key"))
	exp, err := strconv.ParseInt(strings.TrimSpace(c.Query("exp")), 10, 64)
	if err != nil {
		response.Forbidden(c, "invalid signature expiry")
		return
	}
	sig := strings.TrimSpace(c.Query("sig"))
	rc, ct, err := h.svc.OpenSignedLocalOutput(c.Request.Context(), key, exp, sig)
	if err != nil {
		rhError(c, err)
		return
	}
	defer rc.Close()
	c.Header("Content-Type", ct)
	c.Header("Cache-Control", "private, max-age=300")
	c.Status(http.StatusOK)
	_, _ = io.Copy(c.Writer, rc)
}

// Webhook receives RunningHub task callbacks without JWT, verifying the per-task secret and rate limit (§3.6, §3.9).
func (h *RunningHubHandler) Webhook(c *gin.Context) {
	if !h.allowWebhookIP(c.ClientIP()) {
		response.ErrorWithDetails(c, http.StatusTooManyRequests, "rate limit exceeded", "rate_limited", nil)
		return
	}
	secret := strings.TrimSpace(c.Query("s"))
	if secret == "" {
		secret = strings.TrimSpace(c.GetHeader("X-RunningHub-Secret"))
	}
	if err := h.svc.VerifyAndHandleWebhook(c.Request.Context(), c.Param("id"), secret); err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, gin.H{"ok": true})
}

func (h *RunningHubHandler) Upload(c *gin.Context) {
	uid, ok := h.userID(c)
	if !ok {
		return
	}
	h.stage(c, uid, false)
}

func (h *RunningHubHandler) stage(c *gin.Context, uid int64, public bool) {
	file, header, err := c.Request.FormFile("file")
	if err != nil {
		response.ErrorWithDetails(c, http.StatusBadRequest, "multipart field 'file' is required", "invalid_input", nil)
		return
	}
	defer file.Close()
	m, err := h.svc.StageMedia(c.Request.Context(), uid, public, file, header.Filename, header.Header.Get("Content-Type"))
	if err != nil {
		rhError(c, err)
		return
	}
	response.Created(c, m)
}
