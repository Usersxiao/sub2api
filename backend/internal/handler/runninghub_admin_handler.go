package handler

import (
	"io"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/response"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
)

// ── Accounts & Renewals (§3.8) ────────────────────────────────────────────────

func (h *RunningHubHandler) AdminListAccounts(c *gin.Context) {
	v, err := h.svc.ListAccounts(c.Request.Context())
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, v)
}

func (h *RunningHubHandler) AdminAddAccount(c *gin.Context) {
	var req service.RunningHubAccountCreate
	if err := c.ShouldBindJSON(&req); err != nil {
		response.BadRequest(c, err.Error())
		return
	}
	id, err := h.svc.CreateAccount(c.Request.Context(), req)
	if err != nil {
		rhError(c, err)
		return
	}
	_ = h.svc.SyncAccountStatus(c.Request.Context(), id)
	response.Created(c, gin.H{"id": id})
}

func (h *RunningHubHandler) AdminUpdateAccount(c *gin.Context) {
	id, ok := pathID(c)
	if !ok {
		return
	}
	var req service.RunningHubAccountUpdate
	if err := c.ShouldBindJSON(&req); err != nil {
		response.BadRequest(c, err.Error())
		return
	}
	if err := h.svc.UpdateAccount(c.Request.Context(), id, req); err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, gin.H{"id": id})
}

func (h *RunningHubHandler) AdminDeleteAccount(c *gin.Context) {
	id, ok := pathID(c)
	if !ok {
		return
	}
	if err := h.svc.DeleteAccount(c.Request.Context(), id); err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, gin.H{"id": id})
}

func (h *RunningHubHandler) AdminSyncAccount(c *gin.Context) {
	id, ok := pathID(c)
	if !ok {
		return
	}
	if err := h.svc.SyncAccountStatus(c.Request.Context(), id); err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, gin.H{"id": id, "synced": true})
}

func (h *RunningHubHandler) AdminListAccountRenewals(c *gin.Context) {
	accID, _ := strconv.ParseInt(strings.TrimSpace(c.Query("account_id")), 10, 64)
	items, err := h.svc.ListAccountRenewals(c.Request.Context(), accID)
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, items)
}

func (h *RunningHubHandler) AdminAddAccountRenewal(c *gin.Context) {
	id, ok := pathID(c)
	if !ok {
		return
	}
	var req service.RunningHubAccountRenewal
	if err := c.ShouldBindJSON(&req); err != nil {
		response.BadRequest(c, err.Error())
		return
	}
	req.AccountID = id
	res, err := h.svc.AddAccountRenewal(c.Request.Context(), req)
	if err != nil {
		rhError(c, err)
		return
	}
	response.Created(c, res)
}

// ── Settings (§3.8, §3.11) ────────────────────────────────────────────────────

func (h *RunningHubHandler) AdminGetSettings(c *gin.Context) {
	v, err := h.svc.GetSettings(c.Request.Context())
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, v)
}

func (h *RunningHubHandler) AdminUpdateSettings(c *gin.Context) {
	var req service.RunningHubSettings
	if err := c.ShouldBindJSON(&req); err != nil {
		response.BadRequest(c, err.Error())
		return
	}
	v, err := h.svc.UpdateSettings(c.Request.Context(), req)
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, v)
}

// ── Workflows / AI Apps (§3.2, §3.8) ──────────────────────────────────────────

func (h *RunningHubHandler) AdminListWorkflows(c *gin.Context) {
	v, err := h.svc.ListWorkflows(c.Request.Context(), false)
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, v)
}

func (h *RunningHubHandler) AdminGetWorkflow(c *gin.Context) {
	id, ok := pathID(c)
	if !ok {
		return
	}
	v, err := h.svc.GetWorkflow(c.Request.Context(), id)
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, v)
}

func (h *RunningHubHandler) AdminCreateWorkflow(c *gin.Context) {
	var req service.RunningHubWorkflowCreate
	if err := c.ShouldBindJSON(&req); err != nil {
		response.BadRequest(c, err.Error())
		return
	}
	v, err := h.svc.CreateWorkflow(c.Request.Context(), req)
	if err != nil {
		rhError(c, err)
		return
	}
	response.Created(c, v)
}

func (h *RunningHubHandler) AdminUpdateWorkflow(c *gin.Context) {
	id, ok := pathID(c)
	if !ok {
		return
	}
	var req service.RunningHubWorkflowUpdate
	if err := c.ShouldBindJSON(&req); err != nil {
		response.BadRequest(c, err.Error())
		return
	}
	v, err := h.svc.UpdateWorkflow(c.Request.Context(), id, req)
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, v)
}

func (h *RunningHubHandler) AdminRefreshWorkflow(c *gin.Context) {
	id, ok := pathID(c)
	if !ok {
		return
	}
	v, err := h.svc.RefreshWorkflowNodes(c.Request.Context(), id)
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, v)
}

func (h *RunningHubHandler) AdminTestRunWorkflow(c *gin.Context) {
	id, ok := pathID(c)
	if !ok {
		return
	}
	var req service.RunningHubTestRunRequest
	if c.Request.ContentLength != 0 {
		if err := c.ShouldBindJSON(&req); err != nil {
			response.BadRequest(c, err.Error())
			return
		}
	}
	res, err := h.svc.TestRunWorkflow(c.Request.Context(), id, req)
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, res)
}

func (h *RunningHubHandler) AdminCheckWorkflowDrift(c *gin.Context) {
	broken, err := h.svc.CheckAllWorkflowsDrift(c.Request.Context())
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, gin.H{"broken_count": broken})
}

func (h *RunningHubHandler) AdminListOfficialCategories(c *gin.Context) {
	cats, err := h.svc.ListOfficialCategories(c.Request.Context(), c.Query("refresh") == "1")
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, cats)
}

func (h *RunningHubHandler) AdminSyncOfficialWorkflows(c *gin.Context) {
	var req service.RunningHubSyncOfficialRequest
	if c.Request.ContentLength != 0 {
		if err := c.ShouldBindJSON(&req); err != nil {
			response.BadRequest(c, err.Error())
			return
		}
	}
	res, err := h.svc.SyncOfficialWorkflows(c.Request.Context(), req)
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, res)
}

func (h *RunningHubHandler) AdminDeleteWorkflow(c *gin.Context) {
	id, ok := pathID(c)
	if !ok {
		return
	}
	if err := h.svc.DeleteWorkflow(c.Request.Context(), id); err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, gin.H{"id": id})
}

func (h *RunningHubHandler) AdminUploadMedia(c *gin.Context) {
	uid, ok := h.userID(c)
	if !ok {
		return
	}
	h.stage(c, uid, true)
}

// ── User Credits & Ledger (§3.8) ──────────────────────────────────────────────

func (h *RunningHubHandler) AdminGetUserCredits(c *gin.Context) {
	id, ok := pathID(c)
	if !ok {
		return
	}
	v, err := h.svc.Credits(c.Request.Context(), id)
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, v)
}

func (h *RunningHubHandler) AdminGrantRH(c *gin.Context) {
	id, ok := pathID(c)
	if !ok {
		return
	}
	var body struct {
		Amount       float64 `json:"amount"`
		ValidityDays int     `json:"validity_days"`
		Note         string  `json:"note"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		response.BadRequest(c, err.Error())
		return
	}
	days := body.ValidityDays
	if days <= 0 {
		days = service.RunningHubCreditValidityDays
	}
	note := strings.TrimSpace(body.Note)
	if note == "" {
		note = "管理员发放积分"
	}
	bal, lotID, err := h.svc.GrantRHLot(c.Request.Context(), id, "grant", "", "", body.Amount, days, note)
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, gin.H{"user_id": id, "rh_credits": bal, "lot_id": lotID})
}

func (h *RunningHubHandler) AdminAdjustUserCredits(c *gin.Context) {
	id, ok := pathID(c)
	if !ok {
		return
	}
	var body struct {
		Delta float64 `json:"delta"`
		Note  string  `json:"note"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		response.BadRequest(c, err.Error())
		return
	}
	bal, err := h.svc.AdjustUserCredits(c.Request.Context(), id, body.Delta, "", body.Note)
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, gin.H{"user_id": id, "rh_credits": bal})
}

func (h *RunningHubHandler) AdminListUserCreditLedger(c *gin.Context) {
	id, ok := pathID(c)
	if !ok {
		return
	}
	page, pageSize := response.ParsePagination(c)
	items, total, err := h.svc.ListCreditLedger(c.Request.Context(), id, pageSize, (page-1)*pageSize)
	if err != nil {
		rhError(c, err)
		return
	}
	response.Paginated(c, items, int64(total), page, pageSize)
}

// ── Point Packages (§3.8, §3.11) ──────────────────────────────────────────────

func (h *RunningHubHandler) AdminListPointPackages(c *gin.Context) {
	items, err := h.svc.ListPointPackages(c.Request.Context(), false)
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, items)
}

func (h *RunningHubHandler) AdminCreatePointPackage(c *gin.Context) {
	var req service.RunningHubPointPackageInput
	if err := c.ShouldBindJSON(&req); err != nil {
		response.BadRequest(c, err.Error())
		return
	}
	pkg, err := h.svc.CreatePointPackage(c.Request.Context(), req)
	if err != nil {
		rhError(c, err)
		return
	}
	response.Created(c, pkg)
}

func (h *RunningHubHandler) AdminUpdatePointPackage(c *gin.Context) {
	id, ok := pathID(c)
	if !ok {
		return
	}
	var req service.RunningHubPointPackageUpdate
	if err := c.ShouldBindJSON(&req); err != nil {
		response.BadRequest(c, err.Error())
		return
	}
	pkg, err := h.svc.UpdatePointPackage(c.Request.Context(), id, req)
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, pkg)
}

func (h *RunningHubHandler) AdminDeletePointPackage(c *gin.Context) {
	id, ok := pathID(c)
	if !ok {
		return
	}
	if err := h.svc.DeletePointPackage(c.Request.Context(), id); err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, gin.H{"id": id})
}

// ── Admin Tasks, Reports, Metrics, Alerts & Reconciliation (§3.8, §3.10) ──────

func (h *RunningHubHandler) AdminListTasks(c *gin.Context) {
	page, pageSize := response.ParsePagination(c)
	uid, _ := strconv.ParseInt(strings.TrimSpace(c.Query("user_id")), 10, 64)
	accID, _ := strconv.ParseInt(strings.TrimSpace(c.Query("account_id")), 10, 64)
	items, total, err := h.svc.AdminListTasks(c.Request.Context(), service.RunningHubAdminTaskFilter{
		UserID:    uid,
		AppID:     c.Query("app_id"),
		Status:    c.Query("status"),
		AccountID: accID,
		Page:      page,
		PageSize:  pageSize,
	})
	if err != nil {
		rhError(c, err)
		return
	}
	response.Paginated(c, items, total, page, pageSize)
}

func (h *RunningHubHandler) AdminRefundTask(c *gin.Context) {
	var body struct {
		Reason string `json:"reason"`
	}
	if c.Request.ContentLength != 0 {
		_ = c.ShouldBindJSON(&body)
	}
	bal, err := h.svc.AdminRefundTask(c.Request.Context(), c.Param("id"), body.Reason)
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, gin.H{"task_id": c.Param("id"), "rh_credits": bal})
}

func (h *RunningHubHandler) AdminGetMetrics(c *gin.Context) {
	m, err := h.svc.GetObservabilityMetrics(c.Request.Context())
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, m)
}

func (h *RunningHubHandler) AdminListAlerts(c *gin.Context) {
	alerts, err := h.svc.ListAlerts(c.Request.Context())
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, alerts)
}

func (h *RunningHubHandler) AdminGetReport(c *gin.Context) {
	days, _ := strconv.Atoi(strings.TrimSpace(c.Query("days")))
	rep, err := h.svc.GetBusinessReport(c.Request.Context(), days)
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, rep)
}

func (h *RunningHubHandler) AdminListReconciliations(c *gin.Context) {
	limit, _ := strconv.Atoi(strings.TrimSpace(c.Query("limit")))
	items, err := h.svc.ListReconciliations(c.Request.Context(), limit)
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, items)
}

func (h *RunningHubHandler) AdminRunReconciliation(c *gin.Context) {
	var body struct {
		Day string `json:"day"`
	}
	if c.Request.ContentLength != 0 {
		_ = c.ShouldBindJSON(&body)
	}
	day := time.Now().UTC()
	if strings.TrimSpace(body.Day) != "" {
		if parsed, err := time.Parse("2006-01-02", strings.TrimSpace(body.Day)); err == nil {
			day = parsed
		}
	}
	items, err := h.svc.RunDailyReconciliation(c.Request.Context(), day)
	if err != nil {
		rhError(c, err)
		return
	}
	response.Success(c, items)
}

// ── Media Preview Proxies ─────────────────────────────────────────────────────

func (h *RunningHubHandler) AdminGetMediaFile(c *gin.Context) {
	id := c.Param("id")
	if id == "" {
		response.BadRequest(c, "media id required")
		return
	}
	f, err := h.svc.GetMediaFile(c.Request.Context(), id)
	if err != nil {
		rhError(c, err)
		return
	}
	file, err := os.Open(f.StoragePath)
	if err != nil {
		rhError(c, err)
		return
	}
	defer file.Close()
	ct := f.ContentType
	if ct == "" {
		if detected := mime.TypeByExtension(filepath.Ext(f.FileName)); detected != "" {
			ct = detected
		} else {
			ct = "application/octet-stream"
		}
	}
	c.Header("Content-Type", ct)
	c.Header("Content-Disposition", `inline; filename="`+f.FileName+`"`)
	http.ServeContent(c.Writer, c.Request, f.FileName, time.Time{}, file)
}

func (h *RunningHubHandler) AdminProxyRHFile(c *gin.Context) {
	fileName := c.Query("fileName")
	if fileName == "" {
		response.BadRequest(c, "fileName required")
		return
	}
	resp, err := h.svc.ProxyRHFile(c.Request.Context(), fileName)
	if err != nil {
		rhError(c, err)
		return
	}
	defer resp.Body.Close()

	tmp, err := os.CreateTemp("", "rh-preview-*"+filepath.Ext(fileName))
	if err != nil {
		rhError(c, err)
		return
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	if _, err := io.Copy(tmp, resp.Body); err != nil {
		rhError(c, err)
		return
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		rhError(c, err)
		return
	}

	ct := resp.Header.Get("Content-Type")
	if ct == "" {
		ct = "application/octet-stream"
	}
	c.Header("Content-Type", ct)
	c.Header("Content-Disposition", "inline")
	http.ServeContent(c.Writer, c.Request, filepath.Base(fileName), time.Time{}, tmp)
}
