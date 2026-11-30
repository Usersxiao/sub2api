package routes

import (
	"github.com/Wei-Shaw/sub2api/internal/handler"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/gin-gonic/gin"
)

// RegisterRunningHubRoutes mounts all RunningHub user, webhook, and admin endpoints (§3.7, §3.8).
func RegisterRunningHubRoutes(
	v1 *gin.RouterGroup,
	h *handler.RunningHubHandler,
	jwtAuth middleware.JWTAuthMiddleware,
	adminAuth middleware.AdminAuthMiddleware,
) {
	if h == nil {
		return
	}

	// Public endpoints (no JWT): per-task secret-authenticated webhook & HMAC-signed local output fallback.
	v1.POST("/rh/webhook/:id", h.Webhook)
	v1.POST("/rh/v1/webhook/:id", h.Webhook)
	v1.GET("/rh/v1/outputs/signed", h.ServeSignedLocalOutput)

	// User-facing endpoints (JWT authenticated, §3.7).
	rh := v1.Group("/rh/v1", gin.HandlerFunc(jwtAuth))
	{
		rh.GET("/credits", h.Credits)
		rh.GET("/credits/ledger", h.ListCreditLedger)

		rh.GET("/points/packages", h.ListPointPackages)
		rh.POST("/points/orders", h.CreatePointsOrder)
		rh.GET("/points/orders", h.ListMyPointsOrders)
		rh.GET("/points/orders/:id", h.GetPointsOrder)

		rh.GET("/categories", h.ListCategories)
		rh.GET("/apps", h.ListApps)
		rh.GET("/apps/catalog", h.BrowseCatalog)
		rh.GET("/apps/:id", h.GetApp)
		rh.POST("/apps/:id/estimate", h.Estimate)
		rh.POST("/apps/:id/tasks", h.SubmitAppTask)

		// Legacy compatibility aliases
		rh.GET("/workflows", h.ListWorkflows)
		rh.POST("/workflows/:app_id", h.Submit)

		rh.POST("/media", h.Upload)

		rh.GET("/tasks", h.ListTasks)
		rh.GET("/tasks/:id", h.Query)
		rh.POST("/tasks/:id/cancel", h.Cancel)
		rh.GET("/tasks/:id/outputs/:n", h.DownloadTaskOutput)
	}

	// Admin endpoints (§3.8, §3.10).
	adminRH := v1.Group("/admin/runninghub", gin.HandlerFunc(adminAuth))
	{
		adminRH.GET("/settings", h.AdminGetSettings)
		adminRH.PUT("/settings", h.AdminUpdateSettings)

		adminRH.GET("/accounts", h.AdminListAccounts)
		adminRH.POST("/accounts", h.AdminAddAccount)
		adminRH.PATCH("/accounts/:id", h.AdminUpdateAccount)
		adminRH.PUT("/accounts/:id", h.AdminUpdateAccount)
		adminRH.DELETE("/accounts/:id", h.AdminDeleteAccount)
		adminRH.POST("/accounts/:id/sync", h.AdminSyncAccount)
		adminRH.GET("/accounts/renewals", h.AdminListAccountRenewals)
		adminRH.POST("/accounts/:id/renewals", h.AdminAddAccountRenewal)

		adminRH.GET("/categories", h.AdminListOfficialCategories)
		adminRH.GET("/workflows", h.AdminListWorkflows)
		adminRH.POST("/workflows", h.AdminCreateWorkflow)
		adminRH.POST("/workflows/sync-official", h.AdminSyncOfficialWorkflows)
		adminRH.POST("/workflows/check-drift", h.AdminCheckWorkflowDrift)
		adminRH.GET("/workflows/:id", h.AdminGetWorkflow)
		adminRH.PATCH("/workflows/:id", h.AdminUpdateWorkflow)
		adminRH.PUT("/workflows/:id", h.AdminUpdateWorkflow)
		adminRH.POST("/workflows/:id/refresh", h.AdminRefreshWorkflow)
		adminRH.POST("/workflows/:id/test-run", h.AdminTestRunWorkflow)
		adminRH.DELETE("/workflows/:id", h.AdminDeleteWorkflow)

		adminRH.POST("/media", h.AdminUploadMedia)
		adminRH.GET("/media/:id/file", h.AdminGetMediaFile)
		adminRH.GET("/rh-file", h.AdminProxyRHFile)

		adminRH.GET("/users/:id/rh-credits", h.AdminGetUserCredits)
		adminRH.POST("/users/:id/rh-credits", h.AdminGrantRH)
		adminRH.POST("/users/:id/rh-credits/adjust", h.AdminAdjustUserCredits)
		adminRH.GET("/users/:id/rh-credits/ledger", h.AdminListUserCreditLedger)

		adminRH.GET("/point-packages", h.AdminListPointPackages)
		adminRH.POST("/point-packages", h.AdminCreatePointPackage)
		adminRH.PATCH("/point-packages/:id", h.AdminUpdatePointPackage)
		adminRH.PUT("/point-packages/:id", h.AdminUpdatePointPackage)
		adminRH.DELETE("/point-packages/:id", h.AdminDeletePointPackage)

		adminRH.GET("/tasks", h.AdminListTasks)
		adminRH.POST("/tasks/:id/refund", h.AdminRefundTask)

		adminRH.GET("/metrics", h.AdminGetMetrics)
		adminRH.GET("/alerts", h.AdminListAlerts)
		adminRH.GET("/reports", h.AdminGetReport)
		adminRH.GET("/reconciliations", h.AdminListReconciliations)
		adminRH.POST("/reconciliations/run", h.AdminRunReconciliation)
	}
}
