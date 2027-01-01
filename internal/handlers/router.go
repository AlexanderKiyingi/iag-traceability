package handlers

import (
	"log"
	"net/http"
	"strings"

	"github.com/alvor-technologies/iag-platform-go/middleware"
	"github.com/gin-gonic/gin"
	"go.opentelemetry.io/contrib/instrumentation/github.com/gin-gonic/gin/otelgin"

	"iag-traceability/backend/internal/auditlog"
	appmw "iag-traceability/backend/internal/middleware"
)

type RouterDeps struct {
	API              *API
	Audit            *auditlog.Store
	PlatformAuth     *appmw.PlatformAuth
	CORSOrigins      []string
	PublicRatePerMin float64
	PublicRateBurst  int
	TrustedProxies   []string
}

func NewRouter(deps RouterDeps) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	// Control which upstream proxies may set X-Forwarded-For for ClientIP
	// derivation. Default (empty list) trusts none, so the public rate limiter
	// keys on the real peer and cannot be bypassed via a forged header. Operators
	// behind the gateway set TRUSTED_PROXIES to the gateway address for per-user
	// limiting. SetTrustedProxies only errors on malformed CIDRs.
	if err := r.SetTrustedProxies(deps.TrustedProxies); err != nil {
		log.Printf("traceability: invalid TRUSTED_PROXIES (%v) — trusting no proxies", err)
		_ = r.SetTrustedProxies(nil)
	}
	// otelgin first so the server span wraps the whole request.
	r.Use(otelgin.Middleware("iag-traceability"))
	r.Use(gin.Recovery())
	r.Use(middleware.RequestID())
	r.Use(securityHeaders())
	r.Use(corsMiddleware(deps.CORSOrigins))

	api := deps.API
	if deps.PlatformAuth != nil {
		r.Use(deps.PlatformAuth.AttachPrincipal())
	}
	r.Use(appmw.RequestAudit(deps.Audit))

	r.GET("/health", api.Health)
	r.GET("/healthz", api.Health)
	r.GET("/ready", api.Ready)

	public := r.Group("/public")
	public.Use(appmw.PublicRateLimit(deps.PublicRatePerMin, deps.PublicRateBurst))
	{
		public.GET("/q/:token", api.PublicQR)
		public.GET("/q/:token/qr.png", api.PublicQRPng)
	}

	v1 := r.Group("/api/v1")
	if deps.PlatformAuth != nil {
		v1.Use(deps.PlatformAuth.RequireAuth())
	}
	{
		v1.GET("/batches/:businessId/chain", appmw.RequirePermission("traceability.view_chain"), api.GetBatchChain)
		// Tamper-evident custody hash-chain (populated when CHAIN_ENABLED).
		v1.GET("/chain", appmw.RequirePermission("traceability.view_chain"), api.GetCustodyChain)
		v1.GET("/chain/verify", appmw.RequirePermission("traceability.view_chain"), api.VerifyCustodyChain)
		// L2 notarization + L3 public anchoring of the custody chain.
		v1.GET("/anchors", appmw.RequirePermission("traceability.view_chain"), api.ListAnchors)
		v1.GET("/anchors/latest", appmw.RequirePermission("traceability.view_chain"), api.LatestAnchor)
		v1.GET("/anchors/proof", appmw.RequirePermission("traceability.view_chain"), api.AnchorProof)
		v1.POST("/anchors", appmw.RequirePermission("traceability.manage_anchors"), api.CreateAnchor)
		v1.GET("/events", appmw.RequirePermission("traceability.view_events"), api.ListEvents)
		v1.POST("/events", appmw.RequirePermission("traceability.add_trace_event"), api.RecordEvent)
		v1.POST("/lots/:businessId/publish", appmw.RequirePermission("traceability.publish_qr"), api.PublishLotQR)
		v1.POST("/lots/:businessId/revoke", appmw.RequirePermission("traceability.publish_qr"), api.RevokeLotQR)
		// QR register. Editing the story never re-publishes (that would rotate
		// the token and break printed labels).
		v1.GET("/qr-codes", appmw.RequirePermission("traceability.view_chain"), api.ListQRCodes)
		v1.GET("/qr-codes/:lotBusinessId", appmw.RequirePermission("traceability.view_chain"), api.GetQRCode)
		v1.PATCH("/qr-codes/:lotBusinessId", appmw.RequirePermission("traceability.publish_qr"), api.PatchQRStory)

		admin := v1.Group("/admin")
		admin.Use(appmw.RequirePermission("audit.view_api_log"))
		{
			admin.GET("/audit-logs", api.ListAPIAuditLogs)
			admin.GET("/settings", gin.WrapF(SettingsRegistry(api.Cfg).Handler()))
			admin.GET("/monitoring/summary", api.AdminMonitoringSummary)
			admin.GET("/monitoring/activity", api.AdminMonitoringActivity)
			admin.GET("/monitoring/dead-letters", api.AdminDeadLetters)
		}
	}

	return r
}

func securityHeaders() gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Header("X-Content-Type-Options", "nosniff")
		c.Header("X-Frame-Options", "DENY")
		c.Header("Referrer-Policy", "strict-origin-when-cross-origin")
		c.Next()
	}
}

func corsMiddleware(allowed []string) gin.HandlerFunc {
	allowSet := map[string]bool{}
	for _, o := range allowed {
		if t := strings.TrimSpace(o); t != "" {
			allowSet[t] = true
		}
	}
	return func(c *gin.Context) {
		origin := c.GetHeader("Origin")
		if origin != "" && allowSet[origin] {
			c.Header("Access-Control-Allow-Origin", origin)
			c.Header("Vary", "Origin")
			c.Header("Access-Control-Allow-Credentials", "true")
			c.Header("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS")
			c.Header("Access-Control-Allow-Headers", "Content-Type, Authorization, X-Request-ID")
		}
		if c.Request.Method == http.MethodOptions {
			c.AbortWithStatus(http.StatusNoContent)
			return
		}
		c.Next()
	}
}
