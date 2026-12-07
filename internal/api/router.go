package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/Kaleidoscope-code/hookrelay/internal/breaker"
	"github.com/Kaleidoscope-code/hookrelay/internal/cache"
	"github.com/Kaleidoscope-code/hookrelay/internal/model"
	"github.com/Kaleidoscope-code/hookrelay/internal/repo"
	"github.com/Kaleidoscope-code/hookrelay/pkg/metrics"
	"github.com/Kaleidoscope-code/hookrelay/pkg/netguard"
	webui "github.com/Kaleidoscope-code/hookrelay/web"
)

const ctxAppKey = "authed_app"

type SweeperTrigger func(ctx context.Context) int

type Deps struct {
	Store           *repo.Store
	EpCache         *cache.EndpointCache
	TriggerSweep    SweeperTrigger
	Breaker         *breaker.Manager
	Metrics         *metrics.Registry
	AdminToken      string
	AllowPrivateNet bool
	EnablePprof     bool
	Logger          *slog.Logger
}

// Public DTOs never serialize raw API keys or endpoint signing secrets on list/get routes.
type AppPublicDTO struct {
	ID           int64     `json:"id"`
	AppUID       string    `json:"app_uid"`
	Name         string    `json:"name"`
	APIKeyMasked string    `json:"api_key_masked"`
	CreatedAt    time.Time `json:"created_at"`
}

type AppCreatedDTO struct {
	AppPublicDTO
	APIKey string `json:"api_key"` // returned ONLY once at creation
}

type EndpointPublicDTO struct {
	ID                      int64      `json:"id"`
	AppID                   int64      `json:"app_id"`
	URL                     string     `json:"url"`
	SecretMasked            string     `json:"secret_masked"`
	HasPreviousSecret       bool       `json:"has_previous_secret"`
	PreviousSecretExpiresAt *time.Time `json:"previous_secret_expires_at,omitempty"`
	EventTypes              string     `json:"event_types"`
	Enabled                 bool       `json:"enabled"`
	TimeoutMs               int        `json:"timeout_ms"`
	MaxRetries              int        `json:"max_retries"`
	RateLimitPerSec         int        `json:"rate_limit_per_sec"`
	MaxInFlight             int        `json:"max_in_flight"`
	CreatedAt               time.Time  `json:"created_at"`
}

type EndpointSecretDTO struct {
	EndpointPublicDTO
	Secret string `json:"secret"` // returned ONLY once at creation / secret rotation
}

func maskSecret(s string) string {
	if len(s) <= 8 {
		return "****"
	}
	return s[:6] + "****" + s[len(s)-4:]
}

func toAppPublic(a model.Application) AppPublicDTO {
	return AppPublicDTO{
		ID:           a.ID,
		AppUID:       a.AppUID,
		Name:         a.Name,
		APIKeyMasked: maskSecret(a.APIKey),
		CreatedAt:    a.CreatedAt,
	}
}

func toEndpointPublic(e model.Endpoint) EndpointPublicDTO {
	return EndpointPublicDTO{
		ID:                      e.ID,
		AppID:                   e.AppID,
		URL:                     e.URL,
		SecretMasked:            maskSecret(e.Secret),
		HasPreviousSecret:       e.PreviousSecret != "" && e.PreviousSecretExpiresAt != nil && time.Now().UTC().Before(*e.PreviousSecretExpiresAt),
		PreviousSecretExpiresAt: e.PreviousSecretExpiresAt,
		EventTypes:              e.EventTypes,
		Enabled:                 e.Enabled,
		TimeoutMs:               e.TimeoutMs,
		MaxRetries:              e.MaxRetries,
		RateLimitPerSec:         e.RateLimitPerSec,
		MaxInFlight:             e.MaxInFlight,
		CreatedAt:               e.CreatedAt,
	}
}

func requireAdmin(adminToken string) gin.HandlerFunc {
	return func(c *gin.Context) {
		if adminToken == "" {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "admin auth not configured"})
			c.Abort()
			return
		}
		tok := c.GetHeader("X-Admin-Token")
		if subtle.ConstantTimeCompare([]byte(tok), []byte(adminToken)) != 1 {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid or missing X-Admin-Token"})
			c.Abort()
			return
		}
		c.Next()
	}
}

func requireTenant(store *repo.Store) gin.HandlerFunc {
	return func(c *gin.Context) {
		apiKey := c.GetHeader("X-API-Key")
		if apiKey == "" {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "missing X-API-Key header"})
			c.Abort()
			return
		}
		app, err := store.GetAppByAPIKey(c.Request.Context(), apiKey)
		if err != nil {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid X-API-Key"})
			c.Abort()
			return
		}
		c.Set(ctxAppKey, app)
		c.Next()
	}
}

func currentApp(c *gin.Context) *model.Application {
	return c.MustGet(ctxAppKey).(*model.Application)
}

func NewRouter(d Deps) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery())

	r.GET("/", func(c *gin.Context) {
		c.Data(http.StatusOK, "text/html; charset=utf-8", []byte(webui.IndexHTML))
	})

	r.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "healthy", "time": time.Now().UTC()})
	})

	r.GET("/metrics", func(c *gin.Context) {
		c.Data(http.StatusOK, "text/plain; version=0.0.4; charset=utf-8", []byte(d.Metrics.PrometheusText()))
	})

	if d.EnablePprof {
		p := r.Group("/debug/pprof")
		p.GET("/", gin.WrapF(pprof.Index))
		p.GET("/profile", gin.WrapF(pprof.Profile))
		p.GET("/heap", gin.WrapH(pprof.Handler("heap")))
		p.GET("/goroutine", gin.WrapH(pprof.Handler("goroutine")))
		p.GET("/allocs", gin.WrapH(pprof.Handler("allocs")))
		p.GET("/mutex", gin.WrapH(pprof.Handler("mutex")))
		p.GET("/block", gin.WrapH(pprof.Handler("block")))
	}

	v1 := r.Group("/api/v1")

	// Admin control-plane routes (require X-Admin-Token).
	admin := v1.Group("", requireAdmin(d.AdminToken))
	{
		admin.POST("/apps", func(c *gin.Context) {
			var req struct {
				Name string `json:"name" binding:"required"`
			}
			if err := c.ShouldBindJSON(&req); err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
				return
			}
			app := &model.Application{
				AppUID: "app_" + uuid.NewString()[:8],
				Name:   req.Name,
				APIKey: "hr_live_" + uuid.NewString(),
			}
			if err := d.Store.CreateApp(c.Request.Context(), app); err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusCreated, AppCreatedDTO{
				AppPublicDTO: toAppPublic(*app),
				APIKey:       app.APIKey,
			})
		})

		admin.GET("/apps", func(c *gin.Context) {
			apps, err := d.Store.ListApps(c.Request.Context())
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			out := make([]AppPublicDTO, 0, len(apps))
			for _, a := range apps {
				out = append(out, toAppPublic(a))
			}
			c.JSON(http.StatusOK, gin.H{"items": out})
		})

		admin.GET("/stats", func(c *gin.Context) {
			c.JSON(http.StatusOK, gin.H{
				"metrics":  d.Metrics.Snapshot(),
				"breakers": d.Breaker.Snapshot(),
			})
		})
	}

	// Tenant-scoped routes (strictly authenticated by X-API-Key and isolated to currentApp(c).ID).
	tenant := v1.Group("", requireTenant(d.Store))
	{
		tenant.POST("/endpoints", func(c *gin.Context) {
			app := currentApp(c)
			var req struct {
				URL             string `json:"url" binding:"required"`
				Secret          string `json:"secret"`
				EventTypes      string `json:"event_types"`
				TimeoutMs       int    `json:"timeout_ms"`
				MaxRetries      int    `json:"max_retries"`
				RateLimitPerSec int    `json:"rate_limit_per_sec"`
				MaxInFlight     int    `json:"max_in_flight"`
			}
			if err := c.ShouldBindJSON(&req); err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
				return
			}
			if err := netguard.ValidateTargetURL(req.URL, d.AllowPrivateNet); err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
				return
			}
			if req.Secret == "" {
				req.Secret = "whsec_" + uuid.NewString()[:16]
			}
			if req.EventTypes == "" {
				req.EventTypes = "*"
			}
			if req.TimeoutMs <= 0 {
				req.TimeoutMs = 3000
			}
			if req.MaxRetries <= 0 {
				req.MaxRetries = 4
			}
			ep := &model.Endpoint{
				AppID:           app.ID,
				URL:             req.URL,
				Secret:          req.Secret,
				EventTypes:      req.EventTypes,
				Enabled:         true,
				TimeoutMs:       req.TimeoutMs,
				MaxRetries:      req.MaxRetries,
				RateLimitPerSec: req.RateLimitPerSec,
				MaxInFlight:     req.MaxInFlight,
			}
			if err := d.Store.CreateEndpoint(c.Request.Context(), ep); err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			d.EpCache.Invalidate(c.Request.Context(), app.ID)
			c.JSON(http.StatusCreated, EndpointSecretDTO{
				EndpointPublicDTO: toEndpointPublic(*ep),
				Secret:            ep.Secret,
			})
		})

		tenant.GET("/endpoints", func(c *gin.Context) {
			app := currentApp(c)
			eps, err := d.EpCache.GetEndpoints(c.Request.Context(), app.ID, d.Store.ListEndpointsByAppID)
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			out := make([]EndpointPublicDTO, 0, len(eps))
			for _, e := range eps {
				out = append(out, toEndpointPublic(e))
			}
			c.JSON(http.StatusOK, gin.H{"items": out})
		})

		tenant.DELETE("/endpoints/:id", func(c *gin.Context) {
			app := currentApp(c)
			epID, err := strconv.ParseInt(c.Param("id"), 10, 64)
			if err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": "invalid endpoint id"})
				return
			}
			deleted, err := d.Store.DeleteEndpoint(c.Request.Context(), app.ID, epID)
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			if !deleted {
				c.JSON(http.StatusNotFound, gin.H{"error": "endpoint not found"})
				return
			}
			d.EpCache.Invalidate(c.Request.Context(), app.ID)
			c.JSON(http.StatusOK, gin.H{"deleted": epID})
		})

		// Zero-downtime signing secret rotation.
		tenant.POST("/endpoints/:id/rotate-secret", func(c *gin.Context) {
			app := currentApp(c)
			epID, err := strconv.ParseInt(c.Param("id"), 10, 64)
			if err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": "invalid endpoint id"})
				return
			}
			var req struct {
				GraceHours int `json:"grace_hours"`
			}
			_ = c.ShouldBindJSON(&req)
			if req.GraceHours <= 0 {
				req.GraceHours = 24
			}
			newSec := "whsec_" + uuid.NewString()[:16]
			ep, err := d.Store.RotateEndpointSecret(c.Request.Context(), app.ID, epID, newSec, time.Duration(req.GraceHours)*time.Hour)
			if err != nil {
				c.JSON(http.StatusNotFound, gin.H{"error": "endpoint not found"})
				return
			}
			d.EpCache.Invalidate(c.Request.Context(), app.ID)
			c.JSON(http.StatusOK, EndpointSecretDTO{
				EndpointPublicDTO: toEndpointPublic(*ep),
				Secret:            ep.Secret,
			})
		})

		// Atomic event + per-endpoint durable task ingestion.
		// 202 Accepted strictly means the event AND all matched DeliveryTaskRecords are durably persisted.
		tenant.POST("/events", func(c *gin.Context) {
			app := currentApp(c)
			var req struct {
				EventID   string          `json:"event_id"`
				EventType string          `json:"event_type" binding:"required"`
				Payload   json.RawMessage `json:"payload" binding:"required"`
			}
			if err := c.ShouldBindJSON(&req); err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
				return
			}
			if req.EventID == "" {
				req.EventID = "evt_" + uuid.NewString()
			}

			eps, err := d.EpCache.GetEndpoints(c.Request.Context(), app.ID, d.Store.ListEndpointsByAppID)
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			matched := make([]model.Endpoint, 0, len(eps))
			for _, ep := range eps {
				if ep.MatchesEventType(req.EventType) {
					matched = append(matched, ep)
				}
			}

			ev := &model.Event{
				AppID:     app.ID,
				EventID:   req.EventID,
				EventType: req.EventType,
				Payload:   string(req.Payload),
			}
			records, created, err := d.Store.CreateEventAndTasksAtomic(c.Request.Context(), ev, matched)
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}

			taskIDs := make([]string, 0, len(records))
			for _, rec := range records {
				taskIDs = append(taskIDs, rec.TaskID)
			}

			if !created {
				d.Metrics.DeduplicatedTotal.Add(1)
				// Also nudge sweeper in case any persisted tasks are still PENDING from an earlier queue outage.
				if d.TriggerSweep != nil {
					go d.TriggerSweep(context.Background())
				}
				c.JSON(http.StatusOK, gin.H{
					"event_id":     req.EventID,
					"deduplicated": true,
					"task_ids":     taskIDs,
				})
				return
			}

			d.Metrics.IngestedTotal.Add(1)
			// Best-effort immediate dispatch kick; durable sweeper guarantees delivery even if queue is currently down!
			if d.TriggerSweep != nil && len(records) > 0 {
				go d.TriggerSweep(context.Background())
			}

			c.JSON(http.StatusAccepted, gin.H{
				"event_id":     req.EventID,
				"deduplicated": false,
				"persisted":    len(records),
				"task_ids":     taskIDs,
			})
		})

		tenant.GET("/tasks/:task_id", func(c *gin.Context) {
			rec, err := d.Store.GetTaskByIDForTenant(c.Request.Context(), currentApp(c).ID, c.Param("task_id"))
			if err != nil {
				c.JSON(http.StatusNotFound, gin.H{"error": "task not found"})
				return
			}
			c.JSON(http.StatusOK, rec)
		})

		tenant.GET("/events/:event_id/tasks", func(c *gin.Context) {
			list, err := d.Store.ListTasksByEventForTenant(c.Request.Context(), currentApp(c).ID, c.Param("event_id"))
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusOK, gin.H{"items": list})
		})

		tenant.GET("/dlq", func(c *gin.Context) {
			limit, _ := strconv.Atoi(c.DefaultQuery("limit", "50"))
			status := c.Query("status")
			items, err := d.Store.ListDeadLettersForTenant(c.Request.Context(), currentApp(c).ID, status, limit)
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusOK, gin.H{"items": items})
		})

		tenant.POST("/dlq/:task_id/replay", func(c *gin.Context) {
			rec, err := d.Store.ReplayDeadLetterForTenant(c.Request.Context(), currentApp(c).ID, c.Param("task_id"))
			if err != nil {
				c.JSON(http.StatusNotFound, gin.H{"error": "dead letter task not found"})
				return
			}
			d.Metrics.DLQReplayed.Add(1)
			if d.TriggerSweep != nil {
				go d.TriggerSweep(context.Background())
			}
			c.JSON(http.StatusAccepted, gin.H{"replayed": true, "task_id": rec.TaskID})
		})

		tenant.POST("/dlq/replay-batch", func(c *gin.Context) {
			var req struct {
				EndpointID int64 `json:"endpoint_id"`
				Limit      int   `json:"limit"`
			}
			_ = c.ShouldBindJSON(&req)
			ids, err := d.Store.BatchReplayDeadLettersForTenant(c.Request.Context(), currentApp(c).ID, req.EndpointID, req.Limit)
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			d.Metrics.DLQReplayed.Add(int64(len(ids)))
			if d.TriggerSweep != nil && len(ids) > 0 {
				go d.TriggerSweep(context.Background())
			}
			c.JSON(http.StatusAccepted, gin.H{"replayed_count": len(ids), "task_ids": ids})
		})

		tenant.GET("/deliveries", func(c *gin.Context) {
			limit, _ := strconv.Atoi(c.DefaultQuery("limit", "50"))
			items, err := d.Store.ListRecentAttemptsForTenant(c.Request.Context(), currentApp(c).ID, limit)
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusOK, gin.H{"items": items})
		})
	}

	return r
}
