package main

import (
	"flag"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/Kaleidoscope-code/hookrelay/pkg/hmacsig"
)

// mock-receiver is a controllable downstream webhook target that lets you inject latency,
// HTTP 5xx error rates, and verify HookRelay HMAC-SHA256 signatures live.
func main() {
	addr := flag.String("addr", ":8099", "listen address")
	flag.Parse()

	var (
		mu          sync.RWMutex
		latencyMs   = 10
		failRate    = 0.0
		failStatus  = http.StatusInternalServerError
		verifySec   = ""
		received    atomic.Int64
		verifiedOK  atomic.Int64
		sigFailed   atomic.Int64
		injectedErr atomic.Int64
	)

	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery())

	r.POST("/config", func(c *gin.Context) {
		var req struct {
			LatencyMs    *int     `json:"latency_ms"`
			FailRate     *float64 `json:"fail_rate"`
			FailStatus   *int     `json:"fail_status"`
			VerifySecret *string  `json:"verify_secret"`
		}
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		mu.Lock()
		if req.LatencyMs != nil {
			latencyMs = *req.LatencyMs
		}
		if req.FailRate != nil {
			failRate = *req.FailRate
		}
		if req.FailStatus != nil {
			failStatus = *req.FailStatus
		}
		if req.VerifySecret != nil {
			verifySec = *req.VerifySecret
		}
		mu.Unlock()
		c.JSON(http.StatusOK, gin.H{"updated": true})
	})

	r.GET("/stats", func(c *gin.Context) {
		mu.RLock()
		cfg := gin.H{"latency_ms": latencyMs, "fail_rate": failRate, "fail_status": failStatus}
		mu.RUnlock()
		c.JSON(http.StatusOK, gin.H{
			"config":        cfg,
			"received":      received.Load(),
			"verified_ok":   verifiedOK.Load(),
			"sig_failed":    sigFailed.Load(),
			"injected_errs": injectedErr.Load(),
		})
	})

	r.POST("/webhook", func(c *gin.Context) {
		received.Add(1)
		body, _ := io.ReadAll(io.LimitReader(c.Request.Body, 1<<20))

		mu.RLock()
		lat := latencyMs
		fr := failRate
		fs := failStatus
		sec := verifySec
		mu.RUnlock()

		if lat > 0 {
			time.Sleep(time.Duration(lat) * time.Millisecond)
		}

		if sec != "" {
			err := hmacsig.Verify(
				sec,
				c.GetHeader(hmacsig.HeaderTimestamp),
				c.GetHeader(hmacsig.HeaderEventID),
				c.GetHeader(hmacsig.HeaderSignature),
				body,
				time.Now().UTC(),
				5*time.Minute,
			)
			if err != nil {
				sigFailed.Add(1)
				c.JSON(http.StatusUnauthorized, gin.H{"error": err.Error()})
				return
			}
			verifiedOK.Add(1)
		}

		if fr > 0 && rand.Float64() < fr {
			injectedErr.Add(1)
			c.JSON(fs, gin.H{"error": "injected downstream failure"})
			return
		}

		c.JSON(http.StatusOK, gin.H{"accepted": true})
	})

	slog.Info("mock-receiver listening", "addr", *addr)
	if err := http.ListenAndServe(*addr, r); err != nil {
		slog.Error("mock-receiver exited", "err", err)
	}
}
