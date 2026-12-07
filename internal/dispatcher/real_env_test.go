package dispatcher_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/Kaleidoscope-code/hookrelay/internal/batcher"
	"github.com/Kaleidoscope-code/hookrelay/internal/breaker"
	"github.com/Kaleidoscope-code/hookrelay/internal/cache"
	"github.com/Kaleidoscope-code/hookrelay/internal/config"
	"github.com/Kaleidoscope-code/hookrelay/internal/dispatcher"
	"github.com/Kaleidoscope-code/hookrelay/internal/model"
	"github.com/Kaleidoscope-code/hookrelay/internal/mq"
	"github.com/Kaleidoscope-code/hookrelay/internal/repo"
	"github.com/Kaleidoscope-code/hookrelay/internal/scheduler"
	"github.com/Kaleidoscope-code/hookrelay/pkg/hmacsig"
	"github.com/Kaleidoscope-code/hookrelay/pkg/metrics"
)

// TestRealMySQLAndRedisFullFlow validates HookRelay end-to-end against real MySQL 8.4 + real Redis (+ optional real Kafka).
func TestRealMySQLAndRedisFullFlow(t *testing.T) {
	mysqlDSN := os.Getenv("HOOKRELAY_TEST_MYSQL_DSN")
	redisAddr := os.Getenv("HOOKRELAY_TEST_REDIS_ADDR")
	if mysqlDSN == "" || redisAddr == "" {
		t.Skip("set HOOKRELAY_TEST_MYSQL_DSN and HOOKRELAY_TEST_REDIS_ADDR to run against real MySQL + Redis")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	discard := slog.New(slog.NewTextHandler(io.Discard, nil))

	store, err := repo.Open(config.DBConfig{
		Driver: "mysql", DSN: mysqlDSN, MaxOpenConns: 30, MaxIdleConns: 10, ConnMaxLifetime: 5 * time.Minute,
	})
	require.NoError(t, err)
	for _, tbl := range []string{"delivery_attempts", "dead_letters", "delivery_task_records", "events", "endpoints", "applications"} {
		require.NoError(t, store.DB().Exec("DELETE FROM " + tbl).Error)
	}

	rdb := redis.NewClient(&redis.Options{Addr: redisAddr, DB: 15})
	defer rdb.Close()
	require.NoError(t, rdb.FlushDB(ctx).Err())

	reg := metrics.New()
	dq := scheduler.NewRedisDelayQueue(rdb, "hookrelay:realtest:zset")
	epCache := cache.NewEndpointCache(rdb, 100*time.Millisecond, time.Minute, reg)
	cb := breaker.NewManager(2, 120*time.Millisecond)
	egress := dispatcher.NewEgressLimiter(rdb)
	logBatcher := batcher.NewLogBatcher(512, 20, 40*time.Millisecond, store.InsertAttemptsBatch, reg, discard)

	var queue mq.TaskQueue
	kafkaBrokers := os.Getenv("HOOKRELAY_TEST_KAFKA_BROKERS")
	if kafkaBrokers != "" {
		nowNano := time.Now().UnixNano()
		topic := fmt.Sprintf("hookrelay.realtest.%d", nowNano)
		queue = mq.NewKafkaTaskQueue(strings.Split(kafkaBrokers, ","), topic, fmt.Sprintf("hookrelay-realtest-grp-%d", nowNano), discard)
	} else {
		queue = mq.NewChannelTaskQueue(512)
	}
	defer queue.Close()

	const sec = "whsec_real_env_secret"
	var failEP2 atomic.Bool
	failEP2.Store(true)
	var ep1OK, ep2OK atomic.Int64

	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if hmacsig.Verify(sec, r.Header.Get(hmacsig.HeaderTimestamp), r.Header.Get(hmacsig.HeaderEventID), r.Header.Get(hmacsig.HeaderSignature), body, time.Now().UTC(), 5*time.Minute) != nil {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		ep1OK.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv1.Close()

	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if failEP2.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		ep2OK.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv2.Close()

	pool := dispatcher.NewPool(dispatcher.Options{
		Workers:           8,
		DefaultTimeout:    2 * time.Second,
		BaseRetryDelay:    50 * time.Millisecond,
		MaxRetryDelay:     100 * time.Millisecond,
		DefaultMaxRetries: 2,
		LeaseDuration:     3 * time.Second,
		SweeperInterval:   50 * time.Millisecond,
		AllowPrivateNet:   true,
	}, queue, dq, store, cb, egress, logBatcher, reg, discard)

	pool.Start(ctx)
	go scheduler.RunPoller(ctx, dq, queue.Enqueue, 30*time.Millisecond, 2*time.Second, discard)
	go pool.RunLeaseSweeper(ctx)

	app := &model.Application{AppUID: "app_real", Name: "RealEnv", APIKey: "hr_real_key"}
	require.NoError(t, store.CreateApp(ctx, app))
	ep1 := &model.Endpoint{AppID: app.ID, URL: srv1.URL, Secret: sec, EventTypes: "order.*", Enabled: true, TimeoutMs: 2000, MaxRetries: 2, RateLimitPerSec: 100}
	ep2 := &model.Endpoint{AppID: app.ID, URL: srv2.URL, Secret: sec, EventTypes: "order.*", Enabled: true, TimeoutMs: 2000, MaxRetries: 2}
	require.NoError(t, store.CreateEndpoint(ctx, ep1))
	require.NoError(t, store.CreateEndpoint(ctx, ep2))

	// Warm L1/L2 real Redis cache.
	eps, err := epCache.GetEndpoints(ctx, app.ID, store.ListEndpointsByAppID)
	require.NoError(t, err)
	require.Len(t, eps, 2)

	// Atomically persist 1 event matching 2 endpoints (ep1 succeeds, ep2 fails -> Redis Lua retry -> MySQL DLQ -> replay succeeds!).
	recs, created, err := store.CreateEventAndTasksAtomic(ctx, &model.Event{
		AppID: app.ID, EventID: "evt-real-1", EventType: "order.paid", Payload: `{"order":"REAL-1"}`,
	}, eps)
	require.NoError(t, err)
	require.True(t, created)
	require.Len(t, recs, 2)

	// Wait for ep1 SUCCEEDED and ep2 DEAD in real MySQL 8.4!
	require.Eventually(t, func() bool {
		t1, _ := store.GetTaskByID(ctx, recs[0].TaskID)
		t2, _ := store.GetTaskByID(ctx, recs[1].TaskID)
		return t1 != nil && t1.Status == model.TaskStatusSucceeded &&
			t2 != nil && t2.Status == model.TaskStatusDead
	}, 10*time.Second, 50*time.Millisecond)
	require.Equal(t, int64(1), ep1OK.Load())

	// Recover ep2, wait for circuit breaker half-open window, replay DLQ from real MySQL -> succeeds!
	failEP2.Store(false)
	time.Sleep(150 * time.Millisecond)
	_, err = store.ReplayDeadLetterForTenant(ctx, app.ID, recs[1].TaskID)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		t2, _ := store.GetTaskByID(ctx, recs[1].TaskID)
		return t2 != nil && t2.Status == model.TaskStatusSucceeded && ep2OK.Load() >= 1
	}, 10*time.Second, 50*time.Millisecond)

	cancel()
	pool.Wait()
	dropped := logBatcher.Close()
	require.Equal(t, int64(0), dropped)

	attempts, err := store.ListRecentAttemptsForTenant(context.Background(), app.ID, 50)
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(attempts), 4)
}
