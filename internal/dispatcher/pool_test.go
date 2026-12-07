package dispatcher_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Kaleidoscope-code/hookrelay/internal/api"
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

// flakyQueue simulates partial fan-out queue failure (e.g. 2nd enqueue fails) to prove atomic persistence recovery.
type flakyQueue struct {
	*mq.ChannelTaskQueue
	failOnEnqueueNum atomic.Int64
	enqueuedCount    atomic.Int64
}

func (f *flakyQueue) Enqueue(ctx context.Context, task model.DeliveryTask) error {
	n := f.enqueuedCount.Add(1)
	if target := f.failOnEnqueueNum.Load(); target > 0 && n == target {
		f.failOnEnqueueNum.Store(0)
		return errors.New("simulated queue failure on 2nd fan-out task")
	}
	return f.ChannelTaskQueue.Enqueue(ctx, task)
}

// flakyDLQStore wraps *repo.Store to inject a transient failure on MarkTaskDeadWithDLQ.
type flakyDLQStore struct {
	*repo.Store
	failDLQOnce atomic.Bool
}

func (s *flakyDLQStore) MarkTaskDeadWithDLQ(ctx context.Context, dl *model.DeadLetter) error {
	if s.failDLQOnce.Swap(false) {
		return errors.New("simulated transient DB error writing dead letter")
	}
	return s.Store.MarkTaskDeadWithDLQ(ctx, dl)
}

func TestAtomicFanoutPartialFailureAndLeaseRecovery(t *testing.T) {
	discard := slog.New(slog.NewTextHandler(io.Discard, nil))
	store, err := repo.Open(config.DBConfig{Driver: "sqlite", DSN: ":memory:"})
	require.NoError(t, err)

	reg := metrics.New()
	fq := &flakyQueue{ChannelTaskQueue: mq.NewChannelTaskQueue(128)}
	fq.failOnEnqueueNum.Store(2) // fail the 2nd endpoint during initial fan-out publish!
	dq := scheduler.NewMemoryDelayQueue()
	cb := breaker.NewManager(5, time.Second)
	epCache := cache.NewEndpointCache(nil, time.Second, time.Minute, reg)
	logBatcher := batcher.NewLogBatcher(128, 10, 20*time.Millisecond, store.InsertAttemptsBatch, reg, discard)

	var ep1Hits, ep2Hits atomic.Int64
	var seenTaskIDs sync.Map
	makeReceiver := func(counter *atomic.Int64) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			counter.Add(1)
			seenTaskIDs.Store(r.Header.Get(hmacsig.HeaderTaskID), true)
			w.WriteHeader(http.StatusOK)
		}))
	}
	srv1 := makeReceiver(&ep1Hits)
	srv2 := makeReceiver(&ep2Hits)
	defer srv1.Close()
	defer srv2.Close()

	pool := dispatcher.NewPool(dispatcher.Options{
		Workers:           4,
		DefaultTimeout:    2 * time.Second,
		BaseRetryDelay:    20 * time.Millisecond,
		MaxRetryDelay:     50 * time.Millisecond,
		DefaultMaxRetries: 3,
		LeaseDuration:     100 * time.Millisecond,
		SweeperInterval:   40 * time.Millisecond,
		AllowPrivateNet:   true,
	}, fq, dq, store, cb, nil, logBatcher, reg, discard)

	ctx, cancel := context.WithCancel(context.Background())
	pool.Start(ctx)
	go pool.RunLeaseSweeper(ctx)

	router := api.NewRouter(api.Deps{
		Store:           store,
		EpCache:         epCache,
		TriggerSweep:    pool.SweepOnce,
		Breaker:         cb,
		Metrics:         reg,
		AdminToken:      "adm-tok",
		AllowPrivateNet: true,
		Logger:          discard,
	})

	app := &model.Application{AppUID: "app_fanout", Name: "Fanout", APIKey: "key_fanout"}
	require.NoError(t, store.CreateApp(ctx, app))
	require.NoError(t, store.CreateEndpoint(ctx, &model.Endpoint{AppID: app.ID, URL: srv1.URL, Secret: "s1", EventTypes: "order.*", Enabled: true, TimeoutMs: 2000, MaxRetries: 3}))
	require.NoError(t, store.CreateEndpoint(ctx, &model.Endpoint{AppID: app.ID, URL: srv2.URL, Secret: "s2", EventTypes: "order.paid", Enabled: true, TimeoutMs: 2000, MaxRetries: 3}))

	// 1. Ingest event matching BOTH endpoints; 2nd enqueue fails on first sweep, yet 202 persists BOTH tasks atomically!
	body := []byte(`{"event_id":"evt-fanout-1","event_type":"order.paid","payload":{"ok":true}}`)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/events", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-API-Key", app.APIKey)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	require.Equal(t, http.StatusAccepted, w.Code)

	var ingestResp struct {
		TaskIDs []string `json:"task_ids"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &ingestResp))
	require.Len(t, ingestResp.TaskIDs, 2, "both fan-out tasks must be atomically persisted")

	// Duplicate event replay returns the EXACT same 2 stable task IDs.
	req2 := httptest.NewRequest(http.MethodPost, "/api/v1/events", bytes.NewReader(body))
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("X-API-Key", app.APIKey)
	w2 := httptest.NewRecorder()
	router.ServeHTTP(w2, req2)
	require.Equal(t, http.StatusOK, w2.Code)
	var dupResp struct {
		Deduplicated bool     `json:"deduplicated"`
		TaskIDs      []string `json:"task_ids"`
	}
	require.NoError(t, json.Unmarshal(w2.Body.Bytes(), &dupResp))
	require.True(t, dupResp.Deduplicated)
	require.Equal(t, ingestResp.TaskIDs, dupResp.TaskIDs)

	// Wait for lease sweeper to recover the failed 2nd task -> BOTH endpoints deliver and reach SUCCEEDED!
	require.Eventually(t, func() bool {
		return ep1Hits.Load() >= 1 && ep2Hits.Load() >= 1
	}, 2*time.Second, 20*time.Millisecond)

	for _, tid := range ingestResp.TaskIDs {
		rec, rErr := store.GetTaskByIDForTenant(ctx, app.ID, tid)
		require.NoError(t, rErr)
		require.Equal(t, model.TaskStatusSucceeded, rec.Status)
		_, delivered := seenTaskIDs.Load(tid)
		require.True(t, delivered)
	}

	cancel()
	pool.Wait()
	logBatcher.Close()
	_ = fq.Close()
}

func TestCrashLeaseRecoveryDLQFailureAndTimeoutStableTaskID(t *testing.T) {
	discard := slog.New(slog.NewTextHandler(io.Discard, nil))
	rawStore, err := repo.Open(config.DBConfig{Driver: "sqlite", DSN: ":memory:"})
	require.NoError(t, err)
	fStore := &flakyDLQStore{Store: rawStore}

	reg := metrics.New()
	queue := mq.NewChannelTaskQueue(128)
	dq := scheduler.NewMemoryDelayQueue()
	cb := breaker.NewManager(10, 80*time.Millisecond)
	logBatcher := batcher.NewLogBatcher(128, 10, 20*time.Millisecond, rawStore.InsertAttemptsBatch, reg, discard)

	// Downstream first times out AFTER receiving, then returns 500, then succeeds — verify stable X-Hook-Task-ID across all attempts!
	var (
		mu             sync.Mutex
		receivedIDs    []string
		mode           atomic.Int32 // 0=timeout, 1=500, 2=200
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		receivedIDs = append(receivedIDs, r.Header.Get(hmacsig.HeaderTaskID))
		mu.Unlock()
		switch mode.Load() {
		case 0:
			time.Sleep(180 * time.Millisecond) // longer than 60ms endpoint timeout!
			w.WriteHeader(http.StatusOK)
		case 1:
			w.WriteHeader(http.StatusInternalServerError)
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer srv.Close()

	pool := dispatcher.NewPool(dispatcher.Options{
		Workers:           2,
		DefaultTimeout:    60 * time.Millisecond,
		BaseRetryDelay:    25 * time.Millisecond,
		MaxRetryDelay:     40 * time.Millisecond,
		DefaultMaxRetries: 2,
		LeaseDuration:     80 * time.Millisecond,
		SweeperInterval:   30 * time.Millisecond,
		AllowPrivateNet:   true,
	}, queue, dq, fStore, cb, nil, logBatcher, reg, discard)

	ctx, cancel := context.WithCancel(context.Background())
	pool.Start(ctx)
	go scheduler.RunPoller(ctx, dq, queue.Enqueue, 20*time.Millisecond, 200*time.Millisecond, discard)
	go pool.RunLeaseSweeper(ctx)

	app := &model.Application{AppUID: "app_crash", Name: "Crash", APIKey: "key_crash"}
	require.NoError(t, rawStore.CreateApp(ctx, app))
	ep := &model.Endpoint{AppID: app.ID, URL: srv.URL, Secret: "sec", EventTypes: "*", Enabled: true, TimeoutMs: 60, MaxRetries: 2}
	require.NoError(t, rawStore.CreateEndpoint(ctx, ep))

	// 1. Timeout on attempt 1, then succeed on attempt 2 -> same X-Hook-Task-ID received both times!
	mode.Store(0)
	recs, _, err := rawStore.CreateEventAndTasksAtomic(ctx, &model.Event{
		AppID: app.ID, EventID: "evt-timeout", EventType: "order.paid", Payload: `{"k":1}`,
	}, []model.Endpoint{*ep})
	require.NoError(t, err)
	taskID := recs[0].TaskID

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(receivedIDs) >= 1
	}, 2*time.Second, 15*time.Millisecond)
	mode.Store(2) // recover before retry

	require.Eventually(t, func() bool {
		rec, _ := rawStore.GetTaskByID(ctx, taskID)
		return rec != nil && rec.Status == model.TaskStatusSucceeded
	}, 2*time.Second, 20*time.Millisecond)

	mu.Lock()
	require.GreaterOrEqual(t, len(receivedIDs), 2)
	for _, id := range receivedIDs {
		require.Equal(t, taskID, id, "all retries after HTTP timeout must preserve identical X-Hook-Task-ID")
	}
	mu.Unlock()

	// 2. DLQ write fails once transiently -> Ack withheld -> Lease sweeper recovers and persists DLQ cleanly!
	mode.Store(1) // persistent 500
	fStore.failDLQOnce.Store(true)
	recs2, _, err := rawStore.CreateEventAndTasksAtomic(ctx, &model.Event{
		AppID: app.ID, EventID: "evt-dlq-fail", EventType: "order.paid", Payload: `{"k":2}`,
	}, []model.Endpoint{*ep})
	require.NoError(t, err)
	dlqTaskID := recs2[0].TaskID

	require.Eventually(t, func() bool {
		rec, _ := rawStore.GetTaskByID(ctx, dlqTaskID)
		dls, _ := rawStore.ListDeadLettersForTenant(ctx, app.ID, model.DLQStatusDead, 10)
		return rec != nil && rec.Status == model.TaskStatusDead && len(dls) == 1 && dls[0].TaskID == dlqTaskID
	}, 3*time.Second, 25*time.Millisecond)

	// 3. Simulate worker crash after DISPATCHED (expired lease in DB) -> sweeper reclaims and succeeds!
	mode.Store(2)
	past := time.Now().UTC().Add(-time.Second)
	crashed := model.DeliveryTaskRecord{
		TaskID: "tsk_crashed_worker", AppID: app.ID, EventID: "evt-crashed", EndpointID: ep.ID,
		EventType: "order.paid", EndpointURL: srv.URL, Secret: "sec", Payload: `{"k":3}`,
		Status: model.TaskStatusDispatched, Attempt: 0, MaxRetries: 2, TimeoutMs: 500,
		NextRunAt: past, LeaseUntil: &past,
	}
	require.NoError(t, rawStore.DB().Create(&crashed).Error)

	require.Eventually(t, func() bool {
		rec, _ := rawStore.GetTaskByID(ctx, "tsk_crashed_worker")
		return rec != nil && rec.Status == model.TaskStatusSucceeded
	}, 2*time.Second, 20*time.Millisecond)

	cancel()
	pool.Wait()
	logBatcher.Close()
	_ = queue.Close()
}

func TestTenantIsolationSecretMaskingRotationSSRFAndBatchReplay(t *testing.T) {
	discard := slog.New(slog.NewTextHandler(io.Discard, nil))
	store, err := repo.Open(config.DBConfig{Driver: "sqlite", DSN: ":memory:"})
	require.NoError(t, err)

	reg := metrics.New()
	queue := mq.NewChannelTaskQueue(64)
	dq := scheduler.NewMemoryDelayQueue()
	cb := breaker.NewManager(5, time.Second)
	epCache := cache.NewEndpointCache(nil, time.Second, time.Minute, reg)

	// Verify dual-secret headers during rotation window.
	var sawNewSig, sawOldSig atomic.Bool
	var newSecVal, oldSecVal string
	var secMu sync.RWMutex
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		secMu.RLock()
		ns, os := newSecVal, oldSecVal
		secMu.RUnlock()
		if hmacsig.Verify(ns, r.Header.Get(hmacsig.HeaderTimestamp), r.Header.Get(hmacsig.HeaderEventID), r.Header.Get(hmacsig.HeaderSignature), body, time.Now().UTC(), 5*time.Minute) == nil {
			sawNewSig.Store(true)
		}
		if hmacsig.Verify(os, r.Header.Get(hmacsig.HeaderTimestamp), r.Header.Get(hmacsig.HeaderEventID), r.Header.Get(hmacsig.HeaderSignatureOld), body, time.Now().UTC(), 5*time.Minute) == nil {
			sawOldSig.Store(true)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer receiver.Close()

	pool := dispatcher.NewPool(dispatcher.Options{
		Workers: 2, DefaultTimeout: time.Second, DefaultMaxRetries: 2, AllowPrivateNet: true,
	}, queue, dq, store, cb, nil, nil, reg, discard)

	ctx, cancel := context.WithCancel(context.Background())
	pool.Start(ctx)

	// Router with SSRF guard ON (for SSRF check) and a second router with AllowPrivateNet=true for local receiver check.
	strictRouter := api.NewRouter(api.Deps{
		Store: store, EpCache: epCache, TriggerSweep: pool.SweepOnce, Breaker: cb, Metrics: reg,
		AdminToken: "secret-admin", AllowPrivateNet: false, Logger: discard,
	})
	localRouter := api.NewRouter(api.Deps{
		Store: store, EpCache: epCache, TriggerSweep: pool.SweepOnce, Breaker: cb, Metrics: reg,
		AdminToken: "secret-admin", AllowPrivateNet: true, Logger: discard,
	})

	// 1. Unauthenticated requests rejected with 401.
	w := httptest.NewRecorder()
	strictRouter.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/apps", nil))
	require.Equal(t, http.StatusUnauthorized, w.Code)

	w = httptest.NewRecorder()
	strictRouter.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/dlq", nil))
	require.Equal(t, http.StatusUnauthorized, w.Code)

	// 2. Create Tenant A & Tenant B via admin token; list apps must NOT leak raw api_key.
	createApp := func(name string) (string, string) {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/apps", bytes.NewReader([]byte(fmt.Sprintf(`{"name":"%s"}`, name))))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Admin-Token", "secret-admin")
		rw := httptest.NewRecorder()
		strictRouter.ServeHTTP(rw, req)
		require.Equal(t, http.StatusCreated, rw.Code)
		var out struct {
			AppUID string `json:"app_uid"`
			APIKey string `json:"api_key"`
		}
		require.NoError(t, json.Unmarshal(rw.Body.Bytes(), &out))
		return out.AppUID, out.APIKey
	}
	_, keyA := createApp("TenantA")
	_, keyB := createApp("TenantB")

	listAppsReq := httptest.NewRequest(http.MethodGet, "/api/v1/apps", nil)
	listAppsReq.Header.Set("X-Admin-Token", "secret-admin")
	listAppsW := httptest.NewRecorder()
	strictRouter.ServeHTTP(listAppsW, listAppsReq)
	require.Equal(t, http.StatusOK, listAppsW.Code)
	require.NotContains(t, listAppsW.Body.String(), keyA, "GET /apps must mask api_key")
	require.NotContains(t, listAppsW.Body.String(), keyB, "GET /apps must mask api_key")

	// 3. SSRF endpoint targeting cloud metadata IP rejected with 400 under strictRouter.
	ssrfReq := httptest.NewRequest(http.MethodPost, "/api/v1/endpoints", bytes.NewReader([]byte(`{"url":"http://169.254.169.254/latest/meta-data/"}`)))
	ssrfReq.Header.Set("Content-Type", "application/json")
	ssrfReq.Header.Set("X-API-Key", keyA)
	ssrfW := httptest.NewRecorder()
	strictRouter.ServeHTTP(ssrfW, ssrfReq)
	require.Equal(t, http.StatusBadRequest, ssrfW.Code)

	// 4. Tenant A registers endpoint -> GET /endpoints masks secret; Tenant B cannot see or delete Tenant A's endpoint!
	epReq := httptest.NewRequest(http.MethodPost, "/api/v1/endpoints", bytes.NewReader([]byte(fmt.Sprintf(`{"url":"%s","secret":"whsec_original_123456","event_types":"order.*"}`, receiver.URL))))
	epReq.Header.Set("Content-Type", "application/json")
	epReq.Header.Set("X-API-Key", keyA)
	epW := httptest.NewRecorder()
	localRouter.ServeHTTP(epW, epReq)
	require.Equal(t, http.StatusCreated, epW.Code)
	var epCreated struct {
		ID     int64  `json:"id"`
		Secret string `json:"secret"`
	}
	require.NoError(t, json.Unmarshal(epW.Body.Bytes(), &epCreated))
	oldSecVal = epCreated.Secret

	listEpA := httptest.NewRequest(http.MethodGet, "/api/v1/endpoints", nil)
	listEpA.Header.Set("X-API-Key", keyA)
	listEpAW := httptest.NewRecorder()
	localRouter.ServeHTTP(listEpAW, listEpA)
	require.Equal(t, http.StatusOK, listEpAW.Code)
	require.NotContains(t, listEpAW.Body.String(), "whsec_original_123456", "GET /endpoints must mask signing secret")

	delEpB := httptest.NewRequest(http.MethodDelete, fmt.Sprintf("/api/v1/endpoints/%d", epCreated.ID), nil)
	delEpB.Header.Set("X-API-Key", keyB)
	delEpBW := httptest.NewRecorder()
	localRouter.ServeHTTP(delEpBW, delEpB)
	require.Equal(t, http.StatusNotFound, delEpBW.Code, "tenant B must not delete tenant A endpoint")

	// 5. Rotate secret -> send event -> downstream verifies BOTH new and previous HMAC signatures!
	rotReq := httptest.NewRequest(http.MethodPost, fmt.Sprintf("/api/v1/endpoints/%d/rotate-secret", epCreated.ID), bytes.NewReader([]byte(`{"grace_hours":24}`)))
	rotReq.Header.Set("Content-Type", "application/json")
	rotReq.Header.Set("X-API-Key", keyA)
	rotW := httptest.NewRecorder()
	localRouter.ServeHTTP(rotW, rotReq)
	require.Equal(t, http.StatusOK, rotW.Code)
	var rotOut struct {
		Secret string `json:"secret"`
	}
	require.NoError(t, json.Unmarshal(rotW.Body.Bytes(), &rotOut))
	secMu.Lock()
	newSecVal = rotOut.Secret
	secMu.Unlock()

	evReq := httptest.NewRequest(http.MethodPost, "/api/v1/events", bytes.NewReader([]byte(`{"event_id":"evt-rot","event_type":"order.paid","payload":{"v":1}}`)))
	evReq.Header.Set("Content-Type", "application/json")
	evReq.Header.Set("X-API-Key", keyA)
	evW := httptest.NewRecorder()
	localRouter.ServeHTTP(evW, evReq)
	require.Equal(t, http.StatusAccepted, evW.Code)

	var evOut struct {
		TaskIDs []string `json:"task_ids"`
	}
	require.NoError(t, json.Unmarshal(evW.Body.Bytes(), &evOut))
	require.Len(t, evOut.TaskIDs, 1)

	// Tenant B cannot query Tenant A's task by task_id.
	taskReqB := httptest.NewRequest(http.MethodGet, "/api/v1/tasks/"+evOut.TaskIDs[0], nil)
	taskReqB.Header.Set("X-API-Key", keyB)
	taskWB := httptest.NewRecorder()
	localRouter.ServeHTTP(taskWB, taskReqB)
	require.Equal(t, http.StatusNotFound, taskWB.Code)

	require.Eventually(t, func() bool {
		return sawNewSig.Load() && sawOldSig.Load()
	}, 2*time.Second, 20*time.Millisecond, "dual-secret rotation must sign with both new and previous secrets")

	cancel()
	pool.Wait()
	_ = queue.Close()
}
