package dispatcher

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/Kaleidoscope-code/hookrelay/internal/batcher"
	"github.com/Kaleidoscope-code/hookrelay/internal/breaker"
	"github.com/Kaleidoscope-code/hookrelay/internal/model"
	"github.com/Kaleidoscope-code/hookrelay/internal/mq"
	"github.com/Kaleidoscope-code/hookrelay/internal/scheduler"
	"github.com/Kaleidoscope-code/hookrelay/pkg/hmacsig"
	"github.com/Kaleidoscope-code/hookrelay/pkg/metrics"
	"github.com/Kaleidoscope-code/hookrelay/pkg/netguard"
)

// TaskStore abstracts durable delivery task state transitions for clean unit/fault testing.
type TaskStore interface {
	GetTaskByID(ctx context.Context, taskID string) (*model.DeliveryTaskRecord, error)
	ClaimDueTasks(ctx context.Context, now time.Time, leaseDuration time.Duration, limit int) ([]model.DeliveryTaskRecord, error)
	ReleaseTaskLease(ctx context.Context, taskID string) error
	MarkTaskSucceeded(ctx context.Context, taskID string, attempt int) error
	MarkTaskRetryWait(ctx context.Context, taskID string, attempt int, nextRunAt time.Time, lastErr string) error
	MarkTaskDeadWithDLQ(ctx context.Context, dl *model.DeadLetter) error
	InsertAttemptSingle(ctx context.Context, attempt *model.DeliveryAttempt) error
}

type Options struct {
	Workers             int
	DefaultTimeout      time.Duration
	BaseRetryDelay      time.Duration
	MaxRetryDelay       time.Duration
	DefaultMaxRetries   int
	LeaseDuration       time.Duration
	SweeperInterval     time.Duration
	DefaultMaxInFlight  int
	AllowPrivateNet     bool
	MaxIdleConns        int
	MaxIdleConnsPerHost int

	// Benchmark decomposition toggles:
	// DisableKeepAlive reproduces V1 unpooled HTTP clients;
	// SyncSingleInsert reproduces V1 per-delivery single-row DB logging.
	DisableKeepAlive bool
	SyncSingleInsert bool
	// SkipTaskStateUpdates is used ONLY by synthetic micro-benchmarks that inject tasks directly without pre-inserted DB rows.
	SkipTaskStateUpdates bool
}

type Pool struct {
	opts       Options
	queue      mq.TaskQueue
	delayQueue scheduler.DelayQueue
	store      TaskStore
	breaker    *breaker.Manager
	bulkhead   *Bulkhead
	egress     *EgressLimiter
	batcher    *batcher.LogBatcher
	metrics    *metrics.Registry
	httpClient *http.Client
	log        *slog.Logger

	tasksCh chan mq.Envelope
	wg      sync.WaitGroup
}

func NewPool(
	opts Options,
	queue mq.TaskQueue,
	delayQueue scheduler.DelayQueue,
	store TaskStore,
	cb *breaker.Manager,
	egress *EgressLimiter,
	logBatcher *batcher.LogBatcher,
	m *metrics.Registry,
	log *slog.Logger,
) *Pool {
	if opts.Workers <= 0 {
		opts.Workers = 16
	}
	if opts.DefaultTimeout <= 0 {
		opts.DefaultTimeout = 3 * time.Second
	}
	if opts.DefaultMaxRetries <= 0 {
		opts.DefaultMaxRetries = 4
	}
	if opts.LeaseDuration <= 0 {
		opts.LeaseDuration = 30 * time.Second
	}
	if opts.SweeperInterval <= 0 {
		opts.SweeperInterval = 500 * time.Millisecond
	}
	if opts.MaxIdleConns <= 0 {
		opts.MaxIdleConns = 256
	}
	if opts.MaxIdleConnsPerHost <= 0 {
		opts.MaxIdleConnsPerHost = 64
	}

	dialer := &net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}
	transport := &http.Transport{
		DialContext:           netguard.SafeDialContext(dialer, opts.AllowPrivateNet),
		MaxIdleConns:          opts.MaxIdleConns,
		MaxIdleConnsPerHost:   opts.MaxIdleConnsPerHost,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   3 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}

	return &Pool{
		opts:       opts,
		queue:      queue,
		delayQueue: delayQueue,
		store:      store,
		breaker:    cb,
		bulkhead:   NewBulkhead(opts.DefaultMaxInFlight),
		egress:     egress,
		batcher:    logBatcher,
		metrics:    m,
		httpClient: &http.Client{
			Transport:     transport,
			CheckRedirect: netguard.NoRedirect,
		},
		log:     log,
		tasksCh: make(chan mq.Envelope, opts.Workers*8),
	}
}

func (p *Pool) Bulkhead() *Bulkhead { return p.bulkhead }

func (p *Pool) Start(ctx context.Context) {
	for i := 0; i < p.opts.Workers; i++ {
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			for env := range p.tasksCh {
				p.handleEnvelope(env)
			}
		}()
	}

	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		defer close(p.tasksCh)
		_ = p.queue.Consume(ctx, p.tasksCh)
	}()
}

// SweepOnce claims durable PENDING, due RETRY_WAIT, and lease-expired DISPATCHED tasks and enqueues them.
// Guarantees zero loss after partial fan-out failures, queue outages, or worker crashes.
func (p *Pool) SweepOnce(ctx context.Context) int {
	if p.store == nil || p.opts.SkipTaskStateUpdates {
		return 0
	}
	claimed, err := p.store.ClaimDueTasks(ctx, time.Now().UTC(), p.opts.LeaseDuration, 100)
	if err != nil {
		if ctx.Err() == nil && p.log != nil {
			p.log.Error("task lease sweep failed", "err", err)
		}
		return 0
	}
	published := 0
	for _, rec := range claimed {
		if err := p.queue.Enqueue(ctx, rec.ToQueueTask()); err != nil {
			// Revert lease immediately so the next sweep retries cleanly without waiting for lease expiry.
			_ = p.store.ReleaseTaskLease(context.Background(), rec.TaskID)
			if p.log != nil {
				p.log.Warn("enqueue swept task failed, lease released for retry", "task_id", rec.TaskID, "err", err)
			}
			continue
		}
		if p.metrics != nil {
			p.metrics.LeaseRecovered.Add(1)
		}
		published++
	}
	return published
}

func (p *Pool) RunLeaseSweeper(ctx context.Context) {
	ticker := time.NewTicker(p.opts.SweeperInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.SweepOnce(ctx)
		}
	}
}

func (p *Pool) Wait() { p.wg.Wait() }

func (p *Pool) handleEnvelope(env mq.Envelope) {
	task := env.Task
	ack := env.Ack
	if ack == nil {
		ack = func() {}
	}

	if p.metrics != nil {
		p.metrics.DispatchedTotal.Add(1)
		p.metrics.InFlightWorkers.Add(1)
		defer p.metrics.InFlightWorkers.Add(-1)
	}

	// Idempotency guard against redelivery after crash: if DB already records SUCCEEDED, ack & skip.
	if p.store != nil && !p.opts.SkipTaskStateUpdates {
		if rec, err := p.store.GetTaskByID(context.Background(), task.TaskID); err == nil && rec != nil {
			if rec.Status == model.TaskStatusSucceeded {
				ack()
				return
			}
			if rec.Attempt > task.Attempt {
				task.Attempt = rec.Attempt
			}
		}
	}

	maxRetries := task.MaxRetries
	if maxRetries <= 0 {
		maxRetries = p.opts.DefaultMaxRetries
	}

	// 1. Per-endpoint bulkhead concurrency cap (protects healthy endpoints from slow endpoints BEFORE breaker trips).
	releaseBulkhead, ok := p.bulkhead.TryAcquire(task.EndpointID, task.MaxInFlight)
	if !ok {
		if p.metrics != nil {
			p.metrics.BulkheadDeferred.Add(1)
		}
		p.deferWithoutConsumingAttempt(task, ack, 150*time.Millisecond, "per-endpoint max_in_flight reached")
		return
	}
	defer releaseBulkhead()

	// 2. Per-endpoint egress rate limit (smoothly defers excess traffic to delay queue without failing).
	if p.egress != nil && task.RateLimitPerSec > 0 && !p.egress.Allow(context.Background(), task.EndpointID, task.RateLimitPerSec) {
		if p.metrics != nil {
			p.metrics.RateLimitDeferred.Add(1)
		}
		p.deferWithoutConsumingAttempt(task, ack, 200*time.Millisecond, "per-endpoint egress rate limit deferred")
		return
	}

	// 3. Per-endpoint three-state circuit breaker check.
	if p.breaker != nil && !p.breaker.Allow(task.EndpointID) {
		if p.metrics != nil {
			p.metrics.CircuitRejected.Add(1)
		}
		task.Attempt++
		p.recordAttempt(model.DeliveryAttempt{
			TaskID:      task.TaskID,
			AppID:       task.AppID,
			EventID:     task.EventID,
			EndpointID:  task.EndpointID,
			EndpointURL: task.EndpointURL,
			Attempt:     task.Attempt,
			Status:      model.DeliveryStatusCircuitOpen,
			ErrorMsg:    "endpoint circuit breaker open, deferred for retry",
			CreatedAt:   time.Now().UTC(),
		})
		if p.persistRetryOrDLQ(task, maxRetries, "circuit breaker open") {
			ack()
		}
		return
	}

	// 4. Execute signed outbound HTTP POST with stable X-Hook-Task-ID & X-Hook-Event-ID.
	task.Attempt++
	timeout := p.opts.DefaultTimeout
	if task.TimeoutMs > 0 {
		timeout = time.Duration(task.TimeoutMs) * time.Millisecond
	}
	reqCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	start := time.Now()
	statusCode, err := p.deliverHTTP(reqCtx, task)
	latencyMs := time.Since(start).Milliseconds()

	if err == nil && statusCode >= 200 && statusCode < 300 {
		if p.breaker != nil {
			p.breaker.RecordSuccess(task.EndpointID)
		}
		if p.store != nil && !p.opts.SkipTaskStateUpdates {
			if mErr := p.store.MarkTaskSucceeded(context.Background(), task.TaskID, task.Attempt); mErr != nil {
				if p.log != nil {
					p.log.Error("failed to persist SUCCEEDED state; withholding ack for lease recovery", "task_id", task.TaskID, "err", mErr)
				}
				return
			}
		}
		ack()
		if p.metrics != nil {
			p.metrics.DeliveredSuccess.Add(1)
		}
		p.recordAttempt(model.DeliveryAttempt{
			TaskID:      task.TaskID,
			AppID:       task.AppID,
			EventID:     task.EventID,
			EndpointID:  task.EndpointID,
			EndpointURL: task.EndpointURL,
			Attempt:     task.Attempt,
			Status:      model.DeliveryStatusSuccess,
			HTTPStatus:  statusCode,
			LatencyMs:   latencyMs,
			CreatedAt:   time.Now().UTC(),
		})
		return
	}

	// 5. Failure / timeout path: persist durable RETRY_WAIT or DEAD+DLQ FIRST, and ONLY Ack if persistence succeeds!
	if p.breaker != nil {
		p.breaker.RecordFailure(task.EndpointID)
	}
	if p.metrics != nil {
		p.metrics.DeliveredFailed.Add(1)
	}

	errMsg := ""
	if err != nil {
		errMsg = err.Error()
	} else {
		errMsg = fmt.Sprintf("non-2xx response status: %d", statusCode)
	}
	if len(errMsg) > 480 {
		errMsg = errMsg[:480]
	}

	nextStatus := model.DeliveryStatusRetrying
	if task.Attempt >= maxRetries {
		nextStatus = model.DeliveryStatusDead
	}

	p.recordAttempt(model.DeliveryAttempt{
		TaskID:      task.TaskID,
		AppID:       task.AppID,
		EventID:     task.EventID,
		EndpointID:  task.EndpointID,
		EndpointURL: task.EndpointURL,
		Attempt:     task.Attempt,
		Status:      nextStatus,
		HTTPStatus:  statusCode,
		LatencyMs:   latencyMs,
		ErrorMsg:    errMsg,
		CreatedAt:   time.Now().UTC(),
	})

	if p.persistRetryOrDLQ(task, maxRetries, errMsg) {
		ack()
	}
}

func (p *Pool) deferWithoutConsumingAttempt(task model.DeliveryTask, ack func(), delay time.Duration, reason string) {
	readyAt := time.Now().UTC().Add(delay)
	if p.store != nil && !p.opts.SkipTaskStateUpdates {
		if err := p.store.MarkTaskRetryWait(context.Background(), task.TaskID, task.Attempt, readyAt, reason); err != nil {
			return
		}
	}
	if p.delayQueue != nil {
		_ = p.delayQueue.Schedule(context.Background(), task, readyAt)
	}
	ack()
}

// persistRetryOrDLQ returns true iff durable state handoff succeeded and it is safe to Ack the Kafka/queue offset.
func (p *Pool) persistRetryOrDLQ(task model.DeliveryTask, maxRetries int, lastErr string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if task.Attempt >= maxRetries {
		if p.store != nil && !p.opts.SkipTaskStateUpdates {
			err := p.store.MarkTaskDeadWithDLQ(ctx, &model.DeadLetter{
				TaskID:      task.TaskID,
				AppID:       task.AppID,
				EventID:     task.EventID,
				EndpointID:  task.EndpointID,
				EndpointURL: task.EndpointURL,
				Secret:      task.Secret,
				EventType:   task.EventType,
				Payload:     task.Payload,
				Attempts:    task.Attempt,
				MaxRetries:  maxRetries,
				TimeoutMs:   task.TimeoutMs,
				LastError:   lastErr,
				Status:      model.DLQStatusDead,
			})
			if err != nil {
				// Do NOT Ack! Durable DLQ persistence failed; lease expiry/redelivery will retry cleanly.
				if p.log != nil {
					p.log.Error("failed to persist dead letter, withholding ack for recovery", "task_id", task.TaskID, "err", err)
				}
				return false
			}
		}
		if p.metrics != nil {
			p.metrics.DLQTotal.Add(1)
		}
		return true
	}

	delay := scheduler.ComputeBackoff(task.Attempt, p.opts.BaseRetryDelay, p.opts.MaxRetryDelay)
	readyAt := time.Now().UTC().Add(delay)

	if p.store != nil && !p.opts.SkipTaskStateUpdates {
		if err := p.store.MarkTaskRetryWait(ctx, task.TaskID, task.Attempt, readyAt, lastErr); err != nil {
			if p.log != nil {
				p.log.Error("failed to persist RETRY_WAIT state, withholding ack", "task_id", task.TaskID, "err", err)
			}
			return false
		}
	}
	if p.delayQueue != nil {
		if err := p.delayQueue.Schedule(ctx, task, readyAt); err != nil && p.log != nil {
			// Task is already durable in delivery_tasks (RETRY_WAIT), so the lease sweeper will still recover it!
			p.log.Warn("delay queue schedule failed; DB sweeper will recover task at next_run_at", "task_id", task.TaskID, "err", err)
		}
	}
	if p.metrics != nil {
		p.metrics.RetryScheduled.Add(1)
	}
	return true
}

func (p *Pool) deliverHTTP(ctx context.Context, task model.DeliveryTask) (int, error) {
	body := []byte(task.Payload)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, task.EndpointURL, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	ts := time.Now().UTC().Unix()
	sig := hmacsig.Sign(task.Secret, ts, task.EventID, body)

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "HookRelay/2.0")
	req.Header.Set(hmacsig.HeaderTimestamp, fmt.Sprintf("%d", ts))
	req.Header.Set(hmacsig.HeaderEventID, task.EventID)
	req.Header.Set(hmacsig.HeaderTaskID, task.TaskID)
	req.Header.Set(hmacsig.HeaderSignature, sig)

	// Dual-secret zero-downtime rotation window: also attach previous signature if not expired.
	if task.PreviousSecret != "" && task.PreviousSecretExpiresAt != nil && time.Now().UTC().Before(*task.PreviousSecretExpiresAt) {
		req.Header.Set(hmacsig.HeaderSignatureOld, hmacsig.Sign(task.PreviousSecret, ts, task.EventID, body))
	}

	client := p.httpClient
	if p.opts.DisableKeepAlive {
		dialer := &net.Dialer{Timeout: 2 * time.Second}
		client = &http.Client{
			Transport: &http.Transport{
				DialContext:       netguard.SafeDialContext(dialer, p.opts.AllowPrivateNet),
				DisableKeepAlives: true,
			},
			CheckRedirect: netguard.NoRedirect,
		}
	}

	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	return resp.StatusCode, nil
}

func (p *Pool) recordAttempt(a model.DeliveryAttempt) {
	if p.opts.SyncSingleInsert || p.batcher == nil {
		if p.store != nil {
			_ = p.store.InsertAttemptSingle(context.Background(), &a)
		}
		return
	}
	p.batcher.Enqueue(a)
}
