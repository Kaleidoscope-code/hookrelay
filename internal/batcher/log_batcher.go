package batcher

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/Kaleidoscope-code/hookrelay/internal/model"
	"github.com/Kaleidoscope-code/hookrelay/pkg/metrics"
)

type FlushFunc func(ctx context.Context, batch []model.DeliveryAttempt) error

// LogBatcher buffers observability delivery attempt logs in a Go channel and flushes them in batches.
// Delivery reliability lives in the durable delivery_tasks & dead_letters tables — completely decoupled
// from LogBatcher. On transient DB errors, LogBatcher retries with backoff and honestly accounts for any
// rows dropped after retries exhaust via metrics.BatchFailedFlushes and metrics.BatchDroppedRows.
type LogBatcher struct {
	ch            chan model.DeliveryAttempt
	batchSize     int
	flushInterval time.Duration
	maxRetries    int
	retryBackoff  time.Duration
	flushFn       FlushFunc
	metrics       *metrics.Registry
	log           *slog.Logger

	wg        sync.WaitGroup
	closeOnce sync.Once
	mu        sync.RWMutex
	closed    bool
}

func NewLogBatcher(bufferSize, batchSize int, flushInterval time.Duration, flushFn FlushFunc, m *metrics.Registry, log *slog.Logger) *LogBatcher {
	if bufferSize <= 0 {
		bufferSize = 4096
	}
	if batchSize <= 0 {
		batchSize = 100
	}
	if flushInterval <= 0 {
		flushInterval = 150 * time.Millisecond
	}
	b := &LogBatcher{
		ch:            make(chan model.DeliveryAttempt, bufferSize),
		batchSize:     batchSize,
		flushInterval: flushInterval,
		maxRetries:    3,
		retryBackoff:  50 * time.Millisecond,
		flushFn:       flushFn,
		metrics:       m,
		log:           log,
	}
	b.wg.Add(1)
	go b.loop()
	return b
}

func (b *LogBatcher) Enqueue(attempt model.DeliveryAttempt) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return
	}
	select {
	case b.ch <- attempt:
	default:
		if b.metrics != nil {
			b.metrics.BatchDroppedRows.Add(1)
		}
	}
}

func (b *LogBatcher) loop() {
	defer b.wg.Done()

	buf := make([]model.DeliveryAttempt, 0, b.batchSize)
	ticker := time.NewTicker(b.flushInterval)
	defer ticker.Stop()

	flush := func() {
		if len(buf) == 0 {
			return
		}
		batchCopy := make([]model.DeliveryAttempt, len(buf))
		copy(batchCopy, buf)
		buf = buf[:0]

		var lastErr error
		for attempt := 1; attempt <= b.maxRetries; attempt++ {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err := b.flushFn(ctx, batchCopy)
			cancel()
			if err == nil {
				if b.metrics != nil {
					b.metrics.BatchFlushedRows.Add(int64(len(batchCopy)))
					b.metrics.BatchFlushOps.Add(1)
				}
				return
			}
			lastErr = err
			if attempt < b.maxRetries {
				time.Sleep(time.Duration(attempt) * b.retryBackoff)
			}
		}

		// Exhausted retries: record honest drop accounting rather than claiming zero loss.
		if b.metrics != nil {
			b.metrics.BatchFailedFlushes.Add(1)
			b.metrics.BatchDroppedRows.Add(int64(len(batchCopy)))
		}
		if b.log != nil {
			b.log.Error("audit log batch dropped after retries exhausted",
				"dropped_rows", len(batchCopy), "err", lastErr)
		}
	}

	for {
		select {
		case item, ok := <-b.ch:
			if !ok {
				flush()
				return
			}
			buf = append(buf, item)
			if len(buf) >= b.batchSize {
				flush()
			}
		case <-ticker.C:
			flush()
		}
	}
}

// Close closes the channel and waits for all buffered audit logs to attempt flush.
// Returns total dropped audit rows observed during lifetime.
func (b *LogBatcher) Close() int64 {
	b.closeOnce.Do(func() {
		b.mu.Lock()
		b.closed = true
		close(b.ch)
		b.mu.Unlock()
	})
	b.wg.Wait()
	if b.metrics != nil {
		return b.metrics.BatchDroppedRows.Load()
	}
	return 0
}
