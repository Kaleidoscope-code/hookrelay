package metrics

import (
	"fmt"
	"runtime"
	"strings"
	"sync/atomic"
)

type Registry struct {
	IngestedTotal      atomic.Int64
	DeduplicatedTotal  atomic.Int64
	DispatchedTotal    atomic.Int64
	DeliveredSuccess   atomic.Int64
	DeliveredFailed    atomic.Int64
	RetryScheduled     atomic.Int64
	CircuitRejected    atomic.Int64
	BulkheadDeferred   atomic.Int64
	RateLimitDeferred  atomic.Int64
	LeaseRecovered     atomic.Int64
	DLQTotal           atomic.Int64
	DLQReplayed        atomic.Int64
	BatchFlushedRows   atomic.Int64
	BatchFlushOps      atomic.Int64
	BatchFailedFlushes atomic.Int64
	BatchDroppedRows   atomic.Int64
	InFlightWorkers    atomic.Int64
	CacheL1Hits        atomic.Int64
	CacheL2Hits        atomic.Int64
	CacheDBLoads       atomic.Int64
}

func New() *Registry { return &Registry{} }

type Snapshot struct {
	IngestedTotal      int64 `json:"ingested_total"`
	DeduplicatedTotal  int64 `json:"deduplicated_total"`
	DispatchedTotal    int64 `json:"dispatched_total"`
	DeliveredSuccess   int64 `json:"delivered_success"`
	DeliveredFailed    int64 `json:"delivered_failed"`
	RetryScheduled     int64 `json:"retry_scheduled"`
	CircuitRejected    int64 `json:"circuit_rejected"`
	BulkheadDeferred   int64 `json:"bulkhead_deferred"`
	RateLimitDeferred  int64 `json:"rate_limit_deferred"`
	LeaseRecovered     int64 `json:"lease_recovered"`
	DLQTotal           int64 `json:"dlq_total"`
	DLQReplayed        int64 `json:"dlq_replayed"`
	BatchFlushedRows   int64 `json:"batch_flushed_rows"`
	BatchFlushOps      int64 `json:"batch_flush_ops"`
	BatchFailedFlushes int64 `json:"batch_failed_flushes"`
	BatchDroppedRows   int64 `json:"batch_dropped_rows"`
	InFlightWorkers    int64 `json:"in_flight_workers"`
	CacheL1Hits        int64 `json:"cache_l1_hits"`
	CacheL2Hits        int64 `json:"cache_l2_hits"`
	CacheDBLoads       int64 `json:"cache_db_loads"`
	Goroutines         int   `json:"goroutines"`
}

func (r *Registry) Snapshot() Snapshot {
	return Snapshot{
		IngestedTotal:      r.IngestedTotal.Load(),
		DeduplicatedTotal:  r.DeduplicatedTotal.Load(),
		DispatchedTotal:    r.DispatchedTotal.Load(),
		DeliveredSuccess:   r.DeliveredSuccess.Load(),
		DeliveredFailed:    r.DeliveredFailed.Load(),
		RetryScheduled:     r.RetryScheduled.Load(),
		CircuitRejected:    r.CircuitRejected.Load(),
		BulkheadDeferred:   r.BulkheadDeferred.Load(),
		RateLimitDeferred:  r.RateLimitDeferred.Load(),
		LeaseRecovered:     r.LeaseRecovered.Load(),
		DLQTotal:           r.DLQTotal.Load(),
		DLQReplayed:        r.DLQReplayed.Load(),
		BatchFlushedRows:   r.BatchFlushedRows.Load(),
		BatchFlushOps:      r.BatchFlushOps.Load(),
		BatchFailedFlushes: r.BatchFailedFlushes.Load(),
		BatchDroppedRows:   r.BatchDroppedRows.Load(),
		InFlightWorkers:    r.InFlightWorkers.Load(),
		CacheL1Hits:        r.CacheL1Hits.Load(),
		CacheL2Hits:        r.CacheL2Hits.Load(),
		CacheDBLoads:       r.CacheDBLoads.Load(),
		Goroutines:         runtime.NumGoroutine(),
	}
}

func (r *Registry) PrometheusText() string {
	s := r.Snapshot()
	var b strings.Builder
	write := func(name, help string, val int64) {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s gauge\n%s %d\n", name, help, name, name, val)
	}
	write("hookrelay_ingested_total", "Total ingested webhook events", s.IngestedTotal)
	write("hookrelay_deduplicated_total", "Total deduplicated event_id requests", s.DeduplicatedTotal)
	write("hookrelay_dispatched_total", "Total delivery tasks dispatched", s.DispatchedTotal)
	write("hookrelay_delivered_success_total", "Total successful HTTP deliveries", s.DeliveredSuccess)
	write("hookrelay_delivered_failed_total", "Total failed HTTP deliveries", s.DeliveredFailed)
	write("hookrelay_retry_scheduled_total", "Total retries scheduled", s.RetryScheduled)
	write("hookrelay_circuit_rejected_total", "Total deliveries deferred by open circuit breaker", s.CircuitRejected)
	write("hookrelay_bulkhead_deferred_total", "Total deliveries deferred by per-endpoint concurrency bulkhead", s.BulkheadDeferred)
	write("hookrelay_ratelimit_deferred_total", "Total deliveries deferred by per-endpoint egress rate limit", s.RateLimitDeferred)
	write("hookrelay_lease_recovered_total", "Total stale/pending tasks recovered by durable lease sweeper", s.LeaseRecovered)
	write("hookrelay_dlq_total", "Total deliveries routed to dead-letter queue", s.DLQTotal)
	write("hookrelay_batch_flushed_rows_total", "Total audit attempt rows flushed in batches", s.BatchFlushedRows)
	write("hookrelay_batch_failed_flushes_total", "Total failed batch log flushes", s.BatchFailedFlushes)
	write("hookrelay_batch_dropped_rows_total", "Total audit log rows dropped after flush retries exhausted", s.BatchDroppedRows)
	write("hookrelay_in_flight_workers", "Current active delivery workers", s.InFlightWorkers)
	write("hookrelay_cache_l1_hits_total", "Endpoint local L1 cache hits", s.CacheL1Hits)
	write("hookrelay_cache_l2_hits_total", "Endpoint Redis L2 cache hits", s.CacheL2Hits)
	write("hookrelay_cache_db_loads_total", "Endpoint DB fallback loads", s.CacheDBLoads)
	write("hookrelay_goroutines", "Active Go runtime goroutines", int64(s.Goroutines))
	return b.String()
}
