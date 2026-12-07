package dispatcher

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// Bulkhead enforces a per-endpoint in-flight concurrency cap using per-endpoint semaphores with a short wait.
// Fast/healthy endpoints (e.g. 1ms latency) release slots well within the short wait (zero false deferrals),
// while slow/hanging endpoints (e.g. 200ms-3s) fail to release within the wait and defer cleanly so they
// cannot monopolize shared worker goroutines and starve healthy endpoints.
type Bulkhead struct {
	mu           sync.Mutex
	sems         map[int64]chan struct{}
	inFlight     map[int64]int
	peakInFlight map[int64]int
	defaultCap   int
	acquireWait  time.Duration
}

func NewBulkhead(defaultCap int) *Bulkhead {
	return &Bulkhead{
		sems:         make(map[int64]chan struct{}),
		inFlight:     make(map[int64]int),
		peakInFlight: make(map[int64]int),
		defaultCap:   defaultCap,
		acquireWait:  15 * time.Millisecond,
	}
}

func (b *Bulkhead) recordEnter(endpointID int64) func() {
	b.mu.Lock()
	b.inFlight[endpointID]++
	if b.inFlight[endpointID] > b.peakInFlight[endpointID] {
		b.peakInFlight[endpointID] = b.inFlight[endpointID]
	}
	b.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			b.mu.Lock()
			if b.inFlight[endpointID] > 0 {
				b.inFlight[endpointID]--
			}
			b.mu.Unlock()
		})
	}
}

func (b *Bulkhead) TryAcquire(endpointID int64, customCap int) (func(), bool) {
	capLimit := customCap
	if capLimit <= 0 {
		capLimit = b.defaultCap
	}
	if capLimit <= 0 {
		return b.recordEnter(endpointID), true
	}

	b.mu.Lock()
	sem, ok := b.sems[endpointID]
	if !ok || cap(sem) != capLimit {
		sem = make(chan struct{}, capLimit)
		b.sems[endpointID] = sem
	}
	b.mu.Unlock()

	// Fast path: non-blocking acquire.
	select {
	case sem <- struct{}{}:
		releaseMetric := b.recordEnter(endpointID)
		var once sync.Once
		return func() {
			once.Do(func() {
				<-sem
				releaseMetric()
			})
		}, true
	default:
	}

	// Short bounded wait: lets healthy ~1ms endpoints drain smoothly without false deferrals,
	// while capping slow >100ms endpoints so shared workers stay available for other tenants.
	timer := time.NewTimer(b.acquireWait)
	defer timer.Stop()
	select {
	case sem <- struct{}{}:
		releaseMetric := b.recordEnter(endpointID)
		var once sync.Once
		return func() {
			once.Do(func() {
				<-sem
				releaseMetric()
			})
		}, true
	case <-timer.C:
		return nil, false
	}
}

func (b *Bulkhead) InFlight(endpointID int64) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.inFlight[endpointID]
}

func (b *Bulkhead) PeakInFlight(endpointID int64) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.peakInFlight[endpointID]
}

var egressTokenBucketLua = redis.NewScript(`
local key = KEYS[1]
local rate = tonumber(ARGV[1])
local now_ms = tonumber(ARGV[2])
local capacity = rate

local data = redis.call("HMGET", key, "tokens", "ts")
local tokens = tonumber(data[1])
local last_ts = tonumber(data[2])

if tokens == nil then
    tokens = capacity
    last_ts = now_ms
else
    local elapsed = math.max(0, now_ms - last_ts) / 1000.0
    tokens = math.min(capacity, tokens + elapsed * rate)
    last_ts = now_ms
end

if tokens < 1.0 then
    redis.call("HMSET", key, "tokens", tokens, "ts", last_ts)
    redis.call("PEXPIRE", key, 5000)
    return 0
end

tokens = tokens - 1.0
redis.call("HMSET", key, "tokens", tokens, "ts", last_ts)
redis.call("PEXPIRE", key, 5000)
return 1
`)

type EgressLimiter struct {
	rdb   *redis.Client
	mu    sync.Mutex
	local map[int64]*localBucket
}

type localBucket struct {
	tokens float64
	last   time.Time
}

func NewEgressLimiter(rdb *redis.Client) *EgressLimiter {
	return &EgressLimiter{
		rdb:   rdb,
		local: make(map[int64]*localBucket),
	}
}

func (l *EgressLimiter) Allow(ctx context.Context, endpointID int64, ratePerSec int) bool {
	if l == nil || ratePerSec <= 0 {
		return true
	}
	if l.rdb != nil {
		key := fmt.Sprintf("hookrelay:egress:%d", endpointID)
		res, err := egressTokenBucketLua.Run(ctx, l.rdb, []string{key}, ratePerSec, time.Now().UnixMilli()).Int()
		if err == nil {
			return res == 1
		}
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	b, ok := l.local[endpointID]
	if !ok {
		b = &localBucket{tokens: float64(ratePerSec), last: now}
		l.local[endpointID] = b
	}
	elapsed := now.Sub(b.last).Seconds()
	if elapsed > 0 {
		b.tokens += elapsed * float64(ratePerSec)
		if b.tokens > float64(ratePerSec) {
			b.tokens = float64(ratePerSec)
		}
		b.last = now
	}
	if b.tokens < 1.0 {
		return false
	}
	b.tokens -= 1.0
	return true
}
