package scheduler

import (
	"context"
	"encoding/json"
	"log/slog"
	"math"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Kaleidoscope-code/hookrelay/internal/model"
)

// ClaimedItem represents a leased due retry item that MUST be explicitly Ack'd ONLY AFTER
// durable handoff (requeue) succeeds; otherwise its lease expires and it becomes visible again.
type ClaimedItem struct {
	Task  model.DeliveryTask
	Token string
}

type DelayQueue interface {
	Schedule(ctx context.Context, task model.DeliveryTask, readyAt time.Time) error
	ClaimDue(ctx context.Context, now time.Time, leaseDuration time.Duration, limit int) ([]ClaimedItem, error)
	Ack(ctx context.Context, token string) error
}

func ComputeBackoff(attempt int, base, maxDelay time.Duration) time.Duration {
	if attempt <= 1 {
		attempt = 1
	}
	if base <= 0 {
		base = 2 * time.Second
	}
	if maxDelay <= 0 {
		maxDelay = 60 * time.Second
	}
	raw := float64(base) * math.Pow(2, float64(attempt-1))
	if raw > float64(maxDelay) {
		raw = float64(maxDelay)
	}
	jitterFactor := 0.75 + rand.Float64()*0.5
	return time.Duration(raw * jitterFactor)
}

// claimDueLeaseLua atomically finds up to LIMIT due items and bumps their ZSET score to (now + leaseMs)
// WITHOUT deleting them. Concurrent pollers will never double-claim, and if downstream requeue fails
// or the process crashes before Ack, the item automatically becomes due again once the lease expires.
var claimDueLeaseLua = redis.NewScript(`
local key = KEYS[1]
local now = tonumber(ARGV[1])
local lease_until = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])

local items = redis.call("ZRANGEBYSCORE", key, "-inf", now, "LIMIT", 0, limit)
for i = 1, #items do
    redis.call("ZADD", key, lease_until, items[i])
end
return items
`)

type RedisDelayQueue struct {
	rdb *redis.Client
	key string
}

func NewRedisDelayQueue(rdb *redis.Client, key string) *RedisDelayQueue {
	if key == "" {
		key = "hookrelay:retry:zset"
	}
	return &RedisDelayQueue{rdb: rdb, key: key}
}

func (q *RedisDelayQueue) Schedule(ctx context.Context, task model.DeliveryTask, readyAt time.Time) error {
	b, err := json.Marshal(task)
	if err != nil {
		return err
	}
	return q.rdb.ZAdd(ctx, q.key, redis.Z{
		Score:  float64(readyAt.UnixMilli()),
		Member: string(b),
	}).Err()
}

func (q *RedisDelayQueue) ClaimDue(ctx context.Context, now time.Time, leaseDuration time.Duration, limit int) ([]ClaimedItem, error) {
	if limit <= 0 {
		limit = 50
	}
	if leaseDuration <= 0 {
		leaseDuration = 10 * time.Second
	}
	leaseUntil := now.Add(leaseDuration).UnixMilli()
	raw, err := claimDueLeaseLua.Run(ctx, q.rdb, []string{q.key}, now.UnixMilli(), leaseUntil, limit).StringSlice()
	if err != nil {
		return nil, err
	}
	out := make([]ClaimedItem, 0, len(raw))
	for _, s := range raw {
		var t model.DeliveryTask
		if uErr := json.Unmarshal([]byte(s), &t); uErr == nil {
			out = append(out, ClaimedItem{Task: t, Token: s})
		}
	}
	return out, nil
}

func (q *RedisDelayQueue) Ack(ctx context.Context, token string) error {
	if token == "" {
		return nil
	}
	return q.rdb.ZRem(ctx, q.key, token).Err()
}

// MemoryDelayQueue implements the exact same non-destructive lease-and-ack semantics in memory.
type MemoryDelayQueue struct {
	mu    sync.Mutex
	seq   int64
	items map[string]*memItem
}

type memItem struct {
	token   string
	task    model.DeliveryTask
	readyAt time.Time
}

func NewMemoryDelayQueue() *MemoryDelayQueue {
	return &MemoryDelayQueue{items: make(map[string]*memItem)}
}

func (q *MemoryDelayQueue) Schedule(_ context.Context, task model.DeliveryTask, readyAt time.Time) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.seq++
	tok := task.TaskID + ":" + time.Now().Format("150405.000000000") + ":" + string(rune('a'+q.seq%26))
	q.items[tok] = &memItem{token: tok, task: task, readyAt: readyAt}
	return nil
}

func (q *MemoryDelayQueue) ClaimDue(_ context.Context, now time.Time, leaseDuration time.Duration, limit int) ([]ClaimedItem, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if limit <= 0 {
		limit = 50
	}
	if leaseDuration <= 0 {
		leaseDuration = 5 * time.Second
	}
	var out []ClaimedItem
	for _, it := range q.items {
		if !it.readyAt.After(now) && len(out) < limit {
			// Extend lease without deleting; item stays recoverable if requeue fails before Ack.
			it.readyAt = now.Add(leaseDuration)
			out = append(out, ClaimedItem{Task: it.task, Token: it.token})
		}
	}
	return out, nil
}

func (q *MemoryDelayQueue) Ack(_ context.Context, token string) error {
	q.mu.Lock()
	delete(q.items, token)
	q.mu.Unlock()
	return nil
}

// DrainOnce claims due items, requeues each to the dispatch queue, and ONLY calls Ack on items whose requeue succeeded.
func DrainOnce(ctx context.Context, dq DelayQueue, requeue func(context.Context, model.DeliveryTask) error, lease time.Duration, log *slog.Logger) int {
	claimed, err := dq.ClaimDue(ctx, time.Now().UTC(), lease, 100)
	if err != nil {
		if ctx.Err() == nil && log != nil {
			log.Error("delay queue claim failed", "err", err)
		}
		return 0
	}
	requeued := 0
	for _, item := range claimed {
		if err := requeue(ctx, item.Task); err != nil {
			// Do NOT Ack! Item remains leased in delay queue and will reappear automatically after lease expires.
			if log != nil {
				log.Warn("requeue due task failed, preserving item in delay queue until lease expires",
					"task_id", item.Task.TaskID, "err", err)
			}
			continue
		}
		if err := dq.Ack(ctx, item.Token); err != nil && log != nil {
			log.Warn("delay queue ack failed", "task_id", item.Task.TaskID, "err", err)
		}
		requeued++
	}
	return requeued
}

func RunPoller(ctx context.Context, dq DelayQueue, requeue func(context.Context, model.DeliveryTask) error, interval, lease time.Duration, log *slog.Logger) {
	if interval <= 0 {
		interval = 250 * time.Millisecond
	}
	if lease <= 0 {
		lease = 5 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			DrainOnce(ctx, dq, requeue, lease, log)
		}
	}
}
