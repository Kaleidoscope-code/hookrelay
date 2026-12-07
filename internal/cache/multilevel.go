package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"

	"github.com/Kaleidoscope-code/hookrelay/internal/model"
	"github.com/Kaleidoscope-code/hookrelay/pkg/metrics"
)

type l1Item struct {
	endpoints []model.Endpoint
	expiresAt time.Time
}

// EndpointCache implements a two-level cache (L1 in-process RWMutex + L2 Redis + singleflight DB fallback)
// for high-frequency tenant endpoint subscription lookups on the ingestion hot path.
type EndpointCache struct {
	mu      sync.RWMutex
	l1      map[int64]l1Item
	l1TTL   time.Duration
	rdb     *redis.Client
	l2TTL   time.Duration
	sf      singleflight.Group
	metrics *metrics.Registry
}

func NewEndpointCache(rdb *redis.Client, l1TTL, l2TTL time.Duration, m *metrics.Registry) *EndpointCache {
	if l1TTL <= 0 {
		l1TTL = 5 * time.Second
	}
	if l2TTL <= 0 {
		l2TTL = 2 * time.Minute
	}
	return &EndpointCache{
		l1:      make(map[int64]l1Item),
		l1TTL:   l1TTL,
		rdb:     rdb,
		l2TTL:   l2TTL,
		metrics: m,
	}
}

func redisEndpointKey(appID int64) string {
	return fmt.Sprintf("hookrelay:eps:%d", appID)
}

func (c *EndpointCache) GetEndpoints(
	ctx context.Context,
	appID int64,
	loader func(context.Context, int64) ([]model.Endpoint, error),
) ([]model.Endpoint, error) {
	now := time.Now()

	// 1. Check L1 local in-memory cache (zero network hop).
	c.mu.RLock()
	item, ok := c.l1[appID]
	c.mu.RUnlock()
	if ok && now.Before(item.expiresAt) {
		if c.metrics != nil {
			c.metrics.CacheL1Hits.Add(1)
		}
		return item.endpoints, nil
	}

	// 2. Check L2 Redis cache.
	if c.rdb != nil {
		raw, err := c.rdb.Get(ctx, redisEndpointKey(appID)).Result()
		if err == nil {
			var eps []model.Endpoint
			if uErr := json.Unmarshal([]byte(raw), &eps); uErr == nil {
				if c.metrics != nil {
					c.metrics.CacheL2Hits.Add(1)
				}
				c.setL1(appID, eps)
				return eps, nil
			}
		}
	}

	// 3. Coalesce concurrent misses via singleflight before querying DB (with double-check inside flight).
	res, err, _ := c.sf.Do(fmt.Sprintf("app-%d", appID), func() (any, error) {
		c.mu.RLock()
		recheck, ok := c.l1[appID]
		c.mu.RUnlock()
		if ok && time.Now().Before(recheck.expiresAt) {
			if c.metrics != nil {
				c.metrics.CacheL1Hits.Add(1)
			}
			return recheck.endpoints, nil
		}
		if c.rdb != nil {
			if raw, rErr := c.rdb.Get(ctx, redisEndpointKey(appID)).Result(); rErr == nil {
				var eps []model.Endpoint
				if uErr := json.Unmarshal([]byte(raw), &eps); uErr == nil {
					if c.metrics != nil {
						c.metrics.CacheL2Hits.Add(1)
					}
					c.setL1(appID, eps)
					return eps, nil
				}
			}
		}

		if c.metrics != nil {
			c.metrics.CacheDBLoads.Add(1)
		}
		eps, loadErr := loader(ctx, appID)
		if loadErr != nil {
			return nil, loadErr
		}
		if eps == nil {
			eps = []model.Endpoint{} // cache empty subscription lists to prevent DB penetration
		}
		c.setL1(appID, eps)
		if c.rdb != nil {
			if b, mErr := json.Marshal(eps); mErr == nil {
				jitter := time.Duration(rand.Int64N(int64(c.l2TTL/5) + 1))
				_ = c.rdb.Set(ctx, redisEndpointKey(appID), b, c.l2TTL+jitter).Err()
			}
		}
		return eps, nil
	})
	if err != nil {
		return nil, err
	}
	return res.([]model.Endpoint), nil
}

func (c *EndpointCache) setL1(appID int64, eps []model.Endpoint) {
	cp := make([]model.Endpoint, len(eps))
	copy(cp, eps)
	c.mu.Lock()
	c.l1[appID] = l1Item{endpoints: cp, expiresAt: time.Now().Add(c.l1TTL)}
	c.mu.Unlock()
}

func (c *EndpointCache) Invalidate(ctx context.Context, appID int64) {
	c.mu.Lock()
	delete(c.l1, appID)
	c.mu.Unlock()
	if c.rdb != nil {
		_ = c.rdb.Del(ctx, redisEndpointKey(appID)).Err()
	}
}
