package cache

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/Kaleidoscope-code/hookrelay/internal/model"
	"github.com/Kaleidoscope-code/hookrelay/pkg/metrics"
)

func TestEndpointMultilevelCacheL1L2AndInvalidation(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()

	reg := metrics.New()
	c := NewEndpointCache(rdb, 60*time.Millisecond, time.Minute, reg)
	ctx := context.Background()

	var dbCalls atomic.Int64
	loader := func(_ context.Context, appID int64) ([]model.Endpoint, error) {
		dbCalls.Add(1)
		time.Sleep(15 * time.Millisecond)
		return []model.Endpoint{{ID: 1, AppID: appID, URL: "http://example.com/hook", Enabled: true}}, nil
	}

	// 1. 20 concurrent cold misses -> singleflight coalesces to 1 DB call.
	var wg sync.WaitGroup
	wg.Add(20)
	for i := 0; i < 20; i++ {
		go func() {
			defer wg.Done()
			eps, err := c.GetEndpoints(ctx, 7, loader)
			require.NoError(t, err)
			require.Len(t, eps, 1)
		}()
	}
	wg.Wait()
	require.Equal(t, int64(1), dbCalls.Load())

	// 2. Immediate read hits L1 local cache.
	_, err := c.GetEndpoints(ctx, 7, loader)
	require.NoError(t, err)
	require.GreaterOrEqual(t, reg.CacheL1Hits.Load(), int64(1))

	// 3. After L1 expires -> hits L2 Redis without touching DB.
	time.Sleep(80 * time.Millisecond)
	_, err = c.GetEndpoints(ctx, 7, loader)
	require.NoError(t, err)
	require.Equal(t, int64(1), reg.CacheL2Hits.Load())
	require.Equal(t, int64(1), dbCalls.Load())

	// 4. Invalidate clears both L1 and L2 -> next read reloads DB.
	c.Invalidate(ctx, 7)
	_, err = c.GetEndpoints(ctx, 7, loader)
	require.NoError(t, err)
	require.Equal(t, int64(2), dbCalls.Load())
}
