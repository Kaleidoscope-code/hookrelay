package scheduler

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/Kaleidoscope-code/hookrelay/internal/model"
)

func TestRedisDelayQueueLeaseConcurrencyAndRequeueFailureRecovery(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()

	dq := NewRedisDelayQueue(rdb, "test:retry:zset")
	ctx := context.Background()
	now := time.Now().UTC()

	const totalDue = 40
	for i := 0; i < totalDue; i++ {
		err := dq.Schedule(ctx, model.DeliveryTask{
			TaskID:  fmt.Sprintf("due-%d", i),
			EventID: fmt.Sprintf("evt-%d", i),
		}, now.Add(-time.Second))
		require.NoError(t, err)
	}
	for i := 0; i < 5; i++ {
		require.NoError(t, dq.Schedule(ctx, model.DeliveryTask{TaskID: fmt.Sprintf("future-%d", i)}, now.Add(time.Minute)))
	}

	// 1. 15 concurrent pollers claim due items -> Lua lease guarantees strictly ONCE claimed per task.
	var (
		mu   sync.Mutex
		seen = make(map[string]int)
		wg   sync.WaitGroup
	)
	wg.Add(15)
	for i := 0; i < 15; i++ {
		go func() {
			defer wg.Done()
			items, err := dq.ClaimDue(ctx, now, 10*time.Second, 10)
			require.NoError(t, err)
			mu.Lock()
			for _, it := range items {
				seen[it.Task.TaskID]++
				require.NoError(t, dq.Ack(ctx, it.Token))
			}
			mu.Unlock()
		}()
	}
	wg.Wait()
	for {
		rest, err := dq.ClaimDue(ctx, now, 10*time.Second, 20)
		require.NoError(t, err)
		if len(rest) == 0 {
			break
		}
		for _, it := range rest {
			seen[it.Task.TaskID]++
			require.NoError(t, dq.Ack(ctx, it.Token))
		}
	}
	require.Len(t, seen, totalDue)
	for id, cnt := range seen {
		require.Equal(t, 1, cnt, "task %s claimed %d times", id, cnt)
	}

	// 2. Requeue failure recovery: when requeue fails, DrainOnce does NOT Ack; after lease expires, task is reclaimed and succeeds!
	require.NoError(t, dq.Schedule(ctx, model.DeliveryTask{TaskID: "survive-outage"}, time.Now().UTC().Add(-time.Second)))

	n1 := DrainOnce(ctx, dq, func(_ context.Context, _ model.DeliveryTask) error {
		return errors.New("kafka temporarily unreachable")
	}, 60*time.Millisecond, nil)
	require.Equal(t, 0, n1)

	// Wait for lease to expire -> item automatically becomes claimable again!
	time.Sleep(90 * time.Millisecond)
	var recovered []string
	n2 := DrainOnce(ctx, dq, func(_ context.Context, task model.DeliveryTask) error {
		recovered = append(recovered, task.TaskID)
		return nil
	}, 60*time.Millisecond, nil)
	require.Equal(t, 1, n2)
	require.Equal(t, []string{"survive-outage"}, recovered)
}
