package batcher

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Kaleidoscope-code/hookrelay/internal/model"
	"github.com/Kaleidoscope-code/hookrelay/pkg/metrics"
)

func TestLogBatcherRetriesTransientFailureAndAccountsDropsHonestly(t *testing.T) {
	// 1. Transient failure recovers on attempt 2 -> 0 dropped.
	reg1 := metrics.New()
	var calls atomic.Int64
	b1 := NewLogBatcher(32, 2, 20*time.Millisecond, func(_ context.Context, batch []model.DeliveryAttempt) error {
		if calls.Add(1) == 1 {
			return errors.New("temporary DB blip")
		}
		return nil
	}, reg1, nil)
	b1.retryBackoff = 10 * time.Millisecond
	b1.Enqueue(model.DeliveryAttempt{TaskID: "t1"})
	b1.Enqueue(model.DeliveryAttempt{TaskID: "t2"})
	dropped1 := b1.Close()
	require.Equal(t, int64(0), dropped1)
	require.Equal(t, int64(2), reg1.BatchFlushedRows.Load())

	// 2. Persistent DB failure honestly reports dropped rows instead of silently claiming zero loss.
	reg2 := metrics.New()
	b2 := NewLogBatcher(32, 2, 20*time.Millisecond, func(_ context.Context, batch []model.DeliveryAttempt) error {
		return errors.New("database down")
	}, reg2, nil)
	b2.retryBackoff = 5 * time.Millisecond
	b2.Enqueue(model.DeliveryAttempt{TaskID: "t3"})
	b2.Enqueue(model.DeliveryAttempt{TaskID: "t4"})
	dropped2 := b2.Close()
	require.Equal(t, int64(2), dropped2)
	require.Equal(t, int64(1), reg2.BatchFailedFlushes.Load())
	require.Equal(t, int64(2), reg2.BatchDroppedRows.Load())
}
