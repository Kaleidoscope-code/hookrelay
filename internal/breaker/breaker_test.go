package breaker

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestCircuitBreakerStateTransitionsAndIsolation(t *testing.T) {
	now := time.Now()
	mgr := NewManager(3, 10*time.Second)
	mgr.nowFn = func() time.Time { return now }

	// Endpoint 1 fails 3 times -> trips OPEN.
	for i := 0; i < 3; i++ {
		require.True(t, mgr.Allow(1))
		mgr.RecordFailure(1)
	}
	require.False(t, mgr.Allow(1), "endpoint 1 must reject traffic while OPEN")

	// Endpoint 2 remains completely isolated and CLOSED.
	require.True(t, mgr.Allow(2), "healthy endpoint 2 must not be affected by endpoint 1")

	// After openTimeout elapses -> HALF_OPEN allows exactly 1 probe.
	now = now.Add(11 * time.Second)
	require.True(t, mgr.Allow(1), "first half-open probe allowed")
	require.False(t, mgr.Allow(1), "concurrent second half-open probe rejected")

	// Probe fails -> immediately re-opens.
	mgr.RecordFailure(1)
	require.False(t, mgr.Allow(1))

	// Advance again -> probe succeeds -> back to CLOSED.
	now = now.Add(11 * time.Second)
	require.True(t, mgr.Allow(1))
	mgr.RecordSuccess(1)
	require.True(t, mgr.Allow(1))
	require.True(t, mgr.Allow(1))
}
