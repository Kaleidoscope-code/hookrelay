package mq

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPartitionOffsetTrackerOutOfOrderCompletions(t *testing.T) {
	tr := NewPartitionOffsetTracker()
	for off := int64(10); off <= 13; off++ {
		tr.Track(0, off)
	}

	// Workers finish 12 and 11 before 10 -> MUST NOT advance committed offset yet!
	_, ok := tr.MarkDone(0, 12)
	require.False(t, ok)
	_, ok = tr.MarkDone(0, 11)
	require.False(t, ok)
	require.Equal(t, 4, tr.PendingCount(0))

	// Worker finishes 10 -> contiguous offset jumps straight to 12!
	highest, ok := tr.MarkDone(0, 10)
	require.True(t, ok)
	require.Equal(t, int64(12), highest)
	require.Equal(t, 1, tr.PendingCount(0))

	// Worker finishes 13 -> advances to 13, partition pending empty.
	highest, ok = tr.MarkDone(0, 13)
	require.True(t, ok)
	require.Equal(t, int64(13), highest)
	require.Equal(t, 0, tr.PendingCount(0))
}
