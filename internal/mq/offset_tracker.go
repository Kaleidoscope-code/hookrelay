package mq

import (
	"sync"
)

// PartitionOffsetTracker guarantees contiguous offset commits per Kafka partition
// even when concurrent worker goroutines complete tasks out of order.
// Example: offsets 10, 11, 12 dispatched; if 11 and 12 ack first, commit holds until 10 also acks,
// then advances contiguously straight to 12.
type PartitionOffsetTracker struct {
	mu         sync.Mutex
	partitions map[int]*partitionState
}

type partitionState struct {
	pending []int64
	done    map[int64]bool
}

func NewPartitionOffsetTracker() *PartitionOffsetTracker {
	return &PartitionOffsetTracker{
		partitions: make(map[int]*partitionState),
	}
}

// Track registers a newly fetched message offset for partition in fetch order.
func (t *PartitionOffsetTracker) Track(partition int, offset int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	st, ok := t.partitions[partition]
	if !ok {
		st = &partitionState{done: make(map[int64]bool)}
		t.partitions[partition] = st
	}
	st.pending = append(st.pending, offset)
}

// MarkDone marks (partition, offset) as durably handled and returns (highestContiguousOffset, shouldCommit).
func (t *PartitionOffsetTracker) MarkDone(partition int, offset int64) (int64, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	st, ok := t.partitions[partition]
	if !ok {
		return 0, false
	}
	st.done[offset] = true

	var (
		highest    int64
		advanced   bool
		trimIdx    int
	)
	for trimIdx < len(st.pending) {
		off := st.pending[trimIdx]
		if !st.done[off] {
			break
		}
		delete(st.done, off)
		highest = off
		advanced = true
		trimIdx++
	}
	if trimIdx > 0 {
		st.pending = st.pending[trimIdx:]
	}
	return highest, advanced
}

func (t *PartitionOffsetTracker) PendingCount(partition int) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	if st, ok := t.partitions[partition]; ok {
		return len(st.pending)
	}
	return 0
}
