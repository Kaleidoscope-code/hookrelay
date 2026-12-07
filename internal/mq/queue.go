package mq

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/Kaleidoscope-code/hookrelay/internal/model"
)

// Envelope wraps a DeliveryTask with an explicit Ack callback invoked ONLY AFTER the worker
// durably persists delivery outcome (SUCCEEDED / RETRY_WAIT / DEAD).
type Envelope struct {
	Task model.DeliveryTask
	Ack  func()
}

type TaskQueue interface {
	Enqueue(ctx context.Context, task model.DeliveryTask) error
	Consume(ctx context.Context, out chan<- Envelope) error
	Close() error
}

// KafkaTaskQueue uses PartitionOffsetTracker so concurrent workers completing out of order
// only ever advance Kafka committed offsets contiguously after durable state persistence.
type KafkaTaskQueue struct {
	writer  *kafka.Writer
	reader  *kafka.Reader
	topic   string
	log     *slog.Logger
	tracker *PartitionOffsetTracker

	mu      sync.Mutex
	pending map[partOff]kafka.Message
}

type partOff struct {
	partition int
	offset    int64
}

func NewKafkaTaskQueue(brokers []string, topic, groupID string, log *slog.Logger) *KafkaTaskQueue {
	return &KafkaTaskQueue{
		topic:   topic,
		log:     log,
		tracker: NewPartitionOffsetTracker(),
		pending: make(map[partOff]kafka.Message),
		writer: &kafka.Writer{
			Addr:                   kafka.TCP(brokers...),
			Topic:                  topic,
			Balancer:               &kafka.Hash{},
			RequiredAcks:           kafka.RequireAll,
			AllowAutoTopicCreation: true,
			BatchTimeout:           10 * time.Millisecond,
			WriteTimeout:           5 * time.Second,
		},
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers:        brokers,
			Topic:          topic,
			GroupID:        groupID,
			MinBytes:       1,
			MaxBytes:       10e6,
			CommitInterval: 0, // explicit contiguous commit only
		}),
	}
}

func (q *KafkaTaskQueue) Enqueue(ctx context.Context, task model.DeliveryTask) error {
	payload, err := json.Marshal(task)
	if err != nil {
		return err
	}
	return q.writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(task.TaskID),
		Value: payload,
		Time:  time.Now().UTC(),
	})
}

func (q *KafkaTaskQueue) Consume(ctx context.Context, out chan<- Envelope) error {
	for {
		msg, err := q.reader.FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || ctx.Err() != nil {
				return nil
			}
			q.log.Error("kafka fetch error", "err", err)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(300 * time.Millisecond):
				continue
			}
		}

		var task model.DeliveryTask
		if err := json.Unmarshal(msg.Value, &task); err != nil {
			q.log.Error("malformed delivery task in kafka, skipping", "err", err)
			_ = q.reader.CommitMessages(ctx, msg)
			continue
		}

		po := partOff{partition: msg.Partition, offset: msg.Offset}
		q.mu.Lock()
		q.pending[po] = msg
		q.mu.Unlock()
		q.tracker.Track(msg.Partition, msg.Offset)

		var ackOnce sync.Once
		env := Envelope{
			Task: task,
			Ack: func() {
				ackOnce.Do(func() {
					commitOff, ok := q.tracker.MarkDone(msg.Partition, msg.Offset)
					if !ok {
						return
					}
					q.mu.Lock()
					commitMsg, exists := q.pending[partOff{partition: msg.Partition, offset: commitOff}]
					for k := range q.pending {
						if k.partition == msg.Partition && k.offset <= commitOff {
							delete(q.pending, k)
						}
					}
					q.mu.Unlock()
					if exists {
						commitCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
						defer cancel()
						if cErr := q.reader.CommitMessages(commitCtx, commitMsg); cErr != nil && q.log != nil {
							q.log.Error("kafka contiguous commit failed", "partition", msg.Partition, "offset", commitOff, "err", cErr)
						}
					}
				})
			},
		}

		select {
		case out <- env:
		case <-ctx.Done():
			return nil
		}
	}
}

func (q *KafkaTaskQueue) Close() error {
	_ = q.writer.Close()
	return q.reader.Close()
}

// ChannelTaskQueue is a thread-safe in-process queue supporting explicit Ack callbacks for local dev/tests/benchmarks.
type ChannelTaskQueue struct {
	mu     sync.RWMutex
	ch     chan model.DeliveryTask
	closed bool
}

func NewChannelTaskQueue(buffer int) *ChannelTaskQueue {
	if buffer <= 0 {
		buffer = 4096
	}
	return &ChannelTaskQueue{ch: make(chan model.DeliveryTask, buffer)}
}

func (q *ChannelTaskQueue) Enqueue(ctx context.Context, task model.DeliveryTask) error {
	q.mu.RLock()
	defer q.mu.RUnlock()
	if q.closed {
		return errors.New("task queue closed")
	}
	select {
	case q.ch <- task:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (q *ChannelTaskQueue) Consume(ctx context.Context, out chan<- Envelope) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case task, ok := <-q.ch:
			if !ok {
				return nil
			}
			select {
			case out <- Envelope{Task: task, Ack: func() {}}:
			case <-ctx.Done():
				return nil
			}
		}
	}
}

func (q *ChannelTaskQueue) Close() error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.closed {
		q.closed = true
		close(q.ch)
	}
	return nil
}
