package stream

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"
)

// ErrClosed is returned by in-memory consumers and producers after Close.
var ErrClosed = errors.New("stream: closed")

// MemoryBroker is an in-process, single-partition log used by tests and the
// end-to-end harness. It is safe for concurrent use.
type MemoryBroker struct {
	mu        sync.Mutex
	topics    map[string][]Record
	committed map[groupTopic]int64
	notify    chan struct{} // closed and replaced on every append
	failNext  error         // returned by the next Produce, then cleared
}

type groupTopic struct{ group, topic string }

// NewMemoryBroker returns an empty broker.
func NewMemoryBroker() *MemoryBroker {
	return &MemoryBroker{
		topics:    make(map[string][]Record),
		committed: make(map[groupTopic]int64),
		notify:    make(chan struct{}),
	}
}

// Append writes records to their topics, assigning offsets and timestamps.
func (b *MemoryBroker) Append(records ...Record) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.appendLocked(records)
}

func (b *MemoryBroker) appendLocked(records []Record) {
	now := time.Now()
	for _, r := range records {
		r.Partition = 0
		r.Offset = int64(len(b.topics[r.Topic]))
		if r.Timestamp.IsZero() {
			r.Timestamp = now
		}
		r.Headers = slices.Clone(r.Headers)
		b.topics[r.Topic] = append(b.topics[r.Topic], r)
	}
	close(b.notify)
	b.notify = make(chan struct{})
}

// Records returns a copy of every record written to topic.
func (b *MemoryBroker) Records(topic string) []Record {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.topics[topic])
}

// Committed returns the next offset the group will read from topic, i.e. the
// number of records the group has committed.
func (b *MemoryBroker) Committed(group, topic string) int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.committed[groupTopic{group, topic}]
}

// FailNextProduce makes the next Produce call on any producer of this broker
// fail with err without writing anything. It exists to test delivery
// semantics.
func (b *MemoryBroker) FailNextProduce(err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.failNext = err
}

// NewConsumer returns a consumer for topic in the given group, starting at
// the group's committed offset. MaxBatch bounds how many records a single Poll
// returns; values below one mean 500.
func (b *MemoryBroker) NewConsumer(group, topic string, maxBatch int) *MemoryConsumer {
	if maxBatch < 1 {
		maxBatch = 500
	}
	b.mu.Lock()
	pos := b.committed[groupTopic{group, topic}]
	b.mu.Unlock()
	return &MemoryConsumer{broker: b, group: group, topic: topic, maxBatch: maxBatch, pos: pos}
}

// NewProducer returns a producer that appends to this broker.
func (b *MemoryBroker) NewProducer() *MemoryProducer {
	return &MemoryProducer{broker: b}
}

// MemoryConsumer is a Consumer backed by a MemoryBroker.
type MemoryConsumer struct {
	broker   *MemoryBroker
	group    string
	topic    string
	maxBatch int

	mu     sync.Mutex
	pos    int64 // next offset to return from Poll
	closed bool
}

var _ Consumer = (*MemoryConsumer)(nil)

// Poll implements Consumer.
func (c *MemoryConsumer) Poll(ctx context.Context) ([]Record, error) {
	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return nil, ErrClosed
		}
		pos := c.pos
		c.mu.Unlock()

		c.broker.mu.Lock()
		log := c.broker.topics[c.topic]
		notify := c.broker.notify
		if int64(len(log)) > pos {
			end := min(int64(len(log)), pos+int64(c.maxBatch))
			out := slices.Clone(log[pos:end])
			c.broker.mu.Unlock()

			c.mu.Lock()
			c.pos = end
			c.mu.Unlock()
			return out, nil
		}
		c.broker.mu.Unlock()

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-notify:
		}
	}
}

// Commit implements Consumer.
func (c *MemoryConsumer) Commit(_ context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return ErrClosed
	}
	c.broker.mu.Lock()
	c.broker.committed[groupTopic{c.group, c.topic}] = c.pos
	c.broker.mu.Unlock()
	return nil
}

// Close implements Consumer.
func (c *MemoryConsumer) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	return nil
}

// MemoryProducer is a Producer backed by a MemoryBroker.
type MemoryProducer struct {
	broker *MemoryBroker

	mu     sync.Mutex
	closed bool
}

var _ Producer = (*MemoryProducer)(nil)

// Produce implements Producer. All records are appended atomically.
func (p *MemoryProducer) Produce(ctx context.Context, records ...Record) error {
	p.mu.Lock()
	closed := p.closed
	p.mu.Unlock()
	if closed {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	b := p.broker
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.failNext; err != nil {
		b.failNext = nil
		return err
	}
	b.appendLocked(records)
	return nil
}

// Close implements Producer.
func (p *MemoryProducer) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	return nil
}
