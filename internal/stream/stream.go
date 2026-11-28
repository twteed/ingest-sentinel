// Package stream defines the minimal record, consumer and producer
// abstractions the sentinel needs from a Kafka-compatible log, plus a
// franz-go implementation and an in-memory implementation for tests.
package stream

import (
	"context"
	"time"
)

// Header is a single record header.
type Header struct {
	Key   string
	Value []byte
}

// Record is a log record, either consumed from or destined for a topic.
// Partition and Offset are only meaningful on consumed records.
type Record struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       []byte
	Value     []byte
	Headers   []Header
	Timestamp time.Time
}

// Header returns the value of the last header with the given key and whether
// it was present.
func (r Record) Header(key string) ([]byte, bool) {
	for i := len(r.Headers) - 1; i >= 0; i-- {
		if r.Headers[i].Key == key {
			return r.Headers[i].Value, true
		}
	}
	return nil, false
}

// Consumer reads records from one or more topics as part of a consumer group.
//
// Poll blocks until at least one record is available or ctx is done. Commit
// marks every record returned by previous Poll calls as processed; callers
// must only invoke it after all output derived from those records has been
// durably produced, which is what gives the pipeline at-least-once delivery.
type Consumer interface {
	Poll(ctx context.Context) ([]Record, error)
	Commit(ctx context.Context) error
	Close() error
}

// Producer writes records. Produce returns only once every record has been
// acknowledged by the log (or an error occurred), so a nil error means the
// records are durable.
type Producer interface {
	Produce(ctx context.Context, records ...Record) error
	Close() error
}
