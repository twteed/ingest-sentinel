package stream

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/twmb/franz-go/pkg/kgo"
)

// KafkaConfig configures the franz-go backed consumer and producer.
type KafkaConfig struct {
	Brokers  []string
	ClientID string

	// Consumer settings; ignored by NewKafkaProducer.
	Group    string
	Topics   []string
	MaxBatch int // records per Poll; values below one mean 500
	// Logger receives per-partition fetch errors, which franz-go retries
	// internally. Nil discards them.
	Logger *slog.Logger
}

// KafkaConsumer is a Consumer backed by a franz-go group consumer with
// auto-commit disabled. Rebalances are blocked while a polled batch is being
// processed and released on Commit, so a partition is never revoked between
// producing a batch's output and committing its offsets.
type KafkaConsumer struct {
	client   *kgo.Client
	maxBatch int
	log      *slog.Logger
}

var _ Consumer = (*KafkaConsumer)(nil)

// NewKafkaConsumer connects a group consumer. New groups start from the
// earliest available offset.
func NewKafkaConsumer(cfg KafkaConfig, extra ...kgo.Opt) (*KafkaConsumer, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("kafka consumer: no brokers configured")
	}
	if cfg.Group == "" || len(cfg.Topics) == 0 {
		return nil, errors.New("kafka consumer: group and topics are required")
	}
	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topics...),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	}
	if cfg.ClientID != "" {
		opts = append(opts, kgo.ClientID(cfg.ClientID))
	}
	client, err := kgo.NewClient(append(opts, extra...)...)
	if err != nil {
		return nil, fmt.Errorf("kafka consumer: new client: %w", err)
	}
	maxBatch := cfg.MaxBatch
	if maxBatch < 1 {
		maxBatch = 500
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &KafkaConsumer{client: client, maxBatch: maxBatch, log: log}, nil
}

// Poll implements Consumer.
//
// Per-partition fetch errors (an unknown topic before auto-creation, a
// leader moving) are logged and retried by the client rather than returned:
// records fetched alongside them must still be processed, because franz-go
// counts every returned record as polled and Commit would otherwise skip
// past them.
func (c *KafkaConsumer) Poll(ctx context.Context) ([]Record, error) {
	for {
		fetches := c.client.PollRecords(ctx, c.maxBatch)
		if fetches.IsClientClosed() {
			return nil, ErrClosed
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return
			}
			c.log.Warn("kafka fetch error", slog.String("topic", topic), slog.Int("partition", int(partition)), slog.Any("error", err))
		})
		if fetches.NumRecords() > 0 {
			out := make([]Record, 0, fetches.NumRecords())
			fetches.EachRecord(func(r *kgo.Record) {
				out = append(out, fromKgo(r))
			})
			return out, nil
		}
		c.client.AllowRebalance()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
}

// Commit implements Consumer. It synchronously commits the offsets of every
// record returned by Poll so far and then allows a pending rebalance.
func (c *KafkaConsumer) Commit(ctx context.Context) error {
	defer c.client.AllowRebalance()
	if err := c.client.CommitUncommittedOffsets(ctx); err != nil {
		return fmt.Errorf("kafka consumer: commit: %w", err)
	}
	return nil
}

// Close implements Consumer. It leaves the group without committing.
func (c *KafkaConsumer) Close() error {
	c.client.AllowRebalance()
	c.client.Close()
	return nil
}

// KafkaProducer is a Producer backed by a franz-go client. franz-go enables
// the idempotent producer by default, so broker-side retries do not
// introduce duplicates within a producer session.
type KafkaProducer struct {
	client *kgo.Client
}

var _ Producer = (*KafkaProducer)(nil)

// NewKafkaProducer connects a producer. Topics are created on first use if
// the broker allows auto-creation.
func NewKafkaProducer(cfg KafkaConfig, extra ...kgo.Opt) (*KafkaProducer, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("kafka producer: no brokers configured")
	}
	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.AllowAutoTopicCreation(),
		kgo.RequiredAcks(kgo.AllISRAcks()),
	}
	if cfg.ClientID != "" {
		opts = append(opts, kgo.ClientID(cfg.ClientID))
	}
	client, err := kgo.NewClient(append(opts, extra...)...)
	if err != nil {
		return nil, fmt.Errorf("kafka producer: new client: %w", err)
	}
	return &KafkaProducer{client: client}, nil
}

// Produce implements Producer.
func (p *KafkaProducer) Produce(ctx context.Context, records ...Record) error {
	if len(records) == 0 {
		return nil
	}
	krs := make([]*kgo.Record, len(records))
	for i := range records {
		krs[i] = toKgo(records[i])
	}
	if err := p.client.ProduceSync(ctx, krs...).FirstErr(); err != nil {
		return fmt.Errorf("kafka producer: produce %d records: %w", len(records), err)
	}
	return nil
}

// Close implements Producer. Produce is synchronous, so nothing is buffered
// when Close is called between Produce calls.
func (p *KafkaProducer) Close() error {
	p.client.Close()
	return nil
}

func fromKgo(r *kgo.Record) Record {
	hs := make([]Header, len(r.Headers))
	for i, h := range r.Headers {
		hs[i] = Header{Key: h.Key, Value: h.Value}
	}
	return Record{
		Topic:     r.Topic,
		Partition: r.Partition,
		Offset:    r.Offset,
		Key:       r.Key,
		Value:     r.Value,
		Headers:   hs,
		Timestamp: r.Timestamp,
	}
}

func toKgo(r Record) *kgo.Record {
	hs := make([]kgo.RecordHeader, len(r.Headers))
	for i, h := range r.Headers {
		hs[i] = kgo.RecordHeader{Key: h.Key, Value: h.Value}
	}
	return &kgo.Record{
		Topic:     r.Topic,
		Key:       r.Key,
		Value:     r.Value,
		Headers:   hs,
		Timestamp: r.Timestamp,
	}
}
