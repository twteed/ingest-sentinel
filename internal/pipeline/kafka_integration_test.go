//go:build integration

package pipeline_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/twteed/ingest-sentinel/internal/drift"
	"github.com/twteed/ingest-sentinel/internal/metrics"
	"github.com/twteed/ingest-sentinel/internal/pipeline"
	"github.com/twteed/ingest-sentinel/internal/replay"
	"github.com/twteed/ingest-sentinel/internal/router"
	"github.com/twteed/ingest-sentinel/internal/stream"
)

const (
	kafkaImage   = "apache/kafka:3.9.0"
	starterPath  = "/tmp/start-kafka.sh"
	externalPort = "9092/tcp"
)

// startKafka runs a single-node KRaft broker from the official apache/kafka
// image. The broker must advertise the host-mapped port, which is only known
// after the container starts, so the entrypoint waits for a starter script
// that a post-start hook writes once the port is mapped.
func startKafka(ctx context.Context, t *testing.T) []string {
	t.Helper()
	ctr, err := testcontainers.Run(ctx, kafkaImage,
		testcontainers.WithExposedPorts(externalPort),
		testcontainers.WithEnv(map[string]string{
			"CLUSTER_ID":                                     "5L6g3nShT-eMCtK--X86sw",
			"KAFKA_NODE_ID":                                  "1",
			"KAFKA_PROCESS_ROLES":                            "broker,controller",
			"KAFKA_LISTENERS":                                "PLAINTEXT://0.0.0.0:9092,BROKER://0.0.0.0:9093,CONTROLLER://0.0.0.0:9094",
			"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":           "PLAINTEXT:PLAINTEXT,BROKER:PLAINTEXT,CONTROLLER:PLAINTEXT",
			"KAFKA_INTER_BROKER_LISTENER_NAME":               "BROKER",
			"KAFKA_CONTROLLER_LISTENER_NAMES":                "CONTROLLER",
			"KAFKA_CONTROLLER_QUORUM_VOTERS":                 "1@localhost:9094",
			"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR":         "1",
			"KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
			"KAFKA_TRANSACTION_STATE_LOG_MIN_ISR":            "1",
			"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS":         "0",
			"KAFKA_AUTO_CREATE_TOPICS_ENABLE":                "true",
			"KAFKA_NUM_PARTITIONS":                           "3",
		}),
		testcontainers.WithEntrypoint("sh"),
		testcontainers.WithCmd("-c", "while [ ! -f "+starterPath+" ]; do sleep 0.1; done; exec sh "+starterPath),
		testcontainers.WithLifecycleHooks(testcontainers.ContainerLifecycleHooks{
			PostStarts: []testcontainers.ContainerHook{
				func(ctx context.Context, c testcontainers.Container) error {
					if err := wait.ForMappedPort(externalPort).WaitUntilReady(ctx, c); err != nil {
						return fmt.Errorf("wait for mapped port: %w", err)
					}
					endpoint, err := c.PortEndpoint(ctx, externalPort, "")
					if err != nil {
						return fmt.Errorf("port endpoint: %w", err)
					}
					script := fmt.Sprintf("#!/bin/sh\nexport KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://%s,BROKER://localhost:9093\nexec /etc/kafka/docker/run\n", endpoint)
					if err := c.CopyToContainer(ctx, []byte(script), starterPath, 0o755); err != nil {
						return fmt.Errorf("copy starter script: %w", err)
					}
					return wait.ForLog("Kafka Server started").WithStartupTimeout(2*time.Minute).WaitUntilReady(ctx, c)
				},
			},
		}),
	)
	testcontainers.CleanupContainer(t, ctr)
	if err != nil {
		t.Fatalf("start kafka: %v", err)
	}
	endpoint, err := ctr.PortEndpoint(ctx, externalPort, "")
	if err != nil {
		t.Fatalf("broker endpoint: %v", err)
	}
	return []string{endpoint}
}

func TestIntegrationKafka(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	brokers := startKafka(ctx, t)
	const (
		topic = "trips-it"
		group = "sentinel-it"
		n     = 3000
	)
	topics := router.TopicsFor(topic)
	c := loadContract(t)
	base := buildBaseline(t, c)

	// Publish a stream where every event has the unit change and about 5%
	// are also missing a required field.
	producer, err := stream.NewKafkaProducer(stream.KafkaConfig{Brokers: brokers})
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	inj, err := replay.NewInjector(replay.InjectorConfig{
		Faults: []replay.Fault{replay.FaultMissingField, replay.FaultUnitChange}, Seed: 5,
	})
	if err != nil {
		t.Fatal(err)
	}
	src := replay.NewSynthetic(3, replay.SyntheticEpoch)
	wantDLQ := 0
	recs := make([]stream.Record, 0, n)
	for i := range int64(n) {
		ev, _ := src.Next()
		applied := inj.Apply(i, ev)
		rec, err := replay.NewRecord(topic, i, ev, applied)
		if err != nil {
			t.Fatal(err)
		}
		if res := c.Validate(rec.Value); !res.OK() {
			wantDLQ++
		}
		recs = append(recs, rec)
	}
	if err := producer.Produce(ctx, recs...); err != nil {
		t.Fatalf("publish input: %v", err)
	}

	// Run the sentinel against the broker.
	consumer, err := stream.NewKafkaConsumer(stream.KafkaConfig{Brokers: brokers, Group: group, Topics: []string{topic}})
	if err != nil {
		t.Fatal(err)
	}
	mon, err := drift.NewMonitor(base, drift.Config{WindowSize: 1000, Threshold: threshold})
	if err != nil {
		t.Fatal(err)
	}
	p, err := pipeline.New(pipeline.Config{
		Consumer:  consumer,
		Producer:  producer,
		Validator: c,
		Router:    router.New(topics, c.Name(), c.Version().String()),
		Monitor:   mon,
		Metrics:   metrics.New(prometheus.NewRegistry()),
	})
	if err != nil {
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- p.Run(runCtx) }()

	// Read the outputs back.
	reader, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(topics.Clean, topics.DLQ, topics.Drift),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	counts := map[string]int{}
	driftFields := map[string]bool{}
	for counts[topics.Clean]+counts[topics.DLQ] < n {
		fetches := reader.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			t.Fatalf("timed out reading outputs: %v (got %v)", err, counts)
		}
		fetches.EachError(func(tp string, p int32, err error) {
			// Output topics are created on first produce; until then the
			// reader sees unknown-topic errors, which it retries.
			t.Logf("fetch %s[%d]: %v", tp, p, err)
		})
		fetches.EachRecord(func(r *kgo.Record) {
			counts[r.Topic]++
			if r.Topic == topics.Drift {
				var a drift.Alert
				if err := json.Unmarshal(r.Value, &a); err != nil {
					t.Errorf("bad drift payload: %v", err)
					return
				}
				driftFields[a.Field] = true
			}
		})
	}
	stop()
	if err := <-done; err != nil {
		t.Fatalf("pipeline: %v", err)
	}
	_ = consumer.Close()

	if counts[topics.DLQ] != wantDLQ {
		t.Errorf("dlq = %d, want %d", counts[topics.DLQ], wantDLQ)
	}
	if counts[topics.Clean] != n-wantDLQ {
		t.Errorf("clean = %d, want %d", counts[topics.Clean], n-wantDLQ)
	}
	if !driftFields["trip_distance"] {
		t.Errorf("no drift alert for trip_distance; drift fields %v", driftFields)
	}

	// Offsets were committed: a new member of the group has nothing to read.
	again, err := stream.NewKafkaConsumer(stream.KafkaConfig{Brokers: brokers, Group: group, Topics: []string{topic}})
	if err != nil {
		t.Fatal(err)
	}
	defer again.Close()
	pollCtx, pollCancel := context.WithTimeout(ctx, 5*time.Second)
	defer pollCancel()
	if recs, err := again.Poll(pollCtx); err == nil && len(recs) > 0 {
		t.Errorf("group re-read %d records after commit; first offset %d", len(recs), recs[0].Offset)
	}
}
