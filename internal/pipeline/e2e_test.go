package pipeline_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/twteed/ingest-sentinel/internal/contract"
	"github.com/twteed/ingest-sentinel/internal/drift"
	"github.com/twteed/ingest-sentinel/internal/metrics"
	"github.com/twteed/ingest-sentinel/internal/pipeline"
	"github.com/twteed/ingest-sentinel/internal/replay"
	"github.com/twteed/ingest-sentinel/internal/router"
	"github.com/twteed/ingest-sentinel/internal/stream"
)

const (
	inputTopic   = "trips"
	group        = "sentinel"
	baselineSize = 20000
	streamSize   = 10000
	windowSize   = 2000
	threshold    = 0.2
)

var monitoredFields = []drift.FieldSpec{
	{Name: "trip_distance", Kind: drift.KindNumeric},
	{Name: "fare_amount", Kind: drift.KindNumeric},
	{Name: "tip_amount", Kind: drift.KindNumeric},
	{Name: "total_amount", Kind: drift.KindNumeric},
	{Name: "vendor_id", Kind: drift.KindCategorical},
	{Name: "passenger_count", Kind: drift.KindCategorical},
	{Name: "payment_type", Kind: drift.KindCategorical},
	{Name: "ratecode_id", Kind: drift.KindCategorical},
}

func loadContract(tb testing.TB) *contract.Contract {
	tb.Helper()
	c, err := contract.Load(filepath.Join("..", "..", "contracts", "trips", "v1.json"))
	if err != nil {
		tb.Fatal(err)
	}
	return c
}

// buildBaseline derives a baseline from clean synthetic events, the way
// `sentinel baseline` does from a reference sample.
func buildBaseline(tb testing.TB, c *contract.Contract) *drift.Baseline {
	tb.Helper()
	b, err := drift.NewBuilder(drift.BuilderConfig{Fields: monitoredFields})
	if err != nil {
		tb.Fatal(err)
	}
	src := replay.NewSynthetic(1, replay.SyntheticEpoch)
	for i := range int64(baselineSize) {
		ev, _ := src.Next()
		rec, err := replay.NewRecord(inputTopic, i, ev, nil)
		if err != nil {
			tb.Fatal(err)
		}
		res := c.Validate(rec.Value)
		if !res.OK() {
			tb.Fatalf("reference event %d invalid: %v", i, res.Violations)
		}
		b.Observe(res.Fields())
	}
	base, err := b.Build(c.Name(), c.Version().String(), time.Unix(0, 0))
	if err != nil {
		tb.Fatal(err)
	}
	return base
}

type harness struct {
	broker  *stream.MemoryBroker
	metrics *metrics.Metrics
	newPipe func(t *testing.T) *pipeline.Pipeline
}

func newHarness(t *testing.T, c *contract.Contract, base *drift.Baseline) *harness {
	t.Helper()
	h := &harness{broker: stream.NewMemoryBroker(), metrics: metrics.New(prometheus.NewRegistry())}
	mon, err := drift.NewMonitor(base, drift.Config{WindowSize: windowSize, Threshold: threshold})
	if err != nil {
		t.Fatal(err)
	}
	rt := router.New(router.TopicsFor(inputTopic), c.Name(), c.Version().String())
	h.newPipe = func(t *testing.T) *pipeline.Pipeline {
		t.Helper()
		p, err := pipeline.New(pipeline.Config{
			Consumer:  h.broker.NewConsumer(group, inputTopic, 500),
			Producer:  h.broker.NewProducer(),
			Validator: c,
			Router:    rt,
			Monitor:   mon,
			Metrics:   h.metrics,
		})
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	return h
}

type expectation struct {
	dest   router.Destination
	reason contract.Reason
}

// publish replays synthetic events with the given faults onto the input
// topic and returns the expected destination of every event by key.
func publish(t *testing.T, b *stream.MemoryBroker, faults []replay.Fault) map[string]expectation {
	t.Helper()
	inj, err := replay.NewInjector(replay.InjectorConfig{Faults: faults, Seed: 11})
	if err != nil {
		t.Fatal(err)
	}
	src := replay.NewSynthetic(2, replay.SyntheticEpoch.Add(30*24*time.Hour))
	want := make(map[string]expectation, streamSize)
	recs := make([]stream.Record, 0, streamSize)
	for i := range int64(streamSize) {
		ev, _ := src.Next()
		applied := inj.Apply(i, ev)
		rec, err := replay.NewRecord(inputTopic, i, ev, applied)
		if err != nil {
			t.Fatal(err)
		}
		exp := expectation{dest: router.Clean}
		switch {
		case slices.Contains(applied, replay.FaultMissingField), slices.Contains(applied, replay.FaultRenamedField):
			exp = expectation{dest: router.DLQ, reason: contract.ReasonMissingField}
		case slices.Contains(applied, replay.FaultWrongType):
			exp = expectation{dest: router.DLQ, reason: contract.ReasonTypeMismatch}
		}
		want[string(rec.Key)] = exp
		recs = append(recs, rec)
	}
	b.Append(recs...)
	return want
}

// runUntilCommitted runs the pipeline until the group has committed every
// input record, then shuts it down the way SIGTERM would.
func runUntilCommitted(t *testing.T, h *harness, n int64) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- h.newPipe(t).Run(ctx) }()

	deadline := time.After(60 * time.Second)
	for h.broker.Committed(group, inputTopic) < n {
		select {
		case err := <-done:
			cancel()
			t.Fatalf("pipeline stopped early: %v", err)
		case <-deadline:
			cancel()
			t.Fatalf("timed out: committed %d of %d", h.broker.Committed(group, inputTopic), n)
		case <-time.After(5 * time.Millisecond):
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run returned %v after shutdown, want nil", err)
	}
}

func TestEndToEnd(t *testing.T) {
	c := loadContract(t)
	base := buildBaseline(t, c)
	topics := router.TopicsFor(inputTopic)

	tests := []struct {
		name   string
		faults []replay.Fault
		// wantDrift lists fields that must alert at least once; every
		// other field must stay quiet.
		wantDrift []string
		wantDLQ   bool
	}{
		{name: "clean"},
		{name: "missing field", faults: []replay.Fault{replay.FaultMissingField}, wantDLQ: true},
		{name: "renamed field", faults: []replay.Fault{replay.FaultRenamedField}, wantDLQ: true},
		{name: "wrong type", faults: []replay.Fault{replay.FaultWrongType}, wantDLQ: true},
		{name: "null spike", faults: []replay.Fault{replay.FaultNullSpike}, wantDrift: []string{"passenger_count"}},
		{name: "unit change", faults: []replay.Fault{replay.FaultUnitChange}, wantDrift: []string{"trip_distance"}},
		{name: "slow fare drift", faults: []replay.Fault{replay.FaultFareDrift}, wantDrift: []string{"fare_amount"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t, c, base)
			want := publish(t, h.broker, tt.faults)
			runUntilCommitted(t, h, streamSize)

			// Every input record lands exactly once, where expected.
			seen := make(map[string]bool, streamSize)
			var dlq int
			check := func(topic string, dest router.Destination) {
				for _, rec := range h.broker.Records(topic) {
					key := string(rec.Key)
					if seen[key] {
						t.Fatalf("record %s routed twice", key)
					}
					seen[key] = true
					exp := want[key]
					if exp.dest != dest {
						t.Fatalf("record %s went to %s, want %s", key, dest, exp.dest)
					}
					if dest != router.DLQ {
						continue
					}
					dlq++
					reason, _ := rec.Header(router.HeaderReason)
					if contract.Reason(reason) != exp.reason {
						t.Errorf("record %s reason %s, want %s", key, reason, exp.reason)
					}
					if faults, ok := rec.Header(replay.HeaderFaults); !ok || len(faults) == 0 {
						t.Errorf("record %s lost its upstream headers", key)
					}
				}
			}
			check(topics.Clean, router.Clean)
			check(topics.DLQ, router.DLQ)
			if len(seen) != streamSize {
				t.Fatalf("routed %d records, want %d", len(seen), streamSize)
			}
			if tt.wantDLQ != (dlq > 0) {
				t.Errorf("dlq records = %d, wantDLQ %v", dlq, tt.wantDLQ)
			}

			// Drift alerts fire for the expected fields only.
			alerted := map[string][]int64{}
			for _, rec := range h.broker.Records(topics.Drift) {
				var a drift.Alert
				if err := json.Unmarshal(rec.Value, &a); err != nil {
					t.Fatal(err)
				}
				alerted[a.Field] = append(alerted[a.Field], a.Window)
			}
			for _, f := range tt.wantDrift {
				if len(alerted[f]) == 0 {
					t.Errorf("no drift alert for %s; alerts: %v", f, alerted)
				}
			}
			for f, windows := range alerted {
				if !slices.Contains(tt.wantDrift, f) {
					t.Errorf("unexpected drift alert for %s in windows %v", f, windows)
				}
			}
			if tt.name == "slow fare drift" && slices.Contains(alerted["fare_amount"], 1) {
				t.Error("slow drift alerted in the first window; the fault should build up gradually")
			}

			// Metrics agree with the topics.
			if got := testutil.ToFloat64(h.metrics.EventsIn); got != streamSize {
				t.Errorf("events_in = %v, want %d", got, streamSize)
			}
			if got := testutil.ToFloat64(h.metrics.EventsOut.WithLabelValues("dlq")); int(got) != dlq {
				t.Errorf("events_out{dlq} = %v, want %d", got, dlq)
			}
			for _, f := range monitoredFields {
				t.Logf("last-window PSI %-16s %.4f", f.Name, testutil.ToFloat64(h.metrics.PSI.WithLabelValues(f.Name)))
			}
			// Only contract-valid events feed the drift windows.
			if got, want := testutil.ToFloat64(h.metrics.WindowsClosed), (streamSize-dlq)/windowSize; int(got) != want {
				t.Errorf("windows closed = %v, want %d", got, want)
			}
		})
	}
}

func TestProduceFailureIsRedelivered(t *testing.T) {
	c := loadContract(t)
	base := buildBaseline(t, c)
	h := newHarness(t, c, base)
	publish(t, h.broker, nil)
	ctx := context.Background()

	// First batch succeeds and is committed.
	cons := h.broker.NewConsumer(group, inputTopic, 500)
	p, err := pipeline.New(pipeline.Config{
		Consumer: cons, Producer: h.broker.NewProducer(), Validator: c,
		Router: router.New(router.TopicsFor(inputTopic), c.Name(), "1.0.0"), Metrics: h.metrics,
	})
	if err != nil {
		t.Fatal(err)
	}
	recs, err := cons.Poll(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.ProcessBatch(ctx, recs); err != nil {
		t.Fatal(err)
	}
	if got := h.broker.Committed(group, inputTopic); got != 500 {
		t.Fatalf("committed %d after first batch, want 500", got)
	}

	// Second batch fails to produce: nothing may be committed.
	recs, err = cons.Poll(ctx)
	if err != nil {
		t.Fatal(err)
	}
	boom := errors.New("broker unavailable")
	h.broker.FailNextProduce(boom)
	if err := p.ProcessBatch(ctx, recs); !errors.Is(err, boom) {
		t.Fatalf("ProcessBatch error = %v, want %v", err, boom)
	}
	if got := h.broker.Committed(group, inputTopic); got != 500 {
		t.Fatalf("committed %d after failed produce, want 500", got)
	}
	if got := testutil.ToFloat64(h.metrics.CommitFailures); got != 1 {
		t.Errorf("commit failures = %v, want 1", got)
	}

	// A restarted consumer resumes from the last commit and redelivers.
	restarted := h.broker.NewConsumer(group, inputTopic, 500)
	recs, err = restarted.Poll(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if recs[0].Offset != 500 {
		t.Fatalf("restart resumed at offset %d, want 500", recs[0].Offset)
	}
}

func TestNewRejectsMissingCollaborators(t *testing.T) {
	if _, err := pipeline.New(pipeline.Config{}); err == nil {
		t.Fatal("New(empty config) succeeded, want error")
	}
}

// BenchmarkProcessBatch measures validate + route + drift scoring + produce +
// commit for 500-record batches against the in-memory stream, i.e. the
// sentinel's CPU cost per record without network I/O.
func BenchmarkProcessBatch(b *testing.B) {
	c := loadContract(b)
	base := buildBaseline(b, c)
	mon, err := drift.NewMonitor(base, drift.Config{WindowSize: windowSize, Threshold: threshold})
	if err != nil {
		b.Fatal(err)
	}
	inj, _ := replay.NewInjector(replay.InjectorConfig{Faults: []replay.Fault{replay.FaultMissingField}, Seed: 1})
	src := replay.NewSynthetic(4, replay.SyntheticEpoch)
	const batchSize = 500
	batch := make([]stream.Record, batchSize)
	for i := range batch {
		ev, _ := src.Next()
		rec, err := replay.NewRecord(inputTopic, int64(i), ev, inj.Apply(int64(i), ev))
		if err != nil {
			b.Fatal(err)
		}
		batch[i] = rec
	}

	broker := stream.NewMemoryBroker()
	p, err := pipeline.New(pipeline.Config{
		Consumer:  broker.NewConsumer(group, inputTopic, batchSize),
		Producer:  discardProducer{},
		Validator: c,
		Router:    router.New(router.TopicsFor(inputTopic), c.Name(), c.Version().String()),
		Monitor:   mon,
		Metrics:   metrics.New(prometheus.NewRegistry()),
	})
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	b.ReportAllocs()
	batches := 0
	for b.Loop() {
		if err := p.ProcessBatch(ctx, batch); err != nil {
			b.Fatal(err)
		}
		batches++
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(batches*batchSize), "ns/record")
}

// discardProducer acknowledges every record without storing it, so the
// benchmark does not grow memory with b.N.
type discardProducer struct{}

func (discardProducer) Produce(context.Context, ...stream.Record) error { return nil }
func (discardProducer) Close() error                                    { return nil }
