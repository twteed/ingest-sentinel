package stream

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestMemoryPollCommitResume(t *testing.T) {
	ctx := context.Background()
	b := NewMemoryBroker()
	for i := range 5 {
		b.Append(Record{Topic: "in", Key: []byte{byte('a' + i)}})
	}

	c := b.NewConsumer("g", "in", 2)
	recs, err := c.Poll(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 2 || recs[0].Offset != 0 || recs[1].Offset != 1 {
		t.Fatalf("first poll = %+v", recs)
	}
	if got := b.Committed("g", "in"); got != 0 {
		t.Fatalf("committed before Commit = %d", got)
	}
	if err := c.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Poll(ctx); err != nil { // offsets 2,3: polled, never committed
		t.Fatal(err)
	}
	if got := b.Committed("g", "in"); got != 2 {
		t.Fatalf("committed = %d, want 2", got)
	}

	// A new consumer in the same group resumes from the commit, so the
	// uncommitted records are redelivered.
	c2 := b.NewConsumer("g", "in", 10)
	recs, err = c2.Poll(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 3 || recs[0].Offset != 2 {
		t.Fatalf("resumed poll = %+v", recs)
	}
	// Another group starts from the beginning.
	if recs, _ := b.NewConsumer("other", "in", 10).Poll(ctx); len(recs) != 5 {
		t.Fatalf("other group got %d records, want 5", len(recs))
	}
}

func TestMemoryPollBlocksUntilDataOrCancel(t *testing.T) {
	b := NewMemoryBroker()
	c := b.NewConsumer("g", "in", 10)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := c.Poll(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Poll on empty topic = %v, want deadline exceeded", err)
	}

	got := make(chan []Record, 1)
	go func() {
		recs, _ := c.Poll(context.Background())
		got <- recs
	}()
	time.Sleep(10 * time.Millisecond)
	if err := b.NewProducer().Produce(context.Background(), Record{Topic: "in", Value: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	select {
	case recs := <-got:
		if len(recs) != 1 || string(recs[0].Value) != "x" {
			t.Fatalf("woken poll = %+v", recs)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Poll did not wake on new data")
	}
}

func TestMemoryProduceFailureWritesNothing(t *testing.T) {
	b := NewMemoryBroker()
	p := b.NewProducer()
	boom := errors.New("boom")
	b.FailNextProduce(boom)
	if err := p.Produce(context.Background(), Record{Topic: "out"}, Record{Topic: "out"}); !errors.Is(err, boom) {
		t.Fatalf("Produce = %v, want %v", err, boom)
	}
	if n := len(b.Records("out")); n != 0 {
		t.Fatalf("failed produce wrote %d records", n)
	}
	if err := p.Produce(context.Background(), Record{Topic: "out"}); err != nil {
		t.Fatalf("second Produce = %v, want success", err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if err := p.Produce(context.Background(), Record{Topic: "out"}); !errors.Is(err, ErrClosed) {
		t.Fatalf("Produce after Close = %v, want ErrClosed", err)
	}
}

func TestRecordHeaderReturnsLast(t *testing.T) {
	r := Record{Headers: []Header{{Key: "k", Value: []byte("1")}, {Key: "k", Value: []byte("2")}}}
	if v, ok := r.Header("k"); !ok || string(v) != "2" {
		t.Fatalf("Header = %q, %v", v, ok)
	}
	if _, ok := r.Header("missing"); ok {
		t.Fatal("Header reported a missing key as present")
	}
}
