package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/twteed/ingest-sentinel/internal/replay"
)

func newSink(buf *bytes.Buffer) *jsonlSink { return &jsonlSink{w: bufio.NewWriter(buf)} }

func TestPumpWritesRequestedCount(t *testing.T) {
	var buf bytes.Buffer
	out := newSink(&buf)
	inj, err := replay.NewInjector(replay.InjectorConfig{Faults: []replay.Fault{replay.FaultUnitChange}})
	if err != nil {
		t.Fatal(err)
	}
	cfg := config{topic: "trips", count: 95, batch: 20}
	sent, err := pump(context.Background(), cfg, replay.NewSynthetic(1, replay.SyntheticEpoch), inj, out, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if sent != 95 || len(lines) != 95 {
		t.Fatalf("sent %d, wrote %d lines; want 95", sent, len(lines))
	}
	for i, l := range lines {
		if !json.Valid([]byte(l)) {
			t.Fatalf("line %d is not JSON: %s", i, l)
		}
	}
}

// finite yields n synthetic events and then io.EOF, like a parquet file.
type finite struct {
	src replay.Source
	n   int
}

func (f *finite) Next() (replay.Event, error) {
	if f.n == 0 {
		return nil, io.EOF
	}
	f.n--
	return f.src.Next()
}

func TestPumpStopsAtEndOfSource(t *testing.T) {
	var buf bytes.Buffer
	inj, _ := replay.NewInjector(replay.InjectorConfig{})
	src := &finite{src: replay.NewSynthetic(1, replay.SyntheticEpoch), n: 7}
	sent, err := pump(context.Background(), config{topic: "trips", count: 0, batch: 3}, src, inj, newSink(&buf), slog.New(slog.DiscardHandler))
	if err != nil || sent != 7 {
		t.Fatalf("pump = %d, %v; want 7, nil", sent, err)
	}
}

func TestParseFlagsValidates(t *testing.T) {
	for _, args := range [][]string{
		{"-source", "csv"},
		{"-source", "parquet"},
		{"-batch", "0"},
		{"-rate", "-1"},
	} {
		if _, err := parseFlags(args); err == nil {
			t.Errorf("parseFlags(%q) succeeded, want error", args)
		}
	}
}
