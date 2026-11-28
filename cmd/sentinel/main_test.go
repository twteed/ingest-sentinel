package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/twteed/ingest-sentinel/internal/drift"
	"github.com/twteed/ingest-sentinel/internal/replay"
)

var (
	v1 = filepath.Join("..", "..", "contracts", "trips", "v1.json")
	v2 = filepath.Join("..", "..", "contracts", "trips", "v2.json")
)

func TestCompatCommand(t *testing.T) {
	if err := run([]string{"compat", "-old", v1, "-new", v2}); err != nil {
		t.Errorf("v1 -> v2: %v", err)
	}
	if err := run([]string{"compat", "-old", v2, "-new", v1}); err == nil {
		t.Error("v2 -> v1 passed, want an error")
	}
	if err := run([]string{"compat", "-old", v1}); err == nil {
		t.Error("missing -new accepted")
	}
}

func TestBaselineCommand(t *testing.T) {
	dir := t.TempDir()
	samplePath := filepath.Join(dir, "sample.jsonl")
	outPath := filepath.Join(dir, "baseline.json")

	var sb strings.Builder
	src := replay.NewSynthetic(1, replay.SyntheticEpoch)
	const valid = 2000
	for range valid {
		ev, _ := src.Next()
		b, err := json.Marshal(ev)
		if err != nil {
			t.Fatal(err)
		}
		sb.Write(b)
		sb.WriteByte('\n')
	}
	sb.WriteString("{not json}\n\n")
	sb.WriteString(`{"vendor_id": 2}` + "\n")
	if err := os.WriteFile(samplePath, []byte(sb.String()), 0o600); err != nil {
		t.Fatal(err)
	}

	err := run([]string{"baseline", "-sample", samplePath, "-contract", v1, "-out", outPath, "-bins", "5", "-log-level", "error"})
	if err != nil {
		t.Fatal(err)
	}
	base, err := drift.LoadBaseline(outPath)
	if err != nil {
		t.Fatal(err)
	}
	if base.SampleSize != valid {
		t.Errorf("sample size = %d, want %d (invalid lines must be skipped)", base.SampleSize, valid)
	}
	if base.Contract != "trips" || base.ContractVersion != "1.0.0" {
		t.Errorf("contract identity = %s@%s", base.Contract, base.ContractVersion)
	}
	if len(base.Fields) != 8 || len(base.Fields[0].Edges) != 4 {
		t.Errorf("got %d fields, first with %d edges; want 8 and 4", len(base.Fields), len(base.Fields[0].Edges))
	}
}

func TestRunRejectsUnknownCommand(t *testing.T) {
	if err := run([]string{"frobnicate"}); err == nil {
		t.Fatal("unknown command accepted")
	}
}

func TestGateFlagsFromEnv(t *testing.T) {
	t.Setenv("SENTINEL_WINDOW", "1234")
	t.Setenv("SENTINEL_BROKERS", "a:1,b:2")
	cfg, err := parseGateFlags([]string{"-psi-threshold", "0.25"})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.window != 1234 || cfg.brokers != "a:1,b:2" || cfg.threshold != 0.25 {
		t.Errorf("cfg = %+v", cfg)
	}
}
