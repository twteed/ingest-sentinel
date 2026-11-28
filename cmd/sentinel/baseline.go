package main

import (
	"bufio"
	"fmt"
	"io"
	"log/slog"
	"os"
	"time"

	"github.com/twteed/ingest-sentinel/internal/cli"
	"github.com/twteed/ingest-sentinel/internal/contract"
	"github.com/twteed/ingest-sentinel/internal/drift"
)

// Default monitored fields for the trips contract.
const (
	defaultNumeric     = "trip_distance,fare_amount,tip_amount,total_amount"
	defaultCategorical = "vendor_id,passenger_count,payment_type,ratecode_id"
)

// maxLineBytes bounds a single JSONL event in the reference sample.
const maxLineBytes = 1 << 20

func runBaseline(args []string) error {
	fs := newFlagSet("baseline")
	sample := fs.String("sample", "", "reference sample as JSON lines, one event per line; - for stdin")
	contractPath := fs.String("contract", "contracts/trips/v1.json", "data contract the sample must satisfy")
	out := fs.String("out", "baseline.json", "output path")
	numeric := fs.String("numeric", defaultNumeric, "comma-separated numeric fields to monitor")
	categorical := fs.String("categorical", defaultCategorical, "comma-separated categorical fields to monitor")
	bins := fs.Int("bins", 10, "quantile bins per numeric field")
	maxCats := fs.Int("max-categories", 20, "tracked values per categorical field; the rest share an 'other' bin")
	logLevel := fs.String("log-level", "info", "debug, info, warn or error")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := cli.ApplyEnv(fs, envPrefix); err != nil {
		return err
	}
	if *sample == "" {
		return fmt.Errorf("baseline: -sample is required")
	}
	log, err := cli.NewLogger(os.Stderr, *logLevel, "text")
	if err != nil {
		return err
	}

	ctr, err := contract.Load(*contractPath)
	if err != nil {
		return err
	}
	var fields []drift.FieldSpec
	for _, name := range cli.SplitList(*numeric) {
		fields = append(fields, drift.FieldSpec{Name: name, Kind: drift.KindNumeric})
	}
	for _, name := range cli.SplitList(*categorical) {
		fields = append(fields, drift.FieldSpec{Name: name, Kind: drift.KindCategorical})
	}
	b, err := drift.NewBuilder(drift.BuilderConfig{Fields: fields, Bins: *bins, MaxCategories: *maxCats})
	if err != nil {
		return err
	}

	var r io.Reader = os.Stdin
	if *sample != "-" {
		f, err := os.Open(*sample)
		if err != nil {
			return fmt.Errorf("baseline: %w", err)
		}
		defer f.Close()
		r = f
	}
	rejected, err := observeSample(r, ctr, b)
	if err != nil {
		return err
	}

	base, err := b.Build(ctr.Name(), ctr.Version().String(), time.Now())
	if err != nil {
		return err
	}
	if err := base.WriteFile(*out); err != nil {
		return err
	}
	log.Info("baseline written",
		slog.String("path", *out),
		slog.Int64("events", b.Count()),
		slog.Int("rejected", rejected),
		slog.Int("fields", len(base.Fields)))
	return nil
}

// observeSample feeds every contract-valid line of r to b and returns how
// many lines were rejected. Invalid events are skipped rather than fatal:
// a reference sample drawn from real traffic will contain some.
func observeSample(r io.Reader, ctr *contract.Contract, b *drift.Builder) (rejected int, err error) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64*1024), maxLineBytes)
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		res := ctr.Validate(line)
		if !res.OK() {
			rejected++
			continue
		}
		b.Observe(res.Fields())
	}
	if err := sc.Err(); err != nil {
		return rejected, fmt.Errorf("baseline: read sample: %w", err)
	}
	return rejected, nil
}
