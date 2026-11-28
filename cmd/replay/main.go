// Command replay produces trip events onto the sentinel's input topic at a
// configurable rate, optionally injecting faults.
//
// Sources:
//
//	-source synthetic              deterministic generator, seeded by -seed
//	-source parquet -file <path>   NYC TLC yellow-trip parquet file
//
// With -output the events are written as JSON lines to a file ("-" for
// stdout) instead of Kafka, which is how reference samples for
// `sentinel baseline` are produced.
//
// Every flag can also be set through an environment variable named
// REPLAY_<FLAG>, with dashes replaced by underscores.
package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"
	_ "time/tzdata" // TLC timestamps are New York wall-clock time; do not depend on the host's zone database

	"github.com/twteed/ingest-sentinel/internal/cli"
	"github.com/twteed/ingest-sentinel/internal/replay"
	"github.com/twteed/ingest-sentinel/internal/stream"
)

const envPrefix = "REPLAY_"

type config struct {
	brokers   string
	topic     string
	output    string
	source    string
	file      string
	timezone  string
	seed      uint64
	count     int64
	rate      float64
	batch     int
	faults    string
	start     int64
	breakRate float64
	nullRate  float64
	driftStep float64
	logLevel  string
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(os.Stderr, "replay:", err)
		}
		os.Exit(1)
	}
}

func parseFlags(args []string) (config, error) {
	var c config
	fs := flag.NewFlagSet("replay", flag.ContinueOnError)
	fs.StringVar(&c.brokers, "brokers", "localhost:9092", "comma-separated seed brokers")
	fs.StringVar(&c.topic, "topic", "trips", "destination topic")
	fs.StringVar(&c.output, "output", "", "write JSON lines to this file (- for stdout) instead of Kafka")
	fs.StringVar(&c.source, "source", "synthetic", "synthetic or parquet")
	fs.StringVar(&c.file, "file", "", "parquet file for -source parquet")
	fs.StringVar(&c.timezone, "tz", "America/New_York", "zone of the parquet file's naive timestamps")
	fs.Uint64Var(&c.seed, "seed", 1, "seed for the synthetic generator and the fault injector")
	fs.Int64Var(&c.count, "count", 100000, "events to send; 0 means the whole file (parquet) or unbounded (synthetic)")
	fs.Float64Var(&c.rate, "rate", 1000, "events per second; 0 means as fast as possible")
	fs.IntVar(&c.batch, "batch", 500, "maximum records per produce call")
	fs.StringVar(&c.faults, "faults", "", "comma-separated faults: missing_field, renamed_field, wrong_type, null_spike, unit_change, fare_drift, or all")
	fs.Int64Var(&c.start, "fault-start", 0, "index of the first event faults may apply to")
	fs.Float64Var(&c.breakRate, "break-rate", 0.05, "per-event probability of each schema-breaking fault")
	fs.Float64Var(&c.nullRate, "null-rate", 0.5, "per-event probability of a null under null_spike")
	fs.Float64Var(&c.driftStep, "drift-step", 0.0001, "fare_drift multiplier growth per event")
	fs.StringVar(&c.logLevel, "log-level", "info", "debug, info, warn or error")
	if err := fs.Parse(args); err != nil {
		return c, err
	}
	if err := cli.ApplyEnv(fs, envPrefix); err != nil {
		return c, err
	}
	switch {
	case c.source != "synthetic" && c.source != "parquet":
		return c, fmt.Errorf("unknown source %q (want synthetic or parquet)", c.source)
	case c.source == "parquet" && c.file == "":
		return c, errors.New("-file is required with -source parquet")
	case c.batch < 1 || c.rate < 0 || c.count < 0:
		return c, errors.New("-batch must be positive and -rate, -count non-negative")
	}
	return c, nil
}

func run(args []string) error {
	cfg, err := parseFlags(args)
	if err != nil {
		return err
	}
	log, err := cli.NewLogger(os.Stderr, cfg.logLevel, "text")
	if err != nil {
		return err
	}
	faults, err := replay.ParseFaults(cfg.faults)
	if err != nil {
		return err
	}
	inj, err := replay.NewInjector(replay.InjectorConfig{
		Faults: faults, Start: cfg.start, BreakRate: cfg.breakRate,
		NullRate: cfg.nullRate, DriftPerEvent: cfg.driftStep, Seed: cfg.seed,
	})
	if err != nil {
		return err
	}

	var src replay.Source
	switch cfg.source {
	case "synthetic":
		src = replay.NewSynthetic(cfg.seed, replay.SyntheticEpoch)
	case "parquet":
		loc, err := time.LoadLocation(cfg.timezone)
		if err != nil {
			return fmt.Errorf("-tz: %w", err)
		}
		pq, err := replay.OpenParquet(cfg.file, loc)
		if err != nil {
			return err
		}
		defer pq.Close()
		src = pq
	}

	out, err := openSink(cfg)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Info("replay started", slog.String("source", cfg.source), slog.String("faults", cfg.faults),
		slog.Float64("rate", cfg.rate), slog.Int64("count", cfg.count))
	sent, err := pump(ctx, cfg, src, inj, out, log)
	if cerr := out.Close(); cerr != nil && err == nil {
		err = cerr
	}
	log.Info("replay finished", slog.Int64("sent", sent))
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

// pump moves events from src through the injector to out, pacing batches so
// the long-run rate matches cfg.rate.
func pump(ctx context.Context, cfg config, src replay.Source, inj *replay.Injector, out sink, log *slog.Logger) (int64, error) {
	batchSize := cfg.batch
	if cfg.rate > 0 {
		// About ten produce calls per second keeps pacing smooth at low rates.
		batchSize = max(1, min(batchSize, int(cfg.rate/10)))
	}
	started := time.Now()
	lastLog := started
	var sent int64
	batch := make([]stream.Record, 0, batchSize)
	for cfg.count == 0 || sent < cfg.count {
		batch = batch[:0]
		eof := false
		for len(batch) < batchSize && (cfg.count == 0 || sent+int64(len(batch)) < cfg.count) {
			ev, err := src.Next()
			if errors.Is(err, io.EOF) {
				eof = true
				break
			}
			if err != nil {
				return sent, err
			}
			idx := sent + int64(len(batch))
			rec, err := replay.NewRecord(cfg.topic, idx, ev, inj.Apply(idx, ev))
			if err != nil {
				return sent, err
			}
			batch = append(batch, rec)
		}
		if len(batch) > 0 {
			if err := out.Write(ctx, batch); err != nil {
				return sent, err
			}
			sent += int64(len(batch))
		}
		if eof {
			return sent, nil
		}
		if now := time.Now(); now.Sub(lastLog) >= 10*time.Second {
			log.Info("progress", slog.Int64("sent", sent),
				slog.Float64("events_per_sec", float64(sent)/now.Sub(started).Seconds()))
			lastLog = now
		}
		if cfg.rate > 0 {
			due := started.Add(time.Duration(float64(sent) / cfg.rate * float64(time.Second)))
			if wait := time.Until(due); wait > 0 {
				select {
				case <-ctx.Done():
					return sent, ctx.Err()
				case <-time.After(wait):
				}
			}
		}
		if err := ctx.Err(); err != nil {
			return sent, err
		}
	}
	return sent, nil
}

// sink is where replayed records go.
type sink interface {
	Write(ctx context.Context, recs []stream.Record) error
	Close() error
}

func openSink(cfg config) (sink, error) {
	if cfg.output == "" {
		p, err := stream.NewKafkaProducer(stream.KafkaConfig{Brokers: cli.SplitList(cfg.brokers), ClientID: "ingest-sentinel-replay"})
		if err != nil {
			return nil, err
		}
		return kafkaSink{p}, nil
	}
	if cfg.output == "-" {
		return &jsonlSink{w: bufio.NewWriter(os.Stdout)}, nil
	}
	f, err := os.Create(cfg.output)
	if err != nil {
		return nil, fmt.Errorf("open output: %w", err)
	}
	return &jsonlSink{w: bufio.NewWriter(f), c: f}, nil
}

type kafkaSink struct{ p stream.Producer }

func (s kafkaSink) Write(ctx context.Context, recs []stream.Record) error {
	return s.p.Produce(ctx, recs...)
}

func (s kafkaSink) Close() error { return s.p.Close() }

// jsonlSink writes record values, one per line. Keys and headers are
// dropped: the output is a plain event sample.
type jsonlSink struct {
	w *bufio.Writer
	c io.Closer // nil for stdout
}

func (s *jsonlSink) Write(_ context.Context, recs []stream.Record) error {
	for _, r := range recs {
		if _, err := s.w.Write(r.Value); err != nil {
			return fmt.Errorf("write output: %w", err)
		}
		if err := s.w.WriteByte('\n'); err != nil {
			return fmt.Errorf("write output: %w", err)
		}
	}
	return nil
}

func (s *jsonlSink) Close() error {
	err := s.w.Flush()
	if s.c != nil {
		err = errors.Join(err, s.c.Close())
	}
	if err != nil {
		return fmt.Errorf("close output: %w", err)
	}
	return nil
}
