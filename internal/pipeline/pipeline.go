// Package pipeline wires the sentinel together: poll a batch, validate and
// route every record, score drift windows, produce the routed records and
// only then commit the batch's offsets.
package pipeline

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/twteed/ingest-sentinel/internal/contract"
	"github.com/twteed/ingest-sentinel/internal/drift"
	"github.com/twteed/ingest-sentinel/internal/metrics"
	"github.com/twteed/ingest-sentinel/internal/router"
	"github.com/twteed/ingest-sentinel/internal/stream"
)

// Validator checks a raw payload against a data contract.
// *contract.Contract implements it.
type Validator interface {
	Validate(payload []byte) contract.Result
}

// Config holds the pipeline's collaborators. Consumer, Producer, Validator,
// Router and Metrics are required; Monitor is optional (nil disables drift
// detection).
type Config struct {
	Consumer  stream.Consumer
	Producer  stream.Producer
	Validator Validator
	Router    *router.Router
	Monitor   *drift.Monitor
	Metrics   *metrics.Metrics
	Logger    *slog.Logger
	// DrainTimeout bounds how long an in-flight batch may take to produce
	// and commit after shutdown has been requested (default 10s).
	DrainTimeout time.Duration
	// Now returns the current time; it stamps drift alerts. Defaults to
	// time.Now.
	Now func() time.Time
}

// Pipeline processes batches from a Consumer. It is single-threaded by
// design: per-batch ordering of produce-then-commit is what provides
// at-least-once delivery, and the drift monitor is not concurrency-safe.
type Pipeline struct {
	cfg Config
	log *slog.Logger
}

// New validates cfg and returns a Pipeline.
func New(cfg Config) (*Pipeline, error) {
	switch {
	case cfg.Consumer == nil:
		return nil, errors.New("pipeline: nil consumer")
	case cfg.Producer == nil:
		return nil, errors.New("pipeline: nil producer")
	case cfg.Validator == nil:
		return nil, errors.New("pipeline: nil validator")
	case cfg.Router == nil:
		return nil, errors.New("pipeline: nil router")
	case cfg.Metrics == nil:
		return nil, errors.New("pipeline: nil metrics")
	}
	if cfg.DrainTimeout <= 0 {
		cfg.DrainTimeout = 10 * time.Second
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Pipeline{cfg: cfg, log: log}, nil
}

// Run polls and processes batches until ctx is canceled, in which case it
// finishes the in-flight batch (bounded by DrainTimeout) and returns nil.
// Any produce or commit failure is returned without committing, so the
// batch is redelivered after a restart.
func (p *Pipeline) Run(ctx context.Context) error {
	for {
		recs, err := p.cfg.Consumer.Poll(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("poll: %w", err)
		}
		// Shutdown must not interrupt a batch between produce and commit;
		// give it its own deadline instead of the caller's cancellation.
		bctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.cfg.DrainTimeout)
		err = p.ProcessBatch(bctx, recs)
		cancel()
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			return nil
		}
	}
}

// ProcessBatch validates, routes and produces recs, then commits them.
func (p *Pipeline) ProcessBatch(ctx context.Context, recs []stream.Record) error {
	if len(recs) == 0 {
		return nil
	}
	m := p.cfg.Metrics
	start := time.Now()
	m.EventsIn.Add(float64(len(recs)))

	out := make([]stream.Record, 0, len(recs))
	perDest := make(map[router.Destination]int, 3)
	perReason := make(map[contract.Reason]int)

	for _, rec := range recs {
		t0 := time.Now()
		res := p.cfg.Validator.Validate(rec.Value)
		m.ValidationLatency.Observe(time.Since(t0).Seconds())

		d := p.cfg.Router.Route(rec, res)
		out = append(out, d.Record)
		perDest[d.Destination]++
		if d.Destination == router.DLQ {
			perReason[d.Reason]++
		}

		if p.cfg.Monitor == nil || !res.OK() {
			continue
		}
		fields := res.Fields()
		if fields == nil {
			continue
		}
		report, closed := p.cfg.Monitor.Observe(fields)
		if !closed {
			continue
		}
		alerts, err := p.windowClosed(report)
		if err != nil {
			return err
		}
		out = append(out, alerts...)
		perDest[router.Drift] += len(alerts)
	}

	if err := p.cfg.Producer.Produce(ctx, out...); err != nil {
		m.CommitFailures.Inc()
		return fmt.Errorf("produce %d routed records: %w", len(out), err)
	}
	if err := p.cfg.Consumer.Commit(ctx); err != nil {
		m.CommitFailures.Inc()
		return fmt.Errorf("commit after producing %d records: %w", len(out), err)
	}

	for dest, n := range perDest {
		m.EventsOut.WithLabelValues(string(dest)).Add(float64(n))
	}
	for reason, n := range perReason {
		m.Rejects.WithLabelValues(string(reason)).Add(float64(n))
	}
	m.BatchLatency.Observe(time.Since(start).Seconds())
	p.log.Debug("batch committed",
		slog.Int("records", len(recs)),
		slog.Int("clean", perDest[router.Clean]),
		slog.Int("dlq", perDest[router.DLQ]),
		slog.Int("drift_alerts", perDest[router.Drift]))
	return nil
}

// windowClosed records a closed drift window and returns its alert records.
func (p *Pipeline) windowClosed(r drift.WindowReport) ([]stream.Record, error) {
	m := p.cfg.Metrics
	m.WindowsClosed.Inc()
	attrs := make([]any, 0, len(r.Scores)+2)
	attrs = append(attrs, slog.Int64("window", r.Window), slog.Int("events", r.Count))
	for _, s := range r.Scores {
		m.PSI.WithLabelValues(s.Field).Set(s.PSI)
		attrs = append(attrs, slog.Float64("psi."+s.Field, s.PSI))
	}
	p.log.Info("drift window closed", attrs...)

	out := make([]stream.Record, 0, len(r.Alerts))
	now := p.cfg.Now()
	for _, a := range r.Alerts {
		m.DriftAlerts.WithLabelValues(a.Field).Inc()
		p.log.Warn("drift detected",
			slog.String("field", a.Field),
			slog.Float64("psi", a.PSI),
			slog.Float64("threshold", a.Threshold),
			slog.Int64("window", a.Window))
		d, err := p.cfg.Router.Alert(a, now)
		if err != nil {
			return nil, err
		}
		out = append(out, d.Record)
	}
	return out, nil
}
