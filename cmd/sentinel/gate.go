package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/twteed/ingest-sentinel/internal/cli"
	"github.com/twteed/ingest-sentinel/internal/contract"
	"github.com/twteed/ingest-sentinel/internal/drift"
	"github.com/twteed/ingest-sentinel/internal/metrics"
	"github.com/twteed/ingest-sentinel/internal/pipeline"
	"github.com/twteed/ingest-sentinel/internal/router"
	"github.com/twteed/ingest-sentinel/internal/stream"
)

type gateConfig struct {
	brokers      string
	topic        string
	group        string
	contractPath string
	baselinePath string
	window       int
	threshold    float64
	metricsAddr  string
	maxBatch     int
	drainTimeout time.Duration
	logLevel     string
	logFormat    string
}

func parseGateFlags(args []string) (gateConfig, error) {
	var c gateConfig
	fs := newFlagSet("run")
	fs.StringVar(&c.brokers, "brokers", "localhost:9092", "comma-separated seed brokers")
	fs.StringVar(&c.topic, "topic", "trips", "input topic; outputs are <topic>.clean, <topic>.dlq and <topic>.drift")
	fs.StringVar(&c.group, "group", "ingest-sentinel", "consumer group")
	fs.StringVar(&c.contractPath, "contract", "contracts/trips/v1.json", "data contract (JSON Schema)")
	fs.StringVar(&c.baselinePath, "baseline", "", "drift baseline JSON; empty disables drift detection")
	fs.IntVar(&c.window, "window", 5000, "events per tumbling drift window")
	fs.Float64Var(&c.threshold, "psi-threshold", 0.2, "PSI at or above which a field is reported as drifted")
	fs.StringVar(&c.metricsAddr, "metrics-addr", ":9100", "listen address for /metrics and /healthz")
	fs.IntVar(&c.maxBatch, "max-batch", 500, "maximum records per poll")
	fs.DurationVar(&c.drainTimeout, "drain-timeout", 10*time.Second, "time allowed to finish the in-flight batch on shutdown")
	fs.StringVar(&c.logLevel, "log-level", "info", "debug, info, warn or error")
	fs.StringVar(&c.logFormat, "log-format", "json", "json or text")
	if err := fs.Parse(args); err != nil {
		return c, err
	}
	if err := cli.ApplyEnv(fs, envPrefix); err != nil {
		return c, err
	}
	if len(cli.SplitList(c.brokers)) == 0 || c.topic == "" || c.group == "" {
		return c, errors.New("brokers, topic and group are required")
	}
	return c, nil
}

func runGate(args []string) error {
	cfg, err := parseGateFlags(args)
	if err != nil {
		return err
	}
	log, err := cli.NewLogger(os.Stderr, cfg.logLevel, cfg.logFormat)
	if err != nil {
		return err
	}

	ctr, err := contract.Load(cfg.contractPath)
	if err != nil {
		return err
	}
	var monitor *drift.Monitor
	if cfg.baselinePath != "" {
		base, err := drift.LoadBaseline(cfg.baselinePath)
		if err != nil {
			return err
		}
		if base.Contract != ctr.Name() {
			return fmt.Errorf("baseline was built for contract %q, not %q", base.Contract, ctr.Name())
		}
		if base.ContractVersion != ctr.Version().String() {
			log.Warn("baseline was built under a different contract version",
				slog.String("baseline_version", base.ContractVersion),
				slog.String("contract_version", ctr.Version().String()))
		}
		monitor, err = drift.NewMonitor(base, drift.Config{WindowSize: cfg.window, Threshold: cfg.threshold})
		if err != nil {
			return err
		}
	} else {
		log.Warn("no baseline configured; drift detection disabled")
	}

	reg := metrics.NewRegistry()
	m := metrics.New(reg)
	var health metrics.Health
	srv := metrics.NewServer(cfg.metricsAddr, reg, &health)
	srvErr := make(chan error, 1)
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			srvErr <- err
		}
		close(srvErr)
	}()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			log.Error("metrics server shutdown", slog.Any("error", err))
		}
	}()

	brokers := cli.SplitList(cfg.brokers)
	consumer, err := stream.NewKafkaConsumer(stream.KafkaConfig{
		Brokers: brokers, ClientID: "ingest-sentinel", Group: cfg.group,
		Topics: []string{cfg.topic}, MaxBatch: cfg.maxBatch, Logger: log,
	})
	if err != nil {
		return err
	}
	defer consumer.Close()
	producer, err := stream.NewKafkaProducer(stream.KafkaConfig{Brokers: brokers, ClientID: "ingest-sentinel"})
	if err != nil {
		return err
	}
	defer producer.Close()

	topics := router.TopicsFor(cfg.topic)
	p, err := pipeline.New(pipeline.Config{
		Consumer:     consumer,
		Producer:     producer,
		Validator:    ctr,
		Router:       router.New(topics, ctr.Name(), ctr.Version().String()),
		Monitor:      monitor,
		Metrics:      m,
		Logger:       log,
		DrainTimeout: cfg.drainTimeout,
	})
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Info("sentinel started",
		slog.String("input", cfg.topic),
		slog.String("clean", topics.Clean),
		slog.String("dlq", topics.DLQ),
		slog.String("drift", topics.Drift),
		slog.String("contract", ctr.Name()+"@"+ctr.Version().String()),
		slog.Bool("drift_enabled", monitor != nil),
		slog.Int("window", cfg.window),
		slog.Float64("psi_threshold", cfg.threshold),
		slog.String("metrics_addr", cfg.metricsAddr))
	health.SetHealthy(true)

	runErr := make(chan error, 1)
	go func() { runErr <- p.Run(ctx) }()

	select {
	case err = <-runErr:
	case err = <-srvErr:
		// The metrics listener failed (e.g. port in use): stop consuming
		// and let the in-flight batch finish.
		err = fmt.Errorf("metrics server: %w", err)
		stop()
		if runErr := <-runErr; runErr != nil {
			err = errors.Join(err, runErr)
		}
	}
	health.SetHealthy(false)
	if err != nil {
		return err
	}
	log.Info("sentinel stopped")
	return nil
}
