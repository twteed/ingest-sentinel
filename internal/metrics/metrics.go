// Package metrics defines the sentinel's Prometheus metrics and the HTTP
// server that exposes them alongside a health endpoint.
package metrics

import (
	"net/http"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const namespace = "sentinel"

// Metrics holds every collector the pipeline updates.
type Metrics struct {
	EventsIn          prometheus.Counter
	EventsOut         *prometheus.CounterVec // label: destination
	Rejects           *prometheus.CounterVec // label: reason
	PSI               *prometheus.GaugeVec   // label: field
	DriftAlerts       *prometheus.CounterVec // label: field
	WindowsClosed     prometheus.Counter
	ValidationLatency prometheus.Histogram
	BatchLatency      prometheus.Histogram
	CommitFailures    prometheus.Counter
}

// New creates the collectors and registers them with reg.
func New(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		EventsIn: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "events_in_total",
			Help: "Records consumed from the input topic.",
		}),
		EventsOut: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "events_out_total",
			Help: "Records produced, by destination (clean, dlq, drift).",
		}, []string{"destination"}),
		Rejects: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "rejects_total",
			Help: "Records routed to the DLQ, by primary reason code.",
		}, []string{"reason"}),
		PSI: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: namespace, Name: "psi",
			Help: "Population Stability Index of the last closed window, by field.",
		}, []string{"field"}),
		DriftAlerts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "drift_alerts_total",
			Help: "Windows in which a field's PSI reached the threshold.",
		}, []string{"field"}),
		WindowsClosed: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "drift_windows_total",
			Help: "Drift windows closed and scored.",
		}),
		ValidationLatency: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: namespace, Name: "validation_duration_seconds",
			Help:    "Time to decode and validate one record against the contract.",
			Buckets: prometheus.ExponentialBuckets(1e-6, 2.5, 12), // 1us .. ~24ms
		}),
		BatchLatency: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: namespace, Name: "batch_duration_seconds",
			Help:    "Time from receiving a polled batch to committing its offsets.",
			Buckets: prometheus.ExponentialBuckets(1e-3, 2, 14), // 1ms .. ~8s
		}),
		CommitFailures: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "commit_failures_total",
			Help: "Batches whose output could not be produced or whose offsets could not be committed.",
		}),
	}
	reg.MustRegister(m.EventsIn, m.EventsOut, m.Rejects, m.PSI, m.DriftAlerts,
		m.WindowsClosed, m.ValidationLatency, m.BatchLatency, m.CommitFailures)
	return m
}

// NewRegistry returns a registry with the Go runtime and process collectors
// already registered.
func NewRegistry() *prometheus.Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return reg
}

// Health reports liveness for /healthz. The zero value is unhealthy until
// SetHealthy(true) is called.
type Health struct{ ok atomic.Bool }

// SetHealthy updates the reported state.
func (h *Health) SetHealthy(ok bool) { h.ok.Store(ok) }

// ServeHTTP implements http.Handler.
func (h *Health) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	if !h.ok.Load() {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("unavailable\n"))
		return
	}
	_, _ = w.Write([]byte("ok\n"))
}

// NewServer returns an HTTP server exposing /metrics from g and /healthz
// from h. The caller starts and shuts it down.
func NewServer(addr string, g prometheus.Gatherer, h http.Handler) *http.Server {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(g, promhttp.HandlerOpts{}))
	mux.Handle("GET /healthz", h)
	return &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
}
