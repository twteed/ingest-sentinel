package drift

import (
	"errors"
	"fmt"
	"slices"
	"sort"
)

// histogram counts one field's values into the bins of its baseline.
type histogram struct {
	base      *FieldBaseline
	baseTotal float64
	counts    []float64
	catIndex  map[string]int
}

func newHistogram(fb *FieldBaseline) *histogram {
	h := &histogram{base: fb, counts: make([]float64, fb.NumBins())}
	for _, c := range fb.Counts {
		h.baseTotal += c
	}
	if fb.Kind == KindCategorical {
		h.catIndex = make(map[string]int, len(fb.Categories))
		for i, c := range fb.Categories {
			h.catIndex[c] = i
		}
	}
	return h
}

func (h *histogram) observe(v any) {
	switch h.base.Kind {
	case KindNumeric:
		if x, ok := asFloat(v); ok {
			h.counts[h.numericBin(x)]++
			return
		}
	case KindCategorical:
		if k, ok := asCategory(v); ok {
			h.counts[h.categoryBin(k)]++
			return
		}
	}
	h.counts[len(h.counts)-1]++ // null bin
}

// numericBin returns the bin for x: the index of the first edge >= x, so bin
// i covers (Edges[i-1], Edges[i]].
func (h *histogram) numericBin(x float64) int {
	return sort.SearchFloat64s(h.base.Edges, x)
}

func (h *histogram) categoryBin(k string) int {
	if i, ok := h.catIndex[k]; ok {
		return i
	}
	return len(h.base.Categories) // other
}

func (h *histogram) reset() { clear(h.counts) }

// Config configures a Monitor.
type Config struct {
	// WindowSize is the number of events per tumbling window.
	WindowSize int
	// Threshold is the PSI at or above which a field is reported as drifted.
	Threshold float64
	// Epsilon is the PSI smoothing term; zero means DefaultEpsilon.
	Epsilon float64
}

// FieldScore is one field's PSI for a closed window.
type FieldScore struct {
	Field   string  `json:"field"`
	PSI     float64 `json:"psi"`
	Drifted bool    `json:"drifted"`
}

// Alert describes a field whose distribution in a window drifted from the
// baseline. It is the payload of drift-topic records.
type Alert struct {
	Contract        string    `json:"contract"`
	ContractVersion string    `json:"contract_version"`
	Field           string    `json:"field"`
	Kind            Kind      `json:"kind"`
	PSI             float64   `json:"psi"`
	Threshold       float64   `json:"threshold"`
	Window          int64     `json:"window"`
	WindowSize      int       `json:"window_size"`
	Bins            []string  `json:"bins"`
	Expected        []float64 `json:"expected"`
	Observed        []float64 `json:"observed"`
}

// WindowReport summarizes a closed window.
type WindowReport struct {
	Window int64        // 1-based window sequence number
	Count  int          // events in the window
	Scores []FieldScore // one per baseline field, in baseline order
	Alerts []Alert      // drifted fields only
}

// Monitor scores count-based tumbling windows of events against a baseline.
// It is not safe for concurrent use; the pipeline drives it from a single
// goroutine.
type Monitor struct {
	base   *Baseline
	cfg    Config
	hists  []*histogram
	n      int
	window int64
}

// NewMonitor returns a Monitor for the baseline.
func NewMonitor(base *Baseline, cfg Config) (*Monitor, error) {
	if base == nil {
		return nil, errors.New("drift monitor: nil baseline")
	}
	if err := base.Validate(); err != nil {
		return nil, fmt.Errorf("drift monitor: %w", err)
	}
	if cfg.WindowSize < 1 {
		return nil, fmt.Errorf("drift monitor: window size must be positive, got %d", cfg.WindowSize)
	}
	if cfg.Threshold <= 0 {
		return nil, fmt.Errorf("drift monitor: threshold must be positive, got %g", cfg.Threshold)
	}
	if cfg.Epsilon == 0 {
		cfg.Epsilon = DefaultEpsilon
	}
	m := &Monitor{base: base, cfg: cfg}
	for i := range base.Fields {
		m.hists = append(m.hists, newHistogram(&base.Fields[i]))
	}
	return m, nil
}

// Fields returns the monitored field names in baseline order.
func (m *Monitor) Fields() []string {
	names := make([]string, len(m.base.Fields))
	for i, f := range m.base.Fields {
		names[i] = f.Name
	}
	return names
}

// Observe adds a contract-valid event to the current window. When the event
// completes the window, Observe scores it, starts a new window and returns
// the report with ok set.
func (m *Monitor) Observe(event map[string]any) (report WindowReport, ok bool) {
	for _, h := range m.hists {
		h.observe(event[h.base.Name])
	}
	m.n++
	if m.n < m.cfg.WindowSize {
		return WindowReport{}, false
	}
	return m.close(), true
}

func (m *Monitor) close() WindowReport {
	m.window++
	r := WindowReport{Window: m.window, Count: m.n, Scores: make([]FieldScore, 0, len(m.hists))}
	for _, h := range m.hists {
		// The histograms share the baseline's bins, the baseline total was
		// validated as positive and every event lands in exactly one bin, so
		// the window total is m.n > 0.
		score := psi(h.base.Counts, h.counts, h.baseTotal, float64(m.n), m.cfg.Epsilon)
		drifted := score >= m.cfg.Threshold
		r.Scores = append(r.Scores, FieldScore{Field: h.base.Name, PSI: score, Drifted: drifted})
		if drifted {
			r.Alerts = append(r.Alerts, Alert{
				Contract:        m.base.Contract,
				ContractVersion: m.base.ContractVersion,
				Field:           h.base.Name,
				Kind:            h.base.Kind,
				PSI:             score,
				Threshold:       m.cfg.Threshold,
				Window:          m.window,
				WindowSize:      m.n,
				Bins:            h.base.Labels(),
				Expected:        proportions(h.base.Counts),
				Observed:        proportions(h.counts),
			})
		}
		h.reset()
	}
	m.n = 0
	return r
}

func proportions(counts []float64) []float64 {
	var sum float64
	for _, c := range counts {
		sum += c
	}
	out := slices.Clone(counts)
	if sum == 0 {
		return out
	}
	for i := range out {
		out[i] /= sum
	}
	return out
}
