package drift

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"strconv"
	"time"
)

// Kind is how a field is binned.
type Kind string

// Field kinds.
const (
	// KindNumeric fields are binned by quantile edges of the reference sample.
	KindNumeric Kind = "numeric"
	// KindCategorical fields are binned by value, keeping the most frequent
	// reference values and folding the rest into an "other" bin.
	KindCategorical Kind = "categorical"
)

// Labels of the synthetic bins appended to every field's histogram.
const (
	OtherLabel = "__other__"
	NullLabel  = "__null__"
)

// FieldSpec names a field to monitor and how to bin it.
type FieldSpec struct {
	Name string `json:"name"`
	Kind Kind   `json:"kind"`
}

// FieldBaseline is the reference histogram of one field.
//
// For numeric fields, Edges are ascending interior cut points; bin i covers
// (Edges[i-1], Edges[i]], with the first and last bins open-ended. For
// categorical fields, Categories lists the tracked values, followed by an
// "other" bin. Both kinds end with a null bin, which counts explicit nulls
// and absent fields. Counts holds one entry per bin in that order.
type FieldBaseline struct {
	Name       string    `json:"name"`
	Kind       Kind      `json:"kind"`
	Edges      []float64 `json:"edges,omitempty"`
	Categories []string  `json:"categories,omitempty"`
	Counts     []float64 `json:"counts"`
}

// NumBins returns the number of bins, including the synthetic ones.
func (f *FieldBaseline) NumBins() int {
	if f.Kind == KindNumeric {
		return len(f.Edges) + 2 // value bins + null
	}
	return len(f.Categories) + 2 // categories + other + null
}

// Labels returns a human-readable label per bin.
func (f *FieldBaseline) Labels() []string {
	labels := make([]string, 0, f.NumBins())
	if f.Kind == KindNumeric {
		lo := "-inf"
		for _, e := range f.Edges {
			hi := strconv.FormatFloat(e, 'g', 6, 64)
			labels = append(labels, "("+lo+", "+hi+"]")
			lo = hi
		}
		labels = append(labels, "("+lo+", +inf)")
	} else {
		labels = append(labels, f.Categories...)
		labels = append(labels, OtherLabel)
	}
	return append(labels, NullLabel)
}

func (f *FieldBaseline) validate() error {
	switch f.Kind {
	case KindNumeric:
		if !slices.IsSorted(f.Edges) {
			return fmt.Errorf("field %s: edges are not ascending", f.Name)
		}
	case KindCategorical:
	default:
		return fmt.Errorf("field %s: unknown kind %q", f.Name, f.Kind)
	}
	if len(f.Counts) != f.NumBins() {
		return fmt.Errorf("field %s: %d counts for %d bins", f.Name, len(f.Counts), f.NumBins())
	}
	if _, err := total(f.Counts); err != nil {
		return fmt.Errorf("field %s: %w", f.Name, err)
	}
	return nil
}

// Baseline is the reference distribution of every monitored field.
type Baseline struct {
	Contract        string          `json:"contract"`
	ContractVersion string          `json:"contract_version"`
	CreatedAt       time.Time       `json:"created_at"`
	SampleSize      int64           `json:"sample_size"`
	Fields          []FieldBaseline `json:"fields"`
}

// LoadBaseline reads and validates a baseline written by WriteFile.
func LoadBaseline(path string) (*Baseline, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("load baseline: %w", err)
	}
	var b Baseline
	if err := json.Unmarshal(raw, &b); err != nil {
		return nil, fmt.Errorf("load baseline %s: %w", path, err)
	}
	if err := b.Validate(); err != nil {
		return nil, fmt.Errorf("load baseline %s: %w", path, err)
	}
	return &b, nil
}

// Validate checks the baseline's internal consistency.
func (b *Baseline) Validate() error {
	if len(b.Fields) == 0 {
		return errors.New("baseline has no fields")
	}
	seen := make(map[string]bool, len(b.Fields))
	for i := range b.Fields {
		f := &b.Fields[i]
		if seen[f.Name] {
			return fmt.Errorf("field %s listed twice", f.Name)
		}
		seen[f.Name] = true
		if err := f.validate(); err != nil {
			return err
		}
	}
	return nil
}

// WriteFile writes the baseline as indented JSON.
func (b *Baseline) WriteFile(path string) error {
	raw, err := json.MarshalIndent(b, "", "  ")
	if err != nil {
		return fmt.Errorf("encode baseline: %w", err)
	}
	if err := os.WriteFile(path, append(raw, '\n'), 0o644); err != nil {
		return fmt.Errorf("write baseline: %w", err)
	}
	return nil
}

// BuilderConfig configures a Builder.
type BuilderConfig struct {
	Fields []FieldSpec
	// Bins is the number of quantile bins for numeric fields (default 10).
	// Fewer bins result when the sample has many tied values.
	Bins int
	// MaxCategories caps the tracked values of categorical fields
	// (default 20); rarer values share the "other" bin.
	MaxCategories int
}

// Builder accumulates a reference sample and turns it into a Baseline.
// It keeps every numeric value in memory, which is fine for reference
// samples in the hundreds of thousands of events.
type Builder struct {
	cfg     BuilderConfig
	n       int64
	numeric map[string][]float64
	nulls   map[string]float64
	cats    map[string]map[string]float64
}

// NewBuilder returns a Builder for the given fields.
func NewBuilder(cfg BuilderConfig) (*Builder, error) {
	if len(cfg.Fields) == 0 {
		return nil, errors.New("baseline builder: no fields configured")
	}
	if cfg.Bins == 0 {
		cfg.Bins = 10
	}
	if cfg.MaxCategories == 0 {
		cfg.MaxCategories = 20
	}
	if cfg.Bins < 2 || cfg.MaxCategories < 1 {
		return nil, fmt.Errorf("baseline builder: need at least 2 bins and 1 category, got %d and %d", cfg.Bins, cfg.MaxCategories)
	}
	b := &Builder{
		cfg:     cfg,
		numeric: make(map[string][]float64),
		nulls:   make(map[string]float64),
		cats:    make(map[string]map[string]float64),
	}
	for _, f := range cfg.Fields {
		switch f.Kind {
		case KindNumeric:
		case KindCategorical:
			b.cats[f.Name] = make(map[string]float64)
		default:
			return nil, fmt.Errorf("baseline builder: field %s: unknown kind %q", f.Name, f.Kind)
		}
	}
	return b, nil
}

// Observe adds one event to the sample.
func (b *Builder) Observe(event map[string]any) {
	b.n++
	for _, f := range b.cfg.Fields {
		v := event[f.Name]
		switch f.Kind {
		case KindNumeric:
			if x, ok := asFloat(v); ok {
				b.numeric[f.Name] = append(b.numeric[f.Name], x)
			} else {
				b.nulls[f.Name]++
			}
		case KindCategorical:
			if k, ok := asCategory(v); ok {
				b.cats[f.Name][k]++
			} else {
				b.nulls[f.Name]++
			}
		}
	}
}

// Count returns the number of observed events.
func (b *Builder) Count() int64 { return b.n }

// Build computes the baseline. It fails if a numeric field never had a value.
func (b *Builder) Build(contractName, contractVersion string, createdAt time.Time) (*Baseline, error) {
	if b.n == 0 {
		return nil, errors.New("baseline builder: empty sample")
	}
	out := &Baseline{
		Contract:        contractName,
		ContractVersion: contractVersion,
		CreatedAt:       createdAt.UTC(),
		SampleSize:      b.n,
	}
	for _, f := range b.cfg.Fields {
		fb := FieldBaseline{Name: f.Name, Kind: f.Kind}
		switch f.Kind {
		case KindNumeric:
			values := b.numeric[f.Name]
			if len(values) == 0 {
				return nil, fmt.Errorf("baseline builder: field %s has no numeric values", f.Name)
			}
			slices.Sort(values)
			fb.Edges = quantileEdges(values, b.cfg.Bins)
		case KindCategorical:
			fb.Categories = topCategories(b.cats[f.Name], b.cfg.MaxCategories)
		}
		h := newHistogram(&fb)
		switch f.Kind {
		case KindNumeric:
			for _, x := range b.numeric[f.Name] {
				h.counts[h.numericBin(x)]++
			}
		case KindCategorical:
			for k, c := range b.cats[f.Name] {
				h.counts[h.categoryBin(k)] += c
			}
		}
		h.counts[len(h.counts)-1] = b.nulls[f.Name]
		fb.Counts = h.counts
		out.Fields = append(out.Fields, fb)
	}
	return out, nil
}

// quantileEdges returns up to bins-1 distinct interior cut points that split
// the sorted values into roughly equal-frequency bins.
func quantileEdges(sorted []float64, bins int) []float64 {
	edges := make([]float64, 0, bins-1)
	n := len(sorted)
	for i := 1; i < bins; i++ {
		q := sorted[min(n-1, i*n/bins)]
		if len(edges) > 0 && q <= edges[len(edges)-1] {
			continue
		}
		edges = append(edges, q)
	}
	// A cut point equal to the maximum would leave the last bin empty by
	// construction; drop it.
	if len(edges) > 0 && edges[len(edges)-1] >= sorted[n-1] {
		edges = edges[:len(edges)-1]
	}
	return edges
}

// topCategories returns the most frequent keys (ties broken by key), sorted
// by key for stable output.
func topCategories(counts map[string]float64, limit int) []string {
	type kv struct {
		k string
		c float64
	}
	all := make([]kv, 0, len(counts))
	for k, c := range counts {
		all = append(all, kv{k, c})
	}
	slices.SortFunc(all, func(a, b kv) int {
		if c := cmp.Compare(b.c, a.c); c != 0 {
			return c
		}
		return cmp.Compare(a.k, b.k)
	})
	keys := make([]string, 0, min(limit, len(all)))
	for _, e := range all[:min(limit, len(all))] {
		keys = append(keys, e.k)
	}
	slices.Sort(keys)
	return keys
}

// asFloat interprets a decoded JSON value as a number. Values that are not
// finite numbers are reported as absent.
func asFloat(v any) (float64, bool) {
	var x float64
	switch t := v.(type) {
	case json.Number:
		f, err := t.Float64()
		if err != nil {
			return 0, false
		}
		x = f
	case float64:
		x = t
	case float32:
		x = float64(t)
	case int:
		x = float64(t)
	case int64:
		x = float64(t)
	default:
		return 0, false
	}
	if math.IsNaN(x) || math.IsInf(x, 0) {
		return 0, false
	}
	return x, true
}

// asCategory renders a decoded JSON scalar as a category key. Null, absent
// and non-scalar values are reported as absent.
func asCategory(v any) (string, bool) {
	switch t := v.(type) {
	case string:
		return t, true
	case json.Number:
		return t.String(), true
	case bool:
		return strconv.FormatBool(t), true
	case float64:
		return strconv.FormatFloat(t, 'f', -1, 64), true
	case int:
		return strconv.Itoa(t), true
	case int64:
		return strconv.FormatInt(t, 10), true
	default:
		return "", false
	}
}
