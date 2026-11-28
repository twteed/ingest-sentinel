package drift

import (
	"encoding/json"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

var testFields = []FieldSpec{
	{Name: "x", Kind: KindNumeric},
	{Name: "color", Kind: KindCategorical},
}

// sampleEvent draws x from N(mean, 1) and color from a fixed mix with 5% nulls.
func sampleEvent(r *rand.Rand, mean float64) map[string]any {
	ev := map[string]any{"x": json.Number(formatFloat(r.NormFloat64() + mean))}
	switch u := r.Float64(); {
	case u < 0.5:
		ev["color"] = "red"
	case u < 0.8:
		ev["color"] = "green"
	case u < 0.95:
		ev["color"] = "blue"
	default:
		ev["color"] = nil
	}
	return ev
}

func formatFloat(f float64) string {
	b, _ := json.Marshal(f)
	return string(b)
}

func buildBaseline(t *testing.T, n int, seed uint64) *Baseline {
	t.Helper()
	b, err := NewBuilder(BuilderConfig{Fields: testFields})
	if err != nil {
		t.Fatal(err)
	}
	r := rand.New(rand.NewPCG(seed, 1))
	for range n {
		b.Observe(sampleEvent(r, 0))
	}
	base, err := b.Build("test", "1.0.0", time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	return base
}

func TestBuilderQuantileBins(t *testing.T) {
	base := buildBaseline(t, 10000, 1)
	x := base.Fields[0]
	if x.Kind != KindNumeric || len(x.Edges) != 9 {
		t.Fatalf("x: kind %s with %d edges, want numeric with 9", x.Kind, len(x.Edges))
	}
	if !slices.IsSorted(x.Edges) {
		t.Errorf("edges not sorted: %v", x.Edges)
	}
	// Equal-frequency bins: each value bin holds about a tenth of the sample.
	for i, c := range x.Counts[:10] {
		if c < 900 || c > 1100 {
			t.Errorf("bin %d count = %v, want about 1000", i, c)
		}
	}
	if null := x.Counts[len(x.Counts)-1]; null != 0 {
		t.Errorf("x null count = %v, want 0", null)
	}

	color := base.Fields[1]
	if want := []string{"blue", "green", "red"}; !slices.Equal(color.Categories, want) {
		t.Errorf("categories = %v, want %v", color.Categories, want)
	}
	if got := color.Labels(); !slices.Equal(got, []string{"blue", "green", "red", OtherLabel, NullLabel}) {
		t.Errorf("labels = %v", got)
	}
	if null := color.Counts[len(color.Counts)-1]; null < 400 || null > 600 {
		t.Errorf("color null count = %v, want about 500", null)
	}
}

func TestBuilderEdgeCases(t *testing.T) {
	t.Run("tied values collapse edges", func(t *testing.T) {
		b, _ := NewBuilder(BuilderConfig{Fields: []FieldSpec{{Name: "n", Kind: KindNumeric}}})
		for i := range 1000 {
			b.Observe(map[string]any{"n": float64(i % 3)})
		}
		base, err := b.Build("t", "1.0.0", time.Now())
		if err != nil {
			t.Fatal(err)
		}
		if got := base.Fields[0].Edges; !slices.Equal(got, []float64{0, 1}) {
			t.Errorf("edges = %v, want [0 1]", got)
		}
	})
	t.Run("rare categories fold into other", func(t *testing.T) {
		b, _ := NewBuilder(BuilderConfig{Fields: []FieldSpec{{Name: "c", Kind: KindCategorical}}, MaxCategories: 2})
		for _, v := range []string{"a", "a", "a", "b", "b", "c"} {
			b.Observe(map[string]any{"c": v})
		}
		base, err := b.Build("t", "1.0.0", time.Now())
		if err != nil {
			t.Fatal(err)
		}
		f := base.Fields[0]
		if !slices.Equal(f.Categories, []string{"a", "b"}) || !slices.Equal(f.Counts, []float64{3, 2, 1, 0}) {
			t.Errorf("categories %v counts %v", f.Categories, f.Counts)
		}
	})
	t.Run("numeric field without values", func(t *testing.T) {
		b, _ := NewBuilder(BuilderConfig{Fields: []FieldSpec{{Name: "n", Kind: KindNumeric}}})
		b.Observe(map[string]any{"n": nil})
		if _, err := b.Build("t", "1.0.0", time.Now()); err == nil {
			t.Fatal("Build succeeded, want error")
		}
	})
	t.Run("empty sample", func(t *testing.T) {
		b, _ := NewBuilder(BuilderConfig{Fields: testFields})
		if _, err := b.Build("t", "1.0.0", time.Now()); err == nil {
			t.Fatal("Build succeeded, want error")
		}
	})
	t.Run("bad config", func(t *testing.T) {
		for _, cfg := range []BuilderConfig{
			{},
			{Fields: testFields, Bins: 1},
			{Fields: []FieldSpec{{Name: "z", Kind: "ordinal"}}},
		} {
			if _, err := NewBuilder(cfg); err == nil {
				t.Errorf("NewBuilder(%+v) succeeded, want error", cfg)
			}
		}
	})
}

func TestBaselineRoundTrip(t *testing.T) {
	base := buildBaseline(t, 2000, 2)
	path := filepath.Join(t.TempDir(), "baseline.json")
	if err := base.WriteFile(path); err != nil {
		t.Fatal(err)
	}
	got, err := LoadBaseline(path)
	if err != nil {
		t.Fatal(err)
	}
	if got.SampleSize != base.SampleSize || len(got.Fields) != len(base.Fields) ||
		!slices.Equal(got.Fields[0].Edges, base.Fields[0].Edges) ||
		!slices.Equal(got.Fields[1].Counts, base.Fields[1].Counts) {
		t.Errorf("round trip mismatch:\n got %+v\nwant %+v", got, base)
	}
}

func TestBaselineValidate(t *testing.T) {
	tests := map[string]Baseline{
		"no fields":       {},
		"count mismatch":  {Fields: []FieldBaseline{{Name: "x", Kind: KindNumeric, Edges: []float64{1}, Counts: []float64{1, 1}}}},
		"unsorted edges":  {Fields: []FieldBaseline{{Name: "x", Kind: KindNumeric, Edges: []float64{2, 1}, Counts: []float64{1, 1, 1, 0}}}},
		"unknown kind":    {Fields: []FieldBaseline{{Name: "x", Kind: "ordinal", Counts: []float64{1, 0}}}},
		"all bins empty":  {Fields: []FieldBaseline{{Name: "c", Kind: KindCategorical, Categories: []string{"a"}, Counts: []float64{0, 0, 0}}}},
		"duplicate field": {Fields: []FieldBaseline{{Name: "c", Kind: KindCategorical, Counts: []float64{1, 0}}, {Name: "c", Kind: KindCategorical, Counts: []float64{1, 0}}}},
	}
	for name, b := range tests {
		t.Run(name, func(t *testing.T) {
			if err := b.Validate(); err == nil {
				t.Fatal("Validate succeeded, want error")
			}
		})
	}
}

func TestHistogramBinning(t *testing.T) {
	fb := &FieldBaseline{Name: "x", Kind: KindNumeric, Edges: []float64{1, 2, 3}, Counts: []float64{1, 1, 1, 1, 0}}
	h := newHistogram(fb)
	for _, v := range []any{0.5, 1.0, 1.5, 2.0, 3.0, 3.5, json.Number("2.5"), nil, "oops", json.Number("NaN")} {
		h.observe(v)
	}
	// (-inf,1] gets 0.5,1.0; (1,2] gets 1.5,2.0; (2,3] gets 3.0,2.5;
	// (3,+inf) gets 3.5; nulls and unusable values go to the null bin.
	if want := []float64{2, 2, 2, 1, 3}; !slices.Equal(h.counts, want) {
		t.Errorf("counts = %v, want %v", h.counts, want)
	}
}

func TestMonitorWindowing(t *testing.T) {
	base := buildBaseline(t, 20000, 3)
	m, err := NewMonitor(base, Config{WindowSize: 1000, Threshold: 0.2})
	if err != nil {
		t.Fatal(err)
	}
	r := rand.New(rand.NewPCG(4, 1))

	var reports []WindowReport
	for i := range 3500 {
		rep, ok := m.Observe(sampleEvent(r, 0))
		if ok {
			if (i+1)%1000 != 0 {
				t.Fatalf("window closed after event %d, want multiples of 1000", i+1)
			}
			reports = append(reports, rep)
		}
	}
	if len(reports) != 3 {
		t.Fatalf("closed %d windows, want 3 (the partial fourth stays open)", len(reports))
	}
	for i, rep := range reports {
		if rep.Window != int64(i+1) || rep.Count != 1000 {
			t.Errorf("report %d: window %d count %d", i, rep.Window, rep.Count)
		}
		if len(rep.Scores) != len(testFields) {
			t.Errorf("report %d: %d scores, want %d", i, len(rep.Scores), len(testFields))
		}
		if len(rep.Alerts) != 0 {
			t.Errorf("report %d: unexpected alerts on in-distribution data: %+v", i, rep.Scores)
		}
	}
}

func TestMonitorDetectsShift(t *testing.T) {
	base := buildBaseline(t, 20000, 5)
	m, err := NewMonitor(base, Config{WindowSize: 1000, Threshold: 0.2})
	if err != nil {
		t.Fatal(err)
	}
	r := rand.New(rand.NewPCG(6, 1))

	// First window in distribution, second shifted by one standard deviation.
	var reports []WindowReport
	for i := range 2000 {
		mean := 0.0
		if i >= 1000 {
			mean = 1
		}
		if rep, ok := m.Observe(sampleEvent(r, mean)); ok {
			reports = append(reports, rep)
		}
	}
	if len(reports) != 2 {
		t.Fatalf("got %d reports, want 2", len(reports))
	}
	if len(reports[0].Alerts) != 0 {
		t.Errorf("window 1 alerted: %+v", reports[0].Alerts)
	}
	alerts := reports[1].Alerts
	if len(alerts) != 1 || alerts[0].Field != "x" {
		t.Fatalf("window 2 alerts = %+v, want one on x", alerts)
	}
	a := alerts[0]
	if a.PSI < 0.2 || a.Window != 2 || a.Contract != "test" || len(a.Bins) != len(a.Observed) || len(a.Bins) != len(a.Expected) {
		t.Errorf("alert = %+v", a)
	}
	if a.Threshold != 0.2 || a.WindowSize != 1000 {
		t.Errorf("alert threshold %v window size %d", a.Threshold, a.WindowSize)
	}
}

func TestMonitorDetectsNullSpike(t *testing.T) {
	base := buildBaseline(t, 20000, 7)
	m, err := NewMonitor(base, Config{WindowSize: 500, Threshold: 0.2})
	if err != nil {
		t.Fatal(err)
	}
	r := rand.New(rand.NewPCG(8, 1))
	var rep WindowReport
	for range 500 {
		ev := sampleEvent(r, 0)
		if r.Float64() < 0.4 {
			delete(ev, "color") // absent counts as null
		}
		rep, _ = m.Observe(ev)
	}
	if len(rep.Alerts) != 1 || rep.Alerts[0].Field != "color" {
		t.Fatalf("alerts = %+v, want one on color", rep.Alerts)
	}
}

func TestNewMonitorRejectsBadConfig(t *testing.T) {
	base := buildBaseline(t, 100, 9)
	for _, cfg := range []Config{{WindowSize: 0, Threshold: 0.2}, {WindowSize: 10, Threshold: 0}} {
		if _, err := NewMonitor(base, cfg); err == nil {
			t.Errorf("NewMonitor(%+v) succeeded, want error", cfg)
		}
	}
	if _, err := NewMonitor(nil, Config{WindowSize: 10, Threshold: 0.2}); err == nil {
		t.Error("NewMonitor(nil) succeeded, want error")
	}
}
