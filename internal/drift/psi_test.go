package drift

import (
	"math"
	"testing"
)

func TestPSIKnownValues(t *testing.T) {
	tests := []struct {
		name             string
		expected, actual []float64
		want             float64
	}{
		{
			name:     "two bins",
			expected: []float64{50, 50},
			actual:   []float64{25, 75},
			// 0.25*ln(0.75/0.5) - 0.25*ln(0.25/0.5)
			want: 0.25*math.Log(1.5) + 0.25*math.Log(2),
		},
		{
			name:     "counts are normalized independently",
			expected: []float64{1, 1, 2},
			actual:   []float64{100, 100, 200},
			want:     0,
		},
		{
			name:     "four bins",
			expected: []float64{0.1, 0.2, 0.3, 0.4},
			actual:   []float64{0.4, 0.3, 0.2, 0.1},
			want:     0.3*math.Log(4) + 0.1*math.Log(1.5) - 0.1*math.Log(2.0/3) - 0.3*math.Log(0.25),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := PSI(tt.expected, tt.actual, 0)
			if err != nil {
				t.Fatal(err)
			}
			if math.Abs(got-tt.want) > 1e-12 {
				t.Errorf("PSI = %.12f, want %.12f", got, tt.want)
			}
			// PSI is symmetric.
			rev, err := PSI(tt.actual, tt.expected, 0)
			if err != nil {
				t.Fatal(err)
			}
			if math.Abs(rev-got) > 1e-12 {
				t.Errorf("PSI not symmetric: %.12f vs %.12f", got, rev)
			}
		})
	}
}

func TestPSISmoothingIsSmall(t *testing.T) {
	e := []float64{50, 50}
	a := []float64{25, 75}
	raw, _ := PSI(e, a, 0)
	smoothed, err := PSI(e, a, DefaultEpsilon)
	if err != nil {
		t.Fatal(err)
	}
	if math.Abs(raw-smoothed) > 1e-3 {
		t.Errorf("smoothing moved PSI from %.6f to %.6f", raw, smoothed)
	}
}

func TestPSIIdenticalIsZero(t *testing.T) {
	d := []float64{120, 340, 90, 0, 450}
	got, err := PSI(d, d, DefaultEpsilon)
	if err != nil {
		t.Fatal(err)
	}
	if math.Abs(got) > 1e-12 {
		t.Errorf("PSI(identical) = %g, want 0", got)
	}
}

func TestPSIShiftedExceedsThreshold(t *testing.T) {
	// Ten equal-frequency baseline bins; the window has moved two bins up,
	// the kind of shift a multiplicative unit change produces.
	base := []float64{10, 10, 10, 10, 10, 10, 10, 10, 10, 10}
	shifted := []float64{0, 0, 10, 10, 10, 10, 10, 10, 10, 30}
	got, err := PSI(base, shifted, DefaultEpsilon)
	if err != nil {
		t.Fatal(err)
	}
	if got < 0.25 {
		t.Errorf("PSI(shifted) = %.4f, want >= 0.25", got)
	}

	// A small wobble stays well under the conventional 0.1 "stable" line.
	wobble := []float64{11, 9, 10, 10, 10, 10, 9, 11, 10, 10}
	got, err = PSI(base, wobble, DefaultEpsilon)
	if err != nil {
		t.Fatal(err)
	}
	if got > 0.1 {
		t.Errorf("PSI(wobble) = %.4f, want < 0.1", got)
	}
}

func TestPSIEmptyBins(t *testing.T) {
	e := []float64{100, 0}
	a := []float64{50, 50}

	if got, err := PSI(e, a, 0); err != nil || !math.IsInf(got, 1) {
		t.Errorf("PSI without smoothing = %v, %v; want +Inf", got, err)
	}
	got, err := PSI(e, a, DefaultEpsilon)
	if err != nil {
		t.Fatal(err)
	}
	if math.IsInf(got, 0) || math.IsNaN(got) || got <= 1 {
		t.Errorf("PSI with smoothing = %v, want large and finite", got)
	}
	// Empty on both sides contributes nothing.
	if got, err := PSI([]float64{5, 0, 5}, []float64{5, 0, 5}, 0); err != nil || got != 0 {
		t.Errorf("PSI with shared empty bin = %v, %v; want 0", got, err)
	}
}

func TestPSIErrors(t *testing.T) {
	tests := map[string]struct {
		e, a []float64
		eps  float64
	}{
		"length mismatch":  {e: []float64{1, 2}, a: []float64{1}},
		"no bins":          {e: nil, a: nil},
		"empty expected":   {e: []float64{0, 0}, a: []float64{1, 1}},
		"empty actual":     {e: []float64{1, 1}, a: []float64{0, 0}},
		"negative count":   {e: []float64{1, -1}, a: []float64{1, 1}},
		"nan count":        {e: []float64{1, math.NaN()}, a: []float64{1, 1}},
		"negative epsilon": {e: []float64{1, 1}, a: []float64{1, 1}, eps: -1},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := PSI(tt.e, tt.a, tt.eps); err == nil {
				t.Fatal("PSI succeeded, want error")
			}
		})
	}
}
