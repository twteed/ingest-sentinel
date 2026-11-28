// Package drift detects per-field distribution drift. A baseline built from
// a reference sample fixes the bins for every monitored field; the monitor
// fills the same bins over count-based tumbling windows and scores each
// window against the baseline with the Population Stability Index.
package drift

import (
	"errors"
	"fmt"
	"math"
)

// DefaultEpsilon is the additive smoothing applied to bin proportions before
// computing PSI. It keeps empty bins finite without materially changing
// well-populated ones.
const DefaultEpsilon = 1e-4

// PSI returns the Population Stability Index of actual against expected:
//
//	PSI = sum_i (a_i - e_i) * ln(a_i / e_i)
//
// where e_i and a_i are the bin proportions of the two count vectors. Each
// proportion p is smoothed as (p + epsilon) / (1 + k*epsilon) for k bins, so
// a bin that is empty on one side contributes a large but finite term and
// the smoothed proportions still sum to one. With epsilon == 0 an empty bin
// on exactly one side yields +Inf.
//
// PSI is symmetric, zero for identical distributions and grows with the
// divergence between them. Common reading: below 0.1 stable, 0.1 to 0.25
// moderate shift, above 0.25 significant shift.
func PSI(expected, actual []float64, epsilon float64) (float64, error) {
	if len(expected) != len(actual) {
		return 0, fmt.Errorf("psi: bin count mismatch: %d expected vs %d actual", len(expected), len(actual))
	}
	if len(expected) == 0 {
		return 0, errors.New("psi: no bins")
	}
	if epsilon < 0 {
		return 0, fmt.Errorf("psi: negative epsilon %g", epsilon)
	}
	eTotal, err := total(expected)
	if err != nil {
		return 0, fmt.Errorf("psi: expected: %w", err)
	}
	aTotal, err := total(actual)
	if err != nil {
		return 0, fmt.Errorf("psi: actual: %w", err)
	}

	return psi(expected, actual, eTotal, aTotal, epsilon), nil
}

// psi computes PSI for validated inputs: equal, non-zero lengths and
// positive totals.
func psi(expected, actual []float64, eTotal, aTotal, epsilon float64) float64 {
	k := float64(len(expected))
	norm := 1 + k*epsilon
	var sum float64
	for i := range expected {
		e := (expected[i]/eTotal + epsilon) / norm
		a := (actual[i]/aTotal + epsilon) / norm
		switch {
		case e == a:
			// Contributes zero, and avoids 0*ln(0/0) when epsilon is zero.
		case e == 0 || a == 0:
			return math.Inf(1)
		default:
			sum += (a - e) * math.Log(a/e)
		}
	}
	return sum
}

func total(counts []float64) (float64, error) {
	var sum float64
	for i, c := range counts {
		if c < 0 || math.IsNaN(c) || math.IsInf(c, 0) {
			return 0, fmt.Errorf("invalid count %g in bin %d", c, i)
		}
		sum += c
	}
	if sum == 0 {
		return 0, errors.New("all bins are empty")
	}
	return sum, nil
}
