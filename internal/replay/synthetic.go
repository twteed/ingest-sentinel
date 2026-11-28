// Package replay produces trip events for the sentinel: a seeded synthetic
// generator, a reader for NYC TLC yellow-trip parquet files and a fault
// injector that corrupts events in controlled ways.
package replay

import (
	"math"
	"math/rand/v2"
	"time"
)

// Event is a trip event keyed by contract field name. Values are JSON-ready:
// float64, int64, string or nil.
type Event = map[string]any

// Source yields events until it returns io.EOF.
type Source interface {
	Next() (Event, error)
}

// Synthetic generates an endless, deterministic stream of plausible yellow
// taxi trips. The same seed always yields the same sequence. The shapes are
// loosely modeled on the public TLC data (log-normal distances, fares from
// the metered rate, card-heavy payments) but are not fitted to it.
type Synthetic struct {
	r     *rand.Rand
	clock time.Time
}

// SyntheticEpoch is the default pickup time of the first synthetic trip.
var SyntheticEpoch = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)

// NewSynthetic returns a generator whose first pickup is at start.
func NewSynthetic(seed uint64, start time.Time) *Synthetic {
	return &Synthetic{r: rand.New(rand.NewPCG(seed, 0x7472697073)), clock: start.UTC()}
}

// Next implements Source. It never returns an error.
func (s *Synthetic) Next() (Event, error) {
	r := s.r
	// Pickups arrive as a Poisson process averaging one every two seconds.
	s.clock = s.clock.Add(time.Duration(r.ExpFloat64() * 2 * float64(time.Second)))
	pickup := s.clock

	distance := clamp(math.Exp(math.Log(1.8)+0.7*r.NormFloat64()), 0.1, 60)
	speedMPH := clamp(11+3*r.NormFloat64(), 4, 40)
	minutes := distance / speedMPH * 60
	dropoff := pickup.Add(time.Duration(minutes * float64(time.Minute)))

	fare := round2(3 + 3.5*distance + 0.7*minutes)
	payment := pick(r, []int64{1, 2, 3, 4}, []float64{0.78, 0.18, 0.02, 0.02})
	tip := 0.0
	if payment == 1 {
		tip = round2(fare * (0.10 + 0.15*r.Float64()))
	}
	tolls := 0.0
	if r.Float64() < 0.05 {
		tolls = 6.94
	}
	congestion := 0.0
	if r.Float64() < 0.9 {
		congestion = 2.5
	}
	airport := 0.0
	if r.Float64() < 0.05 {
		airport = 1.75
	}
	const extra, mtaTax, improvement = 1.0, 0.5, 1.0

	ev := Event{
		"vendor_id":             pick(r, []int64{1, 2}, []float64{0.25, 0.75}),
		"pickup_datetime":       pickup.Format(time.RFC3339),
		"dropoff_datetime":      dropoff.Format(time.RFC3339),
		"trip_distance":         round2(distance),
		"pu_location_id":        1 + r.Int64N(263),
		"do_location_id":        1 + r.Int64N(263),
		"payment_type":          payment,
		"fare_amount":           fare,
		"extra":                 extra,
		"mta_tax":               mtaTax,
		"tip_amount":            tip,
		"tolls_amount":          tolls,
		"improvement_surcharge": improvement,
		"total_amount":          round2(fare + extra + mtaTax + tip + tolls + improvement + congestion + airport),
		"congestion_surcharge":  congestion,
		"airport_fee":           airport,
	}
	// About 2% of TLC rows lack the passenger/rate metadata entirely.
	if r.Float64() < 0.02 {
		ev["passenger_count"] = nil
		ev["ratecode_id"] = nil
		ev["store_and_fwd_flag"] = nil
	} else {
		ev["passenger_count"] = pick(r, []int64{1, 2, 3, 4, 5, 6, 0}, []float64{0.72, 0.15, 0.04, 0.02, 0.03, 0.02, 0.02})
		ev["ratecode_id"] = pick(r, []int64{1, 2, 3, 4, 5}, []float64{0.94, 0.03, 0.005, 0.005, 0.02})
		ev["store_and_fwd_flag"] = "N"
		if r.Float64() < 0.005 {
			ev["store_and_fwd_flag"] = "Y"
		}
	}
	return ev, nil
}

// pick draws from values with the given weights, which must sum to one.
func pick(r *rand.Rand, values []int64, weights []float64) int64 {
	u := r.Float64()
	for i, w := range weights {
		if u < w {
			return values[i]
		}
		u -= w
	}
	return values[len(values)-1]
}

func clamp(x, lo, hi float64) float64 { return math.Max(lo, math.Min(hi, x)) }

func round2(x float64) float64 { return math.Round(x*100) / 100 }
