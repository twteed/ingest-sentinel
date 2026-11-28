package replay

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
)

// Fault is a kind of corruption the injector can apply.
type Fault string

// Faults. The first three break the contract and should land in the DLQ; the
// last three keep events schema-valid and should be caught by drift
// detection instead.
const (
	// FaultMissingField drops the required fare_amount field.
	FaultMissingField Fault = "missing_field"
	// FaultRenamedField renames pu_location_id to the raw TLC column name
	// PULocationID, as an upstream that skipped normalization would.
	FaultRenamedField Fault = "renamed_field"
	// FaultWrongType sends trip_distance as a string.
	FaultWrongType Fault = "wrong_type"
	// FaultNullSpike nulls passenger_count on a large share of events.
	FaultNullSpike Fault = "null_spike"
	// FaultUnitChange reports trip_distance in kilometers instead of miles.
	FaultUnitChange Fault = "unit_change"
	// FaultFareDrift inflates fare_amount by a factor that grows with every
	// event, without touching total_amount.
	FaultFareDrift Fault = "fare_drift"
)

// AllFaults lists every fault in a stable order.
var AllFaults = []Fault{FaultMissingField, FaultRenamedField, FaultWrongType, FaultNullSpike, FaultUnitChange, FaultFareDrift}

// MilesToKm is the factor applied by FaultUnitChange.
const MilesToKm = 1.609344

// ParseFaults parses a comma-separated fault list. "all" selects every fault
// and an empty string selects none.
func ParseFaults(s string) ([]Fault, error) {
	if strings.TrimSpace(s) == "" {
		return nil, nil
	}
	var out []Fault
	for _, part := range strings.Split(s, ",") {
		f := Fault(strings.TrimSpace(part))
		if f == "all" {
			return slices.Clone(AllFaults), nil
		}
		if !slices.Contains(AllFaults, f) {
			return nil, fmt.Errorf("unknown fault %q (valid: %s, all)", f, joinFaults(AllFaults))
		}
		if !slices.Contains(out, f) {
			out = append(out, f)
		}
	}
	return out, nil
}

func joinFaults(fs []Fault) string {
	s := make([]string, len(fs))
	for i, f := range fs {
		s[i] = string(f)
	}
	return strings.Join(s, ", ")
}

// InjectorConfig configures an Injector.
type InjectorConfig struct {
	Faults []Fault
	// Start is the zero-based event index from which faults apply.
	Start int64
	// BreakRate is the per-event probability of each schema-breaking fault
	// (missing_field, renamed_field, wrong_type). Default 0.05.
	BreakRate float64
	// NullRate is the per-event probability that null_spike nulls
	// passenger_count. Default 0.5.
	NullRate float64
	// DriftPerEvent is how much fare_drift's multiplier grows per event
	// after Start. Default 0.0001, i.e. +10% every 1,000 events.
	DriftPerEvent float64
	// Seed makes probabilistic faults reproducible.
	Seed uint64
}

// Injector applies faults to events. It is deterministic for a given
// config and event sequence.
type Injector struct {
	cfg InjectorConfig
	r   *rand.Rand
}

// NewInjector validates cfg and returns an Injector.
func NewInjector(cfg InjectorConfig) (*Injector, error) {
	if cfg.BreakRate == 0 {
		cfg.BreakRate = 0.05
	}
	if cfg.NullRate == 0 {
		cfg.NullRate = 0.5
	}
	if cfg.DriftPerEvent == 0 {
		cfg.DriftPerEvent = 0.0001
	}
	for _, p := range []float64{cfg.BreakRate, cfg.NullRate} {
		if p < 0 || p > 1 {
			return nil, fmt.Errorf("fault rate %g outside [0, 1]", p)
		}
	}
	if cfg.Start < 0 || cfg.DriftPerEvent < 0 {
		return nil, fmt.Errorf("fault start and drift must be non-negative, got %d and %g", cfg.Start, cfg.DriftPerEvent)
	}
	return &Injector{cfg: cfg, r: rand.New(rand.NewPCG(cfg.Seed, 0x6661756c74))}, nil
}

// Apply corrupts ev in place according to the configured faults, given the
// event's zero-based index in the stream, and returns the faults it applied.
// Schema-breaking faults are drawn independently, so one event may carry
// several.
func (in *Injector) Apply(index int64, ev Event) []Fault {
	if index < in.cfg.Start || len(in.cfg.Faults) == 0 {
		return nil
	}
	var applied []Fault
	for _, f := range in.cfg.Faults {
		// Draw for every probabilistic fault whether or not the field is
		// present, so the random sequence does not depend on the data.
		switch f {
		case FaultMissingField:
			if in.r.Float64() < in.cfg.BreakRate {
				delete(ev, "fare_amount")
				applied = append(applied, f)
			}
		case FaultRenamedField:
			if in.r.Float64() < in.cfg.BreakRate {
				if v, ok := ev["pu_location_id"]; ok {
					delete(ev, "pu_location_id")
					ev["PULocationID"] = v
					applied = append(applied, f)
				}
			}
		case FaultWrongType:
			if in.r.Float64() < in.cfg.BreakRate {
				if v, ok := ev["trip_distance"].(float64); ok {
					ev["trip_distance"] = strconv.FormatFloat(v, 'f', 2, 64)
					applied = append(applied, f)
				}
			}
		case FaultNullSpike:
			if in.r.Float64() < in.cfg.NullRate {
				ev["passenger_count"] = nil
				applied = append(applied, f)
			}
		case FaultUnitChange:
			if v, ok := ev["trip_distance"].(float64); ok {
				ev["trip_distance"] = round2(v * MilesToKm)
				applied = append(applied, f)
			}
		case FaultFareDrift:
			if v, ok := ev["fare_amount"].(float64); ok {
				factor := 1 + in.cfg.DriftPerEvent*float64(index-in.cfg.Start)
				ev["fare_amount"] = round2(v * factor)
				applied = append(applied, f)
			}
		}
	}
	return applied
}
