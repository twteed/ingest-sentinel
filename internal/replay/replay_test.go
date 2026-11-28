package replay

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"math"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"
	_ "time/tzdata" // the test must not depend on the host's zone database

	"github.com/parquet-go/parquet-go"

	"github.com/twteed/ingest-sentinel/internal/contract"
)

func loadContract(t *testing.T) *contract.Contract {
	t.Helper()
	c, err := contract.Load(filepath.Join("..", "..", "contracts", "trips", "v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func mustNext(t *testing.T, s Source) Event {
	t.Helper()
	ev, err := s.Next()
	if err != nil {
		t.Fatal(err)
	}
	return ev
}

func TestSyntheticIsDeterministic(t *testing.T) {
	a := NewSynthetic(42, SyntheticEpoch)
	b := NewSynthetic(42, SyntheticEpoch)
	c := NewSynthetic(43, SyntheticEpoch)
	differs := false
	for i := range 500 {
		ea, eb, ec := mustNext(t, a), mustNext(t, b), mustNext(t, c)
		ja, _ := json.Marshal(ea)
		jb, _ := json.Marshal(eb)
		jc, _ := json.Marshal(ec)
		if !bytes.Equal(ja, jb) {
			t.Fatalf("event %d differs for the same seed:\n%s\n%s", i, ja, jb)
		}
		if !bytes.Equal(ja, jc) {
			differs = true
		}
	}
	if !differs {
		t.Error("different seeds produced identical streams")
	}
}

func TestSyntheticEventsSatisfyContract(t *testing.T) {
	c := loadContract(t)
	s := NewSynthetic(7, SyntheticEpoch)
	prev := ""
	for i := range 5000 {
		ev := mustNext(t, s)
		payload, err := json.Marshal(ev)
		if err != nil {
			t.Fatal(err)
		}
		if res := c.Validate(payload); !res.OK() {
			t.Fatalf("event %d violates the contract: %v\n%s", i, res.Violations, payload)
		}
		pickup := ev["pickup_datetime"].(string)
		if pickup < prev {
			t.Fatalf("event %d pickup %s before previous %s", i, pickup, prev)
		}
		prev = pickup
	}
}

func TestParseFaults(t *testing.T) {
	tests := []struct {
		in      string
		want    []Fault
		wantErr bool
	}{
		{in: "", want: nil},
		{in: "unit_change", want: []Fault{FaultUnitChange}},
		{in: "null_spike, fare_drift,null_spike", want: []Fault{FaultNullSpike, FaultFareDrift}},
		{in: "all", want: AllFaults},
		{in: "unit_change,bogus", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.in, func(t *testing.T) {
			got, err := ParseFaults(tt.in)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
			if !slices.Equal(got, tt.want) {
				t.Errorf("got %v, want %v", got, tt.want)
			}
		})
	}
}

func TestInjectorFaults(t *testing.T) {
	c := loadContract(t)

	tests := []struct {
		fault      Fault
		cfg        InjectorConfig
		wantReason contract.Reason // empty: event stays contract-valid
		check      func(t *testing.T, orig, got Event)
	}{
		{
			fault:      FaultMissingField,
			cfg:        InjectorConfig{BreakRate: 1},
			wantReason: contract.ReasonMissingField,
			check: func(t *testing.T, _, got Event) {
				if _, ok := got["fare_amount"]; ok {
					t.Error("fare_amount still present")
				}
			},
		},
		{
			fault:      FaultRenamedField,
			cfg:        InjectorConfig{BreakRate: 1},
			wantReason: contract.ReasonMissingField,
			check: func(t *testing.T, orig, got Event) {
				if got["PULocationID"] != orig["pu_location_id"] {
					t.Errorf("PULocationID = %v, want %v", got["PULocationID"], orig["pu_location_id"])
				}
			},
		},
		{
			fault:      FaultWrongType,
			cfg:        InjectorConfig{BreakRate: 1},
			wantReason: contract.ReasonTypeMismatch,
			check: func(t *testing.T, _, got Event) {
				if _, ok := got["trip_distance"].(string); !ok {
					t.Errorf("trip_distance = %T, want string", got["trip_distance"])
				}
			},
		},
		{
			fault: FaultNullSpike,
			cfg:   InjectorConfig{NullRate: 1},
			check: func(t *testing.T, _, got Event) {
				if v, ok := got["passenger_count"]; !ok || v != nil {
					t.Errorf("passenger_count = %v, want null", v)
				}
			},
		},
		{
			fault: FaultUnitChange,
			check: func(t *testing.T, orig, got Event) {
				want := round2(orig["trip_distance"].(float64) * MilesToKm)
				if got["trip_distance"] != want {
					t.Errorf("trip_distance = %v, want %v", got["trip_distance"], want)
				}
			},
		},
		{
			fault: FaultFareDrift,
			cfg:   InjectorConfig{DriftPerEvent: 0.01},
			check: func(t *testing.T, orig, got Event) {
				// Applied at index 10 with Start 0: factor 1.10.
				want := round2(orig["fare_amount"].(float64) * 1.10)
				if math.Abs(got["fare_amount"].(float64)-want) > 1e-9 {
					t.Errorf("fare_amount = %v, want %v", got["fare_amount"], want)
				}
				if got["total_amount"] != orig["total_amount"] {
					t.Error("total_amount changed; drift must only touch fare_amount")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(string(tt.fault), func(t *testing.T) {
			cfg := tt.cfg
			cfg.Faults = []Fault{tt.fault}
			in, err := NewInjector(cfg)
			if err != nil {
				t.Fatal(err)
			}
			orig := mustNext(t, NewSynthetic(1, SyntheticEpoch))
			orig["passenger_count"] = int64(1) // so null_spike is observable
			ev := cloneEvent(orig)

			applied := in.Apply(10, ev)
			if !slices.Equal(applied, []Fault{tt.fault}) {
				t.Fatalf("applied = %v, want [%s]", applied, tt.fault)
			}
			tt.check(t, orig, ev)

			payload, _ := json.Marshal(ev)
			res := c.Validate(payload)
			switch {
			case tt.wantReason == "" && !res.OK():
				t.Errorf("fault should keep the event valid, got %v", res.Violations)
			case tt.wantReason != "" && (res.OK() || res.Primary().Reason != tt.wantReason):
				t.Errorf("want primary reason %s, got %+v", tt.wantReason, res.Violations)
			}
		})
	}
}

func TestInjectorRespectsStartAndRate(t *testing.T) {
	in, err := NewInjector(InjectorConfig{Faults: []Fault{FaultMissingField}, Start: 100, BreakRate: 0.2, Seed: 3})
	if err != nil {
		t.Fatal(err)
	}
	src := NewSynthetic(2, SyntheticEpoch)
	hits := 0
	for i := range int64(10100) {
		applied := in.Apply(i, mustNext(t, src))
		if i < 100 && len(applied) > 0 {
			t.Fatalf("fault applied at index %d before start", i)
		}
		if len(applied) > 0 {
			hits++
		}
	}
	if rate := float64(hits) / 10000; math.Abs(rate-0.2) > 0.02 {
		t.Errorf("observed fault rate %.3f, want about 0.2", rate)
	}
}

func TestInjectorIsDeterministic(t *testing.T) {
	run := func() []int {
		in, _ := NewInjector(InjectorConfig{Faults: AllFaults, Seed: 9})
		src := NewSynthetic(9, SyntheticEpoch)
		var counts []int
		for i := range int64(300) {
			counts = append(counts, len(in.Apply(i, mustNext(t, src))))
		}
		return counts
	}
	if a, b := run(), run(); !slices.Equal(a, b) {
		t.Fatal("injector is not deterministic for a fixed seed")
	}
}

func TestNewInjectorValidates(t *testing.T) {
	for _, cfg := range []InjectorConfig{{BreakRate: 1.5}, {NullRate: -0.1}, {Start: -1}, {DriftPerEvent: -1}} {
		if _, err := NewInjector(cfg); err == nil {
			t.Errorf("NewInjector(%+v) succeeded, want error", cfg)
		}
	}
}

func cloneEvent(e Event) Event {
	out := make(Event, len(e))
	for k, v := range e {
		out[k] = v
	}
	return out
}

// tlcRow mirrors a subset of the TLC yellow-trip parquet schema, including
// its inconsistencies: mixed-case names, naive timestamps and a rate code
// stored as a double.
type tlcRow struct {
	VendorID       int32    `parquet:"VendorID"`
	Pickup         int64    `parquet:"tpep_pickup_datetime,timestamp(microsecond:local)"`
	Dropoff        int64    `parquet:"tpep_dropoff_datetime,timestamp(microsecond:local)"`
	PassengerCount *int64   `parquet:"passenger_count,optional"`
	TripDistance   float64  `parquet:"trip_distance"`
	RatecodeID     *float64 `parquet:"RatecodeID,optional"`
	StoreAndFwd    *string  `parquet:"store_and_fwd_flag,optional"`
	PULocationID   int32    `parquet:"PULocationID"`
	DOLocationID   int32    `parquet:"DOLocationID"`
	PaymentType    int64    `parquet:"payment_type"`
	FareAmount     float64  `parquet:"fare_amount"`
	TotalAmount    float64  `parquet:"total_amount"`
	AirportFee     *float64 `parquet:"Airport_fee,optional"`
	Unmapped       string   `parquet:"some_future_column"`
}

func ptr[T any](v T) *T { return &v }

func TestParquetSource(t *testing.T) {
	ny, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	// Wall-clock 2024-01-15 08:30:00 as TLC stores it (no zone).
	wall := time.Date(2024, 1, 15, 8, 30, 0, 0, time.UTC).UnixMicro()
	rows := []tlcRow{
		{
			VendorID: 2, Pickup: wall, Dropoff: wall + 17*60*1e6,
			PassengerCount: ptr[int64](1), TripDistance: 2.37, RatecodeID: ptr(1.0), StoreAndFwd: ptr("N"),
			PULocationID: 161, DOLocationID: 237, PaymentType: 1, FareAmount: 17.7, TotalAmount: 27.24,
			AirportFee: ptr(0.0), Unmapped: "ignored",
		},
		{
			VendorID: 1, Pickup: wall + 60e6, Dropoff: wall + 120e6,
			TripDistance: 0.5, PULocationID: 1, DOLocationID: 2, PaymentType: 2, FareAmount: 5, TotalAmount: 9,
		},
	}
	path := filepath.Join(t.TempDir(), "yellow_tripdata_test.parquet")
	if err := parquet.WriteFile(path, rows); err != nil {
		t.Fatal(err)
	}

	src, err := OpenParquet(path, ny)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()

	first := mustNext(t, src)
	want := Event{
		"vendor_id":          int64(2),
		"pickup_datetime":    "2024-01-15T08:30:00-05:00",
		"dropoff_datetime":   "2024-01-15T08:47:00-05:00",
		"passenger_count":    int64(1),
		"trip_distance":      2.37,
		"ratecode_id":        int64(1),
		"store_and_fwd_flag": "N",
		"pu_location_id":     int64(161),
		"do_location_id":     int64(237),
		"payment_type":       int64(1),
		"fare_amount":        17.7,
		"total_amount":       27.24,
		"airport_fee":        0.0,
	}
	if !reflect.DeepEqual(first, want) {
		t.Errorf("first row:\n got %#v\nwant %#v", first, want)
	}

	second := mustNext(t, src)
	for _, k := range []string{"passenger_count", "ratecode_id", "store_and_fwd_flag", "airport_fee"} {
		if v, ok := second[k]; !ok || v != nil {
			t.Errorf("second row %s = %v (present %v), want explicit null", k, v, ok)
		}
	}

	c := loadContract(t)
	for i, ev := range []Event{first, second} {
		payload, _ := json.Marshal(ev)
		if res := c.Validate(payload); !res.OK() {
			t.Errorf("row %d violates the contract: %v", i, res.Violations)
		}
	}

	if _, err := src.Next(); !errors.Is(err, io.EOF) {
		t.Errorf("Next after last row = %v, want io.EOF", err)
	}
}

func TestOpenParquetRejectsForeignFiles(t *testing.T) {
	type other struct {
		A int64  `parquet:"a"`
		B string `parquet:"b"`
	}
	path := filepath.Join(t.TempDir(), "other.parquet")
	if err := parquet.WriteFile(path, []other{{A: 1, B: "x"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenParquet(path, time.UTC); err == nil {
		t.Fatal("OpenParquet accepted a file without TLC columns")
	}
	if _, err := OpenParquet(filepath.Join(t.TempDir(), "missing.parquet"), time.UTC); err == nil {
		t.Fatal("OpenParquet accepted a missing file")
	}
}
