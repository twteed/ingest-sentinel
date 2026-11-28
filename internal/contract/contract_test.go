package contract_test

import (
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/twteed/ingest-sentinel/internal/contract"
)

func loadV1(t *testing.T) *contract.Contract {
	t.Helper()
	c, err := contract.Load(filepath.Join("..", "..", "contracts", "trips", "v1.json"))
	if err != nil {
		t.Fatalf("load v1: %v", err)
	}
	return c
}

func validTrip() map[string]any {
	return map[string]any{
		"vendor_id":            2,
		"pickup_datetime":      "2024-01-15T08:30:00-05:00",
		"dropoff_datetime":     "2024-01-15T08:47:12-05:00",
		"passenger_count":      1,
		"trip_distance":        2.37,
		"ratecode_id":          1,
		"store_and_fwd_flag":   "N",
		"pu_location_id":       161,
		"do_location_id":       237,
		"payment_type":         1,
		"fare_amount":          17.7,
		"tip_amount":           4.54,
		"tolls_amount":         0,
		"total_amount":         27.24,
		"congestion_surcharge": 2.5,
		"airport_fee":          0,
	}
}

func encode(t *testing.T, m map[string]any) []byte {
	t.Helper()
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestLoadMetadata(t *testing.T) {
	c := loadV1(t)
	if c.Name() != "trips" {
		t.Errorf("Name() = %q, want trips", c.Name())
	}
	if got := c.Version().String(); got != "1.0.0" {
		t.Errorf("Version() = %s, want 1.0.0", got)
	}
}

func TestParseRejectsBadContracts(t *testing.T) {
	tests := map[string]string{
		"not json":       `{`,
		"no title":       `{"x-contract-version":"1.0.0","type":"object"}`,
		"no version":     `{"title":"t","type":"object"}`,
		"bad version":    `{"title":"t","x-contract-version":"1.0","type":"object"}`,
		"invalid schema": `{"title":"t","x-contract-version":"1.0.0","type":"objekt"}`,
	}
	for name, raw := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := contract.Parse([]byte(raw)); err == nil {
				t.Fatal("Parse succeeded, want error")
			}
		})
	}
}

func TestValidate(t *testing.T) {
	c := loadV1(t)

	tests := []struct {
		name       string
		mutate     func(m map[string]any)
		raw        string // used instead of the mutated trip when non-empty
		wantReason contract.Reason
		wantField  string
	}{
		{name: "valid", mutate: func(map[string]any) {}},
		{name: "nullable field null", mutate: func(m map[string]any) { m["passenger_count"] = nil }},
		{name: "optional field absent", mutate: func(m map[string]any) { delete(m, "airport_fee") }},
		{name: "integer accepted as number", mutate: func(m map[string]any) { m["fare_amount"] = 20 }},
		{
			name:       "not json",
			raw:        `{"vendor_id": 2,`,
			wantReason: contract.ReasonBadJSON,
		},
		{
			name:       "json but not an object",
			raw:        `[1, 2, 3]`,
			wantReason: contract.ReasonTypeMismatch,
		},
		{
			name:       "missing required field",
			mutate:     func(m map[string]any) { delete(m, "fare_amount") },
			wantReason: contract.ReasonMissingField,
			wantField:  "fare_amount",
		},
		{
			name: "renamed field reports missing before unknown",
			mutate: func(m map[string]any) {
				m["PULocationID"] = m["pu_location_id"]
				delete(m, "pu_location_id")
			},
			wantReason: contract.ReasonMissingField,
			wantField:  "pu_location_id",
		},
		{
			name:       "string where number expected",
			mutate:     func(m map[string]any) { m["fare_amount"] = "17.70" },
			wantReason: contract.ReasonTypeMismatch,
			wantField:  "fare_amount",
		},
		{
			name:       "float where integer expected",
			mutate:     func(m map[string]any) { m["payment_type"] = 1.5 },
			wantReason: contract.ReasonTypeMismatch,
			wantField:  "payment_type",
		},
		{
			name:       "null in non-nullable field",
			mutate:     func(m map[string]any) { m["trip_distance"] = nil },
			wantReason: contract.ReasonTypeMismatch,
			wantField:  "trip_distance",
		},
		{
			name:       "malformed timestamp",
			mutate:     func(m map[string]any) { m["pickup_datetime"] = "15/01/2024 08:30" },
			wantReason: contract.ReasonTypeMismatch,
			wantField:  "pickup_datetime",
		},
		{
			name:       "unknown field",
			mutate:     func(m map[string]any) { m["driver_name"] = "x" },
			wantReason: contract.ReasonUnknownField,
			wantField:  "driver_name",
		},
		{
			name:       "below minimum",
			mutate:     func(m map[string]any) { m["trip_distance"] = -1.0 },
			wantReason: contract.ReasonOutOfRange,
			wantField:  "trip_distance",
		},
		{
			name:       "above maximum",
			mutate:     func(m map[string]any) { m["pu_location_id"] = 999 },
			wantReason: contract.ReasonOutOfRange,
			wantField:  "pu_location_id",
		},
		{
			name:       "not in enum",
			mutate:     func(m map[string]any) { m["vendor_id"] = 3 },
			wantReason: contract.ReasonOutOfRange,
			wantField:  "vendor_id",
		},
		{
			name: "type mismatch outranks out of range",
			mutate: func(m map[string]any) {
				m["trip_distance"] = -5.0
				m["fare_amount"] = true
			},
			wantReason: contract.ReasonTypeMismatch,
			wantField:  "fare_amount",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			payload := []byte(tt.raw)
			if tt.raw == "" {
				m := validTrip()
				tt.mutate(m)
				payload = encode(t, m)
			}
			res := c.Validate(payload)
			if tt.wantReason == "" {
				if !res.OK() {
					t.Fatalf("Validate() violations = %v, want none", res.Violations)
				}
				if res.Fields() == nil {
					t.Fatal("Fields() = nil for a valid event")
				}
				return
			}
			if res.OK() {
				t.Fatalf("Validate() ok, want %s", tt.wantReason)
			}
			got := res.Primary()
			if got.Reason != tt.wantReason {
				t.Errorf("primary reason = %s, want %s (all: %v)", got.Reason, tt.wantReason, res.Violations)
			}
			if tt.wantField != "" && got.Field != tt.wantField {
				t.Errorf("primary field = %q, want %q", got.Field, tt.wantField)
			}
			if got.Detail == "" {
				t.Error("violation has empty detail")
			}
		})
	}
}

func TestValidateReportsAllViolations(t *testing.T) {
	c := loadV1(t)
	m := validTrip()
	delete(m, "fare_amount")
	m["extra_field"] = 1
	m["trip_distance"] = -1.0

	res := c.Validate(encode(t, m))
	want := []contract.Reason{contract.ReasonMissingField, contract.ReasonUnknownField, contract.ReasonOutOfRange}
	if len(res.Violations) != len(want) {
		t.Fatalf("got %d violations %v, want %d", len(res.Violations), res.Violations, len(want))
	}
	for i, v := range res.Violations {
		if v.Reason != want[i] {
			t.Errorf("violation %d reason = %s, want %s", i, v.Reason, want[i])
		}
	}
}

func TestParseVersion(t *testing.T) {
	tests := []struct {
		in      string
		want    contract.Version
		wantErr bool
	}{
		{in: "1.2.3", want: contract.Version{Major: 1, Minor: 2, Patch: 3}},
		{in: "v2.0.0", want: contract.Version{Major: 2}},
		{in: "1.2", wantErr: true},
		{in: "1.2.x", wantErr: true},
		{in: "01.2.3", wantErr: true},
		{in: "1.-2.3", wantErr: true},
		{in: "", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.in, func(t *testing.T) {
			got, err := contract.ParseVersion(tt.in)
			if (err != nil) != tt.wantErr {
				t.Fatalf("ParseVersion(%q) error = %v, wantErr %v", tt.in, err, tt.wantErr)
			}
			if !tt.wantErr && got != tt.want {
				t.Errorf("ParseVersion(%q) = %v, want %v", tt.in, got, tt.want)
			}
		})
	}
}

func TestVersionCompare(t *testing.T) {
	v := func(s string) contract.Version {
		x, err := contract.ParseVersion(s)
		if err != nil {
			t.Fatal(err)
		}
		return x
	}
	tests := []struct {
		a, b string
		want int
	}{
		{"1.0.0", "1.0.0", 0},
		{"1.0.0", "2.0.0", -1},
		{"1.10.0", "1.9.9", 1},
		{"1.0.1", "1.0.2", -1},
	}
	for _, tt := range tests {
		if got := v(tt.a).Compare(v(tt.b)); got != tt.want {
			t.Errorf("%s.Compare(%s) = %d, want %d", tt.a, tt.b, got, tt.want)
		}
	}
}

func BenchmarkValidate(b *testing.B) {
	c, err := contract.Load(filepath.Join("..", "..", "contracts", "trips", "v1.json"))
	if err != nil {
		b.Fatal(err)
	}
	valid, _ := json.Marshal(validTrip())
	broken := validTrip()
	delete(broken, "fare_amount")
	broken["trip_distance"] = "2.37"
	invalid, _ := json.Marshal(broken)

	b.Run("valid", func(b *testing.B) {
		b.SetBytes(int64(len(valid)))
		for b.Loop() {
			if !c.Validate(valid).OK() {
				b.Fatal("unexpected violation")
			}
		}
	})
	b.Run("invalid", func(b *testing.B) {
		b.SetBytes(int64(len(invalid)))
		for b.Loop() {
			if c.Validate(invalid).OK() {
				b.Fatal("expected violations")
			}
		}
	})
}
