package contract_test

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/twteed/ingest-sentinel/internal/contract"
)

func TestShippedV2IsBackwardCompatibleWithV1(t *testing.T) {
	v1 := loadV1(t)
	v2, err := contract.Load(filepath.Join("..", "..", "contracts", "trips", "v2.json"))
	if err != nil {
		t.Fatalf("load v2: %v", err)
	}
	r := contract.CheckCompatibility(v1, v2)
	if !r.Compatible() {
		t.Fatalf("v2 not compatible with v1: %v", r.Issues)
	}
	if !r.OK() {
		t.Fatalf("version issue: %s", r.VersionIssue)
	}

	// Every v1-valid event must be v2-valid; spot-check with the fixture.
	payload := encode(t, validTrip())
	if res := v2.Validate(payload); !res.OK() {
		t.Fatalf("v1 event rejected by v2: %v", res.Violations)
	}
	// The reverse does not hold: v2 adds a field v1 does not know.
	m := validTrip()
	m["cbd_congestion_fee"] = 0.75
	if res := v1.Validate(encode(t, m)); res.OK() || res.Primary().Reason != contract.ReasonUnknownField {
		t.Fatalf("v1 accepted a v2-only field: %+v", res)
	}
}

// schema renders a minimal contract with the given version, required list
// and properties body.
func schema(t *testing.T, version, required, props string) *contract.Contract {
	t.Helper()
	raw := fmt.Sprintf(`{"title":"t","x-contract-version":%q,"type":"object","additionalProperties":false,"required":[%s],"properties":{%s}}`,
		version, required, props)
	c, err := contract.Parse([]byte(raw))
	if err != nil {
		t.Fatalf("parse %s: %v", raw, err)
	}
	return c
}

func TestCheckCompatibility(t *testing.T) {
	const base = `"id":{"type":"integer","minimum":0,"maximum":100},"amount":{"type":"number"},"note":{"type":["string","null"]},"kind":{"type":"string","enum":["a","b"]}`

	tests := []struct {
		name      string
		required  string
		props     string
		wantKinds []contract.IssueKind
	}{
		{name: "identical", required: `"id"`, props: base},
		{
			name:     "add optional field",
			required: `"id"`,
			props:    base + `,"extra":{"type":"string"}`,
		},
		{
			name:     "widen integer to number and add null",
			required: `"id"`,
			props:    `"id":{"type":["number","null"],"minimum":0,"maximum":100},"amount":{"type":"number"},"note":{"type":["string","null"]},"kind":{"type":"string","enum":["a","b"]}`,
		},
		{
			name:     "relax bounds and grow enum",
			required: `"id"`,
			props:    `"id":{"type":"integer","minimum":-10},"amount":{"type":"number"},"note":{"type":["string","null"]},"kind":{"type":"string","enum":["a","b","c"]}`,
		},
		{
			name:      "remove required field",
			required:  ``,
			props:     `"amount":{"type":"number"},"note":{"type":["string","null"]},"kind":{"type":"string","enum":["a","b"]}`,
			wantKinds: []contract.IssueKind{contract.IssueRemovedField},
		},
		{
			name:      "remove optional field",
			required:  `"id"`,
			props:     `"id":{"type":"integer","minimum":0,"maximum":100},"amount":{"type":"number"},"kind":{"type":"string","enum":["a","b"]}`,
			wantKinds: []contract.IssueKind{contract.IssueRemovedField},
		},
		{
			name:      "make field required",
			required:  `"id","amount"`,
			props:     base,
			wantKinds: []contract.IssueKind{contract.IssueNewRequiredField},
		},
		{
			name:      "narrow number to integer",
			required:  `"id"`,
			props:     `"id":{"type":"integer","minimum":0,"maximum":100},"amount":{"type":"integer"},"note":{"type":["string","null"]},"kind":{"type":"string","enum":["a","b"]}`,
			wantKinds: []contract.IssueKind{contract.IssueTypeNarrowed},
		},
		{
			name:      "drop null",
			required:  `"id"`,
			props:     `"id":{"type":"integer","minimum":0,"maximum":100},"amount":{"type":"number"},"note":{"type":"string"},"kind":{"type":"string","enum":["a","b"]}`,
			wantKinds: []contract.IssueKind{contract.IssueTypeNarrowed},
		},
		{
			name:      "tighten both bounds",
			required:  `"id"`,
			props:     `"id":{"type":"integer","minimum":1,"maximum":50},"amount":{"type":"number"},"note":{"type":["string","null"]},"kind":{"type":"string","enum":["a","b"]}`,
			wantKinds: []contract.IssueKind{contract.IssueRangeNarrowed, contract.IssueRangeNarrowed},
		},
		{
			name:      "bound a previously unbounded field",
			required:  `"id"`,
			props:     `"id":{"type":"integer","minimum":0,"maximum":100},"amount":{"type":"number","maximum":1000},"note":{"type":["string","null"]},"kind":{"type":"string","enum":["a","b"]}`,
			wantKinds: []contract.IssueKind{contract.IssueRangeNarrowed},
		},
		{
			name:      "shrink enum",
			required:  `"id"`,
			props:     `"id":{"type":"integer","minimum":0,"maximum":100},"amount":{"type":"number"},"note":{"type":["string","null"]},"kind":{"type":"string","enum":["a"]}`,
			wantKinds: []contract.IssueKind{contract.IssueEnumNarrowed},
		},
		{
			name:      "add enum to open field",
			required:  `"id"`,
			props:     `"id":{"type":"integer","minimum":0,"maximum":100},"amount":{"type":"number"},"note":{"type":["string","null"],"enum":["x",null]},"kind":{"type":"string","enum":["a","b"]}`,
			wantKinds: []contract.IssueKind{contract.IssueEnumNarrowed},
		},
	}

	prev := schema(t, "1.0.0", `"id"`, base)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			next := schema(t, "2.0.0", tt.required, tt.props)
			r := contract.CheckCompatibility(prev, next)
			if len(r.Issues) != len(tt.wantKinds) {
				t.Fatalf("issues = %v, want kinds %v", r.Issues, tt.wantKinds)
			}
			for i, is := range r.Issues {
				if is.Kind != tt.wantKinds[i] {
					t.Errorf("issue %d kind = %s, want %s", i, is.Kind, tt.wantKinds[i])
				}
			}
			if r.Compatible() != (len(tt.wantKinds) == 0) {
				t.Errorf("Compatible() = %v", r.Compatible())
			}
		})
	}
}

func TestCheckCompatibilityVersionRules(t *testing.T) {
	const props = `"id":{"type":"integer"},"note":{"type":"string"}`
	const narrowed = `"id":{"type":"integer"}`

	tests := []struct {
		name, from, to, props string
		wantOK                bool
		wantMsg               string
	}{
		{name: "compatible minor bump", from: "1.0.0", to: "1.1.0", props: props, wantOK: true},
		{name: "incompatible major bump", from: "1.0.0", to: "2.0.0", props: narrowed, wantOK: true},
		{name: "incompatible minor bump", from: "1.0.0", to: "1.1.0", props: narrowed, wantMsg: "major version bump"},
		{name: "same version", from: "1.0.0", to: "1.0.0", props: props, wantMsg: "not newer"},
		{name: "downgrade", from: "1.2.0", to: "1.1.9", props: props, wantMsg: "not newer"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := contract.CheckCompatibility(schema(t, tt.from, "", props), schema(t, tt.to, "", tt.props))
			if r.OK() != tt.wantOK {
				t.Fatalf("OK() = %v, want %v (issue %q)", r.OK(), tt.wantOK, r.VersionIssue)
			}
			if tt.wantMsg != "" && !strings.Contains(r.VersionIssue, tt.wantMsg) {
				t.Errorf("VersionIssue = %q, want it to mention %q", r.VersionIssue, tt.wantMsg)
			}
		})
	}
}
