package contract

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// schemaDoc is the subset of a contract's JSON Schema that the compatibility
// check understands: a flat object with typed, optionally bounded properties.
type schemaDoc struct {
	ID         string                 `json:"$id"`
	Title      string                 `json:"title"`
	Version    string                 `json:"x-contract-version"`
	Required   []string               `json:"required"`
	Properties map[string]propertyDoc `json:"properties"`
}

type propertyDoc struct {
	Type    typeSet           `json:"type"`
	Minimum *float64          `json:"minimum"`
	Maximum *float64          `json:"maximum"`
	Enum    []json.RawMessage `json:"enum"`
}

// typeSet decodes the JSON Schema "type" keyword, which is either a string or
// an array of strings. An empty set means "any type".
type typeSet []string

func (t *typeSet) UnmarshalJSON(b []byte) error {
	var one string
	if err := json.Unmarshal(b, &one); err == nil {
		*t = typeSet{one}
		return nil
	}
	var many []string
	if err := json.Unmarshal(b, &many); err != nil {
		return fmt.Errorf("type must be a string or an array of strings: %w", err)
	}
	*t = many
	return nil
}

// accepts reports whether a value of JSON type typ is allowed by t.
func (t typeSet) accepts(typ string) bool {
	if len(t) == 0 || slices.Contains(t, typ) {
		return true
	}
	// Every integer is a number.
	return typ == "integer" && slices.Contains(t, "number")
}

// IssueKind classifies a backward-incompatible change.
type IssueKind string

// Issue kinds reported by CheckCompatibility.
const (
	IssueRemovedField     IssueKind = "removed_field"
	IssueNewRequiredField IssueKind = "new_required_field"
	IssueTypeNarrowed     IssueKind = "type_narrowed"
	IssueRangeNarrowed    IssueKind = "range_narrowed"
	IssueEnumNarrowed     IssueKind = "enum_narrowed"
)

// Issue is one backward-incompatible difference between two contracts.
type Issue struct {
	Kind   IssueKind `json:"kind"`
	Field  string    `json:"field"`
	Detail string    `json:"detail"`
}

func (i Issue) String() string { return fmt.Sprintf("%s: %s: %s", i.Kind, i.Field, i.Detail) }

// Report is the result of a compatibility check.
type Report struct {
	From, To Version
	Issues   []Issue
	// VersionIssue is non-empty when the declared versions do not match the
	// change: To must be newer than From, and an incompatible change must
	// bump the major version.
	VersionIssue string
}

// Compatible reports whether every event valid under the old contract is
// also valid under the new one.
func (r Report) Compatible() bool { return len(r.Issues) == 0 }

// OK reports whether the change is compatible or correctly declared as a new
// major version, i.e. whether it may be released as-is.
func (r Report) OK() bool { return r.VersionIssue == "" }

// CheckCompatibility checks that next is backward-compatible with prev: any
// event that satisfies prev must satisfy next. It reports removed fields
// (the contracts forbid unknown fields, so removing even an optional field
// rejects old events), newly required fields, type narrowing, tightened
// numeric bounds and narrowed enums. It inspects top-level properties only,
// which matches the flat event shape the contracts describe.
func CheckCompatibility(prev, next *Contract) Report {
	r := Report{From: prev.version, To: next.version}
	p, n := prev.doc, next.doc

	for _, name := range slices.Sorted(maps.Keys(p.Properties)) {
		op := p.Properties[name]
		np, ok := n.Properties[name]
		if !ok {
			detail := "optional field removed"
			if slices.Contains(p.Required, name) {
				detail = "required field removed"
			}
			r.Issues = append(r.Issues, Issue{Kind: IssueRemovedField, Field: name, Detail: detail})
			continue
		}
		r.Issues = append(r.Issues, compareProperty(name, op, np)...)
	}
	for _, name := range n.Required {
		if !slices.Contains(p.Required, name) {
			r.Issues = append(r.Issues, Issue{Kind: IssueNewRequiredField, Field: name, Detail: "events produced under the old contract may omit it"})
		}
	}

	switch {
	case next.version.Compare(prev.version) <= 0:
		r.VersionIssue = fmt.Sprintf("version %s is not newer than %s", next.version, prev.version)
	case !r.Compatible() && next.version.Major <= prev.version.Major:
		r.VersionIssue = fmt.Sprintf("incompatible change requires a major version bump (%s -> %s)", prev.version, next.version)
	}
	return r
}

func compareProperty(name string, op, np propertyDoc) []Issue {
	var issues []Issue
	oldTypes := op.Type
	if len(oldTypes) == 0 {
		oldTypes = typeSet{"array", "boolean", "integer", "null", "number", "object", "string"}
	}
	var lost []string
	for _, t := range oldTypes {
		if !np.Type.accepts(t) {
			lost = append(lost, t)
		}
	}
	if len(lost) > 0 {
		issues = append(issues, Issue{Kind: IssueTypeNarrowed, Field: name,
			Detail: fmt.Sprintf("no longer accepts %s", strings.Join(lost, ", "))})
	}

	if np.Minimum != nil && (op.Minimum == nil || *np.Minimum > *op.Minimum) {
		issues = append(issues, Issue{Kind: IssueRangeNarrowed, Field: name,
			Detail: fmt.Sprintf("minimum raised from %s to %g", bound(op.Minimum), *np.Minimum)})
	}
	if np.Maximum != nil && (op.Maximum == nil || *np.Maximum < *op.Maximum) {
		issues = append(issues, Issue{Kind: IssueRangeNarrowed, Field: name,
			Detail: fmt.Sprintf("maximum lowered from %s to %g", bound(op.Maximum), *np.Maximum)})
	}

	if np.Enum != nil {
		if op.Enum == nil {
			issues = append(issues, Issue{Kind: IssueEnumNarrowed, Field: name, Detail: "enum added to a previously open field"})
		} else {
			allowed := make(map[string]bool, len(np.Enum))
			for _, v := range np.Enum {
				allowed[canonical(v)] = true
			}
			var dropped []string
			for _, v := range op.Enum {
				if c := canonical(v); !allowed[c] {
					dropped = append(dropped, c)
				}
			}
			if len(dropped) > 0 {
				issues = append(issues, Issue{Kind: IssueEnumNarrowed, Field: name,
					Detail: "values removed: " + strings.Join(dropped, ", ")})
			}
		}
	}
	return issues
}

func bound(f *float64) string {
	if f == nil {
		return "unbounded"
	}
	return fmt.Sprintf("%g", *f)
}

// canonical renders a JSON value so that equal values compare equal
// regardless of formatting.
func canonical(raw json.RawMessage) string {
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return string(raw)
	}
	b, err := json.Marshal(v)
	if err != nil {
		return string(raw)
	}
	return string(b)
}
