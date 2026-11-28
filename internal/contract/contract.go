// Package contract loads versioned JSON Schema data contracts, validates
// events against them and maps validation failures to stable reason codes.
package contract

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/santhosh-tekuri/jsonschema/v6/kind"
	"golang.org/x/text/language"
	"golang.org/x/text/message"
)

// printer renders validation messages; English keeps DLQ details stable
// regardless of the host locale.
var printer = message.NewPrinter(language.English)

// Reason is a stable, machine-readable code describing why an event violates
// its contract. Reason codes are part of the DLQ wire format; never rename one.
type Reason string

// Reason codes, in priority order: when an event has several violations the
// one listed first here is reported as the primary reason.
const (
	ReasonBadJSON      Reason = "bad_json"
	ReasonMissingField Reason = "missing_field"
	ReasonTypeMismatch Reason = "type_mismatch"
	ReasonUnknownField Reason = "unknown_field"
	ReasonOutOfRange   Reason = "out_of_range"
)

// Reasons lists every reason code in priority order.
var Reasons = []Reason{ReasonBadJSON, ReasonMissingField, ReasonTypeMismatch, ReasonUnknownField, ReasonOutOfRange}

func (r Reason) priority() int {
	if i := slices.Index(Reasons, r); i >= 0 {
		return i
	}
	return len(Reasons)
}

// Violation is a single contract failure on one field.
type Violation struct {
	Reason Reason `json:"reason"`
	Field  string `json:"field,omitempty"`
	Detail string `json:"detail"`
}

func (v Violation) String() string {
	if v.Field == "" {
		return fmt.Sprintf("%s: %s", v.Reason, v.Detail)
	}
	return fmt.Sprintf("%s: %s: %s", v.Reason, v.Field, v.Detail)
}

// Result is the outcome of validating one event.
type Result struct {
	// Event is the decoded event. It is nil when the payload is not valid JSON
	// and may be a non-object value if the payload is valid JSON of the wrong
	// shape. Numbers are decoded as json.Number.
	Event any
	// Violations is empty when the event satisfies the contract. It is sorted
	// by reason priority, then field name.
	Violations []Violation
}

// OK reports whether the event satisfies the contract.
func (r Result) OK() bool { return len(r.Violations) == 0 }

// Primary returns the highest-priority violation. It panics if r.OK().
func (r Result) Primary() Violation { return r.Violations[0] }

// Fields returns the decoded event as an object, or nil if it is not one.
func (r Result) Fields() map[string]any {
	m, _ := r.Event.(map[string]any)
	return m
}

// Contract is a compiled, versioned JSON Schema.
type Contract struct {
	name    string
	version Version
	schema  *jsonschema.Schema
	doc     schemaDoc
}

// Name is the contract name, taken from the schema title.
func (c *Contract) Name() string { return c.name }

// Version is the contract's semantic version (the x-contract-version keyword).
func (c *Contract) Version() Version { return c.version }

// Load reads and compiles the contract at path.
func Load(path string) (*Contract, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("load contract: %w", err)
	}
	c, err := Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("load contract %s: %w", path, err)
	}
	return c, nil
}

// Parse compiles a contract from its JSON Schema document. The document must
// carry a title (the contract name) and an x-contract-version semver.
func Parse(raw []byte) (*Contract, error) {
	var doc schemaDoc
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("decode schema: %w", err)
	}
	if doc.Title == "" {
		return nil, errors.New("schema has no title")
	}
	version, err := ParseVersion(doc.Version)
	if err != nil {
		return nil, fmt.Errorf("x-contract-version: %w", err)
	}

	value, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("decode schema: %w", err)
	}
	loc := doc.ID
	if loc == "" {
		loc = "urn:ingest-sentinel:contract:" + doc.Title + ":" + version.String()
	}
	compiler := jsonschema.NewCompiler()
	compiler.DefaultDraft(jsonschema.Draft2020)
	compiler.AssertFormat()
	if err := compiler.AddResource(loc, value); err != nil {
		return nil, fmt.Errorf("add schema resource: %w", err)
	}
	schema, err := compiler.Compile(loc)
	if err != nil {
		return nil, fmt.Errorf("compile schema: %w", err)
	}
	return &Contract{name: doc.Title, version: version, schema: schema, doc: doc}, nil
}

// Validate decodes payload and checks it against the contract. It never
// returns an error: undecodable input is reported as a bad_json violation.
func (c *Contract) Validate(payload []byte) Result {
	event, err := jsonschema.UnmarshalJSON(bytes.NewReader(payload))
	if err != nil {
		return Result{Violations: []Violation{{Reason: ReasonBadJSON, Detail: err.Error()}}}
	}
	err = c.schema.Validate(event)
	if err == nil {
		return Result{Event: event}
	}
	var ve *jsonschema.ValidationError
	if !errors.As(err, &ve) {
		// Validate only returns *ValidationError; treat anything else as an
		// undecodable payload rather than dropping it silently.
		return Result{Event: event, Violations: []Violation{{Reason: ReasonBadJSON, Detail: err.Error()}}}
	}
	vs := collect(ve, nil)
	if len(vs) == 0 {
		vs = []Violation{{Reason: ReasonTypeMismatch, Detail: ve.Error()}}
	}
	slices.SortStableFunc(vs, func(a, b Violation) int {
		if d := a.Reason.priority() - b.Reason.priority(); d != 0 {
			return d
		}
		return strings.Compare(a.Field, b.Field)
	})
	return Result{Event: event, Violations: slices.Compact(vs)}
}

// collect walks the validation error tree and converts its leaves into
// violations.
func collect(ve *jsonschema.ValidationError, out []Violation) []Violation {
	if len(ve.Causes) > 0 {
		for _, cause := range ve.Causes {
			out = collect(cause, out)
		}
		return out
	}
	field := strings.Join(ve.InstanceLocation, ".")
	switch k := ve.ErrorKind.(type) {
	case *kind.Required:
		for _, m := range k.Missing {
			out = append(out, Violation{Reason: ReasonMissingField, Field: joinField(field, m), Detail: "required field is missing"})
		}
	case *kind.AdditionalProperties:
		for _, p := range k.Properties {
			out = append(out, Violation{Reason: ReasonUnknownField, Field: joinField(field, p), Detail: "field is not declared in the contract"})
		}
	case *kind.Type:
		out = append(out, Violation{Reason: ReasonTypeMismatch, Field: field, Detail: fmt.Sprintf("got %s, want %s", k.Got, strings.Join(k.Want, " or "))})
	case *kind.Format:
		out = append(out, Violation{Reason: ReasonTypeMismatch, Field: field, Detail: "value is not a valid " + k.Want})
	case *kind.Minimum, *kind.Maximum, *kind.ExclusiveMinimum, *kind.ExclusiveMaximum,
		*kind.Enum, *kind.Const, *kind.MinLength, *kind.MaxLength, *kind.Pattern, *kind.MultipleOf:
		out = append(out, Violation{Reason: ReasonOutOfRange, Field: field, Detail: ve.ErrorKind.LocalizedString(printer)})
	default:
		out = append(out, Violation{Reason: ReasonTypeMismatch, Field: field, Detail: ve.ErrorKind.LocalizedString(printer)})
	}
	return out
}

func joinField(parent, name string) string {
	if parent == "" {
		return name
	}
	return parent + "." + name
}
