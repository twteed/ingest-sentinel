package router

import (
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/twteed/ingest-sentinel/internal/contract"
	"github.com/twteed/ingest-sentinel/internal/drift"
	"github.com/twteed/ingest-sentinel/internal/stream"
)

func header(t *testing.T, r stream.Record, key string) string {
	t.Helper()
	v, ok := r.Header(key)
	if !ok {
		t.Fatalf("header %s missing; headers %v", key, r.Headers)
	}
	return string(v)
}

func TestTopicsFor(t *testing.T) {
	got := TopicsFor("trips")
	if got != (Topics{Clean: "trips.clean", DLQ: "trips.dlq", Drift: "trips.drift"}) {
		t.Errorf("TopicsFor = %+v", got)
	}
}

func TestRoute(t *testing.T) {
	r := New(TopicsFor("trips"), "trips", "1.0.0")
	in := stream.Record{
		Topic:     "trips",
		Partition: 2,
		Offset:    41,
		Key:       []byte("k1"),
		Value:     []byte(`{"a":1}`),
		Timestamp: time.Unix(1700000000, 0),
		Headers: []stream.Header{
			{Key: "trace-id", Value: []byte("abc")},
			{Key: HeaderReason, Value: []byte("stale")},
		},
	}

	tests := []struct {
		name       string
		res        contract.Result
		wantDest   Destination
		wantTopic  string
		wantReason contract.Reason
		wantField  string
	}{
		{
			name:      "valid goes to clean",
			res:       contract.Result{Event: map[string]any{"a": 1}},
			wantDest:  Clean,
			wantTopic: "trips.clean",
		},
		{
			name: "violation goes to dlq with primary reason",
			res: contract.Result{Violations: []contract.Violation{
				{Reason: contract.ReasonMissingField, Field: "fare_amount", Detail: "required field is missing"},
				{Reason: contract.ReasonUnknownField, Field: "fare", Detail: "field is not declared in the contract"},
			}},
			wantDest:   DLQ,
			wantTopic:  "trips.dlq",
			wantReason: contract.ReasonMissingField,
			wantField:  "fare_amount",
		},
		{
			name:       "bad json goes to dlq",
			res:        contract.Result{Violations: []contract.Violation{{Reason: contract.ReasonBadJSON, Detail: "unexpected EOF"}}},
			wantDest:   DLQ,
			wantTopic:  "trips.dlq",
			wantReason: contract.ReasonBadJSON,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := r.Route(in, tt.res)
			if d.Destination != tt.wantDest || d.Record.Topic != tt.wantTopic || d.Reason != tt.wantReason {
				t.Fatalf("decision = %s/%s/%q, want %s/%s/%q", d.Destination, d.Record.Topic, d.Reason, tt.wantDest, tt.wantTopic, tt.wantReason)
			}
			out := d.Record
			if string(out.Key) != "k1" || string(out.Value) != `{"a":1}` || !out.Timestamp.Equal(in.Timestamp) {
				t.Errorf("key/value/timestamp not passed through: %+v", out)
			}
			if got := header(t, out, "trace-id"); got != "abc" {
				t.Errorf("upstream header = %q", got)
			}
			if got := header(t, out, HeaderContractVersion); got != "1.0.0" {
				t.Errorf("contract version header = %q", got)
			}
			reason, hasReason := out.Header(HeaderReason)
			if tt.wantDest == Clean {
				if hasReason {
					t.Errorf("clean record carries reason header %q", reason)
				}
				return
			}
			if string(reason) != string(tt.wantReason) {
				t.Errorf("reason header = %q", reason)
			}
			if got := header(t, out, HeaderField); got != tt.wantField {
				t.Errorf("field header = %q, want %q", got, tt.wantField)
			}
			if got := header(t, out, HeaderSourceOffset); got != "41" {
				t.Errorf("source offset header = %q", got)
			}
			if got := header(t, out, HeaderSourcePartition); got != "2" {
				t.Errorf("source partition header = %q", got)
			}
			if got, want := header(t, out, HeaderViolations), strconv.Itoa(len(tt.res.Violations)); got != want {
				t.Errorf("violations header = %q, want %q", got, want)
			}
			n := 0
			for _, h := range out.Headers {
				if h.Key == HeaderReason {
					n++
				}
			}
			if n != 1 {
				t.Errorf("found %d reason headers, want 1 (stale upstream value must be dropped)", n)
			}
		})
	}
}

func TestRouteDoesNotAliasInputHeaders(t *testing.T) {
	r := New(TopicsFor("trips"), "trips", "1.0.0")
	in := stream.Record{Headers: make([]stream.Header, 1, 8)}
	in.Headers[0] = stream.Header{Key: "a", Value: []byte("1")}
	d := r.Route(in, contract.Result{Event: map[string]any{}})
	d.Record.Headers[0].Key = "mutated"
	if in.Headers[0].Key != "a" {
		t.Fatal("routed record shares header storage with the input")
	}
}

func TestRouteTruncatesDetail(t *testing.T) {
	r := New(TopicsFor("trips"), "trips", "1.0.0")
	res := contract.Result{Violations: []contract.Violation{{Reason: contract.ReasonBadJSON, Detail: strings.Repeat("é", 1000)}}}
	d := r.Route(stream.Record{}, res)
	got := header(t, d.Record, HeaderDetail)
	if len(got) > maxDetailLen+3 {
		t.Errorf("detail length %d exceeds bound", len(got))
	}
	if !strings.HasSuffix(got, "...") || !json.Valid([]byte(`"`+strings.TrimSuffix(got, "...")+`"`)) {
		t.Errorf("detail not cut on a rune boundary: %q", got[len(got)-8:])
	}
}

func TestAlert(t *testing.T) {
	r := New(TopicsFor("trips"), "trips", "1.0.0")
	at := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	a := drift.Alert{Contract: "trips", ContractVersion: "1.0.0", Field: "trip_distance", Kind: drift.KindNumeric, PSI: 0.41, Threshold: 0.2, Window: 7}

	d, err := r.Alert(a, at)
	if err != nil {
		t.Fatal(err)
	}
	if d.Destination != Drift || d.Record.Topic != "trips.drift" || string(d.Record.Key) != "trip_distance" || !d.Record.Timestamp.Equal(at) {
		t.Fatalf("decision = %+v", d)
	}
	var got drift.Alert
	if err := json.Unmarshal(d.Record.Value, &got); err != nil {
		t.Fatal(err)
	}
	if got.Field != a.Field || got.PSI != a.PSI || got.Window != a.Window {
		t.Errorf("payload = %+v, want %+v", got, a)
	}
}
