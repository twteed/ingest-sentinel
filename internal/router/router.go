// Package router decides where each consumed record goes and which headers
// it carries. It performs no I/O, so every routing rule is unit-testable
// without a broker.
package router

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/twteed/ingest-sentinel/internal/contract"
	"github.com/twteed/ingest-sentinel/internal/drift"
	"github.com/twteed/ingest-sentinel/internal/stream"
)

// Destination is the logical output a record is routed to.
type Destination string

// Destinations. The values are used as metric label values.
const (
	Clean Destination = "clean"
	DLQ   Destination = "dlq"
	Drift Destination = "drift"
)

// Header keys written by the router. Upstream headers are preserved; keys in
// the sentinel namespace are overwritten so a re-processed record never
// carries stale verdicts.
const (
	HeaderPrefix          = "sentinel."
	HeaderContract        = "sentinel.contract"
	HeaderContractVersion = "sentinel.contract_version"
	HeaderReason          = "sentinel.reason"
	HeaderField           = "sentinel.field"
	HeaderDetail          = "sentinel.detail"
	HeaderViolations      = "sentinel.violations"
	HeaderSourceTopic     = "sentinel.source.topic"
	HeaderSourcePartition = "sentinel.source.partition"
	HeaderSourceOffset    = "sentinel.source.offset"
)

// maxDetailLen bounds the free-text detail header so a pathological payload
// cannot inflate DLQ records.
const maxDetailLen = 512

// Topics names the three output topics for one input topic.
type Topics struct {
	Clean, DLQ, Drift string
}

// TopicsFor derives the output topics from the input topic name.
func TopicsFor(input string) Topics {
	return Topics{Clean: input + ".clean", DLQ: input + ".dlq", Drift: input + ".drift"}
}

// Decision is the routing outcome for one record.
type Decision struct {
	Destination Destination
	Reason      contract.Reason // empty unless Destination is DLQ
	Record      stream.Record
}

// Router maps validation results and drift alerts to output records.
type Router struct {
	topics          Topics
	contractName    string
	contractVersion string
}

// New returns a Router for the given topics and contract identity.
func New(topics Topics, contractName, contractVersion string) *Router {
	return &Router{topics: topics, contractName: contractName, contractVersion: contractVersion}
}

// Route decides the destination of a consumed record given its validation
// result. The key, value and upstream headers are passed through unchanged,
// so DLQ records can be replayed once the producer is fixed.
func (r *Router) Route(in stream.Record, res contract.Result) Decision {
	headers := passthrough(in.Headers)
	headers = append(headers,
		stream.Header{Key: HeaderContract, Value: []byte(r.contractName)},
		stream.Header{Key: HeaderContractVersion, Value: []byte(r.contractVersion)},
	)
	out := stream.Record{Key: in.Key, Value: in.Value, Timestamp: in.Timestamp}

	if res.OK() {
		out.Topic = r.topics.Clean
		out.Headers = headers
		return Decision{Destination: Clean, Record: out}
	}

	v := res.Primary()
	headers = append(headers,
		stream.Header{Key: HeaderReason, Value: []byte(v.Reason)},
		stream.Header{Key: HeaderField, Value: []byte(v.Field)},
		stream.Header{Key: HeaderDetail, Value: []byte(truncate(v.Detail, maxDetailLen))},
		stream.Header{Key: HeaderViolations, Value: []byte(strconv.Itoa(len(res.Violations)))},
		stream.Header{Key: HeaderSourceTopic, Value: []byte(in.Topic)},
		stream.Header{Key: HeaderSourcePartition, Value: []byte(strconv.FormatInt(int64(in.Partition), 10))},
		stream.Header{Key: HeaderSourceOffset, Value: []byte(strconv.FormatInt(in.Offset, 10))},
	)
	out.Topic = r.topics.DLQ
	out.Headers = headers
	return Decision{Destination: DLQ, Reason: v.Reason, Record: out}
}

// Alert builds the drift-topic record for an alert. The record key is the
// field name, so all alerts for a field land on one partition in order.
func (r *Router) Alert(a drift.Alert, at time.Time) (Decision, error) {
	payload, err := json.Marshal(a)
	if err != nil {
		return Decision{}, fmt.Errorf("encode drift alert for %s: %w", a.Field, err)
	}
	return Decision{
		Destination: Drift,
		Record: stream.Record{
			Topic:     r.topics.Drift,
			Key:       []byte(a.Field),
			Value:     payload,
			Timestamp: at,
			Headers: []stream.Header{
				{Key: HeaderContract, Value: []byte(r.contractName)},
				{Key: HeaderContractVersion, Value: []byte(r.contractVersion)},
				{Key: HeaderField, Value: []byte(a.Field)},
			},
		},
	}, nil
}

// passthrough copies upstream headers, dropping any in the sentinel
// namespace.
func passthrough(in []stream.Header) []stream.Header {
	out := make([]stream.Header, 0, len(in)+10)
	for _, h := range in {
		if strings.HasPrefix(h.Key, HeaderPrefix) {
			continue
		}
		out = append(out, h)
	}
	return out
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	// Cut on a rune boundary.
	for n > 0 && n < len(s) && s[n]&0xC0 == 0x80 {
		n--
	}
	return s[:n] + "..."
}
