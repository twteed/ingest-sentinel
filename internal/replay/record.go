package replay

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/twteed/ingest-sentinel/internal/stream"
)

// HeaderFaults lists the faults applied to a replayed event, comma-separated.
// It exists for debugging and tests; the sentinel never reads it.
const HeaderFaults = "replay.faults"

// NewRecord encodes ev as a record for topic. The key is the event's index in
// the replayed stream, which keeps replays reproducible and lets tests trace
// every input to its destination.
func NewRecord(topic string, index int64, ev Event, applied []Fault) (stream.Record, error) {
	payload, err := json.Marshal(ev)
	if err != nil {
		return stream.Record{}, fmt.Errorf("encode event %d: %w", index, err)
	}
	rec := stream.Record{Topic: topic, Key: []byte(strconv.FormatInt(index, 10)), Value: payload}
	if len(applied) > 0 {
		names := make([]string, len(applied))
		for i, f := range applied {
			names[i] = string(f)
		}
		rec.Headers = []stream.Header{{Key: HeaderFaults, Value: []byte(strings.Join(names, ","))}}
	}
	return rec, nil
}
