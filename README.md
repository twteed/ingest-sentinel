# ingest-sentinel

A Go service that sits on a Kafka-compatible stream and decides, event by event, whether data is fit to land. Every record is validated against a versioned data contract; contract-valid records are also fed into per-field drift detection over tumbling windows. Records are routed to three topics:

| Topic | Contents |
|---|---|
| `<topic>.clean` | Records that satisfy the contract, unchanged, with contract headers added |
| `<topic>.dlq` | Contract violations, unchanged, with a stable reason code and source coordinates in headers |
| `<topic>.drift` | JSON drift alerts: field, PSI, threshold, window, and expected vs observed bin proportions |

## The problem

Schema checks catch broken data. They do not catch data that is well-formed and wrong. If an upstream team switches `trip_distance` from miles to kilometers, every record still parses, every type still matches and every value is still in range, yet every downstream aggregate, model feature and embedding built from it is now off by 61%. In a warehouse that shows up weeks later as a dashboard anomaly. In a vector index it never shows up at all: the vectors are simply worse.

ingest-sentinel puts two checks on the hop between producers and sinks:

1. **A contract gate (blocking).** JSON Schema with a semantic version. Violations never reach the clean topic; they go to a DLQ with a reason code a machine can act on.
2. **A drift monitor (non-blocking).** For each monitored field, the distribution in the current window is compared with a baseline using the Population Stability Index. A unit change, a null spike or a slow upward creep in fares is schema-valid, so it passes the gate, but it moves the distribution, and that raises an alert.

## How it works

```mermaid
flowchart LR
    P["producers<br/>(cmd/replay)"] -->|trips| C

    subgraph S["ingest-sentinel (cmd/sentinel)"]
        C[consume batch] --> V{contract<br/>validate}
        V -->|valid| R[router]
        V -->|violation + reason| R
        V -->|valid events| D["drift monitor<br/>count windows, PSI"]
        D -->|alerts| R
        R --> PR[produce batch]
        PR -->|acked| CO[commit offsets]
    end

    PR -->|trips.clean| W[("warehouse /<br/>vector index sinks")]
    PR -->|"trips.dlq<br/>sentinel.reason header"| Q[(DLQ triage)]
    PR -->|trips.drift| A[(alerting)]
    S -. "/metrics, /healthz" .-> M[Prometheus]
```

Per polled batch the pipeline validates every record, asks the router for its destination and headers, feeds valid events to the drift monitor (which may close a window and emit alerts), produces all resulting records synchronously, and only then commits the batch's offsets.

Package layout:

| Package | Responsibility |
|---|---|
| `cmd/sentinel` | The service (`run`), plus `baseline` and `compat` subcommands |
| `cmd/replay` | Replays synthetic or NYC TLC parquet trips onto the input topic at a set rate, with fault injection |
| `internal/contract` | Loads JSON Schema contracts with a semver, validates, maps failures to reason codes, checks compatibility |
| `internal/drift` | Baseline builder, binned histograms, PSI, count-based tumbling windows |
| `internal/router` | Pure routing: destination and headers per record, alert records. No I/O |
| `internal/stream` | `Consumer` / `Producer` interfaces, franz-go implementation, in-memory implementation |
| `internal/pipeline` | Poll, validate, route, score, produce, commit |
| `internal/metrics` | Prometheus collectors, `/metrics` and `/healthz` |
| `internal/cli` | Flag-from-environment fallback and logger setup shared by the commands |
| `internal/replay` | Synthetic generator, parquet reader, fault injector |

## Quickstart

### With Docker Compose

```sh
docker compose up -d --build          # Kafka (KRaft), sentinel, Prometheus
docker compose run --rm replay        # 100k clean synthetic trips at 1,000/s

# Inject a unit change after the first 20,000 events:
docker compose run --rm replay -faults unit_change -fault-start 20000

# Inspect the outputs:
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic trips.drift --from-beginning
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic trips.dlq --from-beginning \
  --property print.headers=true
```

Metrics are at <http://localhost:9100/metrics> and Prometheus at <http://localhost:9090> (try `sentinel_psi` or `sum by (reason) (rate(sentinel_rejects_total[1m]))`). The broker is also reachable from the host on `localhost:9094`, so `make run` and `make replay` work against it without containers for the Go processes.

### Without Docker

Everything except the broker integration test runs on the in-memory stream:

```sh
go test ./...                    # unit + end-to-end tests
go run ./cmd/sentinel compat -old contracts/trips/v1.json -new contracts/trips/v2.json
go run ./cmd/replay -source synthetic -count 5 -rate 0 -faults unit_change -output -
```

### With real NYC TLC data

The replay tool reads the public [NYC TLC yellow taxi trip records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) in parquet form. Download a month yourself (nothing in this repository fetches data), then build a baseline from one month and replay another against it:

```sh
# Reference sample and baseline from one month
go run ./cmd/replay -source parquet -file data/yellow_tripdata_2024-01.parquet \
  -count 200000 -rate 0 -output data/reference.jsonl
go run ./cmd/sentinel baseline -sample data/reference.jsonl -out data/baseline_2024-01.json

# Gate a later month
go run ./cmd/sentinel run -brokers localhost:9094 -baseline data/baseline_2024-01.json
go run ./cmd/replay -brokers localhost:9094 -source parquet \
  -file data/yellow_tripdata_2024-03.parquet -rate 2000
```

The reader maps TLC column names (`VendorID`, `PULocationID`, `Airport_fee`, ...) to the contract's snake_case fields, converts integer columns that some years store as doubles, and interprets TLC's zone-less timestamps as `America/New_York` wall-clock time (`-tz` to change). Real TLC files contain outliers; any that violate v1 (for example a `trip_distance` above the contract's 500-mile maximum) go to the DLQ by design. Files from 2025 onward carry `cbd_congestion_fee`, which v1 rejects as `unknown_field`; validate them with `contracts/trips/v2.json`.

## Contracts

Contracts live in `contracts/<dataset>/vN.json`. Each is a JSON Schema (draft 2020-12) with two extra conventions: `title` names the dataset and `x-contract-version` carries a `MAJOR.MINOR.PATCH` version. Every routed record carries `sentinel.contract` and `sentinel.contract_version` headers, so a sink can tell which contract admitted it.

Contracts set `additionalProperties: false`. An unexpected field is treated as an upstream change to be looked at, not silently dropped.

### Reason codes

When an event has several violations, the highest-priority one becomes the primary reason (`sentinel.reason`); the header `sentinel.violations` carries the total count. Codes are part of the DLQ wire format and are never renamed.

| Priority | Code | Raised when |
|---|---|---|
| 1 | `bad_json` | The payload is not valid JSON |
| 2 | `missing_field` | A required field is absent |
| 3 | `type_mismatch` | Wrong JSON type, a null in a non-nullable field, a non-object payload, or a malformed `date-time` |
| 4 | `unknown_field` | A field the contract does not declare |
| 5 | `out_of_range` | `minimum` / `maximum`, `enum`, length or pattern constraints |

A renamed field produces both `missing_field` (old name) and `unknown_field` (new name); the priority order reports it as `missing_field`, the more actionable of the two. DLQ records keep their original key, value and headers, and add `sentinel.field`, `sentinel.detail` (truncated to 512 bytes) and `sentinel.source.{topic,partition,offset}`, so they can be replayed once the producer is fixed.

### Compatibility check

`sentinel compat -old v1.json -new v2.json` (and `contract.CheckCompatibility`) answers: is every event valid under the old contract also valid under the new one? It reports:

- `removed_field`: a declared field is gone (with `additionalProperties: false`, removing even an optional field rejects old events)
- `new_required_field`: old producers may omit it
- `type_narrowed`: a type was dropped, e.g. `number` to `integer` or `["string","null"]` to `"string"`
- `range_narrowed`: a `minimum` was raised or a `maximum` lowered or added
- `enum_narrowed`: enum values were removed, or an enum was added to an open field

It also checks the version: the new version must be newer, and an incompatible change must bump the major version. The command exits non-zero otherwise, so it can run in CI on contract pull requests (this repository's CI runs it for v1 to v2). The check covers top-level properties only, which matches the flat event shape.

`contracts/trips/v2.json` adds the optional `cbd_congestion_fee` field and widens `passenger_count`; the check reports it as backward-compatible with v1. It is labelled 2.0.0 to mark a new contract file; the rules allow a major bump for a compatible change, they only forbid the reverse.

## Drift detection

### Baselines

A baseline is built from a reference sample of JSON lines (`sentinel baseline`). Only contract-valid lines are used. For each monitored field:

- **Numeric** fields get equal-frequency bins: interior cut points at the deciles of the reference sample (fewer when values are tied), with open-ended first and last bins.
- **Categorical** fields get one bin per value for the 20 most frequent values and an `__other__` bin for the rest.
- Both get a `__null__` bin that counts explicit nulls and absent fields, which is what makes a null spike visible.

The baseline is plain JSON. `baselines/trips_v1.synthetic.json` was built from 50,000 synthetic events (seed 1) and is what the Compose setup uses; `make baseline` regenerates it. A baseline records the contract version it was built under; the sentinel warns if that differs from the contract it is running.

Default monitored fields for trips: `trip_distance`, `fare_amount`, `tip_amount`, `total_amount` (numeric) and `vendor_id`, `passenger_count`, `payment_type`, `ratecode_id` (categorical).

### PSI

For baseline proportions *e* and window proportions *a* over the same bins:

PSI = Σᵢ (aᵢ − eᵢ) · ln(aᵢ / eᵢ)

PSI is zero for identical distributions, symmetric, and grows with divergence. An empty bin on one side would make the log term infinite, so each proportion is smoothed as (p + ε) / (1 + kε) with ε = 1e-4 and k bins. That keeps the term large but finite and keeps the smoothed proportions summing to one; the tests check that it moves a known PSI value by less than 0.001.

### Threshold

The default threshold is **0.2**. The usual reading of PSI is below 0.1 stable, 0.1 to 0.25 moderate shift, above 0.25 significant shift; 0.2 alerts on the upper end of "moderate". The noise floor matters as much as the convention: with k bins and n events per window, PSI between two samples of the same distribution is roughly (k − 1)/n, about 0.005 for 10 bins and a 2,000-event window. In the end-to-end test (20,000-event baseline, 2,000-event windows) every field in clean windows stayed below 0.01, while the last window scored 0.41 on `trip_distance` under the unit change, 1.33 on `fare_amount` under the fare drift and 1.96 on `passenger_count` under the null spike. A threshold of 0.2 sits well clear of both.

### Windows: count-based, not event-time

Windows are tumbling and **count-based**: every `-window` contract-valid events (default 5,000), the window is scored and reset. I chose count windows over event-time windows because:

- **PSI depends on sample size.** Its noise floor scales with 1/n. An hourly event-time window holds a handful of trips at 4 a.m. and tens of thousands at 6 p.m., so one threshold would either page at night or miss shifts at rush hour. A fixed n gives a fixed noise floor and one threshold that means the same thing in every window.
- **No watermark machinery.** Event-time windows need a watermark and a late-data policy. That is a lot of state for a check whose job is to say "this batch of data looks different".
- **Deterministic tests.** The same input sequence closes the same windows regardless of replay rate or wall-clock time.

The cost: windows don't line up with calendar hours, and at low traffic, time-to-detect grows (a 5,000-event window takes ten minutes at 500 events/min). The partial window at shutdown is discarded, and window state is not persisted, so after a restart the first window starts empty. With several sentinel instances in one consumer group, each scores windows over its own partitions.

## Delivery semantics

**At-least-once.** For each polled batch:

1. Every record is validated and routed; drift alerts are added to the output.
2. All output records are produced with `ProduceSync` (acks=all; franz-go's idempotent producer prevents duplicates from internal retries within a producer session).
3. Only after every record is acknowledged are the batch's offsets committed (auto-commit is disabled).

If produce or commit fails, the sentinel exits without committing and the batch is redelivered on restart; `TestProduceFailureIsRedelivered` covers this. Rebalances are blocked between poll and commit (`BlockRebalanceOnPoll`), so a partition cannot move to another member halfway through a batch. On SIGINT/SIGTERM the sentinel stops polling, finishes the in-flight batch within `-drain-timeout`, commits, and leaves the group.

The consequence is that **sinks must be idempotent**. A crash between produce and commit re-emits that batch. The record key is preserved, and DLQ records carry source partition and offset, so a sink can dedupe on (key) or (source partition, offset), or upsert into a table keyed on a natural ID.

## Design trade-offs

**Inline gate vs side-car monitor.** The contract check is inline. Consumers read `trips.clean`, so nothing unvalidated reaches them, at the cost of one extra hop of latency and a component that must stay up. Drift is computed inline too, but it is advisory: it never holds a record back, because a distribution shift is a statement about a window, not about any single event, and blocking a whole window on a statistical signal would turn a false positive into an outage. A side-car monitor reading the raw topic in parallel would add no latency but could only observe bad data, never stop it.

**Window size vs detection latency vs false positives.** Larger windows lower PSI's noise floor, so the threshold can come down and smaller shifts become detectable, but every alert arrives later and a short-lived problem can be averaged away. Smaller windows detect faster and alert more often on noise. `-window` and `-psi-threshold` are the two knobs; the numbers above give a starting point for the noise floor at a given size.

**Why Go for this hop.** The sentinel is a long-running, single-purpose network service on the hot path between producers and sinks. Go gives a static binary that runs in a distroless image, predictable memory use, cheap concurrency if the pipeline is later sharded per partition, and mature Kafka (franz-go) and Prometheus clients. The same logic in a JVM stream processor would bring a framework and its operational weight; in Python, per-record validation cost and the GIL would set the throughput ceiling.

**Single-threaded pipeline.** One goroutine polls, validates, produces and commits. That keeps produce-then-commit ordering trivially correct and lets the drift monitor go without locks. Scaling out means more partitions and more instances in the group.

## Metrics

| Metric | Type | Labels |
|---|---|---|
| `sentinel_events_in_total` | counter | |
| `sentinel_events_out_total` | counter | `destination` (clean, dlq, drift) |
| `sentinel_rejects_total` | counter | `reason` |
| `sentinel_psi` | gauge, last closed window | `field` |
| `sentinel_drift_alerts_total` | counter | `field` |
| `sentinel_drift_windows_total` | counter | |
| `sentinel_validation_duration_seconds` | histogram | |
| `sentinel_batch_duration_seconds` | histogram, poll to commit | |
| `sentinel_commit_failures_total` | counter | |

plus Go runtime and process collectors. `/healthz` returns 200 while the pipeline is running and 503 before startup and during shutdown; it is a liveness signal and does not probe the broker.

## Configuration

`sentinel run` flags; each can also be set through `SENTINEL_<FLAG>` (dashes become underscores, e.g. `SENTINEL_PSI_THRESHOLD`). Command-line flags win over the environment.

| Flag | Default | |
|---|---|---|
| `-brokers` | `localhost:9092` | comma-separated seed brokers |
| `-topic` | `trips` | input topic; outputs are `<topic>.clean`, `.dlq`, `.drift` |
| `-group` | `ingest-sentinel` | consumer group |
| `-contract` | `contracts/trips/v1.json` | contract file |
| `-baseline` | (empty) | baseline file; empty disables drift detection |
| `-window` | `5000` | events per drift window |
| `-psi-threshold` | `0.2` | alert threshold |
| `-metrics-addr` | `:9100` | `/metrics` and `/healthz` |
| `-max-batch` | `500` | records per poll |
| `-drain-timeout` | `10s` | time to finish the in-flight batch on shutdown |
| `-log-level`, `-log-format` | `info`, `json` | `log/slog` settings |

`cmd/replay` uses the `REPLAY_` prefix. Its faults (`-faults`, comma-separated or `all`):

| Fault | Effect | Expected outcome |
|---|---|---|
| `missing_field` | drops `fare_amount` on `-break-rate` of events | DLQ, `missing_field` |
| `renamed_field` | renames `pu_location_id` to `PULocationID` | DLQ, `missing_field` |
| `wrong_type` | sends `trip_distance` as a string | DLQ, `type_mismatch` |
| `null_spike` | nulls `passenger_count` on `-null-rate` of events | clean, drift on `passenger_count` |
| `unit_change` | `trip_distance` × 1.609344 (miles to km) | clean, drift on `trip_distance` |
| `fare_drift` | `fare_amount` × (1 + `-drift-step` × n), `total_amount` untouched | clean, drift on `fare_amount` after a few windows |

Faults apply from event index `-fault-start` on and are seeded by `-seed`, so a replay is reproducible.

## Testing

```sh
make test               # go test ./...
make vet                # go vet, with and without the integration tag
make lint               # golangci-lint (.golangci.yml)
make test-race          # needs cgo / a C toolchain
make test-integration   # needs Docker
make bench
```

Outside the integration tag the suite has 57 top-level tests and 89 subtests (146 in total). Highlights:

- **Contracts:** table-driven reason-code mapping (every code, priority ordering, renamed fields, nulls, formats), every compatibility rule, version-bump rules, and the shipped v1 to v2 pair.
- **Drift:** PSI against hand-computed values, symmetry, identical inputs equal to 0, shifted distributions over the threshold, empty bins with and without ε, input validation; quantile binning, ties, category folding, baseline round-trip; window boundaries and reset; shift and null-spike detection.
- **Router:** destinations, header contents, stale `sentinel.*` headers dropped, no header aliasing, detail truncation on a rune boundary.
- **Replay:** generator determinism and contract validity, every fault type, injector start/rate/determinism, the parquet reader against a TLC-shaped file written in the test.
- **End to end (in-memory stream):** for clean data and each fault, 10,000 replayed events go through the real `Run` loop; the test asserts every record lands exactly once in the right topic with the right reason code, that drift alerts fire for the null spike, the unit change and the slow fare drift (and not in the first window for the slow drift), that clean data and schema-breaking faults raise no drift alerts, and that metrics agree with the topics. A second test checks that a failed produce leaves offsets uncommitted and the batch is redelivered.
- **Integration (`-tags integration`):** starts `apache/kafka` (KRaft, single node) with Testcontainers, replays faulty events, runs the pipeline against the broker and checks clean/DLQ counts, a drift alert, and that the group's offsets were committed. It runs in CI.

### Benchmarks

Measured with `go test -bench . -benchtime 3s -count 3` on an AMD Ryzen 9 9950X3D (16 cores), 64 GB RAM, Windows 11 Pro, Go 1.27.4. Single goroutine; the batch benchmark uses the in-memory stream with a producer that discards output, so it measures the sentinel's own CPU cost per record and excludes network and broker time.

| Benchmark | Result (range over 3 runs) |
|---|---|
| `BenchmarkValidate/valid` (one ~370-byte trip event) | 13.3 to 13.5 µs/op |
| `BenchmarkValidate/invalid` (two violations) | 16.3 to 18.6 µs/op |
| `BenchmarkProcessBatch` (500-record batches, validate + route + drift + produce + commit) | 19.8 to 26.2 µs/record |

Validation is the largest share of the per-record cost. Results moved by up to ~30% between runs with other work on the machine, so treat them as rough. These figures say nothing about end-to-end throughput or p99 latency against a real broker; that benchmark is on the roadmap.

## Roadmap

- **v1 to v2 migration flow.** Run both contracts during a migration: validate against the newest contract the record's producer declares (a `contract-version` header), report per-version volumes, and retire v1 when its traffic reaches zero. Drive `compat` from CI on every contract change and refuse incompatible changes without a major bump.
- **Exactly-once.** Use franz-go's transactional producer (`GroupTransactSession`) so output records and consumer offsets commit atomically, removing duplicates on crash. Sinks still need idempotency at their own boundary.
- **Throughput and p99 benchmark.** A reproducible benchmark against a real broker (record size, partitions, batch size, hardware stated) reporting events/s and end-to-end p99, plus per-partition parallelism if validation becomes the bottleneck.
- **Postgres sink.** A consumer of `<topic>.clean` that upserts into Postgres keyed on (source partition, offset), as a worked example of an idempotent sink.
- **Persisted drift state.** Checkpoint open windows so a restart does not reset them.

## License

MIT. See [LICENSE](LICENSE).
