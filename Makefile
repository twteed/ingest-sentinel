GO       ?= go
BIN      ?= bin
BROKERS  ?= localhost:9094
FAULTS   ?=
RATE     ?= 1000
COUNT    ?= 100000
BASELINE ?= baselines/trips_v1.synthetic.json

.PHONY: all build test test-race test-integration bench vet fmt fmt-check lint run replay baseline compat tidy clean

all: fmt-check vet lint test build

build:
	$(GO) build -o $(BIN)/ ./cmd/...

test:
	$(GO) test -count=1 ./...

# The race detector needs cgo and a C toolchain.
test-race:
	$(GO) test -race -count=1 ./...

# Needs Docker: starts apache/kafka with Testcontainers.
test-integration:
	$(GO) test -tags integration -count=1 -run Integration -timeout 15m ./...

bench:
	$(GO) test -run '^$$' -bench . -benchmem ./internal/contract/ ./internal/pipeline/

vet:
	$(GO) vet ./...
	$(GO) vet -tags integration ./...

fmt:
	gofmt -w .

fmt-check:
	@out="$$(gofmt -l .)"; if [ -n "$$out" ]; then echo "gofmt needed:"; echo "$$out"; exit 1; fi

lint:
	golangci-lint run ./...

run:
	$(GO) run ./cmd/sentinel run -brokers $(BROKERS) -baseline $(BASELINE) -log-format text

replay:
	$(GO) run ./cmd/replay -brokers $(BROKERS) -source synthetic -seed 2 -count $(COUNT) -rate $(RATE) -faults "$(FAULTS)"

# Rebuild the synthetic baseline from a 50k-event reference sample.
baseline:
	@mkdir -p $(BIN)
	$(GO) run ./cmd/replay -source synthetic -seed 1 -count 50000 -rate 0 -output $(BIN)/reference.jsonl
	$(GO) run ./cmd/sentinel baseline -sample $(BIN)/reference.jsonl -out $(BASELINE)

compat:
	$(GO) run ./cmd/sentinel compat -old contracts/trips/v1.json -new contracts/trips/v2.json

tidy:
	$(GO) mod tidy

clean:
	rm -rf $(BIN)
