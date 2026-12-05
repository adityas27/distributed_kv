# Convenience targets (Linux/macOS; on Windows use the go commands directly
# or the scripts in scripts/).
.PHONY: build test test-short race vet fuzz bench-redis cluster clean

build:
	go build -o bin/ ./cmd/...

vet:
	go vet ./...

test:
	go test ./...

test-short:
	go test -short ./...

race:
	go test -race ./...

fuzz:
	go test ./internal/protocol -run='^$$' -fuzz=FuzzReadCommand -fuzztime=30s
	go test ./internal/protocol -run='^$$' -fuzz=FuzzReadReply -fuzztime=30s
	go test ./internal/persistence -run='^$$' -fuzz=FuzzDecodePayload -fuzztime=30s

bench-redis:
	scripts/bench-redis-linux.sh

cluster:
	scripts/local-cluster.sh start

clean:
	rm -rf bin data bench-results
