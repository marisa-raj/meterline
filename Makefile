.PHONY: up down build test vet run-ingest run-relay

up:
	docker compose up -d

down:
	docker compose down -v

build:
	go build ./...

vet:
	go vet ./...

test:
	go test -race ./...

run-ingest:
	DATABASE_URL=postgres://meterline:meterline-dev-only@localhost:5432/meterline \
	METERLINE_API_KEYS=dev-key-a:tenant-a,dev-key-b:tenant-b \
	go run ./cmd/ingest

run-relay:
	DATABASE_URL=postgres://meterline:meterline-dev-only@localhost:5432/meterline \
	KAFKA_BROKERS=localhost:9092 \
	go run ./cmd/relay
