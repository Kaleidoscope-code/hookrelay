export GOWORK=off

.PHONY: tidy build test test-race bench-v1-v2 bench-isolation run-local run-mock docker-up docker-down

tidy:
	go mod tidy

build:
	mkdir -p bin
	go build -o bin/hookrelay ./cmd/hookrelay
	go build -o bin/mock-receiver ./cmd/mock-receiver
	go build -o bin/perf-bench ./cmd/perf-bench

test:
	go test -v ./...

test-race:
	go test -race -count=1 ./...

bench-v1-v2:
	go run ./cmd/perf-bench -mode=decompose -tasks=1000 -workers=32 -downstream-ms=1 -profile-dir=benchmarks/profiles

bench-isolation:
	go run ./cmd/perf-bench -mode=isolation

run-local:
	HOOKRELAY_DB_DRIVER=sqlite HOOKRELAY_DB_DSN=hookrelay_local.db HOOKRELAY_REDIS_ENABLED=false HOOKRELAY_KAFKA_ENABLED=false HOOKRELAY_DISPATCHER_ALLOW_PRIVATE_NET=true go run ./cmd/hookrelay

run-mock:
	go run ./cmd/mock-receiver -addr=:8099

docker-up:
	docker compose -f deploy/docker-compose.yml up --build -d

docker-down:
	docker compose -f deploy/docker-compose.yml down -v
