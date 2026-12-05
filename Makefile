.PHONY: test test-redis bench lint run-memory build

build:
	go build ./...

test:
	go test -race -count=1 ./...

# Needs Redis on localhost:6379 (e.g. docker run -p 6379:6379 redis:7-alpine)
test-redis:
	REDIS_ADDR=localhost:6379 go test -race -count=1 ./...

bench:
	REDIS_ADDR=localhost:6379 go test ./limiter -run xxx -bench . -benchtime 2s

lint:
	gofmt -l . && go vet ./...

run-memory:
	go run ./cmd/server -backend memory -rate 100 -burst 100
