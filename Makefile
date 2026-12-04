.PHONY: build test test-redis bench lint run up down loadtest

build:
	go build -o bin/ratelimiter ./cmd/ratelimiter
	go build -o bin/loadgen ./cmd/loadgen

test:            ## unit tests (Redis tests are skipped if no Redis on localhost:6379)
	go test -race ./...

test-redis:      ## fail instead of skip when Redis is missing
	REQUIRE_REDIS=1 go test -race -count=1 ./...

bench:
	go test ./internal/limiter -run xxx -bench . -benchtime 3s

lint:
	gofmt -l . | (! grep .)
	go vet ./...

run: build       ## single instance, in-memory
	RULES_FILE=rules.json ./bin/ratelimiter

up:
	docker compose up --build -d

down:
	docker compose down

loadtest: build  ## against docker compose (nginx on :8080)
	./bin/loadgen -url http://localhost:8080 -c 64 -d 15s
