# rate-limiter-service

[![CI](https://github.com/Alok00111/rate-limiter-service/actions/workflows/ci.yml/badge.svg)](https://github.com/Alok00111/rate-limiter-service/actions/workflows/ci.yml)

A **distributed rate limiter as a service**, written in Go. Any number of service instances share one Redis and enforce **one exact global limit per key**, such as per user, per API key or per IP. Each check is a single atomic Redis Lua call. If Redis goes down, a circuit breaker switches to a configurable fallback instead of taking your API down with it.

| | |
|---|---|
| **Accuracy under load** | 50 users limited to 100 req/s each, hammered for 10 s: **50,002 allowed, against 50,000 expected** |
| **Exactly-once limits across instances** | 3 instances, 1,000 concurrent requests, limit 100: **exactly 100 allowed** (tested in CI on every push) |
| **HTTP throughput** | **29k checks/s** with Redis, **52k/s** in memory mode (single 4-vCPU VM that also runs the load generator) |
| **Core check cost** | **50 ns** in memory, **~17 µs** with Redis (about 58k checks/s from one process) |
| **Algorithms** | Token bucket and sliding window counter |
| **Fails safe** | Circuit breaker plus a choice of `open`, `closed` or `local` behaviour when Redis is unreachable |

## Contents
- [How it works](#how-it-works)
- [API](#api)
- [Running it](#running-it)
- [Benchmarks](#benchmarks)
- [Testing](#testing)
- [Design decisions](#design-decisions)
- [Configuration](#configuration)
- [Project layout](#project-layout)
- [Next steps](#next-steps)

## How it works

```
                          ┌──────────────────────┐
   clients / API gateway  │  nginx (round robin) │
  ──────────────────────► └──────────┬───────────┘
   POST /v1/check                    │
   {"rule":"api","key":"user-42"}    ▼
              ┌──────────────┬──────────────┬──────────────┐
              │ ratelimiter 1│ ratelimiter 2│ ratelimiter 3│  stateless Go services
              │  ┌────────┐  │  ┌────────┐  │  ┌────────┐  │
              │  │breaker │  │  │breaker │  │  │breaker │  │  circuit breaker +
              │  │+ local │  │  │+ local │  │  │+ local │  │  in-memory fallback
              │  └───┬────┘  │  └───┬────┘  │  └───┬────┘  │
              └──────┼───────┴──────┼───────┴──────┼───────┘
                     │  EVALSHA (1 round trip, atomic)
                     ▼              ▼              ▼
              ┌────────────────────────────────────────────┐
              │ Redis: one small hash per (rule, key),     │
              │ expires automatically once back to full    │
              └────────────────────────────────────────────┘
```

1. A request asks: "may `key` spend `cost` units under rule `rule`?"
2. The instance runs the rule's Lua script in Redis. Redis runs scripts one at a time, so reading the counter, deciding and updating happen **atomically**. Two instances can never both spend the last token.
3. The script uses **Redis's own clock** (`TIME`), not the instance's, so instances with drifting clocks still agree.
4. The response is `200` (allowed) or `429` (denied), with the standard `RateLimit-*` and `Retry-After` headers.

### The two algorithms

**Token bucket** (`token_bucket`): a bucket holds up to `burst` tokens and refills continuously at `limit` per `period`. Each request takes `cost` tokens. This allows short bursts while enforcing an average rate, and it's the usual choice for APIs. State per key is two numbers: tokens and the last update time.

**Sliding window counter** (`sliding_window`): this allows at most `limit` requests in any rolling `period`. It keeps counts for the current and previous fixed windows and weights the previous one by how much of it still overlaps the rolling window:

```
estimate = previous_count × (time left in current window / window) + current_count
```

It's the approach Cloudflare uses: almost as accurate as storing every request's timestamp, at a constant three numbers of state per key. It's the strict choice for things like login attempts.

Both algorithms exist twice: in Go (`internal/limiter/limiter.go`, used for memory mode and fallback) and in Lua (`internal/limiter/scripts/`). A test drives both with 8,000 random requests and requires **identical decisions**, field by field, so the two can never quietly drift apart.

### When Redis fails

Every instance wraps Redis in a **circuit breaker**. After 5 consecutive errors it stops calling Redis for 2 seconds, so requests don't each wait for a timeout. After that it lets one trial request through, and closes the circuit again if that succeeds. While Redis is unavailable, `FAILURE_POLICY` decides what happens:

| Policy | Behaviour | Use when |
|---|---|---|
| `local` (default) | Each instance limits on its own, in memory, at `limit / INSTANCES`, so the cluster total stays close to the real limit | You want both protection and availability |
| `open` | Allow everything | Availability matters more than limits |
| `closed` | Deny everything (`503`) | Overload would be dangerous, e.g. a fragile backend |

Every response says which path decided it (`"source": "primary"` or `"fallback"`). Prometheus also tracks fallbacks and the breaker state. `/readyz` reports `degraded` rather than failing during an outage. Otherwise a load balancer would remove every instance at once, which is the outage the fallback exists to prevent.

## API

### `POST /v1/check`
```bash
curl -i localhost:8080/v1/check -d '{"rule":"api","key":"user-42","cost":1}'
```
```http
HTTP/1.1 200 OK
RateLimit-Limit: 200
RateLimit-Remaining: 199
RateLimit-Reset: 1

{"allowed":true,"limit":200,"remaining":199,"retry_after_ms":0,"reset_after_ms":10,"source":"primary"}
```
When denied, it returns `429 Too Many Requests` with a `Retry-After` header and `retry_after_ms` in the body. A denied request consumes nothing.

`GET /v1/check?rule=api&key=user-42&cost=1` does the same, which suits proxy integrations such as nginx `auth_request`.

| Endpoint | Purpose |
|---|---|
| `POST /v1/check`, `GET /v1/check` | Rate limit decision |
| `GET /v1/rules` | Configured rules |
| `GET /healthz` | The process is alive |
| `GET /readyz` | Ready. Includes Redis status, and fails only with the `closed` policy |
| `GET /metrics` | Prometheus metrics |

**Errors:** `400` for a bad body, a missing key, or a cost above what the rule allows. `404` for an unknown rule. `503` when Redis is unavailable under the `closed` policy.

### Go client and middleware

```go
import "github.com/Alok00111/rate-limiter-service/pkg/client"

rl := client.New("http://ratelimiter:8080")
mux.Handle("/api/", rl.Middleware("api", client.ByHeader("X-API-Key"), true)(apiHandler))
```

The middleware returns `429` with `Retry-After` when a request is over the limit, and sets `RateLimit-*` headers on every response. The `true` argument makes requests go through (fail open) if the limiter itself can't be reached.

## Running it

### Docker Compose: the full distributed setup
Runs 3 instances, Redis, an nginx load balancer and Prometheus.
```bash
docker compose up --build
curl -i localhost:8080/v1/check -d '{"rule":"login","key":"alice"}'   # run it 6 times: the 6th gets a 429
open http://localhost:9090        # Prometheus: try  rate(ratelimiter_decisions_total[1m])
```

### Locally
```bash
go run ./cmd/ratelimiter                                   # memory mode, rules from ./rules.json
REDIS_ADDR=localhost:6379 go run ./cmd/ratelimiter         # distributed mode
```

### Rules (`rules.json`)
```json
{
  "rules": [
    { "name": "api",    "algorithm": "token_bucket",   "limit": 100, "period": "1s", "burst": 200 },
    { "name": "login",  "algorithm": "sliding_window", "limit": 5,   "period": "15m" },
    { "name": "search", "algorithm": "sliding_window", "limit": 600, "period": "1m" }
  ]
}
```
Rules are validated at startup. Unknown fields are rejected, so a typo like `"limt"` fails loudly instead of being silently ignored.

## Benchmarks

**Hardware:** one cloud VM, Intel Xeon @ 2.10 GHz, **4 vCPUs**. Redis 7, the service instances *and* the load generator all share those 4 cores, so the HTTP numbers are a floor, not a ceiling.

### Core limiter (`make bench`)
| Backend | Cost per check | Throughput |
|---|---:|---:|
| Memory (256 lock shards, 4 cores) | **50 ns** | ~20 M checks/s |
| Redis (Lua over a 64-connection pool) | **17 µs** | ~58 k checks/s |

### End to end over HTTP (`cmd/loadgen`, 10 s per run after a 2 s warm-up, 10,000 distinct keys)
| Setup | Throughput | p50 | p90 | p99 | p99.9 |
|---|---:|---:|---:|---:|---:|
| 1 instance, memory mode | **51,774 req/s** | 0.89 ms | 2.54 ms | 6.17 ms | 9.37 ms |
| 1 instance + Redis | **29,148 req/s** | 1.85 ms | 4.08 ms | 7.20 ms | 11.03 ms |
| 3 instances + Redis, round robin | **27,963 req/s** | 2.95 ms | 6.61 ms | 11.50 ms | 15.57 ms |

Adding instances doesn't raise throughput **here** because the machine is already CPU-bound: the load generator, three servers and Redis all share 4 vCPUs. The instances are stateless, so on separate machines throughput would grow with instance count until Redis itself became the limit. A single Redis typically handles on the order of 100k+ small Lua calls per second, and Redis Cluster spreads keys across more nodes beyond that.

### Accuracy under load
50 users, each limited to 100 requests/second (burst 200, used up during the warm-up), driven by 64 concurrent workers for 10 seconds:

| Expected allowed | Actually allowed | Denied | Errors |
|---:|---:|---:|---:|
| 50 × 100/s × 10 s = **50,000** | **50,002** | 238,157 | 0 |

The extra 2 come from refill during the moment the measurement window opens. Throughput with heavy denial was 28,816 req/s, the same as when everything is allowed, because the deny path costs the same as the allow path.

Reproduce:
```bash
make build
REDIS_ADDR=localhost:6379 LISTEN_ADDR=:8081 ./bin/ratelimiter &
./bin/loadgen -url http://localhost:8081 -c 64 -d 10s              # throughput
./bin/loadgen -url http://localhost:8081 -c 64 -d 10s -keys 50     # accuracy
```

## Testing

```bash
make test          # unit + integration tests, race detector on; Redis tests skip if no Redis
make test-redis    # same, but fail if Redis is missing (what CI runs)
```

| Test | What it proves |
|---|---|
| `TestBackendsAgree` | The Go and Lua implementations make **identical decisions** across 20 seeds × 400 random requests over 4 rules, with a shared fake clock. Breaking one line of Lua makes it fail, which I checked on purpose. |
| `TestConcurrentExactness` | 50 goroutines × 40 requests on one key with limit 100 gives exactly 100 allowed, for both algorithms and both backends. No lost updates, no double spending. |
| `TestMultipleInstancesShareOneLimit` | **3 separate HTTP instances**, each with its own Redis pool, behind a random load balancer, give exactly 100 of 1,000 allowed. |
| `TestTokenBucket`, `TestSlidingWindow` | Exact refill timing, `Retry-After` values, window weighting and idle reset, on a fake clock. |
| `TestCircuitBreaker`, `TestFailurePolicies` | The breaker opens after N failures, allows exactly one trial when half-open, closes on recovery, and each failure policy behaves as specified. |
| `server_test.go` | HTTP status codes, headers, validation, metrics output, and the client middleware end to end. |

**CI** (GitHub Actions) runs:
- gofmt and `go vet`
- every test against a real Redis service container, with the race detector
- a benchmark smoke run
- a Docker image build
- a **docker compose end-to-end test**: through the load balancer, 7 login attempts must return `200 ×5` then `429 ×2`, even though they land on different instances

## Design decisions

- **Lua scripts instead of `INCR` + `EXPIRE` or `WATCH`/`MULTI`:** one round trip, and atomic by construction. The script is loaded once and called by its SHA hash afterwards.
- **Redis server time:** the scripts call `TIME`, so instances with drifting clocks still agree. Tests pass a fake time instead, which is what makes the conformance tests deterministic.
- **Exact float round-trip:** token counts are stored as `%.17g`, and the refill rate is sent with Go's shortest exact float format. Lua and Go therefore compute with bit-identical numbers.
- **Self-cleaning keys:** every key gets a TTL equal to the time it takes to return to full capacity. Once a key has no effect on decisions it disappears, so Redis memory stays proportional to *active* keys only. The in-memory limiter has a janitor that does the same.
- **Redis Cluster ready:** keys look like `rl:token_bucket:{rule:key}`. The `{...}` hash tag keeps each key in one cluster slot.
- **Fail fast:** Redis calls time out after 50 ms and are never retried. The circuit breaker and failure policy *are* the retry strategy, so a slow Redis never turns into slow API responses.
- **Sharded in-memory state:** 256 independently locked shards, so concurrent requests for different keys rarely wait on the same lock (about 50 ns per check across 4 cores).
- **Small, secure image:** a static binary on distroless, running as non-root, about 19 MB.
- **Graceful shutdown:** on SIGTERM the server drains in-flight requests before exiting, so rolling deploys drop nothing.

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `LISTEN_ADDR` | `:8080` | HTTP listen address |
| `RULES_FILE` | `rules.json` | Path to rules |
| `REDIS_ADDR` | *(empty)* | Redis `host:port`. Empty means single-instance memory mode |
| `REDIS_PASSWORD` | *(empty)* | Redis password |
| `REDIS_POOL_SIZE` | `64` | Connections per instance |
| `REDIS_TIMEOUT` | `50ms` | Per-call read and write timeout |
| `FAILURE_POLICY` | `local` | `local`, `open` or `closed` |
| `INSTANCES` | `1` | Replica count; local fallback limits become `limit / INSTANCES` |

## Project layout

```
cmd/ratelimiter/      service entry point (config, wiring, graceful shutdown)
cmd/loadgen/          load generator: throughput + latency percentiles
internal/limiter/     algorithms, memory + Redis backends, circuit breaker / fallback
  scripts/*.lua       the Redis scripts (embedded into the binary)
internal/server/      HTTP API, metrics, multi-instance integration test
internal/config/      env config + rules file validation
pkg/client/           Go client + net/http middleware
deploy/               nginx + Prometheus config for docker compose
```

## Next steps

- **Batching:** a batch endpoint plus Redis pipelining, to cut round trips for callers checking many keys at once.
- **Hot-key local cache:** for very hot keys, take small token allowances from Redis and spend them locally. This trades a little accuracy for far fewer Redis calls.
- **gRPC API** next to HTTP, for lower per-call overhead.
- **Reload rules without a restart**, from a watched file or a config service.
- **Redis Sentinel and Cluster** client configuration. The key layout is already cluster-safe.
