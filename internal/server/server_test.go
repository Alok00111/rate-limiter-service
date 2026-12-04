package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Alok00111/rate-limiter-service/internal/config"
	"github.com/Alok00111/rate-limiter-service/internal/limiter"
	"github.com/Alok00111/rate-limiter-service/pkg/client"
)

const testRules = `{"rules": [
	{"name": "api", "algorithm": "token_bucket", "limit": 5, "period": "1h"},
	{"name": "window", "algorithm": "sliding_window", "limit": 100, "period": "1h"},
	{"name": "global", "algorithm": "token_bucket", "limit": 100, "period": "1h"}
]}`

func rules(t testing.TB) map[string]*limiter.Rule {
	r, err := config.ParseRules([]byte(testRules))
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func newServer(t testing.TB, primary limiter.Limiter, policy limiter.FailurePolicy) *httptest.Server {
	var srv *Server
	res := limiter.NewResilient(primary, limiter.ResilientOptions{
		Policy:     policy,
		OnFallback: func(err error) { srv.RecordFallback(err) },
	})
	srv = New(Options{Rules: rules(t), Limiter: res})
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return ts
}

func post(t testing.TB, url, body string) (*http.Response, map[string]any) {
	t.Helper()
	resp, err := http.Post(url+"/v1/check", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var m map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&m)
	return resp, m
}

func TestCheckEndpoint(t *testing.T) {
	ts := newServer(t, limiter.NewMemory(nil), limiter.FailOpen)

	for i := 0; i < 5; i++ {
		resp, body := post(t, ts.URL, `{"rule":"api","key":"alice"}`)
		if resp.StatusCode != 200 || body["allowed"] != true {
			t.Fatalf("request %d: %d %v", i, resp.StatusCode, body)
		}
		if got := resp.Header.Get("RateLimit-Remaining"); got != fmt.Sprint(4-i) {
			t.Fatalf("RateLimit-Remaining = %q", got)
		}
	}
	resp, body := post(t, ts.URL, `{"rule":"api","key":"alice"}`)
	if resp.StatusCode != http.StatusTooManyRequests || body["allowed"] != false {
		t.Fatalf("6th request: %d %v", resp.StatusCode, body)
	}
	if resp.Header.Get("Retry-After") == "" || body["retry_after_ms"].(float64) <= 0 {
		t.Fatalf("denied response needs Retry-After: %v %v", resp.Header, body)
	}

	// GET form, other key unaffected.
	r, err := http.Get(ts.URL + "/v1/check?rule=api&key=bob&cost=2")
	if err != nil {
		t.Fatal(err)
	}
	r.Body.Close()
	if r.StatusCode != 200 || r.Header.Get("RateLimit-Remaining") != "3" {
		t.Fatalf("GET check: %d remaining=%s", r.StatusCode, r.Header.Get("RateLimit-Remaining"))
	}
}

func TestCheckValidation(t *testing.T) {
	ts := newServer(t, limiter.NewMemory(nil), limiter.FailOpen)
	for body, want := range map[string]int{
		`{"rule":"nope","key":"a"}`:          404,
		`{"rule":"api"}`:                     400,
		`{"rule":"api","key":"a","cost":99}`: 400,
		`{"rule":"api","key":"a","cost":-1}`: 400,
		`not json`:                           400,
	} {
		if resp, _ := post(t, ts.URL, body); resp.StatusCode != want {
			t.Errorf("%s: got %d, want %d", body, resp.StatusCode, want)
		}
	}
}

type downLimiter struct{}

func (downLimiter) Allow(context.Context, *limiter.Rule, string, int64) (limiter.Decision, error) {
	return limiter.Decision{}, errors.New("dial tcp: connection refused")
}

func TestFailurePolicyOverHTTP(t *testing.T) {
	closed := newServer(t, downLimiter{}, limiter.FailClosed)
	if resp, _ := post(t, closed.URL, `{"rule":"api","key":"a"}`); resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("closed policy should return 503, got %d", resp.StatusCode)
	}
	open := newServer(t, downLimiter{}, limiter.FailOpen)
	resp, body := post(t, open.URL, `{"rule":"api","key":"a"}`)
	if resp.StatusCode != 200 || body["source"] != "fallback" {
		t.Fatalf("open policy should allow via fallback: %d %v", resp.StatusCode, body)
	}
}

func TestMetricsAndProbes(t *testing.T) {
	ts := newServer(t, downLimiter{}, limiter.FailOpen)
	post(t, ts.URL, `{"rule":"api","key":"a"}`)
	for _, path := range []string{"/healthz", "/readyz", "/v1/rules"} {
		r, err := http.Get(ts.URL + path)
		if err != nil || r.StatusCode != 200 {
			t.Fatalf("%s: %v %v", path, r, err)
		}
		r.Body.Close()
	}
	r, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	b, _ := io.ReadAll(r.Body)
	for _, want := range []string{
		`ratelimiter_decisions_total{decision="allowed",rule="api",source="fallback"} 1`,
		`ratelimiter_fallbacks_total{reason="error"} 1`,
		"ratelimiter_check_duration_seconds_bucket",
		"ratelimiter_circuit_open 0",
	} {
		if !strings.Contains(string(b), want) {
			t.Errorf("metrics missing %q", want)
		}
	}
}

func TestClientMiddleware(t *testing.T) {
	ts := newServer(t, limiter.NewMemory(nil), limiter.FailOpen)
	rl := client.New(ts.URL)
	app := httptest.NewServer(rl.Middleware("api", client.ByHeader("X-API-Key"), true)(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok") }),
	))
	defer app.Close()

	codes := map[int]int{}
	for i := 0; i < 8; i++ {
		req, _ := http.NewRequest("GET", app.URL, nil)
		req.Header.Set("X-API-Key", "key-1")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		codes[resp.StatusCode]++
	}
	if codes[200] != 5 || codes[429] != 3 {
		t.Fatalf("want 5x200 and 3x429, got %v", codes)
	}
}

// TestMultipleInstancesShareOneLimit is the core distributed guarantee: three
// separate service instances, each with its own Redis connection pool, behind
// a random "load balancer", must together allow exactly `limit` requests.
func TestMultipleInstancesShareOneLimit(t *testing.T) {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	probe := redis.NewClient(&redis.Options{Addr: addr})
	if err := probe.Ping(context.Background()).Err(); err != nil {
		if os.Getenv("REQUIRE_REDIS") != "" {
			t.Fatal(err)
		}
		t.Skipf("redis not reachable: %v", err)
	}
	prefix := fmt.Sprintf("rltest-multi-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		ctx := context.Background()
		iter := probe.Scan(ctx, 0, prefix+":*", 100).Iterator()
		for iter.Next(ctx) {
			probe.Del(ctx, iter.Val())
		}
		probe.Close()
	})

	var instances []string
	for i := 0; i < 3; i++ {
		rdb := redis.NewClient(&redis.Options{Addr: addr, PoolSize: 32})
		t.Cleanup(func() { rdb.Close() })
		instances = append(instances, newServer(t, limiter.NewRedis(rdb, prefix, nil), limiter.FailClosed).URL)
	}

	for _, rule := range []string{"global", "window"} {
		t.Run(rule, func(t *testing.T) {
			rl := make([]*client.Client, len(instances))
			for i, u := range instances {
				rl[i] = client.New(u)
				rl[i].HTTP.Timeout = 5 * time.Second
			}
			var allowed, denied atomic.Int64
			var wg sync.WaitGroup
			for g := 0; g < 40; g++ {
				wg.Add(1)
				go func(seed int64) {
					defer wg.Done()
					rng := rand.New(rand.NewSource(seed))
					for i := 0; i < 25; i++ {
						res, err := rl[rng.Intn(len(rl))].Check(context.Background(), rule, "tenant-1", 1)
						if err != nil {
							t.Error(err)
							return
						}
						if res.Allowed {
							allowed.Add(1)
						} else {
							denied.Add(1)
						}
					}
				}(int64(g))
			}
			wg.Wait()
			if allowed.Load() != 100 || denied.Load() != 900 {
				t.Fatalf("allowed=%d denied=%d across 3 instances, want exactly 100/900", allowed.Load(), denied.Load())
			}
		})
	}
}
