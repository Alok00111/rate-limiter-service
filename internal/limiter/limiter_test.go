package limiter

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// fakeClock is a manually advanced clock shared by both backends.
type fakeClock struct{ us atomic.Int64 }

func newFakeClock() *fakeClock {
	c := &fakeClock{}
	c.us.Store(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro())
	return c
}
func (c *fakeClock) Now() time.Time          { return time.UnixMicro(c.us.Load()) }
func (c *fakeClock) Advance(d time.Duration) { c.us.Add(d.Microseconds()) }
func (c *fakeClock) AdvanceMicros(us int64)  { c.us.Add(us) }

// AlignTo moves the clock forward to the next multiple of d (a window boundary).
func (c *fakeClock) AlignTo(d time.Duration) {
	step := d.Microseconds()
	if rem := c.us.Load() % step; rem != 0 {
		c.us.Add(step - rem)
	}
}

// redisClient connects to REDIS_ADDR (default localhost:6379) or skips the test.
func redisClient(t testing.TB) *redis.Client {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	c := redis.NewClient(&redis.Options{Addr: addr, PoolSize: 64})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := c.Ping(ctx).Err(); err != nil {
		if os.Getenv("REQUIRE_REDIS") != "" {
			t.Fatalf("redis required but unreachable at %s: %v", addr, err)
		}
		t.Skipf("redis not reachable at %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// uniquePrefix isolates each test's keys and deletes them afterwards.
func uniquePrefix(t testing.TB, c *redis.Client) string {
	p := fmt.Sprintf("rltest:%d:%d", time.Now().UnixNano(), rand.Int63())
	t.Cleanup(func() {
		ctx := context.Background()
		iter := c.Scan(ctx, 0, p+":*", 1000).Iterator()
		for iter.Next(ctx) {
			c.Del(ctx, iter.Val())
		}
	})
	return p
}

type backend struct {
	name string
	lim  Limiter
}

// backends returns every implementation, driven by the same fake clock.
func backends(t *testing.T, clock *fakeClock) []backend {
	bs := []backend{{"memory", NewMemory(clock.Now)}}
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	c := redis.NewClient(&redis.Options{Addr: addr})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := c.Ping(ctx).Err(); err == nil {
		t.Cleanup(func() { _ = c.Close() })
		bs = append(bs, backend{"redis", NewRedis(c, uniquePrefix(t, c), clock.Now)})
	} else if os.Getenv("REQUIRE_REDIS") != "" {
		t.Fatalf("redis required: %v", err)
	} else {
		t.Logf("redis not reachable, testing memory backend only: %v", err)
	}
	return bs
}

func mustRule(t testing.TB, r Rule) *Rule {
	t.Helper()
	if err := r.Validate(); err != nil {
		t.Fatal(err)
	}
	return &r
}

func allow(t *testing.T, l Limiter, r *Rule, key string, cost int64) Decision {
	t.Helper()
	d, err := l.Allow(context.Background(), r, key, cost)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestRuleValidate(t *testing.T) {
	r := Rule{Name: "x", Algorithm: TokenBucket, Limit: 10, Period: Duration(time.Second)}
	if err := r.Validate(); err != nil || r.Burst != 10 {
		t.Fatalf("burst should default to limit: %+v %v", r, err)
	}
	bad := []Rule{
		{Algorithm: TokenBucket, Limit: 1, Period: Duration(time.Second)},
		{Name: "x", Algorithm: TokenBucket, Limit: 0, Period: Duration(time.Second)},
		{Name: "x", Algorithm: TokenBucket, Limit: 1, Period: 0},
		{Name: "x", Algorithm: "leaky", Limit: 1, Period: Duration(time.Second)},
	}
	for _, b := range bad {
		if err := b.Validate(); err == nil {
			t.Errorf("expected error for %+v", b)
		}
	}
}

func TestTokenBucket(t *testing.T) {
	clock := newFakeClock()
	for _, b := range backends(t, clock) {
		t.Run(b.name, func(t *testing.T) {
			// 10 per second, bursts of up to 5.
			r := mustRule(t, Rule{Name: "tb", Algorithm: TokenBucket, Limit: 10, Period: Duration(time.Second), Burst: 5})
			for i := 0; i < 5; i++ {
				d := allow(t, b.lim, r, "k", 1)
				if !d.Allowed || d.Remaining != int64(4-i) {
					t.Fatalf("request %d: %+v", i, d)
				}
			}
			d := allow(t, b.lim, r, "k", 1)
			if d.Allowed || d.RetryAfter != 100*time.Millisecond {
				t.Fatalf("6th request should be denied with 100ms retry: %+v", d)
			}
			if d.ResetAfter != 500*time.Millisecond {
				t.Fatalf("reset after should be 500ms: %+v", d)
			}
			clock.Advance(99 * time.Millisecond)
			if d := allow(t, b.lim, r, "k", 1); d.Allowed {
				t.Fatalf("should still be denied at 99ms: %+v", d)
			}
			clock.Advance(1 * time.Millisecond)
			if d := allow(t, b.lim, r, "k", 1); !d.Allowed {
				t.Fatalf("should be allowed after refill: %+v", d)
			}
			// Long idle: refills to burst, never beyond.
			clock.Advance(time.Hour)
			if d := allow(t, b.lim, r, "k", 5); !d.Allowed || d.Remaining != 0 {
				t.Fatalf("full burst after idle: %+v", d)
			}
		})
	}
}

func TestSlidingWindow(t *testing.T) {
	clock := newFakeClock()
	for _, b := range backends(t, clock) {
		t.Run(b.name, func(t *testing.T) {
			r := mustRule(t, Rule{Name: "sw", Algorithm: SlidingWindow, Limit: 10, Period: Duration(time.Second)})
			clock.AlignTo(time.Second) // start exactly on a window boundary
			for i := 0; i < 10; i++ {
				if d := allow(t, b.lim, r, "k", 1); !d.Allowed {
					t.Fatalf("request %d denied: %+v", i, d)
				}
			}
			clock.Advance(400 * time.Millisecond)
			d := allow(t, b.lim, r, "k", 1)
			if d.Allowed || d.RetryAfter != 600*time.Millisecond {
				t.Fatalf("over limit in same window should wait for next window: %+v", d)
			}
			// Next window starts: the previous 10 still count fully.
			clock.Advance(600 * time.Millisecond)
			if d := allow(t, b.lim, r, "k", 1); d.Allowed {
				t.Fatalf("previous window should still count at its start: %+v", d)
			}
			// Halfway through: previous window weighs 0.5 -> 5 used, 5 free.
			clock.Advance(500 * time.Millisecond)
			for i := 0; i < 5; i++ {
				if d := allow(t, b.lim, r, "k", 1); !d.Allowed {
					t.Fatalf("halfway request %d denied: %+v", i, d)
				}
			}
			if d := allow(t, b.lim, r, "k", 1); d.Allowed {
				t.Fatalf("should be full again: %+v", d)
			}
			// Two windows of silence forget everything.
			clock.Advance(2 * time.Second)
			if d := allow(t, b.lim, r, "k", 10); !d.Allowed {
				t.Fatalf("full limit after idle: %+v", d)
			}
		})
	}
}

func TestKeysAndRulesAreIndependent(t *testing.T) {
	clock := newFakeClock()
	for _, b := range backends(t, clock) {
		t.Run(b.name, func(t *testing.T) {
			r1 := mustRule(t, Rule{Name: "a", Algorithm: TokenBucket, Limit: 1, Period: Duration(time.Hour)})
			r2 := mustRule(t, Rule{Name: "b", Algorithm: SlidingWindow, Limit: 1, Period: Duration(time.Hour)})
			for _, r := range []*Rule{r1, r2} {
				if !allow(t, b.lim, r, "alice", 1).Allowed || !allow(t, b.lim, r, "bob", 1).Allowed {
					t.Fatal("first request per key should pass")
				}
				if allow(t, b.lim, r, "alice", 1).Allowed {
					t.Fatal("second request for alice should be denied")
				}
			}
		})
	}
}

func TestCostValidation(t *testing.T) {
	clock := newFakeClock()
	for _, b := range backends(t, clock) {
		r := mustRule(t, Rule{Name: "c", Algorithm: TokenBucket, Limit: 10, Period: Duration(time.Second)})
		if _, err := b.lim.Allow(context.Background(), r, "k", 11); !errors.Is(err, ErrCostTooHigh) {
			t.Errorf("%s: want ErrCostTooHigh, got %v", b.name, err)
		}
		if _, err := b.lim.Allow(context.Background(), r, "k", 0); err == nil {
			t.Errorf("%s: zero cost should be rejected", b.name)
		}
	}
}

// TestBackendsAgree drives both backends with identical random traffic and
// requires identical decisions, field for field. The Lua scripts are meant to
// be exact translations of the Go algorithms; this proves it.
func TestBackendsAgree(t *testing.T) {
	clock := newFakeClock()
	bs := backends(t, clock)
	if len(bs) < 2 {
		t.Skip("needs redis")
	}
	rules := []*Rule{
		mustRule(t, Rule{Name: "tb", Algorithm: TokenBucket, Limit: 7, Period: Duration(time.Second), Burst: 13}),
		mustRule(t, Rule{Name: "tb2", Algorithm: TokenBucket, Limit: 1000, Period: Duration(time.Minute)}),
		mustRule(t, Rule{Name: "sw", Algorithm: SlidingWindow, Limit: 20, Period: Duration(500 * time.Millisecond)}),
		mustRule(t, Rule{Name: "sw2", Algorithm: SlidingWindow, Limit: 3, Period: Duration(time.Second)}),
	}
	for seed := int64(1); seed <= 20; seed++ {
		rng := rand.New(rand.NewSource(seed))
		for i := 0; i < 400; i++ {
			clock.AdvanceMicros(rng.Int63n(150_000))
			r := rules[rng.Intn(len(rules))]
			key := fmt.Sprintf("s%d-k%d", seed, rng.Intn(3))
			cost := 1 + rng.Int63n(r.Capacity())
			if rng.Intn(4) > 0 {
				cost = 1
			}
			want := allow(t, bs[0].lim, r, key, cost)
			got := allow(t, bs[1].lim, r, key, cost)
			if want != got {
				t.Fatalf("seed %d step %d rule %s cost %d:\n memory %+v\n redis  %+v", seed, i, r.Name, cost, want, got)
			}
		}
	}
}

// TestConcurrentExactness: many goroutines hammering one key must get exactly
// `limit` approvals: no lost updates, no double spending.
func TestConcurrentExactness(t *testing.T) {
	clock := newFakeClock() // frozen: no refill during the test
	for _, b := range backends(t, clock) {
		for _, algo := range []Algorithm{TokenBucket, SlidingWindow} {
			t.Run(b.name+"/"+string(algo), func(t *testing.T) {
				r := mustRule(t, Rule{Name: "conc-" + string(algo), Algorithm: algo, Limit: 100, Period: Duration(time.Hour)})
				var allowed atomic.Int64
				var wg sync.WaitGroup
				for g := 0; g < 50; g++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for i := 0; i < 40; i++ {
							if d, err := b.lim.Allow(context.Background(), r, "hot", 1); err == nil && d.Allowed {
								allowed.Add(1)
							}
						}
					}()
				}
				wg.Wait()
				if allowed.Load() != 100 {
					t.Fatalf("allowed %d of 2000 requests, want exactly 100", allowed.Load())
				}
			})
		}
	}
}

func TestMemorySweep(t *testing.T) {
	clock := newFakeClock()
	m := NewMemory(clock.Now)
	r := mustRule(t, Rule{Name: "s", Algorithm: TokenBucket, Limit: 10, Period: Duration(time.Second)})
	for i := 0; i < 100; i++ {
		allow(t, m, r, fmt.Sprint(i), 1)
	}
	if m.Sweep() != 0 || m.Keys() != 100 {
		t.Fatal("nothing should be swept while buckets are not full")
	}
	clock.Advance(2 * time.Second)
	if n := m.Sweep(); n != 100 || m.Keys() != 0 {
		t.Fatalf("swept %d, %d left", n, m.Keys())
	}
}

func BenchmarkMemory(b *testing.B) {
	m := NewMemory(nil)
	r := mustRule(b, Rule{Name: "bench", Algorithm: TokenBucket, Limit: 1_000_000, Period: Duration(time.Second)})
	var n atomic.Int64
	b.RunParallel(func(pb *testing.PB) {
		key := fmt.Sprint("user-", n.Add(1))
		for pb.Next() {
			_, _ = m.Allow(context.Background(), r, key, 1)
		}
	})
}

func BenchmarkRedis(b *testing.B) {
	c := redisClient(b)
	l := NewRedis(c, uniquePrefix(b, c), nil)
	r := mustRule(b, Rule{Name: "bench", Algorithm: TokenBucket, Limit: 1_000_000, Period: Duration(time.Second)})
	var n atomic.Int64
	b.SetParallelism(16) // network-bound: many requests in flight per core
	b.RunParallel(func(pb *testing.PB) {
		key := fmt.Sprint("user-", n.Add(1))
		for pb.Next() {
			if _, err := l.Allow(context.Background(), r, key, 1); err != nil {
				b.Error(err)
				return
			}
		}
	})
}
