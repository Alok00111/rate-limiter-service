package limiter

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// flaky is a primary limiter whose availability tests can switch.
type flaky struct {
	down  atomic.Bool
	calls atomic.Int64
	inner Limiter
}

func (f *flaky) Allow(ctx context.Context, r *Rule, k string, c int64) (Decision, error) {
	f.calls.Add(1)
	if f.down.Load() {
		return Decision{}, errors.New("connection refused")
	}
	return f.inner.Allow(ctx, r, k, c)
}

func TestFailurePolicies(t *testing.T) {
	clock := newFakeClock()
	rule := mustRule(t, Rule{Name: "p", Algorithm: TokenBucket, Limit: 10, Period: Duration(time.Hour)})

	for _, tc := range []struct {
		policy      FailurePolicy
		wantAllowed int
		wantErr     bool
	}{
		{FailOpen, 30, false},
		{FailClosed, 0, true},
		{FailLocal, 5, false}, // limit 10 / divisor 2
	} {
		t.Run(string(tc.policy), func(t *testing.T) {
			primary := &flaky{inner: NewMemory(clock.Now)}
			primary.down.Store(true)
			var fallbacks atomic.Int64
			r := NewResilient(primary, ResilientOptions{
				Policy: tc.policy, LocalDivisor: 2, Clock: clock.Now,
				OnFallback: func(error) { fallbacks.Add(1) },
			})
			allowed := 0
			for i := 0; i < 30; i++ {
				d, src, err := r.AllowWithSource(context.Background(), rule, "k", 1)
				if (err != nil) != tc.wantErr {
					t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
				}
				if src != SourceFallback {
					t.Fatalf("source = %s, want fallback", src)
				}
				if d.Allowed {
					allowed++
				}
			}
			if allowed != tc.wantAllowed {
				t.Fatalf("allowed %d, want %d", allowed, tc.wantAllowed)
			}
			if fallbacks.Load() != 30 {
				t.Fatalf("OnFallback called %d times, want 30", fallbacks.Load())
			}
		})
	}
}

func TestCircuitBreaker(t *testing.T) {
	clock := newFakeClock()
	rule := mustRule(t, Rule{Name: "cb", Algorithm: TokenBucket, Limit: 1000, Period: Duration(time.Second)})
	primary := &flaky{inner: NewMemory(clock.Now)}
	r := NewResilient(primary, ResilientOptions{
		Policy: FailOpen, FailureThreshold: 3, OpenFor: time.Second, Clock: clock.Now,
	})
	ctx := context.Background()

	primary.down.Store(true)
	for i := 0; i < 10; i++ {
		_, _ = r.Allow(ctx, rule, "k", 1)
	}
	if got := primary.calls.Load(); got != 3 {
		t.Fatalf("after 3 failures the circuit should open; primary called %d times", got)
	}
	if !r.CircuitOpen() {
		t.Fatal("circuit should be open")
	}

	// Still down after the cool-off: one trial request, which fails and re-opens.
	clock.Advance(time.Second)
	_, _ = r.Allow(ctx, rule, "k", 1)
	_, _ = r.Allow(ctx, rule, "k", 1)
	if got := primary.calls.Load(); got != 4 {
		t.Fatalf("half-open should allow exactly one trial; primary called %d times", got)
	}

	// Primary recovers: the next trial succeeds and closes the circuit.
	primary.down.Store(false)
	clock.Advance(time.Second)
	if _, src, _ := r.AllowWithSource(ctx, rule, "k", 1); src != SourcePrimary {
		t.Fatalf("trial after recovery should use primary, got %s", src)
	}
	if r.CircuitOpen() {
		t.Fatal("circuit should be closed after a successful trial")
	}
	for i := 0; i < 5; i++ {
		if _, src, _ := r.AllowWithSource(ctx, rule, "k", 1); src != SourcePrimary {
			t.Fatal("closed circuit should use primary")
		}
	}
}

func TestParseFailurePolicy(t *testing.T) {
	for _, s := range []string{"open", "closed", "local"} {
		if _, err := ParseFailurePolicy(s); err != nil {
			t.Error(err)
		}
	}
	if _, err := ParseFailurePolicy("maybe"); err == nil {
		t.Error("expected error")
	}
}
