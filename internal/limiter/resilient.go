package limiter

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// FailurePolicy says what to do when the primary (Redis) limiter is unavailable.
type FailurePolicy string

const (
	// FailOpen allows every request. Protects availability; loses limiting.
	FailOpen FailurePolicy = "open"
	// FailClosed denies every request. Protects the backend; loses availability.
	FailClosed FailurePolicy = "closed"
	// FailLocal limits each instance on its own with an in-memory limiter,
	// using Limit/LocalDivisor so the cluster as a whole stays close to the
	// global limit. Usually the best trade-off.
	FailLocal FailurePolicy = "local"
)

func ParseFailurePolicy(s string) (FailurePolicy, error) {
	switch p := FailurePolicy(s); p {
	case FailOpen, FailClosed, FailLocal:
		return p, nil
	}
	return "", fmt.Errorf("unknown failure policy %q (want open, closed or local)", s)
}

// Source says which limiter produced a decision.
type Source string

const (
	SourcePrimary  Source = "primary"
	SourceFallback Source = "fallback"
)

// ResilientOptions configures Resilient.
type ResilientOptions struct {
	Policy FailurePolicy
	// LocalDivisor scales rules down for FailLocal: set it to the number of
	// service instances. Defaults to 1.
	LocalDivisor int64
	// After this many consecutive primary failures the circuit opens and the
	// primary is skipped entirely, so requests don't each wait for a timeout.
	FailureThreshold int
	// How long the circuit stays open before one trial request is let through.
	OpenFor time.Duration
	// OnFallback, if set, is called whenever a decision comes from the fallback.
	OnFallback func(reason error)
	Clock      Clock
}

// Resilient wraps a primary limiter with a circuit breaker and a failure policy.
type Resilient struct {
	primary Limiter
	local   *Memory
	opts    ResilientOptions

	mu          sync.Mutex
	failures    int
	openUntil   time.Time
	trialActive bool

	scaledMu sync.Mutex
	scaled   map[*Rule]*Rule
}

// ErrCircuitOpen is reported (via OnFallback) when the primary is being skipped.
var ErrCircuitOpen = errors.New("circuit open: primary limiter skipped")

func NewResilient(primary Limiter, opts ResilientOptions) *Resilient {
	if opts.LocalDivisor < 1 {
		opts.LocalDivisor = 1
	}
	if opts.FailureThreshold < 1 {
		opts.FailureThreshold = 5
	}
	if opts.OpenFor <= 0 {
		opts.OpenFor = 2 * time.Second
	}
	if opts.Clock == nil {
		opts.Clock = time.Now
	}
	return &Resilient{
		primary: primary,
		local:   NewMemory(opts.Clock),
		opts:    opts,
		scaled:  map[*Rule]*Rule{},
	}
}

// Local exposes the fallback limiter (for its janitor and for tests).
func (r *Resilient) Local() *Memory { return r.local }

// CircuitOpen reports whether the primary is currently being skipped.
func (r *Resilient) CircuitOpen() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.opts.Clock().Before(r.openUntil)
}

// AllowWithSource is Allow, also reporting which limiter decided.
func (r *Resilient) AllowWithSource(ctx context.Context, rule *Rule, key string, cost int64) (Decision, Source, error) {
	if err := checkCost(rule, cost); err != nil {
		return Decision{}, SourcePrimary, err
	}
	if !r.shouldTryPrimary() {
		d, err := r.fallback(ctx, rule, key, cost, ErrCircuitOpen)
		return d, SourceFallback, err
	}
	d, err := r.primary.Allow(ctx, rule, key, cost)
	r.record(err)
	if err == nil {
		return d, SourcePrimary, nil
	}
	d, err = r.fallback(ctx, rule, key, cost, err)
	return d, SourceFallback, err
}

func (r *Resilient) Allow(ctx context.Context, rule *Rule, key string, cost int64) (Decision, error) {
	d, _, err := r.AllowWithSource(ctx, rule, key, cost)
	return d, err
}

// shouldTryPrimary implements the breaker: closed -> try; open -> skip until
// OpenFor has passed, then allow exactly one trial request (half-open).
func (r *Resilient) shouldTryPrimary() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failures < r.opts.FailureThreshold {
		return true
	}
	if r.opts.Clock().Before(r.openUntil) || r.trialActive {
		return false
	}
	r.trialActive = true
	return true
}

func (r *Resilient) record(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.trialActive = false
	if err == nil {
		r.failures = 0
		r.openUntil = time.Time{}
		return
	}
	r.failures++
	if r.failures >= r.opts.FailureThreshold {
		r.openUntil = r.opts.Clock().Add(r.opts.OpenFor)
	}
}

func (r *Resilient) fallback(ctx context.Context, rule *Rule, key string, cost int64, reason error) (Decision, error) {
	if r.opts.OnFallback != nil {
		r.opts.OnFallback(reason)
	}
	switch r.opts.Policy {
	case FailOpen:
		return Decision{Allowed: true, Limit: rule.Capacity(), Remaining: rule.Capacity()}, nil
	case FailLocal:
		local := r.scaledRule(rule)
		if cost > local.Capacity() {
			cost = local.Capacity() // a large request still counts against the local budget
		}
		return r.local.Allow(ctx, local, key, cost)
	default: // FailClosed
		return Decision{Limit: rule.Capacity()}, fmt.Errorf("rate limiter unavailable: %w", reason)
	}
}

// scaledRule returns rule with limits divided by LocalDivisor (at least 1).
// Rules are long-lived pointers from the config, so they key the cache.
func (r *Resilient) scaledRule(rule *Rule) *Rule {
	r.scaledMu.Lock()
	defer r.scaledMu.Unlock()
	if s, ok := r.scaled[rule]; ok {
		return s
	}
	s := *rule
	s.Limit = max(1, rule.Limit/r.opts.LocalDivisor)
	if s.Burst > 0 {
		s.Burst = max(1, rule.Burst/r.opts.LocalDivisor)
	}
	r.scaled[rule] = &s
	return &s
}
