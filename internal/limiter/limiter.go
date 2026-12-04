// Package limiter implements distributed rate limiting.
//
// Two algorithms are supported, each with an in-process implementation
// (Memory) and a distributed implementation backed by Redis Lua scripts
// (Redis). Both implementations use identical arithmetic, and a shared
// conformance test suite checks that they make the same decisions.
package limiter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"
)

// Algorithm selects how a rule counts requests.
type Algorithm string

const (
	// TokenBucket allows bursts up to Burst, refilled continuously at
	// Limit tokens per Period. Smooth, burst-friendly; the usual choice
	// for APIs.
	TokenBucket Algorithm = "token_bucket"
	// SlidingWindow allows at most Limit requests in any rolling Period,
	// estimated from the current and previous fixed windows (the
	// "sliding window counter" approach used by Cloudflare). Two numbers of
	// state per key, no per-request log.
	SlidingWindow Algorithm = "sliding_window"
)

// Duration is a time.Duration that reads and writes JSON as "1m", "250ms", ...
type Duration time.Duration

func (d Duration) MarshalJSON() ([]byte, error) { return json.Marshal(time.Duration(d).String()) }

func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("duration must be a string like \"1m\": %w", err)
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = Duration(v)
	return nil
}

// Rule is a named rate limit policy. Keys (user IDs, API keys, IPs...) are
// limited independently under the same rule.
type Rule struct {
	Name      string    `json:"name"`
	Algorithm Algorithm `json:"algorithm"`
	// Limit requests per Period.
	Limit int64 `json:"limit"`
	// Period over which Limit applies.
	Period Duration `json:"period"`
	// Burst is the token bucket capacity. Defaults to Limit. Ignored by
	// SlidingWindow.
	Burst int64 `json:"burst,omitempty"`
}

// Validate checks the rule and fills in defaults.
func (r *Rule) Validate() error {
	if r.Name == "" {
		return errors.New("rule name is required")
	}
	if r.Limit <= 0 {
		return fmt.Errorf("rule %q: limit must be > 0", r.Name)
	}
	if time.Duration(r.Period) < time.Millisecond {
		return fmt.Errorf("rule %q: period must be at least 1ms", r.Name)
	}
	switch r.Algorithm {
	case TokenBucket:
		if r.Burst == 0 {
			r.Burst = r.Limit
		}
		if r.Burst < 0 {
			return fmt.Errorf("rule %q: burst must be > 0", r.Name)
		}
	case SlidingWindow:
		r.Burst = 0
	default:
		return fmt.Errorf("rule %q: unknown algorithm %q (want %q or %q)", r.Name, r.Algorithm, TokenBucket, SlidingWindow)
	}
	return nil
}

// Capacity is the most a single request may cost under this rule.
func (r *Rule) Capacity() int64 {
	if r.Algorithm == TokenBucket {
		return r.Burst
	}
	return r.Limit
}

// ratePerMicro is the token bucket refill rate in tokens per microsecond.
func (r *Rule) ratePerMicro() float64 {
	return float64(r.Limit) / float64(time.Duration(r.Period).Microseconds())
}

// windowMicros is the sliding window length in microseconds.
func (r *Rule) windowMicros() int64 {
	return time.Duration(r.Period).Microseconds()
}

// Decision is the outcome of one check.
type Decision struct {
	Allowed bool `json:"allowed"`
	// Limit is the rule's capacity (burst for token bucket, limit for window).
	Limit int64 `json:"limit"`
	// Remaining is how many more units could be consumed right now.
	Remaining int64 `json:"remaining"`
	// RetryAfter is how long until a denied request of the same cost
	// would be allowed. Zero when allowed.
	RetryAfter time.Duration `json:"-"`
	// ResetAfter is how long until the key is back to full capacity.
	ResetAfter time.Duration `json:"-"`
}

// Limiter decides whether a request may proceed.
type Limiter interface {
	// Allow consumes cost units for key under rule if enough are available.
	// A denied request consumes nothing.
	Allow(ctx context.Context, rule *Rule, key string, cost int64) (Decision, error)
}

// ErrCostTooHigh is returned when a single request asks for more than the
// rule could ever allow.
var ErrCostTooHigh = errors.New("cost exceeds rule capacity")

func checkCost(rule *Rule, cost int64) error {
	if cost <= 0 {
		return errors.New("cost must be > 0")
	}
	if cost > rule.Capacity() {
		return fmt.Errorf("%w: cost %d > capacity %d", ErrCostTooHigh, cost, rule.Capacity())
	}
	return nil
}

// Clock returns the current time. Tests inject a fake one.
type Clock func() time.Time

func nowMicros(c Clock) int64 { return c().UnixMicro() }

func micros(us int64) time.Duration { return time.Duration(us) * time.Microsecond }

// ---------------------------------------------------------------------------
// The two algorithms as pure functions over plain state. The Redis Lua
// scripts in scripts/ are line-by-line translations of these, which is what
// lets one conformance suite test both implementations.
// ---------------------------------------------------------------------------

type bucketState struct {
	tokens float64
	ts     int64 // microseconds
	init   bool
}

func tokenBucket(s *bucketState, rule *Rule, now, cost int64) Decision {
	rate := rule.ratePerMicro()
	burst := float64(rule.Burst)
	if !s.init {
		s.tokens, s.ts, s.init = burst, now, true
	}
	elapsed := now - s.ts
	if elapsed < 0 {
		elapsed = 0
	}
	tokens := math.Min(burst, s.tokens+float64(elapsed)*rate)

	d := Decision{Limit: rule.Burst}
	if tokens >= float64(cost) {
		tokens -= float64(cost)
		d.Allowed = true
	} else {
		d.RetryAfter = micros(int64(math.Ceil((float64(cost) - tokens) / rate)))
	}
	s.tokens, s.ts = tokens, now
	d.Remaining = int64(math.Floor(tokens))
	d.ResetAfter = micros(int64(math.Ceil((burst - tokens) / rate)))
	return d
}

type windowState struct {
	start int64 // start of the current fixed window, microseconds
	cur   int64 // count in the current window
	prev  int64 // count in the previous window
}

func slidingWindow(s *windowState, rule *Rule, now, cost int64) Decision {
	window := rule.windowMicros()
	limit := rule.Limit
	curStart := now - now%window

	if s.start != curStart {
		if s.start == curStart-window {
			s.prev = s.cur
		} else {
			s.prev = 0
		}
		s.cur = 0
		s.start = curStart
	}

	elapsed := now - curStart
	// Weight of the previous window still inside the rolling period.
	weight := float64(window-elapsed) / float64(window)
	estimate := float64(s.prev)*weight + float64(s.cur)

	d := Decision{Limit: limit}
	if estimate+float64(cost) <= float64(limit) {
		s.cur += cost
		estimate += float64(cost)
		d.Allowed = true
	} else if s.cur+cost > limit {
		// Even with the previous window fully expired this won't fit:
		// wait for the next window.
		d.RetryAfter = micros(window - elapsed)
	} else {
		// Wait until enough of the previous window has slid out.
		needWeight := float64(limit-cost-s.cur) / float64(s.prev)
		needElapsed := int64(math.Ceil(float64(window) * (1 - needWeight)))
		d.RetryAfter = micros(needElapsed - elapsed)
	}
	d.Remaining = int64(math.Max(0, math.Floor(float64(limit)-estimate)))
	if s.cur > 0 {
		d.ResetAfter = micros(2*window - elapsed)
	} else if s.prev > 0 {
		d.ResetAfter = micros(window - elapsed)
	}
	return d
}
