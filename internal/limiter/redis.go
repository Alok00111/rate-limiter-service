package limiter

import (
	"context"
	_ "embed"
	"fmt"
	"strconv"

	"github.com/redis/go-redis/v9"
)

var (
	//go:embed scripts/token_bucket.lua
	tokenBucketLua string
	//go:embed scripts/sliding_window.lua
	slidingWindowLua string

	tokenBucketScript   = redis.NewScript(tokenBucketLua)
	slidingWindowScript = redis.NewScript(slidingWindowLua)
)

// Redis is a distributed limiter: any number of service instances sharing one
// Redis enforce a single global limit per key.
//
// Each check is one Lua script call, which Redis runs atomically, so there is
// no read-modify-write race between instances and only one network round trip.
// Scripts are sent once and then invoked by SHA (EVALSHA).
type Redis struct {
	client redis.UniversalClient
	prefix string
	// clock is nil in production: the scripts then read the Redis server's
	// clock, so instances with drifting clocks still agree. Tests set it to
	// get deterministic time.
	clock Clock
}

// NewRedis creates a Redis-backed limiter. Pass a nil clock in production.
func NewRedis(client redis.UniversalClient, prefix string, clock Clock) *Redis {
	if prefix == "" {
		prefix = "rl"
	}
	return &Redis{client: client, prefix: prefix, clock: clock}
}

// key builds the Redis key. The {rule:key} hash tag keeps each limiter key in
// one Redis Cluster slot.
func (r *Redis) key(rule *Rule, key string) string {
	return fmt.Sprintf("%s:%s:{%s:%s}", r.prefix, rule.Algorithm, rule.Name, key)
}

func (r *Redis) Allow(ctx context.Context, rule *Rule, key string, cost int64) (Decision, error) {
	if err := checkCost(rule, cost); err != nil {
		return Decision{}, err
	}
	now := ""
	if r.clock != nil {
		now = strconv.FormatInt(nowMicros(r.clock), 10)
	}

	var (
		res []int64
		err error
		d   = Decision{Limit: rule.Capacity()}
	)
	keys := []string{r.key(rule, key)}
	switch rule.Algorithm {
	case TokenBucket:
		// 'g' with precision -1 prints the shortest string that parses back
		// to exactly the same float64, so Lua sees the same rate as Go.
		rate := strconv.FormatFloat(rule.ratePerMicro(), 'g', -1, 64)
		res, err = tokenBucketScript.Run(ctx, r.client, keys, rate, rule.Burst, cost, now).Int64Slice()
	default:
		res, err = slidingWindowScript.Run(ctx, r.client, keys, rule.Limit, rule.windowMicros(), cost, now).Int64Slice()
	}
	if err != nil {
		return d, fmt.Errorf("redis limiter: %w", err)
	}
	if len(res) != 4 {
		return d, fmt.Errorf("redis limiter: unexpected script reply %v", res)
	}
	d.Allowed = res[0] == 1
	d.Remaining = res[1]
	d.RetryAfter = micros(res[2])
	d.ResetAfter = micros(res[3])
	return d, nil
}

// Ping checks that Redis is reachable.
func (r *Redis) Ping(ctx context.Context) error {
	return r.client.Ping(ctx).Err()
}
