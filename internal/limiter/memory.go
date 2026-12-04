package limiter

import (
	"context"
	"hash/maphash"
	"sync"
	"time"
)

const memoryShards = 256

// Memory is an in-process limiter. It is used on its own for single-instance
// deployments and as the local fallback when Redis is unreachable.
//
// State is split across 256 independently locked shards, chosen by hashing
// the key, so concurrent requests for different keys rarely contend.
type Memory struct {
	clock  Clock
	seed   maphash.Seed
	shards [memoryShards]memShard
}

type memShard struct {
	mu      sync.Mutex
	buckets map[string]*bucketState
	windows map[string]*windowState
	// lastSeen lets the janitor drop keys that have been idle long enough
	// to be back at full capacity (so dropping them changes nothing).
	lastSeen map[string]int64
	// idleFor is how long each key must be idle before it can be dropped.
	idleFor map[string]int64
}

// NewMemory creates an in-process limiter. Pass nil to use the real clock.
func NewMemory(clock Clock) *Memory {
	if clock == nil {
		clock = time.Now
	}
	m := &Memory{clock: clock, seed: maphash.MakeSeed()}
	for i := range m.shards {
		m.shards[i] = memShard{
			buckets:  map[string]*bucketState{},
			windows:  map[string]*windowState{},
			lastSeen: map[string]int64{},
			idleFor:  map[string]int64{},
		}
	}
	return m
}

func (m *Memory) shard(k string) *memShard {
	return &m.shards[maphash.String(m.seed, k)%memoryShards]
}

func (m *Memory) Allow(_ context.Context, rule *Rule, key string, cost int64) (Decision, error) {
	if err := checkCost(rule, cost); err != nil {
		return Decision{}, err
	}
	k := rule.Name + ":" + key
	now := nowMicros(m.clock)
	s := m.shard(k)

	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastSeen[k] = now
	switch rule.Algorithm {
	case TokenBucket:
		st := s.buckets[k]
		if st == nil {
			st = &bucketState{}
			s.buckets[k] = st
			s.idleFor[k] = int64(float64(rule.Burst)/rule.ratePerMicro()) + 1
		}
		return tokenBucket(st, rule, now, cost), nil
	default:
		st := s.windows[k]
		if st == nil {
			st = &windowState{}
			s.windows[k] = st
			s.idleFor[k] = 2 * rule.windowMicros()
		}
		return slidingWindow(st, rule, now, cost), nil
	}
}

// Sweep drops keys that have been idle long enough to be back at full
// capacity. Returns how many keys were removed.
func (m *Memory) Sweep() int {
	now := nowMicros(m.clock)
	removed := 0
	for i := range m.shards {
		s := &m.shards[i]
		s.mu.Lock()
		for k, seen := range s.lastSeen {
			if now-seen > s.idleFor[k] {
				delete(s.buckets, k)
				delete(s.windows, k)
				delete(s.lastSeen, k)
				delete(s.idleFor, k)
				removed++
			}
		}
		s.mu.Unlock()
	}
	return removed
}

// Keys returns how many keys are currently tracked.
func (m *Memory) Keys() int {
	n := 0
	for i := range m.shards {
		s := &m.shards[i]
		s.mu.Lock()
		n += len(s.lastSeen)
		s.mu.Unlock()
	}
	return n
}

// RunJanitor sweeps idle keys every interval until ctx is cancelled.
func (m *Memory) RunJanitor(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			m.Sweep()
		}
	}
}
