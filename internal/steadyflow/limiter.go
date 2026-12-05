// Author: kevingeorge
//
// Package steadyflow implements the SteadyFlow distributed rate limiter
// (adapted and enhanced from github.com/Kevin-47/steady-flow) with atomic
// Redis Lua scripts (Token Bucket, Fixed Window, Sliding Window) and automatic
// in-memory failover when Redis is unavailable.
package steadyflow

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// Algorithm selects the rate-limiting strategy.
type Algorithm string

const (
	TokenBucket   Algorithm = "token_bucket"
	FixedWindow   Algorithm = "fixed_window"
	SlidingWindow Algorithm = "sliding_window"
)

// Rule defines the capacity and refill/window parameters for a key or route.
type Rule struct {
	Algorithm  Algorithm
	Capacity   int64         // max tokens (TokenBucket) or max requests per window
	RefillRate float64       // tokens per second (TokenBucket)
	Window     time.Duration // window duration (FixedWindow / SlidingWindow)
}

// Decision is the outcome of a rate-limit check.
type Decision struct {
	Allowed    bool
	Remaining  int64
	Limit      int64
	RetryAfter time.Duration
	ResetAt    time.Time
	Backend    string // "redis" or "memory"
}

// Limiter checks whether a request for key is permitted under rule.
type Limiter interface {
	Allow(ctx context.Context, key string, rule Rule) (Decision, error)
}

// Token bucket Lua script (from Kevin-47/steady-flow, enhanced to preserve
// fractional refill elapsed time across sub-second bursts).
var tokenBucketScript = redis.NewScript(`
local bucket_key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local tokens_to_consume = tonumber(ARGV[3])
local current_time = tonumber(ARGV[4])

if capacity <= 0 or refill_rate < 0 or tokens_to_consume < 0 then
    return {-1, -1, capacity}
end

local bucket_data = redis.call('HMGET', bucket_key, 'tokens', 'last_refill')
local current_tokens = tonumber(bucket_data[1])
local last_refill = tonumber(bucket_data[2])

if current_tokens == nil then
    current_tokens = capacity
end
if last_refill == nil then
    last_refill = current_time
end

local time_elapsed = math.max(0, current_time - last_refill)
local tokens_to_add = (time_elapsed / 1000.0) * refill_rate
current_tokens = math.min(capacity, current_tokens + tokens_to_add)

local success = 0
if tokens_to_consume > 0 and current_tokens >= tokens_to_consume then
    current_tokens = current_tokens - tokens_to_consume
    success = 1
end

redis.call('HMSET', bucket_key,
    'tokens', tostring(current_tokens),
    'last_refill', tostring(current_time),
    'capacity', tostring(capacity),
    'refill_rate', tostring(refill_rate))
redis.call('EXPIRE', bucket_key, 86400)

return {success, math.floor(current_tokens), capacity}
`)

// Fixed window Lua script (from Kevin-47/steady-flow).
var fixedWindowScript = redis.NewScript(`
local window_key = KEYS[1]
local capacity = tonumber(ARGV[1])
local window_duration = tonumber(ARGV[2])
local tokens_to_consume = tonumber(ARGV[3])
local current_time = tonumber(ARGV[4])

if capacity <= 0 or window_duration <= 0 or tokens_to_consume < 0 then
    return {-1, -1, 0, current_time}
end

local window_data = redis.call('HMGET', window_key, 'count', 'window_start')
local current_count = tonumber(window_data[1])
local window_start = tonumber(window_data[2])
local current_window_start = math.floor(current_time / window_duration) * window_duration

if window_start == nil or window_start ~= current_window_start then
    current_count = 0
    window_start = current_window_start
end

local success = 0
local remaining = capacity - current_count
if tokens_to_consume > 0 and remaining >= tokens_to_consume then
    current_count = current_count + tokens_to_consume
    remaining = capacity - current_count
    success = 1
end

redis.call('HMSET', window_key,
    'count', tostring(current_count),
    'window_start', tostring(window_start),
    'capacity', tostring(capacity),
    'window_duration', tostring(window_duration))
local expire_time = math.ceil(window_duration / 1000) + 3600
redis.call('EXPIRE', window_key, expire_time)

return {success, remaining, current_count, window_start + window_duration}
`)

// Sliding window Lua script using a Redis sorted set of millisecond timestamps.
var slidingWindowScript = redis.NewScript(`
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local member = ARGV[4]

local cutoff = now - window_ms
redis.call('ZREMRANGEBYSCORE', key, '-inf', cutoff)
local count = redis.call('ZCARD', key)

if count < capacity then
    redis.call('ZADD', key, now, member)
    redis.call('PEXPIRE', key, window_ms + 1000)
    return {1, capacity - count - 1, now + window_ms}
end

local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
local reset_at = now + window_ms
if oldest[2] ~= nil then
    reset_at = tonumber(oldest[2]) + window_ms
end
return {0, 0, reset_at}
`)

// HybridLimiter executes rate limits in Redis via atomic Lua scripts and
// automatically fails over to an in-memory limiter if Redis is nil or down.
type HybridLimiter struct {
	redis  *redis.Client
	mem    *MemLimiter
	now    func() time.Time
	seqMu  sync.Mutex
	seq    int64
	onEval func(alg Algorithm, allowed bool, backend string)
}

// Option configures HybridLimiter.
type Option func(*HybridLimiter)

// WithObserver attaches a callback for metrics/telemetry.
func WithObserver(fn func(alg Algorithm, allowed bool, backend string)) Option {
	return func(h *HybridLimiter) {
		h.onEval = fn
	}
}

// NewLimiter returns a HybridLimiter backed by rdb (may be nil for memory-only).
func NewLimiter(rdb *redis.Client, opts ...Option) *HybridLimiter {
	h := &HybridLimiter{
		redis: rdb,
		mem:   NewMemLimiter(),
		now:   time.Now,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(h)
		}
	}
	return h
}

func (h *HybridLimiter) SetClock(now func() time.Time) {
	if now != nil {
		h.now = now
		h.mem.now = now
	}
}

func (h *HybridLimiter) Allow(ctx context.Context, key string, rule Rule) (Decision, error) {
	if rule.Algorithm == "" {
		rule.Algorithm = TokenBucket
	}
	if h.redis != nil {
		dec, err := h.allowRedis(ctx, key, rule)
		if err == nil {
			h.observe(rule.Algorithm, dec.Allowed, "redis")
			return dec, nil
		}
		// Automatic failover to in-memory limiting if Redis is unreachable.
	}
	dec, err := h.mem.Allow(ctx, key, rule)
	if err == nil {
		h.observe(rule.Algorithm, dec.Allowed, "memory")
	}
	return dec, err
}

func (h *HybridLimiter) allowRedis(ctx context.Context, key string, rule Rule) (Decision, error) {
	now := h.now()
	nowMs := now.UnixMilli()
	rKey := "steadyflow:" + string(rule.Algorithm) + ":" + key

	switch rule.Algorithm {
	case FixedWindow:
		winMs := rule.Window.Milliseconds()
		if winMs <= 0 {
			winMs = 60_000
		}
		res, err := fixedWindowScript.Run(ctx, h.redis, []string{rKey}, rule.Capacity, winMs, 1, nowMs).Int64Slice()
		if err != nil {
			return Decision{}, err
		}
		allowed := res[0] == 1
		resetAt := time.UnixMilli(res[3])
		var retry time.Duration
		if !allowed {
			retry = time.Until(resetAt)
			if retry < 0 {
				retry = time.Second
			}
		}
		return Decision{
			Allowed:    allowed,
			Remaining:  max0(res[1]),
			Limit:      rule.Capacity,
			RetryAfter: retry,
			ResetAt:    resetAt,
			Backend:    "redis",
		}, nil

	case SlidingWindow:
		winMs := rule.Window.Milliseconds()
		if winMs <= 0 {
			winMs = 60_000
		}
		h.seqMu.Lock()
		h.seq++
		member := fmt.Sprintf("%d-%d", nowMs, h.seq)
		h.seqMu.Unlock()
		res, err := slidingWindowScript.Run(ctx, h.redis, []string{rKey}, rule.Capacity, winMs, nowMs, member).Int64Slice()
		if err != nil {
			return Decision{}, err
		}
		allowed := res[0] == 1
		resetAt := time.UnixMilli(res[2])
		var retry time.Duration
		if !allowed {
			retry = resetAt.Sub(now)
			if retry < 0 {
				retry = time.Millisecond * 100
			}
		}
		return Decision{
			Allowed:    allowed,
			Remaining:  max0(res[1]),
			Limit:      rule.Capacity,
			RetryAfter: retry,
			ResetAt:    resetAt,
			Backend:    "redis",
		}, nil

	default: // TokenBucket
		res, err := tokenBucketScript.Run(ctx, h.redis, []string{rKey}, rule.Capacity, rule.RefillRate, 1, nowMs).Int64Slice()
		if err != nil {
			return Decision{}, err
		}
		allowed := res[0] == 1
		var retry time.Duration
		if !allowed && rule.RefillRate > 0 {
			retry = time.Duration(float64(time.Second) / rule.RefillRate)
		}
		return Decision{
			Allowed:    allowed,
			Remaining:  max0(res[1]),
			Limit:      rule.Capacity,
			RetryAfter: retry,
			ResetAt:    now.Add(retry),
			Backend:    "redis",
		}, nil
	}
}

func (h *HybridLimiter) observe(alg Algorithm, allowed bool, backend string) {
	if h.onEval != nil {
		h.onEval(alg, allowed, backend)
	}
}

type memBucket struct {
	tokens     float64
	lastRefill time.Time
}

type memWindow struct {
	count       int64
	windowStart int64
}

// MemLimiter is a thread-safe in-memory rate limiter supporting all three
// SteadyFlow algorithms.
type MemLimiter struct {
	mu      sync.Mutex
	now     func() time.Time
	buckets map[string]*memBucket
	fixed   map[string]*memWindow
	sliding map[string][]time.Time
}

// NewMemLimiter creates an in-memory SteadyFlow limiter.
func NewMemLimiter() *MemLimiter {
	return &MemLimiter{
		now:     time.Now,
		buckets: make(map[string]*memBucket),
		fixed:   make(map[string]*memWindow),
		sliding: make(map[string][]time.Time),
	}
}

func (m *MemLimiter) Allow(_ context.Context, key string, rule Rule) (Decision, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.now()
	switch rule.Algorithm {
	case FixedWindow:
		win := rule.Window
		if win <= 0 {
			win = time.Minute
		}
		winMs := win.Milliseconds()
		start := (now.UnixMilli() / winMs) * winMs
		w, ok := m.fixed[key]
		if !ok || w.windowStart != start {
			w = &memWindow{windowStart: start}
			m.fixed[key] = w
		}
		resetAt := time.UnixMilli(start + winMs)
		if w.count < rule.Capacity {
			w.count++
			return Decision{
				Allowed:   true,
				Remaining: rule.Capacity - w.count,
				Limit:     rule.Capacity,
				ResetAt:   resetAt,
				Backend:   "memory",
			}, nil
		}
		return Decision{
			Allowed:    false,
			Remaining:  0,
			Limit:      rule.Capacity,
			RetryAfter: resetAt.Sub(now),
			ResetAt:    resetAt,
			Backend:    "memory",
		}, nil

	case SlidingWindow:
		win := rule.Window
		if win <= 0 {
			win = time.Minute
		}
		cutoff := now.Add(-win)
		events := m.sliding[key]
		pruned := events[:0]
		for _, ts := range events {
			if ts.After(cutoff) {
				pruned = append(pruned, ts)
			}
		}
		if int64(len(pruned)) < rule.Capacity {
			pruned = append(pruned, now)
			m.sliding[key] = pruned
			return Decision{
				Allowed:   true,
				Remaining: rule.Capacity - int64(len(pruned)),
				Limit:     rule.Capacity,
				ResetAt:   now.Add(win),
				Backend:   "memory",
			}, nil
		}
		m.sliding[key] = pruned
		resetAt := pruned[0].Add(win)
		return Decision{
			Allowed:    false,
			Remaining:  0,
			Limit:      rule.Capacity,
			RetryAfter: resetAt.Sub(now),
			ResetAt:    resetAt,
			Backend:    "memory",
		}, nil

	default: // TokenBucket
		b, ok := m.buckets[key]
		if !ok {
			b = &memBucket{tokens: float64(rule.Capacity), lastRefill: now}
			m.buckets[key] = b
		}
		elapsed := now.Sub(b.lastRefill).Seconds()
		if elapsed > 0 {
			b.tokens = math.Min(float64(rule.Capacity), b.tokens+elapsed*rule.RefillRate)
			b.lastRefill = now
		}
		if b.tokens >= 1.0 {
			b.tokens -= 1.0
			return Decision{
				Allowed:   true,
				Remaining: int64(b.tokens),
				Limit:     rule.Capacity,
				ResetAt:   now,
				Backend:   "memory",
			}, nil
		}
		var retry time.Duration
		if rule.RefillRate > 0 {
			retry = time.Duration(float64(time.Second) / rule.RefillRate)
		}
		return Decision{
			Allowed:    false,
			Remaining:  0,
			Limit:      rule.Capacity,
			RetryAfter: retry,
			ResetAt:    now.Add(retry),
			Backend:    "memory",
		}, nil
	}
}

func max0(v int64) int64 {
	if v < 0 {
		return 0
	}
	return v
}
