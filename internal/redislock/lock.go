// Author: kevingeorge
//
// Package redislock provides distributed mutexes backed by Redis (atomic SET NX PX
// + Lua compare-and-delete) with an in-memory fallback for unit tests and local
// development without Redis.
package redislock

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// ErrLockNotAcquired is returned when a lock is already held by another worker.
var ErrLockNotAcquired = errors.New("redislock: lock not acquired")

// Locker acquires a short-lived distributed lock for a key and returns an unlock
// function.
type Locker interface {
	Acquire(ctx context.Context, key string, ttl time.Duration) (func(context.Context), error)
}

var releaseScript = redis.NewScript(`
if redis.call("get", KEYS[1]) == ARGV[1] then
	return redis.call("del", KEYS[1])
end
return 0
`)

// RedisLocker implements Locker using Redis SET NX PX + Lua compare-and-delete.
type RedisLocker struct {
	client *redis.Client
}

// NewRedisLocker wraps an existing go-redis client.
func NewRedisLocker(client *redis.Client) *RedisLocker {
	return &RedisLocker{client: client}
}

func (r *RedisLocker) Acquire(ctx context.Context, key string, ttl time.Duration) (func(context.Context), error) {
	if ttl <= 0 {
		ttl = 10 * time.Second
	}
	token := newToken()
	ok, err := r.client.SetNX(ctx, "lock:"+key, token, ttl).Result()
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrLockNotAcquired
	}
	return func(uctx context.Context) {
		_, _ = releaseScript.Run(uctx, r.client, []string{"lock:" + key}, token).Result()
	}, nil
}

// MemLocker is an in-process Locker for unit tests and dev mode without Redis.
type MemLocker struct {
	mu   sync.Mutex
	held map[string]bool
}

// NewMemLocker creates an in-memory Locker.
func NewMemLocker() *MemLocker {
	return &MemLocker{held: make(map[string]bool)}
}

func (m *MemLocker) Acquire(_ context.Context, key string, _ time.Duration) (func(context.Context), error) {
	m.mu.Lock()
	if m.held[key] {
		m.mu.Unlock()
		return nil, ErrLockNotAcquired
	}
	m.held[key] = true
	m.mu.Unlock()

	return func(context.Context) {
		m.mu.Lock()
		delete(m.held, key)
		m.mu.Unlock()
	}, nil
}

func newToken() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
