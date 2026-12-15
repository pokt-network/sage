package healthcheck

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/pokt-network/sage/internal/safego"
)

const (
	leaderKey     = "sage:leader:healthcheck"
	leaderTTL     = 30 * time.Second
	renewInterval = leaderTTL / 3
)

// LeaderElector uses Redis SET NX to elect a single leader among replicas.
// Without Redis the instance acts as leader (local-only mode), and so it does
// while a configured Redis errors (fallback), until an election can be held
// again.
type LeaderElector struct {
	redis    *redis.Client
	key      string
	id       string
	ttl      time.Duration
	logger   *slog.Logger
	isLeader atomic.Bool
	// fallback is set while Redis errors and this instance leads only
	// itself.
	fallback atomic.Bool
	cancel   context.CancelFunc
}

// NewLeaderElector creates a LeaderElector holding the lock named key. Pass nil
// for redisClient to run in local-only mode (always leader). An
// empty key means leaderKey, the literal every release before the Redis key
// prefix was configurable used.
//
// The key is what scopes the election. Two deployments sharing a Redis database
// and this key elect ONE leader between them, so a neighbour's pod can hold
// this fleet's leadership and probe on its behalf while every pod here sends
// nothing. Mainnet spent at least four hours in exactly that state on
// 2026-09-18.
func NewLeaderElector(redisClient *redis.Client, logger *slog.Logger, key string) *LeaderElector {
	return &LeaderElector{
		redis:  redisClient,
		key:    cmp.Or(key, leaderKey),
		id:     instanceID(),
		ttl:    leaderTTL,
		logger: logger,
	}
}

// Start launches the background election loop. The first acquire attempt
// happens immediately.
func (l *LeaderElector) Start(ctx context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	l.cancel = cancel

	// No Redis → always leader.
	if l.redis == nil {
		l.isLeader.Store(true)
		l.logger.Info("healthcheck leader: local-only mode, always leader")
		return
	}

	go func() {
		// First, so it runs last and contains a panic from the first acquire
		// below, which runs outside the per-tick safego.Run. Recovering here
		// stops the renew loop, which is a lost leadership and a logged,
		// counted panic; not recovering was an exited process.
		defer safego.Recover(l.logger, "healthcheck.leader")
		// Attempt immediately, then on every renewInterval tick.
		l.tryAcquire(ctx)
		ticker := time.NewTicker(renewInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				safego.Run(l.logger, "healthcheck.leader.renew", func() { l.tryAcquire(ctx) })
			case <-ctx.Done():
				return
			}
		}
	}()
}

// Stop releases the Redis lock and cancels the background loop.
func (l *LeaderElector) Stop() error {
	if l.cancel != nil {
		l.cancel()
	}
	if l.redis == nil || !l.isLeader.Load() || l.fallback.Load() {
		return nil
	}
	// Release only if we still hold the lock.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return l.release(ctx)
}

// ID is this instance's election identity, also used to tag what it
// publishes so it does not apply its own probe results twice.
func (l *LeaderElector) ID() string { return l.id }

// IsLeader returns true if this instance currently holds the leader lock.
func (l *LeaderElector) IsLeader() bool {
	return l.isLeader.Load()
}

// tryAcquire attempts to acquire or renew the leader lock. Bounded by one
// renew interval, so a Redis that hangs rather than refuses is a fallback by
// the next tick instead of a stalled election.
func (l *LeaderElector) tryAcquire(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, renewInterval)
	defer cancel()
	if l.isLeader.Load() {
		// Already leader: renew the TTL. Also when leading only itself after
		// a Redis error: the lock this instance held before the outage may
		// still be its own. Going straight to acquire then lost the SET NX to
		// its own key, and no replica probed until that key expired.
		ok, err := l.renew(ctx)
		if err != nil {
			l.fallBack(err)
			return
		}
		if ok {
			if l.fallback.Swap(false) {
				l.logger.Warn("healthcheck leader: Redis answers again; this instance still holds the lock")
			}
			return
		}
		if !l.fallback.Load() {
			// Another instance claimed the key.
			l.isLeader.Store(false)
			l.logger.Info("healthcheck leader: lost leadership")
			return
		}
	}

	// Not yet leader, or leading only itself while Redis was away: try to
	// acquire.
	ok, err := l.acquire(ctx)
	if err != nil {
		l.fallBack(err)
		return
	}
	if l.fallback.Swap(false) {
		l.logger.Warn("healthcheck leader: Redis answers again; leadership is by election")
	}
	l.isLeader.Store(ok)
	if ok {
		l.logger.Info("healthcheck leader: acquired leadership", "id", l.id)
	}
}

// fallBack makes this instance its own leader while Redis errors.
//
// Leadership used to lapse on a Redis error and nothing took it up: every
// replica stopped probing at once and stayed stopped until Redis came back,
// scores frozen and recovered suppliers left demoted. Probing for itself, as
// a replica without Redis always has, costs one probe per replica for the
// outage's length instead. A replica cut off from a Redis the others still
// reach probes alongside the elected leader for as long, which is the same
// cost.
func (l *LeaderElector) fallBack(err error) {
	if !l.fallback.Swap(true) {
		l.logger.Warn("healthcheck leader: Redis unreachable; probing for this instance until it answers", "error", err)
	}
	l.isLeader.Store(true)
}

// acquire runs SET key id NX EX ttl.
func (l *LeaderElector) acquire(ctx context.Context) (bool, error) {
	//nolint:staticcheck // SetNX is the intended atomic SET key id NX EX ttl; the go-redis deprecation is cosmetic and the semantics are exactly what leader election needs.
	ok, err := l.redis.SetNX(ctx, l.key, l.id, l.ttl).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return false, nil
		}
		return false, fmt.Errorf("leader acquire: %w", err)
	}
	return ok, nil
}

// renew extends the TTL only if we still hold the key (Lua CAS).
var renewScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("EXPIRE", KEYS[1], ARGV[2])
else
  return 0
end
`)

func (l *LeaderElector) renew(ctx context.Context) (bool, error) {
	ttlSec := int64(l.ttl.Seconds())
	res, err := renewScript.Run(ctx, l.redis, []string{l.key}, l.id, ttlSec).Int64()
	if err != nil && !errors.Is(err, redis.Nil) {
		return false, fmt.Errorf("leader renew: %w", err)
	}
	return res == 1, nil
}

// release removes the key if we still own it.
var releaseScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("DEL", KEYS[1])
else
  return 0
end
`)

func (l *LeaderElector) release(ctx context.Context) error {
	_, err := releaseScript.Run(ctx, l.redis, []string{l.key}, l.id).Int64()
	if err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("leader release: %w", err)
	}
	return nil
}

// instanceID generates a unique ID from hostname + random suffix.
func instanceID() string {
	host, _ := os.Hostname()
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return host + "-" + hex.EncodeToString(b)
}
