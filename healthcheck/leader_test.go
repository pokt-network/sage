package healthcheck

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestLeaderElector_LocalOnlyMode_AlwaysLeader(t *testing.T) {
	le := NewLeaderElector(nil, slog.Default(), "")
	le.Start(context.Background())

	if !le.IsLeader() {
		t.Error("expected IsLeader=true in local-only mode")
	}

	if err := le.Stop(); err != nil {
		t.Errorf("Stop returned error: %v", err)
	}
}

func TestLeaderElector_Stop_CancelsContext(t *testing.T) {
	le := NewLeaderElector(nil, slog.Default(), "")
	ctx, cancel := context.WithCancel(context.Background())
	le.Start(ctx)
	cancel()
	// Should not block.
	done := make(chan struct{})
	go func() {
		_ = le.Stop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Error("Stop did not return in time after context cancel")
	}
}

func TestLeaderElector_ID_IsUnique(t *testing.T) {
	id1 := instanceID()
	id2 := instanceID()
	// IDs should differ because of the random suffix.
	if id1 == id2 {
		t.Errorf("expected unique IDs, got %q twice", id1)
	}
}

func TestLeaderElector_IsLeader_Default(t *testing.T) {
	le := NewLeaderElector(nil, slog.Default(), "")
	// Before Start: not yet set.
	if le.IsLeader() {
		t.Error("expected IsLeader=false before Start")
	}
}

// A configured Redis that does not answer leaves no replica without a leader:
// each probes for itself until an election can be held again.
func TestLeaderElector_RedisDown_LeadsItself(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close() // nothing listens: every command is refused

	client := redis.NewClient(&redis.Options{Addr: addr, DialTimeout: 200 * time.Millisecond, MaxRetries: -1})
	defer client.Close()
	le := NewLeaderElector(client, slog.Default(), "")
	le.tryAcquire(context.Background())
	if !le.IsLeader() || !le.fallback.Load() {
		t.Fatalf("leader %v fallback %v with Redis down; want this instance leading itself", le.IsLeader(), le.fallback.Load())
	}
	le.tryAcquire(context.Background()) // still down: still its own leader
	if !le.IsLeader() {
		t.Fatal("leadership lapsed on the second failed attempt")
	}
	if err := le.Stop(); err != nil {
		t.Errorf("Stop tried to release a lock it never held: %v", err)
	}
}

// fakeLock answers the two commands the elector sends, SET NX and the renew
// script, from one in-memory holder, without a network.
type fakeLock struct {
	holder string
	down   bool
}

func (f *fakeLock) DialHook(next redis.DialHook) redis.DialHook { return next }
func (f *fakeLock) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (f *fakeLock) ProcessHook(redis.ProcessHook) redis.ProcessHook {
	return func(_ context.Context, cmd redis.Cmder) error {
		if f.down {
			err := errors.New("redis down")
			cmd.SetErr(err)
			return err
		}
		switch c := cmd.(type) {
		case *redis.BoolCmd: // SET key id EX ttl NX: refused on any held key, the caller's own included
			c.SetVal(f.holder == "")
			if f.holder == "" {
				f.holder = c.Args()[2].(string)
			}
		case *redis.Cmd: // EVALSHA sha 1 key id ttl
			c.SetVal(int64(0))
			if f.holder == c.Args()[4].(string) {
				c.SetVal(int64(1))
			}
		}
		return nil
	}
}

// The leader rides out a Redis blip shorter than its lock: when Redis answers
// again the lock is still its own, and it goes on leading. It used to try to
// take the lock afresh, lose to its own key, and stand down. Every other
// replica saw the key held too, so nobody probed until the key expired.
func TestLeaderElector_KeepsItsOwnLockAcrossARedisBlip(t *testing.T) {
	lock := &fakeLock{}
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1})
	defer client.Close()
	client.AddHook(lock)
	le := NewLeaderElector(client, slog.Default(), "")
	ctx := context.Background()

	le.tryAcquire(ctx)
	if !le.IsLeader() || lock.holder != le.ID() {
		t.Fatalf("leader %v, lock held by %q; want this instance elected", le.IsLeader(), lock.holder)
	}
	lock.down = true
	le.tryAcquire(ctx)
	if !le.IsLeader() || !le.fallback.Load() {
		t.Fatal("Redis down: want this instance leading itself")
	}

	lock.down = false
	le.tryAcquire(ctx)
	if !le.IsLeader() {
		t.Fatal("Redis back with this instance's lock still held: it stood down, and nobody leads")
	}
	if le.fallback.Load() {
		t.Error("still in fallback after a renew that worked")
	}

	// The other outcomes of the same moment: the lock went to a peer, or to
	// nobody.
	lock.down = true
	le.tryAcquire(ctx)
	lock.down, lock.holder = false, "a-peer"
	le.tryAcquire(ctx)
	if le.IsLeader() || le.fallback.Load() {
		t.Fatalf("a peer holds the lock: leader %v fallback %v, want neither", le.IsLeader(), le.fallback.Load())
	}
	lock.holder = ""
	le.tryAcquire(ctx)
	if !le.IsLeader() || lock.holder != le.ID() {
		t.Fatal("the lock is free: want it taken")
	}
}
