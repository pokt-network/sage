package reputation

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/pokt-network/sage/domain"
)

// A probe success cannot lift a key that traffic is failing: the key keeps
// the score traffic gave it until probeDefer has passed without traffic.
func TestService_ProbeSuccessDoesNotOutvoteRecentTraffic(t *testing.T) {
	svc := newTestService(t, ServiceConfig{})
	ctx := context.Background()
	ep := domain.EndpointAddr("pokt1a-https://a.example")
	t0 := time.Now()

	fail := NewSignal(SignalMajorError, "http_408", 0)
	fail.Timestamp = t0
	require.NoError(t, svc.RecordSignal(ctx, "sei", ep, domain.RPCTypeJSONRPC, fail))
	afterFail, _ := svc.GetScore(ctx, "sei", ep, domain.RPCTypeJSONRPC)
	require.Less(t, afterFail, 100.0)

	probe := NewSignal(SignalSuccess, "health_check", 0)
	probe.Probe = true
	probe.Timestamp = t0.Add(time.Minute)
	require.NoError(t, svc.RecordSignal(ctx, "sei", ep, domain.RPCTypeJSONRPC, probe))
	got, _ := svc.GetScore(ctx, "sei", ep, domain.RPCTypeJSONRPC)
	assert.Equal(t, afterFail, got, "a probe a minute after failing traffic moved the score")

	probe.Timestamp = t0.Add(probeDefer + time.Minute)
	require.NoError(t, svc.RecordSignal(ctx, "sei", ep, domain.RPCTypeJSONRPC, probe))
	got, _ = svc.GetScore(ctx, "sei", ep, domain.RPCTypeJSONRPC)
	assert.Greater(t, got, afterFail, "with no traffic for probeDefer, a probe is how the key recovers")
}

// A benched key (additive below MinThreshold) still climbs back on probes even
// with recent traffic: the collapse fallback's occasional pick must not trap
// it at 0. Probes lift it into probation; from there traffic decides.
func TestService_ProbesStillLiftABenchedKey(t *testing.T) {
	svc := newTestService(t, ServiceConfig{})
	ctx := context.Background()
	ep := domain.EndpointAddr("pokt1a-https://a.example")
	t0 := time.Now()
	for i := 0; i < 4; i++ { // 4 criticals floor the additive term
		fail := NewSignal(SignalCriticalError, "transport_connect_failed", 0)
		fail.Timestamp = t0
		require.NoError(t, svc.RecordSignal(ctx, "solana", ep, domain.RPCTypeJSONRPC, fail))
	}
	floored, _ := svc.GetScore(ctx, "solana", ep, domain.RPCTypeJSONRPC)
	require.Equal(t, 0.0, floored)

	probe := NewSignal(SignalSuccess, "health_check", 0)
	probe.Probe = true
	probe.Timestamp = t0.Add(time.Minute) // traffic is recent
	for i := 0; i < 5; i++ {
		require.NoError(t, svc.RecordSignal(ctx, "solana", ep, domain.RPCTypeJSONRPC, probe))
	}
	got, _ := svc.GetScore(ctx, "solana", ep, domain.RPCTypeJSONRPC)
	assert.GreaterOrEqual(t, got, svc.selector.cfg.Load().MinThreshold, "probes lift a benched key back into probation")
	assert.Less(t, got, svc.selector.cfg.Load().ProbationThreshold, "and no further while traffic is recent")
}

// The chronic penalty is measured from the pool's best rate when the relative
// term is on: the best key pays nothing, a worse one pays the difference.
func TestService_ChronicPenaltyIsRelativeToThePool(t *testing.T) {
	svc := newTestService(t, ServiceConfig{})
	ctx := context.Background()
	best := domain.EndpointAddr("pokt1a-https://a.example")
	worse := domain.EndpointAddr("pokt1b-https://b.example")
	for ep, rate := range map[domain.EndpointAddr]float64{best: 0.013, worse: 0.015} {
		key := svc.keyOf(ep, domain.RPCTypeJSONRPC)
		sh := svc.shard(key)
		sh.mu.Lock()
		if sh.cache["sei"] == nil {
			sh.cache["sei"] = map[string]State{}
		}
		sh.cache["sei"][key] = State{Score: 100, Rate: rate, Attempts: 5000, TrafficAttempts: 5000}
		sh.mu.Unlock()
	}
	rc := svc.scoring.Load().rate

	absolute, _ := svc.GetScore(ctx, "sei", worse, domain.RPCTypeJSONRPC)
	assert.InDelta(t, 100+rc.Penalty(0.015), absolute, 0.01, "no gate: the absolute penalty")

	svc.SetRelativeChronic(func(domain.ServiceID) bool { return true })
	svc.refreshBaselines()
	relative, _ := svc.GetScore(ctx, "sei", worse, domain.RPCTypeJSONRPC)
	assert.InDelta(t, 100+rc.Penalty(0.015)-rc.Penalty(0.013), relative, 0.01)
	top, _ := svc.GetScore(ctx, "sei", best, domain.RPCTypeJSONRPC)
	assert.Equal(t, 100.0, top, "the pool's best key pays nothing")

	svc.SetRelativeChronic(func(domain.ServiceID) bool { return false })
	svc.refreshBaselines()
	back, _ := svc.GetScore(ctx, "sei", worse, domain.RPCTypeJSONRPC)
	assert.InDelta(t, absolute, back, 0.01, "flag off: back to the absolute penalty")
}

// A key the session rotation moved on from keeps its score, and the cache
// never expires it. It must not go on being the pool's best rate: the keys
// still serving were charged against a host no request could be sent to, for
// as long as the process lived. Past the idle TTL it has no vote; back in a
// session, it votes again.
func TestService_ADepartedKeyDoesNotSetThePoolBaseline(t *testing.T) {
	svc := newTestService(t, ServiceConfig{})
	ctx := context.Background()
	gone := domain.EndpointAddr("pokt1c-https://gone.example")
	best := domain.EndpointAddr("pokt1a-https://a.example")
	worse := domain.EndpointAddr("pokt1b-https://b.example")
	set := func(ep domain.EndpointAddr, rate float64, at time.Time) {
		key := svc.keyOf(ep, domain.RPCTypeJSONRPC)
		sh := svc.shard(key)
		sh.mu.Lock()
		if sh.cache["sei"] == nil {
			sh.cache["sei"] = map[string]State{}
		}
		sh.cache["sei"][key] = State{Score: 100, Rate: rate, Attempts: 5000, TrafficAttempts: 5000, UpdatedAt: at.Unix()}
		sh.mu.Unlock()
	}
	set(gone, 0.001, time.Now().Add(-9*time.Hour))
	set(best, 0.013, time.Now())
	set(worse, 0.015, time.Now())
	rc := svc.scoring.Load().rate
	svc.SetRelativeChronic(func(domain.ServiceID) bool { return true })

	svc.refreshBaselines()
	top, _ := svc.GetScore(ctx, "sei", best, domain.RPCTypeJSONRPC)
	assert.Equal(t, 100.0, top, "the best key still serving pays nothing")
	second, _ := svc.GetScore(ctx, "sei", worse, domain.RPCTypeJSONRPC)
	assert.InDelta(t, 100+rc.Penalty(0.015)-rc.Penalty(0.013), second, 0.01, "and the next is measured from it, not from the key that left")

	set(gone, 0.001, time.Now())
	svc.refreshBaselines()
	top, _ = svc.GetScore(ctx, "sei", best, domain.RPCTypeJSONRPC)
	assert.InDelta(t, 100+rc.Penalty(0.013)-rc.Penalty(0.001), top, 0.01, "a key with a recent signal votes")
}
