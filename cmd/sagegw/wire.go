// Package main provides the SAGE gateway binary.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"

	"github.com/pokt-network/sage/autodrain"
	"github.com/pokt-network/sage/blocklist"
	"github.com/pokt-network/sage/circuitbreaker"
	"github.com/pokt-network/sage/config"
	"github.com/pokt-network/sage/cooldown"
	"github.com/pokt-network/sage/domain"
	"github.com/pokt-network/sage/drain"
	"github.com/pokt-network/sage/featureflag"
	"github.com/pokt-network/sage/healthcheck"
	"github.com/pokt-network/sage/internal/safego"

	"github.com/pokt-network/sage/methodblock"
	"github.com/pokt-network/sage/metrics"
	"github.com/pokt-network/sage/observe"
	"github.com/pokt-network/sage/override"
	"github.com/pokt-network/sage/protocol"
	"github.com/pokt-network/sage/protocol/mock"
	"github.com/pokt-network/sage/protocol/shannon"
	"github.com/pokt-network/sage/qos"
	"github.com/pokt-network/sage/qos/cosmos"
	"github.com/pokt-network/sage/qos/evm"
	"github.com/pokt-network/sage/qos/jsonheight"
	"github.com/pokt-network/sage/qos/noop"
	"github.com/pokt-network/sage/qos/solana"
	"github.com/pokt-network/sage/qos/tron"
	"github.com/pokt-network/sage/relay"
	"github.com/pokt-network/sage/relay/middleware"
	"github.com/pokt-network/sage/reputation"
	"github.com/pokt-network/sage/responsecache"
	"github.com/pokt-network/sage/router"
	"github.com/pokt-network/sage/traffic"
	"github.com/pokt-network/sage/tuning"
)

// relayBackend is the protocol surface needed by the middleware chain, the
// health check executor, and the router readiness handlers. Both the Shannon
// protocol and the mock backend satisfy it.
type relayBackend interface {
	protocol.Relayer
	protocol.EndpointProvider
	protocol.SessionManager
}

// App holds all components for lifecycle management.
type App struct {
	Router *router.Router
	// Admin is the runtime control plane. It is not mounted on Router — it has
	// no authentication, so it listens separately (config.AdminConfig) rather
	// than on whatever port relays arrive on. main serves it.
	Admin *router.AdminAPI
	// Protocol is the Shannon protocol when running against the real network;
	// nil in mock mode (WS relays are disabled in mock mode).
	Protocol *shannon.Protocol
	RepSvc   reputation.Service
	ObsQueue *observe.Queue
	// Config is the current config snapshot. Build stores the boot config here;
	// a reload (POST /admin/reload, not yet implemented) swaps it with
	// Config.Store, and every closure that resolves a per-service knob
	// (newRetryFn, newTimeoutFn) loads it fresh on each call so the next relay
	// after a reload sees the new value. A field read once at wire time and
	// captured in a closure cannot be made reloadable this way — see the
	// tuning package doc.
	Config atomic.Pointer[config.Config]
	// StartupNotes is what Build wants an operator to see once at boot that
	// is not a warning: the reputation warm-up summary. main reports them
	// through the startup reporter, which the configured log level cannot
	// silence — the canary runs at "error", and the INFO line saying whether
	// a pod booted warm or cold was the first thing an investigation needed
	// and the one thing the log did not have.
	StartupNotes []string
	// StartupWarnings is what Build found wrong with the config that was not
	// wrong enough to refuse: a flag name SAGE does not have, a health-check
	// rule that could not be built. main reports them through the startup
	// reporter, which the configured log level cannot silence.
	StartupWarnings []string
	// ConfigPath is the -config flag value main started with. Build does not
	// set it — it has no such flag, only a *config.Config — so main sets it
	// after Build returns. A reload re-reads from this path; empty means the
	// config came from GATEWAY_CONFIG as inline YAML, and there is nothing to
	// re-read (see reload.ErrNoConfigFile).
	ConfigPath string
	// reloadMu serialises Reload. Two reloads racing would interleave their
	// apply steps and both report success.
	reloadMu sync.Mutex
	// Flags, MethodBlocks and HealthExe are the runtime seams a reload writes
	// through. They are held here rather than captured in a closure for the
	// same reason Config is an atomic pointer: a seam nothing can reach is not
	// a seam.
	Flags        featureflag.FlagStore
	MethodBlocks *methodblock.Store
	// blockedDomains is the operator domain ban's swap point. Nil under the
	// mock backend, which hands out endpoints without consulting one — a
	// reload says so rather than reporting the section applied.
	blockedDomains blockedDomainSetter
	// wsConnections is the WebSocket relayer's connection cap. Nil under the
	// mock backend, which has no relayer.
	wsConnections wsConnectionLimiter
	// blocklist is the same manager, for the admin API's routes.
	blocklist *blocklist.Manager
	Leader    *healthcheck.LeaderElector
	HealthExe *healthcheck.Executor
	// CheckOverrides owns the configured health checks: the file's blocks
	// with the admin API's on top. A reload goes through it.
	CheckOverrides *healthcheck.CheckOverrides
	Redis          *redis.Client
	Metrics        *metrics.Recorder
	Logger         *slog.Logger
	// Overrides is the store the runtime seams persist through; see package
	// override. cmd/sagegw watches the log-level key on it.
	Overrides override.Store
	// overrideRaw is the uploaded config in force on this replica, if any.
	overrideMu  sync.Mutex
	overrideRaw string
}

// blocklistPollInterval is how often each replica re-reads the admin-set
// domain bans from Redis. Same order as the drain refresh: a ban set on one
// replica is in force everywhere within it.
const blocklistPollInterval = 5 * time.Second

// trafficSummaryLister adapts traffic.Sampler to metrics.TrafficSummaryLister
// so metrics does not import traffic (nor the reverse).
type trafficSummaryLister struct{ sampler *traffic.Sampler }

// PreviousWindow reports serviceID's previous (complete) request-sample
// window, translated into the metrics package's own return shape. The staleness
// rule that decides whether there is anything to report lives in the sampler,
// with the windows it is about.
func (l trafficSummaryLister) PreviousWindow(serviceID string) (distinctRatio, top1Share float64, ok bool) {
	return l.sampler.PreviousWindow(domain.ServiceID(serviceID))
}

// defaultHealthCheckInterval is how often the leader probes every backend when
// active_health_checks.interval is unset. The effective interval also sizes
// a booting follower's replay window (two intervals).
const defaultHealthCheckInterval = 30 * time.Second

// hydrateTimeout bounds the reputation warm-up read. It is one HGETALL against
// a hash the sweep keeps to an hour of live keys, so it answers in
// milliseconds; the timeout exists so an unreachable Redis costs a slow start
// rather than a start that never finishes. Exceeding it is not fatal — the pod
// runs cold.
const hydrateTimeout = 10 * time.Second

// sessionPrefetchTimeout bounds the startup session warm-up. At the default
// pace (20 fetches a second) seventy-odd services finish in under four
// seconds; this is the ceiling for a slow or unhappy full node, chosen to stay
// well inside a Kubernetes startup probe budget. Running out is not an error —
// whatever was warmed stays warmed and the rest is fetched on the request path
// exactly as it was before.
const sessionPrefetchTimeout = 30 * time.Second

// sessionPrefetcher is the optional half of the protocol backend that can warm
// its session cache before taking traffic. The mock backend has no sessions
// and does not implement it.
type sessionPrefetcher interface {
	PrefetchSessions(ctx context.Context) shannon.PrefetchResult
}

// serviceIDsFrom lists every configured service ID. It bounds the service_id
// metric label — see metrics.NewRecorder.
func serviceIDsFrom(cfg *config.Config) []domain.ServiceID {
	services := cfg.Gateway.AllServices()
	ids := make([]domain.ServiceID, 0, len(services))
	for _, svc := range services {
		ids = append(ids, domain.ServiceID(svc.ID))
	}
	return ids
}

// debugReferencesFrom collects each service's debug_reference_url and
// debug_reference_ws_url, the probe's "reference" target.
func debugReferencesFrom(cfg *config.Config) (httpRefs, wsRefs map[domain.ServiceID]string) {
	httpRefs, wsRefs = map[domain.ServiceID]string{}, map[domain.ServiceID]string{}
	for _, svc := range cfg.Gateway.AllServices() {
		if svc.DebugReferenceURL != "" {
			httpRefs[domain.ServiceID(svc.ID)] = svc.DebugReferenceURL
		}
		if svc.DebugReferenceWSURL != "" {
			wsRefs[domain.ServiceID(svc.ID)] = svc.DebugReferenceWSURL
		}
	}
	return httpRefs, wsRefs
}

// serviceRPCTypesFrom maps each configured service to the RPC types it
// declares.
func serviceRPCTypesFrom(cfg *config.Config) map[domain.ServiceID][]domain.RPCType {
	out := make(map[domain.ServiceID][]domain.RPCType)
	for _, svc := range cfg.Gateway.AllServices() {
		for _, t := range svc.RPCTypes {
			out[domain.ServiceID(svc.ID)] = append(out[domain.ServiceID(svc.ID)], domain.RPCType(t))
		}
	}
	return out
}

// webSocketServiceIDs lists the services that declare websocket.
func webSocketServiceIDs(cfg *config.Config) []domain.ServiceID {
	var ids []domain.ServiceID
	for _, svc := range cfg.Gateway.AllServices() {
		if slices.Contains(svc.RPCTypes, string(domain.RPCTypeWebSocket)) {
			ids = append(ids, domain.ServiceID(svc.ID))
		}
	}
	return ids
}

// Build constructs the full SAGE application from configuration.
func Build(ctx context.Context, cfg *config.Config, logger *slog.Logger) (*App, error) {
	// Everything a config can be wrong about that this package can check,
	// before any of it is acted on. The same function guards a reload, so a
	// file the runtime accepts is a file the binary would boot with.
	if err := validateConfig(cfg); err != nil {
		return nil, err
	}

	app := &App{Logger: logger}
	app.Config.Store(cfg)

	// 1. Redis (optional)
	//
	// A Redis that does not answer at boot is kept, not dropped: the client
	// reconnects on its own, and everything built on it already runs on its
	// local state while Redis errors (flags on their defaults, reputation in
	// memory, each pod its own health-check leader) and shares again once it
	// answers. Dropping it left the pod local-only until its next restart, so
	// a Redis failover that overlapped a roll split the fleet: pods that
	// booted during it never saw another flag or drain.
	var redisClient *redis.Client
	if cfg.Redis.Enabled() {
		redisClient = newRedisClient(cfg, cfg.Redis.DB, cfg.Redis.PoolSize)
		pingCtx, cancelPing := context.WithTimeout(ctx, redisStartupPing)
		err := redisClient.Ping(pingCtx).Err()
		cancelPing()
		if err != nil {
			logger.Warn("Redis not answering at startup; running on local state until it does", "redis", redisTarget(cfg), "error", err)
		} else {
			logger.Info("Redis connected", "redis", redisTarget(cfg))
		}
		app.Redis = redisClient
	}

	// 2. Feature flags. cfg.FeatureFlags is the overrides an operator set; both
	// stores fall back to featureflag.DefaultFlags for anything absent, so the
	// map is passed through as-is. Config carries flags as an open map, so a
	// misspelled or PATH-only flag name would otherwise be accepted silently —
	// warn on each here, the way main warns on cfg.Ignored.
	for name := range cfg.FeatureFlags {
		if !featureflag.IsKnownFlag(name) {
			app.StartupWarnings = append(app.StartupWarnings,
				fmt.Sprintf("feature_flags.%s: SAGE has no such flag, and setting it has no effect", name))
		}
	}
	var flags featureflag.FlagStore
	flags = featureflag.NewMemoryStore(cfg.FeatureFlags)
	if redisClient != nil {
		rs := featureflag.NewRedisStore(redisClient, cfg.Redis.Key("flags:"), cfg.FeatureFlags)
		// Poll the flag keys into a snapshot so the relay path never waits
		// on Redis; changes from any replica land within one cache TTL.
		rs.Start(ctx)
		flags = rs
	}
	app.Flags = flags

	// Operator overrides that must outlive the process and reach every
	// replica: log level, external block sources, tuning, an uploaded
	// config. Redis when there is one, else this process only, and every
	// admin route that writes here says which.
	var overrides override.Store = override.NewMemoryStore()
	if redisClient != nil {
		overrides = override.NewRedisStore(redisClient, cfg.Redis.Key("overrides:"))
	}
	app.Overrides = overrides

	// 3. Reputation
	timeline := reputation.NewTimeline(100)
	var repStorage reputation.Storage = reputation.NewMemoryStorage()
	if redisClient != nil {
		repStorage = reputation.NewRedisStorage(redisClient, cfg.Redis.Key("reputation:"))
	}
	initialScore := 100.0
	if cfg.Gateway.Reputation.InitialScore > 0 {
		initialScore = float64(cfg.Gateway.Reputation.InitialScore)
	}
	// key_granularity is checked in validateConfig, above: a misspelled value
	// must not fall through to the default, because it silently changes what
	// scores attach to.
	// Write-behind goes to Redis from the leader only: several replicas each
	// writing their own view of a key was last-writer-wins, nobody's view.
	// The elector is built below; the closure reads it once it exists.
	var leader *healthcheck.LeaderElector
	repStorage = reputation.NewLeaderOnlyStorage(repStorage, func() bool {
		return leader == nil || leader.IsLeader()
	})
	repSvc := reputation.NewService(repStorage, timeline, reputation.ServiceConfig{
		InitialScore:   initialScore,
		KeyGranularity: cfg.Gateway.Reputation.KeyGranularity,
		Impacts:        cfg.Gateway.Reputation.Impacts(),
		Rate:           cfg.Gateway.Reputation.RateConfig(),
		Selector:       cfg.Gateway.Reputation.SelectorConfig(),
	})
	// This pod's name in the notification counts the fleet shares, so a
	// party's WebSocket repeat share is priced on every pod's connections.
	if host, err := os.Hostname(); err == nil {
		repSvc.SetInstanceID(host)
	}
	repSvc.Start()
	app.RepSvc = repSvc

	// 4. Protocol backend: Shannon (default) or mock (benchmarks/testing).
	var proto relayBackend
	if cfg.Protocol.Type == config.ProtocolTypeMock {
		serviceIDs := make([]domain.ServiceID, 0, len(cfg.Gateway.AllServices()))
		for _, svc := range cfg.Gateway.AllServices() {
			serviceIDs = append(serviceIDs, domain.ServiceID(svc.ID))
		}
		proto = mock.New(
			serviceIDs,
			cfg.Protocol.Mock.EndpointCount,
			cfg.Protocol.Mock.Latency,
			cfg.Protocol.Mock.ResponseBody,
			logger,
		).WithFailureRates(cfg.Protocol.Mock.FailureRates)
	} else {
		shannonProto, err := shannon.New(*cfg, logger)
		if err != nil {
			return nil, err
		}
		shannonProto.StartBlockPoller(ctx)
		app.Protocol = shannonProto
		proto = shannonProto
		// The protocol half of /ready. Its failure was a WARN, which the log
		// level a fleet runs at drops, so a pod held out of rotation by an
		// unreachable full node looked identical to one held by anything else.
		prometheus.MustRegister(metrics.NewSessionLayerGauges(
			shannonProto.SessionLayerReady, shannonProto.LatestBlockHeight)...)
		// Per-URL reputation keys name the host a face is dialed from, so
		// an operator staking one host per type is scored per face (see
		// protocol.URLResolver). Installed before the server listens.
		repSvc.SetURLResolver(shannonProto.ReputationURLFor)
		// rpc_type_fallbacks also covers stakes reputation has ranked out.
		shannonProto.SetRuledOut(repSvc.RuledOut)

		// The domain ban's swap point is the blocklist manager, not the
		// protocol: it owns the union of the config list and the admin-set
		// bans, so a reload (which rewrites the config half) and an admin
		// PUT (the other half) never overwrite each other. Redis when
		// available so a ban reaches every replica and outlives a restart;
		// memory otherwise, and the admin API says which.
		var backend blocklist.Backend = blocklist.NewMemoryBackend()
		var blOpts []blocklist.Option
		if redisClient != nil {
			backend = blocklist.NewRedisBackend(redisClient, cfg.Redis.Key("blocked_domains"))
			blOpts = append(blOpts, blocklist.WithPollInterval(blocklistPollInterval))
		}
		blocked := blocklist.New(shannonProto, backend, cfg.Gateway.BlockedDomains, blOpts...)
		if err := blocked.Start(ctx); err != nil {
			// The config half is already compiled into the protocol; what
			// failed is reading the admin half back. Not fatal: bans set
			// while Redis is away land locally and the poll catches up.
			logger.Warn("blocked domains: reading admin-set bans from redis failed, starting with the config list", "error", err)
		}
		app.blockedDomains = blocked
		app.blocklist = blocked
		prometheus.MustRegister(metrics.NewBlockedDomainsGauge(blocked.Len))
	}

	// 5. QoS registry
	qosReg := qos.NewRegistry()
	for _, svc := range cfg.Gateway.AllServices() {
		// The plugin configs are built by the same helpers validateConfig used
		// to check them, so what was validated is what gets constructed.
		var plugin qos.Plugin
		// Every line a plugin logs names its service: "endpoint selection
		// degraded" ran 30–300 lines per five minutes on the canary with no
		// way to tell which service was degraded.
		pluginLogger := logger.With("service_id", svc.ID)
		serviceID := domain.ServiceID(svc.ID)
		stateCanary := func() bool {
			return flags.IsEnabled(context.Background(), featureflag.FlagStateCanary, serviceID)
		}
		switch domain.ServiceType(svc.Type) {
		case domain.ServiceTypeEVM:
			evmCfg := evmConfigFor(svc)
			evmCfg.StateCanary = stateCanary
			plugin = evm.NewPlugin(pluginLogger, evmCfg)
		case domain.ServiceTypeCosmos:
			cosmosCfg := cosmosConfigFor(svc)
			cosmosCfg.EVMHeight = func() bool {
				return flags.IsEnabled(context.Background(), featureflag.FlagCosmosEVMHeight, serviceID)
			}
			cosmosCfg.StateCanary = stateCanary
			plugin = cosmos.NewPlugin(pluginLogger, cosmosCfg)
		case domain.ServiceTypeSolana:
			plugin = solana.NewPlugin(pluginLogger, svc.SyncAllowance)
		case domain.ServiceTypeTron:
			// TRON's JSON-RPC surface is Ethereum's, so it takes the EVM
			// config unchanged; the plugin adds the REST framing EVM refuses.
			plugin = tron.NewPlugin(pluginLogger, evmConfigFor(svc))
		default:
			// A chain declared in qos/jsonheight needs only a probe and a
			// path; anything else falls to the passthrough, which tracks
			// nothing and says so at startup (config.QoSCoverageFor).
			if chain, ok := jsonheight.ByServiceType(domain.ServiceType(svc.Type)); ok {
				jp := jsonheight.NewPlugin(pluginLogger, chain, svc.SyncAllowance)
				jp.SetStateCanary(stateCanary)
				plugin = jp
			} else {
				plugin = noop.NewPlugin()
			}
		}
		_ = qosReg.Register(domain.ServiceID(svc.ID), plugin)
	}
	logger.Info("QoS plugins registered", "count", qosReg.Count())

	// The chain view — perceived height, how far apart the pool is, and how
	// long since anything confirmed it. Derived at scrape time from the
	// consensus window, which ages on its own, so a service that stops
	// reporting stops being exported rather than freezing at its last value.
	// See metrics.ChainViewCollector for why none of this existed before.
	prometheus.MustRegister(metrics.NewChainViewCollector(qosReg, serviceIDsFrom(cfg)))

	// 6. Circuit breaker
	cb := circuitbreaker.New(circuitbreaker.WithRedis(redisClient), circuitbreaker.WithLogger(logger),
		circuitbreaker.WithKeyPrefix(cfg.Redis.Key("circuit:")))

	// Circuit-breaker state is derived at scrape time rather than pushed: breaks
	// expire lazily, so there is no event a gauge could hang off. See
	// metrics.PresenceCollector.
	prometheus.MustRegister(metrics.NewBreakerCollector(serviceIDsFrom(cfg), func(serviceID string, yield func(...string)) {
		for _, d := range cb.BrokenDomains(serviceID) {
			yield(d)
		}
	}))

	// Reputation scores are likewise derived at scrape time rather than pushed.
	// A pushed gauge keyed on an endpoint identity never evicts, so every
	// supplier registration that has ever been scored would keep costing heap
	// and scrape bytes until restart. See metrics.ScoreCollector.
	prometheus.MustRegister(metrics.NewScoreCollector(repSvc, serviceIDsFrom(cfg), 100))
	// The timeline is bounded by design; this is the gauge that proves it.
	prometheus.MustRegister(metrics.NewTimelineKeysGauge(timeline.Len))
	prometheus.MustRegister(metrics.NewOperatorStatsGauge(repSvc.OperatorStatsLen))
	prometheus.MustRegister(metrics.NewTrustCollector(func(yield func(party string, staleServices, refusalServices int, penalty float64, peer bool)) {
		for _, t := range repSvc.PartyTrusts() {
			yield(t.Party, t.StaleServices, t.RefusalServices, t.Penalty, t.Peer())
		}
	}))
	prometheus.MustRegister(metrics.NewPolicyPenaltyCollector(func(yield func(party, reason string, penalty float64)) {
		for _, p := range repSvc.PartyPolicies() {
			yield(p.Party, p.Reason, p.Penalty)
		}
	}))
	prometheus.MustRegister(metrics.NewStaleShareCollector(func(yield func(domain.ServiceID, string, float64, float64, bool)) {
		for _, p := range repSvc.PartyStaleShares() {
			yield(p.ServiceID, p.Party, p.Share, p.Penalty, p.Peer())
		}
	}))
	prometheus.MustRegister(metrics.NewThrottleShareCollector(func(yield func(domain.ServiceID, string, float64, float64)) {
		for _, p := range repSvc.PartyThrottleShares() {
			yield(p.ServiceID, p.Party, p.Share, p.Penalty)
		}
	}))
	prometheus.MustRegister(metrics.NewClassShareCollector(func(yield func(domain.ServiceID, string, string, float64, float64)) {
		for class, shares := range repSvc.PartyClassShares() {
			for _, p := range shares {
				yield(p.ServiceID, p.Party, class, p.Share, p.Penalty)
			}
		}
	}))
	prometheus.MustRegister(metrics.NewSeedCollector(func(yield func(domain.ServiceID, string, string, float64)) {
		for _, p := range repSvc.PartySeeds() {
			yield(p.ServiceID, p.Party, p.RPCType, p.Score)
		}
	}))
	prometheus.MustRegister(metrics.NewDuplicateShareCollector(func(yield func(domain.ServiceID, string, float64, float64)) {
		for _, p := range repSvc.PartyDuplicateShares() {
			yield(p.ServiceID, p.Party, p.Share, p.Penalty)
		}
	}))
	// What each service's current session holds, per operator: the
	// registration count PATH's dashboard shows, and the mean score over it.
	if app.Protocol != nil {
		// The threshold is read from the live config: a reload retunes the
		// selector, and "low" must follow it.
		prometheus.MustRegister(metrics.NewSessionCollector(app.Protocol, repSvc, serviceRPCTypesFrom(cfg),
			func() float64 { return app.Config.Load().Gateway.Reputation.SelectorConfig().Tier1Threshold }))
	}

	// 6b. Method blocks: per-host, per-method memory consulted at selection.
	// Local memory only — see the methodblock package doc.
	blocks := methodblock.New(
		methodblock.WithTTL(cfg.Gateway.MethodBlocks.EffectiveTTL()),
		methodblock.WithClientTTL(cfg.Gateway.MethodBlocks.EffectiveClientTTL()),
		methodblock.WithEscalation(cfg.Gateway.MethodBlocks.EffectiveEscalation()),
		methodblock.WithLogger(logger),
	)
	blocks.StartSweep(ctx)
	app.MethodBlocks = blocks
	prometheus.MustRegister(metrics.NewMethodBlockCollector(serviceIDsFrom(cfg), func(serviceID string, yield func(...string)) {
		for _, b := range blocks.Active(serviceID) {
			yield(b.Host, b.Method)
		}
	}))

	// 6c. Request-shape sampler: per-service traffic diversity, sampled and
	// windowed — see package traffic. Local memory only, like method blocks.
	sampler := traffic.New()
	prometheus.MustRegister(metrics.NewTrafficCollector(trafficSummaryLister{sampler}, serviceIDsFrom(cfg)))

	// 6d. Operator drain store: shared through Redis when available, else
	// process-local memory — see package drain.
	//
	// Only built when there is a Shannon protocol to enforce it. The mock
	// backend hands out endpoints without consulting a drain store, so a store
	// wired there would take the request, store the entry and answer
	// `applied: true` for a drain that benches nothing — the admin API
	// reporting a bench that is not happening. With no store, the drain routes
	// answer 503 and say so.
	var drainStore drain.Store
	if app.Protocol != nil {
		if redisClient != nil {
			redisDrains := drain.NewRedisStore(redisClient, drain.WithLogger(logger),
				drain.WithHashKey(cfg.Redis.Key("drain")))
			redisDrains.Start(ctx)
			drainStore = redisDrains
			// Following a peer's probe stream means following its auto drains:
			// the peer sees the traffic and runs the engine, this instance
			// does not (docs/auto-drain.md §10). Read-only, auto: entries only.
			if peer := cfg.Gateway.HealthChecks.PeerProbeStream; peer.Enabled {
				peerDrains := drain.NewRedisStore(peerRedisClient(cfg, peer.DB),
					drain.FollowPeer(autodrain.ReasonPrefix), drain.WithLogger(logger))
				peerDrains.Start(ctx)
				drainStore = drain.Merge(redisDrains, peerDrains)
			}
		} else {
			drainStore = drain.NewMemoryStore()
		}
		app.Protocol.SetDrains(drainStore)
		prometheus.MustRegister(metrics.NewDrainCollector(serviceIDsFrom(cfg), func(serviceID string, yield func(...string)) {
			for _, e := range drainStore.Active(context.Background(), domain.ServiceID(serviceID)) {
				yield(e.Operator, string(e.RPCType))
			}
		}))
	}

	// A recovered panic is contained, not harmless — surface it as a metric so
	// it can be alerted on rather than only appearing in logs.
	prometheus.MustRegister(metrics.NewPanicCollector())

	// 7. Observation pipeline
	obsHandler := observe.NewDefaultHandler(qosReg, logger)
	obsQueue := observe.NewQueue(cfg.Gateway.ObservationPipeline, obsHandler, logger)
	obsQueue.Start(ctx)
	app.ObsQueue = obsQueue

	// 8. Response cache
	respCache := responsecache.NewCache(10000)

	// 9. Metrics recorder
	recorder := metrics.NewRecorder(serviceIDsFrom(cfg))
	app.Metrics = recorder
	// Reputation write-behind losses were silent: a full queue dropped a
	// write with nothing to count it.
	repSvc.SetWriteDropHook(recorder.RecordReputationWriteDropped)
	prometheus.MustRegister(metrics.NewReputationWriteQueueDepth(repSvc.WriteQueueDepth))

	// Auto-drain engine (docs/auto-drain.md). Needs a drain store, so not on
	// the mock protocol. Not on an instance that follows a peer's probe
	// stream either: that instance takes its drains from the peer, which sees
	// the traffic, and runs its own engine only once it stops following.
	var autoDrain *autodrain.Engine
	var autoDrainEvents autodrain.EventLog
	var metricsOpts []middleware.MetricsOption
	if following := cfg.Gateway.HealthChecks.PeerProbeStream.Enabled && redisClient != nil; drainStore != nil && !following {
		autoDrainEvents = &autodrain.MemoryLog{}
		if redisClient != nil {
			autoDrainEvents = autodrain.RedisLog{Client: redisClient, Stream: cfg.Redis.Key("auto_drain:events")}
		}
		autoDrain = autodrain.New(autodrain.Deps{
			Drains:    drainStore,
			Endpoints: proto,
			Vouch:     repSvc,
			Flags:     flags,
			Events:    autoDrainEvents,
			Recorder:  recorder,
			Rates:     repSvc,
			IsLeader:  func() bool { return leader == nil || leader.IsLeader() },
			MaxDrain:  cfg.Admin.EffectiveMaxDrain(),
			Logger:    logger,
		})
		// The engine gates on what callers saw, which only the client-facing
		// status says: retry and hedge mean an operator can answer nothing
		// while the service serves every request.
		recorder.SetClientRequestHook(autoDrain.OnClientResult)
		// And on every attempt, a batch item included, with its attribution
		// and method: reputation scores a batch once per endpoint, and an
		// error the heuristic passes as the chain's answer is a success to it,
		// so only this feed shows what each operator answered, and to what.
		metricsOpts = append(metricsOpts, middleware.WithAttemptHook(autoDrain.OnAttempt))
	}

	// The breaker's failure-rate gate keys on hostname; every relay counter
	// keys on service. Exposing the gate's own inputs is the only way to tell
	// one bad host behind an operator from an operator that is bad everywhere.
	cb.SetOutcomeHook(func(serviceID, brokenDomain, outcome string) {
		recorder.RecordCircuitBreakerOutcome(domain.ServiceID(serviceID), brokenDomain, outcome)
	})

	// Supplier blacklists and relay miner errors are recorded by the protocol
	// itself: both are decided inside response validation, below the middleware
	// chain that carries the recorder. Session fetches likewise happen in the
	// session manager, which no relay context reaches.
	if app.Protocol != nil {
		app.Protocol.SetMetrics(recorder)
		app.Protocol.SetSessionMetrics(recorder)
	}

	// The reputation pool-collapse guard serves a below-threshold endpoint when
	// no endpoint clears the floor. That keeps the service up, which is the
	// point — but it must not be silent, or a pool that has degraded to
	// "everything is bad" looks identical to a healthy one.
	repSvc.SetCollapseHook(func(serviceID domain.ServiceID, rpcType domain.RPCType, served domain.EndpointAddrList) {
		recorder.RecordDegraded(serviceID, "reputation_pool_collapse")
		if autoDrain != nil {
			autoDrain.OnCollapse(serviceID, rpcType, served)
		}
	})

	// Count what actually reached reputation. The gap between relays served and
	// signals recorded is the thing scoring gets wrong quietly — an endpoint
	// with 40000 attempts, all of them probes, scores like a well-tested one.
	repSvc.SetSignalHook(func(serviceID domain.ServiceID, rpcType domain.RPCType, endpoint domain.EndpointAddr, sig reputation.Signal) {
		recorder.RecordReputationAttempt(serviceID, string(rpcType), string(sig.Type), sig.Probe)
		if sig.Type != reputation.SignalSuccess {
			recorder.RecordOperatorFailure(serviceID, endpoint.Operator(), string(rpcType), sig.Reason)
		}
		if autoDrain != nil {
			autoDrain.OnSignal(serviceID, rpcType, endpoint, sig.Type, sig.Probe)
		}
	})

	// Latency tie-break inside the winning tier: ask faster hosts more often
	// among equals. Gated per relay like the cap; scores stay latency-blind.
	repSvc.SetLatencyTieBreak(func(ctx context.Context, serviceID domain.ServiceID) bool {
		return flags.IsEnabled(ctx, featureflag.FlagLatencyTieBreak, serviceID)
	})

	// Pool-relative chronic penalty, read on each 30s baseline refresh.
	repSvc.SetRelativeChronic(func(serviceID domain.ServiceID) bool {
		return flags.IsEnabled(context.Background(), featureflag.FlagRelativeChronic, serviceID)
	})

	// Per-operator chronic rate, read on the same refresh. The rates are
	// computed either way — the auto-drain engine reads them — and the flag
	// decides only whether scoring charges them.
	repSvc.SetOperatorChronic(func(serviceID domain.ServiceID) bool {
		return flags.IsEnabled(context.Background(), featureflag.FlagOperatorChronic, serviceID)
	})

	// Stale-share penalty, read on the same refresh. The shares are measured
	// either way (the Heuristic middleware's head-lag hook feeds them).
	repSvc.SetStaleShare(func(serviceID domain.ServiceID) bool {
		return flags.IsEnabled(context.Background(), featureflag.FlagStaleShare, serviceID)
	})

	// Trust penalty, read on the same refresh. The evidence is tallied either
	// way (reputation/trust.go).
	repSvc.SetTrustPenalty(func(serviceID domain.ServiceID) bool {
		return flags.IsEnabled(context.Background(), featureflag.FlagTrustPenalty, serviceID)
	})
	// Policy penalties, set by hand through the admin API (reputation/policy.go).
	repSvc.SetPolicyPenaltyGate(func(serviceID domain.ServiceID) bool {
		return flags.IsEnabled(context.Background(), featureflag.FlagPolicyPenalty, serviceID)
	})
	// Whether those party penalties also reach websocket keys, on the same
	// refresh.
	partyWS := func(serviceID domain.ServiceID) bool {
		return flags.IsEnabled(context.Background(), featureflag.FlagPartyPenaltiesWebsocket, serviceID)
	}
	repSvc.SetPartyPenaltiesWebsocket(partyWS)
	// Where a key with no history starts, on the same refresh.
	repSvc.SetSeedFromOperator(func(serviceID domain.ServiceID) bool {
		return flags.IsEnabled(context.Background(), featureflag.FlagSeedFromOperator, serviceID)
	})
	prometheus.MustRegister(metrics.NewPartyPenaltiesWebsocketCollector(serviceIDsFrom(cfg), partyWS))

	// A peer instance's priced parties, as a floor under this one's
	// (reputation/peerparties.go). Read under the peer's default key name, as
	// its probe stream and drains are.
	if peer := cfg.Gateway.HealthChecks.PeerProbeStream; peer.Enabled && peer.Parties && redisClient != nil {
		peerRep := reputation.NewRedisStorage(peerRedisClient(cfg, peer.DB), config.DefaultRedisKeyPrefix+"reputation:")
		repSvc.SetPeerParties(peerRep.GetPartyPenalties)
		app.StartupNotes = append(app.StartupNotes, fmt.Sprintf(
			"reputation: borrowing the priced parties of the peer instance in Redis db %d as a floor (peer_probe_stream.parties)", peer.DB))
	}

	// When a drain ends, its endpoints restart at the bottom of probation
	// rather than on the score the drain froze (reputation.RebaseAfterDrain).
	if drainStore != nil && app.Protocol != nil {
		drain.WatchEnds(ctx, logger, drainStore, serviceIDsFrom(cfg), 15*time.Second, func(e drain.Entry) {
			types := []domain.RPCType{e.RPCType}
			if e.RPCType == "" {
				types = []domain.RPCType{domain.RPCTypeJSONRPC, domain.RPCTypeREST, domain.RPCTypeCometBFT, domain.RPCTypeWebSocket, domain.RPCTypeGRPC}
			}
			for _, rt := range types {
				eps, err := app.Protocol.RegisteredEndpoints(ctx, e.ServiceID, rt)
				if err != nil {
					continue
				}
				var matched domain.EndpointAddrList
				for _, ep := range eps {
					if strings.EqualFold(ep.Operator(), e.Operator) {
						matched = append(matched, ep)
					}
				}
				if n := repSvc.RebaseAfterDrain(e.ServiceID, matched, rt); n > 0 {
					logger.Info("drain ended: its endpoints restart at the bottom of probation",
						"service_id", e.ServiceID, "operator", e.Operator, "rpc_type", rt, "keys", n)
				}
			}
		})
	}

	// Per-operator concentration cap. Gated per relay so an operator can turn
	// it off at runtime — globally or for one service — without a deploy.
	repSvc.SetOperatorCap(
		reputation.OperatorCapConfig{
			MaxShare:            cfg.Gateway.Reputation.MaxOperatorShare,
			TwoOperatorMaxShare: cfg.Gateway.Reputation.MaxOperatorShareTwoOperators,
			DisplacementCeiling: cfg.Gateway.Reputation.OperatorDisplacementCeiling,
		},
		func(ctx context.Context, serviceID domain.ServiceID) bool {
			return flags.IsEnabled(ctx, featureflag.FlagOperatorAwareSelection, serviceID)
		},
	)

	// 10. Per-service config functions.
	//
	// Each reads the config value and then lets the tuning store override it,
	// which is what makes a knob changeable without a restart: the middlewares
	// call these per request, so the next relay picks up whatever the admin API
	// last stored. A knob that is NOT read through a closure like this cannot be
	// made runtime-changeable by registering it — see the tuning package doc.
	tuningStore := tuning.NewStore(tuning.WithPersistence(overrides, logger))
	// What the config file says, so GET /admin/tuning/{knob} can answer "what
	// is in force" rather than only "what has been overridden". Display only —
	// every reader still passes its own base when resolving.
	registerTuningBases(tuningStore, cfg)
	// A party's throttle share, priced on the reputation refresh with the
	// knobs above (reputation/throttleshare.go).
	repSvc.SetThrottleShare(func(serviceID domain.ServiceID) bool {
		return flags.IsEnabled(context.Background(), featureflag.FlagThrottleShare, serviceID)
	}, func(serviceID domain.ServiceID) (float64, float64) {
		return tuningStore.Float(tuning.KnobThrottleShareFloor, serviceID, reputation.DefaultThrottleShareFloor),
			tuningStore.Float(tuning.KnobThrottleShareFull, serviceID, reputation.DefaultThrottleShareFull)
	})
	// The auto-drain pool-wide guard's ratio (autodrain/engine.go).
	if autoDrain != nil {
		autoDrain.SetPeerRatio(func(serviceID domain.ServiceID) float64 {
			return tuningStore.Float(tuning.KnobAutoDrainPeerRatio, serviceID, autodrain.DefaultPeerRatio)
		})
	}
	// A party's failure share per method class, priced the same way
	// (reputation/classshare.go).
	repSvc.SetClassShare(func(serviceID domain.ServiceID) bool {
		return flags.IsEnabled(context.Background(), featureflag.FlagClassShare, serviceID)
	}, func(serviceID domain.ServiceID) (float64, float64) {
		return tuningStore.Float(tuning.KnobClassShareFloor, serviceID, reputation.DefaultClassShareFloor),
			tuningStore.Float(tuning.KnobClassShareFull, serviceID, reputation.DefaultClassShareFull)
	})
	// Readers that keep their own state re-pull on every change (a local
	// PUT, or a reload from the persistence store). Registered before Start
	// so the first reload from the store reaches them too.
	syncBases := make(map[domain.ServiceID]uint64)
	for _, svc := range cfg.Gateway.AllServices() {
		if tuner, ok := qosReg.Get(domain.ServiceID(svc.ID)).(qos.SyncAllowanceTuner); ok {
			syncBases[domain.ServiceID(svc.ID)] = tuner.SyncAllowance()
			// What the admin read shows as this service's config value.
			tuningStore.SetServiceBase(tuning.KnobSyncAllowance, domain.ServiceID(svc.ID), strconv.FormatUint(tuner.SyncAllowance(), 10))
		}
	}
	// Which height tier each selection settled on, per service: the tier was
	// a WARN log line only, and production runs at level error.
	for _, svc := range cfg.Gateway.AllServices() {
		id := domain.ServiceID(svc.ID)
		if reporter, ok := qosReg.Get(id).(qos.SelectionTierReporter); ok {
			reporter.SetSelectionTierRecorder(func(tier int) { recorder.RecordSelectionTier(id, tier) })
		}
		if reporter, ok := qosReg.Get(id).(qos.ArchivalFilterReporter); ok {
			reporter.SetArchivalFilterRecorder(func(kind, outcome string, removed int) {
				recorder.RecordArchivalFilter(id, kind, outcome, removed)
			})
		}
		if gated, ok := qosReg.Get(id).(qos.ArchivalRoutingGate); ok {
			gated.SetArchivalRoutingGate(func() bool {
				return flags.IsEnabled(context.Background(), featureflag.FlagArchivalRouting, id)
			})
		}
		if filter, ok := qosReg.Get(id).(qos.EmptyAnswerFilter); ok {
			filter.SetEmptyAnswerHooks(
				func() bool { return flags.IsEnabled(context.Background(), featureflag.FlagArchivalEmptyKeepOut, id) },
				func(outcome string) { recorder.RecordEmptyAnswerers(id, outcome) },
			)
		}
	}
	baseSampleRate := cfg.Gateway.ObservationPipeline.SampleRate
	if baseSampleRate <= 0 || baseSampleRate > 1 {
		baseSampleRate = 1
	}
	tuningStore.SetChangeHook(func() {
		mb := cfg.Gateway.MethodBlocks
		blocks.SetTTL(tuningStore.Duration(tuning.KnobMethodBlockTTL, "", mb.EffectiveTTL()))
		blocks.SetClientTTL(tuningStore.Duration(tuning.KnobMethodBlockClientTTL, "", mb.EffectiveClientTTL()))
		blocks.SetEscalation(tuningStore.Int(tuning.KnobMethodBlockEscalation, "", mb.EffectiveEscalation()))
		obsQueue.SetSampleRate(tuningStore.Float(tuning.KnobObservationSampleRate, "", baseSampleRate))
		for id, base := range syncBases {
			if tuner, ok := qosReg.Get(id).(qos.SyncAllowanceTuner); ok {
				tuner.SetSyncAllowance(uint64(tuningStore.Int(tuning.KnobSyncAllowance, id, int(base))))
			}
		}
	})
	tuningStore.Start(ctx)
	retryFn := newRetryFn(app.Config.Load, tuningStore)
	if app.Protocol != nil {
		app.Protocol.SetResponseLimit(func(serviceID domain.ServiceID) int64 {
			return int64(tuningStore.Int(tuning.KnobMaxResponseMB, serviceID, maxResponseMB(app.Config.Load()))) << 20
		})
	}
	timeoutFn := newTimeoutFn(app.Config.Load, tuningStore)

	// 11. Build middleware chain.
	//
	// Each middleware registers under its canonical name; the chain is then
	// composed in the order the config asks for (gateway_config.middleware_chain),
	// falling back to relay.DefaultChainOrder. Registration order here is
	// irrelevant — the chain order is the one below.
	//
	// FIRST in the order is outermost (runs first). SendRelay is terminal (never
	// calls next) and must be last. BuildChain enforces the ordering invariants
	// at startup; see relay/chain_order.go.
	trustedProxies, err := middleware.ParseTrustedProxies(cfg.Router.TrustedProxies)
	if err != nil {
		return nil, fmt.Errorf("router_config.trusted_proxies: %w", err)
	}

	mwReg := relay.NewMiddlewareRegistry()
	mwReg.Register(relay.MWShadow, func() relay.Middleware { return middleware.Shadow(flags) })
	// relay_timeout is per attempt; the request deadline covers every attempt.
	mwReg.Register(relay.MWTimeout, func() relay.Middleware {
		return middleware.Timeout(middleware.AttemptScaledTimeout(timeoutFn, retryFn))
	})
	mwReg.Register(relay.MWRequestID, func() relay.Middleware { return middleware.RequestID() })
	mwReg.Register(relay.MWClientIP, func() relay.Middleware { return middleware.ClientIP(trustedProxies) })
	mwReg.Register(relay.MWMetrics, func() relay.Middleware { return middleware.Metrics(recorder, metricsOpts...) })
	rpcTypesFn := func(svcID domain.ServiceID) []string {
		if sc := cfg.Gateway.GetServiceConfig(string(svcID)); sc != nil {
			return sc.RPCTypes
		}
		return nil
	}
	mwReg.Register(relay.MWParse, func() relay.Middleware {
		return middleware.Parse(qosReg, middleware.ParseOptions{
			RPCTypes:     rpcTypesFn,
			MaxBodyBytes: func() int64 { return app.Config.Load().Router.MaxRequestBodyBytes },
			Services:     cfg.Gateway.AllServices(),
		})
	})
	mwReg.Register(relay.MWValidate, func() relay.Middleware {
		return middleware.Validate(cfg.Gateway.AllServices())
	})
	blockedMethods := func(serviceID domain.ServiceID) string {
		return tuningStore.String(tuning.KnobBlockedMethods, serviceID, "")
	}
	mwReg.Register(relay.MWMethodFilter, func() relay.Middleware { return middleware.MethodFilter(blockedMethods) })
	mwReg.Register(relay.MWQuorum, func() relay.Middleware {
		return middleware.Quorum(flags, proto, repSvc, recorder)
	})
	mwReg.Register(relay.MWCache, func() relay.Middleware { return middleware.Cache(flags, respCache, recorder) })
	mwReg.Register(relay.MWBatch, func() relay.Middleware {
		return middleware.Batch(newBatchLimits(app.Config.Load, tuningStore), flags, repSvc, recorder,
			middleware.WithBatchRejectMessage(func(serviceID domain.ServiceID) string {
				return tuningStore.String(tuning.KnobBatchRejectMessage, serviceID, app.Config.Load().Concurrency.BatchRejectMessage)
			}))
	})
	mwReg.Register(relay.MWSingleflight, func() relay.Middleware { return middleware.Singleflight(flags, recorder) })
	mwReg.Register(relay.MWObserve, func() relay.Middleware {
		return middleware.Observe(flags, obsQueue, repSvc, sampler)
	})
	mwReg.Register(relay.MWRetry, func() relay.Middleware {
		return middleware.Retry(flags, retryFn, recorder, middleware.RetryOptions{Reputation: repSvc, Endpoints: proto})
	})
	mwReg.Register(relay.MWHedge, func() relay.Middleware { return middleware.Hedge(flags, retryFn, recorder, proto) })
	mwReg.Register(relay.MWSupplierAffinity, func() relay.Middleware {
		return middleware.SupplierAffinity(flags, 10*time.Second)
	})
	mwReg.Register(relay.MWCircuitBreak, func() relay.Middleware {
		return middleware.CircuitBreak(cb, proto, flags, recorder)
	})
	mwReg.Register(relay.MWMethodBlocks, func() relay.Middleware {
		return middleware.MethodBlocks(blocks, qosReg, proto, flags, repSvc, recorder)
	})
	mwReg.Register(relay.MWSelectEndpoint, func() relay.Middleware {
		return middleware.SelectEndpoint(repSvc, proto)
	})
	mwReg.Register(relay.MWScore, func() relay.Middleware { return middleware.Score(flags, repSvc) })
	mwReg.Register(relay.MWDebugLog, func() relay.Middleware { return middleware.DebugLog(flags, qosReg, proto) })
	// Every answer that names the chain head, from client traffic and from
	// health checks marked GradesHead: the metric, and the stale-share
	// evidence reputation prices.
	recordHeadAnswer := func(serviceID domain.ServiceID, party, method string, lag uint64, stale bool) {
		recorder.RecordAnswerHead(serviceID, party, method, lag, stale)
		repSvc.RecordHeadAnswer(serviceID, party, stale)
	}
	mwReg.Register(relay.MWHeuristic, func() relay.Middleware {
		return middleware.Heuristic(flags, qosReg, middleware.HeuristicOptions{AttemptTimeout: timeoutFn, HeadLag: recordHeadAnswer, InvalidResult: recorder.RecordInvalidResult})
	})
	mwReg.Register(relay.MWSendRelay, func() relay.Middleware { return middleware.SendRelay(proto) })

	order := cfg.Gateway.EffectiveMiddlewareChain()
	if len(order) == 0 {
		order = relay.DefaultChainOrder()
	} else {
		logger.Info("middleware chain set by config", "chain", order)
	}

	// A chain that observes but does not score records no reputation under
	// scoring_v2 — see warnIfUnscoredChain.
	if msg, unscored := warnIfUnscoredChain(order); unscored {
		logger.Warn(msg)
	}

	// A middleware that is registered but unnamed by the chain does not run. That
	// is legitimate (a config may deliberately drop debug_log), but it is also how
	// someone adds a middleware, forgets the order, and concludes it is broken.
	for _, name := range mwReg.RegisteredNames() {
		if !slices.Contains(order, name) {
			logger.Warn("middleware is registered but not in the chain, so it will not run",
				"middleware", name)
		}
	}

	chain, err := mwReg.BuildChain(order)
	if err != nil {
		return nil, fmt.Errorf("build middleware chain: %w", err)
	}

	// 12. Health checks
	leader = healthcheck.NewLeaderElector(redisClient, logger, cfg.Redis.Key("leader:healthcheck"))
	leader.Start(ctx)
	app.Leader = leader
	// Probing is the leader's job, and nothing said who leads. A fleet whose
	// pods all read 0 sends no probes at all, which is what mainnet did for
	// four hours on 2026-09-18 while another deployment held its lock.
	prometheus.MustRegister(metrics.NewLeaderGauge(leader.IsLeader))
	if autoDrain != nil {
		autoDrain.Start(ctx)
	}

	healthCheckInterval := effectiveHealthCheckInterval(cfg)
	healthExe := healthcheck.NewExecutor(
		proto, proto, proto,
		qosReg, repSvc, obsQueue,
		healthCheckInterval, cfg.Gateway.HealthChecks.MaxWorkers, logger,
	)
	logger.Info("health checks: probe interval", "interval", healthCheckInterval)
	for _, svc := range cfg.Gateway.HealthChecks.Local {
		if svc.CheckInterval > 0 && svc.CheckInterval < healthCheckInterval {
			logger.Warn("health checks: service probes faster than the global interval; each probe is a paid relay",
				"service_id", svc.ServiceID, "check_interval", svc.CheckInterval, "interval", healthCheckInterval)
		}
	}

	// Health checks declared in YAML, in addition to the plugin's own. A rule
	// that could not be built is skipped and said out loud — a check silently
	// missing reads to an operator as a check that is passing.
	// PUT /admin/health-checks/{service} replaces one service's block at
	// runtime, persisted in the override store like external block sources;
	// see healthcheck.CheckOverrides.
	checkOverrides := healthcheck.NewCheckOverrides(healthExe, func(id domain.ServiceID) bool {
		return app.Config.Load().Gateway.GetServiceConfig(string(id)) != nil
	}, logger)
	checkOverrides.SetOverrides(overrides)
	for _, warning := range checkOverrides.SetBase(cfg.Gateway.HealthChecks) {
		app.StartupWarnings = append(app.StartupWarnings, "active_health_checks: "+warning)
	}
	checkOverrides.Start(ctx)
	app.CheckOverrides = checkOverrides
	healthExe.SetBackendURLDedup(!cfg.Gateway.HealthChecks.DisableBackendURLDedup)
	healthExe.SetProbeTimeout(cfg.Gateway.HealthChecks.ProbeTimeout)
	// The probe cadence is resolved per cycle rather than captured here, so
	// PUT /admin/tuning/health_checks.interval takes effect on the next cycle.
	// It is the only knob whose cost is paid in relays.
	healthExe.SetIntervalResolver(healthCheckIntervalResolver{
		store: tuningStore,
		base:  healthCheckInterval,
	})
	// The other half of the same trade, live for the same reason.
	healthCheckWorkers := cfg.Gateway.HealthChecks.MaxWorkers
	healthExe.SetWorkerResolver(func() int {
		return tuningStore.Int(tuning.KnobHealthCheckWorkers, "", healthCheckWorkers)
	})
	// Probe once, apply everywhere: only the leader sends probe relays (each
	// one is paid for from the app's stake); it publishes every result to a
	// Redis stream and every replica applies them. Without Redis the elector
	// is always leader and there is nothing to publish to — unchanged.
	healthExe.SetLeader(leader)
	healthExe.SetResultRecorder(recorder)
	healthExe.SetHeadLagRecorder(recordHeadAnswer)
	// The health_checks flag: off globally or per service stops the probes
	// for the next cycle, from the admin API, without a restart.
	healthExe.SetFlags(flags)
	// Which declared RPC types no probe covers, said once at boot.
	app.StartupWarnings = append(app.StartupWarnings,
		healthcheck.RPCTypeCoverageGaps(cfg.Gateway.AllServices(), qosReg, checkOverrides.Current())...)
	// Traffic-informed probing: skip a check against a backend client traffic
	// has already graded this cycle. Gated by the traffic_informed_probing
	// flag, which is off by default, and inert until the pod is warm.
	healthExe.SetTrafficSkip(repSvc, flags, healthcheck.TrafficSkipConfig{
		MinSignals: cfg.Gateway.HealthChecks.MinTrafficSignals,
		SampleRate: cfg.Gateway.ObservationPipeline.SampleRate,
	})
	if redisClient != nil {
		probeStream := healthcheck.NewRedisProbeStream(redisClient, leader.ID(), 2*healthCheckInterval, cfg.Redis.Key("probes"))
		healthExe.SetProbeSink(probeStream)
		healthExe.SetProbeSource(probeStream)
	}
	// Another instance's probe results, read-only, on the same Redis server:
	// what it probed recently this instance does not probe again. An empty
	// producer id, because every entry there is someone else's.
	if peer := cfg.Gateway.HealthChecks.PeerProbeStream; peer.Enabled {
		if redisClient == nil {
			app.StartupWarnings = append(app.StartupWarnings,
				"active_health_checks.peer_probe_stream is enabled but Redis is not available: this instance probes everything itself")
		} else {
			peerClient := peerRedisClient(cfg, peer.DB)
			// max_age is live through PUT /admin/tuning/health_checks.peer_max_age,
			// and the skipping itself through the peer_probe_skip flag.
			peerMaxAge := peer.MaxAge
			// The default stream name, not this deployment's: the stream
			// belongs to the OTHER instance, so its prefix is the peer's and
			// not ours to compose. A peer that renamed it needs a key of its
			// own here, which nothing has asked for yet.
			healthExe.SetPeerSource(healthcheck.NewRedisProbeStream(peerClient, "", 2*healthCheckInterval, ""),
				func(svc domain.ServiceID) time.Duration {
					return tuningStore.Duration(tuning.KnobPeerProbeMaxAge, svc, peerMaxAge)
				})
			// A startup note, not an Info line: the canary runs its file at
			// "error", so an Info line here was never seen (ops, 2026-09-14).
			app.StartupNotes = append(app.StartupNotes, fmt.Sprintf(
				"health checks: reading a peer instance's probe stream in Redis db %d (max_age %s; 0 means each check's interval); checks it ran recently are not probed here", peer.DB, peer.MaxAge))
		}
	}

	// Warm the session cache before this pod can be marked ready. A hydrated
	// pod goes ready in seconds, well before the first probe cycle, and
	// getSession falls through to a synchronous full-node fetch on the request
	// path — so without this the first relay for each service pays that fetch
	// and the client waits out its whole deadline for it. Paced, because the
	// full node is shared and rate-limited: this is a startup burst across a
	// rolling fleet, and it has the entire readiness window to finish in.
	prefetched := map[domain.ServiceID]struct{}{}
	pf, prefetchSupported := proto.(sessionPrefetcher)
	if prefetchSupported {
		prefetchCtx, cancelPrefetch := context.WithTimeout(ctx, sessionPrefetchTimeout)
		res := pf.PrefetchSessions(prefetchCtx)
		cancelPrefetch()
		for _, svc := range res.Ready {
			prefetched[svc] = struct{}{}
		}
		logger.Info("session cache prefetched",
			"ready", len(res.Ready),
			"failed", res.Failed,
			"elapsed", res.Elapsed)
		if len(res.Ready) == 0 {
			logger.Warn("session prefetch warmed nothing; first relay per service will fetch on the request path",
				"failed", res.Failed)
		}
	}

	// Warm from what the fleet already knows before the first probe cycle.
	// The write-behind has been persisting reputation all along and nothing
	// read it back, so every rolled pod re-learned the pool from scratch —
	// minutes behind the readiness gate. Services whose scores load count as
	// covered, which is what lets a pod be ready in seconds rather than
	// cycles. Failure is not fatal: the pod runs cold, exactly as before.
	{
		hydrateCtx, cancelHydrate := context.WithTimeout(ctx, hydrateTimeout)
		loaded, err := repSvc.Hydrate(hydrateCtx)
		cancelHydrate()
		switch {
		case err != nil:
			logger.Warn("reputation warm-up read failed; starting cold",
				"error", err)
		case loaded.Keys == 0:
			// WARN, not INFO: a pod that expected to inherit the fleet's
			// scores and got nothing is about to warm the slow way, and that
			// is the case an operator needs to see. Production log levels
			// suppress INFO — the canary roll that carried this could not
			// confirm hydration from the logs at all.
			logger.Warn("reputation warm-up read found nothing; starting cold",
				"skipped", loaded.Skipped, "stale", loaded.Stale, "present", loaded.Present,
				"over_bound", loaded.OverBound, "unparseable", loaded.Unparseable)
		default:
			// Only services that also hold a session: readiness has to mean
			// "can serve", and scores without a session are half the answer.
			// A service whose prefetch failed has no suppliers to select from,
			// which is exactly what the 75% threshold exists to tolerate.
			// A backend with no session layer at all (the mock) has nothing to
			// be cold about, so every hydrated service counts.
			ready := loaded.Services
			if prefetchSupported {
				ready = make([]domain.ServiceID, 0, len(loaded.Services))
				for _, svc := range loaded.Services {
					if _, ok := prefetched[svc]; ok {
						ready = append(ready, svc)
					}
				}
			}
			healthExe.SeedCoverage(ready)
			app.StartupNotes = append(app.StartupNotes, fmt.Sprintf(
				"reputation warmed from storage: keys=%d services=%d credited=%d skipped=%d (stale=%d present=%d over_bound=%d unparseable=%d) parties=%d",
				loaded.Keys, len(loaded.Services), len(ready), loaded.Skipped,
				loaded.Stale, loaded.Present, loaded.OverBound, loaded.Unparseable, loaded.Parties))
		}
		// The durable form of that line: a log entry can be filtered out by
		// level, a gauge cannot.
		prometheus.MustRegister(metrics.NewHydratedGauges(loaded.Keys, len(loaded.Services), loaded.Skipped)...)
	}

	// active_health_checks.enabled: false means no probes at all. The
	// executor is still built — the reload and admin seams hold it — and
	// nothing starts it. It used to start regardless, with the key gating
	// only the readiness warm-up.
	if cfg.Gateway.HealthChecks.Disabled() {
		logger.Warn("health checks: disabled by active_health_checks.enabled: false; no probes are sent")
	} else {
		healthExe.Start(ctx)
	}
	// The warm gate is half of /ready, and until now the only account of it was
	// a log line an operator could not see.
	prometheus.MustRegister(metrics.NewWarmGauges(healthExe.WarmProgress)...)
	app.HealthExe = healthExe

	// 13. External block height fetchers. A trusted outside height is a
	// FLOOR under the perceived head, not one more endpoint's vote: fed in as
	// an observation from a fake endpoint named "external" — which is what
	// this did until 2026-09-04 — it was outvoted by the pool it was meant to
	// correct and counted as an endpoint in the chain view. A plugin whose
	// consensus cannot take a floor gets no fetcher and a startup line.
	// One manager owns every fetcher so PUT /admin/external-sources/{service}
	// can replace a service's sources on the running process (the config file
	// may be a sealed secret; see healthcheck.ExternalSourceManager).
	externalSources := healthcheck.NewExternalSourceManager(logger, recorder, func(id domain.ServiceID) (qos.ExternalFloorSetter, bool) {
		setter, ok := qosReg.Get(id).(qos.ExternalFloorSetter)
		return setter, ok
	})
	for _, svc := range cfg.Gateway.AllServices() {
		if len(svc.ExternalBlockSources) == 0 {
			continue
		}
		if err := externalSources.Configure(domain.ServiceID(svc.ID), svc.ExternalBlockSources); err != nil {
			app.StartupWarnings = append(app.StartupWarnings, fmt.Sprintf(
				"services[%s].external_block_sources: the service's QoS plugin tracks no block height, so the sources are not polled", svc.ID))
		}
	}
	externalSources.SetOverrides(overrides)
	externalSources.Start(ctx)

	// 14. WebSocket relayer — single public entry point for WS upgrades.
	// Requires the concrete Shannon protocol (per-frame signing); in mock mode
	// it stays nil and the router answers WS upgrades with 503.
	var wsRelayer router.WebSocketOpener
	var wsClients router.WSClients
	var wsSamples router.WSNotificationSamples
	var debugSub router.DebugSubscribeFunc
	if app.Protocol != nil {
		// Each field resolves its own default. The struct-wide check this
		// replaced applied defaults only when *nothing* was set, so tuning one
		// WebSocket setting silently zeroed the other two — taking WS
		// observability with it, with no error and no log line.
		wsCfg := cfg.WebSocket
		relayer := shannon.NewWSRelayer(shannon.WSRelayerDeps{
			Protocol:                   app.Protocol,
			Reputation:                 repSvc,
			Observe:                    obsQueue,
			Flags:                      flags,
			Logger:                     logger,
			FrameObservationSampleRate: wsCfg.EffectiveFrameObservationSampleRate(),
			CloseObservationSampleRate: wsCfg.EffectiveCloseObservationSampleRate(),
			MaxConcurrentConnections:   wsCfg.EffectiveMaxConcurrentConnections(),
			MaxConnectionsPerClient: func(serviceID domain.ServiceID) int {
				return tuningStore.Int(tuning.KnobWSMaxConnectionsPerClient, serviceID, shannon.DefaultMaxConnectionsPerClient)
			},
			DenyMessage: func(serviceID domain.ServiceID) string {
				return tuningStore.String(tuning.KnobWSDenyMessage, serviceID, "")
			},
			BlockedMethods: blockedMethods,
			NotificationBudget: func(serviceID domain.ServiceID) int {
				return tuningStore.Int(tuning.KnobWSMaxNotificationsPerSecond, serviceID, 0)
			},
			BudgetCooldown: func(serviceID domain.ServiceID) time.Duration {
				return tuningStore.Duration(tuning.KnobWSBudgetCooldown, serviceID, shannon.DefaultBudgetCooldown)
			},
			Cooldowns:      wsCooldowns(redisClient, cfg.Redis.Key("ws_cooldown:")),
			Metrics:        metrics.NewWebSocketMetrics(serviceIDsFrom(cfg)),
			QoS:            qosReg,
			ClientIP:       middleware.RequestClientIP(trustedProxies),
			RequestTimeout: timeoutFn,
			DuplicateWindow: func(serviceID domain.ServiceID) (time.Duration, int) {
				return tuningStore.Duration(tuning.KnobWSDuplicateWindow, serviceID, qos.DefaultDuplicateWindow),
					tuningStore.Int(tuning.KnobWSDuplicateBudget, serviceID, qos.DefaultDuplicateBudget)
			},
			DuplicateLimits: func(serviceID domain.ServiceID) shannon.DuplicateLimits {
				return shannon.DuplicateLimits{
					MaxShare:         tuningStore.Float(tuning.KnobWSDuplicateMaxShare, serviceID, shannon.DuplicateMaxShare),
					MajorShare:       tuningStore.Float(tuning.KnobWSDuplicateMajorShare, serviceID, shannon.DuplicateMajorShare),
					MinNotifications: tuningStore.Int(tuning.KnobWSDuplicateMinNotifications, serviceID, shannon.DuplicateMinNotifications),
				}
			},
		})
		wsRelayer = relayer
		// A party's WebSocket repeat share, priced on the reputation refresh;
		// the connections above report each minute's counts to it.
		repSvc.SetDuplicateShare(func(serviceID domain.ServiceID) bool {
			return flags.IsEnabled(context.Background(), featureflag.FlagWSDuplicateShare, serviceID)
		}, func(serviceID domain.ServiceID) (float64, float64) {
			return tuningStore.Float(tuning.KnobWSDuplicateShareFloor, serviceID, reputation.DefaultDuplicateShareFloor),
				tuningStore.Float(tuning.KnobWSDuplicateShareFull, serviceID, reputation.DefaultDuplicateShareFull)
		})
		wsClients = func(serviceID domain.ServiceID, limit int, onlyShopping bool) any {
			return relayer.Clients(serviceID, limit, onlyShopping)
		}
		wsSamples = func(serviceID domain.ServiceID) any { return relayer.NotificationSamples(serviceID) }
		debugSub = func(ctx context.Context, serviceID domain.ServiceID, target string, subscribe []byte, d time.Duration, maxEvents int, withPayload, withSigned bool) (any, error) {
			return relayer.DebugSubscribe(ctx, serviceID, target, subscribe, shannon.DebugSubscribeOptions{
				Duration: d, MaxEvents: maxEvents, IncludePayload: withPayload, IncludeSigned: withSigned,
			})
		}
		prometheus.MustRegister(metrics.NewWebSocketShoppingGauge(relayer.ShoppingClients))
		prometheus.MustRegister(metrics.NewWebSocketDuplicateWindowGauge(relayer.DuplicateWindowEntries))
		// Recovery probes: the only way back for a demoted WebSocket key,
		// which gets no connections to earn score from (see ws_probe.go).
		safego.GoCtx(ctx, logger, "websocket.probes", func(ctx context.Context) {
			relayer.ProbeWebSockets(ctx, webSocketServiceIDs(cfg))
		})
		app.wsConnections = relayer
	}

	// 15. Admin API + Router
	//
	// endpoints is proto, which already satisfies protocol.EndpointProvider
	// for the relay chain — the same value the middleware chain's
	// SelectEndpoint and CircuitBreak use.
	app.Admin = router.NewAdminAPI(flags, repSvc, timeline, cb, blocks, drainStore, proto, cfg.Admin.EffectiveMaxDrain(), qosReg, tuningStore, app, sampler, logger)
	if autoDrainEvents != nil {
		app.Admin.SetAutoDrainEvents(autoDrainEvents)
	}
	app.Admin.SetExternalSources(externalSources)
	app.Admin.SetHealthChecks(checkOverrides)
	app.Admin.SetOverrides(overrides)
	// The WS relayer also answers the admin rebind route. Type-asserted
	// rather than typed: wsRelayer is the router's opener interface, nil
	// under the mock backend, and the rebinder is the same object.
	if rb, ok := wsRelayer.(router.WSRebinder); ok {
		app.Admin.SetWebSocketRebinder(rb)
	}
	if wsClients != nil {
		app.Admin.SetWebSocketClients(wsClients)
	}
	if wsSamples != nil {
		app.Admin.SetWebSocketNotificationSamples(wsSamples)
	}
	if app.Protocol != nil {
		refHTTP, refWS := debugReferencesFrom(cfg)
		app.Protocol.SetDebugReferences(refHTTP, refWS)
		app.Admin.SetDebugProbe(func(ctx context.Context, serviceID domain.ServiceID, target string, rpcType domain.RPCType, path, httpMethod string, body []byte) (any, error) {
			return app.Protocol.DebugRelay(ctx, serviceID, target, rpcType, path, httpMethod, body)
		}, debugSub)
	}
	if app.blocklist != nil {
		app.Admin.SetBlocklist(app.blocklist)
	}
	app.Router = router.New(cfg.Router, chain, proto, wsRelayer, logger)
	app.Router.SetClientMetrics(recorder)
	// The WebSocket path bypasses the middleware chain, so the service and
	// RPC-type gate Validate applies to HTTP has to be applied here.
	app.Router.SetServiceRPCTypes(func(svcID domain.ServiceID) ([]string, bool) {
		sc := cfg.Gateway.GetServiceConfig(string(svcID))
		if sc == nil {
			return nil, false
		}
		return sc.RPCTypes, true
	})
	// Read from the live snapshot so a config upload or reload changes the
	// routes on the next request.
	app.Router.SetStaticRoutes(func(svcID domain.ServiceID, path, method string) (config.StaticRoute, bool) {
		return app.Config.Load().Gateway.StaticRouteFor(string(svcID), path, method)
	})
	// Gate /ready on reputation warm-up so a fresh or rolled pod is not put
	// into the Service until it can steer selection. Only when health checks
	// are enabled — otherwise nothing warms and readiness must not stall.
	if !cfg.Gateway.HealthChecks.Disabled() {
		app.Router.SetWarmup(healthExe)
	}

	return app, nil
}

// newRetryFn resolves retry/hedge settings for a service: the config value,
// then whatever the tuning store has been told to override.
//
// The middlewares call this per request, which is the whole mechanism behind
// changing a knob without a restart — the next relay reads whatever the admin
// API last stored. cfgFn is App.Config.Load, so a reload that swaps the
// stored config (App.Config.Store) is picked up the same way: the next call
// re-reads the pointer rather than a config captured once at wire time. A
// setting NOT read through a closure like this cannot be made
// runtime-changeable by registering a knob for it; see the tuning package doc.
// healthCheckIntervalResolver resolves the probe cadence from the tuning store,
// falling back to the configured interval.
//
// Shortest exists because the health-check scheduler's tick has to be at least
// as fast as the fastest cadence anyone has asked for, and a per-service
// override belongs to a service the scheduler may not have reached yet — so it
// enumerates the overrides rather than waiting to be asked. A knob with
// per-service overrides that nothing enumerates is a knob that silently does
// nothing for the service it was set on.
type healthCheckIntervalResolver struct {
	store *tuning.Store
	base  time.Duration
}

// For returns the cadence for one service: its override, else the global
// override, else the configured interval.
func (r healthCheckIntervalResolver) For(serviceID domain.ServiceID) time.Duration {
	return r.store.Duration(tuning.KnobHealthCheckInterval, serviceID, r.base)
}

// Shortest returns the fastest cadence in force anywhere.
func (r healthCheckIntervalResolver) Shortest() time.Duration {
	shortest := r.store.Duration(tuning.KnobHealthCheckInterval, "", r.base)
	for _, o := range r.store.ServiceOverrides(tuning.KnobHealthCheckInterval) {
		if o.Value.Dur > 0 && o.Value.Dur < shortest {
			shortest = o.Value.Dur
		}
	}
	return shortest
}

// effectiveHealthCheckInterval is the probe cadence the config asks for, with
// the default applied — resolved in one place so the executor and the tuning
// store's advertised base cannot disagree about it.
func effectiveHealthCheckInterval(cfg *config.Config) time.Duration {
	if d := cfg.Gateway.HealthChecks.Interval; d > 0 {
		return d
	}
	return defaultHealthCheckInterval
}

// registerTuningBases tells the tuning store what the config file says each
// knob is. The values are the gateway-level defaults, which is what a knob
// with no per-service config resolves against.
func registerTuningBases(store *tuning.Store, cfg *config.Config) {
	// EffectiveDefaults, not Defaults.Retry: a production-layout config keeps
	// its retry block at gateway_config.retry_config, and reading the other
	// one registered max_retries=0 as the base the admin UI showed while
	// relays used the real block.
	retry := cfg.Gateway.EffectiveDefaults().Retry
	store.SetBase(tuning.KnobRetryMaxRetries, strconv.Itoa(retry.MaxRetries))
	store.SetBase(tuning.KnobRetryMaxLatency, retry.MaxLatency.String())
	store.SetBase(tuning.KnobHedgeDelay, retry.HedgeDelay.String())
	// EffectiveDefaults for the same reason: the unified_services block's
	// timeout is the one relays use there, and the admin read showed 0s.
	store.SetBase(tuning.KnobRelayTimeout, cfg.Gateway.EffectiveDefaults().Timeout.RelayTimeout.String())
	store.SetBase(tuning.KnobMaxResponseMB, strconv.Itoa(maxResponseMB(cfg)))
	store.SetBase(tuning.KnobHealthCheckInterval, effectiveHealthCheckInterval(cfg).String())
	store.SetBase(tuning.KnobHealthCheckWorkers, strconv.Itoa(cfg.Gateway.HealthChecks.MaxWorkers))
	store.SetBase(tuning.KnobPeerProbeMaxAge, cfg.Gateway.HealthChecks.PeerProbeStream.MaxAge.String())
	store.SetBase(tuning.KnobMethodBlockTTL, cfg.Gateway.MethodBlocks.EffectiveTTL().String())
	store.SetBase(tuning.KnobMethodBlockClientTTL, cfg.Gateway.MethodBlocks.EffectiveClientTTL().String())
	store.SetBase(tuning.KnobMethodBlockEscalation, strconv.Itoa(cfg.Gateway.MethodBlocks.EffectiveEscalation()))
	rate := cfg.Gateway.ObservationPipeline.SampleRate
	if rate <= 0 || rate > 1 {
		rate = 1
	}
	store.SetBase(tuning.KnobObservationSampleRate, strconv.FormatFloat(rate, 'f', -1, 64))
	store.SetBase(tuning.KnobBatchMaxPayloads, strconv.Itoa(cfg.Concurrency.MaxBatchPayloads))
	store.SetBase(tuning.KnobBatchMaxConcurrency, strconv.Itoa(cfg.Concurrency.MaxBatchConcurrency))
	store.SetBase(tuning.KnobBatchRejectMessage, cfg.Concurrency.BatchRejectMessage)
	store.SetBase(tuning.KnobWSDuplicateMaxShare, strconv.FormatFloat(shannon.DuplicateMaxShare, 'f', -1, 64))
	store.SetBase(tuning.KnobWSDuplicateMinNotifications, strconv.Itoa(shannon.DuplicateMinNotifications))
	store.SetBase(tuning.KnobWSDuplicateWindow, qos.DefaultDuplicateWindow.String())
	store.SetBase(tuning.KnobWSDuplicateBudget, strconv.Itoa(qos.DefaultDuplicateBudget))
	store.SetBase(tuning.KnobWSMaxConnectionsPerClient, strconv.Itoa(shannon.DefaultMaxConnectionsPerClient))
	store.SetBase(tuning.KnobWSMaxNotificationsPerSecond, "0")
	store.SetBase(tuning.KnobWSBudgetCooldown, shannon.DefaultBudgetCooldown.String())
	store.SetBase(tuning.KnobWSDuplicateMajorShare, strconv.FormatFloat(shannon.DuplicateMajorShare, 'f', -1, 64))
	store.SetBase(tuning.KnobWSDuplicateShareFloor, strconv.FormatFloat(reputation.DefaultDuplicateShareFloor, 'f', -1, 64))
	store.SetBase(tuning.KnobWSDuplicateShareFull, strconv.FormatFloat(reputation.DefaultDuplicateShareFull, 'f', -1, 64))
	store.SetBase(tuning.KnobThrottleShareFloor, strconv.FormatFloat(reputation.DefaultThrottleShareFloor, 'f', -1, 64))
	store.SetBase(tuning.KnobThrottleShareFull, strconv.FormatFloat(reputation.DefaultThrottleShareFull, 'f', -1, 64))
	store.SetBase(tuning.KnobClassShareFloor, strconv.FormatFloat(reputation.DefaultClassShareFloor, 'f', -1, 64))
	store.SetBase(tuning.KnobClassShareFull, strconv.FormatFloat(reputation.DefaultClassShareFull, 'f', -1, 64))
	store.SetBase(tuning.KnobAutoDrainPeerRatio, strconv.FormatFloat(autodrain.DefaultPeerRatio, 'f', -1, 64))
}

// redisStartupPing bounds the startup check. It only decides what is logged:
// the client is kept either way, and a check left to the client's own
// retries could hold boot for as long as Sentinel takes to give up.
const redisStartupPing = 10 * time.Second

// peerRedisClient opens a small read client on another instance's Redis
// database, on this instance's Redis server (active_health_checks.peer_probe_stream).
// wsCooldowns is the store a WebSocket budget close holds its cooldown in:
// shared through client when there is one. A nil *redis.Client must not reach
// the store as a non-nil interface.
func wsCooldowns(client *redis.Client, prefix string) *cooldown.Store {
	if client == nil {
		return cooldown.New(nil, prefix)
	}
	return cooldown.New(client, prefix)
}

func peerRedisClient(cfg *config.Config, db int) *redis.Client {
	return newRedisClient(cfg, db, 2)
}

// newRedisClient connects to the configured Redis on database db: the one
// address, or under Sentinel the current master, followed across a failover.
// Both are a *redis.Client, so nothing built on it knows which.
func newRedisClient(cfg *config.Config, db, poolSize int) *redis.Client {
	rc := cfg.Redis
	if rc.SentinelMaster != "" {
		return redis.NewFailoverClient(&redis.FailoverOptions{
			MasterName:       rc.SentinelMaster,
			SentinelAddrs:    rc.SentinelAddresses,
			SentinelPassword: rc.SentinelPassword,
			Username:         rc.Username,
			Password:         rc.Password,
			DB:               db,
			PoolSize:         poolSize,
			DialTimeout:      rc.DialTimeout,
			ReadTimeout:      rc.ReadTimeout,
			WriteTimeout:     rc.WriteTimeout,
			// One dial per attempt. go-redis retries a failed dial five
			// times, and under Sentinel a master dial is a lookup that
			// retries each sentinel's own dial five times, inside a command
			// that is retried three: with every sentinel down one call took
			// 39s where the plain client took 2s, and 0.7s with this. The
			// command retries still carry a failover: with the master killed
			// and sentinels detecting it after 3s, writes resumed on the new
			// master about six seconds after the kill, with or without it.
			DialerRetries: 1,
		})
	}
	return redis.NewClient(&redis.Options{
		Addr:         rc.Address,
		Username:     rc.Username,
		Password:     rc.Password,
		DB:           db,
		PoolSize:     poolSize,
		DialTimeout:  rc.DialTimeout,
		ReadTimeout:  rc.ReadTimeout,
		WriteTimeout: rc.WriteTimeout,
	})
}

// redisTarget names what the Redis client connects to, for the startup log:
// the address, or the Sentinel master name and the sentinels asked for it.
func redisTarget(cfg *config.Config) string {
	if cfg.Redis.SentinelMaster != "" {
		return "sentinel master " + cfg.Redis.SentinelMaster + " via " + strings.Join(cfg.Redis.SentinelAddresses, ",")
	}
	return cfg.Redis.Address
}

// maxResponseMB is router.max_response_body_bytes in whole MiB, the knob's
// unit; unset takes the protocol's default.
func maxResponseMB(cfg *config.Config) int {
	n := cfg.Router.MaxResponseBodyBytes
	if n <= 0 {
		n = shannon.DefaultMaxResponseBodyBytes
	}
	return max(1, int(n>>20))
}

func newRetryFn(cfgFn func() *config.Config, store *tuning.Store) func(domain.ServiceID) config.RetryConfig {
	return func(serviceID domain.ServiceID) config.RetryConfig {
		cfg := cfgFn()
		base := cfg.Gateway.EffectiveDefaults().Retry
		if svc := cfg.Gateway.GetServiceConfig(string(serviceID)); svc != nil {
			base = svc.EffectiveRetry(cfg.Gateway.EffectiveDefaults())
		}
		base.MaxRetries = store.Int(tuning.KnobRetryMaxRetries, serviceID, base.MaxRetries)
		base.MaxLatency = store.Duration(tuning.KnobRetryMaxLatency, serviceID, base.MaxLatency)
		base.HedgeDelay = store.Duration(tuning.KnobHedgeDelay, serviceID, base.HedgeDelay)
		return base
	}
}

// newBatchLimits resolves a service's batch limits, read on every batch: the
// config's concurrency section, with the batch.max_payloads and
// batch.max_concurrency knobs over it, globally or for the one service.
func newBatchLimits(cfgFn func() *config.Config, store *tuning.Store) middleware.BatchLimits {
	return func(serviceID domain.ServiceID) (int, int, int, int) {
		c := cfgFn().Concurrency
		return c.MaxConcurrentRelays,
			store.Int(tuning.KnobBatchMaxPayloads, serviceID, c.MaxBatchPayloads),
			store.Int(tuning.KnobBatchMaxConcurrency, serviceID, c.MaxBatchConcurrency),
			c.MaxBatchWindow
	}
}

// newTimeoutFn resolves the per-relay timeout for a service, with the same
// config-then-override layering as newRetryFn.
func newTimeoutFn(cfgFn func() *config.Config, store *tuning.Store) func(domain.ServiceID) time.Duration {
	return func(serviceID domain.ServiceID) time.Duration {
		cfg := cfgFn()
		base := cfg.Gateway.EffectiveDefaults().Timeout.RelayTimeout
		if svc := cfg.Gateway.GetServiceConfig(string(serviceID)); svc != nil {
			base = svc.EffectiveTimeout(cfg.Gateway.EffectiveDefaults()).RelayTimeout
		}
		return store.Duration(tuning.KnobRelayTimeout, serviceID, base)
	}
}
