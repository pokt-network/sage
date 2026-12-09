// Package tuning holds runtime overrides for the numeric settings a config
// file would otherwise fix until the next restart.
//
// It is the same shape as featureflag: config is the base, an override map is
// consulted on each read, and a per-service override beats a global one. The
// difference is only what a value is — a flag is a bool, a knob is a duration,
// a count or a ratio, so it needs bounds and a type.
//
// What this deliberately is NOT is a second configuration system. A knob exists
// here only if it is read on the request path through a function the middleware
// already calls; anything decided once at wire time (a listen address, a
// storage backend, a plugin's chain rules) cannot be changed by writing to a
// map and must not pretend otherwise. Adding a knob whose value is captured at
// startup would produce an admin API that accepts a change and does nothing —
// the exact failure the config Inert list exists to end.
package tuning

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/pokt-network/sage/methodfilter"
)

// Kind is a knob's value type. It decides how a submitted string is parsed and
// how the admin UI renders the control.
type Kind string

const (
	// KindInt is a plain count.
	KindInt Kind = "int"
	// KindDuration is a Go duration string ("250ms", "3s").
	KindDuration Kind = "duration"
	// KindFloat is a ratio or multiplier.
	KindFloat Kind = "float"
	// KindString is text; Min and Max bound its length in characters, and
	// Require lists placeholders it must keep.
	KindString Kind = "string"
)

// Canonical knob names. Use the constant, never the string: a typo in a string
// literal produces a knob nobody can set and no error anywhere.
const (
	// KnobRetryMaxRetries overrides retry_config.max_retries.
	KnobRetryMaxRetries = "retry.max_retries"
	// KnobRetryMaxLatency overrides retry_config.max_latency.
	KnobRetryMaxLatency = "retry.max_latency"
	// KnobHedgeDelay overrides retry_config.hedge_delay.
	KnobHedgeDelay = "retry.hedge_delay"
	// KnobRelayTimeout overrides timeout_config.relay_timeout.
	KnobRelayTimeout = "timeout.relay_timeout"
	// KnobMaxResponseMB overrides router.max_response_body_bytes, in MiB.
	KnobMaxResponseMB = "relay.max_response_mb"
	// KnobHealthCheckInterval overrides active_health_checks.interval.
	KnobHealthCheckInterval = "health_checks.interval"
	// KnobHealthCheckWorkers overrides active_health_checks.max_workers.
	KnobHealthCheckWorkers = "health_checks.max_workers"
	// KnobPeerProbeMaxAge overrides active_health_checks.peer_probe_stream.max_age.
	KnobPeerProbeMaxAge = "health_checks.peer_max_age"
	// KnobMethodBlockTTL overrides method_blocks.ttl.
	KnobMethodBlockTTL = "method_blocks.ttl"
	// KnobMethodBlockClientTTL overrides method_blocks.client_ttl.
	KnobMethodBlockClientTTL = "method_blocks.client_ttl"
	// KnobMethodBlockEscalation overrides method_blocks.escalation_threshold.
	KnobMethodBlockEscalation = "method_blocks.escalation_threshold"
	// KnobObservationSampleRate overrides observation_pipeline.sample_rate.
	KnobObservationSampleRate = "observation_pipeline.sample_rate"
	// KnobSyncAllowance overrides a service's sync_allowance; meaningful per
	// service, since the right value is the chain's block cadence.
	KnobSyncAllowance = "qos.sync_allowance"
	// KnobBatchMaxPayloads overrides concurrency.max_batch_payloads, per
	// service as well as globally.
	KnobBatchMaxPayloads = "batch.max_payloads"
	// KnobBatchMaxConcurrency overrides concurrency.max_batch_concurrency,
	// per service as well as globally.
	KnobBatchMaxConcurrency = "batch.max_concurrency"
	// KnobBatchRejectMessage overrides concurrency.batch_reject_message, per
	// service as well as globally.
	KnobBatchRejectMessage = "batch.reject_message"
	// KnobWSDuplicateMaxShare is the repeat share over which a WebSocket
	// supplier is charged ws_duplicate_notifications, per service as well as
	// globally.
	KnobWSDuplicateMaxShare = "websocket.duplicate_max_share"
	// KnobWSDuplicateMinNotifications is how many notifications a minute a
	// connection needs before its repeat share is judged, per service as well
	// as globally.
	KnobWSDuplicateMinNotifications = "websocket.duplicate_min_notifications"
	// KnobWSDuplicateWindow is how long a generation of the WebSocket
	// duplicate window stays open, per service as well as globally.
	KnobWSDuplicateWindow = "websocket.duplicate_window"
	// KnobWSDuplicateBudget is how many notifications a connection's
	// duplicate windows hold per generation, per service as well as globally.
	KnobWSDuplicateBudget = "websocket.duplicate_budget"
	// KnobWSMaxConnectionsPerClient is how many live WebSocket connections one
	// client address may hold on a replica, per service as well as globally.
	KnobWSMaxConnectionsPerClient = "websocket.max_connections_per_client"
	// KnobWSDenyMessage is the text a WebSocket client reads when the gateway
	// refuses its subscribe or closes a connection holding one, per service
	// as well as globally.
	KnobWSDenyMessage = "websocket.deny_message"
	// KnobWSMaxNotificationsPerSecond is how many supplier notifications a
	// second one client WebSocket connection may draw, per service as well
	// as globally; 0 is no budget.
	KnobWSMaxNotificationsPerSecond = "websocket.max_notifications_per_second"
	// KnobWSBudgetCooldown is how long a client closed over its notification
	// budget is refused new connections to the service, per service as well
	// as globally.
	KnobWSBudgetCooldown = "websocket.budget_cooldown"
	// KnobWSDuplicateMajorShare is the repeat share above which a WebSocket
	// supplier's minute is charged major instead of minor.
	KnobWSDuplicateMajorShare = "websocket.duplicate_major_share"
	// KnobWSDuplicateShareFloor is how far above the service's cleanest party
	// a party's repeat share may sit before ws_duplicate_share charges it.
	KnobWSDuplicateShareFloor = "websocket.duplicate_share_floor"
	// KnobWSDuplicateShareFull is the excess over the cleanest party charged
	// the whole ws_duplicate_share penalty.
	KnobWSDuplicateShareFull = "websocket.duplicate_share_full"
	// KnobThrottleShareFloor is how far above the service's cleanest party a
	// party's throttle share may sit before throttle_share charges it.
	KnobThrottleShareFloor = "reputation.throttle_share_floor"
	// KnobThrottleShareFull is the excess over the cleanest party charged the
	// whole throttle_share penalty.
	KnobThrottleShareFull = "reputation.throttle_share_full"
	// KnobClassShareFloor is how far above the service's cleanest party in a
	// method class a party's failure share there may sit before class_share
	// charges it.
	KnobClassShareFloor = "reputation.class_share_floor"
	// KnobClassShareFull is the excess over the cleanest party charged the
	// whole class_share penalty.
	KnobClassShareFull = "reputation.class_share_full"
	// KnobAutoDrainPeerRatio is how many times its peers' median failure an
	// auto-drain candidate's must be to stand out from the pool.
	KnobAutoDrainPeerRatio = "autodrain.peer_ratio"
	// KnobBlockedMethods is the JSON-RPC methods the gateway refuses instead
	// of relaying, per service as well as globally (package methodfilter).
	KnobBlockedMethods = "relay.blocked_methods"
)

// Knob describes one overridable setting.
type Knob struct {
	// Name is the canonical name, and the path segment the admin API uses.
	Name string `json:"name"`
	// Kind is the value type.
	Kind Kind `json:"kind"`
	// Description is written for whoever is about to change it in a hurry.
	Description string `json:"description"`
	// Min and Max bound the accepted value, inclusive. A submission outside
	// them is refused rather than clamped: an operator who typed 900s for a
	// relay timeout has made a mistake, and silently storing 60s instead would
	// leave them believing the 900.
	Min float64 `json:"min"`
	Max float64 `json:"max"`
	// Unit labels Min/Max for humans. Durations are bounded in milliseconds.
	Unit string `json:"unit"`
	// Require lists what a KindString value must contain, such as the
	// placeholders a message template is rendered from.
	Require []string `json:"require,omitempty"`
	// Validate, when set, refuses a KindString value the length bounds
	// accept but its reader could not act on as the operator meant.
	Validate func(string) error `json:"-"`
}

// Knobs is the registry: every setting that can be overridden at runtime.
//
// Adding one means adding it here AND reading it at the point the value is
// used — see the closures in cmd/sagegw.Build. A knob registered but never read
// is worse than no knob at all.
var Knobs = []Knob{
	{
		Name: KnobBlockedMethods,
		Kind: KindString,
		// A per-service value replaces the global one rather than adding to
		// it, as every knob does: say so, because a list invites the guess.
		Description: "JSON-RPC methods refused instead of relayed, comma-separated: a method name, or a prefix ending in * (\"anvil_*,hardhat_*,evm_mine\"). Case is ignored. A call addressed by URL path (CometBFT's GET /status) is matched on that path. An HTTP request naming one gets 403 with JSON-RPC -32600 and data.blocked_method_rule, and a batch holding one is refused whole; a WebSocket frame gets the same error and is not sent on, on connections already open too. No supplier is asked. A per-service value replaces the global list for that service, it is not added to it. Unset: nothing is blocked. The HTTP half is the method_filter middleware: under a gateway_config.middleware_chain that does not name it, only WebSocket is filtered.",
		Min:         1,
		Max:         4000,
		Unit:        "characters",
		Validate:    methodfilter.Validate,
	},
	{
		Name:        KnobWSDuplicateMajorShare,
		Kind:        KindFloat,
		Description: "Repeat share of a WebSocket supplier's notifications on one connection, over a minute, above which the minute is charged major (feeding the failure rate) instead of minor. Below it and above websocket.duplicate_max_share it stays minor.",
		Min:         0,
		Max:         1,
		Unit:        "share",
	},
	{
		Name:        KnobWSDuplicateShareFloor,
		Kind:        KindFloat,
		Description: "How far a party's WebSocket repeat share may sit above the service's cleanest party before ws_duplicate_share charges every websocket key it has there (sage_party_duplicate_penalty).",
		Min:         0,
		Max:         1,
		Unit:        "share",
	},
	{
		Name:        KnobWSDuplicateShareFull,
		Kind:        KindFloat,
		Description: "The repeat-share excess over the service's cleanest party at which ws_duplicate_share charges its whole -40; linear from websocket.duplicate_share_floor.",
		Min:         0,
		Max:         1,
		Unit:        "share",
	},
	{
		Name:        KnobThrottleShareFloor,
		Kind:        KindFloat,
		Description: "How far a party's throttle share (first attempts answered with an HTTP 429 or a rate-limit error) may sit above the service's cleanest party before throttle_share charges every non-WebSocket key it has there (sage_party_throttle_penalty).",
		Min:         0,
		Max:         1,
		Unit:        "share",
	},
	{
		Name:        KnobThrottleShareFull,
		Kind:        KindFloat,
		Description: "The throttle-share excess over the service's cleanest party at which throttle_share charges its whole -40; linear from reputation.throttle_share_floor.",
		Min:         0,
		Max:         1,
		Unit:        "share",
	},
	{
		Name:        KnobClassShareFloor,
		Kind:        KindFloat,
		Description: "How far a party's failure share in a method class (light, standard, heavy) may sit above the service's cleanest party in that class before class_share charges its keys when selecting for that class (sage_party_class_penalty).",
		Min:         0,
		Max:         1,
		Unit:        "share",
	},
	{
		Name:        KnobClassShareFull,
		Kind:        KindFloat,
		Description: "The class-share excess over the service's cleanest party at which class_share charges its whole -40; linear from reputation.class_share_floor.",
		Min:         0,
		Max:         1,
		Unit:        "share",
	},
	{
		Name:        KnobAutoDrainPeerRatio,
		Kind:        KindFloat,
		Description: "How many times the median failure of the pool's other measured operators an auto-drain candidate's failure must be before it can be drained; below it the candidate is recorded as pool_wide. 0 turns the guard off.",
		Min:         0,
		Max:         100,
		Unit:        "ratio",
	},
	{
		Name: KnobWSDuplicateWindow,
		Kind: KindDuration,
		// The memory lever: the window is held for grading whatever the
		// duplicate flags say (sage_websocket_duplicate_window_entries).
		Description: "How long a generation of the WebSocket duplicate window stays open; a repeat is caught 1-2 windows after the first copy (bsc repeats arrive 1-17s later). Lower it to cut the memory the window holds; 0 keeps only the last 4-8 notifications per subscription.",
		Min:         0,
		Max:         300_000,
		Unit:        "ms",
	},
	{
		Name:        KnobWSMaxConnectionsPerClient,
		Kind:        KindInt,
		Description: "Most live WebSocket connections one client address may hold on a replica; one more is refused with HTTP 429 (sage_websocket_rejected_total, reason client_capacity). The count is the address's across every service, held against the value of the service being opened. 0 removes the cap; websocket_config.max_concurrent_connections still bounds the total.",
		Min:         0,
		Max:         1_000_000,
		Unit:        "connections",
	},
	{
		Name:        KnobWSDuplicateBudget,
		Kind:        KindInt,
		Description: "Notifications one WebSocket connection's duplicate windows may hold per generation, shared across its subscriptions (about 35 bytes each, two generations). Lower it to cap the memory a connection holding many subscriptions costs.",
		Min:         64,
		Max:         1_000_000,
		Unit:        "notifications",
	},
	{
		Name: KnobWSDuplicateMaxShare,
		Kind: KindFloat,
		// A merged mempool feed repeats a little; on mainnet bsc (2026-10-05)
		// the cleanest repeating operator sat at 0.1% and two others at 9%.
		Description: "Share of a WebSocket supplier's notifications on one connection, over a minute, that may be repeats before it is charged a minor ws_duplicate_notifications (ws_duplicate_penalty). Raise it for a chain whose honest feeds repeat more; repeats are dropped from the client whatever this says (ws_drop_duplicates).",
		Min:         0,
		Max:         1,
		Unit:        "share",
	},
	{
		Name:        KnobWSDuplicateMinNotifications,
		Kind:        KindInt,
		Description: "Notifications a WebSocket supplier must push on one connection in a minute before its repeat share is judged (websocket.duplicate_max_share). Below it the minute is not charged: a few repeats on a quiet feed say little.",
		Min:         1,
		Max:         1_000_000,
		Unit:        "notifications",
	},
	{
		Name: KnobBatchMaxPayloads,
		Kind: KindInt,
		// A batch is one client request and len(payloads) upstream relays,
		// each with its own retry and hedge: on mainnet (2026-10-04) an
		// address scanner's batches of 80-110 took eth and bsc from about 100
		// to 4,000 relays a second while client requests stayed flat.
		Description: "Most payloads one JSON-RPC batch may carry; a larger batch is refused whole with HTTP 413 and a -32600 naming the limit (sage_batch_rejected_total), never truncated. Set per service to cap one chain's scanners without touching the others.",
		Min:         1,
		Max:         100_000,
		Unit:        "payloads",
	},
	{
		Name: KnobWSMaxNotificationsPerSecond,
		Kind: KindInt,
		// Closing is the only lever: a supplier bills each push it sends, so
		// a notification dropped here is already paid for.
		Description: "Most supplier subscription notifications a second one client WebSocket connection may draw, averaged over 20s and kept across session rebinds. Over it the supplier leg is closed, then the client with 1008 (websocket.deny_message as the reason when set; sage_websocket_budget_closes_total), and the client address is refused new connections to the service for websocket.budget_cooldown on every replica. 0 is no budget.",
		Min:         0,
		Max:         1_000_000,
		Unit:        "notifications/s",
	},
	{
		Name:        KnobWSBudgetCooldown,
		Kind:        KindDuration,
		Description: "How long a client address closed over websocket.max_notifications_per_second is refused new WebSocket connections to the service, with HTTP 429 and Retry-After (sage_websocket_rejected_total, reason budget_cooldown). Shared through Redis when it is up; read only while the service has a budget. 0 is no cooldown: the client may reconnect at once, with a fresh budget.",
		Min:         0,
		Max:         86_400_000,
		Unit:        "ms",
	},
	{
		Name: KnobWSDenyMessage,
		Kind: KindString,
		// Where else to go is the useful part, and it is the operator's.
		Description: "The message of the JSON-RPC error a WebSocket subscribe gets when ws_deny_pending_transactions or ws_deny_unfiltered_logs refuses it, and the reason of the 1008 close a connection holding one gets at a rebind (cut to 123 bytes there). The error codes stay fixed. Unset: the built-in wording for each.",
		Min:         1,
		Max:         500,
		Unit:        "characters",
	},
	{
		Name: KnobBatchRejectMessage,
		Kind: KindString,
		// What a client refused a batch reads; where to ask for more is the
		// useful part, and it is the operator's, not the code's.
		Description: "The message of the 413 / -32600 a batch over batch.max_payloads gets: {n} is its payload count, {max} the limit. The code and data (max_batch_payloads, payloads) stay fixed for programs; this is for the person reading it.",
		Min:         1,
		Max:         500,
		Unit:        "characters",
		Require:     []string{"{n}", "{max}"},
	},
	{
		Name:        KnobBatchMaxConcurrency,
		Kind:        KindInt,
		Description: "How many of one batch's payloads are relayed at once. A larger batch runs that many at a time and takes longer; it is not refused. Lower it to slow a heavy batch client down rather than refuse it.",
		Min:         1,
		Max:         1_024,
		Unit:        "payloads",
	},
	{
		Name:        KnobRetryMaxRetries,
		Kind:        KindInt,
		Description: "Additional attempts after the first. 0 disables retrying.",
		Min:         0,
		Max:         10,
		Unit:        "attempts",
	},
	{
		Name:        KnobRetryMaxLatency,
		Kind:        KindDuration,
		Description: "Total time budget across attempts; a retry is not started once it is spent. 0 means no budget.",
		Min:         0,
		Max:         120_000,
		Unit:        "ms",
	},
	{
		Name:        KnobHedgeDelay,
		Kind:        KindDuration,
		Description: "How long to wait for the primary before racing a second endpoint. 0 disables hedging.",
		Min:         0,
		Max:         60_000,
		Unit:        "ms",
	},
	{
		Name:        KnobRelayTimeout,
		Kind:        KindDuration,
		Description: "Ceiling on one relay attempt to one endpoint. The request as a whole may take relay_timeout × (max_retries + 1), and each attempt gets a full relay_timeout, as PATH gives it.",
		Min:         100,
		Max:         300_000,
		Unit:        "ms",
	},
	{
		Name:        KnobMaxResponseMB,
		Kind:        KindInt,
		Description: "Largest supplier response a relay will read; a larger one is abandoned and the client gets a 502 (sage_oversized_responses_total). Peak memory for one response is about three times this, twice that with a hedge racing, so raising it for a service that serves giants (a 1.4 GB block_results) needs the pod memory to match.",
		Min:         1,
		Max:         16_384,
		Unit:        "MiB",
	},
	{
		Name: KnobHealthCheckInterval,
		Kind: KindDuration,
		// Written for whoever is about to change it in a hurry, which here
		// means: this is a spend dial, and it is the only one whose cost is
		// paid in relays rather than latency.
		Description: "How often every backend of every service is probed. Each probe is a paid relay, so halving this doubles health-check spend — on the mainnet canary probes were 13.7% of all relay volume at 60s. Raising it trades staleness for spend: an endpoint's health signal is at best this old, and at worst a whole health-check cycle old (see sage_health_check_cycle_seconds, which is the cadence actually being achieved).",
		Min:         1_000,
		Max:         3_600_000,
		Unit:        "ms",
	},
	{
		Name: KnobHealthCheckWorkers,
		Kind: KindInt,
		// The other half of the cadence trade, and the one with a cost that
		// lands on somebody else.
		Description: "Health-check probes in flight at once. Raising it shortens the cycle — the cadence actually achieved is the longer of health_checks.interval and one cycle — but probe concurrency competes with client traffic for the same suppliers. Read sage_health_check_cycle_seconds before and after; a longer interval cuts probe count outright, this only spreads the same probes over less time.",
		Min:         1,
		Max:         512, // healthcheck.MaxProbeWorkers; one ceiling, both paths
		Unit:        "workers",
	},
	{
		Name:        KnobPeerProbeMaxAge,
		Kind:        KindDuration,
		Description: "How long another instance's health-check result (active_health_checks.peer_probe_stream) stands in for this instance's own probe of the same backend. Longer saves more probe relays and trusts older news; 0 means the check's own interval. Only read when a peer stream is configured; the peer_probe_skip flag turns the skipping off entirely.",
		Min:         0,
		Max:         3_600_000,
		Unit:        "ms",
	},
	{
		Name:        KnobMethodBlockTTL,
		Kind:        KindDuration,
		Description: "How long a supplier-attributed method mark (a timeout on one method) keeps that method away from a host. 0 disables marking.",
		Min:         0,
		Max:         86_400_000,
		Unit:        "ms",
	},
	{
		Name:        KnobMethodBlockClientTTL,
		Kind:        KindDuration,
		Description: "How long a client-attributed method mark (a -32601 on a catalogued method) lasts; a host that does not serve a method does not grow it in minutes. 0 means the same as method_blocks.ttl.",
		Min:         0,
		Max:         86_400_000,
		Unit:        "ms",
	},
	{
		Name:        KnobMethodBlockEscalation,
		Kind:        KindInt,
		Description: "Distinct supplier-attributed method marks on one host inside one TTL before the host is blocked for every method. 0 never escalates.",
		Min:         0,
		Max:         100,
		Unit:        "methods",
	},
	{
		Name:        KnobObservationSampleRate,
		Kind:        KindFloat,
		Description: "Fraction of client relays handed to the observation pipeline (ExtractData: heights, chain ids, pruned floors). Health-check probes are always observed. 1 observes everything; lower it if the pipeline's queue drops.",
		Min:         0,
		Max:         1,
		Unit:        "ratio",
	},
	{
		Name:        KnobSyncAllowance,
		Kind:        KindInt,
		Description: "How many blocks behind the perceived head an endpoint may be and still be selected in tier 1 (tier 2 allows twice this). Set per service: the right number is that chain's block cadence. Each service's config value and what applies are under services in GET /admin/tuning/qos.sync_allowance. On an EVM service 0 turns the height filter off.",
		Min:         0,
		Max:         10_000_000,
		Unit:        "blocks",
	},
}

// knobsByName indexes the registry once. Lookups happen on the request path.
var knobsByName = func() map[string]Knob {
	m := make(map[string]Knob, len(Knobs))
	for _, k := range Knobs {
		m[k.Name] = k
	}
	return m
}()

// Lookup returns a knob by name.
func Lookup(name string) (Knob, bool) {
	k, ok := knobsByName[name]
	return k, ok
}

// KnobNames returns every registered name, sorted — for error messages that
// tell the caller what they could have said instead.
func KnobNames() []string {
	return slices.Sorted(maps.Keys(knobsByName))
}

// Value is a parsed knob value. Only the field matching the knob's Kind is
// meaningful; the others are zero.
type Value struct {
	Int   int           `json:"int,omitempty"`
	Dur   time.Duration `json:"-"`
	Float float64       `json:"float,omitempty"`
	// Raw is what the operator typed, kept for display so "250ms" comes back
	// as "250ms" rather than as 250000000.
	Raw string `json:"raw"`
}

// Parse turns a submitted string into a Value, refusing anything the knob's
// kind or bounds do not allow.
func Parse(name, raw string) (Value, error) {
	knob, ok := Lookup(name)
	if !ok {
		return Value{}, fmt.Errorf("unknown knob %q; registered knobs are: %s",
			name, strings.Join(KnobNames(), ", "))
	}

	raw = strings.TrimSpace(raw)
	if raw == "" {
		return Value{}, fmt.Errorf("%s: a value is required", name)
	}

	switch knob.Kind {
	case KindInt:
		n, err := strconv.Atoi(raw)
		if err != nil {
			return Value{}, fmt.Errorf("%s: %q is not a whole number", name, raw)
		}
		if err := checkBounds(knob, float64(n), raw); err != nil {
			return Value{}, err
		}
		return Value{Int: n, Raw: raw}, nil

	case KindDuration:
		d, err := time.ParseDuration(raw)
		if err != nil {
			return Value{}, fmt.Errorf("%s: %q is not a duration (try \"250ms\" or \"3s\")", name, raw)
		}
		if err := checkBounds(knob, float64(d.Milliseconds()), raw); err != nil {
			return Value{}, err
		}
		return Value{Dur: d, Raw: raw}, nil

	case KindFloat:
		f, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			return Value{}, fmt.Errorf("%s: %q is not a number", name, raw)
		}
		if err := checkBounds(knob, f, raw); err != nil {
			return Value{}, err
		}
		return Value{Float: f, Raw: raw}, nil

	case KindString:
		if err := checkBounds(knob, float64(len([]rune(raw))), raw); err != nil {
			return Value{}, err
		}
		for _, want := range knob.Require {
			if !strings.Contains(raw, want) {
				return Value{}, fmt.Errorf("%s: %q must contain %s", name, raw, want)
			}
		}
		if knob.Validate != nil {
			if err := knob.Validate(raw); err != nil {
				return Value{}, fmt.Errorf("%s: %w", name, err)
			}
		}
		return Value{Raw: raw}, nil

	default:
		return Value{}, fmt.Errorf("%s: knob has unknown kind %q", name, knob.Kind)
	}
}

// checkBounds refuses an out-of-range value, naming the range.
func checkBounds(knob Knob, got float64, raw string) error {
	if got < knob.Min || got > knob.Max {
		return fmt.Errorf("%s: %q is outside the accepted range %g–%g %s",
			knob.Name, raw, knob.Min, knob.Max, knob.Unit)
	}
	return nil
}
