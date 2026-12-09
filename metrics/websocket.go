package metrics

import (
	"cmp"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/pokt-network/sage/domain"
	"github.com/pokt-network/sage/qos"
	"github.com/pokt-network/sage/websockets"
)

// WebSocketMetrics exposes what the WebSocket bridges do. Until it existed the
// WS path had no metrics at all: a gateway could hold a thousand dead sockets,
// or none, and the dashboards would look the same.
//
// The series and their labels are listed in docs/metrics.md, generated from
// the collectors below. Per supplier they are keyed by operator (the
// endpoint's registrable domain) and owner (its on-chain owner address).
//
// The per-service series cannot say who is paid for the traffic: every frame
// a supplier pushes is a relay it claims, so a supplier can earn out of all
// proportion to its stake by holding long connections and pushing more
// notifications than its peers. The supplier series are what that is judged
// from, owner included because it is the one identity an operator cannot
// rotate.
//
// Every label is a closed set: service_id is bounded by the configured
// services (as everywhere else), direction and side are the two ends of a
// bridge, initiator is the three parties that can end one, reason is the
// gateway's own refusal reasons, and code is folded by closeCodeLabel.
// operator, owner and topic come from the chain and from clients, so each is
// capped first-seen.
type WebSocketMetrics struct {
	services     *labelPolicy
	operators    *labelPolicy
	owners       *labelPolicy
	topics       *labelPolicy
	connections  *prometheus.GaugeVec
	frames       *prometheus.CounterVec
	bytes        *prometheus.CounterVec
	closes       *prometheus.CounterVec
	unresponsive *prometheus.CounterVec
	rejected     *prometheus.CounterVec
	denied       *prometheus.CounterVec
	blocked      *prometheus.CounterVec
	rules        *labelPolicy
	budgetClosed *prometheus.CounterVec
	rebinds      *prometheus.CounterVec
	stalls       *prometheus.CounterVec
	clientTypes  *prometheus.CounterVec
	openPhases   *prometheus.HistogramVec

	supplierFrames        *prometheus.CounterVec
	supplierNotifications *prometheus.CounterVec
	supplierConnections   *prometheus.GaugeVec
	supplierTenure        *prometheus.HistogramVec
	duplicateGap          *prometheus.HistogramVec
	probes                *prometheus.CounterVec
	subscribeAcks         *prometheus.CounterVec
	headLag               *prometheus.HistogramVec
	headDelay             *prometheus.HistogramVec
	headMismatch          *prometheus.CounterVec
	shareCap              *prometheus.CounterVec
	sessionEndActions     *prometheus.CounterVec
	sessionEndBlocksPast  *prometheus.HistogramVec
	reissued              *prometheus.CounterVec
	retyped               *prometheus.CounterVec
	answers               *prometheus.HistogramVec
}

// Caps for the supplier labels. Operators serving WebSocket number in the
// tens and owners a little more; the caps are headroom. Topics are chosen by
// clients (an EVM subscribe names any string it likes), so that cap is a
// defence, not an estimate.
const (
	maxWSOperatorLabels = 64
	maxWSOwnerLabels    = 128
	maxWSTopicLabels    = 32
)

// NewWebSocketMetrics builds and registers the WebSocket metrics on the
// default registry. knownServices bounds the service_id label.
func NewWebSocketMetrics(knownServices []domain.ServiceID) *WebSocketMetrics {
	m := newWebSocketMetrics(knownServices)
	prometheus.MustRegister(m.connections, m.frames, m.bytes, m.closes, m.unresponsive, m.rejected, m.denied, m.blocked, m.budgetClosed, m.rebinds, m.stalls,
		m.supplierFrames, m.supplierNotifications, m.supplierConnections, m.supplierTenure, m.duplicateGap, m.probes,
		m.subscribeAcks, m.headLag, m.headDelay, m.headMismatch, m.shareCap, m.sessionEndActions, m.sessionEndBlocksPast, m.reissued, m.retyped, m.clientTypes, m.openPhases, m.answers)
	return m
}

func newWebSocketMetrics(knownServices []domain.ServiceID) *WebSocketMetrics {
	supplierLabels := []string{"service_id", "operator", "owner"}
	return &WebSocketMetrics{
		services:  allowedLabel(knownServices),
		operators: cappedLabel(maxWSOperatorLabels),
		owners:    cappedLabel(maxWSOwnerLabels),
		topics:    cappedLabel(maxWSTopicLabels),
		rules:     cappedLabel(maxWSTopicLabels),
		probes: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "sage",
				Name:      "websocket_probes_total",
				Help:      "WebSocket recovery probes, by service and result: ok, other_dialect (answered -32601 method not found: alive but serving another API on that socket, e.g. a Cosmos EVM chain's EVM surface; graded ok), dial_failed (the upgrade was refused or never completed), no_answer (connected, no valid answer in time), invalid (the answer failed relay validation), error_response (a valid relay carrying a JSON-RPC error or no result), behind (an answer naming a head the chain has moved past, with stale_response on; graded major), unresolved (nothing to sign with; not graded). Probes go only to WebSocket endpoints below full reputation, which a connection-only signal gave no way back.",
			},
			[]string{"service_id", "result"},
		),
		supplierFrames: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "sage",
				Name:      "websocket_supplier_frames_total",
				Help:      "Data frames exchanged with a supplier over WebSocket, by service, operator (the endpoint's registrable domain), owner (its on-chain owner address) and direction. Each is a relay the supplier can claim: client_to_endpoint frames are the requests SAGE signed, endpoint_to_client frames the responses and notifications the supplier signed. Frames that failed validation are not counted.",
			},
			append(append([]string(nil), supplierLabels...), "direction"),
		),
		supplierNotifications: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "sage",
				Name:      "websocket_supplier_notifications_total",
				Help:      "Subscription notifications a supplier pushed, by service, operator, owner, topic (what the subscription is for: newHeads, logs, slotSubscribe, …) and grade: ok (for a subscription open on the connection), duplicate (byte-for-byte repeat of one of the subscription's last 8 notifications from that supplier), unsolicited (for a subscription never opened with that supplier). Every notification is a paid relay no client asked for frame by frame; duplicate and unsolicited ones are padding. Graded, never dropped: the client still receives them.",
			},
			append(append([]string(nil), supplierLabels...), "topic", "grade"),
		),
		subscribeAcks: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "sage",
				Name:      "websocket_subscribe_acks_total",
				Help:      "Answers a supplier gave to a subscribe, the client's own or a rebind's replay, by service, operator, owner and outcome: ok (a subscription id), error (a refusal, or an answer with no id: nothing will be delivered). A supplier that accepts connections and refuses subscriptions is paid for the connection and serves nothing.",
			},
			append(append([]string(nil), supplierLabels...), "outcome"),
		),
		headLag: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace: "sage",
				Name:      "websocket_head_lag_blocks",
				Help:      "For each new head a supplier pushed on a newHeads subscription, counted once per operator and block on this pod, how many blocks it was behind the head this pod knows: the higher of the service's block consensus and the newest head any supplier pushed over WebSocket. By service, operator and owner. A supplier feeding a stale node pushes real headers late.",
				Buckets:   []float64{0, 1, 2, 3, 5, 10, 20, 50, 100},
			},
			supplierLabels,
		),
		headDelay: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace: "sage",
				Name:      "websocket_head_delay_seconds",
				Help:      "How long after the first supplier on this pod pushed a block's head this supplier pushed the same block, by service, operator and owner. Only later pushers are observed: the first to push a block has no reading for it, so an operator that is always first, or alone on a service, has an empty histogram rather than a perfect one.",
				Buckets:   []float64{0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30},
			},
			supplierLabels,
		),
		headMismatch: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "sage",
				Name:      "websocket_head_hash_mismatches_total",
				Help:      "Blocks for which a supplier pushed a head whose hash differs from the one most operators pushed for that number, judged 8 blocks later, by service, operator and owner. A reorg makes honest mismatches, so read it as a rate against other operators on the same service, never alone.",
			},
			supplierLabels,
		),
		shareCap: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "sage",
				Name:      "websocket_share_cap_total",
				Help:      "WebSocket supplier placements (opens and rebinds) the ws_share_cap flag was asked about, by service and outcome: bound (it kept the connection off a party that would have held more than half the service's frames on this pod), clear (every vouched party was under), or open (it could not bind: fewer than two vouched fresh parties, no traffic yet, or no party under the cap with the connection added). Nothing is counted while the flag is off.",
			},
			[]string{"service_id", "outcome"},
		),
		retyped: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "sage",
				Name:      "websocket_retyped_frames_total",
				Help:      "Answers a supplier sent over WebSocket as binary frames holding JSON, by service and supplier (operator, owner). JSON-RPC over WebSocket is text, and a browser reads a binary frame as a Blob it cannot JSON.parse; the gateway answers every client in the frame type it asks in, so this counts the supplier's framing whatever the client got. Both relay miners keep the node's frame type, so a supplier counted here has something in its own stack (an old relay miner build, a proxy in front of its nodes) sending binary.",
			},
			supplierLabels,
		),
		reissued: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "sage",
				Name:      "websocket_reissued_total",
				Help:      "Client requests over WebSocket sent again to the next supplier after a rebind instead of leaving the client without an answer, by service, the supplier they left (operator, owner) and reason: rate_limited or quota_exceeded (it refused them), stale (it answered with a head the chain had moved past, with stale_response on), lost (they were in flight when the connection moved for any other cause) or no_answer (none came within the service's relay timeout). Write requests (send, submit, broadcast) are never sent again: the client is answered with an error instead. A request on a bridge with no rebind left, or not tracked (inside a batch, past 256 requests or 256 KiB in flight), is not counted.",
			},
			append(append([]string{}, supplierLabels...), "reason"),
		),
		sessionEndActions: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "sage",
				Name:      "websocket_session_end_actions_total",
				Help:      "What a WebSocket bridge did once its session had ended, by service and action: rebind_next_ready (within grace, the next session was already held; a failed session lookup also reads as held), rebind_grace_elapsed (any rebind taken past the grace period, whether or not the next session was then held: it was taken on whatever the session manager returns), close (the bridge was closed: a rebind already taken for this session end landed on the same session, or the bridge cannot rebind at all). A connection that spent its loss budget still rolls over, since 2026-10-04.",
			},
			[]string{"service_id", "action"},
		),
		sessionEndBlocksPast: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace: "sage",
				Name:      "websocket_session_end_blocks_past",
				Help:      "How many blocks past its session's end height a WebSocket bridge acted on it, by service and action (as in sage_websocket_session_end_actions_total). Anything above the grace period is a bridge that signed relays for a session the chain no longer honours.",
				Buckets:   []float64{0, 1, 2, 3, 5, 10, 11, 15, 20},
			},
			[]string{"service_id", "action"},
		),
		supplierConnections: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Namespace: "sage",
				Name:      "websocket_supplier_connections",
				Help:      "Client WebSocket connections a supplier is currently serving, by service, operator and owner.",
			},
			supplierLabels,
		),
		// No owner label: the reading is per operator and topic, and owners
		// multiply the series for no answer the operator does not give.
		duplicateGap: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace: "sage",
				Name:      "websocket_duplicate_gap_seconds",
				Help:      "For a subscription notification graded duplicate (the same supplier sent it on the same subscription within the last 20-40 seconds, fewer notifications on a very fast feed or a connection holding many subscriptions), how long ago it was first seen, by service, operator and topic. A merged mempool feed (a second node relaying the same transaction) repeats seconds later; an immediate or fixed-period resend is padding. Read it against other operators on the same service and topic before concluding anything.",
				// Out to the window's 40s: past 10s every gap read as 10.
				Buckets: []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 20, 30, 40},
			},
			[]string{"service_id", "operator", "topic"},
		),
		supplierTenure: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace: "sage",
				Name:      "websocket_supplier_tenure_seconds",
				Help:      "How long a supplier served one client WebSocket connection, from bind to rebind or close, by service, operator and owner. The count is connections served. A supplier whose tenures run long relative to its peers on the same service holds more of the frame volume than its selection share explains.",
				Buckets:   []float64{1, 5, 15, 30, 60, 120, 300, 600, 1800, 3600, 7200},
			},
			supplierLabels,
		),
		connections: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Namespace: "sage",
				Name:      "websocket_connections",
				Help:      "Live WebSocket bridges (a client connection plus its supplier connection) by service.",
			},
			[]string{"service_id"},
		),
		frames: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "sage",
				Name:      "websocket_frames_total",
				Help:      "Data frames routed through WebSocket bridges, by service and direction (client_to_endpoint or endpoint_to_client). Control frames (ping, pong, close) are not counted.",
			},
			[]string{"service_id", "direction"},
		),
		bytes: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "sage",
				Name:      "websocket_bytes_total",
				Help:      "Payload bytes routed through WebSocket bridges, by service and direction, measured after processing (the bytes written to the receiving side).",
			},
			[]string{"service_id", "direction"},
		),
		closes: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "sage",
				Name:      "websocket_closes_total",
				Help:      "WebSocket bridges ended, by service, who ended it (client, endpoint, or gateway — a deadline, a processing error, a shutdown) and the close code as determined, before wire sanitisation (1000–1015 verbatim, 3000–3999 as \"registered\", 4000–4999 as \"application\", anything else \"other\"). A 1006 here is a peer that vanished without a close handshake — the wire carried a 1011 in its place, but counting it as 1011 would dress client churn up as server errors.",
			},
			[]string{"service_id", "initiator", "code"},
		),
		unresponsive: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "sage",
				Name:      "websocket_unresponsive_total",
				Help:      "WebSocket bridges closed because one side sent nothing — no data, no pong — for a whole pong wait, by service and the silent side (client or endpoint). An endpoint count is a supplier that went away under a live socket.",
			},
			[]string{"service_id", "side"},
		),
		rebinds: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "sage",
				Name:      "websocket_rebinds_total",
				Help:      "Attempts to replace a lost supplier under a live client connection, by service and result: ok (a new supplier took over and the live subscriptions were replayed), failed (no supplier could be reached; the client was told to reconnect), exhausted (the per-connection rebind limit was already spent), refused (the connection held a subscription the service no longer serves, under ws_deny_pending_transactions or ws_deny_unfiltered_logs; the client was closed with 1008 and nothing was replayed).",
			},
			[]string{"service_id", "result"},
		),
		openPhases: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace: "sage",
				Name:      "websocket_open_seconds",
				Help:      "How long each phase of opening a WebSocket connection took, by service and phase: resolve (choosing the supplier and the session to sign for), dial (the client upgrade and the supplier's WebSocket handshake; a client's first request waits through it), rebind_dial (the handshake with a replacement supplier). Failed dials are included.",
				Buckets:   []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10},
			},
			[]string{"service_id", "phase"},
		),
		answers: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace: "sage",
				Name:      "websocket_answer_seconds",
				Help:      "How long a supplier took to answer a client request over WebSocket, from the request going to the supplier to its answer arriving, by service and operator. Tracked requests only (not inside a batch, within 256 requests or 256 KiB in flight); a request never answered is not here but in ws_no_answer.",
				Buckets:   []float64{0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 20},
			},
			[]string{"service_id", "operator"},
		),
		clientTypes: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "sage",
				Name:      "websocket_client_frame_types_total",
				Help:      "WebSocket connections by service and the frame type of the client's first message: text or binary. Every answer on the connection goes back in that type, whatever the supplier framed it in; binary here is a client that asks in binary frames.",
			},
			[]string{"service_id", "frame_type"},
		),
		stalls: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "sage",
				Name:      "websocket_stalls_total",
				Help:      "Times the stall watchdog fired on a WebSocket bridge, by service: the client held established subscriptions and the supplier delivered nothing for them for the stall timeout, under a socket that still answered pings. Each one is followed by a rebind attempt (or a 1012 without one).",
			},
			[]string{"service_id"},
		),
		rejected: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "sage",
				Name:      "websocket_rejected_total",
				Help:      "WebSocket upgrades the gateway refused before opening a bridge, by service and reason (capacity: the max_concurrent_connections cap was reached; client_capacity: the client address already held websocket.max_connections_per_client; budget_cooldown: the client address was closed over websocket.max_notifications_per_second within websocket.budget_cooldown, on any replica).",
			},
			[]string{"service_id", "reason"},
		),
		denied: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "sage",
				Name:      "websocket_subscriptions_denied_total",
				Help:      "WebSocket subscribes the gateway answered with a JSON-RPC error instead of sending on, by service and topic: a chain-wide feed refused by the service's ws_deny_pending_transactions or ws_deny_unfiltered_logs flag. No supplier saw them.",
			},
			[]string{"service_id", "topic"},
		),
		blocked: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "sage",
				Name:      "websocket_blocked_methods_total",
				Help:      "WebSocket requests the gateway answered with a JSON-RPC error instead of sending on because the service's relay.blocked_methods knob names their method, by service and the list entry that matched. No supplier saw them. The HTTP half is sage_client_requests_total with status=\"403\".",
			},
			[]string{"service_id", "rule"},
		),
		budgetClosed: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "sage",
				Name:      "websocket_budget_closes_total",
				Help:      "WebSocket connections closed with 1008 for drawing more supplier notifications than websocket.max_notifications_per_second, by service and the topic that pushed the most in the window. The supplier leg is closed first; the client address is then refused for websocket.budget_cooldown.",
			},
			[]string{"service_id", "topic"},
		),
	}
}

// BudgetClosed counts a connection closed over its notification budget.
func (m *WebSocketMetrics) BudgetClosed(serviceID domain.ServiceID, topic string) {
	m.budgetClosed.WithLabelValues(m.services.serviceValue(serviceID), m.topics.value(cmp.Or(topic, unknownLabel))).Inc()
}

// SubscriptionDenied counts a subscribe the gateway answered itself.
func (m *WebSocketMetrics) SubscriptionDenied(serviceID domain.ServiceID, topic string) {
	m.denied.WithLabelValues(m.services.serviceValue(serviceID), m.topics.value(topic)).Inc()
}

// MethodBlocked counts a request the gateway answered itself because rule, an
// entry of the service's relay.blocked_methods, names its method.
func (m *WebSocketMetrics) MethodBlocked(serviceID domain.ServiceID, rule string) {
	m.blocked.WithLabelValues(m.services.serviceValue(serviceID), m.rules.value(rule)).Inc()
}

// Rejected counts an upgrade refused before a bridge existed.
func (m *WebSocketMetrics) Rejected(serviceID domain.ServiceID, reason string) {
	m.rejected.WithLabelValues(m.services.serviceValue(serviceID), reason).Inc()
}

// SessionEndAction counts one bridge's action on its ended session and how
// many blocks past the end it was taken. action is a closed set from
// protocol/shannon.
func (m *WebSocketMetrics) SessionEndAction(serviceID domain.ServiceID, action string, blocksPast int64) {
	sid := m.services.serviceValue(serviceID)
	m.sessionEndActions.WithLabelValues(sid, action).Inc()
	m.sessionEndBlocksPast.WithLabelValues(sid, action).Observe(float64(blocksPast))
}

// SupplierReissued counts n client requests sent again to the next
// supplier, by why: rate_limited, quota_exceeded, stale, lost or no_answer.
func (m *WebSocketMetrics) SupplierReissued(serviceID domain.ServiceID, operator, owner, reason string, n int) {
	sid, op, own := m.supplierValues(serviceID, operator, owner)
	m.reissued.WithLabelValues(sid, op, own, reason).Add(float64(n))
}

// SupplierAnswer records how long a supplier took to answer one request.
func (m *WebSocketMetrics) SupplierAnswer(serviceID domain.ServiceID, operator string, took time.Duration) {
	m.answers.WithLabelValues(m.services.serviceValue(serviceID), m.operators.value(operator)).Observe(took.Seconds())
}

// OpenPhase records how long one phase of opening a connection took.
func (m *WebSocketMetrics) OpenPhase(serviceID domain.ServiceID, phase string, took time.Duration) {
	m.openPhases.WithLabelValues(m.services.serviceValue(serviceID), phase).Observe(took.Seconds())
}

// SupplierRetyped counts one JSON answer a supplier framed as binary.
func (m *WebSocketMetrics) SupplierRetyped(serviceID domain.ServiceID, operator, owner string) {
	sid, op, own := m.supplierValues(serviceID, operator, owner)
	m.retyped.WithLabelValues(sid, op, own).Inc()
}

// ForService returns the per-bridge websockets.Observer for one service.
func (m *WebSocketMetrics) ForService(serviceID domain.ServiceID) websockets.Observer {
	return &webSocketServiceObserver{m: m, sid: m.services.serviceValue(serviceID)}
}

// webSocketServiceObserver records one service's bridge events.
type webSocketServiceObserver struct {
	m   *WebSocketMetrics
	sid string
}

var _ websockets.Observer = (*webSocketServiceObserver)(nil)

// Opened counts a bridge that connected both sides.
func (o *webSocketServiceObserver) Opened() {
	o.m.connections.WithLabelValues(o.sid).Inc()
}

// Frame counts one routed data frame and its bytes.
func (o *webSocketServiceObserver) Frame(source websockets.MessageSource, bytes int) {
	dir := directionLabel(source)
	o.m.frames.WithLabelValues(o.sid, dir).Inc()
	o.m.bytes.WithLabelValues(o.sid, dir).Add(float64(bytes))
}

// Unresponsive counts a liveness timeout on one side.
func (o *webSocketServiceObserver) Unresponsive(source websockets.MessageSource) {
	o.m.unresponsive.WithLabelValues(o.sid, source.String()).Inc()
}

// Closed counts the end of a bridge and releases its connection slot.
func (o *webSocketServiceObserver) Closed(initiator websockets.CloseInitiator, code int) {
	o.m.connections.WithLabelValues(o.sid).Dec()
	o.m.closes.WithLabelValues(o.sid, string(initiator), closeCodeLabel(code)).Inc()
}

func directionLabel(source websockets.MessageSource) string {
	if source == websockets.SourceClient {
		return "client_to_endpoint"
	}
	return "endpoint_to_client"
}

// closeCodeLabel folds a close code into a bounded label: the protocol codes
// verbatim, the two application ranges by name, and one bucket for anything
// a peer invents.
func closeCodeLabel(code int) string {
	switch {
	case code >= 1000 && code <= 1015:
		return strconv.Itoa(code)
	case code >= 3000 && code <= 3999:
		return "registered"
	case code >= 4000 && code <= 4999:
		return "application"
	}
	return "other"
}

// Rebound counts one attempt to replace a lost endpoint.
func (o *webSocketServiceObserver) Rebound(result websockets.RebindResult) {
	o.m.rebinds.WithLabelValues(o.sid, string(result)).Inc()
}

// ClientFrameType counts one connection by its client's frame type.
func (o *webSocketServiceObserver) ClientFrameType(frameType string) {
	o.m.clientTypes.WithLabelValues(o.sid, frameType).Inc()
}

// Stalled counts one stall-watchdog verdict.
func (o *webSocketServiceObserver) Stalled() {
	o.m.stalls.WithLabelValues(o.sid).Inc()
}

// supplierValues resolves the capped supplier label values.
func (m *WebSocketMetrics) supplierValues(serviceID domain.ServiceID, operator, owner string) (string, string, string) {
	if owner == "" {
		owner = unknownLabel
	}
	return m.services.serviceValue(serviceID), m.operators.value(operator), m.owners.value(owner)
}

// SupplierBound counts a supplier taking over a client connection: at open,
// or at a rebind onto it.
func (m *WebSocketMetrics) SupplierBound(serviceID domain.ServiceID, operator, owner string) {
	sid, op, own := m.supplierValues(serviceID, operator, owner)
	m.supplierConnections.WithLabelValues(sid, op, own).Inc()
}

// SupplierReleased records the end of a supplier's tenure on a client
// connection: a rebind away from it, or the close.
func (m *WebSocketMetrics) SupplierReleased(serviceID domain.ServiceID, operator, owner string, tenure time.Duration) {
	sid, op, own := m.supplierValues(serviceID, operator, owner)
	m.supplierConnections.WithLabelValues(sid, op, own).Dec()
	m.supplierTenure.WithLabelValues(sid, op, own).Observe(tenure.Seconds())
}

// SupplierFrame counts one data frame exchanged with a supplier.
func (m *WebSocketMetrics) SupplierFrame(serviceID domain.ServiceID, operator, owner string, source websockets.MessageSource) {
	sid, op, own := m.supplierValues(serviceID, operator, owner)
	m.supplierFrames.WithLabelValues(sid, op, own, directionLabel(source)).Inc()
}

// SupplierNotification counts one graded notification. NotificationNone is
// not recorded.
func (m *WebSocketMetrics) SupplierNotification(serviceID domain.ServiceID, operator, owner string, note qos.Notification) {
	if note.Ack != "" {
		sid, op, own := m.supplierValues(serviceID, operator, owner)
		m.subscribeAcks.WithLabelValues(sid, op, own, note.Ack).Inc()
	}
	grade := notificationGrade(note.Kind)
	if grade == "" {
		return
	}
	topic := note.Topic
	if topic == "" {
		topic = unknownLabel
	}
	sid, op, own := m.supplierValues(serviceID, operator, owner)
	tp := m.topics.value(topic)
	m.supplierNotifications.WithLabelValues(sid, op, own, tp, grade).Inc()
	if note.Gap > 0 {
		m.duplicateGap.WithLabelValues(sid, op, tp).Observe(note.Gap.Seconds())
	}
}

func notificationGrade(k qos.NotificationKind) string {
	switch k {
	case qos.NotificationOK:
		return "ok"
	case qos.NotificationDuplicate:
		return "duplicate"
	case qos.NotificationUnsolicited:
		return "unsolicited"
	}
	return ""
}

// Probed counts one WebSocket recovery probe.
func (m *WebSocketMetrics) Probed(serviceID domain.ServiceID, result string) {
	m.probes.WithLabelValues(m.services.serviceValue(serviceID), result).Inc()
}

// NewWebSocketShoppingGauge exposes how many WebSocket clients the relayer's
// client ledger currently flags as shopping for a supplier — reconnecting
// until it lands on one owner, then holding that connection:
//
//	sage_websocket_shopping_clients <count>
//
// A client address cannot be a label; which clients and which owner is in
// GET /admin/websocket/clients?shopping=true.
func NewWebSocketShoppingGauge(count func() int) prometheus.GaugeFunc {
	return prometheus.NewGaugeFunc(
		prometheus.GaugeOpts{
			Namespace: "sage",
			Name:      "websocket_shopping_clients",
			Help:      "WebSocket clients this replica flags as shopping for a supplier over the last one to two hours: at least 5 tenures with other owners closed by the client within 30s, and at least 80% (and 10 minutes) of its connected time with one owner. Every frame is a relay that owner is paid for; which clients and which owner are in GET /admin/websocket/clients?shopping=true.",
		},
		func() float64 { return float64(count()) },
	)
}

// NewWebSocketDuplicateWindowGauge exposes how many notifications the open
// WebSocket bridges' duplicate windows hold on this replica:
//
//	sage_websocket_duplicate_window_entries <count>
func NewWebSocketDuplicateWindowGauge(count func() int) prometheus.GaugeFunc {
	return prometheus.NewGaugeFunc(
		prometheus.GaugeOpts{
			Namespace: "sage",
			Name:      "websocket_duplicate_window_entries",
			Help:      "Notifications the open WebSocket bridges' duplicate windows hold on this replica, about 35 bytes each: the memory the duplicate grade costs. Lower websocket.duplicate_window or websocket.duplicate_budget to shrink it; a window of 0 keeps only the last few notifications per subscription.",
		},
		func() float64 { return float64(count()) },
	)
}

// SupplierHead records one new head a supplier pushed: its lag behind the
// known head and, when another operator pushed the same block, its delay.
func (m *WebSocketMetrics) SupplierHead(serviceID domain.ServiceID, operator, owner string, lagBlocks uint64, delay time.Duration, delayKnown bool) {
	sid, op, own := m.supplierValues(serviceID, operator, owner)
	m.headLag.WithLabelValues(sid, op, own).Observe(float64(lagBlocks))
	if delayKnown {
		m.headDelay.WithLabelValues(sid, op, own).Observe(delay.Seconds())
	}
}

// ShareCap counts one placement the WebSocket share cap was asked about.
// outcome is bound, clear or open.
func (m *WebSocketMetrics) ShareCap(serviceID domain.ServiceID, outcome string) {
	m.shareCap.WithLabelValues(m.services.serviceValue(serviceID), outcome).Inc()
}

// SupplierHeadMismatch counts one block a supplier pushed with a hash other
// operators did not.
func (m *WebSocketMetrics) SupplierHeadMismatch(serviceID domain.ServiceID, operator, owner string) {
	sid, op, own := m.supplierValues(serviceID, operator, owner)
	m.headMismatch.WithLabelValues(sid, op, own).Inc()
}
