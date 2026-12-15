package shannon

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	apptypes "github.com/pokt-network/poktroll/x/application/types"
	servicetypes "github.com/pokt-network/poktroll/x/service/types"
	sessiontypes "github.com/pokt-network/poktroll/x/session/types"
	sharedtypes "github.com/pokt-network/poktroll/x/shared/types"
	sdktypes "github.com/pokt-network/shannon-sdk/types"

	"github.com/pokt-network/sage/config"
	"github.com/pokt-network/sage/domain"
	"github.com/pokt-network/sage/drain"
	"github.com/pokt-network/sage/heuristic"
	"github.com/pokt-network/sage/protocol"
)

// Compile-time interface assertions.
var (
	_ protocol.Relayer          = (*Protocol)(nil)
	_ protocol.EndpointProvider = (*Protocol)(nil)
	_ protocol.SessionManager   = (*Protocol)(nil)
)

// fullNodeIface is the internal interface used by Protocol.
// Using an interface here enables testing without a live full node.
type fullNodeIface interface {
	GetSession(ctx context.Context, serviceID string, appAddr string) (*sessiontypes.Session, error)
	GetApp(ctx context.Context, appAddr string) (*apptypes.Application, error)
	GetCurrentBlockHeight(ctx context.Context) (int64, error)
	GetSharedParams(ctx context.Context) (*sharedtypes.Params, error)
	ValidateRelayResponse(supplierAddr string, responseBz []byte) (*servicetypes.RelayResponse, error)
}

// relaySignerIface is the signing interface, enabling mock injection in tests.
type relaySignerIface interface {
	signRelayRequest(ctx context.Context, req *servicetypes.RelayRequest, app *apptypes.Application) (*servicetypes.RelayRequest, error)
}

// Protocol implements the Shannon relay protocol for SAGE.
// It handles session management, relay signing, HTTP transport, and response validation.
//
// See apps.go for app management (pickApp, getApp, buildOwnedApps) and transport.go
// for HTTP transport details.
type Protocol struct {
	fullNode fullNodeIface
	sessions *sessionManager
	signer   relaySignerIface
	bl       *blacklist
	// overServed excludes a supplier for the rest of a session it refused
	// for over-servicing (overserved.go).
	overServed *overServed
	// sessionLoad counts what each supplier took this session (sessionload.go).
	sessionLoad *sessionLoad
	gatewayAddr string
	// ownedApps maps serviceID → list of app addresses for centralized gateway mode.
	ownedApps map[domain.ServiceID][]string
	// appCache caches Application objects by address to avoid gRPC lookups per relay.
	// See getApp in apps.go for the delegation-lifecycle caveat.
	appCache   sync.Map // appAddr (string) → *apptypes.Application
	httpClient *http.Client
	// grpc carries gRPC relays, which cannot ride the HTTP path.
	grpc *grpcRelayTransport
	// blockedDomains is the operator domain ban. An atomic.Pointer so
	// SetBlockedDomains can swap in a rebuilt list without a lock on the
	// AvailableEndpoints/SendRelay read path. A nil *domainBlocklist (the zero
	// value, and what Load returns before anything is ever Stored) blocks
	// nothing and is nil-safe throughout — see domain_blocklist.go.
	blockedDomains atomic.Pointer[domainBlocklist]
	// drains is the operator-drain store consulted next to blockedDomains in
	// AvailableEndpoints. Nil until SetDrains is called, and nil-safe at the
	// call site — see drain.go.
	drains drain.Store
	// metrics records supplier-attributable events (blacklists, relay miner
	// errors). Never nil — see SetMetrics.
	metrics supplierMetrics
	// responseLimit resolves the response ceiling for a service, in bytes.
	// Nil or non-positive means DefaultMaxResponseBodyBytes — see
	// SetResponseLimit.
	responseLimit func(domain.ServiceID) int64
	// rpcFallbacks is the per-service rpc_type_fallbacks mapping, consulted by
	// endpointURL wherever a relay is addressed. Nil when no service sets one.
	rpcFallbacks rpcFallbackTable
	// Debug probe (debug.go): reference endpoints and the probe's caps.
	debugRefHTTP, debugRefWS map[domain.ServiceID]string
	debugLimits              *debugLimits
	// ruledOut reports an endpoint reputation has ranked out for an RPC type;
	// nil means nothing is. See SetRuledOut.
	ruledOut func(domain.ServiceID, domain.EndpointAddr, domain.RPCType) bool
	// blockedSuppliers and endpointPolicy are operator selection constraints
	// applied alongside the blacklist/drain/domain-ban in endpoints().
	blockedSuppliers blockedSupplierTable
	endpointPolicy   config.EndpointPolicy
	logger           *slog.Logger
}

// New constructs a Protocol from the given configuration.
// Only centralized gateway mode (owned apps) is supported for MVP.
func New(cfg config.Config, logger *slog.Logger) (*Protocol, error) {
	fullNode, err := NewFullNode(cfg.FullNode, logger)
	if err != nil {
		return nil, fmt.Errorf("shannon.New: failed to create full node: %w", err)
	}

	ownedApps, err := buildOwnedApps(fullNode, cfg.Gateway.OwnedAppsPrivateKeys, cfg.Gateway.OwnedAppsAddresses, logger)
	if err != nil {
		return nil, fmt.Errorf("shannon.New: failed to build owned apps map: %w", err)
	}

	configuredServices := make(map[domain.ServiceID]struct{})
	for svcID := range ownedApps {
		configuredServices[svcID] = struct{}{}
	}

	sm := newSessionManager(fullNode, configuredServices, logger)

	signer, err := newRelaySigner(fullNode.pubKeys, cfg.Gateway.GatewayPrivateKeyHex, logger)
	if err != nil {
		return nil, fmt.Errorf("shannon.New: failed to create relay signer: %w", err)
	}

	relayTimeout := cfg.Gateway.Defaults.Timeout.RelayTimeout
	if relayTimeout == 0 {
		relayTimeout = 30 * time.Second
	}

	httpClient := newRelayClient(relayTimeout)

	blockedDomains, err := newDomainBlocklist(cfg.Gateway.BlockedDomains)
	if err != nil {
		return nil, fmt.Errorf("shannon.New: %w", err)
	}
	for _, e := range blockedDomains.entries() {
		logger.Warn("blocked domain configured: no endpoint here will be selected or health-checked",
			"component", "shannon", "domain", e[0], "rpc_type", e[1])
	}

	p := &Protocol{
		fullNode:         fullNode,
		sessions:         sm,
		signer:           signer,
		bl:               newBlacklist(),
		overServed:       newOverServed(),
		sessionLoad:      newSessionLoad(),
		gatewayAddr:      cfg.Gateway.GatewayAddress,
		ownedApps:        ownedApps,
		httpClient:       httpClient,
		grpc:             newGRPCRelayTransport(cfg.Protocol.GRPCMode, httpClient, logger.With("component", "shannon_grpc")),
		rpcFallbacks:     buildRPCFallbacks(cfg.Gateway.AllServices()),
		debugLimits:      newDebugLimits(),
		blockedSuppliers: buildBlockedSuppliers(cfg.Gateway.AllServices()),
		endpointPolicy:   cfg.Gateway.EndpointPolicy,
		logger:           logger.With("component", "shannon_protocol"),
	}
	p.blockedDomains.Store(blockedDomains)
	return p, nil
}

// DefaultMaxResponseBodyBytes is the response ceiling when none is set.
// Reading one response costs about three times its size (the raw bytes, the
// RelayResponse payload, the deserialized body), so 256 MiB is ~768 MiB on a
// pod whose limit on mainnet is 3 GiB.
const DefaultMaxResponseBodyBytes int64 = 256 << 20

// SetResponseLimit installs the per-service response ceiling, read on every
// relay so a tuning override applies without a restart. Call at wire time.
func (p *Protocol) SetResponseLimit(fn func(domain.ServiceID) int64) {
	p.responseLimit = fn
}

// maxResponseBytes is the response ceiling for serviceID.
func (p *Protocol) maxResponseBytes(serviceID domain.ServiceID) int64 {
	if p.responseLimit != nil {
		if n := p.responseLimit(serviceID); n > 0 {
			return n
		}
	}
	return DefaultMaxResponseBodyBytes
}

// readResponse reads a relay response body up to limit bytes. Past the limit
// it stops reading and reports ErrResponseTooLarge rather than allocate: a
// supplier's answer to a wide eth_getLogs or a pocket block_results can run
// past a gigabyte, and one did OOM-kill a mainnet pod on 2026-09-15.
func (p *Protocol) readResponse(serviceID domain.ServiceID, resp *http.Response) ([]byte, error) {
	limit := p.maxResponseBytes(serviceID)
	var body []byte
	var err error
	if resp.ContentLength <= limit {
		body, err = io.ReadAll(io.LimitReader(resp.Body, limit+1))
		if err != nil {
			return nil, domain.NewRelayError(domain.ErrTransport, "failed to read relay response body", err, true)
		}
		// Measured here, where the bytes were actually buffered — including a
		// body about to be rejected, since holding it is what cost the memory.
		// A response refused on its declared Content-Length allocates nothing
		// and is deliberately not observed: a zero beside a gigabyte would
		// flatten the distribution this exists to show. sage_oversized_
		// responses_total counts what crossed the ceiling; this says where the
		// ceiling belongs, which a counter of zero never could.
		p.supplierMetricsRecorder().RecordResponseSize(serviceID, len(body))
	}
	if resp.ContentLength > limit || int64(len(body)) > limit {
		p.supplierMetricsRecorder().RecordOversizedResponse(serviceID)
		p.logger.Warn("SendRelay: supplier response exceeds the response ceiling",
			"service_id", serviceID, "limit_bytes", limit, "content_length", resp.ContentLength)
		return nil, domain.NewRelayError(domain.ErrEndpoint, "upstream response too large",
			fmt.Errorf("%w: over %d bytes", domain.ErrResponseTooLarge, limit), false)
	}
	return body, nil
}

// SendRelay sends a relay for the given service to the specified endpoint.
// Flow: fetch session → look up endpoint → build request → sign → POST → validate → deserialize.
func (p *Protocol) SendRelay(
	ctx context.Context,
	serviceID domain.ServiceID,
	endpointAddr domain.EndpointAddr,
	payload domain.Payload,
) (*domain.Response, error) {
	return p.sendRelay(ctx, serviceID, endpointAddr, payload, nil)
}

// relayEvidence collects what a debug relay needs to prove who served what:
// the signed request and the signed response exactly as they crossed the
// wire, the session they were signed for, and the miner's HTTP status. A
// relay that carries it is evidence-gathering, so it changes no routing state
// or metrics: a failed validation is reported, not blacklisted.
type relayEvidence struct {
	Request    []byte
	Response   []byte
	Session    *sessiontypes.SessionHeader
	HTTPStatus int
}

func (p *Protocol) sendRelay(
	ctx context.Context,
	serviceID domain.ServiceID,
	endpointAddr domain.EndpointAddr,
	payload domain.Payload,
	ev *relayEvidence,
) (*domain.Response, error) {
	start := time.Now()

	appAddr, err := p.pickApp(serviceID)
	if err != nil {
		p.logger.Error("SendRelay: no app available for service",
			"component", "shannon",
			"service_id", serviceID,
			"error", err,
		)
		return nil, domain.NewRelayError(domain.ErrValidation, "no app available for service", err, false)
	}

	session, err := p.sessions.getSession(ctx, string(serviceID), appAddr)
	if err != nil {
		p.logger.Error("SendRelay: failed to get session",
			"component", "shannon",
			"service_id", serviceID,
			"app_addr", appAddr,
			"error", err,
		)
		return nil, domain.NewRelayError(domain.ErrTransport, "failed to get session", err, true)
	}

	endpoints := p.sessions.getOrCreateEndpoints(session)

	ep, ok := endpoints[endpointAddr]
	if !ok {
		// The session rolled over between selection and send: the endpoint was
		// picked from the previous session's list and this one no longer has
		// it. Not a client or supplier fault — no relay was sent — so it is
		// retryable and carries ErrEndpointsStale, which tells Retry to
		// reselect from the fresh session rather than try this list's other
		// (equally stale) members. Warn, not Error: it is an expected race at
		// every session boundary, roughly one per second under load.
		p.logger.Warn("SendRelay: endpoint not in current session (rollover), reselecting",
			"component", "shannon",
			"service_id", serviceID,
			"endpoint_addr", endpointAddr,
			"session_id", session.SessionId,
		)
		return nil, domain.NewRelayError(domain.ErrTransport,
			fmt.Sprintf("endpoint %s not in current session after rollover", endpointAddr),
			domain.ErrEndpointsStale, true)
	}

	url, err := p.endpointURL(serviceID, ep, payload.RPCType())
	if err != nil {
		p.logger.Error("SendRelay: endpoint does not support RPC type",
			"component", "shannon",
			"service_id", serviceID,
			"endpoint_addr", endpointAddr,
			"rpc_type", payload.RPCType(),
			"error", err,
		)
		return nil, domain.NewRelayError(domain.ErrCapability, "endpoint does not support requested RPC type", err, false)
	}

	p.checkKeyURL(serviceID, endpointAddr, payload.RPCType(), url)

	// A banned domain is refused here as well as at selection. Selection is
	// where the ban does its work; this is the guarantee — anything holding an
	// endpoint address from before the ban, or reaching SendRelay by a path
	// that never consulted AvailableEndpoints, still cannot send to it. Not
	// retryable: another attempt at the same endpoint has the same answer.
	if p.blockedDomains.Load().IsBlockedEndpoint(url, ep.Owner(), payload.RPCType()) {
		p.logger.Warn("SendRelay: refusing a blocked domain",
			"component", "shannon",
			"service_id", serviceID,
			"endpoint_addr", endpointAddr,
			"rpc_type", payload.RPCType(),
		)
		return nil, domain.NewRelayError(domain.ErrValidation,
			"endpoint is at a blocked domain", nil, false)
	}

	if ev != nil {
		ev.Session = session.Header
	}

	// Build the HTTP request to embed in the relay payload. The SDK serializes
	// the URL and verb verbatim, and the relay miner replays both against its
	// backend — so a REST or CometBFT path dropped here is a request the
	// backend never sees.
	httpReq, err := http.NewRequestWithContext(ctx, payloadHTTPMethod(payload), payloadURL(url, payload), bytes.NewReader(payload.Bytes()))
	if err != nil {
		return nil, domain.NewRelayError(domain.ErrTransport, "failed to build HTTP request", err, false)
	}
	httpReq.Header.Set("Content-Type", payloadContentType(payload))

	// Serialize the HTTP request into the relay payload format.
	_, payloadBz, err := sdktypes.SerializeHTTPRequest(httpReq)
	if err != nil {
		return nil, domain.NewRelayError(domain.ErrProtocol, "failed to serialize HTTP request", err, false)
	}

	// Build the unsigned relay request with session metadata.
	unsignedReq := &servicetypes.RelayRequest{
		Meta: servicetypes.RelayRequestMetadata{
			SessionHeader:           session.Header,
			SupplierOperatorAddress: ep.Supplier(),
		},
		Payload: payloadBz,
	}

	// Get the app for ring signing (cached to avoid gRPC per relay).
	app, err := p.getApp(ctx, appAddr)
	if err != nil {
		p.logger.Error("SendRelay: failed to fetch app for signing",
			"component", "shannon",
			"service_id", serviceID,
			"app_addr", appAddr,
			"error", err,
		)
		return nil, domain.NewRelayError(domain.ErrProtocol, "failed to fetch app for signing", err, true)
	}

	tSign := time.Now()
	prepareDur := tSign.Sub(start)
	signedReq, err := p.signer.signRelayRequest(ctx, unsignedReq, app)
	if err != nil {
		p.logger.Error("SendRelay: failed to sign relay request",
			"component", "shannon",
			"service_id", serviceID,
			"endpoint_addr", endpointAddr,
			"error", err,
		)
		return nil, domain.NewRelayError(domain.ErrProtocol, "failed to sign relay request", err, false)
	}

	// Marshal the signed relay request to wire format.
	reqBz, err := signedReq.Marshal()
	if err != nil {
		return nil, domain.NewRelayError(domain.ErrProtocol, "failed to marshal relay request", err, false)
	}
	if ev != nil {
		ev.Request = reqBz
	}
	tHTTP := time.Now()
	signDur := tHTTP.Sub(tSign)
	if ev == nil {
		p.sessionLoad.add(serviceID, ep.Supplier(), session.Header.SessionEndBlockHeight)
	}

	// Send the relay. gRPC does not go over the miner's HTTP path: that one
	// rebuilds the request as HTTP/1.1, which a gRPC backend refuses. Only the
	// miner's relay *service* reaches its HTTP/2 backend client.
	// Kept for the validation-failure log below: a supplier returning a
	// non-RelayResponse body is usually relaying a backend failure verbatim,
	// and without the status that error is unattributable. gRPC has no such
	// status of its own — a failure there is already a grpc-status error.
	var respBz []byte
	httpStatus := 0
	if payload.RPCType() == domain.RPCTypeGRPC {
		respBz, err = p.grpc.send(ctx, url, reqBz, payload.RPCType(), p.maxResponseBytes(serviceID))
		if errors.Is(err, domain.ErrResponseTooLarge) {
			// As readResponse answers it: another supplier sends the same
			// bytes, so it is not retried.
			p.supplierMetricsRecorder().RecordOversizedResponse(serviceID)
			p.logger.Warn("SendRelay: supplier response exceeds the response ceiling",
				"service_id", serviceID, "endpoint_addr", endpointAddr)
			return nil, domain.NewRelayError(domain.ErrEndpoint, "upstream response too large", err, false)
		}
		if err != nil {
			p.logger.Error("SendRelay: gRPC relay failed",
				"component", "shannon",
				"service_id", serviceID,
				"endpoint_addr", endpointAddr,
				"url", url,
				"error", err,
			)
			return nil, domain.NewRelayError(domain.ErrTransport, "gRPC relay failed", err, true)
		}
	} else {
		httpResp, err := p.sendHTTP(ctx, url, reqBz, payload.RPCType())
		if err != nil {
			p.logger.Error("SendRelay: HTTP relay failed",
				"component", "shannon",
				"service_id", serviceID,
				"endpoint_addr", endpointAddr,
				"url", url,
				"error", err,
			)
			return nil, domain.NewRelayError(domain.ErrTransport, "HTTP relay failed", err, true)
		}
		defer httpResp.Body.Close()
		httpStatus = httpResp.StatusCode

		respBz, err = p.readResponse(serviceID, httpResp)
		if err != nil {
			return nil, err
		}
		if ev != nil {
			ev.Response, ev.HTTPStatus = respBz, httpStatus
		}

		// A non-2xx status is the relay MINER erroring before it produced a
		// signed RelayResponse (overload -> 503, its own 500, payload too large
		// -> 413): the body is an error page, not a RelayResponse. Do not try to
		// unmarshal it — that fails and blacklisted the supplier for 15 minutes
		// over a transient miner error. Grade it as a retryable endpoint error
		// so retry reaches another supplier and the score records a recoverable
		// penalty (via the score middleware), while the supplier stays in the
		// pool. The client sees the kind, not the status.
		if httpStatus < 200 || httpStatus >= 300 {
			p.logger.Debug("SendRelay: relay miner returned HTTP error",
				"component", "shannon",
				"service_id", serviceID,
				"endpoint_addr", endpointAddr,
				"http_status", httpStatus,
			)
			body := bytes.Clone(respBz[:min(len(respBz), domain.UpstreamBodyMax)])
			if heuristic.IsOverServiced(body) {
				p.markOverServed(serviceID, ep.Addr(), session.Header.SessionEndBlockHeight)
			}
			return nil, domain.NewRelayError(domain.ErrEndpoint, "upstream endpoint unavailable",
				&domain.UpstreamStatusError{Status: httpStatus, Body: body}, true)
		}
	}

	tVerify := time.Now()
	httpDur := tVerify.Sub(tHTTP)

	// Verify the supplier's signature over the response. See
	// FullNode.ValidateRelayResponse: the key is the one belonging to the
	// supplier we selected, which is what makes these bytes attributable.
	relayResp, err := p.fullNode.ValidateRelayResponse(ep.Supplier(), respBz)

	// Read the miner's error report first — it survives a validation failure,
	// and branching on err would discard it. A debug probe records no
	// metrics, so it is left out.
	if ev == nil {
		p.trackRelayMinerError(serviceID, endpointAddr, ep.Supplier(), relayResp)
	}

	if ev != nil && ev.Response == nil {
		ev.Response = respBz
	}
	// An unsigned response carrying the miner's own error report is the
	// miner refusing the relay, not a forged answer: the poktroll relay miner
	// answers over-servicing, an unknown session and its own failures this
	// way, with HTTP 200 and no signature. It used to fail basic validation
	// and blacklist the supplier for 15 minutes: on mainnet (2026-10-02)
	// 41,110 times a day, one blacklisting per report.
	if minerErr := unsignedMinerError(relayResp, err); minerErr != nil {
		if heuristic.MinerOverServiced(minerErr.Codespace, minerErr.Code, minerErr.Message) {
			p.markOverServed(serviceID, ep.Addr(), session.Header.SessionEndBlockHeight)
		}
		return nil, domain.NewRelayError(domain.ErrEndpoint, "relay miner refused the relay", minerErr, true)
	}
	if err != nil {
		if ev != nil {
			return nil, domain.NewRelayError(validationErrorKind(err), "upstream response failed verification", err, true)
		}
		return nil, p.handleValidationFailure(serviceID, endpointAddr, ep.Supplier(), err, "http_status", httpStatus)
	}

	// Deserialize the relay response payload into an HTTP response.
	poktHTTPResp, err := sdktypes.DeserializeHTTPResponse(relayResp.Payload)
	if err != nil {
		return nil, domain.NewRelayError(domain.ErrProtocol, "failed to deserialize relay response", err, false)
	}

	latency := time.Since(start)
	// Guard: even disabled slog.Debug boxes its variadic args (~6 interface
	// allocations per call) — skip entirely unless Debug is active.
	if p.logger.Enabled(ctx, slog.LevelDebug) {
		p.logger.Debug("SendRelay: complete",
			"component", "shannon",
			"service_id", serviceID,
			"endpoint_addr", endpointAddr,
			"http_status", poktHTTPResp.StatusCode,
			"latency_ms", latency.Milliseconds(),
		)
	}

	return &domain.Response{
		Body:           poktHTTPResp.BodyBz,
		HTTPStatusCode: domain.UpstreamStatus(int(poktHTTPResp.StatusCode)),
		Latency:        latency,
		EndpointAddr:   endpointAddr,
		Headers:        grpcResponseHeaders(payload.RPCType(), poktHTTPResp),
		Phases: domain.RelayPhases{
			Prepare: prepareDur,
			Sign:    signDur,
			HTTP:    httpDur,
			Verify:  time.Since(tVerify),
		},
	}, nil
}

// LatestBlockHeight returns the newest chain head the block poller has seen,
// or 0 before the first successful poll — and likewise 0 when no session
// manager is wired, so a heightless Protocol reads as "never expires" rather
// than panicking.
func (p *Protocol) LatestBlockHeight() int64 {
	if p.sessions == nil {
		return 0
	}
	return p.sessions.LatestBlockHeight()
}

// StartBlockPoller starts the background block height poller for session cache invalidation.
func (p *Protocol) StartBlockPoller(ctx context.Context) {
	p.sessions.StartBlockPoller(ctx)
}

// StopBlockPoller stops the background block height poller.
func (p *Protocol) StopBlockPoller() {
	p.sessions.StopBlockPoller()
}

// AvailableEndpoints returns the endpoint addresses for the service/rpcType
// combination that may be handed traffic: registrations that serve the RPC
// type, minus the operator domain ban, the operator drain and the supplier
// blacklist.
func (p *Protocol) AvailableEndpoints(ctx context.Context, serviceID domain.ServiceID, rpcType domain.RPCType) (domain.EndpointAddrList, error) {
	return p.endpoints(ctx, serviceID, rpcType, true, true)
}

// ProbeEndpoints is AvailableEndpoints for health checks: the same exclusions,
// without the reputation half of the rpc_type fallback. A stake ranked out is
// exactly what a probe must keep reaching, or it could never earn its way
// back and the fallback it triggered would never end.
func (p *Protocol) ProbeEndpoints(ctx context.Context, serviceID domain.ServiceID, rpcType domain.RPCType) (domain.EndpointAddrList, error) {
	return p.endpoints(ctx, serviceID, rpcType, true, false)
}

// RegisteredEndpoints returns every registration for the service/rpcType
// combination that serves the RPC type, whether or not it is currently banned,
// drained or blacklisted. It is what a dry-run drain counts against: an
// operator already excluded for another reason would otherwise report zero
// matches, which reads as "no such operator" rather than "already out".
func (p *Protocol) RegisteredEndpoints(ctx context.Context, serviceID domain.ServiceID, rpcType domain.RPCType) (domain.EndpointAddrList, error) {
	return p.endpoints(ctx, serviceID, rpcType, false, false)
}

// endpoints is AvailableEndpoints and RegisteredEndpoints: the session's
// registrations for the RPC type, with the exclusions applied when filtered.
func (p *Protocol) endpoints(ctx context.Context, serviceID domain.ServiceID, rpcType domain.RPCType, filtered, byReputation bool) (domain.EndpointAddrList, error) {
	appAddr, err := p.pickApp(serviceID)
	if err != nil {
		p.logger.Error("AvailableEndpoints: no app for service",
			"component", "shannon",
			"service_id", serviceID,
			"error", err,
		)
		return nil, fmt.Errorf("AvailableEndpoints: %w", err)
	}

	endpoints, err := p.sessions.getEndpoints(ctx, string(serviceID), appAddr)
	if err != nil {
		// Debug, not error: the session manager already reported the cause
		// once, and this path runs every health-check cycle for every service
		// — a service with no suppliers on the network would otherwise log
		// the same failure twice every 30 seconds for as long as it lasts.
		p.logger.Debug("AvailableEndpoints: failed to get session endpoints",
			"component", "shannon",
			"service_id", serviceID,
			"app_addr", appAddr,
			"error", err,
		)
		return nil, fmt.Errorf("AvailableEndpoints: %w", err)
	}

	// Filter by RPC type support, operator domain ban, operator drain and
	// blacklist in one pass — no intermediate map.
	//
	// The ban and the drain are applied here, at the one place endpoints are
	// handed out, so they cover relay selection (and therefore retry, hedge
	// and batch), WebSocket bind and health checks without each of them
	// knowing either exists.
	// rpc_type_fallbacks is a pool-level switch, as in PATH: the fallback
	// type is used only when no supplier in the session staked the requested
	// one. Applied per supplier it would add REST-only suppliers to a
	// json_rpc pool that has plenty of json_rpc ones — which on mainnet
	// answered tron JSON-RPC with 405 from their REST root.
	var fallback domain.RPCType
	if rpcType != domain.RPCTypeUnknown {
		fallback = p.rpcFallbacks.resolve(serviceID, rpcType)
	}
	lookupType := rpcType
	if fallback != "" && !anyStakes(endpoints, rpcType) {
		lookupType = fallback
	}

	blockedDomains := p.blockedDomains.Load()
	var blacklisted, blocked, drained, supplierBlocked, policyRejected, overServedOut int
	// collect is one pass over the session for lookupType. skipStakers leaves
	// out the suppliers that staked the requested type, for the fallback pool
	// built when those are all unusable: their own URL is what endpointURL
	// would dial, and it is the one that failed.
	collect := func(lookupType domain.RPCType, skipStakers bool) (result, benched domain.EndpointAddrList) {
		blacklisted, blocked, drained, supplierBlocked, policyRejected, overServedOut = 0, 0, 0, 0, 0, 0
		result = make(domain.EndpointAddrList, 0, len(endpoints))
		for addr, ep := range endpoints {
			url := ""
			if rpcType != domain.RPCTypeUnknown {
				if skipStakers {
					if _, err := ep.GetURL(rpcType); err == nil {
						continue
					}
				}
				u, err := ep.GetURL(lookupType)
				if err != nil {
					continue
				}
				url = u
			} else {
				url = ep.PublicURL()
			}
			if !filtered {
				result = append(result, addr)
				continue
			}
			if blockedDomains.IsBlockedEndpoint(url, ep.Owner(), rpcType) {
				blocked++
				continue
			}
			if d := p.drains; d != nil && d.Drained(serviceID, operatorOf(url), rpcType) {
				drained++
				continue
			}
			if p.blockedSuppliers.blocked(serviceID, ep.Supplier()) {
				supplierBlocked++
				continue
			}
			if policyRejects(p.endpointPolicy, url) {
				policyRejected++
				continue
			}
			if p.overServed != nil && ep.Session() != nil && ep.Session().Header != nil &&
				p.overServed.excluded(serviceID, ep.Supplier(), ep.Session().Header.SessionEndBlockHeight) {
				overServedOut++
				continue
			}
			if p.bl.IsBlacklisted(serviceID, ep.Supplier()) {
				blacklisted++
				benched = append(benched, addr)
				continue
			}
			result = append(result, addr)
		}
		return result, benched
	}
	result, benched := collect(lookupType, false)

	// The fallback also covers stakes that exist but cannot serve: every one
	// excluded (drained, banned, blacklisted) or ranked out by reputation. On
	// mainnet persistence (2026-09-26) the only comet_bft stakes answered 503
	// to every request for at least 48h — 55% of the service's requests
	// failed — while the json_rpc stakes serve the same CometBFT calls, which
	// is where PATH sent them. Decided only from exclusions and recorded
	// scores: an endpoint nothing has scored yet is not ruled out, or a pod
	// fresh from boot would divert a healthy pool.
	if filtered && fallback != "" && lookupType == rpcType && p.unusable(serviceID, rpcType, result, byReputation) {
		// collect resets the counters; an empty fallback keeps the first
		// pass, so its counters are put back rather than the pass rerun.
		counts := [...]int{blacklisted, blocked, drained, supplierBlocked, policyRejected}
		if fb, fbBenched := collect(fallback, true); len(fb) > 0 {
			result, benched = fb, fbBenched
		} else {
			blacklisted, blocked, drained, supplierBlocked, policyRejected = counts[0], counts[1], counts[2], counts[3], counts[4]
		}
	}

	// The blacklist ranks a supplier out; it must not empty the pool. On
	// mainnet (2026-09-15) a burst of signature failures blacklisted every
	// comet_bft supplier of persistence and shentu for the full 15 minutes,
	// and every request failed for that long while the suppliers were up.
	// When nothing else is left, the blacklisted ones are served — the same
	// rule the pool-collapse guard and the drain's last-operator check keep.
	if filtered && len(result) == 0 && len(benched) > 0 {
		p.logger.Warn("AvailableEndpoints: every eligible supplier is blacklisted; serving them rather than none",
			"component", "shannon", "service_id", serviceID, "rpc_type", rpcType, "endpoints", len(benched))
		result = benched
	}

	if p.logger.Enabled(ctx, slog.LevelDebug) {
		p.logger.Debug("AvailableEndpoints: result",
			"component", "shannon",
			"service_id", serviceID,
			"rpc_type", rpcType,
			"available", len(result),
			"blacklisted", blacklisted,
			"blocked_domain", blocked,
			"drained", drained,
			"blocked_supplier", supplierBlocked,
			"policy_rejected", policyRejected,
			"over_served", overServedOut,
		)
	}

	return result, nil
}

// ConfiguredServices returns the set of service IDs this protocol is configured for.
func (p *Protocol) ConfiguredServices() map[domain.ServiceID]struct{} {
	return p.sessions.ConfiguredServices()
}

// IsReady returns true if the protocol is ready to handle requests.
func (p *Protocol) IsReady(ctx context.Context) bool {
	return p.sessions.IsReady(ctx)
}

// SessionLayerReady reports the verdict of the last readiness read without
// asking the full node again, for the gauge that carries it. False with no
// session manager wired, the same way LatestBlockHeight reads 0.
func (p *Protocol) SessionLayerReady() bool {
	if p.sessions == nil {
		return false
	}
	return p.sessions.SessionLayerReady()
}

// EndpointURLFor implements protocol.URLResolver: the URL a relay of
// serviceID and rpcType to endpoint dials, from the supplier's stake in that
// service's current session. No fallback: an endpoint that does not stake
// the type answers false, and the caller falls back to the address's own
// host.
func (p *Protocol) EndpointURLFor(serviceID domain.ServiceID, endpoint domain.EndpointAddr, rpcType domain.RPCType) (string, bool) {
	ep, ok := p.sessions.lookupEndpoint(serviceID, endpoint)
	return faceURL(ep, ok, rpcType)
}

// ReputationURLFor is the URL reputation keys a face by. Its key function
// carries no service, so it finds the address in any service's session; where
// that names another service's host, sage_reputation_key_mismatch_total
// counts it (checkKeyURL).
func (p *Protocol) ReputationURLFor(endpoint domain.EndpointAddr, rpcType domain.RPCType) (string, bool) {
	ep, ok := p.sessions.lookupAnyEndpoint(endpoint, rpcType)
	return faceURL(ep, ok, rpcType)
}

func faceURL(ep *endpoint, ok bool, rpcType domain.RPCType) (string, bool) {
	if !ok {
		return "", false
	}
	url, err := ep.GetURL(rpcType)
	if err != nil || url == "" {
		return "", false
	}
	return url, true
}

// checkKeyURL counts a relay whose reputation key names a URL other than the
// one it dials (sage_reputation_key_mismatch_total). Reputation keys a face
// by ReputationURLFor, which finds the address in any service's session; the
// relay dials the URL in this service's. Where the two differ, a failure here
// moves the score of a host that never received the relay. Expected never to
// count: a count is a bug in endpoint identity.
func (p *Protocol) checkKeyURL(serviceID domain.ServiceID, endpointAddr domain.EndpointAddr, rpcType domain.RPCType, dialed string) {
	if keyURL, ok := p.ReputationURLFor(endpointAddr, rpcType); ok && keyURL != dialed {
		p.supplierMetricsRecorder().RecordKeyMismatch(serviceID, rpcType)
	}
}

// markOverServed excludes ep's supplier from serviceID for the rest of the
// session ending at sessionEnd (overServed), counts each new exclusion, and
// records what the supplier took this session against its peers.
func (p *Protocol) markOverServed(serviceID domain.ServiceID, ep domain.EndpointAddr, sessionEnd int64) {
	if p.overServed == nil {
		return
	}
	if p.overServed.mark(serviceID, ep.Supplier(), sessionEnd) {
		p.supplierMetricsRecorder().RecordOverServedExclusion(serviceID)
		if r, ok := p.sessionLoad.ratio(serviceID, ep.Supplier(), sessionEnd); ok {
			p.supplierMetricsRecorder().RecordOverServedLoad(serviceID, ep.Operator(), r)
		}
	}
}
