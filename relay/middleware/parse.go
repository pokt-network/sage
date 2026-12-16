// Package middleware provides composable relay middleware for the SAGE gateway.
package middleware

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/semaphore"

	"github.com/pokt-network/sage/config"
	"github.com/pokt-network/sage/domain"
	"github.com/pokt-network/sage/qos"
	"github.com/pokt-network/sage/relay"
)

// serviceIDHeader is the HTTP header used to specify the target service.
const serviceIDHeader = "Target-Service-Id"

// cometBFTPaths are known CometBFT RPC endpoint path prefixes and exact paths.
var cometBFTPaths = []string{
	"/status",
	"/health",
	"/block",
	"/block_results",
	"/blockchain",
	"/broadcast_tx",
	"/commit",
	"/consensus_state",
	"/dump_consensus_state",
	"/genesis",
	"/net_info",
	"/num_unconfirmed_txs",
	"/tx",
	"/tx_search",
	"/unconfirmed_txs",
	"/validators",
	"/abci_info",
	"/abci_query",
}

// cosmosPaths are known Cosmos REST API path prefixes.
var cosmosPaths = []string{
	"/cosmos/",
	"/ibc/",
}

// ParseOptions carries what Parse needs from config. Every field has a
// working zero value.
type ParseOptions struct {
	// RPCTypes reports the RPC types a service declares in config, so a
	// request to a REST-capable service on a path that is not a JSON-RPC
	// entry point is classified REST; nil means nothing is known and an
	// unrecognised path defaults to JSON-RPC.
	RPCTypes func(domain.ServiceID) []string
	// MaxBodyBytes reports the request body cap, read per request so a config
	// apply moves it. Nil, or a result <= 0, takes DefaultMaxBodyBytes.
	MaxBodyBytes func() int64
	// Services are the configured services, the ones Validate accepts. A
	// request naming any other gets unknownServiceBodyCap instead of
	// MaxBodyBytes: Validate refuses it only after the body is read, so the
	// full cap was memory anyone could have held by naming a service that
	// does not exist. Empty means nothing is known and every service gets
	// the full cap, as Validate checks nothing then.
	Services []config.ServiceConfig
}

// unknownServiceBodyCap is what is read of a request to an unconfigured
// service: enough for Validate to answer it in its own framing with its id.
const unknownServiceBodyCap = 64 << 10

// rpcTypeHeader is the request header a client uses to say which surface it
// is addressing, ahead of any detection. PATH reads the same header.
const rpcTypeHeader = "RPC-Type"

// Parse returns a middleware that reads the Target-Service-Id header, looks up
// the QoS plugin, detects the RPC type, and calls plugin.ParseRequest to
// extract payloads. It sets ctx.ServiceID, ctx.RPCType, ctx.Plugin, and
// ctx.Payloads.
func Parse(registry *qos.Registry, opts ParseOptions) relay.Middleware {
	rpcTypes := opts.RPCTypes
	known, available := indexServices(opts.Services)
	return func(next relay.Handler) relay.Handler {
		return relay.HandlerFunc(func(ctx *relay.Context) error {
			// Extract service ID.
			serviceID := ctx.HTTPRequest.Header.Get(serviceIDHeader)
			if serviceID == "" {
				return rejectRequest(ctx, nil, http.StatusBadRequest, domain.ErrValidation,
					"missing "+serviceIDHeader+" header", nil, nil)
			}
			ctx.ServiceID = domain.ServiceID(serviceID)

			// Look up QoS plugin.
			plugin := registry.Get(ctx.ServiceID)
			ctx.Plugin = plugin

			// Read the body once, bounded; the same slice is shared by RPC type
			// detection and plugin parsing (plugins must not re-read req.Body).
			maxBody := DefaultMaxBodyBytes
			if opts.MaxBodyBytes != nil {
				if n := opts.MaxBodyBytes(); n > 0 {
					maxBody = n
				}
			}
			unknown := len(known) > 0 && !known[ctx.ServiceID]
			if unknown {
				maxBody = min(maxBody, unknownServiceBodyCap)
			}
			body, release, err := readBody(ctx.Ctx, ctx.HTTPRequest, maxBody)
			defer release()
			if err != nil {
				switch {
				case errors.Is(err, errBodyTooLarge) && unknown:
					return rejectUnknownService(ctx, available)
				case errors.Is(err, errBodyTooLarge):
					return rejectRequest(ctx, nil, http.StatusRequestEntityTooLarge, domain.ErrValidation,
						fmt.Sprintf("request body exceeds %d bytes", maxBody), err, nil)
				case errors.Is(err, errLargeBodiesBusy):
					if ctx.Writer != nil {
						ctx.Writer.SetHeader("Retry-After", "1")
					}
					return rejectRequest(ctx, nil, http.StatusServiceUnavailable, domain.ErrRateLimit,
						"too many large request bodies in flight, retry shortly", err, nil)
				}
				return rejectRequest(ctx, nil, http.StatusBadRequest, domain.ErrValidation,
					"failed to read request body", err, nil)
			}

			// Detection runs even when a header will override it: a client
			// that says what it is sending is the only ground truth the
			// detector is ever graded against, and the comparison is what
			// sage_rpc_type_mismatch_total{reason="header"} counts.
			ctx.RPCTypeDetected = detectRPCType(ctx.HTTPRequest, body, declaredRPCTypes(rpcTypes, ctx.ServiceID))
			// A plugin that knows its chain's surfaces refines the generic
			// answer: the cosmos plugin decides which declared type a
			// CometBFT request travels as. Its answer is what ParseRequest
			// types the payload with, so the type is one from here on.
			if classifier, ok := plugin.(qos.RPCTypeClassifier); ok {
				ctx.RPCTypeDetected = classifier.ClassifyRPCType(ctx.HTTPRequest, body, ctx.RPCTypeDetected)
			}

			// The client's own declaration wins over detection: a REST call
			// whose body happens to look like JSON-RPC is still REST if the
			// caller says so. An unknown value is refused rather than ignored —
			// silently detecting instead would hand the request to the wrong
			// surface and make the header look honoured.
			if declared := ctx.HTTPRequest.Header.Get(rpcTypeHeader); declared != "" {
				rt, ok := domain.ParseRPCType(declared)
				if !ok {
					return rejectRequest(ctx, body, http.StatusBadRequest, domain.ErrValidation,
						fmt.Sprintf("invalid %s header value %q", rpcTypeHeader, declared), nil,
						map[string]any{"allowed_rpc_types": domain.AllRPCTypes()})
				}
				ctx.RPCType = rt
				ctx.RPCTypeSource = relay.RPCTypeSourceHeader
			} else {
				ctx.RPCType = ctx.RPCTypeDetected
				ctx.RPCTypeSource = relay.RPCTypeSourceDetected
			}

			// A JSON-RPC member given twice is two requests in one body: SAGE
			// would read one, the node another (qos.AmbiguousEnvelope). Refused
			// for every service, plugin or not, and whatever type was declared:
			// the plugins read "method" from the body without asking the type,
			// so an RPC-Type header must not be a way past this.
			if ctx.RPCType != domain.RPCTypeGRPC {
				if member := qos.AmbiguousEnvelope(body); member != "" {
					return rejectRequest(ctx, body, http.StatusBadRequest, domain.ErrValidation,
						fmt.Sprintf("invalid request: JSON-RPC member %q appears more than once", member), nil, nil)
				}
			}

			// Parse request via plugin if available.
			if plugin != nil {
				payloads, err := plugin.ParseRequest(ctx.Ctx, ctx.HTTPRequest, body, ctx.RPCType)
				if err != nil {
					// The plugin's reason is SAGE-written ("batch array is
					// empty", "missing method") and is the one thing the
					// client needs to fix its request; it used to reach only
					// the log.
					return rejectRequest(ctx, body, http.StatusBadRequest, domain.ErrValidation,
						"invalid request: "+domain.ClientMessage(err), err, nil)
				}
				ctx.Payloads = payloads
			} else {
				// No plugin: wrap the raw body as a single payload, keeping the
				// path and verb so non-JSON-RPC requests still reach the right
				// backend route.
				ctx.Payloads = []domain.Payload{
					domain.NewPayload(body, ctx.RPCType, "").
						WithHTTP(ctx.HTTPRequest.URL.RequestURI(), ctx.HTTPRequest.Method),
				}
			}

			return next.HandleRelay(ctx)
		})
	}
}

// jsonRPCEntryPaths are the paths at which a request is JSON-RPC even on a
// REST-capable service. Everything else on such a service is that chain's REST
// (or CometBFT, caught earlier). "/" is the conventional JSON-RPC endpoint;
// "/jsonrpc" is TRON's, and harmless elsewhere.
var jsonRPCEntryPaths = map[string]bool{"/": true, "": true, "/jsonrpc": true}

// detectRPCType determines the RPC type from an HTTP request and its
// already-read body. declared is the set of RPC types the target service
// lists, nil when unknown. When it lists "rest", a path-addressed request is
// that chain's native REST surface unless the path belongs to a surface the
// service also declares: a JSON-RPC entry point with json_rpc declared, a
// CometBFT path with comet_bft declared.
//
// The default for an unrecognised request used to be JSON-RPC unconditionally,
// which is an EVM assumption: it misrouted every chain-native REST namespace
// (TRON /wallet, Pocket /poktroll) to JSON-RPC suppliers. See
// docs/design/specs/2026-08-31-rpc-type-classification-design.md. The path
// tables themselves made the same assumption on a REST-only service: GET / and
// GET /health on pretty-charts (2026-09-14) were called json_rpc and
// comet_bft, types it does not declare, and refused 400 before the relay.
func detectRPCType(req *http.Request, body []byte, declared map[string]bool) domain.RPCType {
	serviceDeclaresREST := declared["rest"]
	// WebSocket upgrade.
	if isWebSocketUpgrade(req) {
		return domain.RPCTypeWebSocket
	}

	// gRPC announces itself by media type. Checked before the path tables
	// because a gRPC method path (/cosmos.bank.v1beta1.Query/Params) resembles
	// nothing in them — note "/cosmos." is not the "/cosmos/" REST prefix.
	if isGRPCContentType(req.Header.Get("Content-Type")) {
		return domain.RPCTypeGRPC
	}

	// A JSON-RPC envelope in the body is self-identifying and wins on any
	// chain, even a REST-capable one: an EVM-compatible Cosmos chain answers
	// JSON-RPC at its root.
	if req.Method == http.MethodPost {
		trimmed := bytes.TrimSpace(body)
		if len(trimmed) > 0 {
			if trimmed[0] == '{' && bytes.Contains(trimmed, []byte(`"jsonrpc"`)) {
				return domain.RPCTypeJSONRPC
			}
			// A batch array is a JSON-RPC batch.
			if trimmed[0] == '[' {
				return domain.RPCTypeJSONRPC
			}
		}
	}

	path := req.URL.Path

	// CometBFT paths — a distinct surface with well-known paths, checked
	// before the REST default so a Cosmos chain's /status is not called REST.
	// Not on a REST service that does not declare comet_bft: its /health is
	// its own REST route.
	if !serviceDeclaresREST || declared["comet_bft"] {
		for _, p := range cometBFTPaths {
			if path == p || strings.HasPrefix(path, p+"/") {
				return domain.RPCTypeCometBFT
			}
		}
	}

	// A REST-capable service, addressed by a path that is not a JSON-RPC entry
	// point, is that chain's REST surface — /cosmos/, /ibc/, /wallet/,
	// /poktroll/, and anything else, without a per-chain table. The entry
	// points too, when the service does not declare json_rpc.
	if serviceDeclaresREST && (!jsonRPCEntryPaths[path] || !declared["json_rpc"]) {
		return domain.RPCTypeREST
	}

	// The standard Cosmos REST prefixes still classify REST even when the
	// service's declared types are unknown (nil resolver): a request that
	// unmistakably names the Cosmos REST gateway should not become JSON-RPC.
	for _, p := range cosmosPaths {
		if strings.HasPrefix(path, p) {
			return domain.RPCTypeREST
		}
	}

	return domain.RPCTypeJSONRPC
}

// declaredRPCTypes is the set of RPC types the service lists. A nil resolver
// or an unconfigured service yields nil, which keeps the JSON-RPC default.
// ponytail: a map per request; precompute per service if Parse shows up in
// sage_stage_seconds_total.
func declaredRPCTypes(rpcTypes func(domain.ServiceID) []string, svc domain.ServiceID) map[string]bool {
	if rpcTypes == nil {
		return nil
	}
	types := rpcTypes(svc)
	if len(types) == 0 {
		return nil
	}
	set := make(map[string]bool, len(types))
	for _, t := range types {
		set[t] = true
	}
	return set
}

// isGRPCContentType reports whether a media type is gRPC in any framing:
// native "application/grpc" and the gRPC-Web variants share the prefix. Which
// framing SAGE then uses toward the supplier is a transport decision, not this
// one — see protocol/shannon/grpc.go.
func isGRPCContentType(contentType string) bool {
	// Strip any parameters ("application/grpc-web+proto; charset=utf-8").
	if i := strings.IndexByte(contentType, ';'); i >= 0 {
		contentType = contentType[:i]
	}
	contentType = strings.ToLower(strings.TrimSpace(contentType))

	const prefix = "application/grpc"
	if !strings.HasPrefix(contentType, prefix) {
		return false
	}
	// Bare "application/grpc", an encoding suffix ("+proto", "+json"), or the
	// gRPC-Web family ("-web", "-web-text"). A type that merely begins with the
	// same letters is a different media type, not a gRPC framing.
	rest := contentType[len(prefix):]
	return rest == "" || rest[0] == '+' || strings.HasPrefix(rest, "-web")
}

// isWebSocketUpgrade returns true if the request is a WebSocket upgrade.
func isWebSocketUpgrade(req *http.Request) bool {
	return strings.EqualFold(req.Header.Get("Upgrade"), "websocket") &&
		strings.Contains(strings.ToLower(req.Header.Get("Connection")), "upgrade")
}

// DefaultMaxBodyBytes bounds request bodies when config sets no cap. It is
// PATH's default, so a batch that PATH accepts is accepted here; the 1 MiB
// this used to be turned large batches into 400s that only SAGE produced.
// Config: router_config.max_request_body_bytes.
const DefaultMaxBodyBytes int64 = 75 << 20 // 75 MiB

// maxPresizedBody is the largest Content-Length a buffer is sized to before
// the body arrives. The header is the client's claim: sized to it, a request
// that declares the cap and sends nothing holds the cap in memory for the
// whole read timeout. A larger body grows its buffer as it is received.
const maxPresizedBody = 64 << 10

// errBodyTooLarge is the cause when a body exceeds the cap, so the rejection
// can be a 413 rather than the 400 a body that failed to read gets.
var errBodyTooLarge = errors.New("request body too large")

// readDeclaredLength reads a body whose length Content-Length already states,
// into a buffer sized to exactly that. Returns nil — not an error — when the
// header offers nothing usable, or claims more than maxPresizedBody, meaning
// the caller should read until EOF instead.
//
// It exists because bytes.Buffer.ReadFrom insists on bytes.MinRead (512) bytes
// of headroom before every read. A JSON-RPC request is an order of magnitude
// smaller than that, so the padding, not the body, was the allocation — on
// every relay.
//
// Content-Length is a claim, not a guarantee. net/http stops a server request
// body at the declared length, but this is reachable with any *http.Request, so
// a short body is returned at its real length and a long one is read to the end
// rather than silently truncated.
func readDeclaredLength(contentLength int64, r io.Reader, maxBodyBytes int64) ([]byte, error) {
	if contentLength <= 0 || contentLength > min(maxBodyBytes, maxPresizedBody) {
		return nil, nil
	}

	data := make([]byte, contentLength)
	read, err := io.ReadFull(r, data)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return nil, err
	}
	data = data[:read]

	// One byte past the promise. Stack-allocated, so the common answer — there
	// is nothing more — costs nothing.
	var probe [1]byte
	switch n, err := r.Read(probe[:]); {
	case n > 0:
		// The body is longer than it claimed. Hand the already-read prefix back
		// to the buffer path so the size limit still applies to the whole thing.
		rest, restErr := io.ReadAll(r)
		if restErr != nil {
			return nil, restErr
		}
		return append(append(data, probe[0]), rest...), nil
	case err != nil && !errors.Is(err, io.EOF):
		return nil, err
	}

	return data, nil
}

// The per-request cap bounds one body, not how many are held at once: at the
// 75 MiB default about fourteen uploads fill a 1 GiB pod. So a body past
// largeBodyThreshold reserves what it has read out of largeBodyBudget: the
// threshold once it has read that much, then a largeBodyChunk before each one
// is read. It keeps the reservation until the request is answered. A body
// under the threshold, which is every ordinary relay, reserves nothing.
//
// The reservation follows the bytes that arrived, never the Content-Length:
// the length is the client's claim, and a connection that declared the cap,
// sent a megabyte and stalled would hold the claim for the whole read timeout.
// A stalled connection holds what it sent, rounded up to one chunk.
//
// A request that finds the budget spent waits for it, up to largeBodyWait over
// the whole body, then is answered 503 and gives back what it held.
const (
	largeBodyThreshold = 1 << 20
	// What a body reserves ahead of the bytes. At a whole threshold a
	// connection that sent the threshold and stalled held twice what it sent.
	largeBodyChunk = 64 << 10
	// shortcut: a fixed 128 MiB, sized for a 1 GiB pod (bodies are copied into
	// the signed relay, so count each about three times). Make it config when
	// a deployment runs with different memory.
	//
	// shortcut: uploads that together pass the budget each hold a part of it
	// and wait on the others, until largeBodyWait sheds them one at a time;
	// none is admitted whole ahead of the rest. Order them (the oldest body
	// reserves first) if honest large uploads ever fill the budget.
	//
	// shortcut: the budget bounds memory and is not a share per client.
	// Uploads of about its own size per read timeout (128 MiB a minute by
	// default, over any number of connections) keep every body of the
	// threshold or more on 503. A share per client would have to admit one
	// body at the cap, 75 MiB of the 128, so two addresses would fill it the
	// same way; limit what a client may upload in front of this if it is seen.
	largeBodyBudget = 128 << 20
	largeBodyWait   = 10 * time.Second
)

var largeBodies = semaphore.NewWeighted(largeBodyBudget)

// errLargeBodiesBusy is the cause when largeBodyBudget stayed spent for
// largeBodyWait.
var errLargeBodiesBusy = errors.New("large request bodies in flight exceed the budget")

// readBody reads the full request body (bounded by maxBodyBytes) and replaces
// the Body so it can be read again by downstream handlers. release returns
// what the body reserved of largeBodyBudget; it is never nil, and is called
// once the request no longer holds the body.
func readBody(ctx context.Context, req *http.Request, maxBodyBytes int64) (data []byte, release func(), err error) {
	release = func() {}
	if req.Body == nil || req.Body == http.NoBody {
		return nil, release, nil
	}
	// One byte past the limit, so a body that is exactly at the cap is told
	// apart from one that exceeds it.
	limited := io.LimitReader(req.Body, maxBodyBytes+1)

	data, err = readDeclaredLength(req.ContentLength, limited, maxBodyBytes)
	if err != nil {
		return nil, release, err
	}
	if data == nil {
		var buf bytes.Buffer
		if _, err := buf.ReadFrom(io.LimitReader(limited, largeBodyThreshold)); err != nil {
			return nil, release, err
		}
		if buf.Len() == largeBodyThreshold {
			var reserved int64
			release = sync.OnceFunc(func() { largeBodies.Release(reserved) })
			wait := largeBodyWait
			reserve := func(n int64) error {
				if largeBodies.TryAcquire(n) {
					reserved += n
					return nil
				}
				waitCtx, cancel := context.WithTimeout(ctx, wait)
				defer cancel()
				start := time.Now()
				err := largeBodies.Acquire(waitCtx, n)
				wait -= time.Since(start)
				if err != nil {
					return fmt.Errorf("%w: %w", errLargeBodiesBusy, err)
				}
				reserved += n
				return nil
			}

			err := reserve(largeBodyThreshold)
			for err == nil {
				chunk := min(int64(largeBodyChunk), largeBodyBudget-reserved)
				if chunk == 0 {
					// A cap set above the budget: this body holds all of it,
					// and the rest is read on that reservation.
					_, err = buf.ReadFrom(limited)
					break
				}
				if err = reserve(chunk); err != nil {
					break
				}
				var n int64
				n, err = buf.ReadFrom(io.LimitReader(limited, chunk))
				if n < chunk {
					largeBodies.Release(chunk - n)
					reserved -= chunk - n
					break
				}
			}
			if err != nil {
				release()
				return nil, release, err
			}
		}
		data = buf.Bytes()
	}
	if int64(len(data)) > maxBodyBytes {
		release()
		return nil, release, fmt.Errorf("%w: exceeds %d bytes", errBodyTooLarge, maxBodyBytes)
	}
	req.Body = io.NopCloser(bytes.NewReader(data))
	return data, release, nil
}
