package middleware_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/pokt-network/sage/domain"
	"github.com/pokt-network/sage/featureflag"
	"github.com/pokt-network/sage/heuristic"
	"github.com/pokt-network/sage/qos"
	"github.com/pokt-network/sage/relay"
	"github.com/pokt-network/sage/relay/middleware"
)

func TestHeuristic_SuccessResponse_NoError(t *testing.T) {
	flags := newMockFlags(map[string]bool{"heuristic": true})
	mw := middleware.Heuristic(flags, nil, middleware.HeuristicOptions{})

	req := newPOSTRequest("/v1", "")
	ctx := newCtx(req)
	ctx.ServiceID = "eth"
	ctx.RPCType = domain.RPCTypeJSONRPC
	ctx.Payloads = []domain.Payload{
		domain.NewPayload([]byte(`{}`), domain.RPCTypeJSONRPC, "eth_blockNumber"),
	}
	ctx.Response = &domain.Response{
		Body:           []byte(`{"jsonrpc":"2.0","result":"0x1","id":1}`),
		HTTPStatusCode: 200,
	}

	handler := mw(relay.Noop)
	if err := handler.HandleRelay(ctx); err != nil {
		t.Fatalf("unexpected error for valid response: %v", err)
	}

	if ctx.HeuristicResult == nil {
		t.Fatal("expected HeuristicResult to be set in context")
	}
	if ctx.HeuristicResult.ShouldRetry {
		t.Errorf("expected ShouldRetry=false for valid response, got true: %s", ctx.HeuristicResult.Reason)
	}
}

// A JSON-RPC request with no id is a notification and a node answers it with
// nothing. That empty 200 is the answer: it used to be empty_response, the
// heaviest penalty and a retry, for a host that did what the protocol says.
// The same empty body to a request that has an id is still the fault it was.
func TestHeuristic_EmptyAnswerToANotificationIsNotAFault(t *testing.T) {
	for _, tc := range []struct {
		name, request string
		status        int
		fault         bool
	}{
		{"notification", `{"jsonrpc":"2.0","method":"eth_blockNumber","params":[]}`, 200, false},
		{"notification, 204", `{"jsonrpc":"2.0","method":"eth_blockNumber"}`, 204, false},
		{"request with an id", `{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber"}`, 200, true},
		{"request with a null id", `{"jsonrpc":"2.0","id":null,"method":"eth_blockNumber"}`, 200, true},
		{"notification, 502", `{"jsonrpc":"2.0","method":"eth_blockNumber"}`, 502, true},
		{"not a request", `[]`, 200, true},
	} {
		ctx := newCtx(newPOSTRequest("/v1", tc.request))
		ctx.ServiceID = "eth"
		ctx.RPCType = domain.RPCTypeJSONRPC
		ctx.Payloads = []domain.Payload{domain.NewPayload([]byte(tc.request), domain.RPCTypeJSONRPC, "eth_blockNumber")}
		ctx.Response = &domain.Response{HTTPStatusCode: tc.status}

		mw := middleware.Heuristic(newMockFlags(map[string]bool{"heuristic": true}), nil, middleware.HeuristicOptions{})
		_ = mw(relay.Noop).HandleRelay(ctx)
		r := ctx.HeuristicResult
		if r == nil {
			t.Fatalf("%s: no verdict", tc.name)
		}
		if got := r.ShouldRetry || r.ShouldPenalize || r.ShouldCircuitBreak; got != tc.fault {
			t.Errorf("%s: verdict %+v, want fault=%v", tc.name, *r, tc.fault)
		}
	}
}

// A supplier 408 is scored while penalize_408 is on, and only retried when
// an operator turns it off: the flag is the live undo.
func TestHeuristic_Penalize408FlagIsTheUndo(t *testing.T) {
	for _, on := range []bool{true, false} {
		mw := middleware.Heuristic(newMockFlags(map[string]bool{"heuristic": true, "penalize_408": on}), nil, middleware.HeuristicOptions{})
		ctx := newCtx(newPOSTRequest("/v1", ""))
		ctx.ServiceID = "bsc"
		ctx.RPCType = domain.RPCTypeJSONRPC
		ctx.Response = &domain.Response{Body: []byte(`<html>408</html>`), HTTPStatusCode: 408}

		_ = mw(relay.Noop).HandleRelay(ctx)
		if r := ctx.HeuristicResult; r == nil || r.Reason != "http_408" || !r.ShouldRetry || r.ShouldPenalize != on {
			t.Fatalf("penalize_408=%v: result %+v", on, r)
		}
	}
}

// An empty or plain-text REST answer passes while rest_bodies_as_answers is
// on; off, the structural grading it replaced is back: the flag is the live
// undo.
func TestHeuristic_RESTBodiesAsAnswersFlagIsTheUndo(t *testing.T) {
	for _, tc := range []struct {
		body   string
		reason string
	}{
		{"", "empty_response"},
		{"OK", "plain_text_response"},
	} {
		for _, on := range []bool{true, false} {
			flags := newMockFlags(map[string]bool{"heuristic": true, featureflag.FlagRESTBodiesAsAnswers: on})
			ctx := newCtx(newPOSTRequest("/v1/health", ""))
			ctx.ServiceID = "osmosis"
			ctx.RPCType = domain.RPCTypeREST
			ctx.Response = &domain.Response{Body: []byte(tc.body), HTTPStatusCode: 200}

			_ = middleware.Heuristic(flags, nil, middleware.HeuristicOptions{})(relay.Noop).HandleRelay(ctx)
			r := ctx.HeuristicResult
			switch {
			case r == nil:
				t.Fatalf("%q, flag %v: no verdict", tc.body, on)
			case on && !r.IsSuccess():
				t.Errorf("%q, flag on: %s, want the answer passed", tc.body, r.Reason)
			case !on && (r.Reason != tc.reason || !r.ShouldPenalize):
				t.Errorf("%q, flag off: %s penalize=%v, want %s scored", tc.body, r.Reason, r.ShouldPenalize, tc.reason)
			}
		}
	}
}

// A 2xx REST JSON document is graded as the route's answer while
// rest_documents_as_answers is on; off, it is graded as any other body. An
// error object or envelope is graded the same either way.
func TestHeuristic_RESTDocumentsAsAnswersFlag(t *testing.T) {
	for _, tc := range []struct {
		body       string
		reasonOn   string
		reasonOff  string
		penalizeOn bool
	}{
		{`{"tx":{"body":{"memo":"connection refused"}},"tx_response":{"code":0}}`, "success", "connection_refused", false},
		{`{"code":14,"message":"upstream connect error: connection refused"}`, "connection_refused", "connection_refused", true},
		{`{"error":{"code":504,"message":"upstream request timeout"}}`, "unknown_error_code", "unknown_error_code", true},
	} {
		for _, on := range []bool{true, false} {
			flags := newMockFlags(map[string]bool{"heuristic": true, featureflag.FlagRESTDocumentsAsAnswers: on})
			ctx := newCtx(newPOSTRequest("/cosmos/tx/v1beta1/txs/AB", ""))
			ctx.ServiceID = "akash"
			ctx.RPCType = domain.RPCTypeREST
			ctx.Response = &domain.Response{Body: []byte(tc.body), HTTPStatusCode: 200}

			_ = middleware.Heuristic(flags, nil, middleware.HeuristicOptions{})(relay.Noop).HandleRelay(ctx)
			want, penalize := tc.reasonOff, true
			if on {
				want, penalize = tc.reasonOn, tc.penalizeOn
			}
			if r := ctx.HeuristicResult; r == nil || r.Reason != want || r.ShouldPenalize != penalize {
				t.Errorf("%s, flag %v: result %+v, want %s penalize=%v", tc.body, on, r, want, penalize)
			}
		}
	}
}

// circuit_break_upstream hands a relay miner's 408 and 5xx to the circuit
// breaker; off, neither asks for a break. A backend's own server error never
// does.
func TestHeuristic_CircuitBreakUpstreamFlag(t *testing.T) {
	status408 := func(ctx *relay.Context) error {
		ctx.Response = &domain.Response{Body: []byte(`<html>408</html>`), HTTPStatusCode: 408}
		return nil
	}
	miner502 := func(*relay.Context) error {
		return domain.NewRelayError(domain.ErrEndpoint, "upstream endpoint unavailable", &domain.UpstreamStatusError{Status: 502}, true)
	}
	backend500 := func(ctx *relay.Context) error {
		ctx.Response = &domain.Response{Body: []byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"server error"}}`), HTTPStatusCode: 500}
		return nil
	}
	for _, tc := range []struct {
		name  string
		inner relay.HandlerFunc
		want  bool
	}{
		{"http_408", status408, true},
		{"upstream_5xx", miner502, true},
		{"backend 500", backend500, false},
	} {
		for _, on := range []bool{true, false} {
			flags := newMockFlags(map[string]bool{"heuristic": true, "penalize_408": true, "circuit_break_upstream": on})
			ctx := newCtx(newPOSTRequest("/v1", ""))
			ctx.ServiceID = "bsc"
			ctx.RPCType = domain.RPCTypeJSONRPC
			_ = middleware.Heuristic(flags, nil, middleware.HeuristicOptions{})(tc.inner).HandleRelay(ctx)
			if r := ctx.HeuristicResult; r == nil || r.ShouldCircuitBreak != (tc.want && on) {
				t.Errorf("%s, flag %v: result %+v", tc.name, on, r)
			}
		}
	}
}

// method_block_408 makes a supplier's 408 method-blocking; off, it is not.
func TestHeuristic_MethodBlock408Flag(t *testing.T) {
	for _, on := range []bool{true, false} {
		mw := middleware.Heuristic(newMockFlags(map[string]bool{"heuristic": true, "penalize_408": true, "method_block_408": on}), nil, middleware.HeuristicOptions{})
		ctx := newCtx(newPOSTRequest("/v1", ""))
		ctx.ServiceID = "arb-one"
		ctx.RPCType = domain.RPCTypeJSONRPC
		_ = mw(relay.HandlerFunc(func(ctx *relay.Context) error {
			ctx.Response = &domain.Response{HTTPStatusCode: 408}
			return nil
		})).HandleRelay(ctx)
		if r := ctx.HeuristicResult; r == nil || r.Reason != "http_408" || r.MethodBlocking != on {
			t.Fatalf("method_block_408=%v: result %+v", on, r)
		}
	}
}

func TestHeuristic_500Response_TriggersRetry(t *testing.T) {
	flags := newMockFlags(map[string]bool{"heuristic": true})
	mw := middleware.Heuristic(flags, nil, middleware.HeuristicOptions{})

	req := newPOSTRequest("/v1", "")
	ctx := newCtx(req)
	ctx.ServiceID = "eth"
	ctx.RPCType = domain.RPCTypeJSONRPC
	ctx.Response = &domain.Response{
		Body:           []byte(`Internal Server Error`),
		HTTPStatusCode: 500,
	}

	handler := mw(relay.Noop)
	err := handler.HandleRelay(ctx)
	if err == nil {
		t.Fatal("expected error for 500 response")
	}

	re, ok := err.(*domain.RelayError)
	if !ok {
		t.Fatalf("expected *domain.RelayError, got %T", err)
	}
	if !re.Retryable {
		t.Error("expected retryable error for 500 response")
	}
	if ctx.Err == nil {
		t.Error("expected ctx.Err to be set")
	}
}

func TestHeuristic_EmptyBody_TriggersRetry(t *testing.T) {
	flags := newMockFlags(map[string]bool{"heuristic": true})
	mw := middleware.Heuristic(flags, nil, middleware.HeuristicOptions{})

	req := newPOSTRequest("/v1", "")
	ctx := newCtx(req)
	ctx.ServiceID = "eth"
	ctx.RPCType = domain.RPCTypeJSONRPC
	ctx.Response = &domain.Response{
		Body:           []byte{},
		HTTPStatusCode: 200,
	}

	handler := mw(relay.Noop)
	err := handler.HandleRelay(ctx)
	if err == nil {
		t.Fatal("expected error for empty response body")
	}

	re, ok := err.(*domain.RelayError)
	if !ok {
		t.Fatalf("expected *domain.RelayError, got %T", err)
	}
	if !re.Retryable {
		t.Error("expected retryable error for empty response")
	}
}

func TestHeuristic_FlagDisabled_NoAnalysis(t *testing.T) {
	flags := newMockFlags(map[string]bool{"heuristic": false})
	mw := middleware.Heuristic(flags, nil, middleware.HeuristicOptions{})

	req := newPOSTRequest("/v1", "")
	ctx := newCtx(req)
	ctx.ServiceID = "eth"
	ctx.RPCType = domain.RPCTypeJSONRPC
	ctx.Response = &domain.Response{
		Body:           []byte{}, // empty — would normally trigger retry
		HTTPStatusCode: 200,
	}

	handler := mw(relay.Noop)
	err := handler.HandleRelay(ctx)
	if err != nil {
		t.Fatalf("expected no error when heuristic flag is disabled, got: %v", err)
	}

	if ctx.HeuristicResult != nil {
		t.Error("expected HeuristicResult NOT to be set when flag is disabled")
	}
}

func TestHeuristic_NilResponse_NoAnalysis(t *testing.T) {
	flags := newMockFlags(map[string]bool{"heuristic": true})
	mw := middleware.Heuristic(flags, nil, middleware.HeuristicOptions{})

	req := newPOSTRequest("/v1", "")
	ctx := newCtx(req)
	ctx.ServiceID = "eth"
	ctx.RPCType = domain.RPCTypeJSONRPC
	ctx.Response = nil // no response yet

	handler := mw(relay.Noop)
	if err := handler.HandleRelay(ctx); err != nil {
		t.Fatalf("unexpected error when response is nil: %v", err)
	}

	if ctx.HeuristicResult != nil {
		t.Error("expected HeuristicResult NOT to be set when response is nil")
	}
}

func TestHeuristic_InnerHandlerError_Propagated(t *testing.T) {
	flags := newMockFlags(map[string]bool{"heuristic": true})
	mw := middleware.Heuristic(flags, nil, middleware.HeuristicOptions{})

	req := newPOSTRequest("/v1", "")
	ctx := newCtx(req)
	ctx.ServiceID = "eth"
	ctx.RPCType = domain.RPCTypeJSONRPC

	innerErr := domain.NewRelayError(domain.ErrTransport, "dial failed", nil, true)
	handler := mw(relay.HandlerFunc(func(_ *relay.Context) error {
		return innerErr
	}))

	err := handler.HandleRelay(ctx)
	if err != innerErr {
		t.Errorf("expected inner error to be propagated, got: %v", err)
	}
}

func TestHeuristic_4xxResponse_NoRetry(t *testing.T) {
	flags := newMockFlags(map[string]bool{"heuristic": true})
	mw := middleware.Heuristic(flags, nil, middleware.HeuristicOptions{})

	req := newPOSTRequest("/v1", "")
	ctx := newCtx(req)
	ctx.ServiceID = "eth"
	ctx.RPCType = domain.RPCTypeJSONRPC
	ctx.Response = &domain.Response{
		Body:           []byte(`{"error":"not found"}`),
		HTTPStatusCode: 404,
	}

	handler := mw(relay.Noop)
	if err := handler.HandleRelay(ctx); err != nil {
		t.Fatalf("expected no error for 4xx (client error, no retry): %v", err)
	}

	if ctx.HeuristicResult == nil {
		t.Fatal("expected HeuristicResult to be set")
	}
	if ctx.HeuristicResult.ShouldRetry {
		t.Error("expected ShouldRetry=false for 4xx response")
	}
}

// A transport failure used to leave the chain with no verdict at all. Now
// the attempt is graded: the inner error is still returned (retry needs it),
// and ctx.HeuristicResult carries what the failure meant.
//
// This package (middleware_test) has no unexported helpers of its own, so
// this test builds its context and flags with newCtx/newPOSTRequest/
// newMockFlags — this file's existing convention — rather than the
// package-internal baseContext/newFlags the brief's snippet used.
func TestHeuristic_TransportErrorIsGraded(t *testing.T) {
	inner := relay.HandlerFunc(func(_ *relay.Context) error {
		return domain.NewRelayError(domain.ErrTransport, "HTTP relay failed", context.DeadlineExceeded, true)
	})
	flags := newMockFlags(map[string]bool{"heuristic": true})
	h := middleware.Heuristic(flags, nil, middleware.HeuristicOptions{})(inner)

	ctx := newCtx(newPOSTRequest("/v1", ""))
	err := h.HandleRelay(ctx)
	if err == nil {
		t.Fatal("the transport error must still propagate")
	}
	if ctx.HeuristicResult == nil {
		t.Fatal("transport error left no HeuristicResult")
	}
	if ctx.HeuristicResult.Reason != "transport_timeout" {
		t.Fatalf("reason = %q, want transport_timeout", ctx.HeuristicResult.Reason)
	}
}

// The classifier needs the request context's own error to tell a client
// hang-up from a supplier hang; the middleware must pass it.
func TestHeuristic_ClientCancelIsAttributedToClient(t *testing.T) {
	goCtx, cancel := context.WithCancel(context.Background())
	inner := relay.HandlerFunc(func(_ *relay.Context) error {
		cancel()
		return domain.NewRelayError(domain.ErrTransport, "HTTP relay failed", context.Canceled, true)
	})
	flags := newMockFlags(map[string]bool{"heuristic": true})
	h := middleware.Heuristic(flags, nil, middleware.HeuristicOptions{})(inner)

	ctx := newCtx(newPOSTRequest("/v1", ""))
	ctx.Ctx = goCtx
	_ = h.HandleRelay(ctx)
	if ctx.HeuristicResult == nil || ctx.HeuristicResult.Attribution != heuristic.AttrClient {
		t.Fatalf("result = %+v, want AttrClient", ctx.HeuristicResult)
	}
}

// refinerPlugin says a REST 5xx on /cosmwasm/…/smart/… is the chain's answer.
type refinerPlugin struct{ *mockPlugin }

var _ qos.VerdictRefiner = refinerPlugin{}

func (refinerPlugin) RefineVerdict(_ domain.EndpointAddr, payload domain.Payload, result heuristic.AnalysisResult) (heuristic.AnalysisResult, bool) {
	if (result.Reason == "http_5xx" || result.Reason == "upstream_5xx") && strings.Contains(payload.Path(), "/smart/") {
		return heuristic.AnalysisResult{Attribution: heuristic.AttrBlockchain, Reason: "query_5xx"}, true
	}
	return result, false
}

// futurePlugin says every blockchain_error names a block the chain has not made.
type futurePlugin struct{ *mockPlugin }

var _ qos.VerdictRefiner = futurePlugin{}

func (futurePlugin) RefineVerdict(_ domain.EndpointAddr, _ domain.Payload, result heuristic.AnalysisResult) (heuristic.AnalysisResult, bool) {
	if result.Reason == heuristic.ReasonBlockchainError {
		return heuristic.FutureBlock(result, "block past the head"), true
	}
	return result, false
}

// A future_block is retried like any blockchain_error until the service turns
// future_block_answers on; then the node's answer is delivered.
func TestHeuristic_FutureBlockDeliveredBehindItsFlag(t *testing.T) {
	reg := qos.NewRegistry()
	if err := reg.Register("arb-one", futurePlugin{&mockPlugin{}}); err != nil {
		t.Fatal(err)
	}
	run := func(flags map[string]bool) (*heuristic.AnalysisResult, error) {
		ctx := newCtx(newPOSTRequest("/v1", ""))
		ctx.ServiceID = "arb-one"
		ctx.RPCType = domain.RPCTypeJSONRPC
		ctx.Payloads = []domain.Payload{domain.NewPayload([]byte(`{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"to":"0x1"},"0xffffffff"]}`), domain.RPCTypeJSONRPC, "eth_call")}
		ctx.Response = &domain.Response{Body: []byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"header not found"}}`), HTTPStatusCode: 200}
		err := middleware.Heuristic(newMockFlags(flags), reg, middleware.HeuristicOptions{})(relay.Noop).HandleRelay(ctx)
		return ctx.HeuristicResult, err
	}
	res, err := run(map[string]bool{"heuristic": true, featureflag.FlagFutureBlockAnswers: false})
	if !errors.Is(err, domain.ErrRetryVerdict) || res == nil || res.Reason != heuristic.ReasonFutureBlock {
		t.Fatalf("flag off: err=%v result=%+v, want a retried future_block", err, res)
	}
	res, err = run(map[string]bool{"heuristic": true, featureflag.FlagFutureBlockAnswers: true})
	if err != nil || res == nil || res.Reason != heuristic.ReasonFutureBlock || res.ShouldRetry {
		t.Fatalf("flag on: err=%v result=%+v, want the node's answer delivered", err, res)
	}
}

func smartQueryCtx(t *testing.T) (*relay.Context, *qos.Registry) {
	t.Helper()
	reg := qos.NewRegistry()
	if err := reg.Register("osmosis", refinerPlugin{&mockPlugin{}}); err != nil {
		t.Fatal(err)
	}
	ctx := newCtx(newGETRequest("/cosmwasm/wasm/v1/contract/osmo1abc/smart/eyJ9"))
	ctx.ServiceID = "osmosis"
	ctx.RPCType = domain.RPCTypeREST
	ctx.Payloads = []domain.Payload{domain.NewPayload(nil, domain.RPCTypeREST, "").WithHTTP("/cosmwasm/wasm/v1/contract/osmo1abc/smart/eyJ9", "GET")}
	return ctx, reg
}

// A node's 5xx on a route the plugin refines is delivered: no retry verdict,
// the refined attribution on the context.
func TestHeuristic_PluginRefinesA5xxResponse(t *testing.T) {
	ctx, reg := smartQueryCtx(t)
	ctx.Response = &domain.Response{Body: []byte(`{"code":2,"message":"query wasm contract failed"}`), HTTPStatusCode: 500}
	flags := newMockFlags(map[string]bool{"heuristic": true, featureflag.FlagQuery5xxRetry: false})

	if err := middleware.Heuristic(flags, reg, middleware.HeuristicOptions{})(relay.Noop).HandleRelay(ctx); err != nil {
		t.Fatalf("a refined 5xx must be delivered, got %v", err)
	}
	if ctx.HeuristicResult == nil || ctx.HeuristicResult.Reason != "query_5xx" || ctx.HeuristicResult.Attribution != heuristic.AttrBlockchain {
		t.Fatalf("result = %+v", ctx.HeuristicResult)
	}

	// The same 5xx on a route the plugin does not refine is still retried.
	ctx.Payloads = []domain.Payload{domain.NewPayload(nil, domain.RPCTypeREST, "").WithHTTP("/cosmos/bank/v1beta1/balances/osmo1abc", "GET")}
	ctx.Response = &domain.Response{Body: []byte(`oops`), HTTPStatusCode: 500}
	if err := middleware.Heuristic(flags, reg, middleware.HeuristicOptions{})(relay.Noop).HandleRelay(ctx); !errors.Is(err, domain.ErrRetryVerdict) {
		t.Fatalf("an unrefined 5xx must still carry the retry verdict, got %v", err)
	}
}

// The miner's 5xx relaying the same answer arrives as a transport error
// that the relayer marked retryable; the refined verdict turns it into a
// final error so Retry stops, and the attribution follows.
func TestHeuristic_PluginRefinesAnUpstream5xxError(t *testing.T) {
	ctx, reg := smartQueryCtx(t)
	inner := relay.HandlerFunc(func(_ *relay.Context) error {
		return domain.NewRelayError(domain.ErrEndpoint, "upstream endpoint unavailable", &domain.UpstreamStatusError{Status: 500}, true)
	})
	flags := newMockFlags(map[string]bool{"heuristic": true, featureflag.FlagQuery5xxRetry: false})

	err := middleware.Heuristic(flags, reg, middleware.HeuristicOptions{})(inner).HandleRelay(ctx)
	if err == nil {
		t.Fatal("the transport error must still propagate")
	}
	if domain.IsRetryable(err) {
		t.Fatalf("a refined verdict that says deliver must not leave the error retryable: %v", err)
	}
	if ctx.Err == nil || domain.IsRetryable(ctx.Err) {
		t.Fatalf("ctx.Err must carry the final error, got %v", ctx.Err)
	}
	if ctx.HeuristicResult == nil || ctx.HeuristicResult.Reason != "query_5xx" || ctx.HeuristicResult.ShouldPenalize {
		t.Fatalf("result = %+v", ctx.HeuristicResult)
	}
}

// The HA relay miner hands the node's 5xx on as its own HTTP status, with the
// node's body. Refined to the chain's answer, that body is what the client
// gets, with its status, not a gateway 500 in its place. A body the miner
// cut short, or one that is not JSON, is not the node's answer: the error
// stands, final.
func TestHeuristic_RefinedUpstream5xxDeliversTheNodesBody(t *testing.T) {
	node := []byte(`{"code":2,"message":"Error parsing into type cw3_fixed_multisig::msg::QueryMsg: unknown variant ` + "`bogus`" + `: query wasm contract failed","details":[]}`)
	flags := newMockFlags(map[string]bool{"heuristic": true, featureflag.FlagQuery5xxRetry: false})
	for _, tc := range []struct {
		name    string
		body    []byte
		deliver bool
	}{
		{"node's JSON answer", node, true},
		{"cut at the miner's limit", append([]byte(`{"x":"`), make([]byte, domain.UpstreamBodyMax)...), false},
		{"miner's own page", []byte("<html>500</html>"), false},
	} {
		ctx, reg := smartQueryCtx(t)
		body := tc.body
		inner := relay.HandlerFunc(func(_ *relay.Context) error {
			return domain.NewRelayError(domain.ErrEndpoint, "upstream endpoint unavailable", &domain.UpstreamStatusError{Status: 500, Body: body}, true)
		})
		err := middleware.Heuristic(flags, reg, middleware.HeuristicOptions{})(inner).HandleRelay(ctx)
		if tc.deliver {
			if err != nil || ctx.Response == nil || string(ctx.Response.Body) != string(node) || ctx.Response.HTTPStatusCode != 500 {
				t.Fatalf("%s: err %v, response %+v; want the node's body with its 500", tc.name, err, ctx.Response)
			}
			if ctx.HeuristicResult == nil || ctx.HeuristicResult.Reason != "query_5xx" {
				t.Fatalf("%s: verdict %+v", tc.name, ctx.HeuristicResult)
			}
			continue
		}
		if err == nil || domain.IsRetryable(err) || ctx.Response != nil {
			t.Fatalf("%s: err %v, response %+v; want a final error and no response", tc.name, err, ctx.Response)
		}
	}
}

// The retry verdict is an error only to make Retry go again; whoever is left
// holding it with a response in hand must be able to tell it from a failure
// that has nothing to deliver.
func TestHeuristic_RetryVerdict_IsIdentifiable(t *testing.T) {
	flags := newMockFlags(map[string]bool{"heuristic": true})
	handler := middleware.Heuristic(flags, nil, middleware.HeuristicOptions{})(relay.Noop)

	ctx := newCtx(newPOSTRequest("/v1", ""))
	ctx.ServiceID = "eth"
	ctx.RPCType = domain.RPCTypeJSONRPC
	ctx.Response = &domain.Response{Body: []byte(`Internal Server Error`), HTTPStatusCode: 500}

	err := handler.HandleRelay(ctx)
	if !errors.Is(err, domain.ErrRetryVerdict) {
		t.Fatalf("retry verdict must wrap domain.ErrRetryVerdict, got %v", err)
	}
}

// Behind query_5xx_retry a query_5xx goes again on another node, the node's
// body kept for Retry to deliver if the retry fails too: as a response, and
// as the HA relay miner's 500 carrying it.
func TestHeuristic_Query5xxRetriedBehindItsFlag(t *testing.T) {
	flags := newMockFlags(map[string]bool{"heuristic": true, featureflag.FlagQuery5xxRetry: true})
	node := []byte(`{"code":2,"message":"height 5 is not available","details":[]}`)

	ctx, reg := smartQueryCtx(t)
	ctx.Response = &domain.Response{Body: node, HTTPStatusCode: 500}
	err := middleware.Heuristic(flags, reg, middleware.HeuristicOptions{})(relay.Noop).HandleRelay(ctx)
	if !errors.Is(err, domain.ErrRetryVerdict) || ctx.HeuristicResult == nil || ctx.HeuristicResult.Reason != "query_5xx" || !ctx.HeuristicResult.ShouldRetry {
		t.Fatalf("response: err %v verdict %+v, want a retried query_5xx", err, ctx.HeuristicResult)
	}

	ctx, reg = smartQueryCtx(t)
	inner := relay.HandlerFunc(func(_ *relay.Context) error {
		return domain.NewRelayError(domain.ErrEndpoint, "upstream endpoint unavailable", &domain.UpstreamStatusError{Status: 500, Body: node}, true)
	})
	err = middleware.Heuristic(flags, reg, middleware.HeuristicOptions{})(inner).HandleRelay(ctx)
	if !errors.Is(err, domain.ErrRetryVerdict) || !domain.IsRetryable(err) || ctx.Response == nil || string(ctx.Response.Body) != string(node) {
		t.Fatalf("miner's 500: err %v response %+v, want a retry verdict holding the node's body", err, ctx.Response)
	}
}
