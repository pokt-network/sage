package middleware_test

import (
	"net/http"
	"strings"
	"testing"

	"github.com/pokt-network/sage/domain"
	"github.com/pokt-network/sage/qos"
	"github.com/pokt-network/sage/qos/evm"
	"github.com/pokt-network/sage/qos/noop"
	"github.com/pokt-network/sage/relay"
	"github.com/pokt-network/sage/relay/middleware"
	"github.com/pokt-network/sage/tuning"
)

// methodFilterChain is parse then method_filter over a real tuning store, the
// way cmd/sagegw wires them: "eth" has the EVM plugin, "generic" the
// passthrough one, any other service none. reached counts the requests that got past the filter.
func methodFilterChain(t *testing.T) (store *tuning.Store, run func(service, rpcType, body string) (*relay.Context, error), reached *int) {
	t.Helper()
	reg := qos.NewRegistry()
	if err := reg.Register("eth", evm.NewPlugin(nil, evm.Config{})); err != nil {
		t.Fatal(err)
	}
	if err := reg.Register("generic", noop.NewPlugin()); err != nil {
		t.Fatal(err)
	}
	store = tuning.NewStore()
	reached = new(int)
	next := relay.HandlerFunc(func(*relay.Context) error { *reached++; return nil })
	chain := middleware.Parse(reg, middleware.ParseOptions{})(
		middleware.MethodFilter(func(id domain.ServiceID) string {
			return store.String(tuning.KnobBlockedMethods, id, "")
		})(next))
	run = func(service, rpcType, body string) (*relay.Context, error) {
		req := newPOSTRequest("/v1", body)
		req.Header.Set("Target-Service-Id", service)
		if rpcType != "" {
			req.Header.Set("Rpc-Type", rpcType)
		}
		ctx := newCtx(req)
		return ctx, chain.HandleRelay(ctx)
	}
	return store, run, reached
}

// The knob is the control: set, the method is refused with nothing downstream
// run; on another service, or once deleted, the same request passes.
func TestMethodFilter_KnobBlocksAndReleases(t *testing.T) {
	store, run, reached := methodFilterChain(t)
	const reset = `{"jsonrpc":"2.0","id":7,"method":"anvil_reset","params":[]}`

	if _, err := run("eth", "", reset); err != nil || *reached != 1 {
		t.Fatalf("nothing blocked yet: err=%v reached=%d, want the request passed on", err, *reached)
	}

	if err := store.Set(tuning.KnobBlockedMethods, "eth", "anvil_*, evm_mine"); err != nil {
		t.Fatal(err)
	}
	ctx, err := run("eth", "", reset)
	if err == nil || *reached != 1 {
		t.Fatalf("blocked method: err=%v reached=%d, want an error and nothing downstream", err, *reached)
	}
	r := rejectionOf(t, ctx)
	if r.status != http.StatusForbidden || r.ctype != "application/json" {
		t.Errorf("status=%d content-type=%q, want 403 application/json", r.status, r.ctype)
	}
	code, msg, data := r.jsonRPCError(t)
	if code != -32600 || msg != "method not available on this endpoint (blocked: anvil_*)" || data["blocked_method_rule"] != "anvil_*" {
		t.Errorf("error %v %q %v, want -32600, the rule named, data.blocked_method_rule", code, msg, data)
	}
	if id, _ := r.body["id"].(float64); id != 7 {
		t.Errorf("id = %v, want the request's own 7", r.body["id"])
	}

	if _, err := run("eth", "", `{"jsonrpc":"2.0","id":8,"method":"eth_chainId"}`); err != nil || *reached != 2 {
		t.Errorf("another method on a blocked service: err=%v reached=%d, want it passed on", err, *reached)
	}
	if _, err := run("bsc", "", reset); err != nil || *reached != 3 {
		t.Errorf("the block is eth's: bsc err=%v reached=%d, want it passed on", err, *reached)
	}

	store.Delete(tuning.KnobBlockedMethods, "eth")
	if _, err := run("eth", "", reset); err != nil || *reached != 4 {
		t.Errorf("after the knob is deleted: err=%v reached=%d, want the request passed on", err, *reached)
	}
}

// Every way a blocked method can arrive is refused: in a batch, under a
// capitalised key, under another declared RPC type, and on a service with no
// plugin to extract a method at all.
func TestMethodFilter_NoWayAround(t *testing.T) {
	store, run, reached := methodFilterChain(t)
	if err := store.Set(tuning.KnobBlockedMethods, "", "anvil_reset,hardhat_*"); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct{ service, rpcType, body string }{
		"batch":                    {"eth", "", `[{"jsonrpc":"2.0","id":1,"method":"eth_chainId"},{"jsonrpc":"2.0","id":2,"method":"anvil_reset"}]`},
		"capitalised key, alone":   {"generic", "", `{"jsonrpc":"2.0","id":1,"METHOD":"anvil_reset"}`},
		"escaped":                  {"eth", "", `{"jsonrpc":"2.0","id":1,"method":"anvil_reset"}`},
		"case":                     {"eth", "", `{"jsonrpc":"2.0","id":1,"method":"Hardhat_Reset"}`},
		"passthrough":              {"generic", "", `{"jsonrpc":"2.0","id":1,"method":"anvil_reset"}`},
		"passthrough, batch":       {"generic", "", `[{"id":1,"method":"eth_chainId"},{"id":2,"method":"anvil_reset"}]`},
		"passthrough, batch of 1":  {"generic", "", `[{"id":2,"method":"anvil_reset"}]`},
		"passthrough, as rest":     {"generic", "rest", `{"jsonrpc":"2.0","id":1,"method":"anvil_reset"}`},
		"no plugin":                {"raw", "", `{"jsonrpc":"2.0","id":1,"method":"anvil_reset"}`},
		"no plugin, batch":         {"raw", "", `[{"id":1,"method":"eth_chainId"},{"id":2,"method":"anvil_reset"}]`},
		"no plugin, batch of one":  {"raw", "", `[{"id":2,"method":"anvil_reset"}]`},
		"declared rest":            {"raw", "rest", `{"jsonrpc":"2.0","id":1,"method":"anvil_reset"}`},
		"declared rest, batch":     {"raw", "rest", `[{"id":1,"method":"eth_chainId"},{"id":2,"method":"hardhat_mine"}]`},
		"declared comet_bft":       {"raw", "comet_bft", `{"jsonrpc":"2.0","id":1,"method":"anvil_reset"}`},
		"declared websocket, http": {"raw", "websocket", `{"jsonrpc":"2.0","id":1,"method":"anvil_reset"}`},
	} {
		ctx, err := run(tc.service, tc.rpcType, tc.body)
		if err == nil {
			t.Errorf("%s: passed the filter", name)
			continue
		}
		if r := rejectionOf(t, ctx); r.status != http.StatusForbidden {
			t.Errorf("%s: status %d (%s), want the filter's 403", name, r.status, r.rawBody)
		}
	}
	if *reached != 0 {
		t.Errorf("%d blocked requests reached the next handler, want 0", *reached)
	}
}

// A blocked method hidden behind a second "method" key never reaches the
// filter: Parse refuses a member given twice, whatever type is declared.
func TestMethodFilter_SecondMethodKeyIsRefusedByParse(t *testing.T) {
	store, run, reached := methodFilterChain(t)
	if err := store.Set(tuning.KnobBlockedMethods, "", "anvil_reset"); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct{ service, rpcType, body string }{
		"duplicate key":      {"eth", "", `{"jsonrpc":"2.0","id":1,"method":"eth_chainId","method":"anvil_reset"}`},
		"capitalised key":    {"eth", "", `{"jsonrpc":"2.0","id":1,"method":"eth_chainId","Method":"anvil_reset"}`},
		"declared rest":      {"raw", "rest", `{"jsonrpc":"2.0","id":1,"method":"eth_chainId","Method":"anvil_reset"}`},
		"declared websocket": {"eth", "websocket", `{"jsonrpc":"2.0","id":1,"method":"eth_chainId","method":"anvil_reset"}`},
		"declared comet_bft": {"generic", "comet_bft", `{"jsonrpc":"2.0","id":1,"method":"eth_chainId","METHOD":"anvil_reset"}`},
		"passthrough, batch": {"generic", "", `[{"id":1,"method":"eth_chainId","method":"anvil_reset"}]`},
	} {
		ctx, err := run(tc.service, tc.rpcType, tc.body)
		if err == nil {
			t.Errorf("%s: relayed", name)
			continue
		}
		if r := rejectionOf(t, ctx); r.status != http.StatusBadRequest || !strings.Contains(string(r.rawBody), "appears more than once") {
			t.Errorf("%s: status %d (%s), want Parse's 400", name, r.status, r.rawBody)
		}
	}
	if *reached != 0 {
		t.Errorf("%d requests reached the next handler, want 0", *reached)
	}
}

// A nil reader is a gateway built without tuning: nothing is blocked.
func TestMethodFilter_NilRulesPassThrough(t *testing.T) {
	var called bool
	h := middleware.MethodFilter(nil)(relay.HandlerFunc(func(*relay.Context) error { called = true; return nil }))
	ctx := newCtx(newPOSTRequest("/v1", ""))
	ctx.Payloads = []domain.Payload{domain.NewPayload([]byte(`{"method":"anvil_reset"}`), domain.RPCTypeJSONRPC, "anvil_reset")}
	if err := h.HandleRelay(ctx); err != nil || !called {
		t.Fatalf("err=%v called=%v, want the request passed on", err, called)
	}
}

// A call addressed by URL path is refused by the same list: CometBFT serves
// GET /unsafe_flush_mempool as the method of that name. Another path on the
// service, and the path once the knob is deleted, pass.
func TestMethodFilter_PathAddressedCall(t *testing.T) {
	store, _, reached := methodFilterChain(t)
	reg := qos.NewRegistry()
	if err := reg.Register("generic", noop.NewPlugin()); err != nil {
		t.Fatal(err)
	}
	chain := middleware.Parse(reg, middleware.ParseOptions{})(
		middleware.MethodFilter(func(id domain.ServiceID) string {
			return store.String(tuning.KnobBlockedMethods, id, "")
		})(relay.HandlerFunc(func(*relay.Context) error { *reached++; return nil })))
	get := func(path string) (*relay.Context, error) {
		req, _ := http.NewRequest(http.MethodGet, "http://localhost"+path, nil)
		req.Header.Set("Target-Service-Id", "generic")
		ctx := newCtx(req)
		return ctx, chain.HandleRelay(ctx)
	}
	if err := store.Set(tuning.KnobBlockedMethods, "generic", "unsafe_*"); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/unsafe_flush_mempool", "/Unsafe_flush_mempool?x=1", "//unsafe_flush_mempool/", "/a/../unsafe_flush_mempool"} {
		ctx, err := get(path)
		if err == nil {
			t.Errorf("GET %s passed the filter", path)
			continue
		}
		if r := rejectionOf(t, ctx); r.status != http.StatusForbidden || !strings.Contains(r.rawBody, `"blocked_method_rule":"unsafe_*"`) {
			t.Errorf("GET %s: %d %s, want 403 naming the rule", path, r.status, r.rawBody)
		}
	}
	if *reached != 0 {
		t.Fatalf("%d blocked paths reached the next handler", *reached)
	}
	if _, err := get("/status"); err != nil || *reached != 1 {
		t.Errorf("GET /status: err=%v reached=%d, want it passed on", err, *reached)
	}
	store.Delete(tuning.KnobBlockedMethods, "generic")
	if _, err := get("/unsafe_flush_mempool"); err != nil || *reached != 2 {
		t.Errorf("after the knob is deleted: err=%v reached=%d, want it passed on", err, *reached)
	}
}
