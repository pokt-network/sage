package middleware_test

import (
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/pokt-network/sage/domain"
	"github.com/pokt-network/sage/qos"
	"github.com/pokt-network/sage/qos/evm"
	"github.com/pokt-network/sage/qos/noop"
	"github.com/pokt-network/sage/relay"
	"github.com/pokt-network/sage/relay/middleware"
)

// A request that names a JSON-RPC member twice is read one way by SAGE (first
// key, exact case) and another by a Go node (last key, any case). Relayed, the
// node's answer to the hidden call was taken as the answer to the visible one:
// here an honest endpoint's "0x0" to eth_getTransactionCount became its block
// height and dropped it from the pool. Parse refuses the request, on a chain
// plugin, on the passthrough and with no plugin, so nothing is sent or graded.
func TestParse_RefusesAMemberGivenTwice(t *testing.T) {
	plugin := evm.NewPlugin(slog.New(slog.NewTextHandler(io.Discard, nil)), evm.Config{SyncAllowance: 5})
	reg := qos.NewRegistry()
	if err := reg.Register("eth", plugin); err != nil {
		t.Fatal(err)
	}
	if err := reg.Register("generic", noop.NewPlugin()); err != nil {
		t.Fatal(err)
	}
	pool := domain.EndpointAddrList{"pokt1a-https://n.alpha.com", "pokt1b-https://n.beta.com", "pokt1c-https://n.gamma.com"}
	for _, e := range pool {
		plugin.UpdateBlockHeight(e, 1000)
	}
	sent := 0
	flags := newMockFlags(map[string]bool{"heuristic": true, "head_answers_height": true})
	chain := middleware.Parse(reg, middleware.ParseOptions{})(
		middleware.Heuristic(flags, reg, middleware.HeuristicOptions{})(
			relay.HandlerFunc(func(c *relay.Context) error {
				sent++
				c.Endpoint = pool[1]
				c.Response = &domain.Response{HTTPStatusCode: 200, Body: []byte(`{"jsonrpc":"2.0","id":1,"result":"0x0"}`)}
				return nil
			})))

	for name, body := range map[string]string{
		"duplicate method":   `{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","method":"eth_getTransactionCount","params":["0x0000000000000000000000000000000000000001","latest"]}`,
		"capitalised method": `{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","Method":"eth_getTransactionCount"}`,
		"duplicate params":   `{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":["latest",false],"Params":["0x1",false]}`,
		"in a batch":         `[{"jsonrpc":"2.0","id":1,"method":"eth_chainId"},{"jsonrpc":"2.0","id":2,"method":"eth_blockNumber","method":"eth_call"}]`,
	} {
		for _, service := range []string{"eth", "generic", "no-plugin"} {
			req := newPOSTRequest("/v1", body)
			req.Header.Set("Target-Service-Id", service)
			ctx := newCtx(req)
			if err := chain.HandleRelay(ctx); err == nil {
				t.Errorf("%s on %s: relayed, want refused", name, service)
			}
			w := ctx.Writer.(*mockWriter)
			if w.statusCode != 400 || !strings.Contains(string(w.body), `"code":-32600`) || !strings.Contains(string(w.body), "appears more than once") {
				t.Errorf("%s on %s: answered %d %s, want 400 with -32600 naming the member", name, service, w.statusCode, w.body)
			}
		}
	}
	if sent != 0 {
		t.Errorf("%d ambiguous requests were sent on, want 0", sent)
	}
	normal := []domain.Payload{domain.NewPayload([]byte(`{"jsonrpc":"2.0","id":2,"method":"eth_chainId"}`), domain.RPCTypeJSONRPC, "eth_chainId")}
	if kept, _ := plugin.SelectEndpoints(pool, normal); len(kept) != len(pool) {
		t.Errorf("pool for the next request is %v, want all of %v", kept, pool)
	}

	// The same request with each member once is relayed.
	req := newPOSTRequest("/v1", `{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]}`)
	req.Header.Set("Target-Service-Id", "eth")
	if err := chain.HandleRelay(newCtx(req)); err != nil || sent != 1 {
		t.Errorf("a plain request: err=%v sent=%d, want it relayed", err, sent)
	}
}
