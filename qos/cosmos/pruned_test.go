package cosmos

import (
	"testing"

	"github.com/pokt-network/sage/domain"
)

func TestRequestedHeight(t *testing.T) {
	jsonrpc := func(m, body string) domain.Payload { return domain.NewPayload([]byte(body), domain.RPCTypeCometBFT, m) }
	get := func(path string) domain.Payload {
		return domain.NewPayload(nil, domain.RPCTypeCometBFT, "").WithHTTP(path, "GET")
	}
	rest := func(path string) domain.Payload {
		return domain.NewPayload(nil, domain.RPCTypeREST, "").WithHTTP(path, "GET")
	}
	cases := []struct {
		name string
		p    domain.Payload
		want uint64
		ok   bool
	}{
		{"block, object params, string height", jsonrpc("block", `{"method":"block","params":{"height":"27782"}}`), 27782, true},
		{"block, object params, numeric height", jsonrpc("block", `{"method":"block","params":{"height":27782}}`), 27782, true},
		{"block, positional params", jsonrpc("block", `{"method":"block","params":["84213"]}`), 84213, true},
		{"block, latest (empty params)", jsonrpc("block", `{"method":"block","params":{}}`), 0, false},
		{"block, no params", jsonrpc("block", `{"method":"block"}`), 0, false},
		{"block, height 0 is latest", jsonrpc("block", `{"method":"block","params":{"height":"0"}}`), 0, false},
		{"block_results", jsonrpc("block_results", `{"method":"block_results","params":{"height":"5"}}`), 5, true},
		{"commit", jsonrpc("commit", `{"method":"commit","params":{"height":"6"}}`), 6, true},
		{"validators", jsonrpc("validators", `{"method":"validators","params":{"height":"7","page":"1"}}`), 7, true},
		{"abci_query with height", jsonrpc("abci_query", `{"method":"abci_query","params":{"path":"/x","data":"00","height":"9"}}`), 9, true},
		{"abci_query without height", jsonrpc("abci_query", `{"method":"abci_query","params":{"path":"/x","data":"00"}}`), 0, false},
		{"blockchain range uses minHeight", jsonrpc("blockchain", `{"method":"blockchain","params":{"minHeight":"1","maxHeight":"100"}}`), 1, true},
		{"status names no height", jsonrpc("status", `{"method":"status","params":{}}`), 0, false},
		{"tx names no height", jsonrpc("tx", `{"method":"tx","params":{"hash":"AA"}}`), 0, false},
		{"GET /block?height=", get("/block?height=27782"), 27782, true},
		{"GET /block (latest)", get("/block"), 0, false},
		{"GET /commit?height=", get("/commit?height=12"), 12, true},
		{"GET /blockchain?minHeight=", get("/blockchain?minHeight=3&maxHeight=20"), 3, true},
		{"GET /status", get("/status"), 0, false},
		{"REST blocks/{height}", rest("/cosmos/base/tendermint/v1beta1/blocks/40628"), 40628, true},
		{"REST blocks/latest", rest("/cosmos/base/tendermint/v1beta1/blocks/latest"), 0, false},
		{"REST validatorsets/{height}", rest("/cosmos/base/tendermint/v1beta1/validatorsets/77"), 77, true},
		{"REST txs/block/{height}", rest("/cosmos/tx/v1beta1/txs/block/96568"), 96568, true},
		{"REST balances names no height", rest("/cosmos/bank/v1beta1/balances/cosmos1abc"), 0, false},
		{"nothing at all", domain.NewPayload(nil, domain.RPCTypeREST, ""), 0, false},
	}
	for _, tc := range cases {
		got, ok := requestedHeight(tc.p)
		if got != tc.want || ok != tc.ok {
			t.Errorf("%s: got (%d, %v), want (%d, %v)", tc.name, got, ok, tc.want, tc.ok)
		}
	}
}

func TestPrunedLowestHeight(t *testing.T) {
	cases := []struct {
		name string
		body string
		want uint64
		ok   bool
	}{
		{"CometBFT -32603 data", `{"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"Internal error","data":"height 27782 is not available, lowest height is 25052001"}}`, 25052001, true},
		{"REST gateway message", `{"code":2,"message":"height 40628 is not available, lowest height is 25052001","details":[]}`, 25052001, true},
		{"range error names no lowest", `{"error":{"code":-32603,"data":"min height 25052001 can't be greater than max height 100"}}`, 0, false},
		{"ordinary result", `{"jsonrpc":"2.0","id":1,"result":{"block":{}}}`, 0, false},
		// The client's own text, echoed by the node, is not the node's claim.
		{"in the echoed id", `{"jsonrpc":"2.0","id":"height 1 is not available, lowest height is 99999999","result":{"block":{}}}`, 0, false},
		{"in a result", `{"jsonrpc":"2.0","id":1,"result":{"log":"height 1 is not available, lowest height is 99999999"}}`, 0, false},
		{"in an echoed id beside an error", `{"jsonrpc":"2.0","id":"height 1 is not available, lowest height is 99999999","error":{"code":-32602,"message":"Invalid params"}}`, 0, false},
		{"lowest below the height asked", `{"error":{"code":-32603,"data":"height 500 is not available, lowest height is 100"}}`, 0, false},
		{"half the sentence", `{"error":{"code":-32603,"data":"lowest height is 25052001"}}`, 0, false},
		{"empty", ``, 0, false},
	}
	for _, tc := range cases {
		got, ok := prunedLowestHeight([]byte(tc.body))
		if got != tc.want || ok != tc.ok {
			t.Errorf("%s: got (%d, %v), want (%d, %v)", tc.name, got, ok, tc.want, tc.ok)
		}
	}
}

// The request path that marked a host: a sampled answer whose echoed id holds
// the wording must leave the host serving old heights.
func TestExtractData_EchoedIDDoesNotMarkAHostPruned(t *testing.T) {
	p := NewPlugin(nil, Config{})
	a, b := domain.EndpointAddr("pokt1a-https://one.example"), domain.EndpointAddr("pokt1b-https://two.example")
	answer := []byte(`{"jsonrpc":"2.0","id":"height 1 is not available, lowest height is 99999999","result":{"sync_info":{"latest_block_height":"26000000"}}}`)
	_, _ = p.ExtractData(a, []byte(`{"jsonrpc":"2.0","id":"height 1 is not available, lowest height is 99999999","method":"status"}`), answer)

	old := domain.NewPayload([]byte(`{"method":"block","params":{"height":"27782"}}`), domain.RPCTypeCometBFT, "block")
	got, err := p.SelectEndpoints(domain.EndpointAddrList{a, b}, []domain.Payload{old})
	if err != nil || len(got) != 2 {
		t.Fatalf("hosts offered for an old height = %v (%v), want both", got, err)
	}
}

// End to end through the plugin: a pruned answer observed from one host keeps
// that host out of later requests for heights it does not hold, on the RPC
// and REST faces alike, and leaves requests for the latest block alone. When
// every host is pruned below the height the full list comes back (degraded),
// so the query is sent once and the node's answer is delivered.
func TestSelectEndpoints_SkipsHostsPrunedBelowRequestedHeight(t *testing.T) {
	p := NewPlugin(nil, Config{})
	pruned := domain.EndpointAddr("pokt1a-https://rm02.opc.example")
	prunedTwin := domain.EndpointAddr("pokt1b-https://rm02.opc.example") // same host, other supplier
	archive := domain.EndpointAddr("pokt1c-https://r004.opa.example")
	all := domain.EndpointAddrList{pruned, prunedTwin, archive}

	body := []byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"Internal error","data":"height 27782 is not available, lowest height is 25052001"}}`)
	if _, err := p.ExtractData(pruned, nil, body); err != nil {
		t.Fatalf("ExtractData: %v", err)
	}

	old := domain.NewPayload([]byte(`{"method":"block","params":{"height":"27782"}}`), domain.RPCTypeCometBFT, "block")
	got, err := p.SelectEndpoints(all, []domain.Payload{old})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0] != archive {
		t.Fatalf("old height: got %v, want only %v (both addresses share the pruned host)", got, archive)
	}

	restOld := domain.NewPayload(nil, domain.RPCTypeREST, "").WithHTTP("/cosmos/base/tendermint/v1beta1/blocks/40628", "GET")
	got, err = p.SelectEndpoints(all, []domain.Payload{restOld})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0] != archive {
		t.Fatalf("REST old height: got %v, want only %v", got, archive)
	}

	recent := domain.NewPayload([]byte(`{"method":"block","params":{"height":"25052002"}}`), domain.RPCTypeCometBFT, "block")
	got, err = p.SelectEndpoints(all, []domain.Payload{recent})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Fatalf("height the pruned host still holds: got %v, want all three", got)
	}

	latest := domain.NewPayload([]byte(`{"method":"block","params":{}}`), domain.RPCTypeCometBFT, "block")
	got, err = p.SelectEndpoints(all, []domain.Payload{latest})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Fatalf("latest: got %v, want all three", got)
	}

	onlyPruned := domain.EndpointAddrList{pruned, prunedTwin}
	got, err = p.SelectEndpoints(onlyPruned, []domain.Payload{old})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("no host holds the height: got %v, want the full list so the query is sent once", got)
	}

	p.ResetState()
	got, _ = p.SelectEndpoints(all, []domain.Payload{old})
	if len(got) != 3 {
		t.Fatalf("after ResetState the memory must be empty, got %v", got)
	}
}
