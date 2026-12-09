package methodfilter

import "testing"

func TestValidate(t *testing.T) {
	for _, ok := range []string{"anvil_reset", "anvil_*", " anvil_reset , hardhat_* ", "debug_traceCall,net.peer-count,a/b"} {
		if err := Validate(ok); err != nil {
			t.Errorf("Validate(%q) = %v, want nil", ok, err)
		}
	}
	for _, bad := range []string{"", "*", "anvil_reset,", ",anvil_reset", "anvil_reset,,evm_mine", "an*vil", "anvil_**", "anvil reset", `anvil_"reset`, "anvil_reset;evm_mine"} {
		if err := Validate(bad); err == nil {
			t.Errorf("Validate(%q) = nil, want an error", bad)
		}
	}
}

func TestRule(t *testing.T) {
	const rules = "anvil_reset, hardhat_*,evm_mine"
	for method, want := range map[string]string{
		"anvil_reset":       "anvil_reset",
		"ANVIL_Reset":       "anvil_reset",
		"hardhat_reset":     "hardhat_*",
		"Hardhat_setCode":   "hardhat_*",
		"hardhat_":          "hardhat_*",
		"evm_mine":          "evm_mine",
		"anvil_resetX":      "",
		"anvil_rese":        "",
		"hardhat":           "",
		"eth_call":          "",
		"":                  "",
		"anvil_reset ":      "",
		"xanvil_reset":      "",
		"evm_mine_detailed": "",
	} {
		if got := Rule(rules, method); got != want {
			t.Errorf("Rule(%q) = %q, want %q", method, got, want)
		}
	}
	// KELVIN SIGN folds to k and is three bytes: not a prefix match, and no
	// slice out of range.
	if got := Rule("k*,kv_get", "\u212a"); got != "" {
		t.Errorf("a rule on k matched the Kelvin sign: %q", got)
	}
	if got := Rule("", "anvil_reset"); got != "" {
		t.Errorf("no rules blocked %q", got)
	}
}

// Every shape a blocked method can be relayed in is refused, including the
// ones where the filter and the node could disagree about what was asked.
func TestBlocked(t *testing.T) {
	const rules = "anvil_reset,hardhat_*"
	for name, tc := range map[string]struct {
		body string
		want string
	}{
		"single":               {`{"jsonrpc":"2.0","id":1,"method":"anvil_reset","params":[]}`, "anvil_reset"},
		"prefix":               {`{"jsonrpc":"2.0","id":1,"method":"hardhat_setBalance"}`, "hardhat_*"},
		"case":                 {`{"jsonrpc":"2.0","id":1,"method":"Anvil_Reset"}`, "anvil_reset"},
		"duplicate key, last":  {`{"method":"eth_chainId","id":1,"method":"anvil_reset"}`, "anvil_reset"},
		"duplicate key, first": {`{"method":"anvil_reset","id":1,"method":"eth_chainId"}`, "anvil_reset"},
		"escaped value":        {`{"id":1,"method":"anvil_reset"}`, "anvil_reset"},
		"escaped key":          {`{"id":1,"method":"anvil_reset"}`, "anvil_reset"},
		"capitalised key":      {`{"id":1,"Method":"anvil_reset"}`, "anvil_reset"},
		"capitalised dup key":  {`{"id":1,"method":"eth_chainId","METHOD":"hardhat_reset"}`, "hardhat_*"},
		"batch":                {`[{"id":1,"method":"eth_chainId"},{"id":2,"method":"anvil_reset"}]`, "anvil_reset"},
		"batch of one":         {`[{"id":2,"method":"hardhat_reset"}]`, "hardhat_*"},
		"leading whitespace":   {" \n\t" + `{"id":1,"method":"anvil_reset"}`, "anvil_reset"},
		"byte-order mark":      {"\xef\xbb\xbf" + `{"id":1,"method":"anvil_reset"}`, "anvil_reset"},

		"allowed":             {`{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[]}`, ""},
		"allowed batch":       {`[{"id":1,"method":"eth_chainId"},{"id":2,"method":"eth_call"}]`, ""},
		"name in params only": {`{"id":1,"method":"eth_call","params":["anvil_reset",{"method":"anvil_reset"}]}`, ""},
		"method not a string": {`{"id":1,"method":["anvil_reset"]}`, ""},
		"empty":               {``, ""},
		"not json":            {`anvil_reset`, ""},
		"rest body":           {`{"tx_bytes":"anvil_reset"}`, ""},
	} {
		if got := Blocked(rules, []byte(tc.body)); got != tc.want {
			t.Errorf("%s: Blocked = %q, want %q", name, got, tc.want)
		}
	}
	if got := Blocked("", []byte(`{"method":"anvil_reset"}`)); got != "" {
		t.Errorf("no rules blocked %q", got)
	}
}

// A path-addressed call is its path: every spelling a server's router would
// resolve to the blocked name is refused, a longer path that only starts with
// it is not.
func TestBlockedPath(t *testing.T) {
	const rules = "unsafe_flush_mempool,dial_*,cosmos/tx/*"
	for urlPath, want := range map[string]string{
		"/unsafe_flush_mempool":       "unsafe_flush_mempool",
		"unsafe_flush_mempool":        "unsafe_flush_mempool",
		"/Unsafe_Flush_Mempool":       "unsafe_flush_mempool",
		"//unsafe_flush_mempool/":     "unsafe_flush_mempool",
		"/x/../unsafe_flush_mempool":  "unsafe_flush_mempool",
		"/./unsafe_flush_mempool":     "unsafe_flush_mempool",
		"/dial_peers":                 "dial_*",
		"/cosmos/tx/v1beta1/txs":      "cosmos/tx/*",
		"/status":                     "",
		"/unsafe_flush_mempool/extra": "",
		"/cosmos/bank/v1beta1/supply": "",
		"/":                           "",
		"":                            "",
	} {
		if got := BlockedPath(rules, urlPath); got != want {
			t.Errorf("BlockedPath(%q) = %q, want %q", urlPath, got, want)
		}
	}
	if got := BlockedPath("", "/unsafe_flush_mempool"); got != "" {
		t.Errorf("no rules blocked %q", got)
	}
}
