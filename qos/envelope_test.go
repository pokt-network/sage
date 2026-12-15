package qos

import "testing"

func TestAmbiguousEnvelope(t *testing.T) {
	for name, tc := range map[string]struct{ body, want string }{
		"plain request":       {`{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`, ""},
		"duplicate method":    {`{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","method":"eth_call"}`, "method"},
		"capitalised method":  {`{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","Method":"eth_call"}`, "method"},
		"escaped method":      {`{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","method":"eth_call"}`, "method"},
		"duplicate params":    {`{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":["latest",false],"PARAMS":["0x1",false]}`, "params"},
		"duplicate id":        {`{"jsonrpc":"2.0","id":1,"ID":2,"method":"eth_chainId"}`, "id"},
		"one capitalised key": {`{"jsonrpc":"2.0","id":1,"Method":"eth_chainId"}`, ""},
		"nested is not ours":  {`{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"method":"a","Method":"b"}]}`, ""},
		"batch, second item":  {`[{"jsonrpc":"2.0","id":1,"method":"a"},{"jsonrpc":"2.0","id":2,"method":"a","method":"b"}]`, "method"},
		"clean batch":         {`[{"jsonrpc":"2.0","id":1,"method":"a"},{"jsonrpc":"2.0","id":2,"method":"b"}]`, ""},
		"not an envelope":     {`"method"`, ""},
		"not JSON":            {`method=a&method=b`, ""},
		"empty":               {``, ""},
	} {
		if got := AmbiguousEnvelope([]byte(tc.body)); got != tc.want {
			t.Errorf("%s: AmbiguousEnvelope = %q, want %q", name, got, tc.want)
		}
	}
}
