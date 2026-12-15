package qos

import (
	"strings"

	"github.com/tidwall/gjson"
)

// envelopeMembers are the JSON-RPC request members SAGE reads to decide what a
// request is: its method, its parameters, its id.
var envelopeMembers = [...]string{"jsonrpc", "id", "method", "params"}

// AmbiguousEnvelope names the JSON-RPC member a request object carries more
// than once, "" when there is none. body is one object or a batch array of
// them; anything else is not an envelope and yields "".
//
// Two spellings count as one member: gjson reads the first key and matches
// case exactly, a Go node (encoding/json) reads the last and matches without
// case. So {"method":"eth_blockNumber","Method":"eth_call"} is one call to
// SAGE and another to the node, and SAGE then reads the node's answer as the
// answer to the call it saw: an endpoint's block height, a subscription it
// never registered. A request like that has no single meaning, so it is
// refused instead of relayed.
func AmbiguousEnvelope(body []byte) string {
	r := gjson.ParseBytes(body)
	if !r.IsArray() {
		return ambiguousObject(r)
	}
	member := ""
	r.ForEach(func(_, item gjson.Result) bool {
		member = ambiguousObject(item)
		return member == ""
	})
	return member
}

func ambiguousObject(obj gjson.Result) string {
	if !obj.IsObject() {
		return ""
	}
	var seen [len(envelopeMembers)]bool
	member := ""
	obj.ForEach(func(key, _ gjson.Result) bool {
		// key.String() is the unescaped key: "method" is "method".
		name := key.String()
		for i, m := range envelopeMembers {
			if !strings.EqualFold(name, m) {
				continue
			}
			if seen[i] {
				member = m
				return false
			}
			seen[i] = true
		}
		return true
	})
	return member
}
