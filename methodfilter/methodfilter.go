// Package methodfilter decides whether a JSON-RPC request names a method an
// operator has blocked, so the gateway can refuse it before any supplier is
// asked: a dev-node control call such as anvil_reset has no business on a
// shared endpoint.
//
// Rules are one comma-separated string — the value of the
// relay.blocked_methods tuning knob — and are matched as written on every
// request, with no parsed form to cache or invalidate. An entry is a method
// name, or a prefix ending in "*" ("anvil_*"). A request addressed by URL path
// (CometBFT's GET /status) is matched on that path as its method name.
//
// The match is on the bytes that would be relayed, not on what a plugin
// extracted from them: a filter that reads the first "method" member while
// the node reads the last is a filter a duplicate key walks past.
package methodfilter

import (
	"bytes"
	"fmt"
	"path"
	"strings"

	"github.com/tidwall/gjson"
)

// Validate reports why rules is not a usable rule list, nil when it is. Every
// entry must be a method name of letters, digits and "_", ".", "-", "/",
// optionally ending in one "*". A bare "*" is refused: it would block every
// request to the service, which is what removing the service is for.
func Validate(rules string) error {
	for entry := range strings.SplitSeq(rules, ",") {
		entry = strings.TrimSpace(entry)
		name := strings.TrimSuffix(entry, "*")
		if name == "" {
			return fmt.Errorf("entry %q names no method (entries are comma-separated method names, or a prefix ending in *)", entry)
		}
		for _, c := range name {
			if !isMethodChar(c) {
				return fmt.Errorf("entry %q: %q is not allowed in a method name (* is only allowed last)", entry, c)
			}
		}
	}
	return nil
}

func isMethodChar(c rune) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' ||
		c == '_' || c == '.' || c == '-' || c == '/'
}

// Rule returns the entry of rules that method matches, "" when none does.
// Case is ignored: a node that answers ETH_CALL as eth_call must not turn the
// rule into a suggestion, and refusing a spelling no node accepts costs
// nothing.
func Rule(rules, method string) string {
	if rules == "" || method == "" {
		return ""
	}
	for entry := range strings.SplitSeq(rules, ",") {
		entry = strings.TrimSpace(entry)
		if prefix, ok := strings.CutSuffix(entry, "*"); ok {
			if prefix != "" && len(method) >= len(prefix) && strings.EqualFold(method[:len(prefix)], prefix) {
				return entry
			}
		} else if entry != "" && strings.EqualFold(method, entry) {
			return entry
		}
	}
	return ""
}

// Blocked returns the entry of rules that refuses body, "" when none does.
// body is a JSON-RPC request object or a batch array of them; anything else
// names no method and is never blocked.
//
// Every top-level "method" member of an object is checked, not the first: of
// {"method":"eth_chainId","method":"anvil_reset"} gjson reads one and Go's
// encoding/json the other, and the node decides which was meant. The key is
// matched without case for the same reason: encoding/json reads "Method" into
// the method field, so a Go node (geth, CometBFT) runs it.
func Blocked(rules string, body []byte) string {
	if rules == "" {
		return ""
	}
	// Some servers strip a byte-order mark before parsing; gjson reads it as
	// not JSON at all.
	root := gjson.ParseBytes(bytes.TrimPrefix(body, []byte("\xef\xbb\xbf")))
	if !root.IsArray() {
		return blockedObject(rules, root)
	}
	var rule string
	root.ForEach(func(_, member gjson.Result) bool {
		rule = blockedObject(rules, member)
		return rule == ""
	})
	return rule
}

// BlockedPath returns the entry of rules that refuses a request addressed by
// URL path, "" when none does: CometBFT serves GET /unsafe_flush_mempool as
// the method of that name, so a list that names it must refuse both forms.
// urlPath is the decoded path the service would see; slashes around it and
// "." and ".." segments are resolved first, as a server's router would.
func BlockedPath(rules, urlPath string) string {
	if rules == "" {
		return ""
	}
	return Rule(rules, strings.Trim(path.Clean("/"+urlPath), "/"))
}

func blockedObject(rules string, request gjson.Result) string {
	if !request.IsObject() {
		return ""
	}
	var rule string
	request.ForEach(func(key, value gjson.Result) bool {
		if strings.EqualFold(key.String(), "method") && value.Type == gjson.String {
			rule = Rule(rules, value.String())
		}
		return rule == ""
	})
	return rule
}
