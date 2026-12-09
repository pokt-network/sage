package middleware

import (
	"fmt"
	"net/http"

	"github.com/pokt-network/sage/domain"
	"github.com/pokt-network/sage/methodfilter"
	"github.com/pokt-network/sage/relay"
)

// MethodFilter returns a middleware that refuses a request naming a JSON-RPC
// method the operator has blocked for its service, before anything that could
// answer it: no cache lookup, no fan-out, no supplier.
//
// rules returns the service's rule list in methodfilter's format, "" for
// none; it is read on every request, so a change through the tuning API is in
// force on the next one. Nil, like "", blocks nothing.
//
// The payload bytes are what is matched, whatever RPC type the request
// travels as and whether or not a plugin extracted a method from them: the
// bytes are what a supplier would be sent. The URL path is matched too, as the
// method name of a path-addressed call. A batch holding a blocked method
// is refused whole, since the cache and the batch fan-out sit inside this
// middleware and a rejection has one response to write.
func MethodFilter(rules func(domain.ServiceID) string) relay.Middleware {
	return func(next relay.Handler) relay.Handler {
		return relay.HandlerFunc(func(ctx *relay.Context) error {
			if rules == nil {
				return next.HandleRelay(ctx)
			}
			blocked := rules(ctx.ServiceID)
			if blocked == "" {
				return next.HandleRelay(ctx)
			}
			var rule string
			// The path first: a path-addressed call (CometBFT's GET
			// /status) has no body to name its method.
			if ctx.HTTPRequest != nil {
				rule = methodfilter.BlockedPath(blocked, ctx.HTTPRequest.URL.Path)
			}
			for i := 0; rule == "" && i < len(ctx.Payloads); i++ {
				rule = methodfilter.Blocked(blocked, ctx.Payloads[i].Bytes())
			}
			if rule != "" {
				return rejectRequest(ctx, nil, http.StatusForbidden, domain.ErrValidation,
					fmt.Sprintf("method not available on this endpoint (blocked: %s)", rule), nil,
					map[string]any{"blocked_method_rule": rule})
			}
			return next.HandleRelay(ctx)
		})
	}
}
