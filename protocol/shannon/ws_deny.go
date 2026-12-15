package shannon

import (
	"cmp"
	"context"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/tidwall/gjson"

	"github.com/pokt-network/sage/domain"
	"github.com/pokt-network/sage/featureflag"
	"github.com/pokt-network/sage/methodfilter"
	"github.com/pokt-network/sage/qos"
)

// wsFeedDenial is how the gateway answers a subscribe to one chain-wide feed:
// the per-service flag that has it answer, and the fixed JSON-RPC error.
type wsFeedDenial struct {
	flag    string
	code    int
	message string
}

// wsFeedDenials: method not found for a feed the service does not stream,
// invalid params for a logs subscribe that needs a filter.
var wsFeedDenials = map[qos.SubscribeFeed]wsFeedDenial{
	qos.FeedPendingTransactions: {featureflag.FlagWSDenyPendingTransactions, -32601, "pending transaction subscriptions are not available on this endpoint"},
	qos.FeedAllLogs:             {featureflag.FlagWSDenyUnfilteredLogs, -32602, "logs subscriptions need an address or topics filter on this endpoint"},
}

// clientAnswer returns serviceID's answer to a client frame the bridge keeps
// from the supplier (websockets.WithClientAnswer): a JSON-RPC error for a
// request that names a JSON-RPC member twice, for a method the service blocks
// (BlockedMethods) and for a subscribe to a feed whose flag is on for the
// service, nil for any other frame. It is installed
// on every connection and reads both on every frame, so a block set after the
// client connected is in force on its next frame.
//
// A batch holding a refused request is answered whole and sent nowhere: its
// other members get an error saying the batch was not sent, since a supplier
// cannot be asked for part of it.
func (r *WSRelayer) clientAnswer(serviceID domain.ServiceID) func([]byte) []byte {
	classifier := r.classifier(serviceID)
	// denial answers one request, "" when it is not refused; notSent is what
	// the other members of its batch are told.
	denial := func(blocked string, frame []byte) (answer, notSent string) {
		// First: a member given twice is read one way here and another by the
		// node (qos.AmbiguousEnvelope), so nothing below can judge the frame.
		if member := qos.AmbiguousEnvelope(frame); member != "" {
			return jsonRPCError(qos.JSONRPCRequestID(frame), -32600, jsonString("JSON-RPC member \""+member+"\" appears more than once")),
				`"batch not sent: one of its requests is not a valid JSON-RPC request"`
		}
		if rule := methodfilter.Blocked(blocked, frame); rule != "" {
			if r.deps.Metrics != nil {
				r.deps.Metrics.MethodBlocked(serviceID, rule)
			}
			return jsonRPCError(qos.JSONRPCRequestID(frame), -32600, jsonString("method not available on this endpoint (blocked: "+rule+")")),
				`"batch not sent: it holds a method this endpoint does not serve"`
		}
		if classifier == nil {
			return "", ""
		}
		info, d, denied := r.deniedSubscribe(classifier, serviceID, frame)
		if !denied {
			return "", ""
		}
		if r.deps.Metrics != nil {
			r.deps.Metrics.SubscriptionDenied(serviceID, info.Topic)
		}
		return jsonRPCError(info.RequestID, d.code, jsonString(cmp.Or(r.denyMessage(serviceID), d.message))),
			`"batch not sent: it holds a subscription this endpoint does not serve"`
	}
	return func(data []byte) []byte {
		blocked := r.blockedMethods(serviceID)
		frame := gjson.ParseBytes(data)
		if !frame.IsArray() {
			if answer, _ := denial(blocked, data); answer != "" {
				return []byte(answer)
			}
			return nil
		}
		members := frame.Array()
		answers := make([]string, len(members))
		var notSent string
		for i, member := range members {
			if answer, why := denial(blocked, []byte(member.Raw)); answer != "" {
				answers[i], notSent = answer, cmp.Or(notSent, why)
			}
		}
		if notSent == "" {
			return nil
		}
		for i, member := range members {
			if answers[i] != "" {
				continue
			}
			if id := qos.JSONRPCRequestID([]byte(member.Raw)); id != "" {
				answers[i] = jsonRPCError(id, -32600, notSent)
			}
		}
		return []byte("[" + strings.Join(slices.DeleteFunc(answers, func(a string) bool { return a == "" }), ",") + "]")
	}
}

// holdsDeniedSubscription reports whether the subscriptions a rebind would
// replay include one serviceID now refuses: a feed whose flag was turned on, or
// a subscribe method added to BlockedMethods, after the client subscribed.
func (r *WSRelayer) holdsDeniedSubscription(serviceID domain.ServiceID, subs *qos.SubscriptionRegistry) bool {
	classifier, blocked := r.classifier(serviceID), r.blockedMethods(serviceID)
	if classifier == nil && blocked == "" {
		return false
	}
	return slices.ContainsFunc(subs.Subscribes(), func(frame []byte) bool {
		if methodfilter.Blocked(blocked, frame) != "" {
			return true
		}
		if classifier == nil {
			return false
		}
		_, _, denied := r.deniedSubscribe(classifier, serviceID, frame)
		return denied
	})
}

// blockedMethods is serviceID's blocked-method list, "" for none.
func (r *WSRelayer) blockedMethods(serviceID domain.ServiceID) string {
	if r.deps.BlockedMethods == nil {
		return ""
	}
	return r.deps.BlockedMethods(serviceID)
}

// deniedSubscribe reads frame and reports whether it is a subscribe to a feed
// whose flag is on for serviceID, with how to answer it.
func (r *WSRelayer) deniedSubscribe(classifier qos.SubscriptionClassifier, serviceID domain.ServiceID, frame []byte) (qos.ClientFrameInfo, wsFeedDenial, bool) {
	info := classifier.ClassifyClientFrame(frame)
	d, ok := wsFeedDenials[info.Feed]
	return info, d, ok && info.Action == qos.SubscriptionSubscribe && r.deps.Flags.IsEnabled(context.Background(), d.flag, serviceID)
}

// classifier is serviceID's subscription classifier, nil when its plugin has
// none.
func (r *WSRelayer) classifier(serviceID domain.ServiceID) qos.SubscriptionClassifier {
	if r.deps.QoS == nil {
		return nil
	}
	c, _ := r.deps.QoS.Get(serviceID).(qos.SubscriptionClassifier)
	return c
}

// denyMessage is the operator's text for serviceID's denials, "" for the
// built-in wording.
func (r *WSRelayer) denyMessage(serviceID domain.ServiceID) string {
	if r.deps.DenyMessage == nil {
		return ""
	}
	return r.deps.DenyMessage(serviceID)
}

// maxCloseReason is the most a close frame's reason can hold: a control
// frame's 125-byte payload less the 2-byte code (RFC 6455 §5.5).
const maxCloseReason = 123

// denyCloseReason is the reason of the 1008 close a connection holding a
// denied subscription gets, cut on a character boundary to what a close frame
// holds.
func (r *WSRelayer) denyCloseReason(serviceID domain.ServiceID) string {
	return cutCloseReason(cmp.Or(r.denyMessage(serviceID), "subscription no longer served on this endpoint"))
}

// cutCloseReason is reason cut on a character boundary to what a close frame
// holds.
func cutCloseReason(reason string) string {
	if len(reason) <= maxCloseReason {
		return reason
	}
	cut := maxCloseReason
	for cut > 0 && !utf8.RuneStart(reason[cut]) {
		cut--
	}
	return reason[:cut]
}

// jsonString is s as a JSON string, escaped.
func jsonString(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

// jsonRPCError is a JSON-RPC error response on a raw id; message is already
// a JSON string.
func jsonRPCError(id string, code int, message string) string {
	return `{"jsonrpc":"2.0","id":` + cmp.Or(id, "null") + `,"error":{"code":` + strconv.Itoa(code) + `,"message":` + message + `}}`
}
