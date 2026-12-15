package heuristic

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/tidwall/gjson"

	"github.com/pokt-network/sage/domain"
)

// Analyze performs tiered analysis of a relay response to determine retry, circuit-break,
// and penalty decisions. The tiers short-circuit: if a tier produces a high-confidence
// result, later tiers are skipped.
//
// Tiers:
//
//	0: HTTP status code
//	1: Structural (empty body, HTML, plain text)
//	2: Protocol (JSON-RPC parsing and error code classification)
//	3: Indicator patterns (content matching)
func Analyze(response []byte, httpStatusCode int, rpcType domain.RPCType) AnalysisResult {
	return analyze(response, httpStatusCode, rpcType, false)
}

// RESTDocumentAnswer grades a REST answer as Analyze does, with a 2xx JSON
// document read as the route's answer by Tier 3 (matchIndicator). Only behind
// featureflag.FlagRESTDocumentsAsAnswers, off by default.
func RESTDocumentAnswer(response []byte, httpStatusCode int) AnalysisResult {
	return analyze(response, httpStatusCode, domain.RPCTypeREST, httpStatusCode/100 == 2)
}

func analyze(response []byte, httpStatusCode int, rpcType domain.RPCType, documentIsAnswer bool) AnalysisResult {
	// Over-servicing rejections must be checked before the HTTP status tier:
	// the signal arrives on both HTTP 200 (poktroll relay-miner) and HTTP 429
	// (HA relay-miner), and a 429 would otherwise be classified as a penalizable
	// rate limit. The supplier correctly enforced its per-session allocation —
	// do not penalize or circuit-break it.
	if overServicedPayload(response) {
		return overServicedResult()
	}

	// Tier 0: HTTP status code.
	if result, done := analyzeTier0(httpStatusCode, response, rpcType); done {
		return result
	}

	// gRPC replies are framed protobuf, and every tier below reads the body as
	// text: IsPlainText returns true for anything not starting with '{', '['
	// or '<', so a perfectly good protobuf answer trips "plain_text_response",
	// gets retried across suppliers, and penalizes each one for answering
	// correctly. A gRPC call reports its own outcome in grpc-status, which the
	// transport has already turned into an error before reaching here.
	if rpcType == domain.RPCTypeGRPC {
		return analyzeGRPC(response)
	}

	// Tier 1: Structural checks.
	if result, done := analyzeTier1(response, httpStatusCode); done {
		return result
	}

	// Tier 2: Protocol-level analysis.
	if result, done := analyzeTier2(response); done {
		return result
	}

	// Tier 3: Indicator pattern matching.
	if result := matchIndicator(response, documentIsAnswer); result != nil {
		return *result
	}

	// No issues detected — treat as success.
	return successResult()
}

// RESTBodyAnswer reports whether a REST answer the structural rules grade
// down (an empty or plain-text body) is the answer the route gives, and
// returns the verdict passing it: a 2xx, empty or text. A HEAD, a health route
// that answers 200 with nothing (the beacon API's, by spec), a text or
// bare-scalar body. Only behind featureflag.FlagRESTBodiesAsAnswers, off by
// default: nothing but the relay verdict catches a REST face answering 200
// with nothing to every route (the TRON REST face has no probe, and a
// passthrough service none unless configured), so passing such answers is a
// per-service choice. Never a redirect: the relay miner does not follow one,
// and an empty 301 is a stake behind a load balancer, not an answer.
func RESTBodyAnswer(body []byte, httpStatusCode int) (AnalysisResult, bool) {
	if httpStatusCode < 200 || httpStatusCode >= 300 || (!IsEmpty(body) && !IsPlainText(body)) {
		return AnalysisResult{}, false
	}
	return successResult(), true
}

// NotificationAnswer reports whether an empty 2xx is the answer the request
// asked for, and returns the verdict passing it. A JSON-RPC request with no
// `id` member is a notification, which a node answers with nothing (JSON-RPC
// 2.0 §4.1). Graded by the structural rules that answer is empty_response:
// the heaviest penalty, a circuit-breaker vote and a retry on the next host,
// so one client sending notifications could drive down every host of a
// service. `"id": null` is not a notification and is not passed.
func NotificationAnswer(request, body []byte, httpStatusCode int) (AnalysisResult, bool) {
	if httpStatusCode < 200 || httpStatusCode >= 300 || !IsEmpty(body) {
		return AnalysisResult{}, false
	}
	req := gjson.ParseBytes(request)
	if !req.IsObject() || !req.Get("method").Exists() || req.Get("id").Exists() {
		return AnalysisResult{}, false
	}
	return successResult(), true
}

// CometBFTErrorAnswer reports whether a response is a CometBFT node's own
// JSON-RPC error answer: CometBFT sends every handler error, a client's miss
// included (a height past the head, a pruned height, a transaction not found),
// as HTTP 500 with the JSON-RPC error envelope. The 500 is its transport habit,
// not a server fault, so the answer is graded by its body as a 200 would be.
// Until 2026-10-05 it was graded http_5xx, a major penalty and a retry, so an
// operator that passed the node's status through truthfully paid for every
// client's miss; mainnet comet_bft 5xx were then charged to three operators
// at about 13,000 an hour.
func CometBFTErrorAnswer(rpcType domain.RPCType, statusCode int, body []byte) bool {
	if rpcType != domain.RPCTypeCometBFT || statusCode != http.StatusInternalServerError {
		return false
	}
	a, ok := parseJSONRPC(body)
	return ok && a.hasError && (!a.hasResult || a.resultIsNull)
}

// analyzeTier0 checks HTTP status codes.
func analyzeTier0(statusCode int, response []byte, rpcType domain.RPCType) (AnalysisResult, bool) {
	switch {
	case CometBFTErrorAnswer(rpcType, statusCode, response):
		return AnalysisResult{}, false // graded by the body (Tier 2)

	// A node's 5xx, relayed inside a signed response. Retried and scored
	// major, no breaker vote: one 5xx is a weak statement about a host. On
	// the 2026-09-14 canary osmosis's REST 5xx stream was mostly queries a
	// node answers 500 to by design (a cosmwasm smart query against the
	// wrong contract), and at critical with a breaker vote per event the
	// host paid for the client's query. A real 5xx stream still moves the
	// rate term at major; the breaker keeps its votes for the verdicts that
	// say the host itself is gone (connect failed, HTML error page, empty
	// body). The miner's own 5xx (upstream_5xx, transport.go) is minor.
	case statusCode >= 500:
		return AnalysisResult{
			ShouldRetry:     true,
			ShouldPenalize:  true,
			PenaltySeverity: SeverityMajor,
			Attribution:     AttrSupplier,
			Confidence:      0.85,
			Reason:          "http_5xx",
			Details:         fmt.Sprintf("HTTP %d server error", statusCode),
			HTTPStatus:      statusCode,
		}, true

	case statusCode == 429:
		return AnalysisResult{
			ShouldRetry:        true,
			ShouldCircuitBreak: false, // rate limit — not broken, just busy
			ShouldPenalize:     true,
			PenaltySeverity:    SeverityMinor,
			Attribution:        AttrSupplier,
			Confidence:         0.95,
			Reason:             "http_429",
			Details:            "rate limited",
		}, true

	// 408 is the one 4xx that is not a statement about the request: the
	// supplier's own server gave up waiting. SAGE never emits one — a
	// gateway-side relay timeout is a 504 (`router.statusForError`) — so
	// every 408 a client sees came from a supplier and was handed straight
	// through, unretried, because the branch below reads it as the client's
	// mistake. On REST and CometBFT that is every 408, since
	// frontDoorRefusal only claims 401 and 403 there; on the 2026-09-05
	// canary shentu answered 81.43% of its requests that way, and moonriver
	// and persistence 71% and 65%, with rotation available the whole time.
	//
	// Retry only. The combined change of 2026-09-02 (`26f22c5`) also scored
	// the supplier down and quadrupled the client-facing 408 rate, so it was
	// reverted whole (`01a96ca`); the penalty is the half that concentrates
	// traffic onto a shrinking tier-1 set. Retry exhaustion delivers the
	// upstream's own response (`router.go`), so a retried 408 ends as a 200
	// or as the same 408 the caller would have got anyway — this half cannot
	// raise the rate it is meant to lower. No method blocking either: a
	// timeout says nothing about which methods the host serves.
	//
	// This case must sit ABOVE the front-door branch below, and the first cut
	// of it did not. On JSON-RPC frontDoorRefusal claims every 4xx, so a 408
	// whose body was not JSON — 448 of 455 of them on the 2026-09-05 canary —
	// was graded http_4xx_page: penalised AND method-blocked. That shipped the
	// penalty half for most 408s under a change described as the retry half
	// alone, and left reason="http_408" matching 7 events out of 455, so the
	// effect could not be selected on either.
	//
	// The penalty half is back since 2026-09-15, as a major error (the same
	// weight as transport_timeout, and so half a failure in the chronic
	// term), behind the penalize_408 flag so it can be turned off live. On
	// mainnet one operator answered 408 to half of bsc's and arb-one's relays
	// and sat at 97-100, because nothing scored the 408s, and its pages
	// reached clients. What made the 2026-09-02 revert necessary — demotion
	// concentrating traffic onto a shrinking tier 1 — is bounded now: the
	// chronic term demotes but never removes (516616b), and a narrowing
	// never leaves the pool without vouched capacity. Watch the client 408
	// and 5xx share against PATH after it rolls; the flag is the undo.
	case statusCode == http.StatusRequestTimeout:
		return AnalysisResult{
			ShouldRetry:        true,
			ShouldCircuitBreak: false, // slow or overloaded, not broken
			ShouldPenalize:     true,
			PenaltySeverity:    SeverityMajor,
			Attribution:        AttrSupplier,
			Confidence:         0.90,
			Reason:             "http_408",
			Details:            "supplier request timeout",
		}, true

	// A JSON-RPC server reports a client's mistake inside a JSON-RPC
	// envelope, whatever status it puts on it. A 4xx carrying anything else —
	// an HTML 404 page, an empty body — is the supplier's HTTP layer answering
	// for a backend that never saw the request: a misrouted vhost, a proxy
	// with no upstream. That is the supplier's, and another supplier will
	// answer; the host should not see this method again for a while.
	//
	// On a REST or CometBFT request only a 401 or 403 without JSON is read
	// the same way. The gateway signs every relay, so a client cannot be
	// refused access: a plain-text "Access Denied" is the supplier's front
	// door, not the chain's API. A non-JSON 404 stays the client's — it is
	// what asking for a path that does not exist looks like. Until
	// 2026-09-04 every REST 4xx was the client's, so a supplier answering
	// 403 to valid requests was graded by probes alone and client traffic
	// never moved its score — the canary's eth-beacon case.
	case statusCode >= 400 && statusCode < 500 && frontDoorRefusal(rpcType, statusCode) && !gjson.ValidBytes(response):
		return AnalysisResult{
			ShouldRetry:        true,
			ShouldCircuitBreak: false,
			ShouldPenalize:     true,
			PenaltySeverity:    SeverityMinor,
			MethodBlocking:     true,
			Attribution:        AttrSupplier,
			Confidence:         0.85,
			Reason:             "http_4xx_page",
			Details:            fmt.Sprintf("HTTP %d with a non-JSON body on a %s request", statusCode, rpcType),
		}, true

	// A 4xx in which the endpoint says it cannot serve the method at all —
	// a node without a transaction indexer answering a tx lookup with 400 —
	// is not the client's mistake: another endpoint serves the method. It is
	// graded as that indicator: retried elsewhere, not penalized, and the
	// method kept off the host for a while. Read as the client's, it reached
	// the client while other operators held what it asked for.
	case statusCode >= 400 && statusCode < 500:
		if result, ok := methodUnserved(response); ok {
			return result, true
		}
		return AnalysisResult{
			ShouldRetry:        false,
			ShouldCircuitBreak: false,
			ShouldPenalize:     false,
			Attribution:        AttrClient,
			Confidence:         0.85,
			Reason:             "http_4xx",
			Details:            fmt.Sprintf("HTTP %d client error", statusCode),
		}, true

	default:
		// 2xx — continue to body analysis; status alone doesn't mean success.
		// 1xx, 3xx — no strong signal.
		return AnalysisResult{}, false
	}
}

// isBodylessStatus reports whether an HTTP status is defined to carry no
// response body.
func isBodylessStatus(code int) bool {
	return code == http.StatusNoContent ||
		code == http.StatusResetContent ||
		code == http.StatusNotModified
}

// analyzeTier1 performs structural checks on the response body.
// analyzeGRPC is the whole of response analysis for gRPC. There is no text to
// inspect and no JSON-RPC envelope to classify — a unary reply is one
// length-prefixed frame, so the only thing the body can be wrong about is not
// being there at all.
func analyzeGRPC(body []byte) AnalysisResult {
	if IsEmpty(body) {
		return AnalysisResult{
			ShouldRetry:        true,
			ShouldCircuitBreak: true,
			ShouldPenalize:     true,
			PenaltySeverity:    SeverityMajor,
			Attribution:        AttrSupplier,
			Confidence:         0.85,
			Reason:             "empty_response",
			Details:            "gRPC response carried no message frame",
		}
	}
	return successResult()
}

func analyzeTier1(body []byte, httpStatusCode int) (AnalysisResult, bool) {
	if IsEmpty(body) {
		// 204, 205 and 304 are defined to carry no body, so an empty payload on
		// one of them is the endpoint behaving correctly. Only a status that
		// promised content can have failed to deliver it — and that promise is
		// what the penalty below is for.
		if isBodylessStatus(httpStatusCode) {
			return successResult(), true
		}

		// Critical, not major: no RPC type SAGE forwards has a valid zero-length
		// response, and the relay is signed and settleable regardless of what
		// the supplier put in the body. That makes an empty payload a protocol
		// violation rather than a bad moment.
		return AnalysisResult{
			ShouldRetry:        true,
			ShouldCircuitBreak: true,
			ShouldPenalize:     true,
			PenaltySeverity:    SeverityCritical,
			Attribution:        AttrSupplier,
			Confidence:         0.85,
			Reason:             "empty_response",
			Details:            "response body is empty",
		}, true
	}

	if IsHTML(body) {
		return AnalysisResult{
			ShouldRetry:        true,
			ShouldCircuitBreak: true,
			ShouldPenalize:     true,
			PenaltySeverity:    SeverityCritical,
			Attribution:        AttrSupplier,
			Confidence:         0.90,
			Reason:             "html_response",
			Details:            "response is HTML (likely proxy error page)",
		}, true
	}

	if IsPlainText(body) {
		// A node refusing a method it does not serve, in its own words:
		// java-tron's lite fullnode answers its closed history routes with a
		// 200 and "this API is closed because this node is a lite fullnode".
		// The same wording as a JSON-RPC error is method_unsupported; as
		// plain text it was a major penalty, about 3,600 an hour across two
		// tron operators (mainnet, 2026-10-05).
		if msg := strings.ToLower(string(body[:min(len(body), 512)])); reportsMethodUnsupported(msg) {
			return methodUnsupported("plain text: " + strings.TrimSpace(msg)), true
		}
		return AnalysisResult{
			ShouldRetry:        true,
			ShouldCircuitBreak: false,
			ShouldPenalize:     true,
			PenaltySeverity:    SeverityMajor,
			Attribution:        AttrSupplier,
			Confidence:         0.75,
			Reason:             "plain_text_response",
			Details:            "response is plain text (not JSON)",
		}, true
	}

	return AnalysisResult{}, false
}

// analyzeTier2 performs JSON-RPC protocol analysis.
func analyzeTier2(body []byte) (AnalysisResult, bool) {
	analysis, isJSONRPC := parseJSONRPC(body)
	if !isJSONRPC {
		// Not JSON-RPC — valid REST/CometBFT, or a broken JSON-RPC body that
		// Tier 1/3 handles.
		return AnalysisResult{}, false
	}

	// Both result (non-null) AND error present — fabricated/corrupted response.
	if analysis.hasResult && !analysis.resultIsNull && analysis.hasError {
		return AnalysisResult{
			ShouldRetry:        true,
			ShouldCircuitBreak: true,
			ShouldPenalize:     true,
			PenaltySeverity:    SeverityFatal,
			Attribution:        AttrSupplier,
			Confidence:         0.95,
			Reason:             "fabricated_response",
			Details:            "response has both non-null result and error (fabricated)",
		}, true
	}

	// Error-only response (or result:null + error, which is a valid error-only pattern).
	if analysis.hasError {
		result := classifyJSONRPCError(analysis.errorCode, analysis.errorText())
		return result, true
	}

	// A result and no error — success. result:null counts: it is a valid
	// answer (eth_getTransactionReceipt for a pending tx), as is an empty
	// object (a CometBFT health check).
	if analysis.hasResult {
		return successResult(), true
	}

	return AnalysisResult{}, false
}

// frontDoorRefusal reports whether a 4xx with no JSON body is the supplier's
// HTTP layer rather than the client's mistake: any such 4xx on JSON-RPC
// (the backend would have answered in an envelope), and an access refusal
// on REST or CometBFT, where a wrong path is legitimately a bare 404.
func frontDoorRefusal(rpcType domain.RPCType, statusCode int) bool {
	switch rpcType {
	case domain.RPCTypeJSONRPC:
		return true
	case domain.RPCTypeREST, domain.RPCTypeCometBFT:
		return statusCode == http.StatusUnauthorized || statusCode == http.StatusForbidden
	}
	return false
}
