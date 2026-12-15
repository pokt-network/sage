package shannon

import (
	"bytes"
	"errors"
	"strings"

	"github.com/pokt-network/poktroll/pkg/crypto/protocol"
	servicetypes "github.com/pokt-network/poktroll/x/service/types"
	sdk "github.com/pokt-network/shannon-sdk"

	"github.com/pokt-network/sage/domain"
)

// Blacklist reasons. These are Prometheus label values, so the set is closed
// on purpose — see metrics.Recorder.RecordSupplierBlacklist.
const (
	blacklistReasonSignature       = "signature_error"
	blacklistReasonUnmarshal       = "unmarshal_error"
	blacklistReasonBasicValidation = "basic_validation_error"
	blacklistReasonNilPubKey       = "nil_pubkey"
	blacklistReasonPubKeyFetch     = "pubkey_fetch_error"
	blacklistReasonPayloadHash     = "payload_hash_mismatch"
	blacklistReasonUnknown         = "unknown"
)

// errPayloadHashMismatch is a response whose signature verifies and whose
// payload is not the one the signature covers.
var errPayloadHashMismatch = errors.New("relay response payload does not match its signed hash")

// checkPayloadHash compares a verified response's payload with the hash the
// supplier signed.
//
// Since poktroll v0.1.25 the signable bytes hold PayloadHash and leave the
// payload out (RelayResponse.GetSignableBytesHash), so that a proof need not
// carry the payload. The signature therefore says nothing about the payload
// bytes: anyone on the path to a supplier could swap them and the response
// still verified. Both relay miners set PayloadHash to the relay hash of the
// very Payload they marshal (poktroll relay_builders.go and
// websockets/bridge.go, pocket-relay-miner signer.go), on every transport, so
// the comparison is exact.
//
// A response with no PayloadHash is from a miner older than v0.1.25: its
// signature covers the payload itself, and there is nothing to compare.
//
// "No" is nil, not empty. The signable bytes leave the payload out whenever
// the field is non-nil, and a hash field that is on the wire with zero length
// decodes to an empty non-nil slice: a response built that way is signed over
// no payload at all, so it is compared like any other and fails.
func checkPayloadHash(resp *servicetypes.RelayResponse) error {
	if resp == nil || resp.PayloadHash == nil {
		return nil
	}
	if hash := protocol.GetRelayHashFromBytes(resp.Payload); !bytes.Equal(hash[:], resp.PayloadHash) {
		return errPayloadHashMismatch
	}
	return nil
}

// isSignatureError reports whether validation failed because the signature does
// not verify against the supplier's public key.
//
// It cannot be a plain errors.Is. The SDK formats this one sentinel with %s
// where every other validation error uses %w (shannon-sdk relay.go, in
// ValidateRelayResponse), so the sentinel is in the message text but not in the
// error chain, and errors.Is never matches it. PATH classifies with errors.Is
// alone and therefore does not recognise bad signatures at all.
//
// The errors.Is call is kept first so this starts working the moment the SDK
// fixes the verb. Below it: rule out the sentinels that do wrap correctly, then
// match what is actually in the chain — VerifySupplierOperatorSignature returns
// a poktroll ErrServiceInvalidRelayResponse, which the SDK does wrap with %w.
func isSignatureError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, sdk.ErrRelayResponseValidationSignatureError) {
		return true
	}
	if errors.Is(err, sdk.ErrRelayResponseValidationUnmarshal) ||
		errors.Is(err, sdk.ErrRelayResponseValidationBasicValidation) ||
		errors.Is(err, sdk.ErrRelayResponseValidationGetPubKey) ||
		errors.Is(err, sdk.ErrRelayResponseValidationNilSupplierPubKey) {
		return false
	}
	return errors.Is(err, servicetypes.ErrServiceInvalidRelayResponse) ||
		strings.Contains(err.Error(), sdk.ErrRelayResponseValidationSignatureError.Error())
}

// isSupplierValidationError reports whether a relay response validation failure
// is attributable to the supplier, and so should blacklist it.
//
// It covers every failure mode of sdk.ValidateRelayResponse except one:
// ErrRelayResponseValidationGetPubKey means *our* full node did not answer the
// account query. Blacklisting for that turns a local outage into a service-wide
// supplier purge — every relay would fail validation, blacklist its supplier,
// and after one pass there is nobody left to route to. (PATH blacklists on it;
// this is a deliberate divergence.)
//
// A nil public key is kept on the supplier's side of the line: it means the
// supplier's operator account has never signed a transaction, so nothing it
// returns can be verified, which is its problem to fix and ours to route around.
func isSupplierValidationError(err error) bool {
	return errors.Is(err, sdk.ErrRelayResponseValidationUnmarshal) ||
		errors.Is(err, sdk.ErrRelayResponseValidationBasicValidation) ||
		errors.Is(err, sdk.ErrRelayResponseValidationNilSupplierPubKey) ||
		errors.Is(err, errPayloadHashMismatch) ||
		isSignatureError(err)
}

// isPubKeyRelatedError reports whether a failure could be explained by the
// public key we verified against rather than by the response, and is therefore
// worth one retry against a freshly fetched key.
//
// A signature mismatch qualifies: the cached answer may be the "no key onchain"
// one taken before the supplier's first transaction.
func isPubKeyRelatedError(err error) bool {
	return errors.Is(err, sdk.ErrRelayResponseValidationGetPubKey) ||
		errors.Is(err, sdk.ErrRelayResponseValidationNilSupplierPubKey) ||
		isSignatureError(err)
}

// blacklistReason maps a validation failure to its metric label.
func blacklistReason(err error) string {
	switch {
	case errors.Is(err, sdk.ErrRelayResponseValidationUnmarshal):
		return blacklistReasonUnmarshal
	case errors.Is(err, sdk.ErrRelayResponseValidationBasicValidation):
		return blacklistReasonBasicValidation
	case errors.Is(err, sdk.ErrRelayResponseValidationNilSupplierPubKey):
		return blacklistReasonNilPubKey
	case errors.Is(err, sdk.ErrRelayResponseValidationGetPubKey):
		return blacklistReasonPubKeyFetch
	case errors.Is(err, errPayloadHashMismatch):
		return blacklistReasonPayloadHash
	case isSignatureError(err):
		return blacklistReasonSignature
	default:
		return blacklistReasonUnknown
	}
}

// validationErrorKind maps a validation failure to the domain error kind that
// carries the right attribution.
//
// A failed pubkey fetch is our full node, not the wire and not the supplier, so
// it is ErrTransport; everything else is a Shannon-level verification failure.
func validationErrorKind(err error) domain.ErrorKind {
	if errors.Is(err, sdk.ErrRelayResponseValidationGetPubKey) {
		return domain.ErrTransport
	}
	return domain.ErrProtocol
}

// supplierMetrics records supplier-attributable protocol events. Satisfied by
// metrics.Recorder; the protocol package does not import it, so that metrics
// stay optional and the protocol keeps no opinion about Prometheus.
type supplierMetrics interface {
	RecordSupplierBlacklist(serviceID domain.ServiceID, reason string)
	RecordRelayMinerError(serviceID domain.ServiceID, codespace string)
	RecordOverServedExclusion(serviceID domain.ServiceID)
	RecordOverServedLoad(serviceID domain.ServiceID, operator string, ratio float64)
	RecordKeyMismatch(serviceID domain.ServiceID, rpcType domain.RPCType)
	RecordOversizedResponse(serviceID domain.ServiceID)
	RecordResponseSize(serviceID domain.ServiceID, bytes int)
}

// noopSupplierMetrics is what supplierMetricsRecorder hands out while no
// recorder is attached, so no call site needs a nil check.
type noopSupplierMetrics struct{}

func (noopSupplierMetrics) RecordSupplierBlacklist(domain.ServiceID, string)       {}
func (noopSupplierMetrics) RecordRelayMinerError(domain.ServiceID, string)         {}
func (noopSupplierMetrics) RecordOverServedExclusion(domain.ServiceID)             {}
func (noopSupplierMetrics) RecordOverServedLoad(domain.ServiceID, string, float64) {}
func (noopSupplierMetrics) RecordKeyMismatch(domain.ServiceID, domain.RPCType)     {}
func (noopSupplierMetrics) RecordOversizedResponse(domain.ServiceID)               {}
func (noopSupplierMetrics) RecordResponseSize(domain.ServiceID, int)               {}

// SetMetrics attaches a metrics recorder to the protocol. Not safe to call
// concurrently with relays; call it at wire time.
func (p *Protocol) SetMetrics(m supplierMetrics) {
	p.metrics = m
}

// supplierMetricsRecorder makes the zero value of the metrics field safe: a
// Protocol built as a struct literal (tests do this) has never had SetMetrics
// called on it, and a nil interface would panic rather than skip a metric.
func (p *Protocol) supplierMetricsRecorder() supplierMetrics {
	if p.metrics == nil {
		return noopSupplierMetrics{}
	}
	return p.metrics
}

// handleValidationFailure applies the blacklist policy for a relay response
// that failed verification and returns the error to propagate. Shared by the
// HTTP and WebSocket paths so the two cannot drift into different policies.
//
// logAttrs are appended to the log entry as slog key/value pairs.
func (p *Protocol) handleValidationFailure(
	serviceID domain.ServiceID,
	endpointAddr domain.EndpointAddr,
	supplierAddr string,
	err error,
	logAttrs ...any,
) *domain.RelayError {
	reason := blacklistReason(err)
	blacklisted := isSupplierValidationError(err)

	attrs := append([]any{
		"component", "shannon",
		"service_id", serviceID,
		"endpoint_addr", endpointAddr,
		"supplier_addr", supplierAddr,
		"reason", reason,
		"blacklisted", blacklisted,
		"error", err,
	}, logAttrs...)
	p.logger.Error("relay response validation failed", attrs...)

	if blacklisted {
		p.bl.BlacklistSupplier(serviceID, supplierAddr)
		p.supplierMetricsRecorder().RecordSupplierBlacklist(serviceID, reason)
	}

	// The client-facing message is deliberately generic: reason (e.g.
	// "unmarshal_error") and the underlying err are internal and already in
	// the log line above. domain.ClientMessage returns Kind + Message, so a
	// clean Message here keeps the reason out of the client's response.
	return domain.NewRelayError(validationErrorKind(err), "upstream response failed verification", err, true)
}

// trackRelayMinerError surfaces the miner's own error report, if any.
//
// Call it before branching on the validation error: the field is filled in on
// responses that then fail validation, and it is the only account of what went
// wrong inside the miner — without it a miner-side failure is indistinguishable
// from a backend one.
func (p *Protocol) trackRelayMinerError(
	serviceID domain.ServiceID,
	endpointAddr domain.EndpointAddr,
	supplierAddr string,
	resp *servicetypes.RelayResponse,
) {
	minerErr := resp.GetRelayMinerError()
	if minerErr == nil {
		return
	}

	p.supplierMetricsRecorder().RecordRelayMinerError(serviceID, minerErr.Codespace)
	p.logger.Warn("relay miner reported an error",
		"component", "shannon",
		"service_id", serviceID,
		"endpoint_addr", endpointAddr,
		"supplier_addr", supplierAddr,
		"codespace", minerErr.Codespace,
		"code", minerErr.Code,
		"description", minerErr.Description,
		"message", minerErr.Message,
	)
}

// unsignedMinerError returns the miner's own error report when a response
// failed only for want of what a relay has (basic validation: the signature
// above all) and carries one: the miner refusing, not a response to verify.
// Nil otherwise, including for a signed response with a report attached.
func unsignedMinerError(resp *servicetypes.RelayResponse, err error) *domain.MinerError {
	m := resp.GetRelayMinerError()
	if m == nil || !errors.Is(err, sdk.ErrRelayResponseValidationBasicValidation) {
		return nil
	}
	return &domain.MinerError{Codespace: m.Codespace, Code: m.Code, Message: m.Message}
}
