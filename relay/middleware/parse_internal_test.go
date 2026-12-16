package middleware

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/pokt-network/sage/config"
	"github.com/pokt-network/sage/qos"
	"github.com/pokt-network/sage/relay"
)

// bodyReader is an io.ReadCloser whose length need not match the
// Content-Length the request declares.
type bodyReader struct{ *bytes.Reader }

func (bodyReader) Close() error { return nil }

func newRequestWithBody(t *testing.T, body []byte, declaredLength int64) *http.Request {
	t.Helper()

	req := httptest.NewRequest(http.MethodPost, "/v1", bodyReader{bytes.NewReader(body)})
	req.ContentLength = declaredLength
	return req
}

func TestReadBody_ContentLengthCases(t *testing.T) {
	body := []byte(`{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`)

	tests := []struct {
		name     string
		body     []byte
		declared int64
		want     []byte
	}{
		{"exact", body, int64(len(body)), body},
		{"absent (chunked)", body, -1, body},
		{"zero", body, 0, body},
		{"understated: body outran its header", body, 10, body},
		{"overstated: body shorter than declared", body, int64(len(body)) + 50, body},
		{"empty body, declared", nil, 0, nil},
		{"over the cap falls back to the buffer path", body, testBodyCap + 1, body},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := newRequestWithBody(t, tc.body, tc.declared)

			got, _, err := readBody(context.Background(), req, testBodyCap)
			if err != nil {
				t.Fatalf("readBody: %v", err)
			}
			if !bytes.Equal(got, tc.want) {
				t.Errorf("body = %q, want %q", got, tc.want)
			}

			// The body must still be readable by everything downstream.
			again, err := io.ReadAll(req.Body)
			if err != nil {
				t.Fatalf("re-read: %v", err)
			}
			if !bytes.Equal(again, tc.want) {
				t.Errorf("re-read body = %q, want %q", again, tc.want)
			}
		})
	}
}

// testBodyCap is a small cap so the over-the-cap cases stay cheap.
const testBodyCap = 1 << 12

func TestReadBody_RejectsOversizedBody(t *testing.T) {
	oversized := bytes.Repeat([]byte("x"), testBodyCap+1)

	// Declared truthfully (so the cap check rejects it before sizing) and
	// understated (so the read path discovers the overrun itself).
	for _, declared := range []int64{int64(len(oversized)), 1} {
		req := newRequestWithBody(t, oversized, declared)
		if _, _, err := readBody(context.Background(), req, testBodyCap); !errors.Is(err, errBodyTooLarge) {
			t.Errorf("declared=%d: err = %v, want errBodyTooLarge", declared, err)
		}
	}
}

func TestReadBody_AtExactlyTheCap(t *testing.T) {
	atCap := bytes.Repeat([]byte("x"), testBodyCap)

	req := newRequestWithBody(t, atCap, int64(len(atCap)))
	got, _, err := readBody(context.Background(), req, testBodyCap)
	if err != nil {
		t.Fatalf("a body exactly at the cap must be accepted: %v", err)
	}
	if len(got) != testBodyCap {
		t.Errorf("len = %d, want %d", len(got), testBodyCap)
	}
}

// A Content-Length past maxPresizedBody is not allocated up front: the claim
// is the client's, and a request declaring the cap and sending nothing would
// hold it for the whole read timeout. Such a body is still read whole.
func TestReadBody_LargeClaimIsNotPresized(t *testing.T) {
	r := bytes.NewReader([]byte("x"))
	if data, err := readDeclaredLength(maxPresizedBody+1, r, DefaultMaxBodyBytes); data != nil || err != nil || r.Len() != 1 {
		t.Fatalf("readDeclaredLength = (%d bytes, %v), %d left unread; want (nil, nil), 1", len(data), err, r.Len())
	}

	body := bytes.Repeat([]byte("x"), maxPresizedBody+6<<10)
	got, _, err := readBody(context.Background(), newRequestWithBody(t, body, int64(len(body))), DefaultMaxBodyBytes)
	if err != nil || !bytes.Equal(got, body) {
		t.Fatalf("readBody = (%d bytes, %v), want the %d-byte body", len(got), err, len(body))
	}
}

// BenchmarkReadBody measures the per-relay cost for a typical JSON-RPC request.
func BenchmarkReadBody(b *testing.B) {
	body := []byte(`{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`)

	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodPost, "/v1", bodyReader{bytes.NewReader(body)})
		req.ContentLength = int64(len(body))
		if _, _, err := readBody(context.Background(), req, DefaultMaxBodyBytes); err != nil {
			b.Fatal(err)
		}
	}
}

// countingBody counts what is read of a body it never runs out of until size.
type countingBody struct {
	size, read int64
}

func (b *countingBody) Read(p []byte) (int, error) {
	if b.read >= b.size {
		return 0, io.EOF
	}
	n := int64(len(p))
	if n > b.size-b.read {
		n = b.size - b.read
	}
	for i := range p[:n] {
		p[i] = ' '
	}
	b.read += n
	return int(n), nil
}

func (*countingBody) Close() error { return nil }

func parseOnce(t *testing.T, ctx context.Context, service string, body io.ReadCloser, length int64) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1", body)
	req.ContentLength = length
	req.Header.Set(serviceIDHeader, service)
	rec := httptest.NewRecorder()
	h := Parse(qos.NewRegistry(), ParseOptions{Services: []config.ServiceConfig{{ID: "eth"}}})(relay.Noop)
	_ = h.HandleRelay(relay.NewContext(ctx, req, nil, relay.NewHTTPResponseWriter(rec)))
	return rec
}

// A request for a service that is not configured is refused by Validate, after
// Parse has read its body. Parse used to read it up to the full cap (75 MiB)
// first, for anyone who named a service that does not exist. It now reads no
// more than unknownServiceBodyCap of it, and answers what Validate would.
func TestParse_UnknownServiceBodyIsNotReadToTheCap(t *testing.T) {
	for name, length := range map[string]int64{"declared": 8 << 20, "chunked": -1} {
		body := &countingBody{size: 8 << 20}
		rec := parseOnce(t, context.Background(), "nope", body, length)
		if rec.Code != http.StatusBadRequest || !bytes.Contains(rec.Body.Bytes(), []byte(`service \"nope\" is not configured`)) ||
			!bytes.Contains(rec.Body.Bytes(), []byte(`"available_services":["eth"]`)) {
			t.Errorf("%s: answered %d %s, want 400 naming the service and what exists", name, rec.Code, rec.Body)
		}
		if body.read > unknownServiceBodyCap+bytes.MinRead {
			t.Errorf("%s: read %d bytes of an unknown service's body, want at most %d", name, body.read, unknownServiceBodyCap)
		}
	}
	// A configured service still gets the whole body.
	body := &countingBody{size: 8 << 20}
	if rec := parseOnce(t, context.Background(), "eth", body, 8<<20); rec.Code == http.StatusBadRequest || body.read != 8<<20 {
		t.Errorf("a configured service: status %d after %d bytes, want the body read in full", rec.Code, body.read)
	}
}

// Bodies over largeBodyThreshold share largeBodyBudget: each holds what it read
// until its request is answered, and one that finds the budget spent is
// answered 503 instead of being read into memory beside the others.
func TestReadBody_LargeBodiesShareABudget(t *testing.T) {
	const size = 3 << 20
	free := func() bool {
		if !largeBodies.TryAcquire(largeBodyBudget) {
			return false
		}
		largeBodies.Release(largeBodyBudget)
		return true
	}

	// An ordinary body reserves nothing.
	if _, _, err := readBody(context.Background(), newRequestWithBody(t, make([]byte, 200<<10), 200<<10), DefaultMaxBodyBytes); err != nil || !free() {
		t.Fatalf("a 200 KiB body: err=%v, budget free=%v; want it read and nothing reserved", err, free())
	}

	// A large one holds its size until released.
	data, release, err := readBody(context.Background(), &http.Request{Body: &countingBody{size: size}, ContentLength: size}, DefaultMaxBodyBytes)
	if err != nil || len(data) != size {
		t.Fatalf("a %d byte body: read %d, err=%v", size, len(data), err)
	}
	if !largeBodies.TryAcquire(largeBodyBudget - size) {
		t.Fatal("the rest of the budget is not free while one body is held")
	}
	if largeBodies.TryAcquire(1) {
		t.Fatal("the held body reserved less than its size")
	}
	largeBodies.Release(largeBodyBudget - size)
	release()
	release() // a second call gives nothing back twice
	if !free() {
		t.Fatal("the budget is not whole after release")
	}

	// Budget spent: the next large body is refused once its wait ends, having
	// read no more than the threshold.
	if !largeBodies.TryAcquire(largeBodyBudget) {
		t.Fatal("budget not free")
	}
	defer largeBodies.Release(largeBodyBudget)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	body := &countingBody{size: size}
	rec := parseOnce(t, ctx, "eth", body, size)
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") == "" {
		t.Errorf("with the budget spent: %d %s (Retry-After %q), want 503 with Retry-After", rec.Code, rec.Body, rec.Header().Get("Retry-After"))
	}
	if body.read > largeBodyThreshold+bytes.MinRead {
		t.Errorf("read %d bytes while refused, want at most the threshold %d", body.read, largeBodyThreshold)
	}
	// A small body is not held up by it.
	if rec := parseOnce(t, ctx, "eth", io.NopCloser(bytes.NewReader([]byte(`{"jsonrpc":"2.0","id":1,"method":"eth_chainId"}`))), 47); rec.Code == http.StatusServiceUnavailable {
		t.Errorf("a small body was refused while the budget was spent")
	}
}

// stallingBody sends its first bytes, then blocks until told how to end.
type stallingBody struct {
	first   int64
	stalled chan struct{}
	end     chan error
}

func (b *stallingBody) Read(p []byte) (int, error) {
	if b.first > 0 {
		n := min(int64(len(p)), b.first)
		b.first -= n
		return int(n), nil
	}
	select {
	case b.stalled <- struct{}{}:
	default:
	}
	return 0, <-b.end
}

func (*stallingBody) Close() error { return nil }

func largeBodiesFree() bool {
	if !largeBodies.TryAcquire(largeBodyBudget) {
		return false
	}
	largeBodies.Release(largeBodyBudget)
	return true
}

// The budget is reserved as the bytes arrive, not from the Content-Length. A
// connection that declared the cap, sent a megabyte and stalled used to hold
// the whole claim until the read timeout, so two of them spent the budget and
// every other large body was answered 503.
func TestReadBody_AStalledUploadHoldsWhatItSentNotWhatItDeclared(t *testing.T) {
	body := &stallingBody{first: largeBodyThreshold + 10, stalled: make(chan struct{}, 1), end: make(chan error)}
	done := make(chan error, 1)
	go func() {
		_, release, err := readBody(context.Background(), &http.Request{Body: body, ContentLength: DefaultMaxBodyBytes}, DefaultMaxBodyBytes)
		release()
		done <- err
	}()
	<-body.stalled

	// The threshold it crossed, and the one chunk it has started on.
	const held = largeBodyThreshold + largeBodyChunk
	if !largeBodies.TryAcquire(largeBodyBudget - held) {
		t.Error("a stalled upload that sent about a megabyte holds more than that and one chunk of the budget")
	} else {
		largeBodies.Release(largeBodyBudget - held)
	}

	body.end <- errors.New("connection reset")
	if err := <-done; err == nil {
		t.Error("a body that failed mid-read was returned as read")
	}
	if !largeBodiesFree() {
		t.Fatal("the budget is not whole after a body failed mid-read")
	}
}

// However a large body ends, the budget gets back exactly what it held: a
// short return shrinks the budget until restart, a long one panics.
func TestReadBody_BudgetIsWholeHoweverALargeBodyEnds(t *testing.T) {
	const size = 4 << 20
	read := func(ctx context.Context, maxBody int64) error {
		_, release, err := readBody(ctx, &http.Request{Body: &countingBody{size: size}, ContentLength: size}, maxBody)
		release()
		release()
		return err
	}

	if err := read(context.Background(), DefaultMaxBodyBytes); err != nil || !largeBodiesFree() {
		t.Fatalf("read whole: err=%v, budget free=%v", err, largeBodiesFree())
	}
	if err := read(context.Background(), 2<<20); !errors.Is(err, errBodyTooLarge) || !largeBodiesFree() {
		t.Fatalf("over the cap: err=%v, budget free=%v", err, largeBodiesFree())
	}

	// Room for half of it: the wait ends part-way through the body.
	const room = 2 << 20
	if !largeBodies.TryAcquire(largeBodyBudget - room) {
		t.Fatal("budget not free")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := read(ctx, DefaultMaxBodyBytes)
	largeBodies.Release(largeBodyBudget - room)
	if !errors.Is(err, errLargeBodiesBusy) || !largeBodiesFree() {
		t.Fatalf("budget spent mid-body: err=%v, budget free=%v", err, largeBodiesFree())
	}

	// A cap above the budget: the body holds all of the budget and is read.
	big := &countingBody{size: largeBodyBudget + 3<<20}
	data, release, err := readBody(context.Background(), &http.Request{Body: big, ContentLength: big.size}, big.size)
	if err != nil || int64(len(data)) != big.size {
		t.Fatalf("a body past the budget under a cap that allows it: read %d, err=%v", len(data), err)
	}
	if largeBodies.TryAcquire(1) {
		t.Fatal("a body past the budget left some of it free")
	}
	release()
	if !largeBodiesFree() {
		t.Fatal("the budget is not whole after a body past it")
	}
}
