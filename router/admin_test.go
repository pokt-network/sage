package router

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/pokt-network/sage/circuitbreaker"
	"github.com/pokt-network/sage/domain"
	"github.com/pokt-network/sage/featureflag"
	"github.com/pokt-network/sage/methodblock"
	"github.com/pokt-network/sage/qos"
	"github.com/pokt-network/sage/reputation"
	"github.com/pokt-network/sage/tuning"
)

// --- Mocks ---

// mockFlagStore implements featureflag.FlagStore in memory.
type mockFlagStore struct {
	flags map[string]featureflag.FlagState
	// globalDeleted records a global DELETE per flag: the mock keeps the
	// entry so its per-service overrides survive, as the real stores do.
	globalDeleted map[string]bool
}

func newMockFlagStore() *mockFlagStore {
	return &mockFlagStore{flags: make(map[string]featureflag.FlagState), globalDeleted: make(map[string]bool)}
}

func (m *mockFlagStore) IsEnabled(_ context.Context, flag string, _ domain.ServiceID) bool {
	if s, ok := m.flags[flag]; ok {
		return s.Enabled
	}
	return false
}

func (m *mockFlagStore) Set(_ context.Context, flag string, enabled bool) error {
	s := m.flags[flag]
	s.Enabled = enabled
	m.flags[flag] = s
	return nil
}

func (m *mockFlagStore) SetForService(_ context.Context, flag string, serviceID domain.ServiceID, enabled bool) error {
	s := m.flags[flag]
	if s.ServiceOverrides == nil {
		s.ServiceOverrides = make(map[domain.ServiceID]bool)
	}
	s.ServiceOverrides[serviceID] = enabled
	m.flags[flag] = s
	return nil
}

func (m *mockFlagStore) GetAll(_ context.Context) (map[string]featureflag.FlagState, error) {
	out := make(map[string]featureflag.FlagState, len(m.flags))
	for k, v := range m.flags {
		out[k] = v
	}
	return out, nil
}

// DeleteGlobal removes the global value only, mirroring FlagStore.
func (m *mockFlagStore) DeleteGlobal(ctx context.Context, flag string) error {
	return m.Delete(ctx, flag, "")
}

func (m *mockFlagStore) Delete(_ context.Context, flag string, serviceID domain.ServiceID) error {
	if serviceID == "" {
		m.globalDeleted[flag] = true
		s := m.flags[flag]
		if len(s.ServiceOverrides) == 0 {
			delete(m.flags, flag)
			return nil
		}
		s.Enabled = false
		m.flags[flag] = s
		return nil
	}
	s := m.flags[flag]
	delete(s.ServiceOverrides, serviceID)
	m.flags[flag] = s
	return nil
}

// mockRepService implements reputation.Service in memory.
type mockRepService struct {
	scores map[string]float64
}

func newMockRepService() *mockRepService {
	return &mockRepService{scores: make(map[string]float64)}
}

func (m *mockRepService) RecordSignal(_ context.Context, serviceID domain.ServiceID, endpoint domain.EndpointAddr, _ domain.RPCType, _ reputation.Signal) error {
	return nil
}

func (m *mockRepService) GetScore(_ context.Context, serviceID domain.ServiceID, endpoint domain.EndpointAddr, _ domain.RPCType) (float64, error) {
	key := string(serviceID) + ":" + string(endpoint)
	return m.scores[key], nil
}

func (m *mockRepService) GetScores(_ context.Context, serviceID domain.ServiceID) (map[string]float64, error) {
	prefix := string(serviceID) + ":"
	out := make(map[string]float64)
	for k, v := range m.scores {
		if len(k) > len(prefix) && k[:len(prefix)] == prefix {
			out[k[len(prefix):]] = v
		}
	}
	return out, nil
}

func (m *mockRepService) SelectBest(_ context.Context, _ domain.ServiceID, endpoints domain.EndpointAddrList, _ domain.RPCType) domain.EndpointAddr {
	if len(endpoints) == 0 {
		return ""
	}
	return endpoints[0]
}

func (m *mockRepService) SelectSpread(_ context.Context, _ domain.ServiceID, endpoints domain.EndpointAddrList, _ domain.RPCType, _ map[domain.EndpointAddr]int) domain.EndpointAddr {
	if len(endpoints) == 0 {
		return ""
	}
	return endpoints[0]
}

func (m *mockRepService) ResetScore(_ context.Context, serviceID domain.ServiceID, endpoint domain.EndpointAddr) error {
	key := string(serviceID) + ":" + string(endpoint)
	if _, ok := m.scores[key]; !ok {
		return reputation.ErrNoScore
	}
	m.scores[key] = 100
	return nil
}

func (m *mockRepService) Vouched(_ context.Context, _ domain.ServiceID, _ domain.EndpointAddr, _ domain.RPCType) bool {
	return true
}

// mockRepStateService is mockRepService plus reputation.StateLister, for the
// admin listing. It is kept separate from mockRepService on purpose: the
// listing falls back to the plain {key: score} shape when the service does not
// implement the optional interface, and that fallback needs a fake without it.
type mockRepStateService struct {
	*mockRepService
	states map[string]reputation.StateView
}

func (m *mockRepStateService) GetStates(_ context.Context, _ domain.ServiceID) (map[string]reputation.StateView, error) {
	return m.states, nil
}

// --- Helper ---

func newTestAdmin(
	flags featureflag.FlagStore,
	repSvc reputation.Service,
	tl *reputation.Timeline,
	breaker *circuitbreaker.Breaker,
	qosReg *qos.Registry,
) *AdminAPI {
	return NewAdminAPI(flags, repSvc, tl, breaker, nil, nil, nil, 0, qosReg, tuning.NewStore(), nil, nil, discardLogger())
}

// newTestAdminAPIWithBlocks is the same as newTestAdmin, plus a method-block
// store, for tests that exercise the method-blocks admin routes.
func newTestAdminAPIWithBlocks(t *testing.T, store *methodblock.Store) *AdminAPI {
	t.Helper()
	flags := newMockFlagStore()
	repSvc := newMockRepService()
	tl := reputation.NewTimeline(100)
	breaker := circuitbreaker.New()
	qosReg := qos.NewRegistry()
	return NewAdminAPI(flags, repSvc, tl, breaker, store, nil, nil, 0, qosReg, tuning.NewStore(), nil, nil, discardLogger())
}

func newAdminServer(t *testing.T) (*AdminAPI, *httptest.Server) {
	t.Helper()

	flags := newMockFlagStore()
	_ = flags.Set(context.Background(), "hedge", true)
	_ = flags.Set(context.Background(), "retry", false)

	repSvc := newMockRepService()
	repSvc.scores["eth:supplier1-example.com"] = 82.5
	repSvc.scores["eth:supplier2-example2.com"] = 55.0

	tl := reputation.NewTimeline(100)
	tl.Record("eth:supplier1-example.com", reputation.TimelineEvent{
		Timestamp: time.Now(),
		Event:     "signal",
		Detail:    "test event",
		Score:     82.5,
	})

	breaker := circuitbreaker.New()

	qosReg := qos.NewRegistry()

	admin := newTestAdmin(flags, repSvc, tl, breaker, qosReg)

	mux := http.NewServeMux()
	admin.RegisterRoutes(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	return admin, srv
}

// --- Feature flag tests ---

func TestAdminListFlags(t *testing.T) {
	_, srv := newAdminServer(t)

	resp, err := http.Get(srv.URL + "/admin/flags")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("status = %d, want 200", resp.StatusCode)
	}

	var out map[string]featureflag.FlagState
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	if _, ok := out["hedge"]; !ok {
		t.Error("expected 'hedge' flag in response")
	}
	if out["hedge"].Enabled != true {
		t.Error("expected hedge to be enabled")
	}
}

func TestAdminSetFlag(t *testing.T) {
	_, srv := newAdminServer(t)

	body := `{"enabled": false}`
	req, err := http.NewRequest(http.MethodPut, srv.URL+"/admin/flags/hedge", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("status = %d, want 200", resp.StatusCode)
	}

	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	if out["flag"] != "hedge" {
		t.Errorf("flag = %v, want hedge", out["flag"])
	}
	if out["enabled"] != false {
		t.Errorf("enabled = %v, want false", out["enabled"])
	}
}

// A flag write that names no flag, or does not say on or off, changes nothing
// and says so. Both were a 200: `{}` and a misspelled key decoded to false,
// which turned the flag off on every instance, and a misspelled flag name
// stored a value nothing reads.
func TestAdminSetFlag_RefusesWhatItCannotMean(t *testing.T) {
	api, srv := newAdminServer(t)
	store := api.flags.(*mockFlagStore)
	for _, tc := range []struct {
		name, path, body string
		want             int
	}{
		{"empty object", "/admin/flags/hedge", `{}`, http.StatusBadRequest},
		{"misspelled key", "/admin/flags/hedge", `{"enable": true}`, http.StatusBadRequest},
		{"null", "/admin/flags/hedge", `{"enabled": null}`, http.StatusBadRequest},
		{"not a bool", "/admin/flags/hedge", `{"enabled": "yes"}`, http.StatusBadRequest},
		{"per service, empty object", "/admin/flags/hedge/eth", `{}`, http.StatusBadRequest},
		{"unknown flag", "/admin/flags/hedg", `{"enabled": false}`, http.StatusNotFound},
		{"unknown flag, per service", "/admin/flags/hedg/eth", `{"enabled": false}`, http.StatusNotFound},
	} {
		req, err := http.NewRequest(http.MethodPut, srv.URL+tc.path, strings.NewReader(tc.body))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Errorf("%s: status = %d, want %d", tc.name, resp.StatusCode, tc.want)
		}
	}
	if st := store.flags["hedge"]; !st.Enabled || len(st.ServiceOverrides) != 0 {
		t.Errorf("hedge is now %+v, want it left on with no override", st)
	}
	if _, stored := store.flags["hedg"]; stored {
		t.Error("a flag that does not exist was stored")
	}
}

func TestAdminDeleteFlagForService(t *testing.T) {
	api, srv := newAdminServer(t)
	ctx := context.Background()
	_ = api.flags.SetForService(ctx, "retry", "eth", true)
	store := api.flags.(*mockFlagStore)
	if _, ok := store.flags["retry"].ServiceOverrides["eth"]; !ok {
		t.Fatal("precondition: override set")
	}

	req, err := http.NewRequest(http.MethodDelete, srv.URL+"/admin/flags/retry/eth", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if _, ok := store.flags["retry"].ServiceOverrides["eth"]; ok {
		t.Fatal("override still in force after DELETE; the service must follow the global value again")
	}
}

// The global DELETE removes the value the global PUT set and leaves the
// per-service overrides alone; the flag follows its default again.
func TestAdminDeleteFlagGlobal(t *testing.T) {
	api, srv := newAdminServer(t)
	store := api.flags.(*mockFlagStore)
	ctx := context.Background()
	if err := store.Set(ctx, "retry", false); err != nil {
		t.Fatal(err)
	}
	if err := store.SetForService(ctx, "retry", "eth", true); err != nil {
		t.Fatal(err)
	}

	req, err := http.NewRequest(http.MethodDelete, srv.URL+"/admin/flags/retry", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if !store.globalDeleted["retry"] {
		t.Fatal("global value still in force after DELETE; the flag must follow its default again")
	}
	if _, ok := store.flags["retry"].ServiceOverrides["eth"]; !ok {
		t.Fatal("the global DELETE removed a per-service override; those have their own route")
	}
}

func TestAdminSetFlagForService(t *testing.T) {
	_, srv := newAdminServer(t)

	body := `{"enabled": true}`
	req, err := http.NewRequest(http.MethodPut, srv.URL+"/admin/flags/retry/eth", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("status = %d, want 200", resp.StatusCode)
	}

	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	if out["service_id"] != "eth" {
		t.Errorf("service_id = %v, want eth", out["service_id"])
	}
}

// --- Reputation tests ---

func TestAdminGetReputation(t *testing.T) {
	_, srv := newAdminServer(t)

	resp, err := http.Get(srv.URL + "/admin/reputation/eth")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("status = %d, want 200", resp.StatusCode)
	}

	var out map[string]float64
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	if len(out) != 2 {
		t.Errorf("got %d endpoints, want 2", len(out))
	}
	score, ok := out["supplier1-example.com"]
	if !ok {
		t.Error("expected supplier1 in reputation response")
	}
	if score != 82.5 {
		t.Errorf("score = %f, want 82.5", score)
	}
}

// A service that implements reputation.StateLister gets the full state row per
// key — the effective score plus the two terms it is made of, the attempt
// counts and the probe-only marker — not just a number.
func TestAdmin_GetReputation_ReturnsStateRows(t *testing.T) {
	repSvc := &mockRepStateService{
		mockRepService: newMockRepService(),
		states: map[string]reputation.StateView{
			"https://a": {
				Score:           77,
				Additive:        100,
				Rate:            0.002,
				Penalty:         -23,
				Attempts:        40000,
				TrafficAttempts: 39990,
				LatencyMS:       130,
			},
		},
	}
	admin := newTestAdmin(newMockFlagStore(), repSvc, reputation.NewTimeline(10), circuitbreaker.New(), qos.NewRegistry())
	mux := http.NewServeMux()
	admin.RegisterRoutes(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	resp, err := http.Get(srv.URL + "/admin/reputation/eth")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	var body map[string]map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	row, ok := body["https://a"]
	if !ok {
		t.Fatalf("expected key https://a in %v", body)
	}
	for _, tc := range []struct {
		field string
		want  any
	}{
		{"score", 77.0},
		{"additive", 100.0},
		{"rate", 0.002},
		{"penalty", -23.0},
		{"attempts", 40000.0},
		{"traffic_attempts", 39990.0},
		{"probe_only", false},
		{"latency_ms", 130.0},
	} {
		if row[tc.field] != tc.want {
			t.Errorf("%s = %v (%T), want %v", tc.field, row[tc.field], row[tc.field], tc.want)
		}
	}
}

// A reputation service that is only reputation.Service — every test stub, and
// any future implementation that does not opt in — still answers with the old
// {key: score} shape rather than an error or an empty listing.
func TestAdmin_GetReputation_FallsBackToScoresWithoutStateLister(t *testing.T) {
	repSvc := newMockRepService()
	repSvc.scores["eth:https://a"] = 42.5
	if _, isLister := any(repSvc).(reputation.StateLister); isLister {
		t.Fatal("mockRepService must not implement StateLister; the fallback would go untested")
	}
	admin := newTestAdmin(newMockFlagStore(), repSvc, reputation.NewTimeline(10), circuitbreaker.New(), qos.NewRegistry())
	mux := http.NewServeMux()
	admin.RegisterRoutes(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	resp, err := http.Get(srv.URL + "/admin/reputation/eth")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	var body map[string]float64
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body["https://a"] != 42.5 {
		t.Errorf("score = %v, want 42.5", body["https://a"])
	}
}

func TestAdminResetReputation(t *testing.T) {
	_, srv := newAdminServer(t)

	endpoint := "supplier1-example.com"
	req, err := http.NewRequest(http.MethodPost,
		srv.URL+"/admin/reputation/reset/eth/"+endpoint,
		nil)
	if err != nil {
		t.Fatal(err)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("status = %d, want 200", resp.StatusCode)
	}

	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	if out["status"] != "reset" {
		t.Errorf("status = %q, want reset", out["status"])
	}
}

// A target no recorded score matches is a 404 and creates nothing: the
// ops-observed phantom keys came from a reset named by a listing key.
func TestAdminResetReputation_UnknownTargetIs404(t *testing.T) {
	api, srv := newAdminServer(t)
	before := len(api.repService.(*mockRepService).scores)

	req, err := http.NewRequest(http.MethodPost, srv.URL+"/admin/reputation/reset/eth/https://nobody.example|rest", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", resp.StatusCode)
	}
	if got := len(api.repService.(*mockRepService).scores); got != before {
		t.Fatalf("an unmatched reset created %d key(s)", got-before)
	}
}

// --- Circuit breaker tests ---

func TestAdminClearCircuitBreaker(t *testing.T) {
	_, srv := newAdminServer(t)

	req, err := http.NewRequest(http.MethodPost, srv.URL+"/admin/circuit-breaker/clear/eth", nil)
	if err != nil {
		t.Fatal(err)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("status = %d, want 200", resp.StatusCode)
	}

	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	if out["service_id"] != "eth" {
		t.Errorf("service_id = %v, want eth", out["service_id"])
	}
	if _, ok := out["cleared_domains"]; !ok {
		t.Error("expected cleared_domains in response")
	}
}

func TestAdminGetCircuitBreaker(t *testing.T) {
	_, srv := newAdminServer(t)

	resp, err := http.Get(srv.URL + "/admin/circuit-breaker/eth")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("status = %d, want 200", resp.StatusCode)
	}

	// The result is a map (possibly empty if nothing is broken).
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
}

// --- Timeline tests ---

func TestAdminGetTimeline(t *testing.T) {
	_, srv := newAdminServer(t)

	resp, err := http.Get(srv.URL + "/admin/timeline/eth")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("status = %d, want 200", resp.StatusCode)
	}

	var out []any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	// We recorded one event in newAdminServer.
	if len(out) != 1 {
		t.Errorf("expected 1 timeline event, got %d", len(out))
	}
}

func TestAdminGetTimelineEndpoint(t *testing.T) {
	_, srv := newAdminServer(t)

	endpoint := "supplier1-example.com"
	resp, err := http.Get(srv.URL + "/admin/timeline/eth/" + endpoint)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("status = %d, want 200", resp.StatusCode)
	}

	var out []any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	if len(out) != 1 {
		t.Errorf("expected 1 timeline event, got %d", len(out))
	}
}

// --- Config dump test ---

func TestAdminGetConfig(t *testing.T) {
	_, srv := newAdminServer(t)

	resp, err := http.Get(srv.URL + "/admin/config")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("status = %d, want 200", resp.StatusCode)
	}

	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	if _, ok := out["services"]; !ok {
		t.Error("expected 'services' in config dump")
	}
	if _, ok := out["flags"]; !ok {
		t.Error("expected 'flags' in config dump")
	}
	if _, ok := out["qos"]; !ok {
		t.Error("expected 'qos' in config dump")
	}
}
