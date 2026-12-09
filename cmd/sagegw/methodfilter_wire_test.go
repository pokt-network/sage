package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/pokt-network/sage/config"
	"github.com/pokt-network/sage/internal/safego"
	"github.com/pokt-network/sage/tuning"
)

// The whole path an operator uses: a PUT on the admin API's tuning route makes
// the built gateway refuse the method on its relay port with 403, counted as
// the gateway's own answer, and a DELETE lets the same request through again.
// The middleware's own tests cannot show that Build registers it and hands it
// the knob the admin route writes.
func TestBlockedMethodsKnobBlocksOnTheRelayPort(t *testing.T) {
	app, base := buildAndServe(t)

	admin := http.NewServeMux()
	app.Admin.RegisterRoutes(admin)
	knob := func(method, body string) {
		t.Helper()
		rec := httptest.NewRecorder()
		admin.ServeHTTP(rec, httptest.NewRequest(method, "/admin/tuning/"+tuning.KnobBlockedMethods+"/eth", strings.NewReader(body)))
		if rec.Code != http.StatusOK {
			t.Fatalf("%s knob: %d %s", method, rec.Code, rec.Body.String())
		}
	}
	relay := func(rpcMethod string) (int, string) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodPost, base+"/v1", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"`+rpcMethod+`","params":[]}`))
		req.Header.Set("Target-Service-Id", "eth")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		body, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(body)
	}

	if status, body := relay("anvil_reset"); status == http.StatusForbidden {
		t.Fatalf("refused with nothing blocked: %s", body)
	}

	knob(http.MethodPut, `{"value":"anvil_*,hardhat_*"}`)
	status, body := relay("anvil_reset")
	if status != http.StatusForbidden || !strings.Contains(body, `"code":-32600`) || !strings.Contains(body, `"blocked_method_rule":"anvil_*"`) {
		t.Fatalf("blocked method: %d %s, want 403, -32600 and the rule", status, body)
	}
	if status, body := relay("eth_chainId"); status == http.StatusForbidden {
		t.Errorf("a method the list does not name was refused: %s", body)
	}

	// A call addressed by path, on a service that serves those: the router
	// strips /v1 before the filter reads the path, so the list names the
	// method, not the mount point.
	getHub := func(path string) int {
		t.Helper()
		req, _ := http.NewRequest(http.MethodGet, base+path, nil)
		req.Header.Set("Target-Service-Id", "hub")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	if status := getHub("/v1/unsafe_flush_mempool"); status == http.StatusForbidden {
		t.Fatal("GET /v1/unsafe_flush_mempool refused with nothing blocked on hub")
	}
	hubKnob := httptest.NewRecorder()
	admin.ServeHTTP(hubKnob, httptest.NewRequest(http.MethodPut, "/admin/tuning/"+tuning.KnobBlockedMethods+"/hub", strings.NewReader(`{"value":"unsafe_*"}`)))
	if hubKnob.Code != http.StatusOK {
		t.Fatalf("PUT knob for hub: %d %s", hubKnob.Code, hubKnob.Body.String())
	}
	if status := getHub("/v1/unsafe_flush_mempool"); status != http.StatusForbidden {
		t.Errorf("GET /v1/unsafe_flush_mempool: %d, want 403", status)
	}
	if status := getHub("/v1/status"); status == http.StatusForbidden {
		t.Error("GET /v1/status refused: the list does not name it")
	}

	knob(http.MethodDelete, "")
	if status, body := relay("anvil_reset"); status == http.StatusForbidden {
		t.Errorf("still refused after the knob was deleted: %s", body)
	}

	// One 403 per service, and they are the gateway's: what an operator's dashboard shows.
	families, err := prometheus.DefaultRegisterer.(*prometheus.Registry).Gather()
	if err != nil {
		t.Fatal(err)
	}
	var forbidden []string
	for _, mf := range families {
		if mf.GetName() != "sage_client_requests_total" {
			continue
		}
		for _, m := range mf.GetMetric() {
			labels := map[string]string{}
			for _, lp := range m.GetLabel() {
				labels[lp.GetName()] = lp.GetValue()
			}
			if labels["status"] == "403" {
				forbidden = append(forbidden, fmt.Sprintf("%s|%s|%v", labels["service_id"], labels["origin"], m.GetCounter().GetValue()))
			}
		}
	}
	slices.Sort(forbidden)
	if strings.Join(forbidden, ",") != "eth|gateway|1,hub|gateway|1" {
		t.Errorf("sage_client_requests_total status=403 series: %v, want eth|gateway|1 and hub|gateway|1", forbidden)
	}
}

// buildAndServe builds the gateway on the mock backend and serves its relay
// port on a free local port, returning the app and the port's base URL. The
// port is found by binding and releasing it, so another process can take it
// first: a Start that fails to bind is tried again on a new port.
func buildAndServe(t *testing.T) (*App, string) {
	t.Helper()
	for attempt := 0; attempt < 3; attempt++ {
		freshRegistry(t)
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		port := l.Addr().(*net.TCPAddr).Port
		_ = l.Close()

		cfg := mockConfig(nil)
		cfg.Gateway.Services = append(cfg.Gateway.Services,
			config.ServiceConfig{ID: "hub", Type: "cosmos", RPCTypes: []string{"comet_bft", "rest"}, SyncAllowance: 5})
		cfg.Router.Port = port
		app, err := Build(t.Context(), cfg, testLogger())
		if err != nil {
			t.Fatalf("Build: %v", err)
		}
		stopped := make(chan error, 1)
		safego.Go(nil, "test.router", func() { stopped <- app.Router.Start() })
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_ = app.Router.Shutdown(ctx)
		})
		base := fmt.Sprintf("http://127.0.0.1:%d", port)
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
			select {
			case err := <-stopped:
				t.Logf("router did not serve on port %d: %v", port, err)
			default:
				resp, err := http.Get(base + "/livez")
				if err != nil {
					continue
				}
				_ = resp.Body.Close()
				return app, base
			}
			break
		}
	}
	t.Fatal("router never listened on a free port")
	return nil, ""
}
