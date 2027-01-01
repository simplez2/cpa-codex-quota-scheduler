package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/simplez2/cpa-codex-quota-scheduler/cpasdk/pluginabi"
	"github.com/simplez2/cpa-codex-quota-scheduler/cpasdk/pluginapi"
)

func TestCPAReadOnlyManagementBlocksLegacyTransport(t *testing.T) {
	for _, suffix := range []string{"/v8/management/credentials", "/v8/management/requests/api-call", "/v8/management/unknown", "/wrong", "/v0/management/api-call?x=unexpected"} {
		t.Run(suffix, func(t *testing.T) {
			var requests atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { requests.Add(1) }))
			defer srv.Close()
			cfg := candidateInventoryConfig(t, srv.URL+suffix)
			want := errCPAV8ReadOnly
			if suffix != "/v8/management/credentials" && suffix != "/v8/management/requests/api-call" {
				want = errCPAManagementInvalid
			}
			ctx := context.Background()
			if _, err := cpaManagementAuthFiles(ctx, cfg); !errors.Is(err, want) {
				t.Errorf("scheduler inventory must not be populated: %v", err)
			}
			if _, err := cpaActiveCodexAuthIndexes(ctx, cfg); !errors.Is(err, want) {
				t.Errorf("host fallback must not be called: %v", err)
			}
			if _, err := fetchCPANative(ctx, cfg, cpaAuthFileEntry{}, http.MethodGet, srv.URL+"/unused", "", nil); !errors.Is(err, want) {
				t.Errorf("targeted management transport must be disabled: %v", err)
			}
			if err := saveNativeAuthExpiry(ctx, cfg, authExpiryDocument{}); !errors.Is(err, want) {
				t.Errorf("credential write must be disabled: %v", err)
			}
			state := schedulerRuntimeState{cfg: cfg}
			if _, err := state.resetCPACredentialCooldown(ctx, "synthetic", func(string, any) (json.RawMessage, error) {
				t.Error("host reset callback must be disabled")
				return nil, errors.New("unexpected")
			}); !errors.Is(err, want) {
				t.Errorf("cooldown mutation must be disabled: %v", err)
			}
			if requests.Load() != 0 {
				t.Fatal("unexpected HTTP request")
			}
		})
	}
}

func TestCPAReadOnlyDiagnosticFailureAndRecovery(t *testing.T) {
	var status atomic.Int32
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.Method != http.MethodGet || r.URL.Path != "/v8/management/credentials" || r.Header.Get("Authorization") != "Bearer "+candidateKey || r.URL.RawQuery != "" {
			t.Errorf("invalid diagnostic HTTP request")
		}
		w.WriteHeader(int(status.Load()))
		fmt.Fprint(w, `{"files":[{"id":"synthetic-opaque-row","provider":"fixture","status":"disabled"}]}`)
	}))
	defer srv.Close()
	cfg := candidateInventoryConfig(t, srv.URL+"/v8/management/credentials")
	s := schedulerRuntimeState{cfg: cfg, quotas: map[string]quotaSnapshot{"sentinel": {AuthID: "sentinel"}}}
	for _, code := range []int{401, 403, 404, 429, 503, 200} {
		status.Store(int32(code))
		s.refreshCPAReadOnly(context.Background(), cfg)
		d := s.cpaInventoryDiagnostic
		if s.lastError != errCPAV8ReadOnly.Error() || len(s.quotas) != 1 || s.refreshes != 0 || s.generationSnapshot().Claimed {
			t.Fatal("diagnostic changed scheduler state or claimed ownership")
		}
		if code == 200 {
			if d.Status != "ok" || d.Count == nil || *d.Count != 1 {
				t.Fatalf("valid metadata not recognized: %#v", d)
			}
		} else {
			if d.Status != fmt.Sprintf("http_%d", code) || d.Count != nil {
				t.Fatalf("misleading failure: %#v", d)
			}
		}
		required := code == 401 || code == 403 || code == 404 || code == 429
		if s.cpaDiagnosticRequiresReconfigure() != required {
			t.Fatalf("unsafe retry policy for HTTP %d", code)
		}
		raw, err := json.Marshal(d)
		if err != nil || strings.Contains(string(raw), "synthetic-opaque-row") || strings.Contains(string(raw), candidateKey) {
			t.Fatal("diagnostic exposes row or key")
		}
	}
	if hits.Load() != 6 {
		t.Fatalf("expected one GET per explicit observation, got %d", hits.Load())
	}
}

func TestCPAReadOnlyLifecycleAndCallbacks(t *testing.T) {
	// This test exercises real singleton lifecycle state. Run it in a child
	// test process to prevent cross-test mutation of legacy scheduling tests.
	if os.Getenv("CPA_READONLY_LIFECYCLE_TEST_CHILD") != "1" {
		exe, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command(exe, "-test.run=^TestCPAReadOnlyLifecycleAndCallbacks$", "-test.count=1")
		cmd.Env = append(os.Environ(), "CPA_READONLY_LIFECYCLE_TEST_CHILD=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("isolated lifecycle test: %v\n%s", err, out)
		}
		return
	}
	schedulerRuntime.stop()
	t.Cleanup(func() {
		schedulerRuntime.stop()
		configureSchedulerRuntime([]byte(`{"enabled":false,"state_path":""}`))
	})
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Method != http.MethodGet || r.URL.Path != "/v8/management/credentials" {
			t.Error("diagnostic attempted write/targeted request")
		}
		fmt.Fprint(w, `{"files":[{"id":"synthetic-row"}]}`)
	}))
	defer srv.Close()
	cfg := candidateInventoryConfig(t, srv.URL+"/v8/management/credentials")
	stateDir := t.TempDir()
	statePath := filepath.Join(stateDir, "scheduler-state.json")
	sentinel := []byte("synthetic existing state must remain unchanged")
	if err := os.WriteFile(statePath, sentinel, 0600); err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(map[string]any{"enabled": true, "state_path": statePath, "cpa_management_url": cfg.CPAManagementURL, "cpa_management_key_file": cfg.CPAManagementKeyFile, "refresh_interval": "1s", "warmup_enabled": true, "auth_expiry_auto_repair": true, "reset_credits_auto_use": true})
	configureSchedulerRuntime(raw)
	deadline := time.Now().Add(5 * time.Second)
	for requests.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	for time.Now().Before(deadline) {
		schedulerRuntime.mu.RLock()
		ready := schedulerRuntime.cpaInventoryDiagnostic.Status == "ok"
		schedulerRuntime.mu.RUnlock()
		if ready {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	for _, method := range []string{pluginabi.MethodRequestInterceptBefore, pluginabi.MethodRequestInterceptAfter} {
		wire, err := handleMethod(method, []byte("{}"))
		var resp envelope
		var intercept pluginapi.RequestInterceptResponse
		if err != nil || json.Unmarshal(wire, &resp) != nil || json.Unmarshal(resp.Result, &intercept) != nil || !intercept.Terminate || intercept.StatusCode != 503 {
			t.Fatalf("active read-only callback not blocked: %s", method)
		}
	}
	for _, method := range []string{pluginabi.MethodSchedulerPick, pluginabi.MethodSchedulerContinuity} {
		if _, err := handleMethod(method, []byte("{}")); !errors.Is(err, errCPAV8ReadOnly) {
			t.Fatalf("scheduler callback not blocked: %s", method)
		}
	}
	for _, path := range []string{"/unban", "/unban-all", "/warmup-retry", "/serial-active"} {
		if resp := dispatchManagement(pluginapi.ManagementRequest{Method: "POST", Path: managementRoutePrefix + path}); resp.StatusCode != http.StatusConflict {
			t.Fatalf("state mutation allowed: %s", path)
		}
	}
	for _, path := range []string{"/settings", "/scheduler-status", "/bans"} {
		if resp := dispatchManagement(pluginapi.ManagementRequest{Method: "GET", Path: managementRoutePrefix + path}); resp.StatusCode != http.StatusOK {
			t.Fatalf("read-only panel not available: %s", path)
		}
	}
	schedulerRuntime.concurrency.register("synthetic-completion", time.Now())
	if _, err := handleMethod(pluginabi.MethodRequestComplete, []byte(`{"RequestID":"synthetic-completion"}`)); err != nil {
		t.Fatal(err)
	}
	schedulerRuntime.concurrency.mu.Lock()
	_, still := schedulerRuntime.concurrency.requests["synthetic-completion"]
	schedulerRuntime.concurrency.mu.Unlock()
	if still {
		t.Fatal("retired local slot not drained")
	}
	// Disabled and detached instances must not return spurious global 503s.
	for _, flags := range []struct{ enabled, detached bool }{{false, false}, {true, true}} {
		schedulerRuntime.mu.Lock()
		schedulerRuntime.cfg.Enabled = flags.enabled
		schedulerRuntime.detached = flags.detached
		schedulerRuntime.mu.Unlock()
		for _, method := range []string{pluginabi.MethodRequestInterceptBefore, pluginabi.MethodRequestInterceptAfter} {
			wire, err := handleMethod(method, []byte("{}"))
			var resp envelope
			var intercept pluginapi.RequestInterceptResponse
			if err != nil || json.Unmarshal(wire, &resp) != nil || json.Unmarshal(resp.Result, &intercept) != nil || intercept.Terminate {
				t.Fatal("inactive callback unexpectedly blocked host")
			}
		}
	}
	schedulerRuntime.stop()
	got, _ := os.ReadFile(statePath)
	entries, _ := os.ReadDir(stateDir)
	if string(got) != string(sentinel) || len(entries) != 1 || requests.Load() != 1 {
		t.Fatalf("diagnostic wrote state, ownership journal or additional HTTP requests: files=%d hits=%d", len(entries), requests.Load())
	}
}

func TestCPAReadOnlyStatusAuthoritativeBeforeBody(t *testing.T) {
	for _, status := range []int{401, 403, 404, 429} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			done := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(status)
				w.(http.Flusher).Flush()
				// No body ever arrives. The client must return the known
				// status before its timeout and not convert it into another try.
				select {
				case <-r.Context().Done():
				case <-done:
				}
			}))
			defer srv.Close()
			defer close(done)
			cfg := candidateInventoryConfig(t, srv.URL+"/v8/management/credentials")
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_, err := readCPAInventory(ctx, cfg)
			var typed cpaInventoryHTTPError
			if !errors.As(err, &typed) || int(typed) != status || ctx.Err() != nil {
				t.Fatalf("lost authoritative HTTP response: %v", err)
			}
			state := schedulerRuntimeState{cfg: cfg}
			state.refreshCPAReadOnly(context.Background(), cfg)
			if !state.cpaDiagnosticRequiresReconfigure() {
				t.Fatal("blocked result must require configuration correction")
			}
		})
	}
}
