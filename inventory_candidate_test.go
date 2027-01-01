package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const candidateKey = "synthetic-inventory-key-only"
const candidateMarker = "synthetic-response-marker-not-a-secret"

func candidateInventoryConfig(t *testing.T, endpoint string) pluginConfig {
	t.Helper()
	cfg := defaultPluginConfig()
	cfg.CPAManagementURL = endpoint
	cfg.CPAManagementKeyFile = filepath.Join(t.TempDir(), "inventory-key")
	if err := os.WriteFile(cfg.CPAManagementKeyFile, []byte(candidateKey+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestInventoryCandidateResolver(t *testing.T) {
	for _, tc := range []struct{ input, expected string }{
		{"http://example.test:8317/v0/management/api-call", "http://example.test:8317/v0/management/auth-files"},
		{"https://example.test:443/v8/management/requests/api-call", "https://example.test:443/v8/management/credentials"},
		{"http://[::1]:8317/v0/management/api-call", "http://[::1]:8317/v0/management/auth-files"},
		{"ftp://example.test/v0/management/api-call", ""},
		{"//example.test/v0/management/api-call", ""},
		{"http:/v0/management/api-call", ""},
		{"http://user:pass@example.test/v0/management/api-call", ""},
		{"http://example.test/v0/management/api-call?redirect=http://other.test", ""},
		{"http://example.test/v0/management/api-call?", ""},
		{"http://example.test/v0/management/api-call#foo", ""},
		{"http://example.test/v0/management/api-call#", ""},
		{"http://example.test/v0/management/%61pi-call", ""},
		{"http://example.test/v0//management/api-call", ""},
		{"http://example.test/v0/management/api-call/", "http://example.test/v0/management/auth-files"},
		{"http://example.test/v8/management/requests/api-call/", "http://example.test/v8/management/credentials"},
		{"http://example.test/v0/management/api-call//", ""},
		{"http://example.test/v8/management/requests/api-call//", ""},
		{"http://example.test/v8/management/api-call", ""},
		{"http://example.test/prefix/v0/management/api-call", ""},
		{"http://example.test/v0/management/auth-files", ""},
		{"http://example.test/v8/management/credentials", "http://example.test/v8/management/credentials"},
		{"http://example.test/v0/management/../management/api-call", ""},
		{"http://example.test/v0/management/api-call\\", ""},
		{"http://example.test:bad/v0/management/api-call", ""},
		{"http://example.test:0/v0/management/api-call", ""},
		{"http://example.test:99999/v0/management/api-call", ""},
		{"http://example.test:/v0/management/api-call", ""},
	} {
		t.Run(tc.input, func(t *testing.T) {
			got, err := cpaInventoryEndpoint(tc.input)
			if tc.expected == "" {
				if err == nil {
					t.Errorf("must reject ambiguous input: %q", got)
				}
				return
			}
			if err != nil || got != tc.expected {
				t.Errorf("got %q %v want %q", got, err, tc.expected)
			}
		})
	}
}

func TestInventoryCandidateContract(t *testing.T) {
	for _, version := range []string{"8.1.41", "8.1.44", "8.2.0"} {
		t.Run(version, func(t *testing.T) {
			suffix := "/v0/management/api-call"
			expected := "/v0/management/auth-files"
			if version == "8.2.0" {
				suffix = "/v8/management/credentials"
				expected = "/v8/management/credentials"
			}
			var hits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				if r.Method != http.MethodGet || r.URL.Path != expected || r.URL.RawQuery != "" || r.Header.Get("Authorization") != "Bearer "+candidateKey || r.ContentLength != 0 {
					t.Errorf("unexpected request: method/path/query/header/body")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprint(w, `{"files":[{"id":"synthetic-id","auth_index":"synthetic-idx","provider":"synthetic","status":"active"}]}`)
			}))
			defer srv.Close()
			files, err := readCPAInventory(context.Background(), candidateInventoryConfig(t, srv.URL+suffix))
			if err != nil || len(files) != 1 || files[0].ID != "synthetic-id" || files[0].AuthIndex != "synthetic-idx" || hits.Load() != 1 {
				t.Fatalf("contract failed: count=%d hits=%d error=%v", len(files), hits.Load(), err)
			}
		})
	}
}

func TestInventoryCandidateResponseValidation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  int
		body    string
		success bool
	}{
		{"empty", 200, `{"files":[]}`, true},
		{"partial-content", 206, `{"files":[]}`, false},
		{"paginated-remaining", 200, `{"files":[],"has_more":true}`, false},
		{"paginated-other-page", 200, `{"files":[],"page":2,"page_size":100}`, false},
		{"paginated-total-mismatch", 200, `{"files":[],"total":42}`, false},
		{"paginated-last-page", 200, `{"files":[],"has_more":false}`, false},
		{"empty-with-extra-metadata", 200, `{"files":[],"extra":"x"}`, true},
		{"missing", 200, `{"error":"synthetic-response-marker-not-a-secret"}`, false},
		{"null", 200, `{"files":null}`, false},
		{"top-null", 200, `null`, false},
		{"top-array", 200, `[]`, false},
		{"case", 200, `{"Files":[]}`, false},
		{"dup", 200, `{"files":null,"files":[]}`, false},
		{"invalid-syntax", 200, `{"files":`, false},
		{"trailing", 200, `{"files":[]} {}`, false},
		{"object", 200, `{"files":{}}`, false},
		{"string", 200, `{"files":"synthetic-response-marker-not-a-secret"}`, false},
		{"null-entry", 200, `{"files":[null]}`, false},
		{"string-entry", 200, `{"files":["synthetic-response-marker-not-a-secret"]}`, false},
		{"wrong-field-type", 200, `{"files":[{"id":false}]}`, false},
		{"response-body-overflow", 200, `{"files":[]}` + strings.Repeat(" ", 4<<20), false},
		{"401", 401, `{"files":[],"error":"synthetic-response-marker-not-a-secret"}`, false},
		{"403", 403, `{"files":[]}`, false},
		{"404", 404, `{"files":[]}`, false},
		{"429", 429, `{"files":[]}`, false},
		{"500", 500, `{"files":[]}`, false},
		{"503", 503, `{"files":[]}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var hits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				w.WriteHeader(tc.status)
				fmt.Fprint(w, tc.body)
			}))
			defer srv.Close()
			files, err := readCPAInventory(context.Background(), candidateInventoryConfig(t, srv.URL+"/v8/management/credentials"))
			if hits.Load() != 1 {
				t.Fatalf("expected no retry/fallback; got %d calls", hits.Load())
			}
			if tc.success {
				if err != nil || files == nil || len(files) != 0 {
					t.Fatalf("expected explicit empty list, got %+v %v", files, err)
				}
			} else {
				if err == nil || files != nil {
					t.Fatal("invalid response interpreted as successful inventory")
				}
				if strings.Contains(err.Error(), candidateMarker) || strings.Contains(err.Error(), candidateKey) {
					t.Fatal("error leaked response or key")
				}
			}
		})
	}
}

func TestInventoryCandidateRedirects(t *testing.T) {
	for _, code := range []int{301, 302, 303, 307, 308} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			var targetHits, sourceHits atomic.Int32
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { targetHits.Add(1) }))
			defer target.Close()
			source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				sourceHits.Add(1)
				http.Redirect(w, r, target.URL+"/inventory", code)
			}))
			defer source.Close()
			files, err := readCPAInventory(context.Background(), candidateInventoryConfig(t, source.URL+"/v8/management/requests/api-call"))
			if err == nil || files != nil || targetHits.Load() != 0 || sourceHits.Load() != 1 {
				t.Fatalf("redirect handling failed: source=%d target=%d error=%v", sourceHits.Load(), targetHits.Load(), err)
			}
		})
	}
}

func TestInventoryCandidateLegacyHelperUnchanged(t *testing.T) {
	got, err := cpaAuthFilesEndpoint("http://example.test:8317/v0/management/api-call")
	if err != nil || got != "http://example.test:8317/v0/management/auth-files" {
		t.Fatalf("legacy helper changed: %q %v", got, err)
	}
}

func TestInventoryCandidateNoRequestWithoutAuthorizationOrValidURL(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hits.Add(1) }))
	defer srv.Close()
	cfg := candidateInventoryConfig(t, srv.URL+"/v0/management/api-call")
	if err := os.WriteFile(cfg.CPAManagementKeyFile, []byte("  \n"), 0600); err != nil {
		t.Fatal(err)
	}
	if files, err := readCPAInventory(context.Background(), cfg); err == nil || files != nil {
		t.Fatal("empty key accepted")
	}
	cfg = candidateInventoryConfig(t, srv.URL+"/v0/management/api-call?unexpected=1")
	if files, err := readCPAInventory(context.Background(), cfg); err == nil || files != nil {
		t.Fatal("unexpected query accepted")
	}
	if hits.Load() != 0 {
		t.Fatal("invalid configuration caused a request")
	}
}

func TestInventoryCandidateSameOriginRedirect(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		http.Redirect(w, r, "/new-path", http.StatusTemporaryRedirect)
	}))
	defer srv.Close()
	files, err := readCPAInventory(context.Background(), candidateInventoryConfig(t, srv.URL+"/v0/management/api-call"))
	if err == nil || files != nil || hits.Load() != 1 {
		t.Fatal("same-origin redirect was followed")
	}
}

func TestInventoryCandidateContextSentinels(t *testing.T) {
	for _, tc := range []struct {
		name     string
		expected error
		context  func() (context.Context, context.CancelFunc)
	}{
		{"cancel-before-request", context.Canceled, func() (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			return ctx, cancel
		}},
		{"expired-before-request", context.DeadlineExceeded, func() (context.Context, context.CancelFunc) {
			return context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var hits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hits.Add(1) }))
			defer srv.Close()
			ctx, cancel := tc.context()
			defer cancel()
			files, err := readCPAInventory(ctx, candidateInventoryConfig(t, srv.URL+"/v0/management/api-call"))
			if !errors.Is(err, tc.expected) || files != nil || hits.Load() != 0 {
				t.Fatalf("context error lost: %v hits=%d", err, hits.Load())
			}
		})
	}
}

func TestInventoryCandidateBodyContextSentinels(t *testing.T) {
	for _, name := range []string{"cancel", "deadline"} {
		t.Run(name, func(t *testing.T) {
			started := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				fmt.Fprint(w, `{"files":`)
				w.(http.Flusher).Flush()
				close(started)
				<-r.Context().Done()
			}))
			defer srv.Close()
			ctx, cancel := context.WithCancel(context.Background())
			expected := context.Canceled
			if name == "deadline" {
				cancel()
				ctx, cancel = context.WithTimeout(context.Background(), time.Second)
				expected = context.DeadlineExceeded
			}
			defer cancel()
			if name == "cancel" {
				go func() { <-started; cancel() }()
			}
			files, err := readCPAInventory(ctx, candidateInventoryConfig(t, srv.URL+"/v0/management/api-call"))
			if !errors.Is(err, expected) || files != nil {
				t.Fatalf("context error lost: got %v expected %v", err, expected)
			}
			select {
			case <-started:
			default:
				t.Fatal("test did not reach body")
			}
		})
	}
}
