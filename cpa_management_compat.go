package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/simplez2/cpa-codex-quota-scheduler/cpasdk/pluginapi"
)

var errCPAV8ReadOnly = errors.New("cpa_v8_readonly_unsupported")
var errCPAManagementInvalid = errors.New("invalid_management_url")

type cpaInventoryHTTPError int

func (e cpaInventoryHTTPError) Error() string {
	return fmt.Sprintf("CPA inventory returned HTTP %d", int(e))
}

func cpaManagementMode(raw string) string {
	endpoint, err := cpaInventoryEndpoint(raw)
	if err != nil {
		return "invalid_management_url"
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		return "invalid_management_url"
	}
	if u.Path == "/v8/management/credentials" {
		return "v8_readonly_diagnostic"
	}
	return "legacy_configured"
}
func cpaLegacyManagementError(raw string) error {
	switch cpaManagementMode(raw) {
	case "legacy_configured":
		return nil
	case "v8_readonly_diagnostic":
		return errCPAV8ReadOnly
	default:
		return errCPAManagementInvalid
	}
}
func (s *schedulerRuntimeState) cpaLegacyManagementError() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return cpaLegacyManagementError(s.cfg.CPAManagementURL)
}

func cpaManagementBlockedResponse(err error) pluginapi.RequestInterceptResponse {
	return pluginapi.RequestInterceptResponse{
		Terminate: true, StatusCode: http.StatusServiceUnavailable,
		ResponseHeaders: http.Header{"Content-Type": []string{"application/json"}},
		ResponseBody:    []byte(fmt.Sprintf(`{"error":{"code":%q,"message":"CPA management protocol not available for scheduling"}}`, err.Error())),
	}
}

// refreshCPAReadOnly records an observation only. Preserve prior quota state
// untouched: successful inventory retrieval is not successful quota refresh.
// A single authenticated GET uses the same origin and never retries on error.
func (s *schedulerRuntimeState) refreshCPAReadOnly(ctx context.Context, cfg pluginConfig) {
	ctx, cancel := context.WithTimeout(ctx, quotaRefreshRequestTimeout)
	defer cancel()
	files, err := readCPAInventory(ctx, cfg)
	if errors.Is(err, context.Canceled) || ctx.Err() == context.Canceled {
		return
	}
	status := "unavailable"
	var count *int
	var httpError cpaInventoryHTTPError
	if err == nil {
		status = "ok"
		n := len(files)
		count = &n
	} else if errors.As(err, &httpError) {
		status = fmt.Sprintf("http_%d", int(httpError))
	} else if errors.Is(err, context.DeadlineExceeded) || ctx.Err() == context.DeadlineExceeded {
		status = "timeout"
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// Do not publish a stale diagnostic after a configuration change.
	if s.cfg.CPAManagementURL != cfg.CPAManagementURL ||
		s.cfg.CPAManagementKeyFile != cfg.CPAManagementKeyFile {
		return
	}
	s.cpaInventoryDiagnostic = cpaInventoryDiagnostic{
		Status: status, Count: count, CheckedAt: time.Now(),
	}
	s.lastError = errCPAV8ReadOnly.Error()
}

type cpaInventoryDiagnostic struct {
	Status    string    `json:"status"`
	Count     *int      `json:"count,omitempty"`
	CheckedAt time.Time `json:"checked_at"`
}

// Diagnostic workers never enter the scheduler refresh loop, reserve a
// durable generation, or load existing scheduler/credential state.
func (s *schedulerRuntimeState) cpaReadOnlyLoop(ctx context.Context, cfg pluginConfig) {
	defer s.wg.Done()
	interval := cfg.RefreshInterval
	if interval < 30*time.Second {
		interval = 30 * time.Second
	}
	s.refreshCPAReadOnly(ctx, cfg)
	if s.cpaDiagnosticRequiresReconfigure() {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.refreshCPAReadOnly(ctx, cfg)
			if s.cpaDiagnosticRequiresReconfigure() {
				return
			}
		}
	}
}

// Do not reattempt forbidden, unauthorized, retired or rate-limited
// management requests automatically. A configuration/credential correction
// and deliberate reconfigure is required; there is no path/version fallback.
func (s *schedulerRuntimeState) cpaDiagnosticRequiresReconfigure() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	switch s.cpaInventoryDiagnostic.Status {
	case "http_401", "http_403", "http_404", "http_429":
		return true
	default:
		return false
	}
}

func cpaWarmupExecutionMode(raw string) string {
	if cpaLegacyManagementError(raw) != nil {
		return "unsupported"
	}
	return "cpa_api_call"
}
