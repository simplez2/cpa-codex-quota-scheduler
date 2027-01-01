// Package main implements the Codex Quota Scheduler CPA plugin.
//
// The plugin is limited to Codex credentials. It observes completed requests,
// quarantines 429 credentials, and requires one serialized half-open success
// after cooldown before restoring normal traffic. The scheduler also consumes
// fresh native quota snapshots to keep one global active auth until it reaches
// the configured threshold. Legacy pacing modes remain available for migration.
//
// Three capabilities are registered:
//   - usage_plugin: merges fresh x-codex-* window headers, observes request
//     cost, and drives the cooldown/probation/half-open state machine.
//   - scheduler: defaults to one-account-at-a-time, quota-balanced routing,
//     excludes exhausted or quarantined credentials, and never changes routes.
//   - management_api: exposes authenticated quota/pacing diagnostics plus explicit
//     manual unban operations for upstream reset-card actions.
package main

/*
#include <stdint.h>
#include <stdlib.h>

typedef struct {
	void* ptr;
	size_t len;
} cliproxy_buffer;

typedef int (*cliproxy_host_call_fn)(void*, const char*, const uint8_t*, size_t, cliproxy_buffer*);
typedef void (*cliproxy_host_free_fn)(void*, size_t);

typedef struct {
	uint32_t abi_version;
	void* host_ctx;
	cliproxy_host_call_fn call;
	cliproxy_host_free_fn free_buffer;
} cliproxy_host_api;

typedef int (*cliproxy_plugin_call_fn)(char*, uint8_t*, size_t, cliproxy_buffer*);
typedef void (*cliproxy_plugin_free_fn)(void*, size_t);
typedef void (*cliproxy_plugin_shutdown_fn)(void);

typedef struct {
	uint32_t abi_version;
	cliproxy_plugin_call_fn call;
	cliproxy_plugin_free_fn free_buffer;
	cliproxy_plugin_shutdown_fn shutdown;
} cliproxy_plugin_api;

extern int cliproxyPluginCall(char*, uint8_t*, size_t, cliproxy_buffer*);
extern void cliproxyPluginFree(void*, size_t);
extern void cliproxyPluginShutdown(void);

static cliproxy_host_api stored_host;
static int stored_host_ready;

static void store_host_api(const cliproxy_host_api* host) {
	if (host == NULL) {
		stored_host_ready = 0;
		return;
	}
	stored_host = *host;
	stored_host_ready = 1;
}

static void clear_host_api(void) {
	stored_host_ready = 0;
	stored_host.host_ctx = NULL;
	stored_host.call = NULL;
	stored_host.free_buffer = NULL;
}

static int host_api_available(void) {
	return stored_host_ready && stored_host.call != NULL;
}

static int call_host_api(const char* method, const uint8_t* request, size_t request_len, cliproxy_buffer* response) {
	if (!host_api_available()) {
		return 1;
	}
	return stored_host.call(stored_host.host_ctx, method, request, request_len, response);
}

static void free_host_buffer(void* ptr, size_t len) {
	if (stored_host_ready && stored_host.free_buffer != NULL && ptr != NULL) {
		stored_host.free_buffer(ptr, len);
	}
}
*/
import "C"

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unsafe"

	"github.com/simplez2/cpa-codex-quota-scheduler/cpasdk/pluginabi"
	"github.com/simplez2/cpa-codex-quota-scheduler/cpasdk/pluginapi"
)

const (
	pluginName    = "codex-quota-scheduler"
	pluginVersion = "0.3.55"

	// providerCodex is the CPA provider key for OpenAI Codex (ChatGPT backend).
	providerCodex = "codex"

	// statusTooManyRequests is the HTTP 429 status code.
	statusTooManyRequests = 429

	// Codex rate-limit window sizes, in minutes, as reported by the
	// x-codex-primary-window-minutes / x-codex-secondary-window-minutes
	// response headers.
	windowMinutes5h   = 300   // 5 hours
	windowMinutesWeek = 10080 // 7 days

	// usedPercentThreshold is the "this window is the one that tripped" marker.
	// A 429 carries the window that exhausted at ~100% used.
	usedPercentThreshold = 100

	managementRoutePrefix = "/plugins/" + pluginName
)

// banStore keeps a credential quarantined until an explicit half-open probe
// proves that upstream accepts requests again. Expired cooldowns are retained as
// probe-ready entries; status reads and process restarts must never silently
// turn them into healthy credentials.
var banStore banState

const (
	banKindQuota     = "quota"
	banKindProbation = "probation"

	banPhaseCooldown = "cooldown"
	banPhaseHalfOpen = "half_open"
)

type banDisposition string

const (
	banDispositionHealthy    banDisposition = "healthy"
	banDispositionCooldown   banDisposition = "cooldown"
	banDispositionProbeReady banDisposition = "probe_ready"
	banDispositionHalfOpen   banDisposition = "half_open"
)

type banState struct {
	mu   sync.Mutex
	bans map[string]banEntry // keyed by AuthID

	total429s      uint64
	probation429s  uint64
	probeStarts    uint64
	probeSuccesses uint64
	probeFailures  uint64
}

type banEntry struct {
	// ResetAt is the upstream reset or local probation deadline. Passing it
	// moves the entry to probe_ready; it does not make the credential healthy.
	ResetAt time.Time
	// Window is a human-readable label of the limiting window.
	Window string
	// BannedAt is when the latest cooldown was recorded.
	BannedAt time.Time
	// Kind distinguishes an authoritative quota cooldown from a short
	// probation created when a 429 did not include usable quota headers.
	Kind string
	// Phase is cooldown or half_open. A cooldown past ResetAt is probe_ready.
	Phase string
	// ProbeStartedAt and ProbeLeaseUntil serialize half-open attempts. The lease
	// allows recovery after a crashed or lost request without admitting a burst.
	ProbeStartedAt     time.Time
	ProbeLeaseUntil    time.Time
	ProbeAttempts      int
	ProbeOwner         string
	ProbeDispatched    bool
	ProbeFailures      int
	LocalBackoff       time.Duration
	LocalBackoffMax    time.Duration
	EvidenceGeneration uint64
	ProbeGeneration    uint64
	Provisional        bool
}

type banStateStats struct {
	Total429s      uint64
	Probation429s  uint64
	ProbeStarts    uint64
	ProbeSuccesses uint64
	ProbeFailures  uint64
}

func normalizeBanEntry(entry banEntry) banEntry {
	if entry.Kind != banKindQuota && entry.Kind != banKindProbation {
		if strings.Contains(strings.ToLower(entry.Window), "temporary fallback") ||
			strings.Contains(strings.ToLower(entry.Window), "probation") {
			entry.Kind = banKindProbation
		} else {
			entry.Kind = banKindQuota
		}
	}
	if entry.Phase != banPhaseHalfOpen {
		entry.Phase = banPhaseCooldown
		entry.ProbeStartedAt = time.Time{}
		entry.ProbeLeaseUntil = time.Time{}
		entry.ProbeOwner = ""
		entry.ProbeDispatched = false
	} else if entry.ProbeStartedAt.IsZero() {
		entry.Phase = banPhaseCooldown
		entry.ProbeLeaseUntil = time.Time{}
	}
	return entry
}

func banEntryDisposition(entry banEntry, now time.Time) banDisposition {
	entry = normalizeBanEntry(entry)
	if entry.Phase == banPhaseHalfOpen && (entry.ProbeOwner != "" || (!entry.ProbeLeaseUntil.IsZero() && now.Before(entry.ProbeLeaseUntil))) {
		return banDispositionHalfOpen
	}
	if entry.ResetAt.IsZero() || now.Before(entry.ResetAt) {
		return banDispositionCooldown
	}
	return banDispositionProbeReady
}

func probeRequestMatches(entry banEntry, requestedAt time.Time) bool {
	if entry.Phase != banPhaseHalfOpen || entry.ProbeStartedAt.IsZero() {
		return false
	}
	if requestedAt.IsZero() {
		return true
	}
	// RequestedAt is host-generated, but tolerate small clock/serialization
	// differences while excluding requests that clearly predate the probe.
	return !requestedAt.Before(entry.ProbeStartedAt.Add(-time.Second))
}

// lookup returns the normalized quarantine entry for the given auth ID.
func (s *banState) lookup(authID string) (banEntry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.bans[strings.TrimSpace(authID)]
	if ok {
		entry = normalizeBanEntry(entry)
	}
	return entry, ok
}

func (s *banState) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.bans)
}

func (s *banState) setCooldownLocked(authID string, entry banEntry) {
	if s.bans == nil {
		s.bans = make(map[string]banEntry)
	}
	authID = strings.TrimSpace(authID)
	entry = normalizeBanEntry(entry)
	entry.Phase = banPhaseCooldown
	entry.ProbeStartedAt = time.Time{}
	entry.ProbeLeaseUntil = time.Time{}
	if previous, ok := s.bans[authID]; ok {
		previous = normalizeBanEntry(previous)
		// A 429 from any request can arrive while an owned probe is still in
		// flight. Retain its lease until the exact lifecycle reports completion.
		if previous.Phase == banPhaseHalfOpen && previous.ProbeOwner != "" {
			entry.Phase, entry.ProbeOwner = previous.Phase, previous.ProbeOwner
			entry.ProbeStartedAt, entry.ProbeLeaseUntil = previous.ProbeStartedAt, previous.ProbeLeaseUntil
			entry.ProbeGeneration = previous.ProbeGeneration
			entry.ProbeDispatched = previous.ProbeDispatched
		}
		// A repeated 429 must never shorten an already known cooldown.
		if !previous.Provisional && previous.ResetAt.After(entry.ResetAt) {
			entry.ResetAt = previous.ResetAt
			if previous.Kind == banKindQuota && entry.Kind == banKindProbation {
				entry.Kind = previous.Kind
				entry.Window = previous.Window
			}
		}
		if previous.ProbeAttempts > entry.ProbeAttempts {
			entry.ProbeAttempts = previous.ProbeAttempts
		}
	}
	s.bans[authID] = entry
}

// set restores an entry without changing runtime counters or discarding an
// in-flight half-open lease persisted before a restart.
func (s *banState) set(authID string, entry banEntry) {
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return
	}
	entry = normalizeBanEntry(entry)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.bans == nil {
		s.bans = make(map[string]banEntry)
	}
	if previous, ok := s.bans[authID]; ok {
		previous = normalizeBanEntry(previous)
		// Hot reload may read a slightly older on-disk snapshot. Preserve the
		// later cooldown or currently active half-open lease already in memory.
		if previous.ResetAt.After(entry.ResetAt) ||
			(previous.Phase == banPhaseHalfOpen && previous.ProbeLeaseUntil.After(entry.ProbeLeaseUntil)) {
			return
		}
	}
	s.bans[authID] = entry
}

func (s *banState) setIfAbsent(authID string, entry banEntry) {
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.bans == nil {
		s.bans = make(map[string]banEntry)
	}
	if _, exists := s.bans[authID]; !exists {
		s.bans[authID] = normalizeBanEntry(entry)
	}
}

// record429 applies a new cooldown and records whether it closed a half-open
// attempt. Loading persisted state deliberately uses set instead.
func (s *banState) record429(authID string, entry banEntry, requestedAt time.Time) {
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.total429s++
	entry = normalizeBanEntry(entry)
	if entry.Kind == banKindProbation {
		s.probation429s++
	}
	if previous, ok := s.bans[authID]; ok {
		previous = normalizeBanEntry(previous)
		entry.ProbeFailures = previous.ProbeFailures
		entry.EvidenceGeneration = previous.EvidenceGeneration + 1
		if previous.Phase == banPhaseHalfOpen && previous.ProbeOwner == "" && probeRequestMatches(previous, requestedAt) {
			s.probeFailures++
			entry.ProbeFailures++
		}
		if entry.ProbeFailures > 0 {
			delay := recoveryRetryDelay(entry.ProbeFailures, entry.LocalBackoff, entry.LocalBackoffMax)
			if deadline := entry.BannedAt.Add(delay); deadline.After(entry.ResetAt) {
				entry.ResetAt = deadline
			}
		}
	} else {
		entry.EvidenceGeneration = 1
	}
	s.setCooldownLocked(authID, entry)
}

// schedulable reports whether the credential may participate in ranking. A
// probe-ready credential is rankable, but the final selection must still call
// tryStartProbe atomically before returning it to CPA.
func (s *banState) schedulable(authID string, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.bans[strings.TrimSpace(authID)]
	if !ok {
		return true
	}
	disposition := banEntryDisposition(entry, now)
	return disposition == banDispositionProbeReady
}

// tryStartProbe validates the final scheduler choice and atomically reserves a
// single half-open request. It returns allowed=true for a healthy credential.
func (s *banState) tryStartProbe(authID string, now time.Time, lease time.Duration) (allowed, probeStarted bool) {
	return s.tryStartProbeOwned(authID, "", now, lease)
}

func (s *banState) tryStartProbeOwned(authID, owner string, now time.Time, lease time.Duration) (allowed, probeStarted bool) {
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return false, false
	}
	if lease <= 0 {
		lease = 15 * time.Minute
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.bans[authID]
	if !ok {
		return true, false
	}
	entry = normalizeBanEntry(entry)
	if owner != "" && entry.Phase == banPhaseHalfOpen && entry.ProbeOwner == owner {
		return true, false
	}
	if owner != "" && entry.Phase == banPhaseHalfOpen && entry.ProbeOwner == "" &&
		!entry.ProbeLeaseUntil.IsZero() && now.Before(entry.ProbeLeaseUntil) {
		// A legacy scheduler pick lacked a lifecycle token. At the final
		// after-auth gate, atomically bind its anonymous lease to one real ID.
		entry.ProbeOwner, entry.ProbeGeneration = owner, entry.EvidenceGeneration
		s.bans[authID] = entry
		return true, false
	}
	if banEntryDisposition(entry, now) != banDispositionProbeReady {
		return false, false
	}
	entry.Phase = banPhaseHalfOpen
	entry.ProbeStartedAt = now
	entry.ProbeLeaseUntil = now.Add(lease)
	entry.ProbeAttempts++
	entry.ProbeOwner = owner
	entry.ProbeDispatched = false
	entry.ProbeGeneration = entry.EvidenceGeneration
	s.bans[authID] = entry
	s.probeStarts++
	return true, true
}

// completeProbe clears a successful half-open entry or returns a non-429
// failure to a short cooldown. It ignores completions that predate the probe.
func (s *banState) completeProbe(authID string, requestedAt, now time.Time, success bool, retryAfter time.Duration) (banEntry, bool, bool) {
	authID = strings.TrimSpace(authID)
	if authID == "" {
		return banEntry{}, false, false
	}
	if retryAfter <= 0 {
		retryAfter = 2 * time.Minute
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.bans[authID]
	if !ok {
		return banEntry{}, false, false
	}
	entry = normalizeBanEntry(entry)
	if entry.ProbeOwner != "" {
		// Usage records have no CPA lifecycle ID. Only the exact completion may
		// clear an owned probe; another concurrent completion proves nothing.
		return entry, false, false
	}
	if !probeRequestMatches(entry, requestedAt) {
		return entry, false, false
	}
	if success {
		delete(s.bans, authID)
		s.probeSuccesses++
		return entry, true, true
	}
	entry.Phase = banPhaseCooldown
	entry.ResetAt = now.Add(retryAfter)
	entry.ProbeStartedAt = time.Time{}
	entry.ProbeLeaseUntil = time.Time{}
	s.bans[authID] = entry
	s.probeFailures++
	return entry, false, true
}

func (s *banState) markProbeDispatched(authID, owner string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if entry, ok := s.bans[authID]; ok && owner != "" && entry.ProbeOwner == owner && entry.Phase == banPhaseHalfOpen {
		entry.ProbeDispatched = true
		s.bans[authID] = entry
	}
}

func (s *banState) completeOwnedProbe(owner string, success bool, now time.Time, retryAfter, maxBan time.Duration) bool {
	return s.completeOwnedProbeExcept(owner, "", success, false, now, retryAfter, maxBan)
}

func (s *banState) completeOwnedProbeExcept(owner, exceptID string, success, preserveDispatched bool, now time.Time, retryAfter, maxBan time.Duration) bool {
	if owner == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	changed := false
	for id, entry := range s.bans {
		if entry.Phase != banPhaseHalfOpen || entry.ProbeOwner != owner || id == exceptID {
			continue
		}
		if preserveDispatched && entry.ProbeDispatched {
			continue
		}
		changed = true
		if success && entry.ProbeGeneration == entry.EvidenceGeneration {
			delete(s.bans, id)
			s.probeSuccesses++
		} else {
			entry.Phase, entry.ProbeOwner = banPhaseCooldown, ""
			entry.ProbeDispatched = false
			entry.ProbeStartedAt, entry.ProbeLeaseUntil = time.Time{}, time.Time{}
			entry.ProbeFailures++
			delay := recoveryRetryDelay(entry.ProbeFailures, retryAfter, maxBan)
			if until := now.Add(delay); until.After(entry.ResetAt) {
				entry.ResetAt = until
			}
			s.bans[id] = entry
			s.probeFailures++
		}
	}
	return changed
}

// clear removes the quarantine entry for authID, if present.
func (s *banState) clear(authID string) (banEntry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.bans == nil {
		return banEntry{}, false
	}
	authID = strings.TrimSpace(authID)
	entry, ok := s.bans[authID]
	if ok {
		delete(s.bans, authID)
		entry = normalizeBanEntry(entry)
	}
	return entry, ok
}

// clearAll removes every active quarantine entry.
func (s *banState) clearAll() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := len(s.bans)
	s.bans = make(map[string]banEntry)
	return n
}

// snapshot returns a normalized copy without deleting probe-ready entries.
func (s *banState) snapshot() map[string]banEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]banEntry, len(s.bans))
	for authID, entry := range s.bans {
		out[authID] = normalizeBanEntry(entry)
	}
	return out
}

func (s *banState) stats() banStateStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return banStateStats{
		Total429s:      s.total429s,
		Probation429s:  s.probation429s,
		ProbeStarts:    s.probeStarts,
		ProbeSuccesses: s.probeSuccesses,
		ProbeFailures:  s.probeFailures,
	}
}

func main() {}

// cliproxy_plugin_init is the native entry point CPA calls when loading the
// plugin. It wires the host reverse-call API and registers our call/free/shutdown
// function pointers.
//
//export cliproxy_plugin_init
func cliproxy_plugin_init(host *C.cliproxy_host_api, plugin *C.cliproxy_plugin_api) C.int {
	if plugin == nil {
		return 1
	}
	C.store_host_api(host)
	plugin.abi_version = C.uint32_t(pluginabi.ABIVersion)
	plugin.call = C.cliproxy_plugin_call_fn(C.cliproxyPluginCall)
	plugin.free_buffer = C.cliproxy_plugin_free_fn(C.cliproxyPluginFree)
	plugin.shutdown = C.cliproxy_plugin_shutdown_fn(C.cliproxyPluginShutdown)
	return 0
}

// cliproxyPluginCall is the single dispatch entry CPA invokes for every method.
//
//export cliproxyPluginCall
func cliproxyPluginCall(method *C.char, request *C.uint8_t, requestLen C.size_t, response *C.cliproxy_buffer) C.int {
	if response != nil {
		response.ptr = nil
		response.len = 0
	}
	if method == nil {
		writeResponse(response, errorEnvelope("invalid_method", "method is required"))
		return 1
	}
	var requestBytes []byte
	if request != nil && requestLen > 0 {
		requestBytes = C.GoBytes(unsafe.Pointer(request), C.int(requestLen))
	}
	raw, errHandle := handleMethod(C.GoString(method), requestBytes)
	if errHandle != nil {
		writeResponse(response, errorEnvelope("plugin_error", errHandle.Error()))
		return 1
	}
	writeResponse(response, raw)
	return 0
}

//export cliproxyPluginFree
func cliproxyPluginFree(ptr unsafe.Pointer, len C.size_t) {
	if ptr != nil {
		C.free(ptr)
	}
}

//export cliproxyPluginShutdown
func cliproxyPluginShutdown() {
	schedulerRuntime.stop()
	C.clear_host_api()
}

// handleMethod routes a CPA method to its handler.
func handleMethod(method string, request []byte) ([]byte, error) {
	// Diagnostic modes never participate in routing or credential operations.
	// Keep both host request intercepts fail-closed; returning Handled:false
	// from scheduler.pick would instead permit native routing.
	schedulerRuntime.mu.RLock()
	blocked := cpaLegacyManagementError(schedulerRuntime.cfg.CPAManagementURL)
	active := schedulerRuntime.cfg.Enabled && !schedulerRuntime.detached
	schedulerRuntime.mu.RUnlock()
	if blocked != nil {
		switch method {
		case pluginabi.MethodRequestInterceptBefore, pluginabi.MethodRequestInterceptAfter:
			if !active {
				return okEnvelope(pluginapi.RequestInterceptResponse{})
			}
			return okEnvelope(cpaManagementBlockedResponse(blocked))
		case pluginabi.MethodSchedulerPick:
			if !active {
				return okEnvelope(pluginapi.SchedulerPickResponse{Handled: false})
			}
			return nil, blocked
		case pluginabi.MethodSchedulerContinuity:
			if !active {
				return okEnvelope(pluginapi.SchedulerContinuityResponse{Action: "disabled", Reason: "disabled"})
			}
			return nil, blocked
		case pluginabi.MethodUsageHandle:
			return okEnvelope(map[string]any{})
		case pluginabi.MethodRequestComplete:
			// Drain an exact in-flight legacy slot after reconfigure without
			// invoking quota recovery, new scheduling, or persistent writes.
			var completion pluginapi.RequestCompletion
			if err := json.Unmarshal(request, &completion); err != nil {
				return nil, err
			}
			schedulerRuntime.concurrencyComplete(completion.RequestID)
			return okEnvelope(map[string]any{})
		}
	}
	switch method {
	case pluginabi.MethodPluginRegister, pluginabi.MethodPluginReconfigure:
		var lifecycle lifecycleRequest
		if len(request) > 0 {
			if err := json.Unmarshal(request, &lifecycle); err != nil {
				// Keep registration compatible with older hosts that send an empty
				// lifecycle payload.  A malformed optional config is handled by
				// configureSchedulerRuntime without taking CPA down.
				slog.Warn("codex-quota-scheduler: invalid lifecycle request", "error", err)
			}
		}
		configureSchedulerRuntime(lifecycle.ConfigYAML)
		return okEnvelope(pluginRegistration())
	case pluginabi.MethodUsageHandle:
		return handleUsage(request)
	case pluginabi.MethodSchedulerPick:
		return handleSchedulerPick(request)
	case pluginabi.MethodSchedulerContinuity:
		return handleSchedulerContinuity(request)
	case pluginabi.MethodRequestInterceptBefore:
		return handleConcurrencyBefore(request)
	case pluginabi.MethodRequestInterceptAfter:
		return handleConcurrencyAfter(request)
	case pluginabi.MethodRequestComplete:
		return handleConcurrencyComplete(request)
	case pluginabi.MethodManagementRegister:
		return okEnvelope(managementRegistration())
	case pluginabi.MethodManagementHandle:
		return handleManagement(request)
	default:
		return errorEnvelope("unknown_method", "unknown method: "+method), nil
	}
}

// pluginRegistration declares the plugin's metadata and capabilities.
// Both usage_plugin and scheduler must be true.
func pluginRegistration() registration {
	return registration{
		SchemaVersion: pluginabi.SchemaVersion,
		Metadata: pluginapi.Metadata{
			Name:             "Codex 额度调度",
			Version:          pluginVersion,
			Author:           "simplez2",
			GitHubRepository: "https://github.com/simplez2/cpa-codex-quota-scheduler",
			ConfigFields: []pluginapi.ConfigField{
				{Name: "account_concurrency_enabled", Type: pluginapi.ConfigFieldTypeBoolean, Description: "Enforce per-credential execution slots using CPA request IDs and terminal lifecycle events (default true)."},
				{Name: "account_max_concurrency", Type: pluginapi.ConfigFieldTypeInteger, Description: "Maximum simultaneous executions per CPA Codex credential, including warmup (1-64, default 2)."},
				{Name: "account_concurrency_wait", Type: pluginapi.ConfigFieldTypeString, Description: "Bounded wait for a busy sticky credential or a full pool (0s-30s, default 10s)."},
				{Name: "continuity_enabled", Type: pluginapi.ConfigFieldTypeBoolean, Description: "Enable pre-execution quota continuity with a compatible CPA host: wait for confirmed 5h recovery and automatically reconsider credentials."},
				{Name: "continuity_max_wait", Type: pluginapi.ConfigFieldTypeString, Description: "Maximum total continuity wait per request, including pacing (1s-24h, default 6h). Client deadlines still apply."},
				{Name: "continuity_poll_interval", Type: pluginapi.ConfigFieldTypeString, Description: "Host continuity reassessment interval (1s-5m, default 30s). Existing quota probe backoffs remain authoritative."},
				{Name: "continuity_pacing", Type: pluginapi.ConfigFieldTypeBoolean, Description: "Pace new execution before the confirmed 5h pool is exhausted; fresh weekly-only credentials can continue without 5h pacing. Requires compatible CPA host."},
				{Name: "scheduler_mode", Type: pluginapi.ConfigFieldTypeEnum, EnumValues: []string{"balanced", "serial", "legacy", "shadow", "enforce"}, Description: "Prefer usable 5h quota and earlier confirmed resets before weekly-only backups. Balanced allocates weighted work within each priority group; serial ranks that group. Existing eligible conversations retain their credential."},
				{Name: "serial_switch_percent", Type: pluginapi.ConfigFieldTypeNumber, Description: "Soft used-percent switch threshold. Drain mode may cross it; hard limits, disallowed windows, and 429 still force failover."},
				{Name: "serial_handoff_mode", Type: pluginapi.ConfigFieldTypeEnum, EnumValues: []string{"threshold_only", "reserve_aware"}, Description: "Account handoff policy. threshold_only follows serial_switch_percent; reserve_aware also hands off before the configured reserve for the active 5h, weekly, or monthly window is consumed."},
				{Name: "serial_5h_handoff_mode", Type: pluginapi.ConfigFieldTypeEnum, EnumValues: []string{"inherit_global", "custom_threshold", "reserve_aware", "429_only"}, Description: "5h-specific handoff policy. Defaults to 429_only: no static, forecast, or cache-age reserve; hard limits, disallowed state, and 429 still trigger handoff. inherit_global uses the global threshold; custom_threshold uses serial_5h_switch_percent; reserve_aware enables the configured reserve and forecast guard."},
				{Name: "serial_5h_switch_percent", Type: pluginapi.ConfigFieldTypeNumber, Description: "Custom 5h used-percent handoff threshold when serial_5h_handoff_mode is custom_threshold. Defaults to the global serial_switch_percent when omitted."},
				{Name: "serial_prefer_active_cycle", Type: pluginapi.ConfigFieldTypeBoolean, Description: "Prefer an already-started quota cycle when choosing the next serial auth."},
				{Name: "serial_allocation_policy", Type: pluginapi.ConfigFieldTypeEnum, EnumValues: []string{"sustainable", "weekly_remaining"}, Description: "Weekly allocation policy for both serial and balanced modes. sustainable uses remaining weekly quota divided by time until reset; weekly_remaining uses remaining weekly fraction. Balanced weights also include plan capacity and 5h headroom; existing session affinity remains authoritative."},
				{Name: "balanced_priority_policy", Type: pluginapi.ConfigFieldTypeEnum, EnumValues: []string{"strict_deadline", "reset_weighted", "capacity_deadline"}, Description: "Balanced placement: strict order, reset weights, or capacity_deadline for constrained 5h tranches and flexible weekly stock."},
				{Name: "collective_reset_window", Type: pluginapi.ConfigFieldTypeString, Description: "Optional capacity_deadline forecast: earliest/latest RFC3339 instants with timezones; equal for an exact time, up to 24h apart. No forecast by default. This never grants quota or redeems a credit."},
				{Name: "weekly_catchup_window", Type: pluginapi.ConfigFieldTypeString, Description: "Weekly reset catch-up horizon for reset_weighted mode, between 1h and 168h; default 48h. Only confirmed future weekly resets receive urgency."},
				{Name: "weekly_only_priority_window", Type: pluginapi.ConfigFieldTypeString, Description: "In reset_weighted mode, prioritize confirmed weekly-only accounts during their final 1h to 24h for new sessions and eligible cold 5h handoffs. Usable urgent weekly bindings are retained. Set 0s (default) to disable."},
				{Name: "weekly_only_catchup_share_percent", Type: pluginapi.ConfigFieldTypeNumber, Description: "Combined weekly-only target share of new-session allocation during proportional catch-up while 5h quota is usable, between 0 and 40 percent; default 15. Zero disables proportional catch-up, independently of the final priority window. Full weekly-only fallback remains available when 5h quota cannot admit requests."},
				{Name: "serial_budget_rebalance_percent", Type: pluginapi.ConfigFieldTypeNumber, Description: "Relative weekly budget advantage before proactive sustainable handoff (default 20 percent, 0 disables); requires independent evidence and minimum hold."},
				{Name: "serial_soft_continuation", Type: pluginapi.ConfigFieldTypeBoolean, Description: "Legacy session continuation past a soft threshold; defaults false so subsequent session requests follow the replacement."},
				{Name: "quota_default_plan", Type: pluginapi.ConfigFieldTypeString, Description: "Fallback capacity prior when native plan detection is unavailable: team_standard (default), plus, pro_5x, pro_20x or team_premium. Explicit quota_account_plans overrides take precedence over detection. Priors are not guaranteed weekly limits."},
				{Name: "pool_weekly_capacity_weights", Type: pluginapi.ConfigFieldTypeObject, Description: "Editable weekly reporting multipliers in x units. Team Standard/Plus=1x, Team Premium/Pro 5x=10x, Pro 20x=20x. Reporting only; saved custom weights are preserved."},
				{Name: "pool_5h_capacity_weights", Type: pluginapi.ConfigFieldTypeObject, Description: "Independent 5h reporting multipliers in x units. Team Standard/Plus=1x, Team Premium/Pro 5x=10x, Pro 20x=20x. Reporting only; saved custom weights are preserved."},
				{Name: "pool_5h_excluded_accounts", Type: pluginapi.ConfigFieldTypeArray, Description: "Credential IDs manually excluded from 5h reporting, for accounts without a 5h limit. Does not change weekly reporting or scheduling."},
				{Name: "serial_weekly_rebalance_percent", Type: pluginapi.ConfigFieldTypeNumber, Description: "Weekly remaining percentage-point advantage required for proactive serial balancing (default 10, 0 disables). Two distinct fresh observations of both accounts are required."},
				{Name: "serial_weekly_rebalance_min_hold", Type: pluginapi.ConfigFieldTypeString, Description: "Minimum primary hold before proactive weekly balancing (1m-24h, default 5m). Hard limits, quarantine and other safety handoffs do not wait."},
				{Name: "quota_refresh_cooldown", Type: pluginapi.ConfigFieldTypeString, Description: "Per-account cooldown for standby native quota queries. Defaults to 2m; the active account uses refresh_interval."},
				{Name: "quota_url", Type: pluginapi.ConfigFieldTypeString, Description: "Native Codex quota endpoint queried via CPA api-call. Defaults to https://chatgpt.com/backend-api/wham/usage."},
				{Name: "quota_refresh_batch", Type: pluginapi.ConfigFieldTypeInteger, Description: "Maximum sequential quota queries per refresh tick (1-100, default 8)."},
				{Name: "cpa_management_url", Type: pluginapi.ConfigFieldTypeString, Description: "Legacy supported configuration: /v0/management/api-call. /v8/management/credentials (or /v8/management/requests/api-call) is diagnostic GET-only; targeted management operations and routing are unavailable. Not for production traffic."},
				{Name: "cpa_management_key_file", Type: pluginapi.ConfigFieldTypeString, Description: "Mounted owner-readable CPA management key file; the key is never placed in YAML or logs."},
				{Name: "quota_probe_on_demand", Type: pluginapi.ConfigFieldTypeBoolean, Description: "Suspend idle quota polling; query after new usage or bounded initialization/reset/warmup events."},
				{Name: "auth_expiry_auto_repair", Type: pluginapi.ConfigFieldTypeBoolean, Description: "Repair stale top-level expiry on explicit opaque personal access tokens only after two unchanged native quota authentications. OAuth and JWT expiry remain authoritative."},
				{Name: "reset_credits_auto_use", Type: pluginapi.ConfigFieldTypeBoolean, Description: "Opt in to consuming an official reset credit shortly before expiry; disabled by default. Requires fresh eligibility and durable duplicate protection."},
				{Name: "reset_credits_auto_use_before", Type: pluginapi.ConfigFieldTypeString, Description: "How early to check for expiring reset credits (default 10m; 1m to 24h)."},
				{Name: "warmup_enabled", Type: pluginapi.ConfigFieldTypeBoolean, Description: "Optional budgeted activation of idle Codex quota windows. Requires a writable state file and fresh eligible quota; defaults to false."},
				{Name: "warmup_model", Type: pluginapi.ConfigFieldTypeString, Description: "Model used for the minimal pinned activation request; this does not change any route default."},
				{Name: "warmup_retry_after", Type: pluginapi.ConfigFieldTypeString, Description: "Base delay for exponential warmup failure backoff. Three failures require explicit repair/retry; uncertain outcomes wait at least 5h."},
				{Name: "warmup_min_interval", Type: pluginapi.ConfigFieldTypeString, Description: "Durable pool-wide spacing between warmup attempts (1m-24h, default 1m)."},
				{Name: "warmup_max_per_day", Type: pluginapi.ConfigFieldTypeInteger, Description: "Maximum admitted warmups per account in a rolling 24h window (1-1000, default 8), including failures."},
				{Name: "refresh_interval", Type: pluginapi.ConfigFieldTypeString, Description: "How often to read CPA inventory and due Codex quotas (for example 30s)."},
				{Name: "stale_after", Type: pluginapi.ConfigFieldTypeString, Description: "Maximum age of a quota snapshot before native CPA scheduling is used."},
				{Name: "state_path", Type: pluginapi.ConfigFieldTypeString, Description: "Owner-only JSON file for quota cache, per-account polling backoff, quarantine, serial identifiers and warmup bookkeeping; no credential material."},
				{Name: "soft_limit_percent", Type: pluginapi.ConfigFieldTypeNumber, Description: "Avoid a window at or above this percentage when a healthier same-priority choice exists."},
				{Name: "reserve_5h_percent", Type: pluginapi.ConfigFieldTypeNumber, Description: "Optional five-hour safety reserve, default 0. Ignored by serial 429_only handoff and ranking; choose reserve_aware and set a positive value to retain a reserve."},
				{Name: "reserve_weekly_percent", Type: pluginapi.ConfigFieldTypeNumber, Description: "Hard weekly reserve partition for serial selection; protected accounts are used only when no unprotected candidate remains."},
				{Name: "reserve_monthly_percent", Type: pluginapi.ConfigFieldTypeNumber, Description: "Safety reserve retained in every monthly quota window."},
				{Name: "low_quota_percent", Type: pluginapi.ConfigFieldTypeNumber, Description: "Remaining quota threshold that raises request-cost prediction from P75 to P90."},
				{Name: "fallback_ban", Type: pluginapi.ConfigFieldTypeString, Description: "Temporary 429 ban when upstream reset headers are absent."},
				{Name: "max_ban", Type: pluginapi.ConfigFieldTypeString, Description: "Upper bound for locally calculated automatic cooldowns; upstream Retry-After is never shortened."},
				{Name: "half_open_probe_timeout", Type: pluginapi.ConfigFieldTypeString, Description: "Lease for the single half-open probe after a cooldown expires."},
				{Name: "half_open_retry_after", Type: pluginapi.ConfigFieldTypeString, Description: "Delay before retrying a half-open probe that failed without a 429."},
				{Name: "sticky_seconds", Type: pluginapi.ConfigFieldTypeInteger, Description: "Idle lifetime for hashed session-to-credential bindings; zero disables plugin stickiness."},
				{Name: "switch_hysteresis_percent", Type: pluginapi.ConfigFieldTypeNumber, Description: "Weekly remaining-capacity band used before serial selection balances the 5h window; legacy pacing also uses it for sticky switching."},
				{Name: "switch_confirmations", Type: pluginapi.ConfigFieldTypeInteger, Description: "Consecutive challenger wins required before switching a healthy sticky session."},
				{Name: "cost_sample_limit", Type: pluginapi.ConfigFieldTypeInteger, Description: "Maximum rolling normal-request credit samples retained in memory."},
				{Name: "decision_history_limit", Type: pluginapi.ConfigFieldTypeInteger, Description: "Maximum redacted scheduler decisions retained for diagnostics."},
				{Name: "normal_cost_quantile", Type: pluginapi.ConfigFieldTypeNumber, Description: "Request-cost quantile used under normal quota conditions."},
				{Name: "guard_cost_quantile", Type: pluginapi.ConfigFieldTypeNumber, Description: "Request-cost quantile used when a quota window is low."},
				{Name: "high_cost_quantile", Type: pluginapi.ConfigFieldTypeNumber, Description: "Request-cost quantile used for high-effort or long-tail requests."},
				{Name: "shadow_log_interval", Type: pluginapi.ConfigFieldTypeString, Description: "Minimum interval between aggregate shadow disagreement log messages; zero disables them."},
				{Name: "prefer_reset_credits", Type: pluginapi.ConfigFieldTypeBoolean, Description: "Within ordinary dual-limited placements, capacity_deadline can advance manual reset opportunities using fresh, supported card inventories. Does not redeem credits."},
				{Name: "window_order", Type: pluginapi.ConfigFieldTypeArray, Description: "Priority order, normally [5h, weekly, monthly]."},
			},
		},
		Capabilities: registrationCapability{
			RequestInterceptor:     true,
			RequestLifecyclePlugin: true,
			UsagePlugin:            true,
			Scheduler:              true,
			SchedulerContinuity:    true,
			ManagementAPI:          true,
		},
	}
}

// handleUsage observes a completed generation request. Explicit generate=false
// traffic (for example count-tokens) must not mutate quota, pacing, probe, or
// quarantine state. Older hosts that omit Generate retain the historical
// generate=true behavior.
func handleUsage(raw []byte) ([]byte, error) {
	if len(raw) == 0 {
		return okEnvelope(map[string]any{})
	}
	var record pluginapi.UsageRecord
	if errUnmarshal := json.Unmarshal(raw, &record); errUnmarshal != nil {
		slog.Warn("codex-quota-scheduler: failed to decode usage record", "error", errUnmarshal)
		return okEnvelope(map[string]any{})
	}

	// Only Codex credentials are in scope.
	if !strings.EqualFold(record.Provider, providerCodex) {
		return okEnvelope(map[string]any{})
	}
	if !usageRecordGenerateEnabled(raw) {
		return okEnvelope(map[string]any{})
	}
	// Normalize the legacy omitted-field case before passing the record to
	// helpers that consume the current CPA SDK contract.
	record.Generate = true
	// Every Codex response can carry fresh primary/secondary window headers and
	// token accounting. Feed both into the pacing runtime first.
	schedulerRuntime.observeUsage(record)

	authID := strings.TrimSpace(record.AuthID)
	if authID == "" && strings.TrimSpace(record.AuthIndex) != "" {
		authID = schedulerRuntime.authIDForIndex(record.AuthIndex)
	}
	is429 := record.Failed && record.Failure.StatusCode == statusTooManyRequests
	if !is429 {
		if authID == "" {
			return okEnvelope(map[string]any{})
		}
		_, cleared, changed := banStore.completeProbe(
			authID,
			record.RequestedAt,
			time.Now(),
			!record.Failed,
			schedulerRuntime.halfOpenRetryAfter(),
		)
		if changed {
			schedulerRuntime.persistAfterBanChange()
			if cleared {
				slog.Info("codex-quota-scheduler: half-open probe succeeded; credential re-enabled", "auth_id", authID)
			} else {
				slog.Warn("codex-quota-scheduler: half-open probe failed without 429; retry delayed", "auth_id", authID, "status", record.Failure.StatusCode)
			}
		}
		return okEnvelope(map[string]any{})
	}
	if authID == "" {
		slog.Warn("codex-quota-scheduler: 429 received but AuthID is empty, cannot quarantine")
		return okEnvelope(map[string]any{})
	}

	now := time.Now()
	fallback, maxBan := schedulerRuntime.banDurations()
	entry, authoritative := quarantineEntryFor429(record.ResponseHeaders, now, fallback, maxBan)
	entry.LocalBackoff, entry.LocalBackoffMax = schedulerRuntime.halfOpenRetryAfter(), maxBan
	if !authoritative {
		slog.Warn("codex-quota-scheduler: quota headers missing on 429; credential entered probation", "auth_id", authID, "retry_at", entry.ResetAt.Format(time.RFC3339))
	}

	banStore.record429(authID, entry, record.RequestedAt)
	schedulerRuntime.mu.RLock()
	quota, found := schedulerRuntime.lookupQuotaLocked(authID, record.AuthIndex)
	schedulerRuntime.mu.RUnlock()
	index := record.AuthIndex
	if found {
		index = quota.AuthIndex
	}
	schedulerRuntime.recovery.require(authID, index, now, entry.ResetAt)
	schedulerRuntime.markSerialUnavailable(authID, "429", now)
	schedulerRuntime.persistAfterBanChange()
	slog.Info("codex-quota-scheduler: credential quarantined after 429",
		"auth_id", authID,
		"kind", entry.Kind,
		"window", entry.Window,
		"probe_ready_at", entry.ResetAt.Format(time.RFC3339))
	return okEnvelope(map[string]any{})
}

// usageRecordGenerateEnabled preserves compatibility with hosts older than the
// UsageRecord.Generate field. CPA v7.2.95 serializes the normalized bool on
// every usage callback; an absent field therefore means a legacy host and must
// keep the historical generate=true behavior. Only an explicit false is a
// non-generating request.
func usageRecordGenerateEnabled(raw []byte) bool {
	var marker struct {
		Generate *bool
	}
	if err := json.Unmarshal(raw, &marker); err == nil && marker.Generate != nil {
		return *marker.Generate
	}
	return true
}

// quarantineEntryFor429 applies the same cooldown policy to ordinary traffic,
// half-open probes, and warmup requests. A 429 without usable quota headers is
// probationary: its deadline only makes the credential probe-ready.
func quarantineEntryFor429(headers http.Header, now time.Time, fallback, maxBan time.Duration) (banEntry, bool) {
	entry, authoritative := classifyAndBuildBanAt(headers, now)
	if fallback <= 0 {
		fallback = 15 * time.Minute
	}
	if maxBan > 0 && fallback > maxBan {
		fallback = maxBan
	}
	// CPA v8.0.44 keeps 429 cooldowns for at least ten seconds. Include that
	// known host floor so continuity does not release a request into its still
	// cooling native selector; the separate two-second boundary is in the gate.
	deadline := now.Add(10 * time.Second)
	signal := false
	if retryAfter := retryAfterDuration(headers, now); retryAfter > 0 {
		signal = true
		if until := now.Add(retryAfter); until.After(deadline) {
			deadline = until
		}
	}
	if authoritative && entry.ResetAt.After(now) {
		signal = true
		if entry.ResetAt.After(deadline) {
			deadline = entry.ResetAt
		}
	}
	if !signal {
		deadline = now.Add(fallback)
	}
	if authoritative && entry.ResetAt.After(now) {
		entry.BannedAt, entry.Kind, entry.Phase, entry.ResetAt, entry.LocalBackoff = now, banKindQuota, banPhaseCooldown, deadline, fallback
		return entry, true
	}
	return banEntry{
		ResetAt:      deadline,
		Window:       "probation (quota headers missing)",
		BannedAt:     now,
		Kind:         banKindProbation,
		Phase:        banPhaseCooldown,
		LocalBackoff: fallback,
	}, false
}

// classifyAndBuildBan inspects the upstream x-codex-* response headers and
// decides which rate-limit window was exhausted, returning the ban entry with
// the corresponding reset time. Returns ok=false when the headers are absent
// or inconclusive.
//
// Header reference (ChatGPT/Codex backend, not the public Platform API):
//   - x-codex-primary-window-minutes   = 300 for the 5-hour window
//   - x-codex-primary-reset-at         = Unix seconds, 5-hour window reset
//   - x-codex-primary-used-percent     = 0-100
//   - x-codex-secondary-window-minutes = 10080 for the weekly window
//   - x-codex-secondary-reset-at       = Unix seconds, weekly window reset
//   - x-codex-secondary-used-percent   = 0-100
func classifyAndBuildBan(headers http.Header) (banEntry, bool) {
	return classifyAndBuildBanAt(headers, time.Now())
}

func classifyAndBuildBanAt(headers http.Header, now time.Time) (banEntry, bool) {
	if entry, ok := classifyWindowHeadersByDuration(headers, now); ok {
		return entry, true
	}
	if recognizedWindowDurationHeaders(headers) > 0 {
		return banEntry{}, false
	}
	h := headers

	primaryUsed := headerFloat(h, "x-codex-primary-used-percent")
	secondaryUsed := headerFloat(h, "x-codex-secondary-used-percent")
	primaryReset := headerResetTime(h, "x-codex-primary-reset-at", "x-codex-primary-reset-after-seconds", now)
	secondaryReset := headerResetTime(h, "x-codex-secondary-reset-at", "x-codex-secondary-reset-after-seconds", now)

	// Prefer the explicit "which window is full" signal: the window whose
	// used-percent reached the threshold. If both are present, pick the one
	// at threshold; if only one header family is present, use that.
	primaryFull := primaryUsed >= usedPercentThreshold
	secondaryFull := secondaryUsed >= usedPercentThreshold

	switch {
	case secondaryFull && !primaryFull:
		if !secondaryReset.IsZero() {
			return banEntry{ResetAt: secondaryReset, Window: "week"}, true
		}
	case primaryFull && !secondaryFull:
		if !primaryReset.IsZero() {
			return banEntry{ResetAt: primaryReset, Window: "5h"}, true
		}
	case primaryFull && secondaryFull:
		// Both exhausted: must wait for the later reset (weekly) to be safe.
		if !secondaryReset.IsZero() {
			return banEntry{ResetAt: secondaryReset, Window: "week (both full)"}, true
		}
		if !primaryReset.IsZero() {
			return banEntry{ResetAt: primaryReset, Window: "5h (both full, weekly reset missing)"}, true
		}
	default:
		// Neither reports as full via used-percent. Fall back to window-minutes
		// identity if a reset time is present, else give up.
		if !primaryReset.IsZero() && headerInt(h, "x-codex-primary-window-minutes") == windowMinutes5h {
			return banEntry{ResetAt: primaryReset, Window: "5h"}, true
		}
		if !secondaryReset.IsZero() && headerInt(h, "x-codex-secondary-window-minutes") == windowMinutesWeek {
			return banEntry{ResetAt: secondaryReset, Window: "week"}, true
		}
	}
	return banEntry{}, false
}

func recognizedWindowDurationHeaders(headers http.Header) int {
	count := 0
	for _, prefix := range []string{"x-codex-primary-", "x-codex-secondary-"} {
		minutes := headerInt(headers, prefix+"window-minutes")
		if windowClassFromSeconds(int64(minutes)*60) != "" {
			count++
		}
	}
	return count
}

// classifyWindowHeadersByDuration treats primary/secondary as positions, not
// fixed 5h/weekly classes. Monthly-only plans can place a monthly window in the
// primary header family, so the duration must determine the class.
func classifyWindowHeadersByDuration(headers http.Header, now time.Time) (banEntry, bool) {
	type headerWindow struct {
		class   string
		used    float64
		resetAt time.Time
	}
	windows := make([]headerWindow, 0, 2)
	for _, prefix := range []string{"x-codex-primary-", "x-codex-secondary-"} {
		minutes := headerInt(headers, prefix+"window-minutes")
		if minutes <= 0 {
			continue
		}
		class := windowClassFromSeconds(int64(minutes) * 60)
		if class == "" {
			continue
		}
		resetAt := headerResetTime(headers, prefix+"reset-at", prefix+"reset-after-seconds", now)
		if resetAt.IsZero() {
			continue
		}
		windows = append(windows, headerWindow{
			class: class, used: headerFloat(headers, prefix+"used-percent"), resetAt: resetAt,
		})
	}
	if len(windows) == 0 {
		return banEntry{}, false
	}
	full := windows[:0]
	for _, window := range windows {
		if window.used >= usedPercentThreshold {
			full = append(full, window)
		}
	}
	if len(full) == 0 {
		// A single duration/reset pair is still useful for monthly-only plans.
		// Multiple non-full windows are ambiguous and must not create a long,
		// authoritative cooldown from whichever reset happens to be latest.
		if len(windows) == 1 {
			return banEntry{ResetAt: windows[0].resetAt, Window: windows[0].class}, true
		}
		return banEntry{}, false
	}
	windows = full
	chosen := windows[0]
	for _, window := range windows[1:] {
		if window.resetAt.After(chosen.resetAt) {
			chosen = window
		}
	}
	return banEntry{ResetAt: chosen.resetAt, Window: chosen.class}, true
}

// handleSchedulerPick applies the Codex-only quota policy. Serial mode keeps a
// deterministic single active auth even during a quota probe outage; legacy modes
// retain their native-fallback behavior.
func handleSchedulerPick(raw []byte) ([]byte, error) {
	var req pluginapi.SchedulerPickRequest
	if errUnmarshal := json.Unmarshal(raw, &req); errUnmarshal != nil {
		return nil, errUnmarshal
	}
	response, err := schedulerRuntime.schedulerPick(req)
	if err != nil {
		if _, admission := err.(*accountConcurrencyError); admission {
			// Scheduler ABI errors become generic HTTP 500 in CPA. Keep the
			// request marked rejected and let native after-auth termination
			// produce the explicit retryable HTTP 503 without any upstream call.
			return okEnvelope(pluginapi.SchedulerPickResponse{Handled: false})
		}
		return nil, err
	}
	return okEnvelope(response)
}

// managementRegistration exposes non-secret quota, pacing, and quarantine
// diagnostics. Manual unban remains available for explicit upstream reset-card
// actions that CPA cannot observe; normal cooldown expiry uses half-open probes.
func managementRegistration() pluginapi.ManagementRegistrationResponse {
	return pluginapi.ManagementRegistrationResponse{
		Resources: dashboardResources(),
		Routes: []pluginapi.ManagementRoute{
			{Method: http.MethodGet, Path: managementRoutePrefix + "/settings", Description: "Read effective runtime settings and defaults without credential contents."},
			{Method: http.MethodPost, Path: managementRoutePrefix + "/settings/validate", Description: "Validate changed runtime settings before saving through CPA."},
			{
				Method:      http.MethodGet,
				Path:        managementRoutePrefix + "/bans",
				Description: "List plugin quarantine and read-only Codex credential recovery information.",
			},
			{
				Method:      http.MethodPost,
				Path:        managementRoutePrefix + "/unban",
				Description: "Remove one Codex auth from persisted plugin quarantine. Body: {\"auth_id\":\"...\"}.",
			},
			{
				Method:      http.MethodPost,
				Path:        managementRoutePrefix + "/unban-all",
				Description: "Remove every Codex auth from persisted plugin quarantine.",
			},
			{
				Method:      http.MethodGet,
				Path:        managementRoutePrefix + "/scheduler-status",
				Description: "Show the active serial auth, quota probe freshness, pacing diagnostics, and redacted decisions.",
			},
			{
				Method:      http.MethodPut,
				Path:        managementRoutePrefix + "/serial-active",
				Description: `Select one currently active, fresh, eligible Codex credential as the serial primary. Body: {"auth_id":"..."}.`,
			},
			{
				Method:      http.MethodDelete,
				Path:        managementRoutePrefix + "/serial-active",
				Description: "Clear the manual serial primary and return account selection to automatic mode.",
			},
			{
				Method:      http.MethodPost,
				Path:        managementRoutePrefix + "/warmup-retry",
				Description: `Explicitly clear a blocked warmup result after the credential or configuration was repaired. Body: {"auth_id":"..."} or {"all":true}.`,
			},
		},
	}
}

func handleManagement(raw []byte) ([]byte, error) {
	var req pluginapi.ManagementRequest
	if errUnmarshal := json.Unmarshal(raw, &req); errUnmarshal != nil {
		return nil, errUnmarshal
	}
	return okEnvelope(dispatchManagement(req))
}

func dispatchManagement(req pluginapi.ManagementRequest) pluginapi.ManagementResponse {
	method := strings.ToUpper(strings.TrimSpace(req.Method))
	if method == "" {
		method = http.MethodGet
	}
	if response, ok := dashboardResource(method, req.Path); ok {
		return response
	}
	if blocked := schedulerRuntime.cpaLegacyManagementError(); blocked != nil &&
		method != http.MethodGet &&
		!(method == http.MethodPost && matchesManagementPath(req.Path, "/settings/validate")) {
		return jsonManagementResponse(http.StatusConflict, map[string]string{"error": blocked.Error()})
	}
	switch {
	case method == http.MethodGet && matchesManagementPath(req.Path, "/settings"):
		return jsonManagementResponse(http.StatusOK, currentPanelSettings())
	case method == http.MethodPost && matchesManagementPath(req.Path, "/settings/validate"):
		return handleSettingsValidate(req)
	case method == http.MethodGet && matchesManagementPath(req.Path, "/bans"):
		return jsonManagementResponse(http.StatusOK, currentBanStatus())
	case method == http.MethodPost && matchesManagementPath(req.Path, "/unban"):
		return handleManagementUnban(req)
	case method == http.MethodPost && matchesManagementPath(req.Path, "/unban-all"):
		return handleManagementUnbanAll()
	case method == http.MethodGet && (matchesManagementPath(req.Path, "/scheduler-status") || matchesManagementPath(req.Path, "/quota")):
		return jsonManagementResponse(http.StatusOK, schedulerRuntime.status())
	case method == http.MethodPut && matchesManagementPath(req.Path, "/serial-active"):
		return handleManagementSerialActivePut(req)
	case method == http.MethodDelete && matchesManagementPath(req.Path, "/serial-active"):
		return handleManagementSerialActiveDelete(req)
	case method == http.MethodPost && matchesManagementPath(req.Path, "/warmup-retry"):
		return handleManagementWarmupRetry(req)
	default:
		return jsonManagementResponse(http.StatusNotFound, map[string]any{
			"error":  "not_found",
			"path":   req.Path,
			"method": method,
		})
	}
}

type managementBanStatus struct {
	Plugin         string              `json:"plugin"`
	Version        string              `json:"version"`
	Count          int                 `json:"count"`
	Total429s      uint64              `json:"total_429s"`
	Probation429s  uint64              `json:"probation_429s"`
	ProbeStarts    uint64              `json:"probe_starts"`
	ProbeSuccesses uint64              `json:"probe_successes"`
	ProbeFailures  uint64              `json:"probe_failures"`
	Bans           []managementBanInfo `json:"bans"`
	Recovery       managementRecovery  `json:"recovery"`
}

type managementBanInfo struct {
	AuthID                     string `json:"auth_id"`
	Kind                       string `json:"kind"`
	State                      string `json:"state"`
	Window                     string `json:"window"`
	BannedAt                   string `json:"banned_at,omitempty"`
	BannedAtUnix               int64  `json:"banned_at_unix,omitempty"`
	ResetAt                    string `json:"reset_at"`
	ResetAtUnix                int64  `json:"reset_at_unix"`
	RemainingSeconds           int64  `json:"remaining_seconds"`
	ProbeStartedAt             string `json:"probe_started_at,omitempty"`
	ProbeLeaseUntil            string `json:"probe_lease_until,omitempty"`
	ProbeLeaseRemainingSeconds int64  `json:"probe_lease_remaining_seconds,omitempty"`
	ProbeAttempts              int    `json:"probe_attempts"`
}

func currentBanStatus() managementBanStatus {
	now := time.Now()
	snapshot := banStore.snapshot()
	stats := banStore.stats()
	bans := make([]managementBanInfo, 0, len(snapshot))
	for authID, entry := range snapshot {
		state := banEntryDisposition(entry, now)
		remaining := int64(0)
		if state == banDispositionCooldown && now.Before(entry.ResetAt) {
			remaining = int64(entry.ResetAt.Sub(now).Seconds())
		}
		probeRemaining := int64(0)
		if state == banDispositionHalfOpen && now.Before(entry.ProbeLeaseUntil) {
			probeRemaining = int64(entry.ProbeLeaseUntil.Sub(now).Seconds())
		}
		info := managementBanInfo{
			AuthID:                     authID,
			Kind:                       entry.Kind,
			State:                      string(state),
			Window:                     entry.Window,
			ResetAt:                    entry.ResetAt.Format(time.RFC3339),
			ResetAtUnix:                entry.ResetAt.Unix(),
			RemainingSeconds:           remaining,
			ProbeLeaseRemainingSeconds: probeRemaining,
			ProbeAttempts:              entry.ProbeAttempts,
		}
		if !entry.BannedAt.IsZero() {
			info.BannedAt = entry.BannedAt.Format(time.RFC3339)
			info.BannedAtUnix = entry.BannedAt.Unix()
		}
		if !entry.ProbeStartedAt.IsZero() {
			info.ProbeStartedAt = entry.ProbeStartedAt.Format(time.RFC3339)
		}
		if !entry.ProbeLeaseUntil.IsZero() {
			info.ProbeLeaseUntil = entry.ProbeLeaseUntil.Format(time.RFC3339)
		}
		bans = append(bans, info)
	}
	sort.Slice(bans, func(i, j int) bool {
		if bans[i].State != bans[j].State {
			return bans[i].State < bans[j].State
		}
		if bans[i].ResetAtUnix == bans[j].ResetAtUnix {
			return bans[i].AuthID < bans[j].AuthID
		}
		return bans[i].ResetAtUnix < bans[j].ResetAtUnix
	})
	return managementBanStatus{
		Plugin:         pluginName,
		Version:        pluginVersion,
		Count:          len(bans),
		Total429s:      stats.Total429s,
		Probation429s:  stats.Probation429s,
		ProbeStarts:    stats.ProbeStarts,
		ProbeSuccesses: stats.ProbeSuccesses,
		ProbeFailures:  stats.ProbeFailures,
		Bans:           bans,
		Recovery:       schedulerRuntime.managementRecovery(bans, now),
	}
}

type managementUnbanRequest struct {
	AuthID string `json:"auth_id"`
	All    bool   `json:"all"`
}

func handleManagementWarmupRetry(req pluginapi.ManagementRequest) pluginapi.ManagementResponse {
	var body managementUnbanRequest
	if len(req.Body) > 0 {
		if err := json.Unmarshal(req.Body, &body); err != nil {
			return jsonManagementResponse(http.StatusBadRequest, map[string]any{"error": "invalid_json"})
		}
	}
	all := body.All || strings.EqualFold(req.Query.Get("all"), "true")
	authID := strings.TrimSpace(body.AuthID)
	if authID == "" {
		authID = strings.TrimSpace(req.Query.Get("auth_id"))
	}
	if !all && authID == "" {
		return jsonManagementResponse(http.StatusBadRequest, map[string]any{
			"error":   "missing_auth_id",
			"message": "provide auth_id or explicitly set all=true",
		})
	}
	removed := schedulerRuntime.clearBlockedWarmupState(authID, all)
	if removed > 0 && !schedulerRuntime.persistBanState() {
		return managementRecoveryPersistenceError()
	}
	return jsonManagementResponse(http.StatusOK, map[string]any{
		"ok": true, "auth_id": authID, "all": all, "removed": removed,
	})
}

var managementResetCPACredentialCooldown = func(ctx context.Context, authID string) (pluginapi.HostRoutingResetCooldownResponse, error) {
	return schedulerRuntime.resetCPACredentialCooldown(ctx, authID, callHost)
}

func handleManagementUnban(req pluginapi.ManagementRequest) pluginapi.ManagementResponse {
	var body managementUnbanRequest
	if len(req.Body) > 0 {
		if errUnmarshal := json.Unmarshal(req.Body, &body); errUnmarshal != nil {
			return jsonManagementResponse(http.StatusBadRequest, map[string]any{
				"error":   "invalid_json",
				"message": errUnmarshal.Error(),
			})
		}
	}
	if strings.EqualFold(req.Query.Get("all"), "true") || body.All {
		return handleManagementUnbanAll()
	}

	authID := strings.TrimSpace(body.AuthID)
	if authID == "" {
		authID = strings.TrimSpace(req.Query.Get("auth_id"))
	}
	if authID == "" {
		return jsonManagementResponse(http.StatusBadRequest, map[string]any{
			"error":   "missing_auth_id",
			"message": "provide auth_id in JSON body or query string",
		})
	}

	resetCtx, cancelReset := context.WithTimeout(context.Background(), 20*time.Second)
	reset, resetErr := managementResetCPACredentialCooldown(resetCtx, authID)
	cancelReset()
	if resetErr != nil {
		slog.Warn("codex-quota-scheduler: CPA cooldown reset failed", "auth_id", authID, "error", resetErr)
		return jsonManagementResponse(http.StatusBadGateway, map[string]any{
			"error":   "cpa_cooldown_reset_failed",
			"message": "CPA runtime cooldown could not be cleared; local recovery state was not changed",
		})
	}
	entry, removed := banStore.clear(authID)
	schedulerRuntime.recovery.clear(authID)
	// The reset card and CPA host reset make the credential routable. Queue one
	// on-demand quota probe so fresh evidence immediately feeds recovery warmup.
	schedulerRuntime.requestImmediateQuotaProbe(authID, time.Now())
	if !schedulerRuntime.persistBanState() {
		return managementRecoveryPersistenceError()
	}
	if removed {
		slog.Info("codex-quota-scheduler: manually re-enabled credential",
			"auth_id", authID, "window", entry.Window, "reset_at", entry.ResetAt.Format(time.RFC3339), "cpa_auth_index", reset.AuthIndex, "cpa_models_reset", len(reset.Models))
	}
	return jsonManagementResponse(http.StatusOK, map[string]any{
		"ok":                 true,
		"auth_id":            authID,
		"removed":            removed,
		"cpa_auth_index":     reset.AuthIndex,
		"cpa_models_reset":   reset.Models,
		"cpa_cooldown_reset": true,
		"status":             currentBanStatus(),
	})
}

func handleManagementUnbanAll() pluginapi.ManagementResponse {
	removed := banStore.clearAll()
	schedulerRuntime.recovery.clearAll()
	if !schedulerRuntime.persistBanState() {
		return managementRecoveryPersistenceError()
	}
	if removed > 0 {
		slog.Info("codex-quota-scheduler: manually re-enabled all credentials", "removed", removed)
	}
	return jsonManagementResponse(http.StatusOK, map[string]any{
		"ok":      true,
		"removed": removed,
		"status":  currentBanStatus(),
	})
}

// Recovery has already changed the in-memory state. Never report durable
// success when the state file cannot be written; clients should re-read status.
func managementRecoveryPersistenceError() pluginapi.ManagementResponse {
	return jsonManagementResponse(http.StatusServiceUnavailable, map[string]any{
		"error": "recovery_persistence_failed", "memory_changed": true,
	})
}

func matchesManagementPath(path, suffix string) bool {
	path = strings.TrimRight(strings.TrimSpace(path), "/")
	if path == "" {
		return false
	}
	if !strings.HasPrefix(suffix, "/") {
		suffix = "/" + suffix
	}
	return strings.HasSuffix(path, managementRoutePrefix+suffix)
}

func jsonManagementResponse(status int, v any) pluginapi.ManagementResponse {
	raw, errMarshal := json.MarshalIndent(v, "", "  ")
	if errMarshal != nil {
		status = http.StatusInternalServerError
		raw, _ = json.Marshal(map[string]any{
			"error":   "marshal_error",
			"message": errMarshal.Error(),
		})
	}
	return pluginapi.ManagementResponse{
		StatusCode: status,
		Headers: http.Header{
			"Content-Type": []string{"application/json; charset=utf-8"},
		},
		Body: raw,
	}
}

// ---- header helpers ----

func headerFloat(h http.Header, key string) float64 {
	raw := h.Get(key)
	if raw == "" {
		return 0
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return 0
	}
	return v
}

func headerInt(h http.Header, key string) int {
	raw := h.Get(key)
	if raw == "" {
		return 0
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return 0
	}
	return v
}

func headerUnixTime(h http.Header, key string) time.Time {
	raw := h.Get(key)
	if raw == "" {
		return time.Time{}
	}
	secs, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return time.Time{}
	}
	if secs <= 0 {
		return time.Time{}
	}
	return time.Unix(secs, 0)
}

func headerResetTime(h http.Header, absoluteKey, afterKey string, now time.Time) time.Time {
	if absolute := headerUnixTime(h, absoluteKey); !absolute.IsZero() {
		return absolute
	}
	if after := headerInt(h, afterKey); after > 0 {
		return now.Add(time.Duration(after) * time.Second)
	}
	return time.Time{}
}

func retryAfterDuration(headers http.Header, now time.Time) time.Duration {
	raw := strings.TrimSpace(headers.Get("Retry-After"))
	if raw == "" {
		return 0
	}
	if seconds, err := strconv.ParseInt(raw, 10, 64); err == nil && seconds > 0 {
		return time.Duration(seconds) * time.Second
	}
	if when, err := http.ParseTime(raw); err == nil && when.After(now) {
		return when.Sub(now)
	}
	return 0
}

// ---- envelope / response helpers ----

type envelope struct {
	OK     bool            `json:"ok"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *envelopeError  `json:"error,omitempty"`
}

type envelopeError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type registration struct {
	SchemaVersion uint32                 `json:"schema_version"`
	Metadata      pluginapi.Metadata     `json:"metadata"`
	Capabilities  registrationCapability `json:"capabilities"`
}

type registrationCapability struct {
	RequestInterceptor     bool `json:"request_interceptor"`
	RequestLifecyclePlugin bool `json:"request_lifecycle_plugin"`
	UsagePlugin            bool `json:"usage_plugin"`
	Scheduler              bool `json:"scheduler"`
	SchedulerContinuity    bool `json:"scheduler_continuity"`
	ManagementAPI          bool `json:"management_api"`
}

func okEnvelope(v any) ([]byte, error) {
	raw, errMarshal := json.Marshal(v)
	if errMarshal != nil {
		return nil, errMarshal
	}
	return json.Marshal(envelope{OK: true, Result: raw})
}

func errorEnvelope(code, message string) []byte {
	raw, _ := json.Marshal(envelope{OK: false, Error: &envelopeError{Code: code, Message: message}})
	return raw
}

func writeResponse(response *C.cliproxy_buffer, raw []byte) {
	if response == nil || len(raw) == 0 {
		return
	}
	ptr := C.CBytes(raw)
	if ptr == nil {
		return
	}
	response.ptr = ptr
	response.len = C.size_t(len(raw))
}

func hostAPIAvailable() bool {
	return C.host_api_available() != 0
}

func callHost(method string, payload any) (json.RawMessage, error) {
	if !hostAPIAvailable() {
		return nil, fmt.Errorf("CPA host callback API is unavailable")
	}
	rawPayload, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("marshal host callback payload %s: %w", method, err)
	}
	cMethod := C.CString(method)
	defer C.free(unsafe.Pointer(cMethod))

	var response C.cliproxy_buffer
	var requestPtr *C.uint8_t
	if len(rawPayload) > 0 {
		cPayload := C.CBytes(rawPayload)
		if cPayload == nil {
			return nil, fmt.Errorf("allocate host callback payload %s", method)
		}
		defer C.free(cPayload)
		requestPtr = (*C.uint8_t)(cPayload)
	}
	callCode := C.call_host_api(cMethod, requestPtr, C.size_t(len(rawPayload)), &response)
	var rawResponse []byte
	if response.ptr != nil && response.len > 0 {
		rawResponse = C.GoBytes(response.ptr, C.int(response.len))
	}
	if response.ptr != nil {
		C.free_host_buffer(response.ptr, response.len)
	}
	if len(rawResponse) == 0 {
		return nil, fmt.Errorf("host callback %s returned no response, code=%d", method, int(callCode))
	}
	var env envelope
	if err := json.Unmarshal(rawResponse, &env); err != nil {
		return nil, fmt.Errorf("decode host callback envelope %s: %w", method, err)
	}
	if !env.OK {
		if env.Error != nil {
			return nil, fmt.Errorf("host callback %s failed: %s", method, safeHostCallbackFailureCode(env.Error.Code, env.Error.Message))
		}
		return nil, fmt.Errorf("host callback %s failed", method)
	}
	if callCode != 0 {
		return nil, fmt.Errorf("host callback %s returned code=%d", method, int(callCode))
	}
	return append(json.RawMessage(nil), env.Result...), nil
}

// safeHostCallbackFailureCode extracts only the operational classification
// needed by warmup retry policy. Host callback messages can contain upstream
// response text and must never be returned to logs, state, or management UI.
func safeHostCallbackFailureCode(code, message string) string {
	classified, _ := classifyWarmupFailure(0, fmt.Errorf("%s %s", code, message))
	if classified != "" && classified != "warmup_failed" {
		return classified
	}
	if sanitized := sanitizeWarmupCode(code); sanitized != "" {
		return sanitized
	}
	return "host_callback_failed"
}
