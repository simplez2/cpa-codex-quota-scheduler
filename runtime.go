package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/simplez2/cpa-codex-quota-scheduler/cpasdk/pluginapi"
)

type lifecycleRequest struct {
	ConfigYAML    []byte `json:"config_yaml"`
	SchemaVersion uint32 `json:"schema_version"`
}

// quotaSource records where the latest values for a normalized window came
// from. quota probe is authoritative; response headers are a low-latency overlay.
type quotaSource string

const (
	quotaSourceUnknown quotaSource = ""
	quotaSourceProbe   quotaSource = "cpa_probe"
	quotaSourceHeader  quotaSource = "header"
	quotaSourceMixed   quotaSource = "mixed"
)

// quotaWindow is a normalized view of one native quota row.  Keeping the
// normalized form in the plugin means the scheduler does not depend on one
// particular quota probe/provider JSON spelling.
type quotaWindow struct {
	Class                   string
	WindowSeconds           int64
	ResetAfterSeconds       int64
	ResetAfterSecondsKnown  bool
	UsedPercent             float64
	Allowed                 bool
	LimitReached            bool
	ResetAt                 time.Time
	Source                  quotaSource
	ObservedAt              time.Time
	WindowUsageCredits      float64
	WindowUsageCreditsKnown bool
}

type quotaSnapshot struct {
	FiveHourLimitStatus              string
	FiveHourLimitObservedAt          time.Time
	AuthID                           string
	AuthIndex                        string
	AccountID                        string
	Plan                             quotaPlanObservation
	Windows                          []quotaWindow
	ResetCredits                     int
	ResetCreditsKnown                bool
	ResetCreditsObservedAt           time.Time
	ResetCreditsApplicable           int
	ResetCreditsApplicableKnown      bool
	ResetCreditsApplicableObservedAt time.Time
	RefreshedAt                      time.Time
	HeaderObservedAt                 time.Time
}

type schedulerRuntimeState struct {
	authExpiry            map[string]authExpiryState
	quotaRefreshMu        sync.Mutex
	resetCreditMu         sync.Mutex
	resetCredits          map[string]resetCreditState
	resetCreditInventory  map[string]cpaAuthFileEntry
	recoveryInventoryAt   time.Time
	quotaPolls            map[string]quotaPollState
	quotaRunway           quotaRunwayTracker
	quotaNative           map[string]quotaSnapshot
	lifecycleMu           sync.Mutex
	mu                    sync.RWMutex
	selectionMu           sync.Mutex
	concurrency           accountConcurrencyGate
	continuity            continuityGate
	recovery              recoveryGuard
	continuityDemandUntil map[string]time.Time
	persistMu             sync.Mutex
	generationMu          sync.Mutex
	generation            schedulerGenerationOwnership

	cfg                    pluginConfig
	quotas                 map[string]quotaSnapshot // indexed by AuthID and AuthIndex aliases
	identities             map[string]string        // quota probe auth_index -> CPA auth file/AuthID
	lastRefresh            time.Time
	lastError              string
	cpaInventoryDiagnostic cpaInventoryDiagnostic
	refreshes              int

	cancel                      context.CancelFunc
	wg                          sync.WaitGroup
	stopping                    bool
	detached                    bool // Native shutdown has removed this generation from CPA.
	warmupMu                    sync.Mutex
	warmupRunning               bool
	warmups                     map[string]warmupEntry
	warmupResetChecks           map[string]warmupResetCheck
	warmupHistory               []warmupEntry
	warmupAttempts              []warmupAttempt
	warmupCandidatesLast        int
	warmupSkippedBannedLast     int
	warmupSkippedStaleLast      int
	warmupSkippedIneligibleLast int
	warmupSkippedNotNeededLast  int
	warmupAuthSourceLast        string
	warmupAuthCheckedAt         time.Time
	warmupAuthFilesSeenLast     int
	warmupAuthEligibleLast      int
	warmupAuthRejectedLast      map[string]int
	warmupAuthLastError         string
	quotaRefreshTargetsLast     int
	quotaRefreshRequests        uint64
	quotaRefreshRequestedAt     time.Time
	quotaRefreshLastError       string

	banResetMu                 sync.Mutex
	banResetConfirmations      map[string]banResetConfirmation
	banResetConfirmationEvents uint64
	banExternalResetClears     uint64
	lastBanClearReason         string
	lastBanClearAt             time.Time

	pickCounter                  uint64
	balancedClock                time.Time
	balancedAccounts             map[string]*balancedAccount
	balancedSessions             map[string]balancedSessionBinding
	balancedSessionPrunedAt      time.Time
	balancedSessionHits          uint64
	balancedSessionSwitches      uint64
	balancedWeeklyDeferrals      uint64
	balancedWeeklyColdMigrations uint64
	balancedUnkeyedRequests      uint64

	// ADQ-PBS state is kept separate from the legacy credit scheduler so a
	// partial telemetry rollout can fall back without losing sticky bindings.
	adqPolicy                adqPolicy
	adqReservations          *adqReservationBook
	adqProviderCircuits      map[string]adqProviderCircuit
	adqReservationCollisions uint64
	adqDecisions             uint64
	adqLastDecision          adqDecision
	rotationRunway           quotaRunwayTracker
	quotaEpoch               quotaEpochState

	pricing             map[string]modelPricing
	costSamples         map[string][]float64
	globalCostSamples   []float64
	pacingAccounts      map[string]*accountPacingState
	stickyBindings      map[string]stickyBinding
	decisionHistory     []schedulerDecisionAudit
	shadowDisagreements uint64
	sessionSwitches     uint64
	lastShadowLog       time.Time
	configGeneration    uint64

	serialActiveAuthID     string
	serialSelectionSource  string
	serialSelectedAt       time.Time
	serialSwitches         uint64
	serialFallbacks        uint64
	serialLastSwitchAt     time.Time
	serialLastSwitchReason string
	serialMissingAuthID    string
	serialFallbackAuthID   string
	serialMissingSince     time.Time
	serialMissingCount     int
	serialOverdraft        map[string]serialOverdraftBinding
	// serialLastSelected records the last committed selection for each auth.
	// It is only a stable round-robin tie breaker; hard quota and quarantine
	// decisions always take precedence.
	serialLastSelected    map[string]time.Time
	serialFiveHourCycle   map[string]time.Time
	fiveHourPhases        map[string]fiveHourPhaseState
	serialWeeklyRebalance serialWeeklyRebalanceState
}

// serialOverdraftBinding permits bounded session continuity after a soft
// threshold. Hard limits and quarantine always end it. This is a local routing
// policy, not an assumption about upstream continuation or billing guarantees.
type serialOverdraftBinding struct {
	AuthID     string    `json:"auth_id"`
	LastUsedAt time.Time `json:"last_used_at"`
}

var schedulerRuntime schedulerRuntimeState

func configureSchedulerRuntime(raw []byte) {
	schedulerRuntime.lifecycleMu.Lock()
	defer schedulerRuntime.lifecycleMu.Unlock()

	cfg, err := parsePluginConfig(raw)
	if err != nil {
		// A malformed optional plugin config must never prevent CPA from
		// starting or make a request return 502.  Keep the plugin loaded in a
		// safe native-fallback mode and make the error visible in logs/status.
		slog.Warn("codex-quota-scheduler: invalid plugin config; using safe defaults", "error", err)
		cfg = defaultPluginConfig()
		cfg.Enabled = false
	}

	schedulerRuntime.stopLocked()
	// Keep restored sticky bindings and admission changes atomic with picks.
	schedulerRuntime.selectionMu.Lock()
	defer schedulerRuntime.selectionMu.Unlock()
	schedulerRuntime.initializeGenerationOwnership(cfg.StatePath)
	schedulerRuntime.mu.Lock()
	schedulerRuntime.cfg = cfg
	schedulerRuntime.quotaPolls = make(map[string]quotaPollState)
	schedulerRuntime.resetCredits = make(map[string]resetCreditState)
	schedulerRuntime.resetCreditInventory = nil
	schedulerRuntime.recoveryInventoryAt = time.Time{}
	schedulerRuntime.quotaRunway = quotaRunwayTracker{}
	schedulerRuntime.continuityDemandUntil = make(map[string]time.Time)
	schedulerRuntime.continuity.clearPacing(time.Now())
	schedulerRuntime.quotaNative = make(map[string]quotaSnapshot)
	schedulerRuntime.balancedClock = time.Time{}
	schedulerRuntime.balancedAccounts = make(map[string]*balancedAccount)
	schedulerRuntime.balancedSessions = make(map[string]balancedSessionBinding)
	schedulerRuntime.balancedSessionPrunedAt = time.Time{}
	schedulerRuntime.balancedSessionHits = 0
	schedulerRuntime.balancedSessionSwitches = 0
	schedulerRuntime.balancedWeeklyDeferrals = 0
	schedulerRuntime.balancedWeeklyColdMigrations = 0
	schedulerRuntime.balancedUnkeyedRequests = 0
	schedulerRuntime.adqPolicy = defaultADQPolicy()
	schedulerRuntime.adqReservations = newADQReservationBook()
	schedulerRuntime.adqProviderCircuits = make(map[string]adqProviderCircuit)
	schedulerRuntime.adqReservationCollisions = 0
	schedulerRuntime.adqDecisions = 0
	schedulerRuntime.adqLastDecision = adqDecision{}
	schedulerRuntime.rotationRunway = quotaRunwayTracker{}
	schedulerRuntime.quotaEpoch = newQuotaEpochState()
	schedulerRuntime.quotas = make(map[string]quotaSnapshot)
	schedulerRuntime.identities = make(map[string]string)
	schedulerRuntime.lastRefresh = time.Time{}
	schedulerRuntime.lastError = ""
	schedulerRuntime.cpaInventoryDiagnostic = cpaInventoryDiagnostic{}
	schedulerRuntime.refreshes = 0
	schedulerRuntime.stopping = false
	schedulerRuntime.detached = false
	schedulerRuntime.warmups = make(map[string]warmupEntry)
	schedulerRuntime.warmupResetChecks = make(map[string]warmupResetCheck)
	schedulerRuntime.warmupHistory = nil
	schedulerRuntime.warmupAttempts = nil
	schedulerRuntime.warmupCandidatesLast = 0
	schedulerRuntime.warmupSkippedBannedLast = 0
	schedulerRuntime.warmupSkippedStaleLast = 0
	schedulerRuntime.warmupSkippedIneligibleLast = 0
	schedulerRuntime.warmupSkippedNotNeededLast = 0
	schedulerRuntime.warmupAuthSourceLast = ""
	schedulerRuntime.warmupAuthCheckedAt = time.Time{}
	schedulerRuntime.warmupAuthFilesSeenLast = 0
	schedulerRuntime.warmupAuthEligibleLast = 0
	schedulerRuntime.warmupAuthRejectedLast = make(map[string]int)
	schedulerRuntime.warmupAuthLastError = ""
	schedulerRuntime.quotaRefreshTargetsLast = 0
	schedulerRuntime.quotaRefreshRequests = 0
	schedulerRuntime.quotaRefreshRequestedAt = time.Time{}
	schedulerRuntime.quotaRefreshLastError = ""
	schedulerRuntime.banResetConfirmations = make(map[string]banResetConfirmation)
	schedulerRuntime.serialActiveAuthID = ""
	schedulerRuntime.serialWeeklyRebalance = serialWeeklyRebalanceState{}
	schedulerRuntime.serialSelectionSource = "auto"
	schedulerRuntime.serialSelectedAt = time.Time{}
	schedulerRuntime.serialSwitches = 0
	schedulerRuntime.serialFallbacks = 0
	schedulerRuntime.serialLastSwitchAt = time.Time{}
	schedulerRuntime.serialLastSwitchReason = ""
	schedulerRuntime.serialMissingAuthID = ""
	schedulerRuntime.serialFallbackAuthID = ""
	schedulerRuntime.serialMissingSince = time.Time{}
	schedulerRuntime.serialMissingCount = 0
	schedulerRuntime.serialOverdraft = make(map[string]serialOverdraftBinding)
	schedulerRuntime.serialLastSelected = make(map[string]time.Time)
	schedulerRuntime.serialFiveHourCycle = make(map[string]time.Time)
	schedulerRuntime.fiveHourPhases = make(map[string]fiveHourPhaseState)
	if schedulerRuntime.pricing == nil {
		schedulerRuntime.pricing = make(map[string]modelPricing)
	}
	if schedulerRuntime.costSamples == nil {
		schedulerRuntime.costSamples = make(map[string][]float64)
	}
	if schedulerRuntime.pacingAccounts == nil {
		schedulerRuntime.pacingAccounts = make(map[string]*accountPacingState)
	}
	if schedulerRuntime.stickyBindings == nil {
		schedulerRuntime.stickyBindings = make(map[string]stickyBinding)
	}
	schedulerRuntime.configGeneration++
	schedulerRuntime.mu.Unlock()
	// Preserve active execution slots across hot reload and wake bounded queues.
	schedulerRuntime.concurrency.notify()

	if blocked := cpaLegacyManagementError(cfg.CPAManagementURL); blocked != nil {
		// A diagnostic instance has no durable ownership, no old state reload,
		// and no normal scheduler/credit/warmup refresh loop.
		schedulerRuntime.mu.Lock()
		schedulerRuntime.lastError = blocked.Error()
		if cfg.Enabled && errors.Is(blocked, errCPAV8ReadOnly) {
			ctx, cancel := context.WithCancel(context.Background())
			schedulerRuntime.cancel = cancel
			schedulerRuntime.wg.Add(1)
			go schedulerRuntime.cpaReadOnlyLoop(ctx, cfg)
		}
		schedulerRuntime.mu.Unlock()
		return
	}
	loadBanState(cfg.StatePath)
	// Enabling auto-use or changing its lead time must not inherit a read-only
	// cache schedule that falls after a card expires. Keep failure backoff intact.
	schedulerRuntime.mu.Lock()
	if cfg.ResetCreditsAutoUse {
		for id, credit := range schedulerRuntime.resetCredits {
			if credit.Error == "" && credit.AutoFailures == 0 {
				credit.NextAt = time.Time{}
				schedulerRuntime.resetCredits[id] = credit
			}
		}
	}
	schedulerRuntime.mu.Unlock()
	if !cfg.Enabled {
		return
	}
	if err := schedulerRuntime.reserveGenerationOwnership(cfg.StatePath); err != nil {
		schedulerRuntime.recordRefreshError(err)
		return
	}

	ctx, cancel := context.WithCancel(context.Background())
	schedulerRuntime.mu.Lock()
	schedulerRuntime.cancel = cancel
	schedulerRuntime.wg.Add(1)
	schedulerRuntime.mu.Unlock()
	go schedulerRuntime.refreshLoop(ctx)
}

func (s *schedulerRuntimeState) stop() {
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	// CPA can retain a selector/session-cache reference after removing the
	// plugin's request hooks. Retired callbacks must pass control back to CPA
	// while exact terminal events still drain this generation's old slots.
	s.selectionMu.Lock()
	s.mu.Lock()
	s.detached = true
	s.mu.Unlock()
	s.selectionMu.Unlock()
	s.concurrency.notify()
	s.stopLocked()
}

// stopLocked drains all admitted workers while the lifecycle gate prevents a
// concurrent reconfigure from adding a new refresh worker to the same
// WaitGroup. Callers must hold lifecycleMu.
func (s *schedulerRuntimeState) stopLocked() {
	s.mu.Lock()
	s.stopping = true
	cancel := s.cancel
	s.cancel = nil
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	s.wg.Wait()
	s.warmupMu.Lock()
	s.warmupRunning = false
	s.warmupMu.Unlock()
	// Only the durable generation owner may commit or release shared state.
	// A superseded retired DSO must never overwrite the active instance.
	if s.cpaLegacyManagementError() == nil && s.generationOwnerActive() {
		s.persistBanState()
		if err := s.releaseGenerationOwnership(); err != nil {
			slog.Warn("codex-quota-scheduler: could not release generation ownership", "error", err)
		}
	}
}

func (s *schedulerRuntimeState) admitBackgroundWorker() bool {
	// A runtime with a durable state_path may only start background work after
	// it owns the active generation. Check before touching the WaitGroup so an
	// unclaimed/retired DSO fails closed during a hot reload.
	if !s.generationOwnerActive() {
		return false
	}
	s.mu.Lock()
	if s.stopping {
		s.mu.Unlock()
		return false
	}
	s.wg.Add(1)
	s.mu.Unlock()

	// A takeover can occur between the first ownership check and admission.
	// Revalidate after Add so stop() can still drain deterministically; if the
	// generation changed, balance the WaitGroup and never launch the worker.
	if !s.generationOwnerActive() {
		s.wg.Done()
		return false
	}
	return true
}

func (s *schedulerRuntimeState) refreshLoop(ctx context.Context) {
	defer s.wg.Done()
	// Cold-start immediately, then refresh on the configured cadence.  A
	// failed quota query is non-fatal; serial mode preserves its committed
	// account while waiting for fresh observations.
	s.refreshOnce(ctx)
	s.refreshResetCredits(ctx)
	s.mu.RLock()
	interval := s.cfg.RefreshInterval
	s.mu.RUnlock()
	if interval < time.Second {
		interval = 30 * time.Second
	}
	if interval > 30*time.Second {
		interval = 30 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.refreshOnce(ctx)
			s.refreshResetCredits(ctx)
		}
	}
}

func (s *schedulerRuntimeState) recordRefreshError(err error) {
	if err == nil {
		return
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		// Reconfigure/shutdown cancels an in-flight quota probe request by design;
		// it is not an outage and should not fill the CPA error log.
		return
	}
	s.mu.Lock()
	s.lastError = err.Error()
	s.mu.Unlock()
	// Do not include response bodies, URLs with credentials, or secret paths in
	// the log.  The error is intentionally short and operationally actionable.
	slog.Warn("codex-quota-scheduler: native quota refresh unavailable", "error", err)
}

func mergePartialQuotaSnapshot(previous, current quotaSnapshot, now time.Time, staleAfter time.Duration) quotaSnapshot {
	if previous.AuthID == current.AuthID && previous.AuthIndex == current.AuthIndex &&
		previous.ResetCreditsObservedAt.After(current.RefreshedAt) && !previous.ResetCreditsObservedAt.After(now) {
		current.ResetCredits = previous.ResetCredits
		current.ResetCreditsKnown = previous.ResetCreditsKnown
		current.ResetCreditsObservedAt = previous.ResetCreditsObservedAt
	}
	if previous.AuthID == current.AuthID && previous.AuthIndex == current.AuthIndex &&
		previous.ResetCreditsApplicableObservedAt.After(current.RefreshedAt) && !previous.ResetCreditsApplicableObservedAt.After(now) {
		current.ResetCreditsApplicable = previous.ResetCreditsApplicable
		current.ResetCreditsApplicableKnown = previous.ResetCreditsApplicableKnown
		current.ResetCreditsApplicableObservedAt = previous.ResetCreditsApplicableObservedAt
	}
	if previous.FiveHourLimitObservedAt.After(current.FiveHourLimitObservedAt) {
		current.FiveHourLimitStatus = previous.FiveHourLimitStatus
		current.FiveHourLimitObservedAt = previous.FiveHourLimitObservedAt
	}
	current.Plan = mergeQuotaPlanObservation(previous, current, now, staleAfter)
	incomingSnapshotAt := current.RefreshedAt
	previous.Windows = normalizeQuotaWindowSet(previous.Windows, previous.RefreshedAt, now, staleAfter)
	current.Windows = normalizeQuotaWindowSet(current.Windows, current.RefreshedAt, now, staleAfter)
	if previous.RefreshedAt.After(current.RefreshedAt) && !now.Before(previous.RefreshedAt) {
		current.RefreshedAt = previous.RefreshedAt
	}
	if previous.HeaderObservedAt.After(current.HeaderObservedAt) {
		current.HeaderObservedAt = previous.HeaderObservedAt
	}
	present := make(map[string]int, len(current.Windows))
	for i, window := range current.Windows {
		present[normalizeWindowClass(window.Class)] = i
	}
	for _, window := range previous.Windows {
		if window.ObservedAt.IsZero() {
			window.ObservedAt = previous.RefreshedAt
		}
		age := now.Sub(window.ObservedAt)
		if window.ObservedAt.IsZero() || age < 0 || age > staleAfter {
			continue
		}
		class := normalizeWindowClass(window.Class)
		// A full native response which positively reports no 5h window replaces
		// older 5h observations. Equal/newer headers remain conservative: a
		// concurrent completion cannot be ordered against an equal timestamp.
		if class == "5h" && current.FiveHourLimitStatus == "not_reported" &&
			!current.FiveHourLimitObservedAt.IsZero() && window.ObservedAt.Before(current.FiveHourLimitObservedAt) {
			continue
		}
		if i, ok := present[class]; ok {
			incoming := current.Windows[i].ObservedAt
			if incoming.IsZero() {
				incoming = incomingSnapshotAt
			}
			// Equal timestamps occur with coarse clocks or serialized snapshots.
			// Resolve ties conservatively instead of erasing a hard limit.
			stricterTie := window.ObservedAt.Equal(incoming) && (window.UsedPercent > current.Windows[i].UsedPercent || window.LimitReached || !window.Allowed)
			if window.ObservedAt.After(incoming) || stricterTie {
				current.Windows[i] = window
			}
			continue
		}
		if !window.ResetAt.IsZero() && !now.Before(window.ResetAt) {
			continue
		}
		if window.ObservedAt.IsZero() {
			window.ObservedAt = previous.RefreshedAt
		}
		current.Windows = append(current.Windows, window)
		present[class] = len(current.Windows) - 1
	}
	current.Windows = normalizeQuotaWindowSet(current.Windows, current.RefreshedAt, now, staleAfter)
	return current
}

func windowClassFromSeconds(seconds int64) string {
	switch {
	case seconds > 0 && seconds <= 6*60*60:
		return "5h"
	case seconds > 6*60*60 && seconds <= 8*24*60*60:
		return "weekly"
	case seconds > 8*24*60*60 && seconds <= 35*24*60*60:
		return "monthly"
	default:
		return ""
	}
}

func clampPercent(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 100 {
		return 100
	}
	return v
}

func parseQuotaTime(raw json.RawMessage) time.Time {
	if len(raw) == 0 || string(raw) == "null" {
		return time.Time{}
	}
	var text string
	if json.Unmarshal(raw, &text) == nil {
		text = strings.TrimSpace(text)
		if text == "" {
			return time.Time{}
		}
		if t, err := time.Parse(time.RFC3339Nano, text); err == nil {
			return t
		}
		if n, err := strconv.ParseInt(text, 10, 64); err == nil && n > 0 {
			return time.Unix(n, 0)
		}
		return time.Time{}
	}
	var number float64
	if json.Unmarshal(raw, &number) == nil && number > 0 {
		return time.Unix(int64(number), 0)
	}
	return time.Time{}
}

// quotaWindowPatch carries only fields that were actually present and valid in
// one upstream response. Pointers are intentional: a missing field must never
// overwrite quota probe data with a zero value.
type quotaWindowPatch struct {
	Class         string
	WindowSeconds *int64
	UsedPercent   *float64
	ResetAt       *time.Time
}

func (p quotaWindowPatch) hasQuotaSignal() bool {
	return p.UsedPercent != nil || p.ResetAt != nil
}

// observeUsage is called on every Codex completion, not just 429s.  Response
// headers are merged into an existing quota probe snapshot field by field.  A
// header-only observation never advances RefreshedAt, which remains the
// authoritative quota probe freshness boundary.
func (s *schedulerRuntimeState) observeUsage(record pluginapi.UsageRecord) {
	if !record.Generate || !strings.EqualFold(strings.TrimSpace(record.Provider), providerCodex) {
		return
	}
	now := time.Now()
	s.recordQuotaDemand(record, now)
	if !record.Failed {
		s.noteContinuityUsage(record.AuthID, record.AuthIndex, now)
	}
	if !record.Failed && !record.RequestedAt.IsZero() {
		s.mu.Lock()
		s.noteFiveHourActivationLocked(s.canonicalAuthIDLocked(record.AuthID, record.AuthIndex), record.AuthIndex, record.RequestedAt)
		s.mu.Unlock()
	}
	s.observeUsageCost(record)
	s.observeBalancedUsage(record, now)
	// Provider overload is a transport health signal, not quota exhaustion.
	// Observe it even when the response has no quota headers so the next pick
	// can fail over before CPA retries the same account.
	s.observeADQProviderOutcome(record, now)
	if !record.Failed && s.markQuotaEpochNatural(record.AuthID, record.AuthIndex, now) {
		s.persistBanState()
	}
	if len(record.ResponseHeaders) == 0 {
		return
	}
	now = time.Now()
	patches := quotaWindowPatchesFromHeaders(record.ResponseHeaders, now)
	if len(patches) == 0 {
		return
	}
	authID := strings.TrimSpace(record.AuthID)
	authIndex := strings.TrimSpace(record.AuthIndex)
	if authID == "" && authIndex == "" {
		return
	}

	s.mu.Lock()
	authID = s.canonicalAuthIDLocked(authID, authIndex)
	old, ok := s.quotas[authID]
	if !ok && authIndex != "" {
		old, ok = s.quotas[authIndex]
	}
	if !ok {
		// Headers expose only a subset of all possible windows.  Creating a
		// schedulable snapshot from them alone could hide a monthly limit.
		s.mu.Unlock()
		return
	}
	previous := old
	patches = orderedQuotaHeaders(old, patches, record.RequestedAt, now, s.cfg)
	if len(patches) == 0 {
		s.mu.Unlock()
		return
	}
	merged, changed, quotaSignal := mergeQuotaWindows(old.Windows, patches, now)
	if !changed && !quotaSignal {
		s.mu.Unlock()
		return
	}
	if old.AuthID == "" {
		old.AuthID = authID
	}
	if old.AuthIndex == "" {
		old.AuthIndex = authIndex
	}
	old.Windows = merged
	authIndex = old.AuthIndex
	if quotaSignal {
		old.HeaderObservedAt = now
	}
	// quota probe's cache is the authoritative source for reset-credit counts.  The
	// response header only exposes a boolean, so never overwrite a cached count.
	if authID != "" {
		s.quotas[authID] = old
	}
	if authIndex != "" {
		s.quotas[authIndex] = old
	}
	s.observeFiveHourPhaseLocked(old, now)
	epochSweepStarted := s.beginQuotaEpochResetFromHeadersLocked(authID, previous, old, now)
	reservations := s.adqReservations
	s.mu.Unlock()
	if reservations != nil {
		reservations.ObserveQuota(authID, old, now)
	}
	if epochSweepStarted {
		s.persistBanState()
		s.requestQuotaEpochRefresh()
	}
}

func quotaWindowPatchesFromHeaders(headers http.Header, now time.Time) []quotaWindowPatch {
	var out []quotaWindowPatch
	for _, prefix := range []string{"x-codex-primary-", "x-codex-secondary-"} {
		// Primary/secondary describe positions, not window classes. OpenAI can
		// emit an unused secondary placeholder with zero duration and 0% used.
		// Inferring a class from the position would then overwrite a real quota probe
		// weekly/monthly window. Only accept a header window whose positive
		// duration maps to a class we understand.
		rawMinutes := strings.TrimSpace(headers.Get(prefix + "window-minutes"))
		minutes, err := strconv.ParseInt(rawMinutes, 10, 64)
		if err != nil || minutes <= 0 {
			continue
		}
		seconds := minutes * 60
		class := windowClassFromSeconds(seconds)
		if class == "" {
			continue
		}
		patch := quotaWindowPatch{Class: class, WindowSeconds: &seconds}
		if raw := strings.TrimSpace(headers.Get(prefix + "used-percent")); raw != "" {
			if used, err := strconv.ParseFloat(raw, 64); err == nil {
				used = clampPercent(used)
				patch.UsedPercent = &used
			}
		}
		if reset, ok := parseHeaderTimeValue(headers.Get(prefix + "reset-at")); ok {
			patch.ResetAt = &reset
		} else if raw := strings.TrimSpace(headers.Get(prefix + "reset-after-seconds")); raw != "" {
			if after, err := strconv.ParseInt(raw, 10, 64); err == nil && after > 0 {
				reset = now.Add(time.Duration(after) * time.Second)
				patch.ResetAt = &reset
			}
		}
		if patch.WindowSeconds != nil || patch.hasQuotaSignal() {
			out = append(out, patch)
		}
	}
	return out
}

func mergeQuotaWindows(existing []quotaWindow, patches []quotaWindowPatch, observedAt time.Time) ([]quotaWindow, bool, bool) {
	out := normalizeQuotaWindowSet(existing, observedAt, observedAt, 15*time.Minute)
	changed := false
	quotaSignal := false
	for _, patch := range patches {
		quotaSignal = quotaSignal || patch.hasQuotaSignal()
		index := -1
		for i := range out {
			if normalizeWindowClass(out[i].Class) == normalizeWindowClass(patch.Class) {
				index = i
				break
			}
		}
		if index < 0 {
			// Window duration by itself is metadata, not an eligibility signal.
			if !patch.hasQuotaSignal() {
				continue
			}
			window := quotaWindow{Class: patch.Class, Allowed: true, Source: quotaSourceHeader, ObservedAt: observedAt}
			if patch.WindowSeconds != nil {
				window.WindowSeconds = *patch.WindowSeconds
			}
			if patch.UsedPercent != nil {
				window.UsedPercent = *patch.UsedPercent
				window.LimitReached = window.UsedPercent >= usedPercentThreshold
			}
			if patch.ResetAt != nil {
				window.ResetAt = *patch.ResetAt
			}
			out = append(out, window)
			changed = true
			continue
		}
		window := out[index]
		windowChanged := false
		if patch.WindowSeconds != nil && window.WindowSeconds != *patch.WindowSeconds {
			window.WindowSeconds = *patch.WindowSeconds
			windowChanged = true
		}
		if patch.UsedPercent != nil {
			limitReached := *patch.UsedPercent >= usedPercentThreshold
			if window.UsedPercent != *patch.UsedPercent || window.LimitReached != limitReached {
				window.UsedPercent = *patch.UsedPercent
				window.LimitReached = limitReached
				windowChanged = true
			}
		}
		if patch.ResetAt != nil && !window.ResetAt.Equal(*patch.ResetAt) {
			window.ResetAt = *patch.ResetAt
			windowChanged = true
		}
		if patch.hasQuotaSignal() && (window.ObservedAt.IsZero() || observedAt.After(window.ObservedAt)) {
			window.ObservedAt = observedAt
			windowChanged = true
		}
		if windowChanged {
			window.Source = mergeQuotaSource(window.Source, quotaSourceHeader)
			changed = true
		}
		out[index] = window
	}
	normalized := normalizeQuotaWindowSet(out, observedAt, observedAt, 15*time.Minute)
	if len(normalized) != len(out) {
		changed = true
	}
	return normalized, changed, quotaSignal
}

func mergeQuotaSource(current, incoming quotaSource) quotaSource {
	if current == quotaSourceUnknown {
		return incoming
	}
	if incoming == quotaSourceUnknown || current == incoming {
		return current
	}
	return quotaSourceMixed
}

func quotaWindowsFromHeaders(headers http.Header, now time.Time) []quotaWindow {
	windows, _, _ := mergeQuotaWindows(nil, quotaWindowPatchesFromHeaders(headers, now), now)
	return windows
}

func parseHeaderTimeValue(raw string) (time.Time, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}, false
	}
	if n, err := strconv.ParseInt(raw, 10, 64); err == nil && n > 0 {
		return time.Unix(n, 0), true
	}
	if value, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return value, true
	}
	return time.Time{}, false
}

type schedulerChoice struct {
	candidate pluginapi.SchedulerAuthCandidate
	snapshot  quotaSnapshot
	window    quotaWindow
	rank      int
	near      bool
	unknown   bool
	priority  quotaSelectionPriority
}

func codexOnlySchedulerRequest(req pluginapi.SchedulerPickRequest) bool {
	if strings.TrimSpace(req.Provider) != "" && !strings.EqualFold(strings.TrimSpace(req.Provider), providerCodex) {
		return false
	}
	for _, provider := range req.Providers {
		if !strings.EqualFold(strings.TrimSpace(provider), providerCodex) {
			return false
		}
	}
	for _, candidate := range req.Candidates {
		if !strings.EqualFold(strings.TrimSpace(candidate.Provider), providerCodex) {
			return false
		}
	}
	return true
}

func (s *schedulerRuntimeState) schedulerPickUncapped(req pluginapi.SchedulerPickRequest) (pluginapi.SchedulerPickResponse, error) {
	if schedulerRequestGenerationDisabled(req) {
		return s.nativeReserveAlternative(req, time.Now()), nil
	}
	if len(req.Candidates) == 0 || !codexOnlySchedulerRequest(req) {
		// Codex-only isolation is a hard boundary. Mixed and third-party routes
		// always fall through to CPA without a plugin decision.
		return pluginapi.SchedulerPickResponse{Handled: false}, nil
	}
	s.mu.RLock()
	mode := normalizeSchedulerMode(s.cfg.SchedulerMode)
	probeLease := s.cfg.HalfOpenProbeTimeout
	s.mu.RUnlock()
	if probeLease <= 0 {
		probeLease = 15 * time.Minute
	}

	remaining := s.filterADQProviderCircuits(req.Candidates, time.Now())
	var lastLegacy pluginapi.SchedulerPickResponse
	var lastDynamic pluginapi.SchedulerPickResponse
	var lastCandidates []pacingCandidate
	for len(remaining) > 0 {
		now := time.Now()
		remaining = s.filterADQProviderCircuits(remaining, now)
		if len(remaining) == 0 {
			break
		}
		attempt := req
		attempt.Candidates = remaining
		legacy := pluginapi.SchedulerPickResponse{Handled: false}
		dynamic := pluginapi.SchedulerPickResponse{Handled: false}
		returned := pluginapi.SchedulerPickResponse{Handled: false}
		var candidates []pacingCandidate
		if mode == "serial" {
			returned = s.serialPick(attempt, now)
		} else if mode == "balanced" {
			returned = s.balancedPick(attempt, now)
		} else {
			var err error
			legacy, err = s.legacySchedulerPick(attempt, now)
			if err != nil {
				return pluginapi.SchedulerPickResponse{}, err
			}
			if mode != "legacy" {
				dynamic, candidates = s.pacingPick(attempt, now)
			}
			returned = legacy
			if mode == "enforce" && dynamic.Handled {
				returned = dynamic
			}
		}
		lastLegacy, lastDynamic, lastCandidates = legacy, dynamic, candidates
		if returned.Reject {
			s.recordDecisionAudit(attempt, mode, legacy, dynamic, returned, candidates, now)
			return returned, nil
		}
		if !returned.Handled {
			if class := s.allCandidatesReserveBlocked(attempt, now); class != "" {
				returned = pluginapi.SchedulerPickResponse{Handled: true, Reject: true, RejectCode: class + "_quota_reserved", RejectReason: "Available Codex credentials reached a configured quota reserve"}
			} else if s.allContinuityCandidatesBlocked(attempt, now) {
				returned = pluginapi.SchedulerPickResponse{Handled: true, Reject: true, RejectCode: "quota_recovery_wait", RejectReason: "All selected Codex credentials are waiting for quota recovery"}
			}
			s.recordDecisionAudit(attempt, mode, legacy, dynamic, returned, candidates, now)
			return returned, nil
		}
		// A provider outcome can race this pick between the pre-filter and the
		// decision. Re-check the selected auth before touching quota quarantine;
		// transient 503/522/auth circuits must fail over locally and never become
		// a 429-style ban.
		if s.adqProviderCircuitActive(returned.AuthID, "", now) {
			remaining = schedulerCandidatesWithout(remaining, returned.AuthID)
			continue
		}

		owner := s.concurrencyRequestID(schedulerHeader(req.Options, concurrencyHeader))
		allowed, probeStarted := banStore.tryStartProbeOwned(returned.AuthID, owner, now, probeLease)
		if !allowed {
			// Another concurrent pick won the half-open lease after this decision
			// was ranked. Retry with that credential removed instead of issuing a
			// second probe.
			remaining = schedulerCandidatesWithout(remaining, returned.AuthID)
			continue
		}
		if probeStarted {
			s.persistAfterBanChange()
			slog.Info("codex-quota-scheduler: half-open probe admitted", "auth_id", returned.AuthID, "lease_until", now.Add(probeLease).Format(time.RFC3339))
		}
		s.recordDecisionAudit(attempt, mode, legacy, dynamic, returned, candidates, now)
		if returned.Handled {
			for _, candidate := range candidates {
				if candidate.Candidate.ID == returned.AuthID {
					s.recordPredictedDebit(returned.AuthID, candidate.PredictedCredits)
					break
				}
			}
		}
		return returned, nil
	}

	// Every candidate became unavailable while concurrent picks were racing for
	// a half-open lease. Keep the plugin non-fatal and let CPA apply its normal
	// no-auth/retry behavior; the audit still records the collision.
	now := time.Now()
	returned := pluginapi.SchedulerPickResponse{Handled: false}
	s.recordDecisionAudit(req, mode, lastLegacy, lastDynamic, returned, lastCandidates, now)
	return returned, nil
}

// Unknown quota retains native fallback. A fully observed pool with a configured
// weekly handoff must not delegate selection back to an unaware native scheduler.
func (s *schedulerRuntimeState) allCandidatesReserveBlocked(req pluginapi.SchedulerPickRequest, now time.Time) string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if !s.cfg.Enabled || s.detached || len(req.Candidates) == 0 {
		return ""
	}
	class := ""
	for _, candidate := range req.Candidates {
		q, found := s.lookupQuotaLocked(candidate.ID, candidateAuthIndex(candidate))
		q = s.serialConservativeQuotaLocked(q, now)
		choice := inspectSerialCandidate(candidate, q, found, s.cfg, now)
		if choice.Eligible || !choice.QuotaKnown {
			return ""
		}
		if c := reservedHandoffClass(choice, s.cfg, now); c != "" && (class == "" || c == "weekly") {
			class = c
		}
	}
	return class
}

func (s *schedulerRuntimeState) allContinuityCandidatesBlocked(req pluginapi.SchedulerPickRequest, now time.Time) bool {
	if len(req.Candidates) == 0 || !codexOnlySchedulerRequest(req) || schedulerRequestGenerationDisabled(req) {
		return false
	}
	s.mu.RLock()
	enabled := s.cfg.Enabled && s.cfg.ContinuityEnabled && !s.detached
	s.mu.RUnlock()
	if !enabled {
		return false
	}
	owner := s.concurrencyRequestID(schedulerHeader(req.Options, concurrencyHeader))
	for _, candidate := range req.Candidates {
		id, index := strings.TrimSpace(candidate.ID), candidateAuthIndex(candidate)
		if id == "" {
			return false
		}
		if index == "" {
			// Regular CPA scheduler candidates omit auth_index; use only an
			// inventory-backed quota binding for this exact auth ID.
			s.mu.RLock()
			q, ok := s.lookupQuotaLocked(id, "")
			if ok && q.AuthID == id && q.AuthIndex != "" && s.identities[q.AuthIndex] == id {
				index = q.AuthIndex
			}
			s.mu.RUnlock()
		}
		if s.recovery.blockedForPick(id, index, owner, now) {
			continue
		}
		entry, banned := banStore.lookup(id)
		if banned && banEntryDisposition(entry, now) != banDispositionProbeReady && (owner == "" || entry.ProbeOwner != owner) {
			continue
		}
		return false
	}
	return true
}

func schedulerRequestGenerationDisabled(req pluginapi.SchedulerPickRequest) bool {
	for key, value := range req.Options.Metadata {
		if !strings.EqualFold(strings.TrimSpace(key), "generate") {
			continue
		}
		generate, ok := value.(bool)
		return ok && !generate
	}
	return false
}

func schedulerOptionHeader(headers map[string][]string, key string) string {
	for candidateKey, values := range headers {
		if !strings.EqualFold(strings.TrimSpace(candidateKey), key) {
			continue
		}
		for _, value := range values {
			if value = strings.TrimSpace(value); value != "" {
				return value
			}
		}
	}
	return ""
}

func schedulerCandidatesWithout(candidates []pluginapi.SchedulerAuthCandidate, authID string) []pluginapi.SchedulerAuthCandidate {
	authID = strings.TrimSpace(authID)
	out := make([]pluginapi.SchedulerAuthCandidate, 0, len(candidates))
	for _, candidate := range candidates {
		if strings.TrimSpace(candidate.ID) == authID {
			continue
		}
		out = append(out, candidate)
	}
	return out
}

func (s *schedulerRuntimeState) legacySchedulerPick(req pluginapi.SchedulerPickRequest, now time.Time) (pluginapi.SchedulerPickResponse, error) {
	s.mu.RLock()
	cfg := s.cfg
	s.mu.RUnlock()
	if len(req.Candidates) == 0 {
		return pluginapi.SchedulerPickResponse{Handled: false}, nil
	}
	known := make([]schedulerChoice, 0, len(req.Candidates))
	unknown := make([]pluginapi.SchedulerAuthCandidate, 0)
	for _, candidate := range req.Candidates {
		if !banStore.schedulable(candidate.ID, now) {
			continue
		}
		snapshot, found := s.lookupQuota(candidate.ID)
		if !found || !quotaSchedulingUsable(snapshot, now, cfg) {
			unknown = append(unknown, candidate)
			continue
		}
		evaluation := s.evaluateQuotaSnapshot(snapshot, now)
		if !evaluation.Known {
			unknown = append(unknown, candidate)
			continue
		}
		if !evaluation.Eligible {
			// One exhausted active window excludes the whole credential.
			continue
		}
		window := evaluation.Bottleneck
		priorityChoice := inspectSerialCandidate(candidate, snapshot, true, cfg, now)
		priorityChoice.Eligible = true // Legacy retains its own soft-limit policy.
		known = append(known, schedulerChoice{
			candidate: candidate,
			snapshot:  snapshot,
			window:    window,
			rank:      s.windowRank(window.Class),
			near:      window.UsedPercent >= s.softLimit(),
			priority:  quotaPriorityFor(priorityChoice, cfg, now),
		})
	}
	if len(known) == 0 {
		if len(unknown) == 0 {
			return pluginapi.SchedulerPickResponse{Handled: false}, nil
		}
		// Do not manufacture a quota decision when no fresh quota probe data exists.
		// Preserve CPA's native fill-first/session-affinity behavior.
		if len(unknown) == len(req.Candidates) {
			return pluginapi.SchedulerPickResponse{Handled: false}, nil
		}
		// Some accounts were known but exhausted.  An unknown account is safer
		// than sending traffic to a credential we know is full.
		chosen := unknown[s.nextPick(len(unknown))]
		return pluginapi.SchedulerPickResponse{AuthID: chosen.ID, Handled: true}, nil
	}

	sort.SliceStable(known, func(i, j int) bool {
		return s.choiceLess(known[i], known[j])
	})
	// Rotate exact-score ties so two healthy accounts do not collapse onto one
	// credential while preserving the explicit window/credit ordering.
	best := known[0]
	tieCount := 1
	for tieCount < len(known) && s.choiceEquivalent(best, known[tieCount]) {
		tieCount++
	}
	if tieCount > 1 {
		best = known[s.nextPick(tieCount)]
	}
	return pluginapi.SchedulerPickResponse{AuthID: best.candidate.ID, Handled: true}, nil
}

func (s *schedulerRuntimeState) authIDForIndex(authIndex string) string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return strings.TrimSpace(s.identities[strings.TrimSpace(authIndex)])
}

func (s *schedulerRuntimeState) lookupQuotaLocked(authID, authIndex string) (quotaSnapshot, bool) {
	authID = strings.TrimSpace(authID)
	authIndex = strings.TrimSpace(authIndex)
	if authID != "" {
		if snapshot, ok := s.quotas[authID]; ok {
			return snapshot, true
		}
	}
	if authIndex != "" {
		if snapshot, ok := s.quotas[authIndex]; ok {
			return snapshot, true
		}
	}
	canonical := s.canonicalAuthIDLocked(authID, authIndex)
	if canonical != "" && canonical != authID && canonical != authIndex {
		if snapshot, ok := s.quotas[canonical]; ok {
			return snapshot, true
		}
	}
	for _, snapshot := range s.quotas {
		if authID != "" && strings.TrimSpace(snapshot.AuthID) == authID {
			return snapshot, true
		}
		if authIndex != "" && strings.TrimSpace(snapshot.AuthIndex) == authIndex {
			return snapshot, true
		}
	}
	return quotaSnapshot{}, false
}

func (s *schedulerRuntimeState) lookupQuota(authID string) (quotaSnapshot, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.lookupQuotaLocked(authID, "")
}

func quotaSnapshotFresh(snapshot quotaSnapshot, now time.Time, staleAfter time.Duration) bool {
	age := now.Sub(snapshot.RefreshedAt)
	if snapshot.RefreshedAt.IsZero() || age < 0 || age > staleAfter {
		return false
	}
	for _, window := range snapshot.Windows {
		if !window.ResetAt.IsZero() && !now.Before(window.ResetAt) {
			continue
		}
		observedAt := window.ObservedAt
		if observedAt.IsZero() {
			observedAt = snapshot.RefreshedAt
		}
		windowAge := now.Sub(observedAt)
		if observedAt.IsZero() || windowAge < 0 || windowAge > staleAfter {
			return false
		}
	}
	return true
}

func (s *schedulerRuntimeState) snapshotFresh(snapshot quotaSnapshot, now time.Time) bool {
	s.mu.RLock()
	cfg := s.cfg
	s.mu.RUnlock()
	return quotaSchedulingUsable(snapshot, now, cfg)
}

func (s *schedulerRuntimeState) softLimit() float64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.cfg.SoftLimitPercent <= 0 {
		return 98
	}
	return s.cfg.SoftLimitPercent
}

func (s *schedulerRuntimeState) windowRank(class string) int {
	s.mu.RLock()
	order := append([]string(nil), s.cfg.WindowOrder...)
	s.mu.RUnlock()
	for i, item := range order {
		if item == class {
			return i
		}
	}
	return len(order) + 10
}

type quotaEvaluation struct {
	Known         bool
	Eligible      bool
	Bottleneck    quotaWindow
	ActiveWindows int
	Reason        string
}

func (s *schedulerRuntimeState) evaluateQuotaSnapshot(snapshot quotaSnapshot, now time.Time) quotaEvaluation {
	s.mu.RLock()
	order := append([]string(nil), s.cfg.WindowOrder...)
	s.mu.RUnlock()
	return quotaEvaluationWithOrder(snapshot, now, order)
}

func (s *schedulerRuntimeState) windowMoreRestrictive(a, b quotaWindow) bool {
	s.mu.RLock()
	order := append([]string(nil), s.cfg.WindowOrder...)
	s.mu.RUnlock()
	return windowMoreRestrictiveWithOrder(a, b, order)
}

func (s *schedulerRuntimeState) bestWindow(snapshot quotaSnapshot, now time.Time) (quotaWindow, bool) {
	evaluation := s.evaluateQuotaSnapshot(snapshot, now)
	return evaluation.Bottleneck, evaluation.Known && evaluation.Eligible
}

func (s *schedulerRuntimeState) choiceLess(a, b schedulerChoice) bool {
	if priority := compareQuotaPriority(a.priority, b.priority); priority != 0 {
		return priority < 0
	}
	if a.rank != b.rank {
		return a.rank < b.rank
	}
	s.mu.RLock()
	preferCredits := s.cfg.PreferResetCredits
	s.mu.RUnlock()
	if preferCredits && a.near && b.near && a.snapshot.ResetCredits != b.snapshot.ResetCredits {
		return a.snapshot.ResetCredits > b.snapshot.ResetCredits
	}
	if a.near != b.near {
		return !a.near
	}
	if a.window.UsedPercent != b.window.UsedPercent {
		return a.window.UsedPercent < b.window.UsedPercent
	}
	if !a.window.ResetAt.Equal(b.window.ResetAt) {
		if a.window.ResetAt.IsZero() {
			return false
		}
		if b.window.ResetAt.IsZero() {
			return true
		}
		return a.window.ResetAt.Before(b.window.ResetAt)
	}
	if a.candidate.Priority != b.candidate.Priority {
		return a.candidate.Priority > b.candidate.Priority
	}
	return a.candidate.ID < b.candidate.ID
}

func (s *schedulerRuntimeState) choiceEquivalent(a, b schedulerChoice) bool {
	s.mu.RLock()
	preferCredits := s.cfg.PreferResetCredits
	s.mu.RUnlock()
	creditsEquivalent := !preferCredits || !(a.near && b.near) || a.snapshot.ResetCredits == b.snapshot.ResetCredits
	return compareQuotaPriority(a.priority, b.priority) == 0 && a.rank == b.rank && a.near == b.near &&
		creditsEquivalent &&
		a.window.UsedPercent == b.window.UsedPercent &&
		a.candidate.Priority == b.candidate.Priority
}

func (s *schedulerRuntimeState) nextPick(n int) int {
	if n <= 1 {
		return 0
	}
	s.mu.Lock()
	value := s.pickCounter
	s.pickCounter++
	s.mu.Unlock()
	return int(value % uint64(n))
}

type persistedBanState struct {
	ResetCredits           map[string]resetCreditState       `json:"reset_credits,omitempty"`
	HostMarker             string                            `json:"host_marker,omitempty"`
	Recovery               map[string]recoveryEntry          `json:"recovery_guard,omitempty"`
	AuthExpiry             map[string]authExpiryState        `json:"auth_expiry,omitempty"`
	BalancedSessions       map[string]balancedSessionBinding `json:"balanced_sessions,omitempty"`
	QuotaPolls             map[string]quotaPollState         `json:"quota_polls,omitempty"`
	Quotas                 map[string]quotaSnapshot          `json:"quota_cache,omitempty"`
	Version                int                               `json:"version"`
	Bans                   map[string]banEntry               `json:"bans"`
	Warmups                map[string]warmupEntry            `json:"warmups,omitempty"`
	WarmupHistory          []warmupEntry                     `json:"warmup_history,omitempty"`
	WarmupAttempts         []warmupAttempt                   `json:"warmup_attempts,omitempty"`
	BanResetConfirmations  map[string]banResetConfirmation   `json:"ban_reset_confirmations,omitempty"`
	SerialActiveAuthID     string                            `json:"serial_active_auth_id,omitempty"`
	SerialSelectionSource  string                            `json:"serial_selection_source,omitempty"`
	SerialSelectedAt       time.Time                         `json:"serial_selected_at,omitempty"`
	SerialSwitches         uint64                            `json:"serial_switches,omitempty"`
	SerialFallbacks        uint64                            `json:"serial_provisional_fallbacks,omitempty"`
	SerialLastSwitchAt     time.Time                         `json:"serial_last_switch_at,omitempty"`
	SerialLastSwitchReason string                            `json:"serial_last_switch_reason,omitempty"`
	SerialOverdraft        map[string]serialOverdraftBinding `json:"serial_overdraft,omitempty"`
	SerialLastSelected     map[string]time.Time              `json:"serial_last_selected,omitempty"`
	SerialFiveHourCycle    map[string]time.Time              `json:"serial_five_hour_cycle,omitempty"`
	FiveHourPhases         map[string]fiveHourPhaseState     `json:"five_hour_phases,omitempty"`
	QuotaEpoch             quotaEpochState                   `json:"quota_epoch,omitempty"`
	SavedAt                time.Time                         `json:"saved_at"`
}

func loadBanState(path string) {
	schedulerRuntime.loadBanState(path)
}

func (s *schedulerRuntimeState) loadBanState(path string) {
	s.loadBanStateWithConfirmationMode(path, false)
}

// loadBanStateAfterGenerationClaim is called after the durable generation
// fence has moved but before the incoming runtime marks itself claimed in
// memory. Bans and warmup outcomes keep merge semantics so usage delivered to
// the incoming CPA capability is not lost. Reset confirmations are different:
// deletion is meaningful evidence that an intervening snapshot invalidated the
// first proof, so the just-fenced on-disk set is authoritative.
func (s *schedulerRuntimeState) loadBanStateAfterGenerationClaim(path string) {
	s.loadBanStateWithConfirmationMode(path, true)
}

func (s *schedulerRuntimeState) loadBanStateWithConfirmationMode(path string, replaceConfirmations bool) {
	path = strings.TrimSpace(path)
	if path == "" {
		if replaceConfirmations {
			s.replaceBanResetConfirmations(nil)
		}
		return
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		if !os.IsNotExist(err) {
			slog.Warn("codex-quota-scheduler: could not read persisted ban state", "error", err)
		}
		if replaceConfirmations {
			s.replaceBanResetConfirmations(nil)
		}
		return
	}
	var state persistedBanState
	if err := json.Unmarshal(raw, &state); err != nil {
		slog.Warn("codex-quota-scheduler: ignoring invalid persisted ban state", "error", err)
		if replaceConfirmations {
			s.replaceBanResetConfirmations(nil)
		}
		return
	}
	s.mu.RLock()
	recoveryCfg := s.cfg
	s.mu.RUnlock()
	hostMarker := currentRecoveryHostMarker()
	hostChanged := hostMarker != "" && state.HostMarker != "" && hostMarker != state.HostMarker
	if hostChanged {
		now := time.Now()
		for id, entry := range state.Recovery {
			if entry.Dispatched {
				entry.Failures++
				until := now.Add(recoveryRetryDelay(entry.Failures, recoveryCfg.HalfOpenRetryAfter, recoveryCfg.MaxBan))
				if until.After(entry.RetryAt) {
					entry.RetryAt = until
				}
				entry.ObservedAt = now
			}
			entry.Owner, entry.ReservedAt, entry.Dispatched, entry.Ready = "", time.Time{}, false, false
			state.Recovery[id] = entry
		}
		for id, entry := range state.Bans {
			if entry.Phase == banPhaseHalfOpen && entry.ProbeOwner != "" {
				entry.Phase, entry.ProbeOwner, entry.ProbeDispatched = banPhaseCooldown, "", false
				entry.ProbeStartedAt, entry.ProbeLeaseUntil = time.Time{}, time.Time{}
				entry.ProbeFailures++
				until := now.Add(recoveryRetryDelay(entry.ProbeFailures, recoveryCfg.HalfOpenRetryAfter, recoveryCfg.MaxBan))
				if until.After(entry.ResetAt) {
					entry.ResetAt = until
				}
				state.Bans[id] = entry
			}
		}
	}
	s.recovery.restore(state.Recovery)
	for _, q := range state.Quotas {
		s.recovery.observe(q, time.Now(), s.cfg.StaleAfter)
	}
	for authID, entry := range state.Bans {
		if strings.TrimSpace(authID) == "" || entry.ResetAt.IsZero() {
			continue
		}
		banStore.set(authID, entry)
	}
	s.warmupMu.Lock()
	if s.warmups == nil {
		s.warmups = make(map[string]warmupEntry)
	}
	for key, entry := range state.Warmups {
		if strings.TrimSpace(key) == "" || strings.TrimSpace(entry.AuthID) == "" || entry.AttemptedAt.IsZero() {
			continue
		}
		s.warmups[key] = entry
	}
	s.warmupHistory = nil
	for _, entry := range state.WarmupHistory {
		s.rememberWarmupLocked(entry, true, time.Now())
	}
	if len(s.warmupHistory) == 0 {
		for _, entry := range state.Warmups {
			s.rememberWarmupLocked(entry, true, time.Now())
		}
	}
	s.mergeWarmupAttemptsLocked(state.WarmupAttempts, time.Now())
	s.warmupMu.Unlock()
	validConfirmations := make(map[string]banResetConfirmation, len(state.BanResetConfirmations))
	for authID, confirmation := range state.BanResetConfirmations {
		if strings.TrimSpace(authID) == "" || confirmation.Confirmations < 1 || confirmation.LastSnapshotAt.IsZero() {
			continue
		}
		validConfirmations[authID] = confirmation
	}
	s.banResetMu.Lock()
	if replaceConfirmations || s.banResetConfirmations == nil {
		s.banResetConfirmations = make(map[string]banResetConfirmation, len(validConfirmations))
	}
	for authID, confirmation := range validConfirmations {
		s.banResetConfirmations[authID] = confirmation
	}
	s.banResetMu.Unlock()
	s.mu.Lock()
	if s.resetCredits == nil {
		s.resetCredits = make(map[string]resetCreditState)
	}
	for id, credit := range state.ResetCredits {
		if replaceConfirmations && s.identities[credit.AuthIndex] != id {
			continue
		}
		if credit.ObservedAt.After(s.resetCredits[id].ObservedAt) {
			s.resetCredits[id] = credit
		}
	}
	if s.quotaPolls == nil {
		s.quotaPolls = make(map[string]quotaPollState)
	}
	for id, poll := range state.QuotaPolls {
		if replaceConfirmations && s.identities[poll.AuthIndex] != id {
			continue
		}
		if poll.AttemptedAt.After(s.quotaPolls[id].AttemptedAt) {
			s.quotaPolls[id] = poll
		}
	}
	if s.quotas == nil {
		s.quotas = make(map[string]quotaSnapshot)
	}
	for id, q := range state.Quotas {
		if replaceConfirmations && s.identities[q.AuthIndex] != q.AuthID {
			continue
		}
		if strings.TrimSpace(q.AuthID) == "" || q.RefreshedAt.IsZero() {
			continue
		}
		if old, ok := s.quotas[id]; !ok {
			s.quotas[id] = q
		} else {
			s.quotas[id] = mergePartialQuotaSnapshot(q, old, time.Now(), s.cfg.StaleAfter)
		}
	}
	if restored := normalizeQuotaEpochState(state.QuotaEpoch); restored.Sequence >= s.quotaEpoch.Sequence {
		s.quotaEpoch = restored
	}
	s.authExpiry = cloneAuthExpiryStates(state.AuthExpiry)
	s.restoreBalancedSessionsLocked(state.BalancedSessions, time.Now())
	s.restoreFiveHourPhasesLocked(state.FiveHourPhases, state.Warmups, state.SerialFiveHourCycle, time.Now())
	s.serialActiveAuthID = strings.TrimSpace(state.SerialActiveAuthID)
	s.quotaRunway = quotaRunwayTracker{}
	s.quotaNative = make(map[string]quotaSnapshot)
	s.serialWeeklyRebalance = serialWeeklyRebalanceState{}
	s.serialSelectionSource = normalizeSerialSelectionSource(state.SerialSelectionSource)
	if s.serialActiveAuthID == "" {
		s.serialSelectionSource = "auto"
	}
	s.serialOverdraft = make(map[string]serialOverdraftBinding, len(state.SerialOverdraft))
	if state.SerialOverdraft != nil {
		now := time.Now()
		for session, binding := range state.SerialOverdraft {
			if strings.TrimSpace(session) == "" || strings.TrimSpace(binding.AuthID) == "" {
				continue
			}
			if now.Sub(binding.LastUsedAt) > serialOverdraftTTL {
				continue
			}
			s.serialOverdraft[session] = binding
		}
	}
	s.serialSelectedAt = state.SerialSelectedAt
	s.serialSwitches = state.SerialSwitches
	s.serialFallbacks = state.SerialFallbacks
	s.serialLastSwitchAt = state.SerialLastSwitchAt
	s.serialLastSwitchReason = strings.TrimSpace(state.SerialLastSwitchReason)
	if state.SerialLastSelected != nil {
		s.serialLastSelected = make(map[string]time.Time, len(state.SerialLastSelected))
		for authID, selectedAt := range state.SerialLastSelected {
			if strings.TrimSpace(authID) == "" || selectedAt.IsZero() {
				continue
			}
			s.serialLastSelected[strings.TrimSpace(authID)] = selectedAt
		}
	} else if s.serialLastSelected == nil {
		s.serialLastSelected = make(map[string]time.Time)
	}
	if state.SerialFiveHourCycle != nil {
		s.serialFiveHourCycle = make(map[string]time.Time, len(state.SerialFiveHourCycle))
		for authID, resetAt := range state.SerialFiveHourCycle {
			if strings.TrimSpace(authID) == "" || resetAt.IsZero() {
				continue
			}
			s.serialFiveHourCycle[strings.TrimSpace(authID)] = resetAt
		}
	} else if s.serialFiveHourCycle == nil {
		s.serialFiveHourCycle = make(map[string]time.Time)
	}
	s.mu.Unlock()
}

func (s *schedulerRuntimeState) replaceBanResetConfirmations(confirmations map[string]banResetConfirmation) {
	s.banResetMu.Lock()
	s.banResetConfirmations = make(map[string]banResetConfirmation, len(confirmations))
	for authID, confirmation := range confirmations {
		s.banResetConfirmations[authID] = confirmation
	}
	s.banResetMu.Unlock()
}

func (s *schedulerRuntimeState) persistBanState() bool {
	if !s.generationOwnerActive() {
		return false
	}
	// Serialize snapshot-and-rename, not only the rename. Otherwise an older
	// concurrent snapshot could land after a newer one and lose quarantine
	// state on the next process restart.
	s.persistMu.Lock()
	defer s.persistMu.Unlock()
	if !s.generationOwnerActive() {
		return false
	}

	s.mu.RLock()
	now := time.Now()
	authExpiry := cloneAuthExpiryStates(s.authExpiry)
	resetCredits := cloneResetCreditStates(s.resetCredits)
	polls := make(map[string]quotaPollState, len(s.quotaPolls))
	for id, poll := range s.quotaPolls {
		polls[id] = poll
	}
	quotas := make(map[string]quotaSnapshot, len(s.quotas))
	for id, q := range s.quotas {
		quotas[id] = q
	}
	path := strings.TrimSpace(s.cfg.StatePath)
	balancedSessions := s.snapshotBalancedSessionsLocked(time.Now())
	fiveHourPhases := cloneFiveHourPhases(s.fiveHourPhases)
	serialActiveAuthID := strings.TrimSpace(s.serialActiveAuthID)
	serialSelectionSource := normalizeSerialSelectionSource(s.serialSelectionSource)
	serialSelectedAt := s.serialSelectedAt
	serialSwitches := s.serialSwitches
	serialFallbacks := s.serialFallbacks
	serialLastSwitchAt := s.serialLastSwitchAt
	serialLastSwitchReason := strings.TrimSpace(s.serialLastSwitchReason)
	serialLastSelected := make(map[string]time.Time, len(s.serialLastSelected))
	for authID, selectedAt := range s.serialLastSelected {
		if strings.TrimSpace(authID) == "" || selectedAt.IsZero() {
			continue
		}
		serialLastSelected[strings.TrimSpace(authID)] = selectedAt
	}
	serialFiveHourCycle := make(map[string]time.Time, len(s.serialFiveHourCycle))
	for authID, resetAt := range s.serialFiveHourCycle {
		if strings.TrimSpace(authID) == "" || resetAt.IsZero() {
			continue
		}
		serialFiveHourCycle[strings.TrimSpace(authID)] = resetAt
	}
	serialOverdraft := make(map[string]serialOverdraftBinding, len(s.serialOverdraft))
	for session, binding := range s.serialOverdraft {
		if strings.TrimSpace(session) == "" || strings.TrimSpace(binding.AuthID) == "" {
			continue
		}
		if now.Sub(binding.LastUsedAt) > serialOverdraftTTL {
			continue
		}
		serialOverdraft[session] = binding
	}
	quotaEpoch := cloneQuotaEpochState(s.quotaEpoch)
	s.mu.RUnlock()
	if path == "" {
		return false
	}
	s.warmupMu.Lock()
	warmups := make(map[string]warmupEntry, len(s.warmups))
	for key, entry := range s.warmups {
		warmups[key] = entry
	}
	s.mergeWarmupAttemptsLocked(nil, time.Now())
	warmupAttempts := append([]warmupAttempt(nil), s.warmupAttempts...)
	warmupHistory := append([]warmupEntry(nil), s.warmupHistory...)
	s.warmupMu.Unlock()
	s.banResetMu.Lock()
	confirmations := make(map[string]banResetConfirmation, len(s.banResetConfirmations))
	for authID, confirmation := range s.banResetConfirmations {
		confirmations[authID] = confirmation
	}
	s.banResetMu.Unlock()
	state := persistedBanState{
		ResetCredits: resetCredits,
		HostMarker:   currentRecoveryHostMarker(),
		Recovery:     s.recovery.snapshot(),
		QuotaPolls:   polls, Quotas: quotas, BalancedSessions: balancedSessions, AuthExpiry: authExpiry,
		Version:                8,
		FiveHourPhases:         fiveHourPhases,
		Bans:                   banStore.snapshot(),
		Warmups:                warmups,
		WarmupHistory:          warmupHistory,
		WarmupAttempts:         warmupAttempts,
		BanResetConfirmations:  confirmations,
		SerialActiveAuthID:     serialActiveAuthID,
		SerialSelectionSource:  serialSelectionSource,
		SerialSelectedAt:       serialSelectedAt,
		SerialSwitches:         serialSwitches,
		SerialFallbacks:        serialFallbacks,
		SerialLastSwitchAt:     serialLastSwitchAt,
		SerialLastSwitchReason: serialLastSwitchReason,
		SerialOverdraft:        serialOverdraft,
		SerialLastSelected:     serialLastSelected,
		SerialFiveHourCycle:    serialFiveHourCycle,
		QuotaEpoch:             quotaEpoch,
		SavedAt:                time.Now(),
	}
	raw, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return false
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		slog.Warn("codex-quota-scheduler: could not create ban state directory", "error", err)
		return false
	}
	tmp, err := os.CreateTemp(dir, ".state-*.tmp")
	if err != nil {
		slog.Warn("codex-quota-scheduler: could not create ban state temp file", "error", err)
		return false
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	_ = tmp.Chmod(0600)
	if err := writeFileAll(tmp, raw); err != nil {
		_ = tmp.Close()
		return false
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return false
	}
	if err := tmp.Close(); err != nil {
		return false
	}
	// Verify and rename under the same generation-file OS lock used by claim.
	// A new owner therefore cannot interleave between the fence check and the
	// shared-state commit.
	committed, err := s.withGenerationOwnerCommit(func() error {
		return os.Rename(tmpName, path)
	})
	if err != nil {
		slog.Warn("codex-quota-scheduler: could not persist ban state", "error", err)
		return false
	}
	if !committed {
		return false
	}
	return true
}

type runtimeADQProviderCircuitStatus struct {
	State      adqProviderState `json:"state"`
	Failures   int              `json:"failures"`
	LastStatus int              `json:"last_status,omitempty"`
	LastAt     string           `json:"last_at,omitempty"`
	RetryAt    string           `json:"retry_at,omitempty"`
	Active     bool             `json:"active"`
}

type runtimeADQAccountStatus struct {
	fiveCapacity float64 // before any ADQ width approximation
	adqAccountMetrics
	AbsoluteCapacityKnown bool `json:"absolute_capacity_known"`
}

type runtimeADQStatus struct {
	Enabled               bool                                       `json:"enabled"`
	UsingFallback         bool                                       `json:"using_fallback"`
	FallbackReason        string                                     `json:"fallback_reason,omitempty"`
	Decisions             uint64                                     `json:"decisions"`
	ReservationCollisions uint64                                     `json:"reservation_collisions"`
	ReservationsActive    int                                        `json:"reservations_active"`
	ReservationsSettling  int                                        `json:"reservations_settling"`
	SettlingFiveHour      float64                                    `json:"settling_5h"`
	SettlingWeekly        float64                                    `json:"settling_weekly"`
	CalibratedAccounts    int                                        `json:"calibrated_accounts"`
	EstimatedAccounts     int                                        `json:"estimated_accounts"`
	AccountsTotal         int                                        `json:"accounts_total"`
	Pool                  adqPoolMetrics                             `json:"pool"`
	LastDecisionAuthID    string                                     `json:"last_decision_auth_id,omitempty"`
	LastDecisionReason    string                                     `json:"last_decision_reason,omitempty"`
	ProviderCircuits      map[string]runtimeADQProviderCircuitStatus `json:"provider_circuits,omitempty"`
}

type runtimeStatus struct {
	Concurrency                   accountConcurrencyStatus         `json:"concurrency"`
	Continuity                    runtimeContinuityStatus          `json:"continuity"`
	QuotaProbeOnDemand            bool                             `json:"quota_probe_on_demand"`
	AuthExpiryAutoRepair          bool                             `json:"auth_expiry_auto_repair"`
	BalancedStickyBindings        int                              `json:"balanced_sticky_bindings"`
	BalancedSessionHits           uint64                           `json:"balanced_session_hits"`
	BalancedSessionSwitches       uint64                           `json:"balanced_session_switches"`
	BalancedWeeklyDeferrals       uint64                           `json:"balanced_weekly_handoff_deferrals"`
	BalancedWeeklyColdMigrations  uint64                           `json:"balanced_weekly_cold_migrations"`
	BalancedUnkeyedRequests       uint64                           `json:"balanced_unkeyed_requests"`
	StickySeconds                 int                              `json:"sticky_seconds"`
	BalancedAccounts              map[string]balancedAccountStatus `json:"balanced_accounts,omitempty"`
	QuotaPolls                    map[string]quotaPollState        `json:"quota_polls,omitempty"`
	Enabled                       bool                             `json:"enabled"`
	SchedulerMode                 string                           `json:"scheduler_mode"`
	SerialSwitchPercent           float64                          `json:"serial_switch_percent"`
	SerialHandoffMode             string                           `json:"serial_handoff_mode"`
	Serial5hHandoffMode           string                           `json:"serial_5h_handoff_mode"`
	Serial5hSwitchPercent         float64                          `json:"serial_5h_switch_percent"`
	Reserve5hPercent              float64                          `json:"reserve_5h_percent"`
	DrainWindowHours              float64                          `json:"drain_window_hours"`
	WarmupModel                   string                           `json:"warmup_model"`
	SerialSelectionSource         string                           `json:"serial_selection_source"`
	SerialManualSelection         bool                             `json:"serial_manual_selection"`
	SerialManualActiveAuthID      string                           `json:"serial_manual_active_auth_id,omitempty"`
	SerialActiveAuthID            string                           `json:"serial_active_auth_id,omitempty"`
	SerialSelectedAt              string                           `json:"serial_selected_at,omitempty"`
	SerialSwitches                uint64                           `json:"serial_switches"`
	SerialFallbacks               uint64                           `json:"serial_provisional_fallbacks"`
	SerialFallbackAuth            string                           `json:"serial_provisional_auth_id,omitempty"`
	SerialMissingSince            string                           `json:"serial_candidate_missing_since,omitempty"`
	SerialMissingCount            int                              `json:"serial_candidate_missing_confirmations,omitempty"`
	SerialLastSwitchAt            string                           `json:"serial_last_switch_at,omitempty"`
	SerialSwitchReason            string                           `json:"serial_last_switch_reason,omitempty"`
	SerialOverdraftSessions       int                              `json:"serial_overdraft_sessions"`
	SerialWeeklyRebalancePercent  float64                          `json:"serial_weekly_rebalance_percent"`
	SerialWeeklyRebalanceMinHold  string                           `json:"serial_weekly_rebalance_min_hold"`
	SerialWeeklyRebalanceRequired int                              `json:"serial_weekly_rebalance_required_confirmations"`
	SerialWeeklyRebalance         serialWeeklyRebalanceState       `json:"serial_weekly_rebalance"`
	SerialAllocationPolicy        string                           `json:"serial_allocation_policy"`
	BalancedPriorityPolicy        string                           `json:"balanced_priority_policy"`
	CollectiveResetWindow         string                           `json:"collective_reset_window,omitempty"`
	WeeklyCatchupWindow           string                           `json:"weekly_catchup_window"`
	WeeklyOnlyPriorityWindow      string                           `json:"weekly_only_priority_window"`
	WeeklyOnlyCatchupSharePercent float64                          `json:"weekly_only_catchup_share_percent"`
	SerialBudgetRebalancePercent  float64                          `json:"serial_budget_rebalance_percent"`
	SerialSoftContinuation        bool                             `json:"serial_soft_continuation"`
	QuotaDefaultPlan              string                           `json:"quota_default_plan"`
	PoolWeekly                    runtimePoolWeeklyStatus          `json:"pool_weekly"`
	PoolFiveHour                  runtimePoolFiveHourStatus        `json:"pool_5h"`
	ConfigGeneration              uint64                           `json:"config_generation"`
	RuntimeGeneration             uint64                           `json:"runtime_generation"`
	GenerationManaged             bool                             `json:"generation_managed"`
	GenerationClaimed             bool                             `json:"generation_claimed"`
	GenerationActive              bool                             `json:"generation_active"`
	GenerationReleased            bool                             `json:"generation_released"`
	GenerationSuperseded          bool                             `json:"generation_superseded"`
	GenerationObserved            uint64                           `json:"generation_observed"`
	GenerationOwner               string                           `json:"generation_owner,omitempty"`
	GenerationClaimedAt           string                           `json:"generation_claimed_at,omitempty"`
	GenerationReason              string                           `json:"generation_supersede_reason,omitempty"`
	CPAManagementMode             string                           `json:"cpa_management_mode"`
	CPAInventoryDiagnostic        *cpaInventoryDiagnostic          `json:"cpa_inventory_diagnostic,omitempty"`
	CPAConfigured                 bool                             `json:"cpa_configured"`
	WarmupEnabled                 bool                             `json:"warmup_enabled"`
	WarmupAccounts                map[string]warmupTrafficStatus   `json:"warmup_accounts"`
	WarmupTraffic                 warmupTrafficStatus              `json:"warmup_traffic"`
	WarmupExecutionMode           string                           `json:"warmup_execution_mode"`
	WarmupCandidates              int                              `json:"warmup_candidates"`
	WarmupSkippedBanned           int                              `json:"warmup_skipped_banned"`
	WarmupSkippedStale            int                              `json:"warmup_skipped_stale"`
	WarmupSkippedIneligible       int                              `json:"warmup_skipped_ineligible"`
	WarmupSkippedNotNeeded        int                              `json:"warmup_skipped_not_unstarted"`
	WarmupAuthSource              string                           `json:"warmup_auth_source,omitempty"`
	WarmupAuthCheckedAt           string                           `json:"warmup_auth_checked_at,omitempty"`
	WarmupAuthFilesSeen           int                              `json:"warmup_auth_files_seen"`
	WarmupAuthEligible            int                              `json:"warmup_auth_eligible"`
	WarmupAuthRejected            map[string]int                   `json:"warmup_auth_rejected,omitempty"`
	WarmupAuthLastError           string                           `json:"warmup_auth_last_error,omitempty"`
	QuotaRefreshTargets           int                              `json:"quota_refresh_targets"`
	QuotaRefreshRequests          uint64                           `json:"quota_refresh_requests"`
	QuotaRefreshRequestedAt       string                           `json:"quota_refresh_requested_at,omitempty"`
	QuotaRefreshError             string                           `json:"quota_refresh_error,omitempty"`
	BanResetPending               int                              `json:"ban_reset_pending_confirmations"`
	BanResetEvents                uint64                           `json:"ban_reset_confirmation_events"`
	BanExternalClears             uint64                           `json:"ban_external_reset_clears"`
	LastBanClearReason            string                           `json:"last_ban_clear_reason,omitempty"`
	LastBanClearAt                string                           `json:"last_ban_clear_at,omitempty"`
	Refreshes                     int                              `json:"refreshes"`
	LastRefresh                   string                           `json:"last_refresh,omitempty"`
	LastError                     string                           `json:"last_error,omitempty"`
	FreshSnapshots                int                              `json:"fresh_snapshots"`
	WindowOrder                   []string                         `json:"window_order"`
	PricingModels                 int                              `json:"pricing_models"`
	CostProfiles                  []runtimeCostProfile             `json:"cost_profiles"`
	Pacing                        []runtimePacingStatus            `json:"pacing,omitempty"`
	ADQ                           runtimeADQStatus                 `json:"adq"`
	QuotaEpoch                    runtimeQuotaEpochStatus          `json:"quota_epoch"`
	StickyBindings                int                              `json:"sticky_bindings"`
	SessionSwitches               uint64                           `json:"session_switches"`
	ShadowDisagreements           uint64                           `json:"shadow_disagreements"`
	Quarantine                    runtimeQuarantineStatus          `json:"quarantine"`
	RecentDecisions               []schedulerDecisionAudit         `json:"recent_decisions,omitempty"`
	Snapshots                     []runtimeQuotaStatus             `json:"snapshots,omitempty"`
	Warmups                       []runtimeWarmupStatus            `json:"warmups,omitempty"`
	WarmupHistory                 []warmupEntry                    `json:"warmup_history,omitempty"`
}

// MarshalJSON keeps the internal scheduler math expressive while ensuring the
// management API remains valid JSON. Unbounded runway/health metrics are
// represented as null, which the panel renders as "未知" instead of failing the
// entire /quota response with json: unsupported value: +Inf.
func (s runtimeStatus) MarshalJSON() ([]byte, error) {
	type plainRuntimeStatus runtimeStatus
	return json.Marshal(sanitizeNonFiniteJSON(reflect.ValueOf(plainRuntimeStatus(s))))
}

var timeTypeForJSON = reflect.TypeOf(time.Time{})
var runtimeADQAccountStatusType = reflect.TypeOf(runtimeADQAccountStatus{})
var runtimePoolFiveHourStatusType = reflect.TypeOf(runtimePoolFiveHourStatus{})

func sanitizeNonFiniteJSON(value reflect.Value) any {
	if !value.IsValid() {
		return nil
	}
	switch value.Kind() {
	case reflect.Interface:
		if value.IsNil() {
			return nil
		}
		return sanitizeNonFiniteJSON(value.Elem())
	case reflect.Pointer:
		if value.IsNil() {
			return nil
		}
		return sanitizeNonFiniteJSON(value.Elem())
	case reflect.Float32, reflect.Float64:
		number := value.Float()
		if math.IsNaN(number) || math.IsInf(number, 0) {
			return nil
		}
		return number
	case reflect.Slice, reflect.Array:
		if value.Kind() == reflect.Slice && value.IsNil() {
			return nil
		}
		items := make([]any, value.Len())
		for index := 0; index < value.Len(); index++ {
			items[index] = sanitizeNonFiniteJSON(value.Index(index))
		}
		return items
	case reflect.Map:
		if value.IsNil() {
			return nil
		}
		items := make(map[string]any, value.Len())
		iter := value.MapRange()
		for iter.Next() {
			key := iter.Key()
			if key.Kind() != reflect.String {
				continue
			}
			items[key.String()] = sanitizeNonFiniteJSON(iter.Value())
		}
		return items
	case reflect.Struct:
		if value.Type() == timeTypeForJSON {
			return value.Interface()
		}
		// runtimeADQAccountStatus embeds the unexported metrics type. The
		// standard encoder promotes that anonymous field; preserve the same
		// shape while still sanitizing non-finite numeric values.
		if value.Type() == runtimeADQAccountStatusType {
			status := value.Interface().(runtimeADQAccountStatus)
			items, _ := sanitizeNonFiniteJSON(reflect.ValueOf(status.adqAccountMetrics)).(map[string]any)
			if items == nil {
				items = make(map[string]any)
			}
			items["absolute_capacity_known"] = status.AbsoluteCapacityKnown
			return items
		}
		items := make(map[string]any)
		if value.Type() == runtimePoolFiveHourStatusType {
			// Preserve the promoted balance fields, just as the standard JSON
			// encoder does for this embedded reporting type.
			status := value.Interface().(runtimePoolFiveHourStatus)
			items, _ = sanitizeNonFiniteJSON(reflect.ValueOf(status.runtimePoolWeeklyStatus)).(map[string]any)
		}
		typeOfValue := value.Type()
		for index := 0; index < value.NumField(); index++ {
			fieldInfo := typeOfValue.Field(index)
			if fieldInfo.PkgPath != "" { // unexported
				continue
			}
			tag := fieldInfo.Tag.Get("json")
			if tag == "-" {
				continue
			}
			parts := strings.Split(tag, ",")
			name := parts[0]
			if name == "" {
				name = fieldInfo.Name
			}
			field := value.Field(index)
			omitEmpty := false
			for _, option := range parts[1:] {
				if option == "omitempty" {
					omitEmpty = true
					break
				}
			}
			if omitEmpty && isJSONEmptyValue(field) {
				continue
			}
			items[name] = sanitizeNonFiniteJSON(field)
		}
		return items
	default:
		return value.Interface()
	}
}

func isJSONEmptyValue(value reflect.Value) bool {
	if !value.IsValid() {
		return true
	}
	switch value.Kind() {
	case reflect.Array, reflect.Map, reflect.Slice, reflect.String:
		return value.Len() == 0
	case reflect.Bool:
		return !value.Bool()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return value.Int() == 0
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return value.Uint() == 0
	case reflect.Float32, reflect.Float64:
		return value.Float() == 0
	case reflect.Interface, reflect.Pointer:
		return value.IsNil()
	default:
		return value.IsZero()
	}
}

type runtimeQuotaStatus struct {
	ManualCardCycle        *manualCardCycle              `json:"manual_card_cycle,omitempty"`
	ResetCreditDetails     resetCreditPanelStatus        `json:"reset_credit_details"`
	SelectionPriority      runtimeQuotaPriorityStatus    `json:"selection_priority"`
	FiveHourLimitStatus    string                        `json:"five_hour_limit_status,omitempty"`
	FiveHourPhase          *runtimeFiveHourPhaseStatus   `json:"five_hour_phase,omitempty"`
	AuthHealth             *authExpiryStatus             `json:"auth_health,omitempty"`
	Runway                 []quotaRunwayWindowAssessment `json:"runway,omitempty"`
	Plan                   string                        `json:"plan_prior"`
	PlanWeight             float64                       `json:"five_hour_capacity_weight_prior"`
	PlanSource             string                        `json:"plan_source"`
	UpstreamPlanType       string                        `json:"upstream_plan_type,omitempty"`
	UpstreamPlanSource     string                        `json:"upstream_plan_source,omitempty"`
	UpstreamPlanAt         string                        `json:"upstream_plan_observed_at,omitempty"`
	UpstreamPlanFresh      bool                          `json:"upstream_plan_fresh"`
	WeeklyBudgetPerDay     float64                       `json:"weekly_budget_percent_per_day"`
	WeeklyBudgetPerMinute  float64                       `json:"weekly_budget_percent_per_minute"`
	WeeklyBudgetKnown      bool                          `json:"weekly_budget_known"`
	AuthID                 string                        `json:"auth_id"`
	AuthIndex              string                        `json:"auth_index,omitempty"`
	Window                 string                        `json:"window"`
	UsedPercent            float64                       `json:"used_percent"`
	ResetCredits           int                           `json:"reset_credits"`
	ResetCreditsKnown      bool                          `json:"reset_credits_known"`
	ResetCreditsFresh      bool                          `json:"reset_credits_fresh"`
	ResetCreditsObservedAt string                        `json:"reset_credits_observed_at,omitempty"`
	ResetAt                string                        `json:"reset_at,omitempty"`
	Fresh                  bool                          `json:"fresh"`
	Eligible               bool                          `json:"eligible"`
	ActiveWindows          int                           `json:"active_windows"`
	Reason                 string                        `json:"reason,omitempty"`
	Source                 string                        `json:"source,omitempty"`
	HeaderObservedAt       string                        `json:"header_observed_at,omitempty"`
	Windows                []runtimeQuotaWindowStatus    `json:"windows,omitempty"`
	ADQ                    *runtimeADQAccountStatus      `json:"adq,omitempty"`
}

type runtimeQuotaWindowStatus struct {
	Window                  string  `json:"window"`
	WindowSeconds           int64   `json:"window_seconds,omitempty"`
	ResetAfterSeconds       int64   `json:"reset_after_seconds,omitempty"`
	ResetAfterSecondsKnown  bool    `json:"reset_after_seconds_known"`
	UsedPercent             float64 `json:"used_percent"`
	RemainingPercent        float64 `json:"remaining_percent"`
	Allowed                 bool    `json:"allowed"`
	LimitReached            bool    `json:"limit_reached"`
	Active                  bool    `json:"active"`
	CycleStarted            bool    `json:"cycle_started"`
	PlaceholderReset        bool    `json:"placeholder_reset"`
	ResetAt                 string  `json:"reset_at,omitempty"`
	Source                  string  `json:"source,omitempty"`
	ObservedAt              string  `json:"observed_at,omitempty"`
	WindowUsageCredits      float64 `json:"window_usage_credits,omitempty"`
	WindowUsageCreditsKnown bool    `json:"window_usage_credits_known"`
}

type runtimeWarmupStatus struct {
	DispatchState string `json:"dispatch_state,omitempty"`
	Failures      int    `json:"failures,omitempty"`
	OutcomeAt     string `json:"outcome_at,omitempty"`
	AuthID        string `json:"auth_id"`
	Window        string `json:"window"`
	State         string `json:"state"`
	AttemptedAt   string `json:"attempted_at,omitempty"`
	CompletedAt   string `json:"completed_at,omitempty"`
	ActivatedAt   string `json:"activated_at,omitempty"`
	ResetAt       string `json:"reset_at,omitempty"`
	SuppressUntil string `json:"suppress_until,omitempty"`
	Status        int    `json:"status,omitempty"`
	Error         string `json:"error,omitempty"`
	Blocked       bool   `json:"blocked,omitempty"`
	EpochID       string `json:"epoch_id,omitempty"`
}

type runtimeCostProfile struct {
	Model   string  `json:"model"`
	Effort  string  `json:"effort"`
	Source  string  `json:"source"`
	Samples int     `json:"samples"`
	P75     float64 `json:"p75_credits"`
	P90     float64 `json:"p90_credits"`
	P95     float64 `json:"p95_credits"`
}

type runtimePacingStatus struct {
	AuthID                   string                      `json:"auth_id"`
	DeficitCredits           float64                     `json:"deficit_credits"`
	DeficitPercent           float64                     `json:"deficit_percent"`
	AccountDebtPercent       float64                     `json:"account_debt_percent"`
	ReferenceCapacityCredits float64                     `json:"reference_capacity_credits"`
	PendingPredictedRequests int                         `json:"pending_predicted_requests"`
	LastAccruedAt            string                      `json:"last_accrued_at,omitempty"`
	Windows                  []runtimePacingWindowStatus `json:"windows,omitempty"`
}

type runtimePacingWindowStatus struct {
	Window                 string  `json:"window"`
	RemainingPercent       float64 `json:"remaining_percent"`
	ReservePercent         float64 `json:"reserve_percent"`
	PacingDebtPercent      float64 `json:"pacing_debt_percent"`
	CapacityCredits        float64 `json:"capacity_credits,omitempty"`
	CapacitySamples        int     `json:"capacity_samples"`
	CapacityUpdatedAt      string  `json:"capacity_updated_at,omitempty"`
	TargetCreditsPerSecond float64 `json:"target_credits_per_second"`
}

type runtimeQuarantineStatus struct {
	Total          int    `json:"total"`
	Cooldown       int    `json:"cooldown"`
	ProbeReady     int    `json:"probe_ready"`
	HalfOpen       int    `json:"half_open"`
	Probation      int    `json:"probation"`
	Total429s      uint64 `json:"total_429s"`
	Probation429s  uint64 `json:"probation_429s"`
	ProbeStarts    uint64 `json:"probe_starts"`
	ProbeSuccesses uint64 `json:"probe_successes"`
	ProbeFailures  uint64 `json:"probe_failures"`
}

type pacingStateSnapshot struct {
	DeficitCredits   float64
	LastAccruedAt    time.Time
	Capacities       map[string]capacityEstimate
	PendingPredicted int
}

func runtimeCapacityEstimate(state pacingStateSnapshot, class string) (float64, bool) {
	estimate := state.Capacities[normalizeWindowClass(class)]
	if estimate.Samples < 1 || estimate.Credits <= 0 || !finiteADQ(estimate.Credits) {
		return 0, false
	}
	return estimate.Credits, true
}

func runtimeADQAccountFor(snapshot quotaSnapshot, cfg pluginConfig, policy adqPolicy, state pacingStateSnapshot, circuit adqProviderCircuit, reservations *adqReservationBook, runway []quotaRunwayWindowAssessment, now time.Time, rotation ...[3]float64) *runtimeADQAccountStatus {
	id := strings.TrimSpace(snapshot.AuthID)
	if id == "" {
		id = strings.TrimSpace(snapshot.AuthIndex)
	}
	if id == "" {
		return nil
	}
	weeklyCapacity, weeklyKnown := runtimeCapacityEstimate(state, "weekly")
	fiveCapacity, fiveKnown := runtimeCapacityEstimate(state, "5h")
	if !weeklyKnown {
		weeklyCapacity, weeklyKnown = adqCapacityFromSnapshot(snapshot, "weekly")
	}
	if !fiveKnown {
		fiveCapacity, fiveKnown = adqCapacityFromSnapshot(snapshot, "5h")
	}
	plan, planWeight, _ := resolvedQuotaPlan(cfg, id, snapshot, now)
	weeklyCapacity, fiveCapacity, capacitySource, fullyObserved := adqResolveCapacities(
		weeklyCapacity, weeklyKnown, fiveCapacity, fiveKnown, planWeight, policy.MaxQuotaRatio5h,
	)
	status := &runtimeADQAccountStatus{AbsoluteCapacityKnown: fullyObserved, fiveCapacity: fiveCapacity}
	weeklyRemaining, fiveRemaining := 0.0, 0.0
	weeklyReset, fiveReset := time.Time{}, time.Time{}
	for _, window := range snapshot.Windows {
		switch normalizeWindowClass(window.Class) {
		case "weekly":
			weeklyRemaining = clampADQ(100-window.UsedPercent, 0, 100)
			weeklyReset = window.ResetAt
		case "5h":
			fiveRemaining = clampADQ(100-window.UsedPercent, 0, 100)
			fiveReset = window.ResetAt
		}
	}
	reservationFive, reservationWeek := 0.0, 0.0
	settlingFive, settlingWeek := 0.0, 0.0
	if reservations != nil {
		reservationFive, reservationWeek = reservations.Reserved(id, now)
		settlingFive, settlingWeek = reservations.Settling(id, now)
	}
	cacheAge := now.Sub(snapshot.RefreshedAt)
	if cacheAge < 0 {
		cacheAge = 0
	}
	weeklyOnly := poolFiveHourLimitStatus(quotaSnapshot{}, snapshot, now, cfg.StaleAfter) == "not_reported"
	if _, present := fiveHourWindow(snapshot); !present && !weeklyOnly {
		return nil
	}
	burnClass, burnCapacity := "5h", fiveCapacity
	if weeklyOnly {
		burnClass, burnCapacity = "weekly", weeklyCapacity
	}
	burnMean := adqRunwayBurnForClass(runway, burnClass, burnCapacity)
	burnP90, burnP95 := burnMean, burnMean
	if len(rotation) > 0 && rotation[0][2] > 0 {
		burnMean, burnP90, burnP95 = rotation[0][0]*burnCapacity/100, rotation[0][1]*burnCapacity/100, rotation[0][2]*burnCapacity/100
	}
	for _, window := range snapshot.Windows {
		if normalizeWindowClass(window.Class) == "5h" && !quotaWindowCycleStarted(window, snapshot.RefreshedAt, now) {
			fiveReset = time.Time{}
		}
	}
	input := adqAccountInput{
		ID: id, AuthIndex: strings.TrimSpace(snapshot.AuthIndex), Plan: plan,
		WeeklyCapacity: weeklyCapacity, WeeklyRemaining: weeklyCapacity * weeklyRemaining / 100,
		FiveHourCapacity: fiveCapacity, FiveHourRemaining: fiveCapacity * fiveRemaining / 100,
		WeeklyResetAt: weeklyReset, FiveHourResetAt: fiveReset,
		BurnMean: burnMean, BurnP90: burnP90, BurnP95: burnP95, WeeklyOnly: weeklyOnly,
		CacheAge: cacheAge, ReservationFiveHour: reservationFive, ReservationWeekly: reservationWeek,
		SettlingFiveHour: settlingFive, SettlingWeekly: settlingWeek,
		ProviderState: circuit.State, ProviderRetryAt: circuit.RetryAt,
		Healthy: true, WeeklyDebt: state.DeficitCredits, AbsoluteCapacityKnown: fullyObserved,
		CapacitySource: capacitySource,
	}
	status.adqAccountMetrics = adqAssessAccount(input, policy, now)
	choice := inspectSerialCandidate(pluginapi.SchedulerAuthCandidate{ID: id}, snapshot, true, cfg, now)
	if class := reservedHandoffClass(choice, cfg, now); class != "" && !cfg.SerialSoftContinuation {
		status.Eligible, status.Reason = false, class+"_quota_reserved"
	}
	return status
}

func runtimeCostProfileFor(model, effort string, samples []float64) runtimeCostProfile {
	profile := runtimeCostProfile{Model: model, Effort: effort, Source: "bootstrap", Samples: len(samples)}
	if len(samples) > 0 {
		profile.Source = "observed"
		profile.P75 = sampleQuantile(samples, 0.75)
		profile.P90 = sampleQuantile(samples, 0.90)
		profile.P95 = sampleQuantile(samples, 0.95)
		return profile
	}
	profile.P75 = bootstrapCost(0.75)
	profile.P90 = bootstrapCost(0.90)
	profile.P95 = bootstrapCost(0.95)
	return profile
}

func (s *schedulerRuntimeState) status() runtimeStatus {
	s.mu.RLock()
	now := time.Now()
	resetCreditStates := cloneResetCreditStates(s.resetCredits)
	authExpiry := cloneAuthExpiryStates(s.authExpiry)
	cfg := s.cfg
	quotas := make(map[string]quotaSnapshot, len(s.quotas))
	fiveHourLimits := make(map[string]string, len(s.quotas))
	type cardObservation struct {
		native     quotaSnapshot
		collective time.Time
		pending    float64
	}
	cardObservations := map[string]cardObservation{}
	collective, _ := s.collectiveHorizonLocked(now)
	for key, snapshot := range s.quotas {
		quotas[key] = s.serialConservativeQuotaLocked(snapshot, now)
		fiveHourLimits[snapshot.AuthID] = poolFiveHourLimitStatus(s.quotaNative[snapshot.AuthID], snapshot, now, cfg.StaleAfter)
		id := snapshot.AuthID
		if _, seen := cardObservations[id]; !seen && capacityDeadlineEnabled(cfg) && cfg.PreferResetCredits && resetCreditStates[id].Count > 0 {
			free := collective
			if !free.IsZero() && s.credentialSawRefillLocked(serialCandidate{Candidate: pluginapi.SchedulerAuthCandidate{ID: id}, Snapshot: snapshot}, now) {
				free = time.Time{}
			}
			cardObservations[id] = cardObservation{s.quotaNative[id], free, adqPendingWithoutReservation(s.balancedAccounts[id], s.adqReservations, now)}
		}
	}
	costSamples := make(map[string][]float64, len(s.costSamples))
	for key, samples := range s.costSamples {
		costSamples[key] = append([]float64(nil), samples...)
	}
	globalCostSamples := append([]float64(nil), s.globalCostSamples...)
	pacingStates := make(map[string]pacingStateSnapshot, len(s.pacingAccounts))
	for authID, state := range s.pacingAccounts {
		if state == nil {
			continue
		}
		capacities := make(map[string]capacityEstimate, len(state.Capacities))
		for class, estimate := range state.Capacities {
			capacities[class] = estimate
		}
		pacingStates[authID] = pacingStateSnapshot{
			DeficitCredits:   state.DeficitCredits,
			LastAccruedAt:    state.LastAccruedAt,
			Capacities:       capacities,
			PendingPredicted: len(state.PendingPredicted),
		}
	}
	decisions := make([]schedulerDecisionAudit, len(s.decisionHistory))
	for index, decision := range s.decisionHistory {
		decision.Candidates = append([]schedulerCandidateAudit(nil), decision.Candidates...)
		decisions[index] = decision
	}
	balancedStickyCount := len(s.snapshotBalancedSessionsLocked(now))
	balancedHits, balancedSwitches, balancedUnkeyed := s.balancedSessionHits, s.balancedSessionSwitches, s.balancedUnkeyedRequests
	balancedWeeklyDeferrals, balancedWeeklyColdMigrations := s.balancedWeeklyDeferrals, s.balancedWeeklyColdMigrations
	bindings := make(map[string]stickyBinding, len(s.stickyBindings))
	for key, binding := range s.stickyBindings {
		bindings[key] = binding
	}
	lastRefresh := s.lastRefresh
	lastError := s.lastError
	var inventoryDiagnostic *cpaInventoryDiagnostic
	if cpaManagementMode(cfg.CPAManagementURL) == "v8_readonly_diagnostic" {
		diagnostic := s.cpaInventoryDiagnostic
		if diagnostic.Status == "" {
			diagnostic.Status = "pending"
		}
		inventoryDiagnostic = &diagnostic
	}
	refreshes := s.refreshes
	pricingModels := len(s.pricing)
	configGeneration := s.configGeneration
	sessionSwitches := s.sessionSwitches
	shadowDisagreements := s.shadowDisagreements
	adqPolicy := s.adqPolicyLocked()
	adqEnabled := normalizeSchedulerMode(cfg.SchedulerMode) == "balanced"
	adqDecisions := s.adqDecisions
	adqReservationCollisions := s.adqReservationCollisions
	adqReservations := s.adqReservations
	adqLastDecision := s.adqLastDecision
	quotaEpoch := cloneQuotaEpochState(s.quotaEpoch)
	poolIdentities := make(map[string]string, len(s.identities))
	for index, id := range s.identities {
		poolIdentities[index] = id
	}
	fiveHourPhases := cloneFiveHourPhases(s.fiveHourPhases)
	adqCircuits := make(map[string]adqProviderCircuit, len(s.adqProviderCircuits))
	for authID, circuit := range s.adqProviderCircuits {
		adqCircuits[authID] = circuit
	}
	serialActiveAuthID := s.serialActiveAuthID
	serialSelectionSource := normalizeSerialSelectionSource(s.serialSelectionSource)
	serialSelectedAt := s.serialSelectedAt
	serialSwitches := s.serialSwitches
	serialFallbacks := s.serialFallbacks
	serialFallbackAuthID := s.serialFallbackAuthID
	serialMissingSince := s.serialMissingSince
	serialMissingCount := s.serialMissingCount
	serialLastSwitchAt := s.serialLastSwitchAt
	serialLastSwitchReason := s.serialLastSwitchReason
	serialOverdraftSessions := len(s.serialOverdraft)
	serialWeeklyRebalance := s.serialWeeklyRebalance
	runwayByAuth := make(map[string][]quotaRunwayWindowAssessment)
	rotationByAuth := make(map[string][3]float64)
	rotationDemand := s.adqForecastDemandLocked(now)
	for _, snapshot := range s.quotas {
		canonical := strings.TrimSpace(snapshot.AuthID)
		if canonical == "" {
			canonical = strings.TrimSpace(snapshot.AuthIndex)
		}
		if canonical == "" {
			continue
		}
		if _, ok := runwayByAuth[canonical]; !ok {
			runwayByAuth[canonical] = s.quotaRunway.Assess(snapshot, cfg, now)
			class := "5h"
			if _, present := fiveHourWindow(snapshot); !present {
				class = "weekly"
			}
			mean, p90, p95, known := s.rotationBurnLocked(snapshot, class, 100, now)
			if known {
				rotationByAuth[canonical] = [3]float64{mean, p90, p95}
			}
		}
	}
	warmupCandidates := s.warmupCandidatesLast
	warmupSkippedBanned := s.warmupSkippedBannedLast
	warmupSkippedStale := s.warmupSkippedStaleLast
	warmupSkippedIneligible := s.warmupSkippedIneligibleLast
	warmupSkippedNotNeeded := s.warmupSkippedNotNeededLast
	warmupAuthSource := s.warmupAuthSourceLast
	warmupAuthCheckedAt := s.warmupAuthCheckedAt
	warmupAuthFilesSeen := s.warmupAuthFilesSeenLast
	warmupAuthEligible := s.warmupAuthEligibleLast
	warmupAuthRejected := make(map[string]int, len(s.warmupAuthRejectedLast))
	for reason, count := range s.warmupAuthRejectedLast {
		warmupAuthRejected[reason] = count
	}
	warmupAuthLastError := s.warmupAuthLastError
	quotaPolls := make(map[string]quotaPollState, len(s.quotaPolls))
	for id, p := range s.quotaPolls {
		quotaPolls[id] = p
	}
	quotaRefreshTargets := s.quotaRefreshTargetsLast
	quotaRefreshRequests := s.quotaRefreshRequests
	quotaRefreshRequestedAt := s.quotaRefreshRequestedAt
	quotaRefreshLastError := s.quotaRefreshLastError
	balancedAccounts := s.balancedStatusLocked(now)
	banResetEvents := s.banResetConfirmationEvents
	banExternalClears := s.banExternalResetClears
	lastBanClearReason := s.lastBanClearReason
	lastBanClearAt := s.lastBanClearAt
	s.mu.RUnlock()
	generation := s.generationStatus()

	s.warmupMu.Lock()
	warmupTraffic := s.warmupTrafficStatusLocked(cfg, now)
	warmupHistory := append([]warmupEntry(nil), s.warmupHistory...)
	warmupAccounts := make(map[string]warmupTrafficStatus)
	for _, snapshot := range quotas {
		id := strings.TrimSpace(snapshot.AuthID)
		if id == "" {
			id = strings.TrimSpace(snapshot.AuthIndex)
		}
		if id != "" {
			warmupAccounts[id] = s.warmupTrafficStatusLocked(cfg, now, id)
		}
	}
	warmups := make(map[string]warmupEntry, len(s.warmups))
	for key, entry := range s.warmups {
		warmups[key] = entry
	}
	s.warmupMu.Unlock()
	s.banResetMu.Lock()
	banResetPending := len(s.banResetConfirmations)
	s.banResetMu.Unlock()

	stickyBindings := 0
	stickyTTL := time.Duration(cfg.StickySeconds) * time.Second
	for _, binding := range bindings {
		if cfg.StickySeconds <= 0 || now.Sub(binding.LastUsedAt) <= stickyTTL {
			stickyBindings++
		}
	}

	costProfiles := []runtimeCostProfile{runtimeCostProfileFor("*", "*", globalCostSamples)}
	for key, samples := range costSamples {
		parts := strings.SplitN(key, "\x00", 2)
		model, effort := parts[0], ""
		if len(parts) == 2 {
			effort = parts[1]
		}
		costProfiles = append(costProfiles, runtimeCostProfileFor(model, effort, samples))
	}
	sort.Slice(costProfiles[1:], func(i, j int) bool {
		a, b := costProfiles[i+1], costProfiles[j+1]
		if a.Model != b.Model {
			return a.Model < b.Model
		}
		return a.Effort < b.Effort
	})

	count := 0
	seen := make(map[string]struct{})
	snapshots := make([]runtimeQuotaStatus, 0)
	selectionPriorities := make(map[string]quotaSelectionPriority)
	pacing := make([]runtimePacingStatus, 0)
	adqMetrics := make([]adqAccountMetrics, 0)
	adqCalibratedAccounts := 0
	adqEstimatedAccounts := 0
	for _, snapshot := range quotas {
		canonical := strings.TrimSpace(snapshot.AuthID)
		if canonical == "" {
			canonical = strings.TrimSpace(snapshot.AuthIndex)
		}
		if canonical == "" {
			continue
		}
		if _, ok := seen[canonical]; ok {
			continue
		}
		seen[canonical] = struct{}{}
		fresh := quotaSnapshotFresh(snapshot, now, cfg.StaleAfter)
		if fresh {
			count++
		}
		evaluation := quotaEvaluationWithOrder(snapshot, now, cfg.WindowOrder)
		item := runtimeQuotaStatus{
			FiveHourLimitStatus: fiveHourLimits[canonical],
			AuthID:              canonical,
			AuthIndex:           snapshot.AuthIndex,
			Fresh:               fresh,
			ResetCredits:        snapshot.ResetCredits,
			ResetCreditsKnown:   snapshot.ResetCreditsKnown,
			ResetCreditsFresh:   snapshot.ResetCreditsKnown && !snapshot.ResetCreditsObservedAt.IsZero() && !now.Before(snapshot.ResetCreditsObservedAt) && now.Sub(snapshot.ResetCreditsObservedAt) <= cfg.StaleAfter,
			Eligible:            evaluation.Known && evaluation.Eligible,
			ActiveWindows:       evaluation.ActiveWindows,
			Reason:              evaluation.Reason,
		}
		item.ResetCreditDetails = resetCreditStatus(resetCreditStates[canonical], snapshot, cfg, now)
		if details := item.ResetCreditDetails; details.ListFresh && details.CountKnown && !snapshot.ResetCreditsObservedAt.After(resetCreditStates[canonical].ObservedAt) {
			item.ResetCredits, item.ResetCreditsKnown, item.ResetCreditsFresh = details.Count, true, true
			item.ResetCreditsObservedAt = details.ObservedAt
		}
		if item.ResetCreditsObservedAt == "" && !snapshot.ResetCreditsObservedAt.IsZero() {
			item.ResetCreditsObservedAt = snapshot.ResetCreditsObservedAt.Format(time.RFC3339)
		}
		if phase, exists := fiveHourPhases[canonical]; exists && phase.AuthIndex == snapshot.AuthIndex {
			status := fiveHourPhaseStatus(phase, now)
			item.FiveHourPhase = &status
		}
		if adqEnabled {
			circuit := adqCircuits[canonical]
			if circuit.State == "" && snapshot.AuthIndex != "" {
				circuit = adqCircuits[strings.TrimSpace(snapshot.AuthIndex)]
			}
			state, stateOK := pacingStates[canonical]
			if !stateOK && snapshot.AuthID != "" {
				state, stateOK = pacingStates[strings.TrimSpace(snapshot.AuthID)]
			}
			if !stateOK && snapshot.AuthIndex != "" {
				state, stateOK = pacingStates[strings.TrimSpace(snapshot.AuthIndex)]
			}
			adq := runtimeADQAccountFor(snapshot, cfg, adqPolicy, state, circuit, adqReservations, runwayByAuth[canonical], now, rotationByAuth[canonical])
			if adq != nil {
				if phase, exists := fiveHourPhases[canonical]; exists && phase.AuthIndex == snapshot.AuthIndex {
					adq.PhaseAnchorMode, adq.PhaseBucket = phase.AnchorMode, phaseBucket(phase.ActiveResetAt)
				}
				item.ADQ = adq
				if adq.AbsoluteCapacityKnown {
					adqCalibratedAccounts++
				} else {
					adqEstimatedAccounts++
				}
				adqMetrics = append(adqMetrics, adq.adqAccountMetrics)
			}
		}
		if health, ok := authExpiry[canonical]; ok {
			status := health.Status
			item.AuthHealth = &status
			if status.Blocked {
				item.Eligible = false
				item.Reason = status.Reason
			}
		}
		window := evaluation.Bottleneck
		item.Plan, item.PlanWeight, item.PlanSource = resolvedQuotaPlan(cfg, canonical, snapshot, now)
		item.UpstreamPlanType = snapshot.Plan.Type
		item.UpstreamPlanSource = snapshot.Plan.Source
		item.UpstreamPlanFresh = snapshot.Plan.fresh(now, cfg.StaleAfter)
		if snapshot.Plan.Type != "" && !snapshot.Plan.ObservedAt.IsZero() {
			item.UpstreamPlanAt = snapshot.Plan.ObservedAt.Format(time.RFC3339)
		}
		item.Runway = runwayByAuth[canonical]
		budgetChoice := inspectSerialCandidate(pluginapi.SchedulerAuthCandidate{ID: canonical}, snapshot, true, cfg, now)
		if o, ok := cardObservations[canonical]; ok && item.ADQ != nil && (item.AuthHealth == nil || !item.AuthHealth.Blocked) {
			m := item.ADQ.adqAccountMetrics
			m.WEffective, m.HEffective = max(0, m.WEffective-o.pending), max(0, m.HEffective-o.pending)
			item.ManualCardCycle = manualCycleFor(snapshot, o.native, resetCreditStates[canonical], m, item.ADQ.fiveCapacity, rotationDemand, cfg, adqPolicy, o.collective, now)
		}
		item.SelectionPriority = quotaPriorityStatus(budgetChoice, cfg, now)
		if budgetChoice.Priority.WeeklyUrgent && item.ADQ != nil && item.ADQ.Eligible {
			horizon, _ := weeklyResetHorizon(budgetChoice, cfg, now)
			item.SelectionPriority.WeeklyDeadlineUnitsPerHour = weeklyDeadlinePace(item.ADQ.WEffective, horizon)
		}
		selectionPriorities[canonical] = budgetChoice.Priority
		if item.Eligible && (cfg.SchedulerMode == "serial" || cfg.SchedulerMode == "balanced") &&
			!cfg.SerialSoftContinuation && budgetChoice.Reason == "serial_threshold" {
			item.Eligible = false
			item.Reason = "serial_threshold"
		}
		item.WeeklyBudgetPerMinute, item.WeeklyBudgetKnown = serialWeeklyBudgetPerMinute(budgetChoice, cfg, now)
		item.WeeklyBudgetPerDay = item.WeeklyBudgetPerMinute * weeklyBudgetMinutesPerDay
		if window.Class != "" {
			item.Window = window.Class
			item.UsedPercent = window.UsedPercent
			item.Source = string(window.Source)
			if !window.ResetAt.IsZero() {
				item.ResetAt = window.ResetAt.Format(time.RFC3339)
			}
		}
		if !snapshot.HeaderObservedAt.IsZero() {
			item.HeaderObservedAt = snapshot.HeaderObservedAt.Format(time.RFC3339)
		}
		for _, quotaWindow := range snapshot.Windows {
			active := quotaWindow.ResetAt.IsZero() || now.Before(quotaWindow.ResetAt)
			placeholderReset := quotaWindowHasPlaceholderReset(quotaWindow, snapshot.RefreshedAt, now)
			windowStatus := runtimeQuotaWindowStatus{
				Window:                  quotaWindow.Class,
				WindowSeconds:           quotaWindow.WindowSeconds,
				ResetAfterSeconds:       quotaWindow.ResetAfterSeconds,
				ResetAfterSecondsKnown:  quotaWindow.ResetAfterSecondsKnown,
				UsedPercent:             quotaWindow.UsedPercent,
				RemainingPercent:        math.Max(0, 100-quotaWindow.UsedPercent),
				Allowed:                 quotaWindow.Allowed,
				LimitReached:            quotaWindow.LimitReached,
				Active:                  active,
				CycleStarted:            quotaWindowCycleStarted(quotaWindow, snapshot.RefreshedAt, now),
				PlaceholderReset:        placeholderReset,
				Source:                  string(quotaWindow.Source),
				WindowUsageCredits:      quotaWindow.WindowUsageCredits,
				WindowUsageCreditsKnown: quotaWindow.WindowUsageCreditsKnown,
			}
			if !quotaWindow.ResetAt.IsZero() {
				windowStatus.ResetAt = quotaWindow.ResetAt.Format(time.RFC3339)
			}
			observedAt := quotaWindow.ObservedAt
			if observedAt.IsZero() {
				observedAt = snapshot.RefreshedAt
			}
			if !observedAt.IsZero() {
				windowStatus.ObservedAt = observedAt.Format(time.RFC3339)
			}
			item.Windows = append(item.Windows, windowStatus)
		}
		sort.Slice(item.Windows, func(i, j int) bool {
			return windowRankInOrder(item.Windows[i].Window, cfg.WindowOrder) < windowRankInOrder(item.Windows[j].Window, cfg.WindowOrder)
		})
		snapshots = append(snapshots, item)

		state, ok := pacingStates[canonical]
		if !ok && strings.TrimSpace(snapshot.AuthIndex) != "" {
			state, ok = pacingStates[strings.TrimSpace(snapshot.AuthIndex)]
		}
		pacingItem := runtimePacingStatus{AuthID: canonical}
		if ok {
			pacingItem.DeficitCredits = state.DeficitCredits
			pacingItem.PendingPredictedRequests = state.PendingPredicted
			if !state.LastAccruedAt.IsZero() {
				pacingItem.LastAccruedAt = state.LastAccruedAt.Format(time.RFC3339)
			}
		}
		accountDebt := math.Inf(1)
		referenceCapacity := math.Inf(1)
		for _, quotaWindow := range snapshot.Windows {
			if !quotaWindow.ResetAt.IsZero() && !now.Before(quotaWindow.ResetAt) {
				continue
			}
			reserve := reserveForWindow(cfg, quotaWindow.Class)
			estimate := state.Capacities[quotaWindow.Class]
			windowStatus := runtimePacingWindowStatus{
				Window:            quotaWindow.Class,
				RemainingPercent:  math.Max(0, 100-quotaWindow.UsedPercent),
				ReservePercent:    reserve,
				PacingDebtPercent: windowPacingDebtPercent(quotaWindow, reserve, now),
				CapacityCredits:   estimate.Credits,
				CapacitySamples:   estimate.Samples,
			}
			if !estimate.UpdatedAt.IsZero() {
				windowStatus.CapacityUpdatedAt = estimate.UpdatedAt.Format(time.RFC3339)
			}
			if estimate.Credits > 0 {
				if estimate.Credits < referenceCapacity {
					referenceCapacity = estimate.Credits
				}
				if !quotaWindow.ResetAt.IsZero() {
					secondsLeft := quotaWindow.ResetAt.Sub(now).Seconds()
					if secondsLeft > 0 {
						windowStatus.TargetCreditsPerSecond = estimate.Credits * math.Max(0, windowStatus.RemainingPercent-reserve) / 100 / secondsLeft
					}
				}
			}
			if windowStatus.PacingDebtPercent < accountDebt {
				accountDebt = windowStatus.PacingDebtPercent
			}
			pacingItem.Windows = append(pacingItem.Windows, windowStatus)
		}
		if !math.IsInf(accountDebt, 1) {
			pacingItem.AccountDebtPercent = accountDebt
		}
		if !math.IsInf(referenceCapacity, 1) && referenceCapacity > 0 {
			pacingItem.ReferenceCapacityCredits = referenceCapacity
			pacingItem.DeficitPercent = pacingItem.DeficitCredits * 100 / referenceCapacity
		}
		sort.Slice(pacingItem.Windows, func(i, j int) bool {
			return windowRankInOrder(pacingItem.Windows[i].Window, cfg.WindowOrder) < windowRankInOrder(pacingItem.Windows[j].Window, cfg.WindowOrder)
		})
		pacing = append(pacing, pacingItem)
	}
	sort.Slice(snapshots, func(i, j int) bool { return snapshots[i].AuthID < snapshots[j].AuthID })
	priorityOrder := make([]int, len(snapshots))
	for i := range priorityOrder {
		priorityOrder[i] = i
	}
	sort.SliceStable(priorityOrder, func(i, j int) bool {
		return compareQuotaPlacementPriority(selectionPriorities[snapshots[priorityOrder[i]].AuthID], selectionPriorities[snapshots[priorityOrder[j]].AuthID]) < 0
	})
	rank := 1
	for i, index := range priorityOrder {
		if i > 0 && compareQuotaPlacementPriority(selectionPriorities[snapshots[index].AuthID], selectionPriorities[snapshots[priorityOrder[i-1]].AuthID]) != 0 {
			rank++
		}
		snapshots[index].SelectionPriority.Rank = rank
	}
	sort.Slice(pacing, func(i, j int) bool { return pacing[i].AuthID < pacing[j].AuthID })

	adqStatus := runtimeADQStatus{Enabled: adqEnabled, Decisions: adqDecisions, ReservationCollisions: adqReservationCollisions,
		AccountsTotal: len(seen), CalibratedAccounts: adqCalibratedAccounts, EstimatedAccounts: adqEstimatedAccounts,
		ProviderCircuits: make(map[string]runtimeADQProviderCircuitStatus)}
	if adqEnabled {
		adqStatus.Pool = adqComputePool(adqMetrics, rotationDemand, adqPolicy, now)
		adqStatus.UsingFallback = len(adqMetrics) == 0
		if len(adqMetrics) == 0 && len(seen) > 0 {
			adqStatus.FallbackReason = "尚未获得可用于调度的额度窗口"
		}
	} else {
		adqStatus.FallbackReason = "ADQ 仅在均衡并发模式启用"
	}
	if adqReservations != nil {
		for _, reservation := range adqReservations.Snapshot(now) {
			switch reservation.Status {
			case adqReservationActive:
				adqStatus.ReservationsActive++
			case adqReservationSettling:
				adqStatus.ReservationsSettling++
				adqStatus.SettlingFiveHour += reservation.ActualFiveHour
				adqStatus.SettlingWeekly += reservation.ActualWeekly
			}
		}
	}
	if adqLastDecision.AuthID != "" {
		adqStatus.LastDecisionAuthID = adqLastDecision.AuthID
		adqStatus.LastDecisionReason = adqLastDecision.Reason
	}
	for authID, circuit := range adqCircuits {
		active := (circuit.State == adqProviderOverload || circuit.State == adqProviderAuth) && (circuit.RetryAt.IsZero() || now.Before(circuit.RetryAt))
		item := runtimeADQProviderCircuitStatus{State: circuit.State, Failures: circuit.Failures, LastStatus: circuit.LastStatus, Active: active}
		if !circuit.LastAt.IsZero() {
			item.LastAt = circuit.LastAt.Format(time.RFC3339)
		}
		if !circuit.RetryAt.IsZero() {
			item.RetryAt = circuit.RetryAt.Format(time.RFC3339)
		}
		adqStatus.ProviderCircuits[authID] = item
	}

	banSnapshot := banStore.snapshot()
	banStats := banStore.stats()
	quarantine := runtimeQuarantineStatus{
		Total:          len(banSnapshot),
		Total429s:      banStats.Total429s,
		Probation429s:  banStats.Probation429s,
		ProbeStarts:    banStats.ProbeStarts,
		ProbeSuccesses: banStats.ProbeSuccesses,
		ProbeFailures:  banStats.ProbeFailures,
	}
	for _, entry := range banSnapshot {
		if entry.Kind == banKindProbation {
			quarantine.Probation++
		}
		switch banEntryDisposition(entry, now) {
		case banDispositionCooldown:
			quarantine.Cooldown++
		case banDispositionProbeReady:
			quarantine.ProbeReady++
		case banDispositionHalfOpen:
			quarantine.HalfOpen++
		}
	}

	poolAccounts := poolWeeklyAccounts(snapshots, poolIdentities, cfg, now)
	out := runtimeStatus{
		Concurrency:                   s.concurrencyStatus(cfg, quotas),
		Continuity:                    s.continuityStatus(cfg),
		QuotaProbeOnDemand:            cfg.QuotaProbeOnDemand,
		AuthExpiryAutoRepair:          cfg.AuthExpiryAutoRepair,
		BalancedAccounts:              balancedAccounts,
		Enabled:                       cfg.Enabled,
		SchedulerMode:                 cfg.SchedulerMode,
		SerialSwitchPercent:           cfg.SerialSwitchPercent,
		SerialHandoffMode:             normalizeSerialHandoffMode(cfg.SerialHandoffMode),
		Serial5hHandoffMode:           normalizeSerial5hHandoffMode(cfg.Serial5hHandoffMode),
		Serial5hSwitchPercent:         cfg.Serial5hSwitchPercent,
		Reserve5hPercent:              cfg.Reserve5hPercent,
		DrainWindowHours:              cfg.DrainWindowHours,
		WarmupModel:                   cfg.WarmupModel,
		SerialActiveAuthID:            serialActiveAuthID,
		SerialSelectionSource:         serialSelectionSource,
		SerialManualSelection:         serialSelectionSource == "manual" && strings.TrimSpace(serialActiveAuthID) != "",
		SerialManualActiveAuthID:      "",
		SerialSwitches:                serialSwitches,
		SerialFallbacks:               serialFallbacks,
		SerialFallbackAuth:            serialFallbackAuthID,
		SerialMissingCount:            serialMissingCount,
		SerialSwitchReason:            serialLastSwitchReason,
		SerialOverdraftSessions:       serialOverdraftSessions,
		SerialWeeklyRebalancePercent:  cfg.SerialWeeklyRebalancePercent,
		SerialWeeklyRebalanceMinHold:  cfg.SerialWeeklyRebalanceMinHold.String(),
		SerialWeeklyRebalanceRequired: serialWeeklyRebalanceConfirmations,
		SerialWeeklyRebalance:         serialWeeklyRebalance,
		SerialAllocationPolicy:        cfg.SerialAllocationPolicy,
		BalancedPriorityPolicy:        cfg.BalancedPriorityPolicy,
		WeeklyCatchupWindow:           cfg.WeeklyCatchupWindow.String(),
		CollectiveResetWindow:         cfg.CollectiveResetWindow,
		WeeklyOnlyPriorityWindow:      cfg.WeeklyOnlyPriorityWindow.String(),
		WeeklyOnlyCatchupSharePercent: cfg.WeeklyOnlyCatchupSharePercent,
		SerialBudgetRebalancePercent:  cfg.SerialBudgetRebalancePercent,
		SerialSoftContinuation:        cfg.SerialSoftContinuation,
		QuotaDefaultPlan:              cfg.QuotaDefaultPlan,
		PoolWeekly:                    poolWeeklyStatus(poolAccounts, cfg, now),
		PoolFiveHour:                  poolFiveHourStatus(poolAccounts, cfg, now),
		ConfigGeneration:              configGeneration,
		RuntimeGeneration:             generation.Ticket,
		GenerationManaged:             generation.Managed,
		GenerationClaimed:             generation.Claimed,
		GenerationActive:              generation.Active,
		GenerationReleased:            generation.Released,
		GenerationSuperseded:          generation.Superseded,
		GenerationObserved:            generation.ObservedGeneration,
		GenerationOwner:               generation.OwnerFingerprint,
		GenerationReason:              generation.SupersedeReason,
		CPAManagementMode:             cpaManagementMode(cfg.CPAManagementURL),
		CPAInventoryDiagnostic:        inventoryDiagnostic,
		CPAConfigured:                 strings.TrimSpace(cfg.CPAManagementURL) != "",
		WarmupEnabled:                 cfg.WarmupEnabled && cpaLegacyManagementError(cfg.CPAManagementURL) == nil,
		WarmupTraffic:                 warmupTraffic,
		WarmupAccounts:                warmupAccounts,
		WarmupExecutionMode:           cpaWarmupExecutionMode(cfg.CPAManagementURL),
		Refreshes:                     refreshes,
		FreshSnapshots:                count,
		WindowOrder:                   append([]string(nil), cfg.WindowOrder...),
		PricingModels:                 pricingModels,
		CostProfiles:                  costProfiles,
		Pacing:                        pacing,
		ADQ:                           adqStatus,
		QuotaEpoch:                    runtimeQuotaEpoch(quotaEpoch),
		StickyBindings:                stickyBindings + balancedStickyCount,
		BalancedStickyBindings:        balancedStickyCount,
		BalancedSessionHits:           balancedHits,
		BalancedSessionSwitches:       balancedSwitches,
		BalancedWeeklyDeferrals:       balancedWeeklyDeferrals,
		BalancedWeeklyColdMigrations:  balancedWeeklyColdMigrations,
		BalancedUnkeyedRequests:       balancedUnkeyed,
		StickySeconds:                 cfg.StickySeconds,
		SessionSwitches:               sessionSwitches,
		ShadowDisagreements:           shadowDisagreements,
		WarmupCandidates:              warmupCandidates,
		WarmupSkippedBanned:           warmupSkippedBanned,
		WarmupSkippedStale:            warmupSkippedStale,
		WarmupSkippedIneligible:       warmupSkippedIneligible,
		WarmupSkippedNotNeeded:        warmupSkippedNotNeeded,
		WarmupAuthSource:              warmupAuthSource,
		WarmupAuthFilesSeen:           warmupAuthFilesSeen,
		WarmupAuthEligible:            warmupAuthEligible,
		WarmupAuthRejected:            warmupAuthRejected,
		WarmupAuthLastError:           warmupAuthLastError,
		QuotaPolls:                    quotaPolls,
		QuotaRefreshTargets:           quotaRefreshTargets,
		QuotaRefreshRequests:          quotaRefreshRequests,
		QuotaRefreshError:             quotaRefreshLastError,
		BanResetPending:               banResetPending,
		BanResetEvents:                banResetEvents,
		BanExternalClears:             banExternalClears,
		LastBanClearReason:            lastBanClearReason,
		Quarantine:                    quarantine,
		LastError:                     lastError,
		Snapshots:                     snapshots,
	}
	if !generation.ClaimedAt.IsZero() {
		out.GenerationClaimedAt = generation.ClaimedAt.Format(time.RFC3339)
	}
	if !warmupAuthCheckedAt.IsZero() {
		out.WarmupAuthCheckedAt = warmupAuthCheckedAt.Format(time.RFC3339)
	}
	if !quotaRefreshRequestedAt.IsZero() {
		out.QuotaRefreshRequestedAt = quotaRefreshRequestedAt.Format(time.RFC3339)
	}
	if !serialSelectedAt.IsZero() {
		if out.SerialManualSelection {
			out.SerialManualActiveAuthID = strings.TrimSpace(serialActiveAuthID)
		}
		out.SerialSelectedAt = serialSelectedAt.Format(time.RFC3339)
	}
	if !serialMissingSince.IsZero() {
		out.SerialMissingSince = serialMissingSince.Format(time.RFC3339)
	}
	if !serialLastSwitchAt.IsZero() {
		out.SerialLastSwitchAt = serialLastSwitchAt.Format(time.RFC3339)
	}
	if !lastBanClearAt.IsZero() {
		out.LastBanClearAt = lastBanClearAt.Format(time.RFC3339)
	}
	for index := len(decisions) - 1; index >= 0; index-- {
		out.RecentDecisions = append(out.RecentDecisions, decisions[index])
	}
	out.WarmupHistory = warmupHistory
	for _, entry := range warmups {
		state := "attempted"
		if entry.Blocked {
			state = "blocked"
		} else if entry.Error != "" {
			state = "failed"
		} else if !entry.ActivatedAt.IsZero() && !entry.ResetAt.IsZero() {
			state = "confirmed"
		} else if !entry.CompletedAt.IsZero() {
			state = "pending_confirmation"
		}
		item := runtimeWarmupStatus{AuthID: entry.AuthID, Window: entry.Window, State: state, Status: entry.Status, Error: entry.Error, Blocked: entry.Blocked, EpochID: entry.EpochID}
		item.DispatchState = entry.DispatchState
		if entry.Error != "" && entry.Status == 0 && item.DispatchState == "" {
			item.DispatchState = "uncertain"
		}
		item.Failures = entry.Failures
		if !entry.OutcomeAt.IsZero() {
			item.OutcomeAt = entry.OutcomeAt.Format(time.RFC3339)
		}
		if !entry.AttemptedAt.IsZero() {
			item.AttemptedAt = entry.AttemptedAt.Format(time.RFC3339)
		}
		if !entry.CompletedAt.IsZero() {
			item.CompletedAt = entry.CompletedAt.Format(time.RFC3339)
		}
		if !entry.ActivatedAt.IsZero() {
			item.ActivatedAt = entry.ActivatedAt.Format(time.RFC3339)
		}
		if !entry.ResetAt.IsZero() {
			item.ResetAt = entry.ResetAt.Format(time.RFC3339)
		}
		if !entry.SuppressUntil.IsZero() {
			item.SuppressUntil = entry.SuppressUntil.Format(time.RFC3339)
		}
		out.Warmups = append(out.Warmups, item)
	}
	sort.Slice(out.Warmups, func(i, j int) bool {
		if out.Warmups[i].AuthID != out.Warmups[j].AuthID {
			return out.Warmups[i].AuthID < out.Warmups[j].AuthID
		}
		return out.Warmups[i].Window < out.Warmups[j].Window
	})
	if !lastRefresh.IsZero() {
		out.LastRefresh = lastRefresh.Format(time.RFC3339)
	}
	return out
}

func (s *schedulerRuntimeState) persistAfterBanChange() {
	s.persistBanState()
}

func (s *schedulerRuntimeState) banDurations() (fallback, max time.Duration) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	fallback, max = s.cfg.FallbackBan, s.cfg.MaxBan
	if fallback <= 0 {
		fallback = 15 * time.Minute
	}
	if max <= 0 {
		max = 24 * time.Hour
	}
	return fallback, max
}

func (s *schedulerRuntimeState) halfOpenRetryAfter() time.Duration {
	s.mu.RLock()
	defer s.mu.RUnlock()
	retryAfter := s.cfg.HalfOpenRetryAfter
	if retryAfter <= 0 {
		retryAfter = 2 * time.Minute
	}
	return retryAfter
}
