package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"
)

// quotaPollState is per credential, so changes elsewhere in the pool cannot
// reset its backoff. It contains no upstream credentials.
type quotaPollState struct {
	LastUsageAt time.Time
	// UsagePending records event order even when the clock reports the same
	// timestamp for a probe and a later usage callback.
	UsagePending   bool
	CatchupPending bool
	Reason         string
	AuthIndex      string
	AttemptedAt    time.Time
	NextAt         time.Time
	Failures       int
	Error          string
	CardSync       *cardQuotaSync `json:",omitempty"`
}

const quotaRefreshRequestTimeout = 10 * time.Second

// One slow management request must not turn a batch of eight accounts into
// several minutes without an active-account observation. Inventory and quota
// calls share a single tick-sized budget; individual calls have a shorter cap.
func quotaRefreshBudget(interval time.Duration) time.Duration {
	if interval < time.Second {
		return time.Second
	}
	if interval > 30*time.Second {
		return 30 * time.Second
	}
	return interval
}

type nativeQuotaWindow struct {
	UsedPercent *float64        `json:"used_percent"`
	Seconds     int64           `json:"limit_window_seconds"`
	ResetAt     json.RawMessage `json:"reset_at"`
	ResetAfter  *int64          `json:"reset_after_seconds"`
}
type nativeRateLimit struct {
	Allowed       *bool              `json:"allowed"`
	LimitReached  *bool              `json:"limit_reached"`
	Primary       *nativeQuotaWindow `json:"primary_window"`
	Secondary     *nativeQuotaWindow `json:"secondary_window"`
	primarySeen   bool
	secondarySeen bool
}

func (r *nativeRateLimit) UnmarshalJSON(raw []byte) error {
	type nativeRateLimitFields nativeRateLimit
	var fields nativeRateLimitFields
	if err := json.Unmarshal(raw, &fields); err != nil {
		return err
	}
	var present map[string]json.RawMessage
	if err := json.Unmarshal(raw, &present); err != nil {
		return err
	}
	*r = nativeRateLimit(fields)
	_, r.primarySeen = present["primary_window"]
	_, r.secondarySeen = present["secondary_window"]
	return nil
}

// parseNativeQuota accepts the native wham/usage schema. ObservedAt is captured
// before dispatch, never advanced when a cached snapshot is read.
func parseNativeQuota(raw []byte, authID, index string, observedAt time.Time) (quotaSnapshot, error) {
	var response struct {
		AccountID  json.RawMessage  `json:"account_id"`
		PlanType   json.RawMessage  `json:"plan_type"`
		RateLimit  *nativeRateLimit `json:"rate_limit"`
		Additional []struct {
			RateLimit *nativeRateLimit `json:"rate_limit"`
		} `json:"additional_rate_limits"`
		ResetCredits         json.RawMessage `json:"rate_limit_reset_credits_available_count"`
		ResetCreditInfo      json.RawMessage `json:"rate_limit_reset_credits"`
		ResetCreditInfoCamel json.RawMessage `json:"rateLimitResetCredits"`
	}
	if err := json.Unmarshal(raw, &response); err != nil {
		return quotaSnapshot{}, errors.New("invalid_quota_json")
	}
	if response.RateLimit == nil {
		return quotaSnapshot{}, errors.New("missing_rate_limit")
	}
	out := quotaSnapshot{AuthID: authID, AuthIndex: index, RefreshedAt: observedAt}
	var accountID string
	if json.Unmarshal(response.AccountID, &accountID) == nil {
		out.AccountID = normalizeNativePlanType(accountID)
	}
	var planType string
	// Optional metadata must not invalidate an otherwise usable quota response.
	if json.Unmarshal(response.PlanType, &planType) == nil {
		out.Plan.Type = normalizeNativePlanType(planType)
	}
	out.Plan.ObservedAt = observedAt
	if out.Plan.Type != "" {
		out.Plan.Source = "cpa_usage"
	}
	meta := parseResetCreditCounts(response.ResetCreditInfo)
	if !meta.CountKnown && !meta.ApplicableKnown {
		meta = parseResetCreditCounts(response.ResetCreditInfoCamel)
	}
	if !meta.CountKnown {
		meta.Count, meta.CountKnown = resetCreditCount(response.ResetCredits)
	}
	if meta.CountKnown || meta.ApplicableKnown {
		out.ResetCredits, out.ResetCreditsKnown = meta.Count, meta.CountKnown
		out.ResetCreditsApplicable, out.ResetCreditsApplicableKnown = meta.Applicable, meta.ApplicableKnown
		if meta.ApplicableKnown {
			out.ResetCreditsApplicableObservedAt = observedAt
		}
		out.ResetCreditsObservedAt = observedAt
	}
	// Additional limits can be feature/model scoped. Do not treat those as
	// account-wide limits until CPA supplies a matching scope in scheduling.
	limit := response.RateLimit
	for _, w := range []*nativeQuotaWindow{limit.Primary, limit.Secondary} {
		if w == nil {
			continue
		}
		if w.UsedPercent == nil || math.IsNaN(*w.UsedPercent) || math.IsInf(*w.UsedPercent, 0) || *w.UsedPercent < 0 || *w.UsedPercent > 100 || w.Seconds <= 0 || w.Seconds > 366*24*3600 || (w.ResetAfter != nil && (*w.ResetAfter < 0 || *w.ResetAfter > 366*24*3600)) {
			return quotaSnapshot{}, errors.New("invalid_quota_window")
		}
		class := windowClassFromSeconds(w.Seconds)
		if class == "" {
			class = "unknown"
		}
		reset := parseQuotaTime(w.ResetAt)
		if reset.IsZero() && w.ResetAfter != nil && *w.ResetAfter > 0 {
			reset = observedAt.Add(time.Duration(*w.ResetAfter) * time.Second)
		}
		allowed := true
		if limit.Allowed != nil {
			allowed = *limit.Allowed
		}
		reached := *w.UsedPercent >= usedPercentThreshold
		// A top-level rejection with no exhausted percentage must still block.
		if limit.LimitReached != nil && *limit.LimitReached {
			reached = true
		}
		window := quotaWindow{Class: class, WindowSeconds: w.Seconds, UsedPercent: *w.UsedPercent, Allowed: allowed, LimitReached: reached, ResetAt: reset, ObservedAt: observedAt, Source: quotaSourceProbe}
		if w.ResetAfter != nil && *w.ResetAfter >= 0 {
			window.ResetAfterSeconds = *w.ResetAfter
			window.ResetAfterSecondsKnown = true
		}
		out.Windows = append(out.Windows, window)
	}
	if len(out.Windows) == 0 {
		return quotaSnapshot{}, errors.New("missing_quota_windows")
	}
	out.Windows = normalizeQuotaWindowSet(out.Windows, observedAt, observedAt, 15*time.Minute)
	// Only a complete account-wide pair can prove absence. An omitted slot is
	// different from an explicitly null slot and may be a partial response.
	out.FiveHourLimitStatus = "unknown"
	if limit.primarySeen && limit.secondarySeen {
		out.FiveHourLimitStatus = "not_reported"
	}
	out.FiveHourLimitObservedAt = observedAt
	for _, window := range out.Windows {
		class := normalizeWindowClass(window.Class)
		if class == "5h" {
			out.FiveHourLimitStatus = "limited"
			break
		}
		if class != "weekly" && class != "monthly" {
			out.FiveHourLimitStatus = "unknown"
		}
	}
	return out, nil
}

func quotaInventory(files []cpaAuthFileEntry) map[string]cpaAuthFileEntry {
	out := make(map[string]cpaAuthFileEntry)
	for _, f := range files {
		provider := strings.TrimSpace(f.Provider)
		if provider == "" {
			provider = strings.TrimSpace(f.Type)
		}
		// Unavailable/cooldown accounts must remain observable so reset recovery
		// does not depend on a successful generation request.
		if !strings.EqualFold(provider, providerCodex) || f.Disabled || strings.EqualFold(f.Status, "disabled") {
			continue
		}
		f.ID = strings.TrimSpace(f.ID)
		if f.ID == "" {
			f.ID = strings.TrimSpace(f.Name)
		}
		f.AuthIndex = strings.TrimSpace(f.AuthIndex)
		if f.ID != "" && f.AuthIndex != "" {
			out[f.ID] = f
		}
	}
	return out
}

func fetchCPAQuota(ctx context.Context, cfg pluginConfig, auth cpaAuthFileEntry) (cpaAPICallResponse, error) {
	return fetchCPANative(ctx, cfg, auth, http.MethodGet, cfg.QuotaURL, "", nil)
}

func fetchCPANative(ctx context.Context, cfg pluginConfig, auth cpaAuthFileEntry, method, endpoint, data string, extra map[string]string) (cpaAPICallResponse, error) {
	var result cpaAPICallResponse
	if err := cpaLegacyManagementError(cfg.CPAManagementURL); err != nil {
		return result, err
	}
	key, err := os.ReadFile(cfg.CPAManagementKeyFile)
	if err != nil || strings.TrimSpace(string(key)) == "" {
		return result, errors.New("management_key_unavailable")
	}
	headers := map[string]string{"Authorization": "Bearer $TOKEN$", "Accept": "application/json", "User-Agent": "codex_cli_rs/cpa-quota-scheduler"}
	if auth.IDToken.AccountID != "" {
		headers["ChatGPT-Account-Id"] = auth.IDToken.AccountID
	}
	for name, value := range extra {
		headers[name] = value
	}
	body, _ := json.Marshal(cpaAPICallRequest{AuthIndex: auth.AuthIndex, Method: method, URL: endpoint, Header: headers, Data: data})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.CPAManagementURL, bytes.NewReader(body))
	if err != nil {
		return result, errors.New("invalid_management_url")
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(key)))
	req.Header.Set("Content-Type", "application/json")
	client := &http.Client{Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return result, ctx.Err()
		}
		return result, errors.New("management_request_failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		result.StatusCode = resp.StatusCode
		result.Header = resp.Header.Clone()
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, (2<<20)+1))
	if err != nil || len(raw) > 2<<20 {
		if ctx.Err() != nil {
			return result, ctx.Err()
		}
		return result, errors.New("invalid_management_response")
	}
	if resp.StatusCode != http.StatusOK {
		return result, fmt.Errorf("management_http_%d", resp.StatusCode)
	}
	if json.Unmarshal(raw, &result) != nil {
		return result, errors.New("invalid_management_json")
	}
	return result, nil
}

func quotaPollDelay(base time.Duration, failures int) time.Duration {
	if base < time.Second {
		base = 30 * time.Second
	}
	for n := 1; n < failures && base < 30*time.Minute; n++ {
		base *= 2
	}
	if base > 30*time.Minute {
		base = 30 * time.Minute
	}
	return base
}

func (s *schedulerRuntimeState) refreshOnce(ctx context.Context) {
	// Coalesce overlapping background ticks and explicit refresh requests.
	// Waiting on the mutex would queue redundant inventory reads after a slow
	// call. The current owner publishes the same shared cache for every reader.
	if !s.quotaRefreshMu.TryLock() {
		return
	}
	defer s.quotaRefreshMu.Unlock()
	if ctx.Err() != nil || !s.generationCanRefresh() {
		return
	}
	s.mu.RLock()
	cfg := s.cfg
	s.mu.RUnlock()
	if !cfg.Enabled {
		return
	}
	if cpaLegacyManagementError(cfg.CPAManagementURL) != nil {
		return // diagnostics use their own separate worker
	}
	batchCtx, cancelBatch := context.WithTimeout(ctx, quotaRefreshBudget(cfg.RefreshInterval))
	defer cancelBatch()
	inventoryCtx, cancelInventory := context.WithTimeout(batchCtx, quotaRefreshRequestTimeout)
	files, err := cpaManagementAuthFiles(inventoryCtx, cfg)
	if inventoryCtx.Err() != nil {
		err = inventoryCtx.Err()
	}
	cancelInventory()
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return // Stopping a generation is not an upstream/inventory failure.
		}
		reason := "cpa_inventory_unavailable"
		if errors.Is(err, context.DeadlineExceeded) {
			reason = "cpa_inventory_timeout"
		} else if errors.Is(err, context.Canceled) {
			reason = "cpa_inventory_canceled"
		}
		s.recordRefreshError(errors.New(reason))
		return
	}
	inventory := quotaInventory(files)
	// A valid empty inventory is authoritative. Retain bans/history, but remove
	// quota aliases and polling work for deleted/disabled credentials.
	s.mu.Lock()
	if s.quotaPolls == nil {
		s.quotaPolls = make(map[string]quotaPollState)
	}
	next := make(map[string]quotaSnapshot)
	identities := make(map[string]string)
	for id, auth := range inventory {
		identities[auth.AuthIndex] = id
		if q, ok := s.quotas[id]; ok && q.AuthIndex == auth.AuthIndex {
			next[id] = q
			next[auth.AuthIndex] = q
		}
		if p := s.quotaPolls[id]; p.AuthIndex != auth.AuthIndex {
			s.quotaRunway.ForgetAuth(id)
			s.rotationRunway.ForgetAuth(id)
			delete(s.quotaNative, id)
			delete(s.continuityDemandUntil, id)
			s.resetSerialWeeklyEvidenceForAuthLocked(id)
			delete(s.quotaPolls, id)
		}
		// Older versions persisted shutdown cancellation as a failed quota read.
		// Retry that read normally, without inventing a successful observation.
		if p := s.quotaPolls[id]; p.Error == context.Canceled.Error() {
			p.Error, p.Failures, p.NextAt = "", 0, time.Time{}
			s.quotaPolls[id] = p
		}
	}
	for id := range s.quotaPolls {
		if _, ok := inventory[id]; !ok {
			s.quotaRunway.ForgetAuth(id)
			s.rotationRunway.ForgetAuth(id)
			delete(s.quotaNative, id)
			delete(s.continuityDemandUntil, id)
			s.resetSerialWeeklyEvidenceForAuthLocked(id)
			delete(s.quotaPolls, id)
		}
	}
	for id := range s.authExpiry {
		if _, exists := inventory[id]; !exists {
			delete(s.authExpiry, id)
		}
	}
	s.quotas = next
	s.identities = identities
	s.resetCreditInventory = inventory
	if files != nil {
		s.recoveryInventoryAt = time.Now()
	} else {
		s.recoveryInventoryAt = time.Time{}
	}
	for id, state := range s.resetCredits {
		if auth, ok := inventory[id]; !ok || auth.AuthIndex != state.AuthIndex {
			delete(s.resetCredits, id)
		} else {
			// Also pick up a card change persisted by the previous version.
			s.queueCardQuotaSyncLocked(auth, state, next[id], time.Now())
		}
	}
	activeID := s.serialActiveAuthID
	if cfg.SchedulerMode == "balanced" {
		activeID = ""
	}
	s.mu.Unlock()
	s.pruneContinuityUsage(inventory)
	// Quota polling is read-only; generation ownership is claimed only after a
	// valid inventory, keeping model warmups fenced by the existing owner lease.
	if _, active, claimErr := s.claimGenerationAfterSuccessfulRefresh(); claimErr != nil || !active {
		if claimErr != nil {
			s.recordRefreshError(errors.New("generation_claim_failed"))
		}
		return
	}
	s.mu.Lock()
	epochStateChanged := s.prepareQuotaEpochInventoryLocked(inventory, time.Now())
	initialEpochTransition := s.finalizeQuotaEpochSweepLocked(time.Now())
	s.mu.Unlock()
	if initialEpochTransition.ID != "" {
		s.applyQuotaEpochTransition(initialEpochTransition)
	} else if epochStateChanged {
		s.persistBanState()
	}
	ids := make([]string, 0, len(inventory))
	for id := range inventory {
		ids = append(ids, id)
	}
	sortAt := time.Now()
	s.mu.RLock()
	sort.Slice(ids, func(i, j int) bool {
		a, b := s.quotaPolls[ids[i]], s.quotaPolls[ids[j]]
		cardA, cardB := a.cardQuotaSyncDue(sortAt), b.cardQuotaSyncDue(sortAt)
		if cardA != cardB {
			return cardA
		}
		if (ids[i] == activeID) != (ids[j] == activeID) {
			return ids[i] == activeID
		}
		if !a.AttemptedAt.Equal(b.AttemptedAt) {
			return a.AttemptedAt.Before(b.AttemptedAt)
		}
		return ids[i] < ids[j]
	})
	s.mu.RUnlock()
	attempted := 0
	lastErr := ""
	for _, id := range ids {
		if attempted >= cfg.QuotaRefreshBatch || batchCtx.Err() != nil || !s.generationOwnerActive() {
			break
		}
		auth := inventory[id]
		now := time.Now()
		reason := s.quotaProbeReason(id, now)
		if reason == "warmup" && (auth.Unavailable || auth.Status != "active") {
			continue
		}
		if reason == "" {
			continue
		}
		s.mu.Lock()
		poll := s.quotaPolls[id]
		preflight := (strings.HasPrefix(reason, "epoch_") || reason == "warmup" || reason == "weekly_catchup" || reason == cardQuotaSyncReason) && poll.Failures == 0 && poll.Error == ""
		if reason == cardQuotaSyncReason && !poll.cardQuotaSyncDue(now) {
			s.mu.Unlock()
			continue
		}
		if now.Before(poll.NextAt) && !preflight {
			s.mu.Unlock()
			continue
		}
		interval := s.quotaPollIntervalLocked(id, activeID, now)
		if reason == cardQuotaSyncReason {
			interval = min(interval, time.Minute)
		}
		previousPoll := poll
		if !preflight {
			if deferUntil := quotaHeaderCacheDeadline(s.quotas[id], poll, cfg, interval, now); deferUntil.After(now) {
				poll.NextAt = deferUntil
				s.quotaPolls[id] = poll
				s.mu.Unlock()
				continue
			}
		}
		poll.Reason = reason
		poll.AuthIndex = auth.AuthIndex
		poll.AttemptedAt = now
		poll.UsagePending = false
		poll.CatchupPending = false
		s.recordQuotaEpochProbeAttemptLocked(id, reason, now)
		poll.NextAt = now.Add(interval)
		// A reset timestamp schedules an observation; it never proves renewed quota.
		for _, window := range s.quotas[id].Windows {
			resetProbe := window.ResetAt.Add(2 * time.Second)
			if window.ResetAt.After(now) && resetProbe.Before(poll.NextAt) {
				poll.NextAt = resetProbe
			}
		}
		s.quotaPolls[id] = poll
		attemptNextAt := poll.NextAt
		s.quotaRefreshRequests++
		s.quotaRefreshRequestedAt = now
		s.mu.Unlock()
		s.persistBanState()
		attempted++
		requestCtx, cancelRequest := context.WithTimeout(batchCtx, quotaRefreshRequestTimeout)
		document, documentErr := readAuthExpiryDocument(auth, callHost)
		response, fetchErr := fetchCPAQuota(requestCtx, cfg, auth)
		var snapshot quotaSnapshot
		if fetchErr == nil {
			if response.StatusCode == http.StatusOK {
				snapshot, fetchErr = parseNativeQuota([]byte(response.Body), id, auth.AuthIndex, now)
			} else {
				fetchErr = fmt.Errorf("quota_http_%d", response.StatusCode)
			}
		}
		// Capture context failure before cancelRequest itself changes Err(). A
		// caller cancellation or a body-read deadline cannot count as a fresh
		// successful observation even if response headers arrived previously.
		if requestCtx.Err() != nil {
			fetchErr = requestCtx.Err()
		}
		cancelRequest()
		if errors.Is(fetchErr, context.Canceled) {
			s.mu.Lock()
			current := s.quotaPolls[id]
			if current.AuthIndex == auth.AuthIndex && current.AttemptedAt.Equal(now) && current.Error == previousPoll.Error && current.Failures == previousPoll.Failures {
				// Cancellation cannot consume demand or erase an event which
				// arrived while this HTTP request was in flight.
				previousPoll.UsagePending = previousPoll.UsagePending || current.UsagePending
				previousPoll.CatchupPending = previousPoll.CatchupPending || current.CatchupPending
				previousPoll.CardSync = current.CardSync
				if current.LastUsageAt.After(previousPoll.LastUsageAt) {
					previousPoll.LastUsageAt = current.LastUsageAt
				}
				// Preserve a guard extended by a concurrent response or recovery.
				if current.NextAt.After(attemptNextAt) {
					previousPoll.NextAt = current.NextAt
				}
				s.quotaPolls[id] = previousPoll
			}
			s.mu.Unlock()
			s.persistBanState()
			return
		}
		if !s.generationOwnerActive() {
			return
		}
		s.mu.Lock()
		poll = s.quotaPolls[id]
		previousSnapshot := s.quotas[id]
		var epochTransition quotaEpochTransition
		var settlementSnapshot quotaSnapshot
		var observeSettlement bool
		var nativeSnapshot quotaSnapshot
		if fetchErr != nil {
			s.quotaRunway.ForgetAuth(id)
			s.rotationRunway.ForgetAuth(id)
			delete(s.quotaNative, id)
			s.resetSerialWeeklyEvidenceForAuthLocked(id)
			poll.Failures++
			poll.Error = fetchErr.Error()
			lastErr = poll.Error
			delay := quotaPollDelay(interval, poll.Failures)
			if response.StatusCode == 401 || response.StatusCode == 403 {
				delay = 30 * time.Minute
			}
			if retry := retryAfterDuration(http.Header(response.Header), time.Now()); retry > delay {
				delay = retry
			}
			if retryAt := time.Now().Add(delay); retryAt.After(poll.NextAt) {
				poll.NextAt = retryAt
			}
			epochTransition = s.observeQuotaEpochProbeErrorLocked(id, poll.Error, time.Now())
			if reason == cardQuotaSyncReason {
				poll.finishCardQuotaSync(quotaSnapshot{}, now, time.Now(), false, false)
			}
		} else {
			poll.Failures = 0
			poll.Error = ""
			// The prior schedule was computed before this response existed. A
			// newly observed, earlier reset must also trigger a fresh probe; the
			// timestamp itself never establishes that the quota has refilled.
			// Do not shorten a guard changed while this request was in flight.
			if poll.AuthIndex == auth.AuthIndex && poll.AttemptedAt.Equal(now) && poll.NextAt.Equal(attemptNextAt) {
				for _, window := range snapshot.Windows {
					if !window.ResetAt.After(now) || quotaWindowHasPlaceholderReset(window, snapshot.RefreshedAt, snapshot.RefreshedAt) {
						continue
					}
					resetProbe := window.ResetAt.Add(2 * time.Second)
					if resetProbe.Before(poll.NextAt) {
						poll.NextAt = resetProbe
					}
				}
			}
			if snapshot.Plan.Type == "" {
				snapshot.Plan.Type = normalizeNativePlanType(auth.IDToken.PlanType)
				if snapshot.Plan.Type != "" {
					snapshot.Plan.Source = "cpa_auth_files"
				}
			}
			if snapshot.AccountID == "" {
				snapshot.AccountID = normalizeNativePlanType(auth.IDToken.AccountID)
			}
			s.quotaRunway.Observe(snapshot, time.Now())
			s.observeRotationQuotaLocked(snapshot, time.Now())
			if s.quotaNative == nil {
				s.quotaNative = make(map[string]quotaSnapshot)
			}
			s.recovery.observe(snapshot, time.Now(), cfg.StaleAfter)
			s.quotaNative[id] = snapshot
			nativeSnapshot = snapshot
			if creditState, ok := s.resetCredits[id]; ok && snapshot.ResetCreditsKnown && creditState.CountKnown && snapshot.ResetCredits != creditState.Count && snapshot.ResetCreditsObservedAt.After(creditState.ObservedAt) {
				creditState.NextAt = time.Time{}
				s.resetCredits[id] = creditState
			}
			snapshot = mergePartialQuotaSnapshot(s.quotas[id], snapshot, time.Now(), cfg.StaleAfter)
			s.quotas[id] = snapshot
			s.quotas[auth.AuthIndex] = snapshot
			s.observeFiveHourPhaseLocked(snapshot, time.Now())
			s.updateCalibrationsLocked(map[string]quotaSnapshot{id: snapshot}, now)
			epochPrevious := previousSnapshot
			if reason == cardQuotaSyncReason && poll.finishCardQuotaSync(nativeSnapshot, now, time.Now(), true, !poll.NextAt.After(attemptNextAt)) {
				// An early refill following a card change is evidence about
				// this credential. Peers can still signal a collective reset.
				epochPrevious = snapshot
			}
			epochTransition = s.observeQuotaEpochProbeLocked(id, epochPrevious, snapshot, inventory, time.Now())
			settlementSnapshot = snapshot
			observeSettlement = true
		}
		s.quotaPolls[id] = poll
		reservations := s.adqReservations
		s.mu.Unlock()
		if observeSettlement && reservations != nil {
			reservations.ObserveQuota(id, settlementSnapshot, time.Now())
		}
		s.applyQuotaEpochTransition(epochTransition)
		if fetchErr == nil {
			s.reconcileWarmupReset(nativeSnapshot, time.Now())
		}
		s.reconcileAuthExpiry(batchCtx, cfg, auth, document, documentErr, snapshot, fetchErr, now, callHost, saveNativeAuthExpiry)
		if batchCtx.Err() != nil {
			break
		}
	}
	s.mu.Lock()
	finalEpochTransition := s.finalizeQuotaEpochSweepLocked(time.Now())
	// Retain an account failure while its retry is deferred; a successful
	// inventory read is not evidence that its quota query recovered.
	if lastErr == "" {
		for _, id := range ids {
			if p := s.quotaPolls[id]; p.Error != "" {
				lastErr = p.Error
				break
			}
		}
	}
	snapshotCopy := make(map[string]quotaSnapshot, len(s.quotas))
	for k, v := range s.quotas {
		snapshotCopy[k] = v
	}
	s.lastRefresh = time.Now()
	s.refreshes++
	s.lastError = lastErr
	s.quotaRefreshTargetsLast = len(ids)
	s.quotaRefreshLastError = lastErr
	s.mu.Unlock()
	s.applyQuotaEpochTransition(finalEpochTransition)
	if s.confirmPendingWarmups(snapshotCopy, time.Now()) {
		s.persistBanState()
	}
	// Elapsed reset timestamps and quota reads are not successful model calls.
	// Retain quarantine until a single owned half-open execution succeeds.
	s.persistBanState()
	if batchCtx.Err() == nil {
		s.scheduleWarmup(ctx, nil)
	}
}
