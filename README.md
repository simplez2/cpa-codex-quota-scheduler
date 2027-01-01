# Codex Quota Scheduler

[中文说明](README.zh-CN.md) · [Installation / 安装](INSTALL.zh-CN.md) ·
[Changelog](CHANGELOG.md) · [Latest release](https://github.com/simplez2/cpa-codex-quota-scheduler/releases/latest)

Standalone CPA plugin for balanced concurrent or serial Codex account selection, native quota polling,
5h/weekly/monthly windows, persistent 429 quarantine and optional warmup.
Source version: **0.3.55**. Published platform builds and checksums are available
from [GitHub Releases](https://github.com/simplez2/cpa-codex-quota-scheduler/releases).
See [CPA permissions and compatibility](CPA_PERMISSIONS.md) before installation.

**Review branch only:** CPA v8 management read-only diagnostics are tested separately. This is not a CPA 8.2.0 scheduler upgrade, and the diagnostic instance must not serve production traffic. See [compatibility scope and test results](docs/CPA_V8_READONLY_COMPATIBILITY.md).

With `capacity_deadline` and `prefer_reset_credits`, ordinary dual-account placements
can favor a credential that can reach its weekly reserve earlier with usable manual
reset cards. Both burst and steady arrivals are considered. Natural weekly sprints
and protected sessions keep precedence. This routing decision never redeems a card.

New sessions prefer usable 5h quota, then confirmed weekly-only backups. Within
the same pool, an earlier confirmed reset has higher priority. Existing eligible
sessions keep their credential affinity within the 5h pool. A weekly-only backup
binding yields when higher-priority 5h quota becomes usable again. Reset weighting
gives active fallback conversations a short grace period before handback. Local generation counts never invent
official reset credits or quota refills. See [the scheduling contract](README.zh-CN.md#调度规则).

Every platform archive includes the MIT license, attribution, installation and
permission notes, example configuration, and a `release-manifest.json` binding
the library SHA-256 to its version, platform, Go toolchain and source commit.
`checksums.txt` covers all four archives; `release-verification.json` records
their validated manifests. These hashes detect mismatched or damaged downloads;
they are not an independent publisher signature.

The overview reports weekly and 5h pool balances separately using editable
capacity multipliers (1x, 10x, 20x). Only credentials with an observed 5h limit and spendable weekly
backing enter the 5h denominator. A weekly handoff threshold or hard limit
excludes both that credential's total 5h capacity and its remaining 5h balance;
missing or expired weekly evidence stays unconfirmed until observed again.
`pool_5h_capacity_weights` is independent of `pool_weekly_capacity_weights`.
`pool_5h_excluded_accounts` manually excludes credentials from 5h reporting only.
A fresh full native response without a 5h window is labelled as not reporting a
5h limit; failed queries and partial headers remain unclassified. Reset cycles
need a new observation before being counted as refilled. These controls do not
change routing, warmup, concurrency or upstream subscription limits.

## CPA dashboard

The panel uses an editorial control-room layout, light/dark liquid-glass surfaces,
and locally served motion assets. Animated navigation preserves the painted
position on rapid reversals; progress updates, switches, expansion and dialogs
respect `prefers-reduced-motion`. The header theme control stores a panel-only
preference. Chromium gets shared SVG rim refraction; other engines keep the blur
fallback. No external scripts, fonts or runtime UI libraries are loaded.
Successful manual connections remember the current CPA key for 24 hours when
the login checkbox is enabled. Only verified logins are stored, origin and proxy
path remain isolated, and expired or rejected keys are cleared. Storage uses
CPA's browser encoding and is not a cryptographic security boundary. HTTP 403
access restrictions preserve the current session instead of reporting bad keys.
Visual references: [Nick Ho](https://nickho-motorsports.nl/),
[Appica UI](https://appica.dev/ui), and
[CSS/SVG refraction](https://kube.io/blog/liquid-glass-css-svg/).

The weekly pool progress uses editable `pool_weekly_capacity_weights`, independent
of routing priors: Team Standard and Plus default to 1x;
Team Premium and Pro 5x default to the current 10x capacity, and Pro 20x to 20x.
Saved custom weights are preserved; older saved 5x/10x reporting defaults can
be updated to 10x/20x in the panel.
Remaining percentage is
`sum(capacity * weekly remaining percent) / sum(capacity)`. Cached observations
are disclosed; missing or expired weekly windows stay in the denominator and
produce a range until observed. Edit these weights in the allocation panel or
through the authenticated plugin settings/config API.

When multiple quota windows are unstarted, activate the longest window first.
New maximum-period epoch activation bypasses old idle 5h phase plans; bounded
epoch follow-up observations bypass successful standby polling cooldowns while
failed probes retain their backoff. Later idle 5h-only cycles remain staggered.
Generation shutdown cancellations do not count as quota failures or introduce
standby backoff. Previously persisted `context canceled` quota guards are retried;
timeouts, authentication failures and Retry-After protections remain intact.

A manual unban following an upstream reset-card action first clears CPA
credential/model runtime cooldowns through the host routing callback, then
requests an immediate on-demand quota probe. Warmup may reconsider CPA's
historical `status=error` marker, but only after a fresh native snapshot proves
headroom; local quarantine, hard limits and failed quota probes still block
activation.

After enabling the plugin, refresh CPA Management Center and open **插件 →
Codex 额度调度**. The plugin management list uses the same display name and the
stable ID `codex-quota-scheduler`. The dashboard shows the current account,
5h/weekly remaining quota and resets, daily weekly budget calculated with minute precision, freshness and warmup
records. Its 15-second refresh reads the existing cache without upstream or
model requests. Opening or refreshing the panel does not change settings.

Daily operations are available directly in this panel; no JSON/YAML editor is
needed after installation:

- **账号与额度**: choose a current account, restore automatic selection, and
  clear one or all local cooldowns with confirmation.
- **调配设置**: edit switching policy, weekly budgeting and default/per-account
  plans, including **均衡并发** (`balanced`) for simultaneous account use. Set
  **限制每凭据并发**, **每凭据最大并发**, and **并发满时最长等待** here. The
  default 5h policy remains zero reserve and hard-limit/429 handoff.
- **预热管理**: enable/disable warmup, select its model, set spacing and daily
  limits, view cycle confirmation, and unblock failed retries. Unblocking does
  not erase confirmed cycles or bypass cooldowns and budgets.
- **连接与高级**: edit polling, cache freshness, recovery timing, CPA connection
  paths and advanced scheduling parameters using labeled controls.

One draft survives tab switches and quota refreshes. **保存并应用** validates the
complete resulting settings, PATCHes only edited fields through CPA, then checks
both saved config and effective runtime values. **放弃并重新读取** discards the
draft. A pre-save comparison detects changes from other pages; CPA has no atomic
compare-and-swap API, so avoid simultaneous edits to the same field. Ambiguous
writes are read back rather than automatically resubmitted. Plugin installation
and host-level enable/disable remain in CPA's plugin list.

The standalone resource entry is `/v0/resource/plugins/codex-quota-scheduler/open`.
It serves static assets only; quota data remains behind CPA management
authentication. The page reuses a remembered CPA login only when its API origin
and path match this server. Otherwise it asks for a management key, held in
page memory, or remembered for 24 hours when the login checkbox is selected
(selected by default). Keys never appear in links or public resources. Both current
encrypted and scoped CPA storage formats are supported. No sidecar is needed.

UI authentication and settings regressions: `node --test web/*.test.mjs`.
Linux release assets use the Debian 12 glibc baseline for CPA compatibility.

## Per-credential concurrency (CPA v8.0.4+)

Concurrency protection is enabled by default: 2 executions per CPA Codex credential,
with a maximum queue wait of 10 seconds. Requests and synthetic warmup share
slots. Distinct conversations may use different available credentials; a busy
sticky conversation waits for its bound credential. The panel shows actual active
executions separately from predicted quota debt. When the bounded wait expires,
CPA returns an explicit busy response rather than exceeding the credential cap.

Distinct credentials have independent caps even when they belong to the same
account, workspace or user. AuthID and auth_index representations of the same
credential share a cap. Existing `account_concurrency_*` / `account_max_concurrency`
configuration keys remain compatible and now explicitly apply per credential.
Status reports `scope: "credential"`, `max_per_credential` and `credentials`;
`max_per_account` and `accounts` remain identical wire aliases for older clients.

Slots use CPA's native request lifecycle ID and terminal callback. Streaming,
success, rejection, failure, cancellation and sequential retries retain/release
only their own slots; elapsed time alone never releases an active stream.
Background worker quiescence during an in-place reconfigure does not invalidate
verified foreground execution lifecycles. Unloaded plugin generations leave
native selection and current-generation request headers alone; exact terminal
callbacks still release their existing stream slots.
If CPA changes plugin generation between before-auth and credential selection,
after-auth admission recovers the native RequestID and selected credential before
upstream execution. This uses the same bounded FIFO and concurrency cap; missing
native IDs or credentials still fail closed, and terminal callbacks release slots.

Changing the limit or toggling it preserves existing in-flight counts; lowering
the limit drains existing requests before new admission. Native mixed-provider
routing stays with CPA, and Codex selection is admitted after credential selection.
Other providers are unaffected. Missing native lifecycle correlation fails closed
for Codex when protection is enabled. This release requires CPA v8.0.4 or later
for concurrency protection; older hosts must disable the concurrency setting.

Weekly daily budget is computed at minute resolution using a confirmed reset even when the remaining quota is
100%. Full-cycle provider placeholders retain the 7-day fallback. The rate can
exceed 100%/day when a reset is near: it describes a spending pace before the
reset, not a new daily quota. The rate is the credential's own remaining weekly percentage divided by exact
remaining minutes (including fractional minutes); only the final minute is
bounded to one minute. The panel displays the daily equivalent (minute rate × 1440)
as `% / day` with six significant digits. The management API exposes `weekly_budget_percent_per_minute` while retaining
`weekly_budget_percent_per_day` as a compatible conversion. Cached quota
observations are reused; this calculation adds no upstream quota probes.

## Dependencies

Only CPA is required. The plugin reads CPA's authenticated auth-files inventory
and queries upstream quota through CPA's authenticated api-call endpoint.
CPA resolves the auth index, substitutes $TOKEN$, and applies its proxy policy.
Quota and warmup requests use CPA's `$TOKEN$` substitution rather than extracting
an upstream token. The expiry diagnostic separately reads credential JSON through
`host.auth.get`; when `auth_expiry_auto_repair` is enabled, a narrowly verified
opaque PAT can have its stale top-level expiry removed through CPA's authenticated
auth-file upload API. OAuth/JWT expiry is never rewritten. Credential documents
stay on the diagnostic stack and are not persisted in plugin state or logs.
See [the exact permission requirements](CPA_PERMISSIONS.md).

The default endpoint is https://chatgpt.com/backend-api/wham/usage.
The quota_url option can select a trusted alternative implementing the same
native schema. Custom providers without that schema cannot supply fresh quota;
the plugin never invents their percentages.

No external quota service, login session, cache database, refresh queue, pricing
endpoint, or external quota-service password is used.

## Setup and migration

Use SERIAL_CONFIG.example.yaml. Configure cpa_management_url and mount the
cpa_management_key_file; the CPA process/container must reach that address.
Remove the former external-service URL/password configuration and secret mounts.
Unknown legacy YAML fields are ignored and never activate a legacy path.
Retain state.json and generation files to preserve bans and serial history.

## Polling and cache

- Inventory is checked every refresh tick. Disabled/deleted credentials are
  removed from the cache. Temporarily unavailable accounts remain observable
  so cooldown recovery does not require a generation request.
- The active account uses refresh_interval (30s); standby accounts use
  quota_refresh_cooldown (2m). Up to quota_refresh_batch (8) queries execute
  sequentially per tick, active first and oldest attempts next.
- In balanced mode, recently used healthy accounts use a one-minute cadence
  with the default settings; idle accounts use two minutes, and near-depleted
  accounts return to 30 seconds. Overlapping refresh calls are coalesced.
- Recent response quota headers can defer a redundant query, but cannot renew
  the native snapshot. A full probe remains due within the standby interval or
  half the freshness limit. Errors, near-exhaustion, and resets retain their
  independent probe/backoff rules.
- Backoff is per account/auth index and persists across reloads. Failures double
  the interval up to 30 minutes; a longer Retry-After wins. Authentication and
  permission failures wait at least 30 minutes.
- Relative reset values are anchored once per observation. Cache reads never
  move reset timestamps. Older polls cannot replace newer header observations.
- Fresh hard-limit evidence remains effective even if a sibling window is stale.
- State atomically persists quota snapshots, poll guards, bans, serial selection
  and warmup records. Query errors are short codes, never private response bodies.

The native rate_limit primary/secondary windows are classified by duration.
Feature/model-scoped additional limits are not treated as account-wide limits.
The former external pricing and window-cost calibration are no longer available;
serial remains the default and pacing retains built-in cost estimates.

## Routing and recovery

### Unattended 5h quota continuity

Quota continuity is a pre-execution gate shared by this plugin and the compatible
CPA host integration in [integration/](integration/README.md). Updating the plugin
alone does not add long waits to an older CPA host. The dashboard distinguishes
configured continuity from an actually observed host continuity check.

The host offers current, model-compatible credentials before its cooldown filter.
The plugin immediately advises whether to proceed, pace, or wait. The host owns
the cancellable wait and rebuilds candidates on each check. A fresh complete native
response confirming a weekly window without a 5h window allows that credential to
continue when other credentials exhaust their 5h quota. Missing data, failed probes
and manual reporting exclusions do not establish absence of a 5h limit. A newer
complete response also removes older 5h restrictions; newer or simultaneous 5h
response-header evidence remains authoritative.

When all otherwise eligible credentials are blocked by a confirmed 5h window, the
host can wait for recovery and reassess. A passed reset time triggers observation,
not an invented refill. Weekly/monthly limits, auth failures, disabled credentials,
model eligibility, explicit pins, quarantine and credential concurrency still apply.
Pacing uses fresh observed consumption and recent completed requests to spread
execution before the 5h pool runs out. Insufficient measurements leave pacing
inactive; a usable weekly-only credential avoids 5h pacing.

The allocation panel exposes `continuity_enabled` (default true),
`continuity_pacing` (default true), `continuity_max_wait` (default `6h`, range
`1s`–`24h`) and `continuity_poll_interval` (default `30s`, range `1s`–`5m`). The
maximum wait is one total request budget including pacing; reassessment cannot
extend it. Quota checks retain the existing polling and failure backoff policy.

Compatible streaming handlers send SSE comments while actually waiting so an idle
connection can remain open. Client cancellation and absolute deadlines still end
the request; reverse proxies and clients must permit the intended total wait.
This gate never replays an already emitted response or tool call. See the host
integration notes for the exact supported CPA version, protocol coverage and tests.

Recovery admission is serialized independently of the ordinary concurrency
setting. The gate is per credential and auth index. A common upstream account
ID can represent a shared workspace and does not establish a common user's
quota, so it does not join independent credentials. A 5h exhaustion observation, including one learned from a
quota query before any model 429, keeps a recovery requirement. A reset time or
positive quota query does not release every waiting request: one request first
tests recovery, and successful completion releases normal traffic. The final
after-auth check also covers native scheduler fallback. When every candidate is
already held by a confirmed recovery guard, an explicit scheduler rejection
prevents native fallback from bypassing that guard; the compatible host retains
its confirmed-429 wait path. A healthy weekly-only
credential remains independently available.

The 30-second continuity check evaluates shared state; it does not send a model
request. Quota queries are coalesced and retain their per-credential backoff.
Explicit upstream `Retry-After` is never shortened by a smaller reset time or
`max_ban`; repeated failed recovery attempts extend local backoff. Cancellation
does not count as a successful recovery. Requests already sent before a 429 is
observed cannot be recalled, so this prevents new dispatch after that signal
rather than promising that no concurrent in-flight request can also return 429.
The v8.0.44 host imposes a ten-second minimum quota cooldown; recovery also
honors that floor with a small safety margin. `fallback_ban` applies when no
usable upstream reset or retry deadline exists, rather than adding fifteen
minutes to a known short deadline.

Select **均衡并发（会话粘性）** in the panel to distribute new conversations
across accounts. Turns, tool calls, model changes and concurrent requests within
one conversation stay on its eligible account; different conversations can run
on different accounts simultaneously. New conversations receive weighted shares
based on plan capacity and available budgets. Existing installations keep their
configured mode until it is changed in the panel.

CPA's plugin scheduler runs before its native affinity selector, so the plugin
owns the conversation bindings in both serial and balanced modes. It consumes CPA's `canonical_session_id` and
`caller_scope`, with native session/thread headers as fallbacks. A known CPA
`parent_session_id` can seed a child binding without coupling later failovers.
No other plugin is required. Per-request IDs are never used as conversation IDs.
Requests with no session identity remain individually balanced and are counted
in the panel; clients must supply a stable session/thread identity for affinity.

The panel's **会话绑定空闲有效期** (`sticky_seconds`, default 1500 seconds) renews
on requests and matched completions; a tracked in-flight generation does not
expire as idle. Set it to 0 to disable affinity. Better relative quota, plan
weights, or temporary budget rankings within the same quota pool never preempt
an active conversation. A weekly-only fallback binding yields to usable 5h
quota according to `window_order`. With `reset_weighted`, an existing fallback
conversation that was active within the last five minutes can stay on its
confirmed eligible weekly credential for up to five minutes from its first
deferred handback. Later turns do not extend this deadline. The continuation
still needs a free slot and an atomic weekly reservation. With
`weekly_only_priority_window` set to 1h–24h, reset weighting first tries
confirmed weekly-only credentials in that final window for unbound sessions.
Among credentials that can reserve the whole request, the earliest reset and its
neighbors (within 5% of the remaining time, up to 30 minutes) get first choice.
Within this group, the target pace is spendable weekly quota per hour until reset,
with a minimum denominator of 30 minutes. A flexible turn goes to the account
with the lowest recent work plus half its estimated cost, divided by that pace.
Recent work includes pinned and sticky turns and decays by half every 30 minutes.
Completions correct the original estimate. Failed or cancelled undispatched turns
release it. Status reports the pace as `selection_priority.weekly_deadline_units_per_hour`
and recent work as `balanced_accounts[auth_id].recent_weekly_work_units`.
The next unpinned turn of an idle 5h conversation can also use this tier once
the cache age bands have passed (50 minutes since activity by default). A
running turn or a source in its own final weekly window keeps its preference.
The replacement must be able to admit the request. The conversation then
stays on its usable urgent weekly credential even if the former 5h quota
recovers. `balanced_weekly_cold_migrations` counts these elective moves.
Selection still requires an atomic reservation; if the account is busy or
cannot reserve quota, other eligible credentials can serve the request. Set
`0s` (the default) to keep only proportional catch-up. A
configured quota switch threshold, hard quota limit, quarantine/429, unavailable
credential or incompatible model allows failover and rebind the conversation to its replacement. Explicit account
pins remain isolated from ordinary conversation bindings. An already emitted
stream cannot be transparently replayed by this selection change.

All selectors first exclude hard-limited/quarantined accounts. With the default
`window_order: [5h, weekly, monthly]`, new sessions and eligible handoffs consume
usable 5h quota before weekly-only backup credentials. Within each pool,
confirmed active windows with the earliest reset come first, followed by dormant
placeholders and unknown reset times. Weekly budgets, plan weights and soft
weekly reserves cannot invert that pool/deadline order. Explicit soft handoff
thresholds and hard limits remain authoritative. Existing conversations retain
their eligible credential; this is a placement priority, not stream migration.

Balanced mode uses smooth weighted work accounting within an equal-priority
group, with weight approximately
`plan multiplier × 5h remaining fraction × 5h deadline factor × weekly factor`.
The confirmed active 5h deadline factor is `300 / max(1, minutes until reset)`;
dormant placeholders use 1. The weekly factor is the remaining fraction for
`weekly_remaining`, or the minute budget normalized to a full-week rate for
`sustainable`. Remaining fractions have a 0.01 scheduling floor; this changes
relative share without reserving 5h capacity. The weekly reserve is a preference
within equal deadlines; it cannot spend weekly-only backups before usable 5h
quota. Failed atomic admission tries the next priority group without bypassing
reservations for the rejected group. Account-specific pins remain respected.

Every pick immediately debits estimated work under one lock so concurrent
requests cannot all choose a stale best score. Completion token costs correct
that estimate with bounded debt; cost estimates never mark quota exhausted.
The host ABI has no shared selection/completion request ID, so outstanding work
is labeled an estimate and unmatched/expired completions cannot debit new work.
Short-lived fairness history resets on reload. Hashed conversation bindings
(up to 8192) persist on creation/failover and renew through regular state saves,
alongside quota/bans/warmup history. The cache expires idle entries and evicts
the least recently used entry at capacity. Balanced mode postpones optional warmup while foreground requests
are active and for a one-minute quiet interval. These controls reduce redundant
traffic and bursts; they do not guarantee avoidance of upstream risk controls.

The following settings apply to the retained **串行调配** mode:

Both `serial` and `balanced` expose the same weekly allocation control in the
panel and retain the existing `serial_allocation_policy` configuration key:

- `sustainable`: weekly remaining quota divided by the time until reset, with
  a one-minute horizon floor and the existing placeholder-reset handling.
- `weekly_remaining`: weekly remaining fraction, without reset-time weighting.

Balanced routing combines this weekly weight with plan capacity and the remaining
5h fraction, distributing estimated work within the same quota pool and reset
priority group. For equal confirmed 5h deadlines, 40% weekly remaining with one day until reset versus 80% with
seven days until reset gives weights of 7:2 in sustainable mode and 1:2 in
weekly-remaining mode. Live reservations and settling debt refine the ADQ weights.
Credits commit only after a successful reservation; failed admission never
falls through to unreserved routing. Existing sessions keep their credential
when this policy changes, and all modes retain the per-credential concurrency gate.

Each identified session keeps its own committed credential in both serial and
balanced modes. A new session is ranked independently; threshold crossing or
actual unavailability allows that session to hand off. Changing quota priorities
or another session's primary does not migrate an existing binding. Requests
without a session identifier retain the global serial primary.

Default `serial_allocation_policy: sustainable` respects hard limits and quarantine,
quota pool and reset-deadline priority, then ranks equal-priority peers by
`(weekly remaining - weekly reserve) / minutes to reset`.
The exact time remaining is recomputed on each decision, so unchanged cached
quota earns higher priority as its confirmed reset approaches. The denominator
is bounded below by one minute; unused placeholders use a full week.
With equal reset times, 80% weekly outranks 40%. With 40% resetting tomorrow and
80% resetting in six days, the former has more spendable budget per minute.

For serial requests without a session identifier, proactive budget handoffs
require a 20% relative advantage, two distinct fresh
weekly readings of **both** accounts, and a 5-minute primary hold. Configure
`serial_budget_rebalance_percent` (0 disables budget preemption) and
`serial_weekly_rebalance_min_hold` (1m-24h). `weekly_remaining` retains the earlier
raw percentage policy and its 10-point `serial_weekly_rebalance_percent` control.
Cached reads, failed polls and mismatched auth indices cannot confirm a switch;
late completion headers cannot override stricter fresh probe evidence.
The quota endpoint exposes `serial_weekly_rebalance` and the committed reason
`weekly_budget_rebalance`, with the comparison metric explicitly labeled.

Default `serial_5h_handoff_mode: 429_only` and `reserve_5h_percent: 0` use the
observed 5h capacity without an early reserve handoff. Reaching 98% or 99% used
alone keeps the current account; a confirmed hard limit, disallowed state or
upstream 429 still triggers server-side handoff. All selectors prefer usable 5h
quota and earlier confirmed resets before comparing weekly allocation weights.
Unused moving reset placeholders do not earn deadline priority.
In this mode, 5h availability uses observed remaining capacity times the plan prior;
it deducts neither a configured static reserve nor forecast/cache-age estimates.
Runway diagnostics remain observational and do not change that decision.

To restore the earlier reserve policy, explicitly select `reserve_aware` and set
`reserve_5h_percent: 15`. Two positive native probe increments then enable a
two-minute forecast reserve and observation-age debit. Dynamic reserve is capped
at max(static reserve, 50%). Those optional safety handoffs do not wait for the
budget hold, and drain cannot bypass them. With no safer peer, soft reserves
remain usable; hard limits always win. `serial_soft_continuation: true` separately
restores the earlier session continuation past a soft handoff.

Each credential tracks its confirmed 5h reset and cycle generation. Weekly
bootstrap and the first 5h generation can activate immediately. From the second
generation, optional idle warmup is placed into persistent 15-minute phase slots
across the 300-minute window, preserving one immediately activatable credential
when every confirmed window has ended. Foreground requests always bypass that
local warmup delay.

The account table exposes the actual placement priority and sorts quota groups
by the same pool/deadline rules. `selection_priority.rank` describes a group,
not a promise that a busy, pinned, or already-bound request will use that account.
Nested `rate_limit_reset_credits.available_count` (and the legacy flat
`rate_limit_reset_credits_available_count`) is shown as official available reset
credits. Available, unexpired cards explicitly supported by the current plan
are counted separately. The usage endpoint's `applicable_available_count` is
retained as diagnostic metadata, not interpreted as redemption permission:
it can be zero while CPA's native panel allows a reset from the credit list.
Each card's official
expiry is fetched through the native reset-credit list and displayed in GMT+8;
list reads are cached for at most 15 minutes. Missing counts are unknown, not zero. The local
`observed_reset_count` is `cycle_generation - 1`: observed 5h transitions in the
current weekly epoch, excluding missed cycles and the first observation. It is
not official remaining reset credits and never raises selection priority.
`reset_credits_auto_use` is **off by default**. Opting in permits one real native
redemption near the earliest expiry, by default `10m` beforehand (configurable
from `1m` to `24h`). Identity, fresh available-card details, plan support and already-used
quota are rechecked; the feature does not generate model text. The upstream
selects the card to consume, and the plugin verifies the earliest card vanished.
A durable, generation-fenced journal and unique `redeem_request_id` prevent
replaying a write after timeout, crash or reload. Unknown outcomes stop further
automatic spending for that account and require administrator review. Confirmed
redemptions only retry read verification. Preserve `state_path` and its
`.reset-credits.json` sidecar during upgrades, rollback and migration. The service
must be running; unsupported/custom adapters, provider restrictions or outages
can prevent redemption. See [permissions](CPA_PERMISSIONS.md) and the
[Chinese configuration guide](README.zh-CN.md#官方重置卡与到期自动使用).

A complete, fresh response with
explicitly absent 5h windows identifies weekly-only backup quota; missing or
stale evidence remains unconfirmed. Announced provider-wide resets cannot be
predicted from a local clock; fresh native observations confirm their effect.

A delayed successful activation with a fresh dormant quota observation can
identify `FIRST_USE_AFTER_RESET` or `FIXED_PROVIDER_WINDOW`; until then capability
remains `UNKNOWN`. Fixed official windows are not relabeled or moved by a local
plan. The panel shows generation, confirmed capability, and the idle warmup
countdown. These plans reduce simultaneous optional activations; they do not
guarantee that every pool can avoid simultaneous exhaustion under sustained load.

Plan priors default to `team_standard`. `plus` and `team_standard` use 1;
`pro_5x` and `team_premium` use 10; `pro_20x` uses 20. The legacy `pro_5x`
configuration key is retained for compatibility and now represents 10x capacity.
Set per-auth overrides in
`quota_account_plans` (highest priority). Otherwise the existing CPA quota poll
automatically maps `team` to Standard (1x), `self_serve_business_prolite` to
Premium (10x), and `plus` to Plus (1x). Missing usage metadata falls back to CPA
`id_token.plan_type`; unknown or stale labels use `quota_default_plan`. Native
`business`, usage-based plans and ambiguous `pro` never imply a fixed tier.
The panel shows the raw upstream SKU, observation source and override status.
See [Codex SKU display mapping](https://github.com/openai/codex/blob/d6489472f3c15e87d2d7763a5fde033545c530f8/codex-rs/tui/src/status/helpers.rs#L99)
and [official pricing](https://developers.openai.com/codex/pricing/). In serial
mode these multipliers compare 5h capacity within a 5% weekly budget band. In
balanced mode they scale each credential's share by its remaining 5h fraction
and the selected weekly allocation policy. They do not establish fixed weekly
capacity. See the official sources, experiments and
limitations in [the allocation study](research/ALLOCATION_RESEARCH.zh-CN.md).

Polling adds no model requests. An entire refresh, including inventory, has a
1–30s budget bounded by `refresh_interval`; each upstream call has at most 10s.
Timeouts retain cache/backoff and stop further dispatch until another tick.

Automatic preemptions update the primary for unkeyed requests and newly placed
sessions. Existing eligible conversations and already-running streams retain
their credential. Manual selection disables proactive balancing and reset-based
rotation. Hard limits still force failover immediately. A local generation count
cannot manufacture a deadline or quota refill.

Percentages balance reported capacity for comparable accounts. They do not
predict demand or establish equal absolute capacity across different plans.
429 recovery still requires one serialized half-open probe; early quota resets
require two strictly newer observations. Generation ownership and warmup leases
prevent superseded instances from committing state or running model warmups.

Optional warmup is disabled by default. It uses only CPA's native
`/v0/management/api-call` with an exact `auth_index` and `$TOKEN$` substitution.
The upstream `/backend-api/codex/responses` path is built in. It reuses the quota
connection settings; no additional plugin, model-router pin, credential-note
marker, or configurable warmup endpoint is required. The call has a 45s bound.
Removed `warmup_execution_mode` and `warmup_sidecar_url` keys are ignored when
reading older configurations and no longer appear in the panel.
Local failures before dispatch use ordinary backoff and are labeled “not sent”.
Timeouts and truncated responses retain uncertain-outcome suppression. An
operator can reschedule an exact failed account in the panel; this preserves
the global attempt ledger and does not clear account bans or successful cycles.

Warmup uses conservative admission controls, separate from client failover:

- The **周期启动 / 5h 轮转** panel has one activation switch. One request
  jointly starts the weekly and first five-hour windows; first-round clustering
  is allowed. Later five-hour cycles stagger automatically, with per-credential
  foreground protection. Real requests always take precedence.
- Native quota deltas feed a separate cadence-aware rotation forecast. Missing
  demand remains unknown and uses ordinary scheduling. Recovery coverage follows
  confirmed resets and weekly backing; an empty phase bucket is not a shortage.
  Same-tier fair-share scores cannot unnecessarily reduce future full-width
  accounts. Forecasts can advance background activation, never reject requests.
- Outcomes persist for seven days, capped at 256 actual attempts, independently
  from retry/deduplication state. Weekly and five-hour sibling records from one
  request are combined in the panel.
- Subsequent idle five-hour cycles use 15-minute slots spread over five hours.
  A missed slot remains due; unknown/fixed provider clocks do not require a
  reanchoring guarantee. Natural calls always bypass the background plan.
  Foreground protection is per credential, so another busy credential cannot
  starve the idle pool. The same credential's running work and waiters retain
  priority even when its configured concurrency limit has spare capacity.
- `warmup_min_interval: 1m` spaces attempts across the entire pool;
  `warmup_max_per_day: 8` caps admissions per account in a rolling 24-hour window.
  Failures count. The ledger survives restarts, hot reloads and manual retries.
- Each recognized quota window must be allowed, above its configured reserve and
  observed within the last 2 minutes (or a shorter `stale_after`). Active serial
  accounts, failed quota polls and changed auth bindings are skipped. A changed
  binding must first acquire its own fresh quota observation.
- State must be writable: admission is persisted before dispatch. Quota and
  quarantine are checked again immediately before execution. A failed commit
  sends no generation request.
- Retryable failures pause only the affected account with exponential backoff
  starting at `warmup_retry_after` (15m), capped at 6h. A longer Retry-After/reset
  wins. Three failures for an account, or a nonretryable auth/policy failure,
  require explicit repair and `POST /warmup-retry` before auto-warmup resumes.
  Changing auth indexes does not clear that block.
- Cancellation, timeout or an unknown outcome waits at least 5h. Reload never
  grants an immediate retry. Completed activation with no reset header retains
  its original window suppression; a moving zero-usage placeholder does not
  justify another generation after 30 minutes.
- An explicit `max_output_tokens` terminal result counts as executed activation
  and awaits quota confirmation. Other incomplete/failed results remain errors.
  HTTP 429 and SSE quota failures enter the same quarantine.

The authenticated quota status includes `warmup_traffic` (rolling attempt count,
hold reason and earliest budget/backoff time), plus each warmup's failure count
and outcome time. A clear traffic hold is only one admission condition. Actual
execution still requires fresh eligible quota. Old state can only migrate the
attempts that the previous version retained.

These controls reduce optional generation traffic. They do not establish an
upstream risk threshold or guarantee that an account will not be restricted.

Transparent recovery of the same streaming request also requires the matching
CPA host pre-output quota failover patch. Use the host patch and configuration
for the exact CPA version: the
[v8.0.52 integration](integration/CONTINUITY-v8.0.52.md),
[v8.0.44 integration](integration/CONTINUITY-v8.0.44.md) and the older
[v8.0.4 / v7.2.152 integrations](integration/README.md) have different bases and
configuration keys. Verify the running host rather than treating installation
of the plugin as proof of host integration. A scheduler plugin cannot replay an
already committed client stream.

## Management and validation

Authenticated routes are under /v0/management/plugins/codex-quota-scheduler/.
GET /scheduler-status exposes windows, freshness, per-account quota_polls, errors,
generation state and serial/warmup diagnostics. Existing bans, serial-active
and warmup management operations remain. The older internal `/quota` handler is
kept as a compatibility alias, but is no longer registered because CPA v7.3.0
uses that path for its native per-auth quota endpoint.

Source syntax is Go 1.21-compatible. Use maintained Go 1.26.10+ and a C compiler
for release builds:

~~~sh
go test ./...
go test -race ./...
go build -buildmode=c-shared -o codex-quota-scheduler.dll .
~~~

Build a .so on the deployment's Linux platform; Windows DLLs cannot load there.
See HANDOFF.zh-CN.md for migration acceptance.


### 插件内自动恢复认证过期标记（v0.3.3）

CPA 会在调度插件收到候选账号之前排除过期认证。某些明确标记为
`credential_kind: personal_access_token` 的非 JWT 长期令牌可能携带旧的
`expired` 元数据，出现“额度充足，但 no auth available”的状态冲突。

插件现在复用现有原生额度查询，通过 CPA 自带的 `host.auth.get`、
`host.auth.get_runtime` 回调检测，通过原生 `POST /v0/management/auth-files`
接口恢复，完整保留代理、前缀和优先级等运行配置，不依赖其他插件，
不修改 CPA 主程序，不要求更换用户请求路径。

- 在“调配设置”中控制 `auth_expiry_auto_repair`，默认开启；关闭后仍显示诊断。
- 只修复明确标记的非 JWT PAT，且只能存在单一顶层 `expired` 字段。
  OAuth、JWT、含刷新令牌或复杂过期字段的认证只诊断，不自动修改。
- 同一认证文件连续两次原生额度认证成功、间隔至少 30 秒且不超过 10 分钟，
  额度可用、账号启用且未冷却，才可移除已过期的 `expired` 字段。
  读取缓存、401/403、429、522 或网络超时均不构成成功确认。
- 查询前后及保存前重新读取认证，发现凭据、索引、文件内容或运行状态变化即停止。
  保存后再次核对。CPA 的原生保存回调不提供跨外部写入者的原子条件更新，
  因此检测到其他写入者反复写回旧字段时，24 小时内不重复修复。
- 写入意图和脱敏结果保存到已有 `state_path`，需要当前持有者及可写状态文件。
  失败或结果不确定后至少等待 30 分钟，不清除真实额度冷却，不额外发起生成或预热。
- 面板显示认证阻断、等待确认、自动恢复和查询网络故障；额度余量与认证状态分别展示。
  本功能修复本地元数据冲突，不保证上游网络或模型服务可用。


### 按需探测与定时恢复（v0.3.4）

“调配设置 → 按需探测额度”默认开启。没有新生成调用时停止周期性上游查询，
面板刷新只读取缓存，不改变快照的观测时间。新调用的探测按已有冷却间隔合并；
初始化、真实周期重置、认证恢复确认以及预热前的必要校验按事件触发。
初始化和恢复事件的普通失败最多自动尝试三次；预热校验继续遵循预热间隔与预算。
空闲缓存仍作为重置前的调度估计参与周额度均衡，但不会被标记成新鲜观测。

权威额度冷却到期后，自动解除已到期的本地限制；仍在限制中的周/月窗口、
没有权威重置时间的临时封禁和在途恢复探测继续保留。计时到期不会伪造上游
快照或新的周期锚点，也不会删除其他周期已成功的预热记录。
预热仍受全局最小间隔、每日预算和周期去重约束；重新导入账号或更换工作区后，
旧的成功记录只说明当时成功，当前周期是否启动以对应额度窗口为准。

### 缓存预算与倒计时（v0.3.5）

按需模式保留尚未重置的周窗口预算估算；自动套餐识别缓存最长保留七天，新的上游结果仍可替换它。面板注明缓存估算并显示额度重置、预热间隔及去重倒计时。倒计时只在浏览器本地更新，不触发额度查询；最早准入时间不是执行成功承诺。

### 每账号预热预算（v0.3.6）

滚动24小时预热上限现在按账号独立统计，历史请求按既有账号归属迁移且不退款；账号失败、结果不确定及人工重试阻止仅影响自身。全局保留单次执行和发送间隔，默认1分钟；已保存的间隔配置仍保留。成功周期去重、原生CPA调用和按需探测不变。面板显示本账号预算及阻塞倒计时。

v0.3.7 修正状态列表的账号索引别名重复，预算列表与账号列表一一对应。

v0.3.8 完成 ADQ-PBS 状态可观测性、Provider 临时故障本地切换与面板倒计时同一轮采集时间修正。

v0.3.9 在请求完成后保留有界的待确认扣减，避免 Provider 额度遥测延迟时把新会话连续分配给同一账号；运行超过短 reservation 租期的请求仍计入在途消耗，已有会话继续保持粘性。最大周期 reset 现在通过账号池多数复核形成 epoch，为每个账号分别记录自然激活、自动预热、等待或阻止状态；同一 epoch 成功账号不会重复预热，漏查账号会做有限补查。面板同步显示 epoch 覆盖和 5h/周待确认扣减。

v0.3.10 避开 CPA v7.3.0 原生 `/quota?auth_index=` 路由，面板统一读取
`/scheduler-status`。Provider reset 复核会跨有限多轮保留证据，不再因首轮遥测
滞后永久丢失 epoch；新 epoch 中尚未证明已进入新周期的账号继续补查和预热，
旧周期快照不会被误标成自然激活。复核仅在出现真实 reset 证据后临时启动，
最多四轮，不恢复空闲周期探测。
