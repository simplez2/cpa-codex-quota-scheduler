# CPA management protocol compatibility (review candidate; not a release)

This branch is based on scheduler source 0.3.55, commit
`52c191017b74327309b09adb2d7e9b4a292877bb`. It implements **only an isolated
read-only inventory diagnostic** for the v8 management protocol. It is not an
upgrade of the business scheduler to CPA 8.2.0 and must not serve production
requests, be merged into a release, or be used to replace a working deployment.

## Configuration and behavior

The canonical existing legacy configuration ending in
`/v0/management/api-call` is unchanged. It continues using
`GET /v0/management/auth-files` on CPA versions that still support this route;
in particular the historical explicit null-as-empty legacy inventory contract
is preserved. No alternate API-call endpoint is tried automatically. Malformed,
ambiguous, noncanonical or custom-prefixed management URLs are rejected. Custom
reverse proxy prefixes and direct-root endpoints are outside this candidate's
supported configuration.

For a **separate cold-start test instance only**, with inert synthetic data and
no real traffic, configuring the official `/v8/management/credentials` path
selects v8 read-only diagnostics. An explicitly configured
`/v8/management/requests/api-call` path also selects this diagnostic and resolves
only the documented same-origin GET inventory; it is **never** used to POST.
Use no production scheduler state directory or credential material in that
instance. The diagnostic reports an aggregate row count only after successful
whole inventory retrieval, otherwise reports the failure; no inventory record,
key, response body or credential identifier is published by this new diagnostic.

- No generation ownership reservation/claim, old scheduler state load, regular
  quota-refresh loop, targeted request, warmup, credential save, automatic
  credit action or cooldown-reset callback is added to the v8 mode.
- Authenticated GET requests use the operator-configured management credential,
  keep the origin and do not follow redirects. Missing or malformed arrays,
  duplicate keys, explicit pagination/partial responses, oversize successful
  bodies and unexpected URLs fail closed. HTTP errors are classified before
  reading the body. 401, 403, 404 and 429 stop automatic diagnostic ticks until
  deliberate reconfiguration; no version fallback, identity substitution or
  retry through another account. Other failures may be rechecked on the
  diagnostic cadence, not by a targeted request.
- The plugin's usage callback does not record new scheduling evidence in the
  diagnostic. While enabled and attached, the scheduler hooks report an
  unsupported protocol; both request intercept stages return 503 rather than
  admitting traffic. Disabled or detached callbacks do not terminate host
  requests. An exact completion may still drain a previously registered local
  slot.
- Plugin-owned state-changing management methods respond with a conflict; the
  authenticated GET status, settings and existing plugin resources remain
  available. The plugin's settings validation endpoint is pure validation.
  The host's own authenticated configuration PATCH remains available so an
  administrator can correct or disable the test instance. This is not a claim
  that the entire CPA host is read-only.
- Legacy scheduling policy, authorization, identity, limits, retry, account
  selection and existing permission requirements are not expanded. No new
  credential, account rotation, quota-management or model transport is provided.

## Route audit

The upstream tagged [8.1.41](https://github.com/router-for-me/CLIProxyAPI/blob/v8.1.41/internal/api/server_management_v8.go),
[8.1.44](https://github.com/router-for-me/CLIProxyAPI/blob/v8.1.44/internal/api/server_management_v8.go)
and [8.2.0](https://github.com/router-for-me/CLIProxyAPI/blob/v8.2.0/internal/api/server_management_v8.go)
management router registers the authenticated GET inventory at
`/v8/management/credentials`. Actual standalone hosts confirmed that the
legacy GET route is no longer available on 8.2.0.

| Existing responsibility | Upstream route status | Candidate treatment |
| --- | --- | --- |
| GET inventory | v0 auth-files removed in 8.2.0; v8 credentials is officially registered | Read-only diagnostics, not a source of scheduling decisions in v8 |
| Existing targeted quota/warmup/reset-credit management requests | The former built-in api-call is retired; v8 requests/api-call is a different explicit management path | Not migrated; no new POST transport; v8 explicitly unsupported |
| Credential upload/expiry repair | v8 credentials write path is not the historical v0 upload contract | No v8 upload adaptation; legacy helper remains unchanged; v8 fails closed |
| Scheduler plugin-owned management/resource endpoints | Separate plugin namespace under existing v0 paths | Existing paths retained; GET resources/status/settings available, plugin-owned state mutations blocked in diagnostic mode |
| Host-owned configuration and management API | Governed by the host's existing authorization | Not reimplemented or bypassed |

The successful inventory GET cannot prove CPA version, quota availability,
credential validity, upstream entitlement or complete plugin compatibility.
The normal production scheduler therefore remains **NO-GO on CPA 8.2.0**.

## Reproducible synthetic tests

```sh
GOPROXY=off go test -count=1 ./...
GOPROXY=off go test -race -count=1 ./...
GOPROXY=off go vet ./...
node --test web/*.test.mjs
for file in web/*.mjs; do node --check "$file"; done
```

After dependencies have been fetched, the test runs here used deny-by-default
HTTP proxy settings (loopback exempted) and module fetching disabled. Existing
unit tests are synthetic; this branch's new tests distinguish authoritative
HTTP denials from timeouts, check blocking of previously supported targeted
transports in v8, and verify the diagnostic never claims ownership or writes
scheduler data, including across lifecycle callbacks. A child test process
isolates singleton lifecycle coverage from unrelated legacy tests.

The actual-host fixture can be reproduced with
`integration/cpa_readonly_host_fixture.py --host ... --scheduler ... --identity ... --keeper ...`
using the three official linux/amd64 plugin-enabled release binaries, locally
built scheduler and pinned existing companion plugin test assets. It creates
fresh temporary directories, loopback hosts and inert disabled metadata with
no real account, sets nonloopback HTTP(S) proxy destinations to a closed local
port, uses `-local-model`, disables discovery/management panel updates, and
never sends an inference or credential mutation. It does not download,
publish or deploy anything.

Results on linux/amd64 (Go 1.27.5): all 895 leaf Go tests in 969 named results
passed both normally and with the race detector; vet passed. 52/52 frontend
unit tests and JS syntax checks passed. Independent review also repeated five
ABI/lifecycle and four authoritative refusal cases, both normally and with race
detection.

| Official standalone host | Modes exercised | v0 inventory | v8 inventory | v8 anonymous | Three plugins registered |
| --- | --- | --- | --- | --- | --- |
| 8.1.41 | legacy, v8 diagnostic | 200 | 200 | 401 | yes |
| 8.1.44 | legacy, v8 diagnostic | 200 | 200 | 401 | yes |
| 8.2.0 | v8 diagnostic only | 404 | 200 | 401 | yes |

All five fresh-host fixture runs completed. Each had exactly one inert metadata
row, zero targeted quota requests/model calls, both companion UI resources HTTP
200, and three loaded plugins. The v8 diagnostic runs created no scheduler state
or ownership journal. The official standalone health checks returned
`/healthz` 200 and `/readyz` 404 (the latter is not a standalone route).
No production proxy or operational rollout is asserted. The standalone binary
release archive SHA256 values checked were:

- 8.1.41: `184393a5f5496c6745be2cc8724def851edfda3e648e9ca51da33d0f6341dee1`
- 8.1.44: `a9fc5695472932eb976ad43c9a413af4899682e14f9e007c5aec381714c04f91`
- 8.2.0: `e8cab3bb4478fbc44ada97e7573e4490646943543eb53a21facde8c96b6ccd4a`

No binaries, local configuration, keys, user data, runtime cache or logs are
included in this source-only change. There is no release/version bump,
production deployment, tag, or replacement of existing native management
policy. Full business compatibility requires separate legitimate supported
interfaces and verified authorization.
