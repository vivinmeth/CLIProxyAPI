# CLIProxyAPI (tokenmaxx fork)
Kind: code · Shape: single · Stack: go · Git mode: trunk

`vivinmeth/CLIProxyAPI`, our fork of `router-for-me/CLIProxyAPI`: the Go proxy behind the
tokenmaxx home proxy. `AGENTS.md` is upstream's file and its rules still apply (gofmt, build
check, translator and payload rules); this overlay adds the fork's rules and wins where they
conflict. It stays a separate file so upstream merges don't conflict.

## Map

Work happens in the `CLIProxyAPI/` submodule of the umbrella repo
`~/workspace/vivinmeth/repos/tokenmaxx-proxy`. Its `AGENTS.md` and `wiki/` hold the machine,
ports, Dokploy and secrets; read `../AGENTS.md` before anything that touches deploy or prod. The
separate clone at `~/workspace/vivinmeth/repos/CLIProxyAPI` is parked: don't work there
(`../wiki/parked-fork-clones.md`).

**New fork-only code goes under `internal/tmx/`**; keep edits to upstream files to small hooks
(often a `// tmx` line or a `*_tmx.go` file beside the upstream one). Our changes, which must keep
working:

- **`reset-soonest` routing:** `sdk/cliproxy/auth/selector_reset_soonest*.go`, plus wiring in
  `conductor_selection.go`, `service_config.go`, `internal/config/config_types.go`. Within the top
  priority tier: unobserved credentials first, then soonest weekly reset, then already-passed
  resets. It bypasses the scheduler fast path on purpose. Session-affinity bound picks go through
  `tmxBoundPick` (`tmx_admission.go`), which hands other strategies to upstream's
  `pickWithAffinityReservation`. `../wiki/routing-reset-soonest.md`.
- **Request log** (`internal/tmx/requestlog/`): usage-plugin hook → batched writes to Postgres
  `tmx.requests`. Routes `GET /v8/management/tmx/requests[/summary]` in
  `internal/api/server_management_tmx.go`; hooks in `server_management_v8.go`, `cmd/server/main.go`.
  `../wiki/observability-plan.md`.
- **Archive** (`internal/tmx/archive/`, `internal/tmx/capture/`): full exchange capture + session
  ingest. `GET /v8/management/tmx/archive/sessions?counts=false` skips per-session message counts
  for metadata-only callers and returns `messages: null`; absent or true keeps exact numeric counts,
  including zero. Paging and filters are the same on both paths.
  Hooks: `capture.Enabled()` in the request-log gates in
  `runtime/executor/helps/logging_helpers.go`, `sdk/api/handlers/handlers.go`,
  `openai/openai_responses_websocket.go`, `middleware/request_logging.go` (capture reads bodies
  on every route; upstream's matched-route gate limits only request logs); the response writer calls
  `tmxTee`/`tmxSubmit` (`middleware/response_writer_tmx.go`); `internal/api/server.go` registers
  response compression before request logging, so capture sees plain bodies. Keep these when
  merging upstream. `../wiki/archive-ingest.md`.
- **Analytics** (`internal/tmx/archive/analytics*.go`): derived query layer in its own Postgres
  (`TMX_ANALYTICS_DSN`), fed by `tmx_archive.analytics_journal` written in the same transaction as
  ingest/replace/delete and capture. Routes `/tmx/analytics/{status,backfill,search}`;
  `/tmx/archive/conversation` reads from it when the session is extracted. `../wiki/analytics.md`.
  The `tmx.requests` trigger journals a bulk statement (`tmx.analytics_bulk = 'on'`: pricing,
  the billing backfill every start runs) by rows changed: none for 0, a `request` entry each up
  to 5,000, one `requests_truncate` above that; TRUNCATE always queues one (FLT-1216). The limit
  is per trigger event, not per statement: a bulk upsert's inserted and updated rows count
  apart (3,000 + 3,000 gives 6,000 entries, 5,001 + 5,001 two reconciles). Both are correct; a
  future bulk upsert writer that wants at most one reconcile keeps each statement under 5,000.
  Worker config: `TMX_ANALYTICS_EXPENSIVE_TIMEOUT` defaults to `30s`,
  `TMX_ANALYTICS_EXTENDED_TIMEOUT` to `5m`, and `TMX_ANALYTICS_DEADLINE_DEFERRALS` to `3`.
  Durations use Go syntax, must be positive and at most the enclosing `30m` budget; the first
  must be below `30m`. Invalid values use defaults. If extended is no larger than the first,
  it uses `30m`. The cap accepts 1..100. Settings are read once per worker, so restart to apply.
  After its own deadline, an expensive unit retries with the extended budget. On the Nth
  deadline it goes to `failed`, before its selected journal rows are acknowledged. The source
  stays in the archive for requeue. Stops, enclosing budget expiry, other deferrals and unknown
  commits do not count. Raw mirrors keep their existing budgets; full request reconciliation
  has its own (below) and stays outside the cap.
  Counts are per kind/ref in memory, cleared only after successful completion or an explicit
  Backfill replay. Failed refs stay capped across new ingest/capture rows; Backfill queues each
  replay and resets its count under the worker lock. A restart resets all counts. Separate
  durable counts would need journal schema or other DB bookkeeping.
  The session transaction shape is unchanged (per-chunk resume is FLT-1202).
  Parking (FLT-1279): an imported session whose pending work (messages after the prefix
  analytics holds unchanged, by digest) is over `TMX_ANALYTICS_SESSION_PARK_MESSAGES` (default
  `10000`, accepts 1..10,000,000, read once per worker) gets a `failed` row with error
  `parked:size`, and its journal rows are acknowledged: no prefetch, no extraction, no attempt
  used. Two checks hold the cap. First, before any maintenance unit runs, a cheap check from
  counts alone parks a session over the cap by total minus stored messages. Then the session's
  unit reads its message rows once, judges the cap on that set (the exact prefix, every stored
  digest, only when the total is over the cap) inside the unit's own budget, and prefetches and
  writes that same set, so messages ingested after the first check can't slip past it. The size
  is judged even after a ref used up its extraction deadline allowance, before that terminal
  `work:timeout`: over the cap it parks instead. Size judgment never ends a session: any error
  before the verdict (loading the set, the stored count, the exact prefix, or the cheap check; a
  timeout, a server error or a lost connection alike) defers the unit (`not_before` moves on)
  with no attempt and no deadline allowance used, no prefetch and no failed row. A session with
  a parked row is acknowledged again with no new one; a parking unit writes one record, however
  many journal rows it holds. The full backfill leaves parked rows alone, a row the worker parks
  during it included. Only `POST /tmx/analytics/unpark` (`ref=` repeatable, else all parked)
  brings one back: it queues it and grants one exemption from the cap, used up at the next cap
  decision (once the unit's message set has loaded, before any prefetch) whatever follows: a
  deferral, a failure, an unknown commit or a failed acknowledgment. A unit that never reaches
  the decision keeps it; it is never given back, and a restart drops it, so the session parks
  again. Parked rows stay until the session extracts, when the usual cleanup removes them. A
  restart never unparks: the `failed` row, not memory, holds a park.
  Ref records (FLT-1279): the worker keeps one in-memory record per journal ref, and every
  per-ref decision reads it: the deadline count (the cap above), the open size failure (the
  safe cause of its latest unjudged pass, `stage:class[:SQLSTATE]` such as
  `size_read:error:42P01` or `size_check:timeout`, never error text or row data, and how many
  passes), whether a size read used the unit's whole budget, whether its journal entries are
  still queued, and an unpark's exemption. Three writers change it: the unit's work (a size
  verdict closes the size failure; no verdict opens it or carries it on; an extraction past its
  own deadline counts toward the cap), the finalize that commits (completed or parked drops the
  record; a dead-letter or the attempt ceiling leaves it unqueued, keeping the count so the cap
  holds), and an explicit replay (drops it). A record keeps its latest run's journal entry IDs.
  When the primary COMMIT's outcome is unknown (a lost reply, a timeout), the worker reads those
  IDs back: all gone means the COMMIT landed, and the finalize's transition applies. When that
  read fails too, each pass (idle ones included) starts by checking queued records' IDs by
  primary key: a record whose entries are all gone settles from their `failed` rows (a parked
  row or none drops it; any other row leaves it unqueued for the cap). Both reads run on their
  own deadline, `TMX_ANALYTICS_REF_CHECK_TIMEOUT` (default `250ms`, positive Go duration up to
  `30m`), never the pass's budget, so a locked or slow `failed` or journal table delays the
  pass's other work by at most that. Each pass checks at most `TMX_ANALYTICS_REF_CHECK_BATCH`
  records (default `500`, accepts 1..10000), resuming in key order after the last one checked
  and wrapping, so every record is checked within ceil(records/batch) passes. A read error or
  the deadline leaves the batch, and where the next pass resumes, unchanged. A capped run,
  which never works, still marks its record queued, without adding a deadline. A restart drops
  every record, as it always reset deadline counts. A record kept only for the cap lives until
  a replay or a restart; each such record has its terminal `failed` row, so the failed table
  bounds them.
  Stalls (FLT-1279, ruling 930): maintenance units run in three tiers, each in class and
  selection order, while the shared `30m` budget lasts: fresh units of classes that haven't
  stalled in the pass; then fresh units of a class that stalled in the pass (one of its units
  used its whole own budget, in its extraction or its size read), so they wait behind later
  classes but never behind a known staller; then known stallers (refs whose record shows a
  deadline count or a size read that used its whole budget), on the extended budget. A size
  read's stall never counts toward the deadline cap, so it never dead-letters. Status derives
  stalls from the records, so a class's stall clears when its stalled refs complete, park, are
  replayed or are dead-lettered (or after a restart), not when a pass runs its units cleanly:
  a staller whose rerun fails outright stays listed while it stays on the extended budget.
  `/tmx/analytics/status` adds `journal_backlog_by_kind`, `parked_sessions` (distinct parked
  refs; -1 if unreadable), `sessions_parked` (since boot), `session_park_messages`,
  `ref_records` and `ref_records_unqueued` (records held, and those kept only for the cap), and
  `stalled_classes`: per class with queued refs whose record has a deadline count or an open
  size failure, `kind`, `since` (the earliest such ref's first stalled pass while queued),
  `stalled_secs`, `held_units` (those refs), `journal_entries`, `updated` (the latest such
  pass), `deadline_stalls`, `size_unjudged` and `size_causes` (`cause`, `refs`, `passes`), so a
  session whose size can't be judged stays listed, with its cause, until a verdict or a replay.
  A class whose kind holds no journal entries isn't listed.
  Not covered by F1: proxied sessions (`proxy`) aren't size-checked. Their extraction learns
  its message count only by reading and rebuilding the whole request body from R2, so no check
  can run before that read, and their cost is the body, not the pending messages. Raw-class
  (`request`, `exchange`) stalls aren't tracked or shown (FLT-1503).
  `TMX_ANALYTICS_RAW_INTERVAL` defaults to `30s` (positive Go duration, at most `30m`;
  invalid values use the default, read once per worker). After that interval since a raw
  turn finished, the next maintenance-unit boundary runs a raw turn before more maintenance.
  A raw turn (the step's first one too) drains windows of up to 100 ready IDs per raw
  class, each finalized (exact acknowledgments) before the next is selected (FLT-1216 P3).
  The seed window (the oldest IDs, the step's own selection) always runs, as the one window
  did before. When a class filled it (a backlog), a newest window runs first: one
  unfiltered primary-key scan of the newest 1,000 journal rows of any kind (cost bounded by
  that limit, whatever the backlog), filtered in Go to up to 100 ready IDs per raw class.
  It prioritizes the newest ready raw IDs; refs below 100 newer ones of their class, or
  below 1,000 newer journal rows, wait for the oldest-first windows. If it fails or times
  out, the turn uses the seed. After the seed, keyset windows resume each full class after
  its last ID. Both raw mirrors copy the source row's current state (upsert, or delete when
  gone), so this order is safe: older same-ref entries stay and re-copy later. A keyset
  window starts only while the last window completed every unit, fewer than
  `TMX_ANALYTICS_RAW_WINDOWS` windows ran (default `20`, accepts 1..100, read once per
  worker; the newest and seed windows count and always run), and elapsed time plus the
  slowest window so far fits the `15s` raw budget. Any failed, deferred or unknown outcome
  ends the turn. Each selection keeps a fresh `15s` budget, each raw class `15s` and each
  finalization `10s`, all independent of the enclosing maintenance deadline. Units run
  serially without interruption. A session can delay the next raw start by interval + its
  extended budget (`30s + 5m` by default); a raw turn then takes about `15s` in normal
  operation, and up to `110s` if every budget runs out (two selections and the newest and
  seed windows), where one window took `55s` before. Full request
  reconciliation remains one unit: yielding its streaming snapshot could overwrite
  newer raw updates after acknowledgment. It runs first, on its own budget
  `TMX_ANALYTICS_RECONCILE_TIMEOUT` (default `2h`, positive Go duration up to `24h`; invalid
  values use the default; read once per worker), not the enclosing `30m` one, which starts
  after it for the other units (FLT-1216: a 6.56M-row pass outran `30m`, deferred and
  restarted from the top). Past its budget it defers as before. Its exceptional gap is
  interval + its budget, plus raw turn overhead. Whole-table link/attribution refresh
  remains unchanged.
  Opening (FLT-1216 F0, `analytics_open.go`): a failed open is retried in the background
  (5 s doubling to 5 min, ±20% jitter) until it succeeds or the archive closes; the 503 from
  `/tmx/analytics/*` keeps `enabled`/`error` and adds `open` (attempts, last open error,
  failing step, next attempt). The last open error is fixed text, `<step>:<class>[:<SQLSTATE>]`
  (`safeOpenError`): a driver error can quote the DSN, so neither status nor logs format one.
  While `TMX_ANALYTICS_DSN` is set, every journal call site queues its entry even when
  analytics is not open yet, from `Open` on (before the spool replays). Schema setup (`analytics_ddl.go`)
  checks the catalog before each statement, so an up-to-date database gets no DDL, and runs a
  needed one in its own transaction with `lock_timeout = 2s` (a lock timeout is a retryable
  open failure). Views are rewritten as one group only when the fingerprint in `state`
  (`ddl_views:public`, `ddl_views:review`: statement source, the columns of every relation the
  views read, `pg_get_viewdef`) differs. A new DDL statement needs a pattern in `ddlCheck` (or a
  `ddlCustomChecks` entry), else it runs every start; `TestF0SecondOpenRunsNoDDL` fails then.
  The one exception: the `agents_rw` password (`ALTER ROLE … LOGIN PASSWORD`, when
  `TMX_ANALYTICS_AGENTS_RW_PASSWORD` is set) runs on every open, since only a superuser can read
  the stored password to compare; it runs under the same 2 s lock timeout.
  `POST /tmx/analytics/backfill?since=<RFC3339>` replays only archive changes at or after
  `since` (sessions by `updated_at`, proxied sessions by exchange `ts`/`finished_at`, the rest by
  `ingested_at`) plus deletes found by absence, and every archive exchange the analytics mirror
  lacks, whatever its time (`recoverAbsentExchanges`: a keyset walk over `trace_id`, 2,000 keys a
  page; exchanges are insert-only, so absent is exactly what to copy, and a spooled exchange
  keeps the time it ran). No exchange enters the mirror while the proxy work it owes exists
  nowhere: each page journals an `exchange` entry per missing key, copies, then queues the
  proxy sessions and deletes those entries in one transaction, and `since` also queues the
  sessions of pending `exchange` entries; the full backfill queues its proxy sessions before
  its copy. It skips the request reconcile, the trigram index drop and the
  `failed` replay. Without `since` it is the full backfill; an empty or zero `since` is a 400.
- **PR ingest + review verdicts** (`internal/tmx/archive/pullrequests.go`, `analytics_prs.go`,
  `review.go`; routes in `internal/api/server_management_tmx_review.go`): PRs stored raw and
  versioned in `tmx_archive.pull_request*`, extracted to analytics `prs` / `pr_*`.
- **Reset credits** (`internal/tmx/resets/`): `GET /tmx/resets`, `POST /tmx/resets/poll`,
  `GET /tmx/resets/history`, `POST /tmx/resets/redeem` (verdicts in `verdict.go`; routes + contract
  test in `internal/api/server_management_tmx_resets*.go`; helpers in
  `handlers/management/tmx_resets_backend.go`; hook `sdk/cliproxy/auth/tmx_quota_signals.go`,
  `Manager.ClearQuotaSignals`). `../wiki/reset-credits.md`, fleet contract
  `../wiki/reset-credits-api.md`.
- **Muse Code** (`internal/tmx/muse/`): `GET /muse-code/models` (`internal/api/server_tmx_muse.go`,
  mounted on upstream's `/muse-code` group in `server_routes.go` in place of upstream's
  `musecode.HandleModels`; upstream's relay keeps `/muse-code/config`, `/search`, `/browser_open`;
  its catalog tests skip via `tmxSkipUpstreamMuseCatalog`, its contributor-model tests via
  `tmxSkipContributorModel`); Meta `response.subscription_usage` passed to Muse clients
  (`meta_executor_stream.go`, `isMuseClient`); harness `muse-code` (`ClientID` on
  `logging.ClientRequestMetadata`, set in `sdk/api/handlers/handlers.go`). Quota signals
  (`muse/usage.go`, `meta` in `sdk/cliproxy/auth/quota_signals.go`) read by
  `internal/tmx/quota/meta.go`, which also polls `/muse-code/key`; Meta prices in
  `internal/tmx/pricing`. Contributor block (`muse/contributor.go`): hooks in
  `sdk/api/handlers/handlers_routing.go` (`handlers_routing_tmx.go`), `sdk/cliproxy/service_models.go`
  (the final exclusion step before aliases, since v8.1.x moved it out of the `meta` case) and the
  top of the Meta executor's Execute / ExecuteStream / CountTokens. `../wiki/muse-code.md`,
  `../wiki/quota-history.md`.
- **Cooldown history** (`internal/tmx/cooldowns/`): append-only `tmx.cooldown_events`, a backstop
  trigger on `cliproxy.cooldown_store`, `GET /tmx/cooldowns/{history,stats}`. Hooks:
  `sdk/cliproxy/auth/tmx_cooldown_events.go`, `// tmx` lines in `conductor_cooldown.go`, start in
  `service_lifecycle.go`. `../wiki/cooldown-history.md`.
- **OpenCode Go/Zen + client rules** (`internal/tmx/opencode`, `internal/tmx/clients`): no Claude model
  reaches a Codex client (hooks: `handlers_routing_tmx.go`, which also wraps upstream's
  `POST /v1/decisions` provider lookup in `tmxDecisionsModelProviders` and passes the request
  context to `providersForExecution`; the model-list handlers, `models_tmx.go`, the spawn-agent
  catalog; upstream tests skip via `tmxSkipCodexToClaude`); Zen hidden from lists;
  OpenCode cost fields in `helps/usage_tmx.go` → request-log columns (`provider_cost.go`), masked
  `auth_label` (`authlabel.go`); `GoUsageLimitError` credential-scoped in the compat executor;
  per-account allowance readings (`tmx.opencode_quota`, `/tmx/opencode/quota`); OpenCode's usage API polled
  per account (`internal/tmx/quota/opencode.go`, routing signals `X-Tmx-Quota-*` in
  `tmx_quota_signals.go` / `tmx_reset_ranking.go`). `../wiki/opencode.md`.
- **Image generation / Codex ChatGPT mode** (`internal/tmx/codexchatgpt/`): answers Codex's
  ChatGPT-backend calls when it runs with a synthetic ChatGPT login (analytics, empty connectors MCP
  at `/backend-api/ps/mcp`, refresh stub `/backend-api/tmx/oauth/token`); routes in
  `internal/api/server_tmx_codexchatgpt.go` (hook in `server_routes.go`), archive skip
  `middleware.TMXSkipCapture`. Image-limit quota headers (`X-Codex-Active-Limit: imagegen*`) are kept
  out of the credential's coding windows: `sdk/cliproxy/auth/tmx_quota_imagegen.go` (hook in
  `quota_signals.go`); the quota service records them as their own windows (`image_1d`) from the
  response headers on usage records (`internal/tmx/quota/imagegen.go`, a usage plugin; never fed
  to routing). Image request details: `usage.Record.Image` (`sdk/cliproxy/usage/tmx_image_detail.go`),
  set through `UsageReporter.SetImageDetail` (`helps/image_detail_tmx.go`; hooks in the direct
  `/images` paths of `codex_openai_images.go`), stored as
  `tmx.requests.image_detail` (JSONB, NULL on other rows). Harness `tmx-image` in
  `requestlog/harness.go`. `../wiki/image-generation.md`.
- **Durable spool** (`internal/tmx/spool/`, registry `internal/tmx/durability/`): writers that
  can't reach Postgres append to an fsynced spool under `<archive spool volume>/durable/<writer>`
  and replay; refused items go to `deadletter/`. `GET /v8/management/tmx/durability`. New writers
  call `durability.Register(name, fn)`. `../wiki/durability-spool.md`.
- **Panel updater** (`internal/managementasset/updater_tmx.go`, two `// tmx` hooks in `updater.go`):
  the `cpamc.router-for.me` fallback runs only when `panel-github-repository` is upstream's, and
  the release asset download gets a 2-minute timeout and 3 tries. Without it, a slow GitHub download
  after a restart served upstream's panel instead of ours (2026-11-07). `../wiki/ui-ledger-and-releases.md`.

## Done

Go is in `~/.local/go/bin` (often not on `PATH`). Before handing off:

- `gofmt -l` on changed files (`internal/pluginhost/host.go` isn't gofmt-clean upstream; not ours
  to fix), `go build -o /tmp/cpa ./cmd/server`, and `go test` on the packages you touched (e.g.
  `./sdk/cliproxy/... ./internal/api/... ./internal/config/...`).
- Integration tests need throwaway Postgres (`postgres:18-alpine`) DSNs: `TMX_REQUESTLOG_TEST_DSN`,
  `TMX_ANALYTICS_TEST_DSN` (a second database), `TMX_COOLDOWNS_TEST_DSN`, `TMX_COOLDOWN_TEST_DSN`
  (`internal/store`), `TMX_SESSION_BINDINGS_TEST_DSN`; give each its own database and run with
  `-p 1`. Archive pack tests also need `TMX_ARCHIVE_TEST_S3` (a fresh SeaweedFS S3 per run, see
  `internal/tmx/archive/blobstore_pack_test.go`).
- `../scripts/dev-services.sh rebuild` and try the change on the dev backend (:8317).

## Project rules

- **JSON and regexp libraries:** upstream's `AGENTS.md` now requires `github.com/MoeForge/moego`
  (`ojson`, `json`, `regexp`, `base64`) instead of `tidwall/gjson`, `tidwall/sjson`,
  `encoding/json` and `regexp`. Hooks in upstream files and new fork code use moego. Older
  fork-only code under `internal/tmx/` still uses `gjson`/`sjson`, so `go.mod` keeps them after
  upstream dropped them (2026-11-18 sync); port it to moego when you next change it.
- **Main is deployed:** never rebase or force-push it. `git submodule update` leaves a detached
  HEAD: `git checkout main` and `git pull --ff-only` before committing. After pushing, commit the
  new pointer in the umbrella (`git add CLIProxyAPI`) and push.
- **Upstream:** remote `upstream` = `router-for-me/CLIProxyAPI` (add it if missing). Sync by merge,
  not rebase (`../wiki/upstream-sync.md`). Fork-only guidance goes here, never in upstream's
  `AGENTS.md` or `CLAUDE.md`.
- **The analytics `review` schema is primary data** (append-only, written by role `agents_rw` and
  `/tmx/review/*`): never drop it, and never give review tables foreign keys into, or views over,
  public objects (rebuilds truncate and recreate those). Tests: `review_test.go`.
- **Reset-credit claims** are journaled in `tmx.reset_redemptions` before they are sent; keep that
  order.
- **Dev server:** don't start it with `nohup`/`setsid` from your shell (T3 kills the session's
  processes when it ends); it runs as the user service `tokenmaxx-dev-backend`.
- **Git identity** is set locally (`Vivin Meth <vivinmeth@surkyl.com>`); never change global git
  config.

## Tools

| Command | Does |
|---|---|
| `../scripts/dev-services.sh rebuild` | go build here, restart the dev backend |
| `../scripts/dev-services.sh status backend` | service state; logs in `/tmp/tokenmaxx-backend.log` |
| `../scripts/deploy-backend.sh staging\|prod` | deploy pushed `main` (staging first), verify the running commit; runbook `../wiki/deployment-dokploy.md` |

Dev config is `config.yaml` here (git-ignored); dev keys are in `../.dev-keys`. Secret locations:
`../AGENTS.md` § Project rules. Skill: `go`.

Meta refusal breaker (FLT-148): `internal/tmx/refusals/meta_breaker.go` owns process-local state;
`refusal_breaker_tmx.go` hooks Manager result mutation before terminal persistence. Config
`tmx-meta-refusal-breaker` defaults to threshold 2 and window-seconds 3600 (bounds 1..100,
60..86400). A full quiet window rearms future disables without clearing account refusals;
a restart loses breaker history. `/tmx/pool` exposes `meta_refusal_breaker` with a fixed alert.

Upstream sync hooks (FLT-431, v8.1.16): one per-credential refresh lock serves refresh, request-auth
preparation (every provider since v8.1.x, so Meta's mint lock is the same lock) and Meta minting:
`authRefreshLock.mu` is our channel mutex (`tmx_refresh_wait.go`), and upstream's
`lockRefreshContext` waits on it within the request's 30-second refresh budget. Our pool
Retry-After type is `tmxPoolRetryAfterError` (upstream's own `poolRetryAfterError` covers 502/503
reconciliation); `tmxTrustedRetryAfterHeader` caps both. Upstream tests that assert upstream policy
the fork overrides skip through `tmxSkipAccountRefusalPolicy` (auth), `tmxSkipCodexToClaude`
(handlers), `tmxSkipExecutorRefusalLog` and `tmxSkipUsageRequestedModel` (executor). The v8 config
validator allows our `tmx-meta-refusal-breaker` root beside `archive` (`config_v8.go`).

Postgres text (FLT-439): Postgres refuses NUL and invalid UTF-8 in TEXT and `\u0000` in JSONB, and
upstream v8.1.16 joins caller scopes into session keys with NUL. Free text from clients or upstream
goes through `internal/tmx/pgtext` (`Text`, `JSON`; archive's `cleanText`/`cleanJSON` call it) before
it reaches Postgres; don't write a second scrubber. Keys that must round-trip exactly are escaped
instead: `sessionbindings` stores a key holding NUL, invalid UTF-8 or its `~tmx-b64~` marker as the
marker plus base64url, and every other key as it is.

Google entity-not-found 404 (FLT-570): a 404 whose body is Google's generic `Requested entity was
not found.` (RPC `NOT_FOUND`, no model named) starts no model or credential cooldown. Upstream gave
it the 12-hour model cooldown, which took Antigravity's only Neon credential out for every agent
after one bad turn. It is not a request fault: Google also sends it when one account lacks a model
another has, so the request still falls through to the next credential; with one credential, that
request fails. The classifier is `clienterror.IsGoogleEntityNotFound` (`client_error_tmx.go`),
hooked into `isRequestScopedNotFoundResultError` (`conductor_cooldown.go`), never `IsRequestFault`.
A 404 that names a missing model (`model_not_found`) keeps upstream's cooldown. Upstream failure log lines
name the variant the executor sent, with the conductor's candidate beside it
(`model=gemini-4-neon-high candidate=gemini-4-neon-xhigh`; `tmx_upstream_failure_log.go`).
