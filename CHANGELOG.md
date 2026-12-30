# Changelog

## Unreleased

Detached store mode, usage statistics and first billing.

- **Detached mode without JetStream quorum.** When the NATS meta layer loses
  quorum the balancer keeps serving from the last store snapshot (banner
  `store: DISCONNECTED`, admin badge red) instead of stalling; counters fall
  back per node and state re-syncs when the store returns.
- **Usage ledger v2**: per-token rollups per model per hour/day bucket with the
  cached/reasoning parts kept separate, published to the fleet bucket; hour
  buckets live 48 h, day buckets a year.
- **`GET /api/stats`**: the fleet ledger with `window`/`granularity`
  (`24h…365d`, hour/day), `group_by=user,token,model,node,bucket`, exact filters
  and `format=csv`. Admin tab **Statistics** wraps it.
- **Billing**: a price list in the shared store — subscription plans with a
  monthly token allowance, a flat price and per-model overage tariffs
  (prompt/completion/cached/reasoning priced apart, `*` catch-all); users get
  `commercial` (billed) / internal markers and a `plan` name.
  `GET /api/billing?month=YYYY-MM` returns monthly bills per user with the
  included/overage split and per-model detail; `GET|POST /api/admin/pricing`
  reads and replaces the price list. Admin tab **Price list** edits it and
  shows the bills.
- **Admin hardening**: `poll_interval_s` bounds enforced server-side (the raw
  JSON editor bypassed the form), `admin_validate` restores masked secrets
  before checking, creating or reassigning a token to an unknown user is
  rejected instead of producing a `403 user_unknown` dud, and a test now fails
  when a file in `src/static/` is not embedded.
- **Backend dedup**: the admin 401 prologue (26 copies) is now an `AdminGate`
  request-parts extractor; store failures and the "no shared store" conflict
  have one helper each (`store_err`/`no_store`); one token renderer backs both
  token lists in `admin_users`; `stats.rs` reuses `usage::split_rollup_key`
  instead of a private twin. No response shapes changed.
- **Full-code review round (three review passes, fixes across the board):**
  - *Accounting truth*: rollup rows now carry the **user recorded at booking
    time**, so moving or deleting a token no longer rewrites closed periods in
    Statistics/Billing; the publisher skips already-shipped rows, restores the
    dirty set when a publish fails (no lost increments), prunes stale
    `usage.*` windows from the store, and while detached keeps the on-disk
    cache fresh with local counters — a restart mid-outage no longer forgets
    the day's usage. Snapshot seeding prefers the richer row on a tie.
  - *Gating*: when every backend is in its fail cooldown, queued requests now
    wake at the earliest cooldown expiry instead of idling until their own
    deadline; a failed or timed-out lane wait releases the lane it took.
  - *Admin APIs*: `/api/stats` and `/api/billing` accept the admin session (and
    an `admin: true` token) even when the dashboard token is unset — the tabs
    were an endless 401 loop in that config; login/page read the live config
    (`hot()`) instead of the boot one; `month=` outside `YYYY-MM` is a 400,
    not a silent 500.
  - *Store boot*: a configured shared store is retried for 30 s before falling
    back to file mode — after a host reboot the balancer used to beat its own
    nats-server and come up detached.
  - *Telemetry details*: `vllm:kv_cache_usage_perc` is read as a gauge max
    (sum across labeled series inflated it), the output estimate no longer
    collapses to `None` when only one of chunks/chars was seen, and NATS
    conflict detection matches `wrong last sequence/revision` instead of any
    message containing "sequence"/"revision".
  - *Frontend*: the Statistics tab renders rows against the column set of the
    request that produced them (checkboxes moving mid-fetch mislabeled columns;
    colspan was fixed at 10); add-user/create-token disable themselves while
    in flight (double click created two tokens); the user toggle no longer
    throws before the first load; the dashboard's 30 s board refresh no longer
    reloads an unchanged board (flicker, and tab-only layouts were reset to
    defaults), and choosing a board pins it; a failed login with a non-JSON
    error page says `HTTP <status>` instead of "wrong password".
- **Second review round (live incident + code):**
  - *Startup / store*: the NATS retry loop now really falls back to file mode
    after the last attempt instead of looping forever; reconnect replaces the
    cached snapshot from the bucket (revoked tokens/deleted keys no longer
    linger after a detached outage); cached outage accounting is merged into a
    recovered snapshot and repaired rollup keys are valid KV keys; rollup rows
    restored from the cache are marked dirty so they are republished; the
    cache file uses a unique temp name so concurrent writers cannot corrupt it.
  - *Lanes*: fleet counters carry unique per-request holder ids (`<instance>|<seq>`) —
    a compensating release after an ambiguous timeout/error removes exactly
    its own lane, never another live request's; the sweeper re-checks a
    heartbeat right before removal, and the heartbeat is written before the
    first sleep so a freshly booted instance cannot leave unowned lanes.
  - *Secrets / auth*: `store.password` and shared-store `settings` secrets are
    masked in the admin; sessions are bound to the password that created them;
    `admin: true` tokens honour their user's enabled flag; `/api/stats` and
    `/api/billing` no longer open to anonymous callers when an admin password
    is set without a dashboard token; clearing a secret in the shared settings
    clears it in `hot()` too.
  - *Validation / stats / billing*: all duration settings are bounded before
    `Duration::from_secs_f64` (no panic on huge finite values); cooldown sleeps
    use `saturating_duration_since`; token backend allowlists are validated;
    CSV cells neutralize formula prefixes and quote CR/tab; statistics windows
    no longer include an extra bucket and `granularity=day&window=24h` returns
    one day, not seven; future billing months no longer charge base prices;
    own-node rollup comparison uses the same key slug as the ledger publisher.
- **Third review round (remaining limits closed):**
  - *Closed-month billing freeze*: the publisher (and any admin edit of the
    price list / a user's plan or commercial flag) writes `billing.<YYYY-MM>`
    with the month's price list and user terms before they can change; billing
    for a closed month reads that frozen snapshot, so later price/plan edits no
    longer retroactively re-price closed months. Existing months with ledger
    rows are frozen on the first tick after upgrade. `/api/billing` reports
    `frozen`, rejects months whose first day is older than the 400-day rollup
    retention (a 400), validates user plans against the price list, and clamps
    configured prices/rates to finite values ≤ 1e9.
  - *Token reassignment attribution*: rollup rows are keyed by a fifth KV
    segment with the booked user slug (and the local key carries a user
    suffix), so a token moved to another user mid-day/hour starts a new row
    instead of billing the new owner's requests to the first user. Pre-existing
    four-segment rows are migrated on the publisher's first pass (new key
    written, legacy key deleted).
  - *Retention / dead-node cleanup*: expired rollup rows are pruned for every
    node (a decommissioned node no longer keeps its ledger forever), and stale
    `usage.<node>.<token>.<window>` legacy rows are pruned fleet-wide, not only
    for the sweeping node.
  - *Admin CAS*: settings, users, tokens and backend enable switches now use
    compare-and-swap read-modify-write against the KV revision (`update_settings`,
    `update_user`, `update_token`, `update_backend`) with retry on a conflict,
    so two admins/nodes changing different fields of the same document no
    longer lose each other's edits; `sync_config` preserves concurrently
    changed host-only settings inside the same CAS loop.

## 0.3.0 — 2026-12-19

Live slot capacity, repository rename, English/Russian documentation, and
release packaging.

- Slot capacity is no longer stored in config or the shared NATS store
  (`default_slots` removed). The balancer reads engine telemetry live: Strata
  and Inference Server `concurrency.requested`, vLLM KV concurrency or exact
  sidecar `engine_slots`, and MTPLX `scheduler.config.max_active_requests`.
  Context-slot rules are clamped to current capacity, and legacy KV entries
  are cleaned on the next admin save.
- The repository and Forgejo/GitLab projects are renamed from
  `strata-balancer` to `inference-balancer`; GitHub mirror added at
  `demlabs-net/inference-balancer`.
- README reviewed and kept as default English documentation; full Russian
  translation added in `README.ru.md`; anonymized interface screenshots added
  under `docs/screenshots/`.
- UI text and placeholders default to English with generic demo names.
- Debian packages and release archives added for x86_64 and arm64.

## 0.2.3 — 2026-12-10

Per-model lane limits: a fleet default and per-user / per-token overrides.

- **`settings.model_lanes`** (`{model: lanes}`) and
  **`settings.model_lanes_default`** set the maximum number of concurrent
  requests one user may hold to a model; a user's `model_lanes` map overrides
  the fleet value (`0` removes it), and a token's map is tighter still.
- **`settings.model_lanes_total`** (`{model: lanes}`) and
  **`model_lanes_total_default`** are the fleet ceiling for the model itself,
  all users together — a separate counter (`m:<model>`), not a per-user value.
- Lanes are admitted by CAS and held by the response body (`LaneBody`), so a
  streaming answer keeps its lane until the last byte and a client disconnect
  releases it. A request over its cap **parks in the proxy queue** until a lane
  frees (one deadline shared with the backend-slot wait); a queue timeout ends
  it with `504 queue_timeout`.
- A lane release wakes a waiter (the same `Notify` as a freed backend slot).
- The per-token `concurrency` limit got the same treatment: it is the same
  fleet-wide CAS counter (subject `c:<token>`), so two parallel requests on two
  different balancers cannot both pass a limit of one, and the slot is held by
  the response body (a stream no longer frees it at header time).
- A lane release is published on `ib.lanes.released`; every balancer wakes its
  parked waiters immediately instead of waiting out the poll interval.
- `settings.lane_store_policy` makes the store-outage behaviour explicit:
  `local` (default) keeps serving with per-node counters and shows an admin
  degradation warning; `closed` parks capped requests until the store returns.
- The config and lane buckets tolerate two nodes booting together: the loser of
  a create race re-reads and joins the winner instead of starting in file mode.
- Anonymous callers in open mode get the fleet defaults, counted per TCP peer
  address (never XFF; behind a local proxy they share one pool); a request
  without `model` also hits the fleet default.
- Model aliases share one lane pool: `model_map` values, and every model an
  engine advertises under one backend `label` (so `auto-big`,
  `qwen3.8-flash-next` and the full name cannot bypass a cap).
- A user update that omits `model_lanes` keeps the stored map; `null` or `{}`
  clears it.
- Counters are **fleet-wide**: each lane is a compare-and-swap update of a
  KV counter in the `<bucket>-lanes` bucket, so the cap is one number for the
  whole fleet. Per-process heartbeats and a sweeper release a dead process's
  lanes; idle counters are pruned with CAS deletes. A NATS outage falls back to
  a local counter (per-node enforcement + a throttled warning). The admin shows
  fleet-wide live lanes per user/token and for anonymous IPs.
- Admin: **Users & tokens → Model lanes — defaults** panel, an **edit** action
  per user, and a `model_lanes` field in the token editor. `POST
  /api/admin/model_lanes`, `model_lanes` in `POST /api/admin/users`,
  `POST/PATCH /api/admin/tokens`. The settings write is preserved by
  `sync_config` (a config save does not wipe the caps).
- 106 unit tests (lane defaults, user override, fleet total shared by all
  users, token cap, alias pools, anonymous per-IP, parking wake-up and lane
  timeout).

## 0.2.2 — 2026-11-20

Per-node dashboards, token usage by user or by key, and a store-watch bug that
could swallow a write made at startup.

- **Boards are per balancer.** Layouts moved from the fleet-wide
  `dashboard.<name>` to `board.<node>.<name>`, with `board_default.<node>` for
  the default one, so every node keeps its own `main` and its own default; the
  first start after the upgrade copies the legacy layouts into each node's
  namespace. `GET /api/dashboards` reports the node it answered for.
- **Lost-write bug in the store watcher.** `kv.watch_all()` subscribes with
  `DeliverPolicy::New` and replays nothing, so a write landing between the
  startup `snapshot_from_kv()` read and the consumer creation was invisible to
  that node until the key changed again — which is how `board.zeus.main`
  disappeared on zeus while `board.zeus.ops`, written a second later, survived.
  The watcher now replays the latest value per subject (`LastPerSubject`) and
  then follows, which also heals a snapshot cached during an outage. Board
  writes additionally write through to the local snapshot, so a save is visible
  to the next request instead of one watch round trip later.
- **Token usage: `group by user | token`.** The widget aggregates per user by
  default (`N token(s)` in the token column); the `token` mode lists one row per
  key with its hint and forces the token column back on even when a saved
  column set hides it.
- **`GET /api/v0/models`** answers in the LM Studio catalog shape (models as
  `state: "loaded"`), so LM-Studio-native clients and their health checks work
  against the balancer.
- 92 unit tests.

## 0.2.1 — 2026-11-19

Dashboard iteration after the first round of feedback.

- Widgets can finally be removed: `removeWidget(el, false)` kept the DOM (the
  argument is `removeDOM`), and gridstack's header drag swallowed the click on
  ⚙/✕ — now the element goes away and the tools block is out of the drag.
- Tables choose their columns in the widget settings; the chart got palettes,
  a fixed scale, an area fill and a legend.
- New **Token usage** widget backed by `GET /api/token-usage?window=today|month`
  (per user/key requests, prompt, completion, share).
- New **Routing** widget: client → engine lanes coloured by stage (prefill vs
  decode) with per-engine prefill/decode counts, live throughput, slot/KV bars
  and the prefix-cache share. In-flight requests now carry the client
  (`user`/`ip`); Strata engines merge those rows into their telemetry.
- Polish: slot/KV bars, per-engine sparklines, header KPI chips, hover states,
  right-aligned chart series, status colours in the log, one row per request in
  the history (engine telemetry merged with the balancer log).
- Boards are only saved from a visible tab and never mid-load (a background tab
  used to persist a half-built board and flatten the shared layout); geometry is
  clamped, widgets redraw on `ResizeObserver`.
- Token accounting fixes: streaming responses without a final `usage` chunk
  fall back to the chunks the proxy observed (quotas and the usage widget stop
  undercounting), zero-valued usage fields are treated as "not reported", the
  Anthropic `/v1/messages` shape (`input_tokens`/`output_tokens`,
  `message_start.message.usage`, `content`/`delta.text`, `stop_reason`) is
  parsed at all, and a restart no longer resets this node's counters — they are
  seeded from its own `usage.<node>.*` keys, so the fleet total and the daily
  quota survive a deploy.
- Admin: store-aware wording, a Shared store panel, a Fleet peers editor,
  `vision`/`context_slots` in the node editor, tokens grouped by user with
  filtering and in-place editing, clipboard copy with an `execCommand` fallback
  (the admin is plain http), and tables that re-render only when their markup
  changed. `admin_state` reports the live store config, not the file.

91 unit tests.

## 0.2.0 — 2026-11-19

Product release: the balancer becomes a fleet, not a single proxy.

### Shared configuration store (stage 1)

- NATS JetStream KV bucket `ib-config` is the source of truth for nodes,
  tunables, peers, users, tokens, quotas and dashboard layouts; every node
  applies a change in about a second without a restart.
- On-disk snapshot cache keeps a node serving (and tells the admin
  `store: DISCONNECTED`) while NATS is unreachable.
- Empty bucket is seeded from `config.json`; the file stays as bootstrap/backup.
- `store.replicas` sets the JetStream replica count; a single-node NATS is
  detected and the bucket is created with one replica with a loud warning.
- Per-host `local_overrides` rewrite backend addresses that only make sense on
  one machine (containers behind Docker Desktop, for instance).

### Client tokens, users and limits (stage 2)

- `user.<name>` and `token.<id>` entities, `auth_mode: open | token`.
- Bearer / `x-api-key` authentication; only `sha256(secret)` and a hint are
  stored, the secret is shown once.
- Per-token model and node allowlists (glob), per-node `rpm` and concurrency,
  fleet-wide daily/monthly token quotas; explicit `401` / `403` / `429`.
- Request log and dashboard rows carry the client IP, user and token hint.

### Cloud endpoints (stage 3)

- `kind: cloud` turns any OpenAI-compatible vendor API into a first-class node.
- Static `models` catalog for providers without `/v1/models`, `model_map` to
  rewrite the model name at forward time, TCP liveness probe so the node does
  not flicker.

### Widget dashboard (stage 4)

- `/dashboard` is a WYSIWYG board on gridstack.js 14.1.1 (vendored, MIT):
  models, engines, chart, queue, live requests, request history, balancer log,
  cloud endpoints; drag, resize, per-widget settings, palette.
- Several named boards, shared through the store; one is the default for a
  fresh browser.
- Fleet endpoints `/api/fleet/queue` and `/api/fleet/requests`; queue and
  history widgets switch between the local node and the whole fleet, with the
  current node highlighted.
- Peers became a fleet roster: `/health` reports the node name and a node drops
  itself instead of polling its own address.
- Static assets are served `no-cache` with a content ETag, so an upgrade never
  leaves an hour-old script in the browser.

### Packaging (stage 5)

- Multi-stage `Dockerfile` (rust builder → `debian:trixie-slim`, non-root,
  healthcheck) and `docker-compose.yml` with balancer + NATS JetStream.
- `.env.example`, `.dockerignore`, GitHub Actions CI (fmt, clippy `-D warnings`,
  tests, image build, compose validation).
- Secrets in `config.json` are `${ENV}` placeholders: `admin_password` and
  `dashboard_token` are expanded at startup just like `api_key` and
  `store.password`.
- `cargo fmt` and `cargo clippy -D warnings` clean; 85 unit tests.

## 0.1.x

Single-node proxy: hard slot gate, model/context/vision routing, proxy queue,
conversation stickiness, per-node telemetry merge, admin with validation,
backups and rollback, drain on SIGTERM, dashboard with live charts.
