# Changelog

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
