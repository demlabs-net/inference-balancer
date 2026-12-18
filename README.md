# Inference Balancer

**English** · [Русский](README.ru.md)

A least-loaded, model-aware proxy for LLM inference engines, packaged as a
product: one binary (or one `docker compose up`), a shared configuration store
for the whole fleet, client tokens with access control and quotas, cloud
endpoints, and a WYSIWYG widget dashboard.

It sits in front of Strata, our Inference Server, vLLM, LM Studio, MLX-VLM,
HyperQwen, TensorFold, Infernix and any OpenAI-compatible backend — over
HTTP(S), a local Unix socket, or a remote cloud API — and it never sends an
engine more concurrent work than the engine can run.

```
clients ──► balancer ──► engines (live slot capacity, model + context aware)
              │
              ├──► cloud endpoints (9router, OpenAI, any vendor API)
              └──► NATS JetStream KV  (config, users, tokens, usage, dashboards)
                        ▲
                        └── other balancer nodes of the same fleet
```

## Why

Engines slow down sharply when over-admitted: a second request forced into a
Strata batch or a vLLM KV pool stalls every conversation on that card. The
balancer therefore keeps a hard gate — one reservation per slot — and queues
extra requests in the proxy instead of inside the engine. It also routes by
model and by context window: a 512K dialogue never lands on a 131K backend, and
a model request never lands on an engine that does not serve it.

If every backend serving the requested model is **up but full**, the request
parks in the proxy queue and is woken when a slot is released; it is not
answered with an immediate 429/503. Only after `queue_timeout_s` (1800 s in the
production config) does it receive `504 queue_timeout` with `Retry-After`. A
free slot on an engine that serves a different model does not satisfy it.

## Features

| Area | What it does |
|---|---|
| Routing | least-loaded per slot, node priority tiers, conversation stickiness (`x-conversation-id` / `x-session-id` / `x-thread-id`), per-model matching, max-context routing, vision-aware routing (media requests only go to `vision: true` nodes), 400 context-overflow failover |
| Admission | live slot-capacity discovery from engine telemetry, hard slot gate (CAS reservations), proxy queue with timeout and `Retry-After`, vLLM KV gate at 90%, immediate 413 for prompts that fit no backend, 404 for unknown models |
| Backends | Strata and Inference Server (`/v1/status` + JSON `/metrics`), vLLM/LM Studio/MLX-VLM/HyperQwen/OpenAI (`/v1/models` + optional Prometheus metrics), **cloud endpoints** (`kind: cloud`, static model catalog, `model_map`), network or Unix-socket IPC, per-node API key and context override |
| Shared store | NATS JetStream KV as the fleet's source of truth: nodes, tunables, peers, users, tokens, quotas, dashboard layouts; applied live by every node without a restart, with an on-disk cache for NATS outages |
| Access control | `auth_mode: open \| token`; per-token model and node allowlists (glob), `rpm`, concurrency, daily/monthly token quotas (fleet-wide), enable/disable, rotation, one-time secret display |
| Telemetry | per-model and per-node TPS/prefill/slots/queue/hit/KV, live requests, per-request Strata history, proxy-observed prompt/output tokens, TTFT, decode rate, finish reason, hardware merge from `hw_url`, request log with `ip` / `user` / token hint |
| Dashboard | WYSIWYG widget board (gridstack): models, engines, chart, queue, live requests, request history, balancer log, cloud endpoints, **token usage** and a **routing** view (client → engine lanes coloured by stage, with the prefix-cache share); per-widget column selection, chart palettes/scales; per-node named boards stored in the shared store, with a default per node |
| Admin | node CRUD + live probe, enable/disable, drain/undrain, fleet queue and history, **Users & tokens** tab, cloud node editor, raw JSON editor with validation, atomic saves with backups and rollback, diagnostics, audit log, restart |
| Safety | config validation before write, last ten backups, atomic replace, password-only admin login (8 h HttpOnly session), optional dashboard token, secrets never echoed back, admin audit log, graceful drain on SIGTERM for streaming clients |

## Screenshots

The screenshots use demo backends, models and users with anonymized names.

![Inference Balancer dashboard](docs/screenshots/dashboard.png)

*Main dashboard board: live models and engines, routing lanes, proxy queue,
token usage, request history and the balancer log.*

<p>
  <img src="docs/screenshots/admin-nodes.png" alt="Admin — Nodes" width="49%">
  <img src="docs/screenshots/admin-users.png" alt="Admin — Users &amp; tokens" width="49%">
</p>

*Admin: backend nodes with live slot capacity; users, tokens and model-lane
defaults.*

## Quick start

```sh
cp .env.example .env          # set ADMIN_PASSWORD and NATS_PASSWORD at least
docker compose up -d
open http://localhost:20129/dashboard
```

This starts the balancer and a single-node NATS with JetStream. The balancer
seeds the KV bucket from `config.json` on first start; from then on the bucket
is the truth and `config.json` is only a bootstrap/backup copy. The dashboard
is at `/dashboard`, the admin UI at `/admin`.

Reference a secret from the environment anywhere in the config — the committed
file never holds one:

```json
{ "api_key": "${ENGINE_API_KEY}", "admin_password": "${ADMIN_PASSWORD}" }
```

A missing variable leaves the placeholder literal on purpose: authentication
then fails loudly instead of silently sending an empty key.

Without Docker:

```sh
cargo build --release
./target/release/inference-balancer --config /etc/inference-balancer/config.json
```

The systemd unit is `inference-balancer.service`. In file mode, applying config
from the admin writes the file and exits; systemd brings the process back in a
few seconds. In shared-store mode, config edits apply live fleet-wide and only
`listen`/`port` changes need a restart. Stopping is graceful: on SIGTERM the
balancer stops admitting new inference (`503 balancer_draining` with
`Retry-After`), lets in-flight requests finish, then hands off to axum's
graceful shutdown (`shutdown_drain_s`, default 300 s).

## The shared store

Add a `store` section to every node's config; the bucket name, user and
password must match, `node_id` must be unique per node:

```json
"store": {
  "servers": ["nats://127.0.0.1:4222", "nats://10.0.0.11:4222", "nats://10.0.0.12:4222"],
  "user": "balancer",
  "password": "${NATS_PASSWORD}",
  "bucket": "ib-config",
  "node_id": "node-a",
  "replicas": 3,
  "seed_from_config": true,
  "cache_path": "/var/lib/inference-balancer/store-cache.json"
}
```

- Keys: `settings`, `backend.<name>`, `user.<name>`, `token.<id>`,
  `usage.<node>.<token>.<window>`, `board.<node>.<name>`, `board_default.<node>`
  (per-node dashboard layouts; the pre-0.2.2 fleet-wide `dashboard.<name>` is
  migrated into every node's own namespace on first start). Fleet-wide lane
  counters live in a separate `<bucket>-lanes` bucket.
- Any node may edit anything: a change made in one admin applies everywhere in
  about a second (the watcher applies the diff in-process; only `listen/port`
  needs a restart).
- `replicas` is the JetStream replica count for a bucket the node has to
  create: 3 for a fleet (quorum 2 of 3), 1 for a single node. A single-node
  NATS rejects 3; the balancer then creates the bucket with one replica and
  says so in the log.
- With NATS down the balancer keeps serving traffic from its last snapshot (and
  says `store: DISCONNECTED` in the admin); nothing is lost when it returns.
- No `store` section: the classic file mode, everything from `config.json`,
  changes need a restart. Handy for a single machine without NATS.

## Access control

`auth_mode` lives in `settings` and is switched in the admin (**Users &
tokens** tab). It is `open` by default — tokens exist but are not required.

A client authenticates with `Authorization: Bearer ib_…` (or `x-api-key`). The
store keeps only `sha256(secret)` and a hint; the full secret is displayed once,
at creation. Per token:

| Field | Meaning |
|---|---|
| `models` | glob allowlist (`model-*`); empty means any |
| `backends` | node allowlist; empty means any |
| `rpm` | requests per minute **on the node** that serves it |
| `concurrency` | simultaneous requests **fleet-wide** (one CAS counter, like the model lanes) |
| `model_lanes` | per-model lane cap for this token (`{model: lanes}`), tighter than the user's |
| `daily_tokens` / `monthly_tokens` | output-token quota, **fleet-wide** (each node publishes its absolute usage every 5 s; the check sums the peer keys) |

Refusals are explicit and logged with the identity: `401` unknown token (even
in open mode — a typo must not become anonymous traffic), `403` disabled token,
user or model, `429` for limits.

### Model lane limits

A **lane** is one in-flight inference request. `settings.model_lanes`
(`{model: lanes}`) sets the fleet default **per user and per model**;
`settings.model_lanes_default` covers models without an entry. A user's own
`model_lanes` map overrides the fleet value (and `0` removes the cap for that
user), while a token (role) may carry a tighter map of its own. The effective
limit is the tightest applicable one. **`settings.model_lanes_total` is the
fleet ceiling for the model itself** (all users together; `total_default` for
unlisted models) and is enforced by its own counter (`m:<model>`), independent
of the per-user maps.

A request over its cap is **parked in the proxy queue**, not refused: it waits
for a lane (and then a backend slot) until the shared queue timeout, and a lane
release wakes it. The lane is held until the response body finishes, so a stream
keeps its lane until its last byte and a client disconnect releases it. Only a
queue timeout ends the wait (`504 queue_timeout`, with the lane cap in the
message). Anonymous calls (open mode) use the fleet defaults, counted per TCP
peer address — never a client-controlled header, so behind a local reverse
proxy they share one pool per model. The counters themselves are **fleet-wide**:
each lane is a compare-and-swap increment of a KV counter in the `<bucket>-lanes`
bucket, so the cap is one number for all balancers, not one per node. Every
process publishes an instance heartbeat; a process that dies has its share
subtracted by a sweeper within ~75 seconds. A release is also published on a
NATS subject, so parked requests wake on every balancer immediately. The
per-token `concurrency` slot uses the same fleet counter (`c:<token>`), so it
too holds across the whole fleet.

**If the counter store is unreachable** (NATS down or quorum lost) the fleet
counter cannot exist; `settings.lane_store_policy` chooses what happens:
`local` (default) keeps serving with a per-node counter — the cap still holds
on each balancer, but the sum can exceed it until NATS returns, and the admin
shows a degradation warning; `closed` parks capped requests until the store is
back (strict, no request is admitted under an unenforceable fleet cap). A
single NATS node failure does not trigger this: the 3-node cluster keeps quorum
with 2 alive.
Model aliases that a `model_map` collapses onto one engine id share a pool
(`model-0` and its client alias cannot together exceed the cap).
The admin (**Users & tokens**) edits the defaults, the per-user map and the
per-token map; changes apply fleet-wide without a restart.

## Cloud endpoints

A cloud endpoint is a node with `kind: cloud`:

```json
{
  "name": "cloud-0",
  "kind": "cloud",
  "base_url": "https://cloud.example/v1",
  "api_key": "${CLOUD_API_KEY}",
  "cloud": true,
  "models": ["model-0", "model-1"],
  "model_map": { "fast": "model-1" }
}
```

`models` is a static catalog for providers that do not implement
`/v1/models` — the node stays `up` while its host answers TCP, so it does not
flicker. `model_map` rewrites the model name in the request body before
forwarding, so clients keep their own vocabulary. Cloud nodes are routed,
limited and logged exactly like local engines. A node that exposes no slot
telemetry uses a conservative one-slot gate until it reports capacity.

## Dashboard

`/dashboard` is a widget board: drag by the header, resize from the edges, `⚙`
for per-widget settings, `✕` to remove, `widget type` + `add widget` for new
ones. Boards are named (`+`, `−`, `★` = default) and stored in the shared
store, but **per balancer**: `board.<node>.<name>` and `board_default.<node>`,
so each node keeps its own `main` board and its own default, and an edit on one
node leaves the others untouched. `#board-name` in the URL selects one.

Widgets: models, engines, chart (tps/queue/busy/temp/cpu/mem), queue, live
requests, request history, balancer log, cloud endpoints, token usage and
routing. Queue and history switch between the local node (`source: local`) and
the whole fleet (`source: all`), where the current balancer is highlighted and
every row is labelled with its node — and history rows carry the client IP,
user and token.

**Token usage** shows what was spent in a window (`today`/`month`, chosen in
the widget settings): requests, prompt, completion, total and share — either
**by user** (one row per user, summing their keys) or **by token** (one row per
key, with its hint); the switch is `group by` in the settings.

**Routing** draws the live picture: clients on the left, engines on the right,
one animated lane per in-flight request coloured by its stage (amber = prefill,
cyan = decode), and per-engine cards with the prefill/decode split, live
throughput, slot and KV bars and the prefix-cache share.

Every table widget lists its columns in the settings modal (`⚙`); the chart has
palettes, a fixed or automatic scale, an area fill and a legend.

## Admin API

```
POST /admin/login                 {password}   (no username; sets a session cookie)
POST /admin/logout
GET  /api/admin/state
GET  /api/admin/store             store status + snapshot
GET  /api/admin/users             POST /api/admin/users        (create/update)
DELETE /api/admin/users/:name
POST /api/admin/tokens            (returns the secret once)
PATCH /api/admin/tokens/:id       DELETE /api/admin/tokens/:id
POST /api/admin/tokens/:id/rotate
POST /api/admin/auth              {mode: open|token}
POST /api/admin/model_lanes
POST /api/admin/validate          {config}
POST /api/admin/test              {name} | {node}
PUT  /api/admin/config            {config, apply}
POST /api/admin/restart
POST /api/admin/drain             {name, drain}
POST /api/admin/enable            {name, enabled}
POST /api/admin/pause             {paused}
POST /api/admin/sticky/clear
GET  /api/admin/backups
POST /api/admin/rollback          {file}
GET  /api/admin/diagnostics
GET  /api/dashboards              GET/PUT/DELETE /api/dashboards/:name
POST /api/dashboards/default      {name}
GET  /api/fleet/queue             GET /api/fleet/requests      GET /api/fleet/engines
GET  /api/live                    GET /api/recent
GET  /api/token-usage?window=today|month     (per-key spend for a window)
GET  /api/v0/models                          (LM Studio catalog shim)
```

Proxy endpoints: `/v1/*` (inference), `/healthz`, `/health`, `/api/dashboard`,
`/dashboard`, `/admin`, `/static/*` (embedded assets). `/node/<name>/…` opens a
node's own UI/API through the balancer (admin session required; also works for
Unix-socket nodes). The balancer's own Prometheus metrics are at
`/balancer/metrics`; `/metrics` remains a passthrough to the backends.

`/api/v0/models` is the LM Studio catalog shape (every served model reported as
`state: "loaded"`), because LM-Studio-native clients check their engine health
with it — the marketing stack's provider, for instance, never lists models
without it.

`/health` reports `ok` only when at least one node is usable, per-node slots,
queue and engine status; every node also reports its `node` name, which is how
the fleet roster knows which peer is itself. `/api/dashboard` additionally
carries the in-flight requests together with the client that made them
(`user`/`ip`) — that is what the routing widget draws.

## Node configuration

```json
{
  "name": "engine-a",
  "kind": "vllm",
  "base_url": "http://10.0.0.5:8000",
  "label": "model-0",
  "max_context": 0,
  "priority": 0,
  "vision": false,
  "hw_url": "http://10.0.0.5:8097/hw",
  "requests_url": "http://10.0.0.5:8097/requests",
  "telemetry_token": "${TELEMETRY_TOKEN}",
  "api_key": "optional-bearer"
}
```

`kind`: `strata`, `inference`, `vllm`, `lmstudio`, `mlx-vlm`, `hyperqwen`,
`openai`, `cloud`. `base_url` may be `unix:/run/inference.sock` (or `ipc:…`) for
local IPC. Capacity (the balancer's slot gate) is **not stored in config or the
shared store**: it is collected live from engine telemetry — Strata/Inference
`/v1/status` `concurrency.requested` (fallback `serving`), vLLM
`vllm:cache_config_info{kv_cache_max_concurrency}` (floored), MTPLX `/health`
`scheduler.config.max_active_requests`; a telemetry sidecar may publish the
exact `engine_slots` from the running process args (e.g. vLLM
`--max-num-seqs`). If nothing reports capacity the gate falls back to 1.
`context_slots` narrows the live gate for long prompts
(`[{"min_tokens": 20000, "slots": 2}]`); its cap is clamped to live capacity.
`max_context` overrides engines that do not report their window. `vision:
true` marks the nodes that accept media.
`requests_url` optionally points at a JSON array of completed requests from an
engine-log sidecar; it fills per-request cached tokens, engine TTFT/decode and
the real finish reason. `priority` (0..1000) prefers a tier for new
conversations; stickiness still keeps an existing conversation where it is.

## Benchmarks

`bench/bench_openai.py` measures any OpenAI-compatible endpoint with fresh
prompts (TTFT, per-request decode, aggregate); `bench/bench_prefill.py` and
`bench/bench_batch.py` cover prefill and batched runs. Endpoints and model names
come from the gitignored `.env` (see `.env.example`); results live in
`bench/results/`.

## Tests and CI

```sh
cargo test --release --locked  # unit tests: fake backends, no cluster needed
cargo fmt --check
cargo clippy --all-targets --release -- -D warnings
docker build -t inference-balancer .
```

CI runs the same checks plus an image build and a `docker compose config`
validation on every push.

## Documentation

- [DEPLOY.md](DEPLOY.md) — deployment and operations for our fleet (systemd,
  Docker, NATS store, mirrors, diagnostics).
- [telemetry/README.md](telemetry/README.md) — telemetry sidecars for
  TensorFold/Infernix, MTPLX and Spark hardware/request telemetry.
- [CHANGELOG.md](CHANGELOG.md) — release history.
- [Русская документация](README.ru.md) — Russian translation of this README.

## License

MIT (see `LICENSE`); bundled gridstack.js is MIT as well.
