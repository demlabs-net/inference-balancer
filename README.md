# Inference Balancer

**English** · [Русский](README.ru.md)

Inference Balancer is a proxy for LLM inference engines. It routes each request
to the least-loaded backend that serves the requested model and can fit its
context window, and it limits concurrency so that an engine never receives more
simultaneous requests than it can run.

The project ships as a single binary or a Docker Compose stack. A fleet of
balancers can share one NATS JetStream configuration store, client tokens with
access rules and quotas, cloud API endpoints, and a widget-based monitoring
dashboard.

```
clients ──► balancer ──► engines (live slot capacity, model + context aware)
              │
              ├──► cloud endpoints (9router, OpenAI, any vendor API)
              └──► NATS JetStream KV  (config, users, tokens, usage, dashboards)
                        ▲
                        └── other balancer nodes of the same fleet
```

Supported backends include Strata, our Inference Server, vLLM, LM Studio,
MLX-VLM, HyperQwen, TensorFold, Infernix, and any OpenAI-compatible server.
Connections can use HTTP(S), a local Unix socket, or a remote cloud API.

## Why

When an engine is over-admitted, every request on that card slows down. A
second request pushed into a busy Strata batch or a small vLLM KV cache stalls
the conversations already running. Inference Balancer reserves one slot per
running request, keeps the extra requests in its own queue, and releases them
as slots become free.

Routing also takes the model and context size into account. A 512K-token
conversation is never sent to a backend with a 131K window, and a request for
one model never reaches an engine that serves a different model. If all
backends for the requested model are up but busy, the request waits in the
proxy queue instead of receiving an immediate 429 or 503. It fails with
`504 queue_timeout` and `Retry-After` only after `queue_timeout_s` expires
(1800 seconds in the production configuration).

## Features

| Area | What it does |
|---|---|
| Routing | Least-loaded selection by slot, node priority tiers, conversation stickiness (`x-conversation-id`, `x-session-id`, `x-thread-id`), model matching, context-window checks, vision-aware routing for media requests, and failover when an engine returns HTTP 400 for context overflow. |
| Admission | Reads live slot capacity from engine telemetry, enforces a hard slot limit with CAS reservations, queues excess requests in the proxy with a timeout and `Retry-After`, applies a 90% vLLM KV-cache threshold, rejects prompts that fit no backend with 413, and returns 404 for unknown models. |
| Backends | Strata and Inference Server (`/v1/status` plus JSON `/metrics`), vLLM, LM Studio, MLX-VLM, HyperQwen, OpenAI-compatible servers (`/v1/models` plus optional Prometheus metrics), cloud endpoints (`kind: cloud` with a static model catalog and `model_map`), TCP or Unix-socket transport, per-node API key and context override. |
| Shared store | NATS JetStream KV as the source of truth for nodes, settings, peers, users, tokens, quotas, and dashboard layouts. Every node applies changes live without a restart, and an on-disk cache keeps the last snapshot available during a NATS outage. |
| Access control | `auth_mode: open` or `token`; per-token model and node allowlists with glob patterns; `rpm`, fleet-wide concurrency, daily and monthly token quotas; enable/disable; secret rotation; one-time secret display. |
| Telemetry | Per-model and per-node throughput, prefill rate, slots, queue, cache hit rate, and KV usage; live requests; request history; prompt and output token counts; TTFT; decode rate; finish reason; hardware data from `hw_url`; request log with client IP, user, and token hint. |
| Dashboard | WYSIWYG widget board built on gridstack: models, engines, chart, queue, live requests, request history, balancer log, cloud endpoints, token usage, and a routing view with client-to-engine lanes with stage styling. Widgets have configurable columns, chart palettes and scales, and each node keeps its own named boards and default board. |
| Admin | Node CRUD and live probing, enable/disable, drain/undrain, fleet queue and history, Users & tokens tab, Price list tab (subscription plans and monthly bills), Statistics tab (fleet usage ledger with filters and CSV), cloud node editor, raw JSON editor with validation, atomic saves with backups and rollback, diagnostics, audit log, restart. |
| Safety | Configuration validation before writing, the last ten backups, atomic replacement, password-only admin login with an 8-hour HttpOnly session, optional dashboard token, masked secrets, admin audit log, and graceful drain on SIGTERM for streaming clients. |

## Screenshots

The screenshots were taken on a demo setup. Backend, model, and user names are
replaced with generic names such as `swarm-0` and `user-0`.

![Inference Balancer dashboard](docs/screenshots/dashboard.png)

Main dashboard board with live models and engines, routing lanes, the proxy
queue, token usage, request history, and the balancer log.

<p>
  <img src="docs/screenshots/admin-nodes.png" alt="Admin — Nodes" width="49%">
  <img src="docs/screenshots/admin-users.png" alt="Admin — Users &amp; tokens" width="49%">
</p>

Admin views: backend nodes with live slot capacity; users, tokens, and model
concurrency defaults.

## Quick start

```sh
cp .env.example .env          # set ADMIN_PASSWORD and NATS_PASSWORD at least
docker compose up -d
open http://localhost:20129/dashboard
```

This starts the balancer and a single-node NATS server with JetStream. Prebuilt
`.deb` packages and `.tar.gz` archives for x86_64 and arm64 are available on
[GitHub Releases](https://github.com/demlabs-net/inference-balancer/releases).
On the first start the balancer seeds the KV bucket from `config.json`. After that the
bucket is the source of truth; `config.json` is only a bootstrap and backup
copy. The dashboard is available at `/dashboard`, the admin UI at `/admin`.

Secrets can be referenced from the environment anywhere in the configuration:

```json
{ "api_key": "${ENGINE_API_KEY}", "admin_password": "${ADMIN_PASSWORD}" }
```

If a referenced variable is missing, the placeholder stays as plain text.
Authentication then fails with an obvious error instead of sending an empty
key.

Without Docker:

```sh
cargo build --release
./target/release/inference-balancer --config /etc/inference-balancer/config.json
```

The systemd unit is `inference-balancer.service`. In file mode, saving the
configuration from the admin UI writes the file and exits; systemd restarts the
process within a few seconds. In shared-store mode, configuration changes apply
live across the fleet, and only `listen`/`port` changes require a restart.

Shutdown is graceful. On SIGTERM the balancer stops admitting new inference
requests, returns `503 balancer_draining` with `Retry-After` to new clients,
waits for in-flight requests, and then hands control to axum's graceful
shutdown. The wait is limited by `shutdown_drain_s` (300 seconds by default).

## The shared store

Add a `store` section to every node's configuration. All nodes must use the
same bucket name, user, and password; `node_id` must be unique per node.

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

- Keys in the store: `settings`, `backend.<name>`, `user.<name>`, `token.<id>`,
  `usage.<node>.<token>.<window>`, `board.<node>.<name>`, and
  `board_default.<node>`. Dashboard layouts are stored per node. The old
  fleet-wide `dashboard.<name>` keys from versions before 0.2.2 are copied into
  each node's namespace on the first start. Fleet-wide concurrency counters use
  a separate `<bucket>-lanes` store.
- Any node can edit the configuration. A change made in one admin UI reaches
  every node in about a second because the watcher applies the diff in-process.
  Only `listen` and `port` need a restart.
- `replicas` sets the JetStream replica count when a node has to create the
  bucket: 3 for a fleet with quorum 2 of 3, or 1 for a single node. A single-node
  NATS server rejects 3 replicas, so the balancer creates the bucket with one
  replica and logs a note.
- If NATS is unavailable, the balancer keeps serving traffic from its last
  snapshot and shows `store: DISCONNECTED` in the admin UI. Once NATS returns,
  the snapshot catches up.
- Without a `store` section the balancer uses file mode: all settings come from
  `config.json`, and changes require a restart. This is convenient for a local
  single-machine setup without NATS.

## Access control

`auth_mode` is stored in `settings` and can be switched in the admin UI on the
**Users & tokens** tab. The default is `open`: tokens can be used, but they are
not required.

Clients authenticate with `Authorization: Bearer ib_…` or `x-api-key`. The
store keeps only `sha256(secret)` and a short hint; the full secret is shown
once when the token is created.

| Field | Meaning |
|---|---|
| `models` | Glob allowlist for model names (`model-*`). Empty means any model. |
| `backends` | Allowlist of backend nodes. Empty means any node. |
| `rpm` | Requests per minute on the node that handles the request. |
| `concurrency` | Simultaneous requests across the whole fleet, enforced with one CAS counter like the model limits. |
| `model_lanes` | Per-model concurrency cap for this token (`{model: lanes}`). It can be stricter than the user's cap. |
| `daily_tokens`, `monthly_tokens` | Output-token quotas across the fleet. Each node publishes its absolute usage every 5 seconds, and the check sums the keys from all peers. |

Rejected requests receive an explicit error, and the rejection is logged with
the client identity: `401` for an unknown token (even in open mode, so a typo
does not turn into anonymous traffic), `403` for a disabled token, user, or
model, and `429` for limits.

### Per-model concurrency limits

A concurrency slot represents one inference request in flight.
`settings.model_lanes` (`{model: lanes}`) sets the fleet default per user and
per model; `settings.model_lanes_default` applies to models without an entry. A
user's `model_lanes` map overrides the fleet value, and `0` removes the cap for
that user. A token can also have its own map with stricter limits. The tightest
applicable value wins.

`settings.model_lanes_total` is a separate fleet-wide ceiling for the model
itself, across all users. `model_lanes_total_default` covers models without an
entry. It uses its own counter (`m:<model>`) and does not depend on per-user
maps.

Requests above a cap wait in the proxy queue instead of failing. They wait for
a free slot and then a backend slot, using the same queue timeout as the backend
wait. A released slot wakes waiting requests. A slot is held until the response
body finishes, so a streaming response keeps its slot until the last byte, and
a client disconnect releases it. Only a queue timeout ends the wait, returning
`504 queue_timeout` with the limit in the message.

Anonymous calls in open mode use the fleet defaults and are counted per TCP
peer address. Client-controlled headers are never used for this grouping, so
clients behind a local reverse proxy share one pool per model.

The counters are fleet-wide. Each slot is a compare-and-swap increment in the
`<bucket>-lanes` store, so the limit applies to all balancers together instead
of separately on each node. Every process publishes a heartbeat; if a process
dies, the sweeper subtracts its share within about 75 seconds. Releases are also
published on a NATS subject, so waiting requests wake on every balancer
immediately. The per-token `concurrency` slot uses the same fleet counter
(`c:<token>`).

If the counter store is unreachable because NATS is down or quorum is lost,
`settings.lane_store_policy` controls the behaviour. The default, `local`,
keeps serving with a per-node counter: the limit still holds on each balancer,
but the combined count can exceed it until NATS returns, and the admin UI shows
a degradation warning. The `closed` policy parks capped requests until the store
returns, so no request is admitted while the fleet limit cannot be enforced. A
single NATS node failure does not trigger either mode, because a three-node
cluster keeps quorum with two nodes alive.

Model aliases that `model_map` resolves to one engine model share a pool. For
example, `model-0` and its client alias cannot exceed the cap together. The
admin UI on **Users & tokens** edits the defaults, per-user maps, and per-token
maps; changes apply fleet-wide without a restart.

## Usage statistics and billing

Every balancer keeps a usage ledger: per token, per model, per hour (48 h) and
per day (a year), with the cached and reasoning parts of a request counted
separately, and publishes it to the fleet bucket. `GET /api/stats` merges all
nodes: `window=24h…365d`, `granularity=hour|day` (auto by default),
`group_by=bucket,user,token,model,node`, filters `user`/`token`/`model`, and
`format=csv` for spreadsheets. The **Statistics** admin tab wraps the same API.

Billing turns the same ledger into money. The **Price list** tab stores plans in
the fleet store — a plan is a monthly token allowance for a flat price, plus
overage tariffs per 1M tokens (prompt / completion / cached / reasoning apart,
`*` catches unlisted models). A user is marked `commercial` (billed) or left
internal (shown for information at the same rates), and is priced by their
`plan`, falling back to the plan named `default`. `GET /api/billing?month=YYYY-MM`
returns each user's bill: allowance consumption (models in name order), the
overage split, per-model detail, and totals; tokens above the allowance with no
tariff are reported as `unpriced_tokens` rather than silently priced. With a
price list saved the totals appear on the tab.

## Cloud endpoints

A cloud endpoint is a node with `kind: "cloud"`:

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

`models` is a static catalog for providers that do not expose `/v1/models`.
The node stays `up` while its host accepts TCP connections, so its status does
not flicker. `model_map` rewrites the model name in the request body before
forwarding, allowing clients to keep their own model names. Cloud nodes use the
same routing, limits, and logging as local engines. A node that does not report
slot telemetry gets a one-slot limit until it reports capacity.

## Dashboard

`/dashboard` is a widget board. Drag widgets by the header, resize them from the
edges, use `⚙` to change widget settings, and `✕` to remove a widget. The
`widget type` selector and `add widget` button add new widgets. Boards have
names (`+`, `−`, and `★` for the default board) and are stored in the shared
store per balancer using `board.<node>.<name>` and `board_default.<node>`. Each
node keeps its own `main` board and default board; editing one node does not
change the others. Adding `#board-name` to the URL opens a specific board.

The available widgets are models, engines, chart (throughput, queue, busy
slots, temperature, CPU, or memory), queue, live requests, request history,
balancer log, cloud endpoints, token usage, and routing. Queue and history can
show the local node (`source: local`) or the whole fleet (`source: all`). In
fleet mode the current balancer is highlighted, each row includes its node name,
and history rows include the client IP, user, and token.

The token usage widget shows spending for the current day or month, selected in
the widget settings: requests, prompt tokens, completion tokens, total tokens,
and share. It can group rows by user (one row per user with the sum of their
tokens) or by token (one row per key with its hint). The switch is the `group
by` setting.

The routing widget shows clients on the left and engines on the right, with one
animated lane per in-flight request. Lane colour matches the request colour in
the Queue widget; a dashed line means prefill and a solid line means decode.
Engine cards show the prefill/decode split, current throughput, slot and KV
usage bars, and the prefix-cache hit share.

Every table widget lets you choose its columns in the settings dialog (`⚙`). The
chart supports palettes, a fixed or automatic scale, area fill, and a legend.

## Admin API

```
POST /admin/login                 {password}   (no username; sets a session cookie)
POST /admin/logout
GET  /api/admin/state
GET  /api/admin/store             store status and snapshot
GET  /api/admin/users             POST /api/admin/users        (create or update)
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
GET  /api/token-usage?window=today|month     (spending per key for a window)
GET  /api/v0/models                          (LM Studio catalog shim)
```

Proxy endpoints are `/v1/*` for inference, plus `/healthz`, `/health`,
`/api/dashboard`, `/dashboard`, `/admin`, and `/static/*` for embedded assets.
`/node/<name>/…` opens a node's own UI or API through the balancer; it requires
an admin session and also works for Unix-socket nodes. Balancer metrics for
Prometheus are served at `/balancer/metrics`; `/metrics` is passed through to
backends.

`/api/v0/models` serves the LM Studio catalog format and reports every served
model as `state: "loaded"`, because LM Studio clients use it as a health check.
Without this endpoint, for example, the marketing stack's provider does not
list any models.

`/health` returns `ok` only when at least one node is usable. It reports per-node
slot counts, queue size, and engine status. Each node also includes its `node`
name, which lets peers identify themselves in the shared fleet roster.
`/api/dashboard` also includes in-flight requests with the client identity
(`user` and `ip`) for the routing widget.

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

`kind` can be `strata`, `inference`, `vllm`, `lmstudio`, `mlx-vlm`,
`hyperqwen`, `openai`, or `cloud`. `base_url` can be `unix:/run/inference.sock`
(or `ipc:…`) for local IPC.

Slot capacity is not stored in the configuration or in the shared store. The
balancer reads it from engine telemetry:

- Strata and Inference Server: `concurrency.requested` from `/v1/status`, with
  `concurrency.serving` as a fallback.
- vLLM: `kv_cache_max_concurrency` from `vllm:cache_config_info`, rounded down.
- MTPLX: `scheduler.config.max_active_requests` from `/health`.
- A telemetry sidecar can publish an exact `engine_slots` value taken from the
  running process arguments, such as vLLM's `--max-num-seqs`.

If no source reports capacity, the limit defaults to one slot. `context_slots`
narrows the live limit for long prompts, for example
`[{"min_tokens": 20000, "slots": 2}]`. Its value is clamped to the current
capacity. `max_context` overrides the context window for engines that do not
report it. `vision: true` marks nodes that accept media.

`requests_url` can point to a JSON array of completed requests from an engine
log sidecar. It fills in cached tokens, engine-side TTFT and decode rate, and
the actual finish reason. `priority` (0 to 1000) prefers a tier for new
conversations; conversation stickiness still keeps an existing conversation on
its current node.

## Benchmarks

`bench/bench_openai.py` measures any OpenAI-compatible endpoint with fresh
prompts and reports TTFT, per-request decode rate, and aggregate throughput.
`bench/bench_prefill.py` and `bench/bench_batch.py` cover prefill and batched
runs. Endpoints and model names come from the gitignored `.env` file (see
`.env.example`); results are stored in `bench/results/`.

## Tests and CI

```sh
cargo test --release --locked  # unit tests with fake backends, no cluster needed
cargo fmt --check
cargo clippy --all-targets --release -- -D warnings
docker build -t inference-balancer .
```

CI runs the same checks, builds the Docker image, and validates
`docker compose config` on every push.

## Documentation

- [DEPLOY.md](DEPLOY.md): deployment and operations for our fleet (systemd,
  Docker, NATS store, mirrors, diagnostics).
- [telemetry/README.md](telemetry/README.md): telemetry sidecars for
  TensorFold/Infernix, MTPLX, and Spark hardware and request telemetry.
- [CHANGELOG.md](CHANGELOG.md): release history.
- [Русская документация](README.ru.md): Russian translation of this README.

## License

MIT (see `LICENSE`). The bundled gridstack.js is also MIT.
