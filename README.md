# Inference Balancer

Least-loaded, model-aware proxy for LLM inference engines. It sits in front of
Strata, our Inference Server, vLLM, LM Studio, MLX-VLM, HyperQwen and any
OpenAI-compatible backend, over HTTP(S) or a local Unix socket, and it never
sends an engine more concurrent work than the engine can run.

## Why

Engines slow down sharply when over-admitted: a second request forced into a
Strata batch or a vLLM KV pool stalls every conversation on that card. The
balancer therefore keeps a hard gate — one reservation per slot — and queues
extra requests in the proxy instead of inside the engine. It also routes by
model and by context window: a 512K dialogue never lands on a 131K backend, and
a model request never lands on an engine that does not serve it.

## Features

| Area | What it does |
|---|---|
| Routing | least-loaded per slot, conversation stickiness (`x-conversation-id` / `x-session-id` / `x-thread-id`), per-model matching, max-context routing, 400 context-overflow failover |
| Admission | hard slot gate (CAS reservations), proxy queue with timeout and `Retry-After`, vLLM KV gate at 90%, immediate 413 for prompts that fit no backend, 404 for unknown models |
| Backends | Strata and Inference Server (`/v1/status` + JSON `/metrics`), vLLM/LM Studio/MLX-VLM/HyperQwen/OpenAI (`/v1/models` + optional Prometheus metrics), network or Unix-socket IPC, per-node API key and context override |
| Telemetry | per-model and per-node TPS/prefill/slots/queue/hit/KV, live requests, per-request Strata history, balancer request log, hardware merge from `hw_url` |
| Admin | node CRUD + live probe, drain/undrain, global pause, sticky reset, settings forms, raw JSON editor with validation, atomic saves with backups and rollback, diagnostics, restart |
| Safety | config validation before write, last ten backups, atomic replace, token-protected dashboard/admin, secrets never echoed back |

## Run

```sh
inference-balancer --config /opt/inference-balancer/config.json
```

The unit runs as the `inference` user with `Restart=always`; applying config
from the admin writes the file and exits, and systemd brings the process back
in a few seconds.

## Dashboard and admin

- `http://<host>:20129/dashboard` — live view: TPS per model, node cards, slot
  chips, queues, live requests, request/balancer logs.
- `http://<host>:20129/admin` — management: Nodes, Settings, Diagnostics, Help.
  Every field carries a `?` tooltip; Help explains nodes, slots, drain, sticky,
  model routing and IPC.

If `dashboard_token` is set, append `?token=…` once to each page; a Strict
cookie keeps the session.

## Node configuration

```json
{
  "name": "spark",
  "kind": "vllm",
  "base_url": "http://10.0.0.5:8000",
  "default_slots": 8,
  "label": "qwen3.8-27b",
  "max_context": 0,
  "hw_url": "http://10.0.0.5:8097/hw",
  "api_key": "optional-bearer"
}
```

`kind`: `strata`, `inference`, `vllm`, `lmstudio`, `mlx-vlm`, `hyperqwen`,
`openai`. `base_url` may be `unix:/run/inference.sock` (or `ipc:…`) for local
IPC. `default_slots` is the gate, not the engine's internal queue size.
`max_context` is an override for engines that do not report their window.

## Admin API

All endpoints use the dashboard token when configured.

```
GET  /api/admin/state
POST /api/admin/validate          {config}
POST /api/admin/test              {name} | {node}
PUT  /api/admin/config            {config, apply}
POST /api/admin/restart
POST /api/admin/drain             {name, drain}
POST /api/admin/pause             {paused}
POST /api/admin/sticky/clear
GET  /api/admin/backups
POST /api/admin/rollback          {file}
GET  /api/admin/diagnostics
```

Proxy endpoints: `/v1/*` (inference), `/healthz`, `/health`, `/api/dashboard`,
`/dashboard`, `/admin`. The balancer's own Prometheus metrics are at
`/balancer/metrics`; `/metrics` remains a passthrough to the backends.

## Benchmarks

`bench/bench_openai.py` measures any OpenAI-compatible endpoint with fresh
prompts (TTFT, per-request decode, aggregate). Endpoints and model names come
from the gitignored `.env` (see `.env.example`); results live in
`bench/results/`.

## Tests

```sh
cargo test --release
```

Unit tests only — fake backends, no cluster or real machines required.
