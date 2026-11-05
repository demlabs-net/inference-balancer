#!/usr/bin/env python3
"""Measure BATCH throughput on an OpenAI-compatible endpoint, honestly.

Single-stream tok/s hides what a batch scheduler is for: two conversations
served together must give more total tokens per second than one alone, even if
each individual stream is slower. This script fires N concurrent streaming
requests (threads, so the endpoint really sees them overlap), each with its own
unique prompt, and reports:

  * per-client decode tok/s (chunks after the first token / their own span),
  * aggregate tok/s = total content tokens / wall time of the whole wave,
  * TTFT per client (first chunk that carries content — vLLM-like endpoints
    send an empty role chunk first, so timing the first byte lies).

Prompts are unique per request and per round, so no prefix cache is hit; the
run is repeated `--rounds` times and the best aggregate reported (the first
round may still pay model load / warmup).

    python3 bench/bench_batch.py --base http://host:8092 --model lmstudio/x:y \
        --clients 2 --max-tokens 200 --rounds 3
"""
import argparse
import json
import os
import random
import statistics
import threading
import time
import urllib.request

WORDS = (
    "закупка поставка склад клиент договор бюджет маржа логистика отгрузка "
    "тендер смета проект запуск метрика воронка лид звонок встреча презентация "
    "аналитика отчёт прогноз сегмент рынок конкурент цена скидка оффер"
).split()


def load_env(path: str) -> None:
    if not os.path.exists(path):
        return
    with open(path) as fh:
        for line in fh:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, _, value = line.partition("=")
            os.environ.setdefault(key.strip(), value.strip())


def soup(rng: random.Random, chars: int) -> str:
    out, total = [], 0
    while total < chars:
        w = rng.choice(WORDS)
        out.append(w)
        total += len(w) + 1
    return " ".join(out)


def stream_once(base: str, model: str, text: str, max_tokens: int, timeout: float, row: dict) -> None:
    body = json.dumps(
        {
            "model": model,
            "messages": [{"role": "user", "content": text}],
            "max_tokens": max_tokens,
            "temperature": 0,
            "stream": True,
        }
    ).encode()
    req = urllib.request.Request(
        base.rstrip("/") + "/v1/chat/completions",
        data=body,
        headers={"content-type": "application/json"},
    )
    t0 = time.time()
    ttft = None
    last = None
    tokens = 0
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            for raw in resp:
                line = raw.decode("utf-8", "replace").strip()
                if not line.startswith("data:"):
                    continue
                payload = line[5:].strip()
                if payload == "[DONE]":
                    break
                try:
                    ev = json.loads(payload)
                except json.JSONDecodeError:
                    continue
                for choice in ev.get("choices") or []:
                    delta = choice.get("delta") or {}
                    if (delta.get("content") or "") or (delta.get("reasoning_content") or ""):
                        now = time.time()
                        tokens += 1
                        if ttft is None:
                            ttft = now - t0
                        last = now
    except Exception as exc:  # noqa: BLE001 — бенч не должен падать из-за одного клиента
        row["error"] = f"{type(exc).__name__}: {exc}"
    span = (last - t0) if last else 0.0
    row.update(
        tokens=tokens,
        ttft_s=ttft,
        stream_s=span,
        tok_s=(tokens - 1) / (last - t0 - ttft) if ttft and last and last > t0 + ttft and tokens > 1 else None,
    )


def wave(base: str, model: str, clients: int, chars: int, max_tokens: int, timeout: float) -> dict:
    rng = random.Random(time.time_ns())
    rows = [{} for _ in range(clients)]
    threads = [
        threading.Thread(
            target=stream_once,
            args=(base, model, soup(rng, chars), max_tokens, timeout, rows[i]),
        )
        for i in range(clients)
    ]
    t0 = time.time()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    wall = time.time() - t0
    total = sum(r.get("tokens", 0) for r in rows)
    per = [r["tok_s"] for r in rows if r.get("tok_s")]
    return {
        "clients": clients,
        "wall_s": round(wall, 3),
        "tokens_total": total,
        "aggregate_tok_s": round(total / wall, 2) if wall else None,
        "per_client_tok_s": [round(v, 2) for v in per],
        "ttft_s": [round(r["ttft_s"], 3) for r in rows if r.get("ttft_s")],
        "errors": [r["error"] for r in rows if r.get("error")],
    }


def main() -> None:
    load_env(os.path.join(os.path.dirname(__file__), "..", ".env"))
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default=os.environ.get("BENCH_BASE_URL"))
    ap.add_argument("--model", default=os.environ.get("BENCH_MODEL"))
    ap.add_argument("--clients", type=int, default=2)
    ap.add_argument("--max-tokens", type=int, default=200)
    ap.add_argument("--prompt-tokens", type=int, default=64, help="prompt size, tokens")
    ap.add_argument("--rounds", type=int, default=2)
    ap.add_argument("--timeout", type=float, default=600.0)
    ap.add_argument("--out", default="")
    args = ap.parse_args()
    if not args.base or not args.model:
        raise SystemExit("--base/--model (or BENCH_BASE_URL/BENCH_MODEL) are required")

    chars = int(args.prompt_tokens * 4.6)
    out = []
    for r in range(args.rounds):
        row = wave(args.base, args.model, args.clients, chars, args.max_tokens, args.timeout)
        row["round"] = r
        out.append(row)
        print(
            f"round {r}: B={row['clients']} aggregate={row['aggregate_tok_s']} tok/s "
            f"per-client={row['per_client_tok_s']} ttft={row['ttft_s']} "
            f"wall={row['wall_s']}s"
            + (f" ERRORS={row['errors']}" if row["errors"] else "")
        )
    best = max((r["aggregate_tok_s"] or 0) for r in out)
    med = statistics.median([r["aggregate_tok_s"] or 0 for r in out])
    print(f"best aggregate: {best:.2f} tok/s, median: {med:.2f} tok/s")
    if args.out:
        os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
        with open(args.out, "w") as fh:
            json.dump({"base": args.base, "model": args.model, "rounds": out}, fh, indent=2)
        print(f"→ {args.out}")


if __name__ == "__main__":
    main()
