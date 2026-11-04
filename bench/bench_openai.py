#!/usr/bin/env python3
"""Benchmark any OpenAI-compatible endpoint the way the cluster is used.

Fresh, unique prompts per request (no shared prefix cache), a fixed answer
length, temperature 0. Reports TTFT, per-request decode tok/s and the aggregate
(output tokens / wall clock, prefill included) for several prompt sizes and
client counts, median of N rounds.

Nothing about a particular machine, model or credential lives in this file:
endpoints and model names come from the command line or from the repository's
`.env` (gitignored; `.env.example` is committed).

    cp .env.example .env      # fill in BENCH_BASE_URL / BENCH_MODEL
    python3 bench/bench_openai.py --tag my-run --out bench/results/my-run.json

Command-line arguments override `.env`. Example for a remote box:

    python3 bench/bench_openai.py --base http://10.0.0.5:8000 --model my-model \
        --cells 2700,11000,22000 --clients 1,4 --tag spark --out bench/results/spark.json
"""
import argparse
import json
import os
import random
import statistics
import threading
import time
import urllib.request

WORDS = ("закупка поставка склад клиент договор бюджет маржа логистика отгрузка "
         "тендер смета проект запуск метрика воронка лид звонок встреча презентация "
         "аналитика отчёт прогноз сегмент рынок конкурент цена скидка оффер").split()


def load_env(path: str) -> None:
    """Read KEY=VALUE lines from a .env file without touching real env values set by the caller."""
    if not os.path.exists(path):
        return
    with open(path) as fh:
        for line in fh:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def make_prompt(tokens: int, seed: int) -> str:
    rnd = random.Random(seed)
    batch = [" ".join(rnd.choice(WORDS) for _ in range(8)) for _ in range(tokens // 8 + 1)]
    return ("Черновик внутренних заметок. " + " ".join(batch)
            + "\n\nПеречисли одним предложением, о чём эти заметки.")


def one(base: str, model: str, tokens: int, seed: int, max_tokens: int, api_key: str = "") -> dict:
    body = json.dumps({
        "model": model,
        "messages": [{"role": "user", "content": make_prompt(tokens, seed)}],
        "max_tokens": max_tokens,
        "temperature": 0,
        "stream": True,
        "stream_options": {"include_usage": True},
    }).encode()
    headers = {"Content-Type": "application/json"}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    req = urllib.request.Request(base + "/v1/chat/completions", data=body, headers=headers)
    t0 = time.time()
    first = None
    chunks = 0
    usage = None
    with urllib.request.urlopen(req, timeout=1800) as resp:
        for raw in resp:
            line = raw.decode("utf-8", "ignore").strip()
            if not line.startswith("data:"):
                continue
            data = line[5:].strip()
            if data == "[DONE]":
                break
            try:
                obj = json.loads(data)
            except json.JSONDecodeError:
                continue
            if obj.get("usage"):
                usage = obj["usage"]
            choices = obj.get("choices") or []
            if choices:
                delta = choices[0].get("delta") or {}
                if delta.get("content") or delta.get("reasoning_content") or delta.get("reasoning"):
                    if first is None:
                        first = time.time()
                    chunks += 1
    end = time.time()
    out_tokens = (usage or {}).get("completion_tokens") or chunks
    prompt_tokens = (usage or {}).get("prompt_tokens") or tokens
    ttft = (first - t0) if first else float("nan")
    decode_s = (end - first) if first else float("nan")
    decode_tps = (out_tokens - 1) / decode_s if decode_s and decode_s > 0 else float("nan")
    return {"prompt_tokens": prompt_tokens, "out_tokens": out_tokens,
            "ttft_s": ttft, "decode_tps": decode_tps, "total_s": end - t0}


def run(base: str, model: str, tokens: int, clients: int, max_tokens: int,
        rounds: int, tag: str, api_key: str = "") -> dict:
    rows = []
    for rnd in range(rounds):
        results = [None] * clients

        def worker(idx: int) -> None:
            seed = hash((tag, tokens, clients, rnd, idx)) & 0xffff
            results[idx] = one(base, model, tokens, seed, max_tokens, api_key)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(clients)]
        t0 = time.time()
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        wall = time.time() - t0
        ok = [r for r in results if r]
        agg = sum(r["out_tokens"] for r in ok) / wall if wall else 0
        rows.append({
            "round": rnd,
            "per_req_decode": [round(r["decode_tps"], 1) for r in ok],
            "ttft": [round(r["ttft_s"], 2) for r in ok],
            "aggregate": round(agg, 1),
            "prompt_tokens": ok[0]["prompt_tokens"] if ok else 0,
        })
    med_decode = statistics.median([statistics.median(r["per_req_decode"]) for r in rows])
    med_ttft = statistics.median([statistics.median(r["ttft"]) for r in rows])
    med_agg = statistics.median([r["aggregate"] for r in rows])
    return {"tag": tag, "tokens": tokens, "clients": clients,
            "prompt_tokens": rows[0]["prompt_tokens"] if rows else 0,
            "decode_med": round(med_decode, 1), "ttft_med": round(med_ttft, 2),
            "aggregate_med": round(med_agg, 1), "rows": rows}


def main() -> None:
    load_env(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), ".env"))
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default=os.environ.get("BENCH_BASE_URL"),
                    help="OpenAI-compatible base URL (or BENCH_BASE_URL in .env)")
    ap.add_argument("--model", default=os.environ.get("BENCH_MODEL"),
                    help="served model name (or BENCH_MODEL in .env)")
    ap.add_argument("--cells", default=os.environ.get("BENCH_CELLS", "2700,11000,22000"),
                    help="prompt sizes in 'words' (roughly tokens)")
    ap.add_argument("--clients", default=os.environ.get("BENCH_CLIENTS", "1,4"))
    ap.add_argument("--api-key", default=os.environ.get("BENCH_API_KEY", ""),
                    help="Bearer token when the endpoint requires one (or BENCH_API_KEY)")
    ap.add_argument("--max-tokens", type=int, default=int(os.environ.get("BENCH_MAX_TOKENS", "256")))
    ap.add_argument("--rounds", type=int, default=int(os.environ.get("BENCH_ROUNDS", "2")))
    ap.add_argument("--tag", required=True, help="label stored in the result file")
    ap.add_argument("--out", required=True, help="result JSON path")
    args = ap.parse_args()
    if not args.base or not args.model:
        raise SystemExit("set BENCH_BASE_URL and BENCH_MODEL in .env, or pass --base/--model")

    results = []
    for tokens in [int(x) for x in args.cells.split(",")]:
        for clients in [int(x) for x in args.clients.split(",")]:
            res = run(args.base, args.model, tokens, clients, args.max_tokens, args.rounds,
                      args.tag, args.api_key)
            results.append(res)
            print(json.dumps({k: res[k] for k in ("tag", "tokens", "clients", "prompt_tokens",
                                                 "decode_med", "ttft_med", "aggregate_med")}),
                  flush=True)
    os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
    with open(args.out, "w") as fh:
        json.dump(results, fh, indent=1)


if __name__ == "__main__":
    main()
