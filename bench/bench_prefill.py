#!/usr/bin/env python3
"""Measure PREFILL speed on an OpenAI-compatible endpoint, honestly.

Why a separate script: TTFT from a "median of N rounds" benchmark is biased low
when the endpoint caches prefixes — the second run of the *same* prompt hits the
cache and returns almost instantly, and the median lands between "cold" and
"cached". This script therefore measures two things separately:

  * fresh  — N unique prompts (different random token soup per request), which
             cannot hit a prefix cache; TTFT here is prefill + first token;
  * repeat — the same prompt twice in a row; the second TTFT shows what the
             cache does to the number.

Reports TTFT, prompt tokens (from `usage`) and prefill tok/s = tokens / TTFT.
Each request asks for max_tokens=1 and streams, so TTFT is the first SSE frame.

Nothing about a particular machine, model or credential lives here: endpoint and
model come from the command line or the repository's `.env` (gitignored).

    python3 bench/bench_prefill.py --base http://host:8000 --model my-model \
        --tokens 4800 --fresh 3 --tag my-run --out bench/results/prefill-my-run.json
"""
import argparse
import json
import os
import random
import statistics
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
    """Unique word soup of roughly `chars` characters (Russian ≈ 4.6 chars/token)."""
    out = []
    total = 0
    while total < chars:
        w = rng.choice(WORDS)
        out.append(w)
        total += len(w) + 1
    return " ".join(out)


def prefill_once(base: str, model: str, text: str, timeout: float) -> dict:
    """One streaming request with max_tokens=1; returns TTFT and usage.

    TTFT is the first chunk that actually carries a token (delta.content or
    delta.reasoning_content). vLLM and friends send an immediate empty/role
    chunk before the prefill completes — timing the first *byte* reports
    "400 000 tok/s" for a 5K prompt, which is nonsense.
    """
    body = json.dumps(
        {
            "model": model,
            "messages": [{"role": "user", "content": text}],
            "max_tokens": 1,
            "temperature": 0,
            "stream": True,
            "stream_options": {"include_usage": True},
        }
    ).encode()
    req = urllib.request.Request(
        base.rstrip("/") + "/v1/chat/completions",
        data=body,
        headers={"content-type": "application/json"},
    )
    t0 = time.time()
    first_byte = None
    ttft = None
    prompt_tokens = None
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        for raw in resp:
            if first_byte is None:
                first_byte = time.time() - t0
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
            if ttft is None:
                for choice in ev.get("choices") or []:
                    delta = choice.get("delta") or {}
                    if (delta.get("content") or "") or (delta.get("reasoning_content") or ""):
                        ttft = time.time() - t0
                        break
            usage = ev.get("usage") or {}
            if usage.get("prompt_tokens"):
                prompt_tokens = usage["prompt_tokens"]
    total = time.time() - t0
    return {
        "first_byte_s": first_byte,
        "ttft_s": ttft,
        "total_s": total,
        "prompt_tokens": prompt_tokens,
    }


def summarize(rows: list) -> dict:
    out = {"n": len(rows)}
    for key in ("ttft_s", "prefill_tok_s"):
        vals = [r[key] for r in rows if r.get(key)]
        if vals:
            out[key + "_median"] = round(statistics.median(vals), 3)
            out[key + "_min"] = round(min(vals), 3)
            out[key + "_max"] = round(max(vals), 3)
    toks = [r["prompt_tokens"] for r in rows if r.get("prompt_tokens")]
    if toks:
        out["prompt_tokens"] = toks[0]
    return out


def main() -> None:
    load_env(os.path.join(os.path.dirname(__file__), "..", ".env"))
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default=os.environ.get("BENCH_BASE_URL"))
    ap.add_argument("--model", default=os.environ.get("BENCH_MODEL"))
    ap.add_argument("--tokens", type=int, default=4800, help="prompt size, tokens")
    ap.add_argument("--fresh", type=int, default=3, help="unique prompts")
    ap.add_argument("--timeout", type=float, default=600.0)
    ap.add_argument("--tag", default="")
    ap.add_argument("--out", default="")
    args = ap.parse_args()
    if not args.base or not args.model:
        raise SystemExit("--base/--model (or BENCH_BASE_URL/BENCH_MODEL) are required")

    chars = int(args.tokens * 4.6)
    rng = random.Random(time.time_ns())

    fresh = []
    for i in range(args.fresh):
        row = prefill_once(args.base, args.model, soup(rng, chars), args.timeout)
        if row["ttft_s"] and row["prompt_tokens"]:
            row["prefill_tok_s"] = row["prompt_tokens"] / row["ttft_s"]
        row["kind"] = "fresh"
        row["i"] = i
        fresh.append(row)
        print(
            f"fresh {i}: ttft={row['ttft_s']:.3f}s tokens={row['prompt_tokens']} "
            f"prefill={row.get('prefill_tok_s', 0):.0f} tok/s"
        )

    same = soup(rng, chars)
    first = prefill_once(args.base, args.model, same, args.timeout)
    second = prefill_once(args.base, args.model, same, args.timeout)
    for row in (first, second):
        if row["ttft_s"] and row["prompt_tokens"]:
            row["prefill_tok_s"] = row["prompt_tokens"] / row["ttft_s"]
    first["kind"], second["kind"] = "same_cold", "same_warm"
    print(
        f"same prompt: cold ttft={first['ttft_s']:.3f}s → "
        f"{first.get('prefill_tok_s', 0):.0f} tok/s, "
        f"warm ttft={second['ttft_s']:.3f}s → "
        f"{second.get('prefill_tok_s', 0):.0f} tok/s (prefix cache)"
    )

    result = {
        "tag": args.tag,
        "model": args.model,
        "requested_tokens": args.tokens,
        "fresh": summarize(fresh),
        "same_cold": first,
        "same_warm": second,
        "rows": fresh,
    }
    print(json.dumps({k: result[k] for k in ("fresh", "same_cold", "same_warm")}, indent=2))
    if args.out:
        os.makedirs(os.path.dirname(args.out), exist_ok=True)
        with open(args.out, "w") as fh:
            json.dump(result, fh, indent=2)
        print(f"written: {args.out}")


if __name__ == "__main__":
    main()
