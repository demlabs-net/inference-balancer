#!/usr/bin/env python3
"""Expose Infernix's per-request log lines over HTTP.

Infernix writes one summary per finished request:

    req#10 done | openai-chat | output limit | prompt 4,859 | output 128 |
    cache 0 (0.0%) | TTFT 855 ms | total 2.4s | queue 319 ms |
    prefill 5.90k tok/s | decode 171.5 tok/s | dflash2 accepted 74/89 ...

The OpenAI response does not contain the cache hit or engine-side timings.
This service tails `docker logs --follow` and serves the records on /requests.

Run: python3 infernix-telemetry.py --port 8098 --container infernix-zeus
"""
import argparse
import datetime as dt
import hmac
import json
import os
import re
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

DONE_RE = re.compile(
    r"req#(?P<id>\d+)\s+done\s+\|\s+[^|]+\|\s+(?P<reason>[^|]+?)\s+\|\s+"
    r"prompt\s+(?P<prompt>[\d,]+)\s+\|\s+output\s+(?P<output>[\d,]+)\s+\|\s+"
    r"cache\s+(?P<cache>[\d,]+)\s+\((?P<cache_pct>[\d.]+)%\)\s+\|\s+"
    r"TTFT\s+(?P<ttft>[\d.]+\s*(?:ms|s))\s+\|\s+total\s+(?P<total>[\d.]+\s*(?:ms|s))"
    r"(?:\s+\|\s+queue\s+(?P<queue>[\d.]+\s*(?:ms|s)))?\s+\|\s+"
    r"prefill\s+(?P<prefill>[\d.]+[kM]?\s+tok/s)\s+\|\s+"
    r"decode\s+(?P<decode>[\d.]+)\s+tok/s"
)
STAMP_RE = re.compile(r"^(?P<stamp>\S+)\s")


def read(path: str) -> str:
    try:
        with open(path) as fh:
            return fh.read()
    except Exception:
        return ""


def cpu_sample() -> tuple[int, int]:
    fields = read("/proc/stat").splitlines()[0].split()[1:]
    idle = int(fields[3]) + int(fields[4])
    total = sum(map(int, fields[:8]))
    return total, idle


def meminfo() -> tuple[int, int]:
    values = {}
    for line in read("/proc/meminfo").splitlines():
        key, raw = line.split(":", 1)
        values[key] = int(raw.split()[0]) * 1024
    total = values.get("MemTotal", 0)
    return total, total - values.get("MemAvailable", 0)


def swap_bytes() -> tuple[int, int]:
    """(used, total) swap from /proc/meminfo."""
    values = {}
    for line in read("/proc/meminfo").splitlines():
        key, raw = line.split(":", 1)
        values[key] = int(raw.split()[0]) * 1024
    total = values.get("SwapTotal", 0)
    return total - values.get("SwapFree", 0), total


def thermal() -> int | None:
    best = None
    base = "/sys/class/thermal"
    for zone in sorted(os.listdir(base)) if os.path.isdir(base) else []:
        raw = read(os.path.join(base, zone, "temp")).strip()
        if not raw:
            continue
        try:
            value = round(int(raw) / 1000)
        except ValueError:
            continue
        if re.search(r"(gpu|soc|tj|skin)", zone, re.I):
            best = max(best or 0, value)
    return best


def gpu_info() -> list[dict]:
    try:
        out = subprocess.run(
            [
                "nvidia-smi",
                "--query-gpu=index,name,utilization.gpu,memory.used,memory.total,temperature.gpu,power.draw",
                "--format=csv,noheader,nounits",
            ],
            capture_output=True,
            text=True,
            timeout=5,
        ).stdout.strip()
        rows = []
        for line in out.splitlines():
            parts = [part.strip() for part in line.split(",")]
            if len(parts) != 7:
                continue
            index, name, util, used, total, temp, power = parts
            rows.append({
                "index": int(index),
                "name": name,
                "util": float(util),
                "mem_used": int(used) * 1024 * 1024,
                "mem_total": int(total) * 1024 * 1024,
                "temp": float(temp),
                "power": float(power),
            })
        return rows
    except Exception:
        return []


def hardware_payload(previous: tuple[int, int] | None) -> tuple[dict, tuple[int, int]]:
    current = cpu_sample()
    cpu = 0.0
    if previous:
        dt_total = current[0] - previous[0]
        dt_idle = current[1] - previous[1]
        cpu = round(100 * (1 - dt_idle / dt_total), 1) if dt_total > 0 else 0.0
    total, used = meminfo()
    swap_used, swap_total = swap_bytes()
    gpus = gpu_info()
    return ({
        "cpu": cpu,
        "ram_used": used,
        "ram_total": total,
        "swap_used": swap_used,
        "swap_total": swap_total,
        "gpu_util": (sum(g["util"] for g in gpus) / len(gpus)) if gpus else 0.0,
        "gpu_temp": max((g["temp"] for g in gpus), default=None),
        "gpu_power": sum(g["power"] for g in gpus),
        "gpu_mem_used": sum(g["mem_used"] for g in gpus),
        "gpu_mem_total": sum(g["mem_total"] for g in gpus),
        "gpus": gpus,
        "skin_temp": thermal(),
    }, current)



def parse_stamp(line: str) -> float:
    match = STAMP_RE.match(line)
    if not match:
        return time.time()
    raw = match.group("stamp").replace("Z", "+00:00")
    try:
        return dt.datetime.fromisoformat(raw).timestamp()
    except ValueError:
        return time.time()


def seconds(value: str | None) -> float | None:
    if value is None:
        return None
    value = value.strip()
    if value.endswith("ms"):
        return float(value[:-2]) / 1000.0
    if value.endswith("s"):
        return float(value[:-1])
    return float(value)


def rate(value: str | None) -> float | None:
    if not value:
        return None
    value = value.strip().replace(" tok/s", "").replace(" ", "")
    if value.endswith("k"):
        return float(value[:-1]) * 1000
    if value.endswith("M"):
        return float(value[:-1]) * 1_000_000
    return float(value)


class Store:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._records: list[dict] = []
        self._seen: set[str] = set()

    def add(self, record: dict) -> None:
        key = record.get("request_id")
        if not key:
            return
        with self._lock:
            if key in self._seen:
                return
            self._seen.add(key)
            self._records.append(record)
            if len(self._records) > 500:
                old = self._records.pop(0)
                self._seen.discard(old.get("request_id", ""))

    def snapshot(self) -> list[dict]:
        with self._lock:
            return list(reversed(self._records))


def parse_line(line: str, store: Store) -> None:
    match = DONE_RE.search(line)
    if not match:
        return
    g = match.groupdict()
    stamp = parse_stamp(line)
    reason = g["reason"].strip()
    finish = "length" if reason == "output limit" else "stop" if reason == "stop token" else reason
    prompt = int(g["prompt"].replace(",", ""))
    output = int(g["output"].replace(",", ""))
    store.add({
        "time": stamp,
        # req# restarts from 1 with every engine restart; include the log time.
        "request_id": f"infernix-{int(stamp)}-{g['id']}",
        "prompt_tokens": prompt,
        "cached_tokens": int(g["cache"].replace(",", "")),
        "hit_rate": float(g["cache_pct"]) / 100.0,
        "output_tokens": output,
        "finish": finish,
        "ttft_s": seconds(g["ttft"]),
        "elapsed_s": seconds(g["total"]),
        "queued_s": seconds(g.get("queue")),
        "prefill_tok_s": rate(g.get("prefill")),
        "decode_tok_s": float(g["decode"]),
        "source": "infernix-log",
    })


def follow(container: str, store: Store) -> None:
    while True:
        proc = subprocess.Popen(
            ["docker", "logs", "--follow", "--timestamps", "--tail", "2000", container],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )
        try:
            assert proc.stdout is not None
            for line in proc.stdout:
                parse_line(line.rstrip("\n"), store)
        finally:
            if proc.poll() is None:
                proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
        time.sleep(2)


class Handler(BaseHTTPRequestHandler):
    store: Store
    token: str = ""
    prev: tuple[int, int] | None = None
    lock = threading.Lock()

    def do_GET(self) -> None:  # noqa: N802
        path = self.path.split("?", 1)[0]
        if self.token and path != "/health":
            expected = f"Bearer {self.token}"
            if not hmac.compare_digest(self.headers.get("Authorization", ""), expected):
                self._send(401, b'{"error":"unauthorized"}')
                return
        if path == "/health":
            self._send(200, json.dumps({"ok": True, "requests": len(self.store.snapshot())}).encode())
        elif path == "/requests":
            self._send(200, json.dumps(self.store.snapshot(), ensure_ascii=False).encode())
        elif path == "/hw":
            with self.lock:
                previous = Handler.prev
            body, current = hardware_payload(previous)
            with self.lock:
                Handler.prev = current
            self._send(200, json.dumps(body).encode())
        else:
            self._send(404, b'{"error":"not found"}')

    def _send(self, status: int, body: bytes) -> None:
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, _format: str, *_args) -> None:
        return


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8098)
    parser.add_argument("--container", default="infernix-zeus")
    parser.add_argument("--token", default=os.environ.get("ZEUS_TELEMETRY_TOKEN", ""))
    args = parser.parse_args()

    store = Store()
    threading.Thread(target=follow, args=(args.container, store), daemon=True).start()

    class BoundHandler(Handler):
        pass

    BoundHandler.store = store
    BoundHandler.token = args.token
    print(f"infernix telemetry on 0.0.0.0:{args.port} (auth={'on' if args.token else 'off'})", flush=True)
    ThreadingHTTPServer(("0.0.0.0", args.port), BoundHandler).serve_forever()


if __name__ == "__main__":
    main()
