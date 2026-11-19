#!/usr/bin/env python3
"""oMLX per-request telemetry and macOS hardware for the balancer, port 8099.

oMLX writes one summary line per finished request:

    2026-11-06 14:22:33,236 - omlx.server - INFO - Chat completion: model=...,
    1998 tokens in 55.78s (46.2 tok/s), prompt: 98830, finish_reason=stop,
    max_tokens=32768, request_max_tokens=None, stream_model_ttft=12.52s, ...

and, separately, one line per prefix-cache restore:

    ... - omlx.scheduler - INFO - Prefix cache restore for <uuid>:
    source=paged cached=96256 suffix=2574 blocks=47 lookup=... reconstruct=...

The completion line has no request id, but a restore's `cached + suffix`
equals that request's prompt token count, so the records are paired by size
(nearest restore in time, claimed once). No match means a cold prompt with no
cached tokens, which is a real 0% hit, not missing data.

`/hw` reports the Mac's unified memory: CPU busy share from top, RAM from
vm_stat, and the model's resident footprint from the engine's own
`model_memory=` line. Apple silicon exposes no separate VRAM and no GPU load
without root, so those fields stay at zero rather than being invented.

Run:  python3 mac-telemetry.py --port 8099 --log ~/.omlx/logs/launchd.err.log
"""
from __future__ import annotations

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

CHAT_RE = re.compile(
    r"Chat completion: model=(?P<model>[^,]+), (?P<tokens>[\d,]+) tokens in "
    r"(?P<elapsed>[\d.]+)s \((?P<decode>[\d.]+) tok/s\), prompt: (?P<prompt>[\d,]+), "
    r"finish_reason=(?P<finish>\w+), max_tokens=(?P<max_tokens>\w+), "
    r".*?stream_model_ttft=(?P<ttft>[\d.]+)s"
)
RESTORE_RE = re.compile(
    r"Prefix cache restore for (?P<id>[0-9a-f-]{36}): source=(?P<source>\w+) "
    r"cached=(?P<cached>[\d,]+) suffix=(?P<suffix>[\d,]+)"
)
MODEL_MEM_RE = re.compile(r"model_memory=(?P<gb>[\d.]+)GB")
STAMP_RE = re.compile(r"^(?P<stamp>\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d{3})")


def read(path: str) -> str:
    try:
        with open(path) as fh:
            return fh.read()
    except Exception:
        return ""


def parse_stamp(line: str) -> float:
    match = STAMP_RE.match(line)
    if not match:
        return time.time()
    try:
        return dt.datetime.strptime(match.group("stamp"), "%Y-%m-%d %H:%M:%S,%f").timestamp()
    except ValueError:
        return time.time()


def number(raw: str) -> int:
    return int(raw.replace(",", ""))


class Store:
    """Completed requests plus the pending prefix-cache restores they claim."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._records: list[dict] = []
        self._seen: set[str] = set()
        self._restores: list[dict] = []
        self._calls = 0
        self._output_tokens = 0
        self._model_memory_gb = 0.0

    def add_restore(self, entry: dict) -> None:
        with self._lock:
            self._restores.append(entry)
            # A restore is claimed within seconds; keep an hour of slack only.
            if len(self._restores) > 2000:
                self._restores = self._restores[-1000:]

    def claim_restore(self, prompt: int, when: float) -> dict | None:
        """The restore whose cached+suffix matches this prompt, newest first."""
        best = None
        with self._lock:
            for entry in reversed(self._restores):
                if entry.get("claimed"):
                    continue
                if entry["cached"] + entry["suffix"] != prompt:
                    continue
                if when - entry["time"] > 3600:
                    continue
                best = entry
                break
            if best is not None:
                best["claimed"] = True
        return best

    def add(self, record: dict) -> None:
        key = record.get("request_id")
        if not key:
            return
        with self._lock:
            if key in self._seen:
                return
            self._seen.add(key)
            self._records.append(record)
            self._calls += 1
            self._output_tokens += record.get("output_tokens") or 0
            if len(self._records) > 500:
                old = self._records.pop(0)
                self._seen.discard(old.get("request_id", ""))

    def set_model_memory(self, gb: float) -> None:
        with self._lock:
            self._model_memory_gb = gb

    def model_memory(self) -> float:
        with self._lock:
            return self._model_memory_gb

    def totals(self) -> dict:
        with self._lock:
            return {"requests": self._calls, "output_tokens": self._output_tokens}

    def snapshot(self) -> list[dict]:
        with self._lock:
            return list(reversed(self._records))


def parse_line(line: str, store: Store) -> None:
    memory = MODEL_MEM_RE.search(line)
    if memory:
        store.set_model_memory(float(memory.group("gb")))

    restore = RESTORE_RE.search(line)
    if restore:
        store.add_restore({
            "time": parse_stamp(line),
            "id": restore.group("id"),
            "cached": number(restore.group("cached")),
            "suffix": number(restore.group("suffix")),
            "claimed": False,
        })
        return

    chat = CHAT_RE.search(line)
    if not chat:
        return
    stamp = parse_stamp(line)
    prompt = number(chat.group("prompt"))
    output = number(chat.group("tokens"))
    elapsed = float(chat.group("elapsed"))
    ttft = float(chat.group("ttft"))
    hit = store.claim_restore(prompt, stamp)
    cached = hit["cached"] if hit else 0
    finish = chat.group("finish")
    store.add({
        "time": stamp,
        # The same second can hold two completions; the prompt size keeps the
        # id unique enough for the store's de-duplication.
        "request_id": f"omlx-{int(stamp)}-{prompt}-{output}",
        "prompt_tokens": prompt,
        "cached_tokens": cached,
        "hit_rate": (cached / prompt) if prompt else 0.0,
        "output_tokens": output,
        "finish": finish,
        "ttft_s": ttft,
        "elapsed_s": elapsed,
        "decode_tok_s": float(chat.group("decode")),
        "prefill_tok_s": (prompt / ttft) if ttft > 0 else None,
        "source": "omlx-log",
    })


def follow(log_path: str, store: Store) -> None:
    """Read the log from the start once, then stream: the sidecar's totals
    survive its own restart instead of dropping to zero."""
    while True:
        try:
            with open(log_path, "r", errors="replace") as fh:
                while True:
                    line = fh.readline()
                    if not line:
                        time.sleep(0.5)
                        continue
                    parse_line(line.rstrip("\n"), store)
        except Exception:
            time.sleep(2)


def cpu_busy() -> float:
    """Busy share of all cores from one `ps` snapshot (~20 ms).

    `top -l 2` costs about two seconds here and the balancer gives /hw only
    1.5 s, so the hardware payload used to time out and the dashboard showed
    no memory gauge at all. ps reports each process's recent CPU as a share of
    one core, so the sum divided by the core count is the same 0..100 scale
    the other nodes report.
    """
    try:
        out = subprocess.run(
            ["ps", "-A", "-o", "%cpu="], capture_output=True, text=True, timeout=3
        ).stdout
        # A Russian locale prints ps as "393,2": float() rejects the comma and
        # the gauge silently read 0% all day.
        total = sum(float(x.replace(",", ".")) for x in out.split() if x)
        cores = os.cpu_count() or 1
        return round(min(100.0, total / cores), 1)
    except Exception:
        return 0.0


def chip_name() -> str:
    try:
        return subprocess.run(
            ["sysctl", "-n", "machdep.cpu.brand_string"],
            capture_output=True, text=True, timeout=3,
        ).stdout.strip() or "Apple silicon"
    except Exception:
        return "Apple silicon"


# Absolute paths: the cron environment has a minimal PATH, so plain "sysctl"
# failed with FileNotFoundError and /hw reported no memory at all.
SYSCTL = "/usr/sbin/sysctl"
VM_STAT = "/usr/bin/vm_stat"


def memory() -> tuple[int, int]:
    total = 0
    for binary in (SYSCTL, "sysctl"):
        try:
            total = int(subprocess.run(
                [binary, "-n", "hw.memsize"], capture_output=True, text=True, timeout=4
            ).stdout.strip())
            break
        except Exception:
            continue
    page = 16384
    used = 0
    text = read_vm_stat()
    values = {}
    for line in text.splitlines():
        key, _, raw = line.partition(":")
        raw = raw.strip().rstrip(".")
        if raw.isdigit():
            values[key.strip()] = int(raw)
    if "page size of" in text:
        match = re.search(r"page size of (\d+) bytes", text)
        if match:
            page = int(match.group(1))
    used = (values.get("Pages active", 0) + values.get("Pages wired down", 0)
            + values.get("Pages occupied by compressor", 0)) * page
    return total, min(used, total)


def read_vm_stat() -> str:
    for binary in (VM_STAT, "vm_stat"):
        try:
            return subprocess.run([binary], capture_output=True, text=True, timeout=4).stdout
        except Exception:
            continue
    return ""


def swap_bytes() -> tuple[int, int]:
    """(used, total) swap in bytes — macOS reports it as `vm.swapusage`."""
    for binary in (SYSCTL, "sysctl"):
        try:
            text = subprocess.run(
                [binary, "-n", "vm.swapusage"], capture_output=True, text=True, timeout=4
            ).stdout
        except Exception:
            continue
        used = re.search(r"used = ([0-9.]+)([MG])", text)
        total = re.search(r"total = ([0-9.]+)([MG])", text)
        if not used or not total:
            continue
        scale = {"M": 1024 ** 2, "G": 1024 ** 3}
        return (
            int(float(used.group(1)) * scale[used.group(2)]),
            int(float(total.group(1)) * scale[total.group(2)]),
        )
    return 0, 0


_HW_LOCK = threading.Lock()
_HW_CACHE = {"at": 0.0, "cpu": 0.0, "total": 0, "used": 0}


def hardware_sample() -> tuple[float, int, int]:
    """CPU and memory, cached for five seconds: `top` costs 1-2 s here."""
    with _HW_LOCK:
        now = time.time()
        if now - _HW_CACHE["at"] > 2.0:
            total, used = memory()
            _HW_CACHE.update({"at": now, "cpu": cpu_busy(), "total": total, "used": used})
        return _HW_CACHE["cpu"], _HW_CACHE["total"], _HW_CACHE["used"]


def hardware_payload(store: Store) -> dict:
    cpu, total, used = hardware_sample()
    swap_used, swap_total = swap_bytes()
    model_gb = store.model_memory()
    return {
        "cpu": cpu,
        "ram_used": used,
        "ram_total": total,
        "swap_used": swap_used,
        "swap_total": swap_total,
        # Unified memory: the model's resident footprint is the "VRAM" the
        # dashboard can show, and it comes from the engine's own log line.
        "gpu_util": 0.0,
        "gpu_temp": None,
        "gpu_power": 0.0,
        "gpu_mem_used": int(model_gb * 1024 ** 3),
        "gpu_mem_total": total,
        "gpus": [],
        "gpu_name": chip_name(),
        "skin_temp": None,
        "unified": True,
    }


class Handler(BaseHTTPRequestHandler):
    store: Store
    log_path: str = ""
    token: str = ""

    def do_GET(self) -> None:  # noqa: N802
        path = self.path.split("?", 1)[0]
        if self.token and path != "/health":
            expected = f"Bearer {self.token}"
            if not hmac.compare_digest(self.headers.get("Authorization", ""), expected):
                self._send(401, b'{"error":"unauthorized"}')
                return
        if path == "/health":
            body = {"ok": True, "requests": len(self.store.snapshot()),
                    "totals": self.store.totals()}
            self._send(200, json.dumps(body).encode())
        elif path == "/requests":
            # Newest first and capped: the balancer keeps 100 and aborts the
            # read after 800 ms, so a 500-record body only risks timeouts.
            body = {"totals": self.store.totals(), "requests": self.store.snapshot()[:100]}
            self._send(200, json.dumps(body, ensure_ascii=False).encode())
        elif path == "/hw":
            self._send(200, json.dumps(hardware_payload(self.store)).encode())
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
    parser.add_argument("--port", type=int, default=8099)
    parser.add_argument("--log", default=os.path.expanduser("~/.omlx/logs/launchd.err.log"))
    parser.add_argument("--token-file", default=os.path.expanduser("~/.omlx/telemetry_token"))
    args = parser.parse_args()

    token = read(args.token_file).strip()
    store = Store()
    threading.Thread(target=follow, args=(args.log, store), daemon=True).start()

    Handler.store = store
    Handler.log_path = args.log
    Handler.token = token
    print(f"omlx telemetry on 0.0.0.0:{args.port} (auth={'on' if token else 'off'})", flush=True)
    ThreadingHTTPServer(("0.0.0.0", args.port), Handler).serve_forever()


if __name__ == "__main__":
    main()
