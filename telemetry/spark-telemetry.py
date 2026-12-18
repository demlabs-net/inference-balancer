#!/usr/bin/env python3
"""Spark hardware + TensorFold per-request telemetry on port 8097.

The existing `spark-hw-forward.service` on zeus already forwards port 8097 to
spark-0, so adding `/requests` here avoids opening another forwarded port.
`/hw` keeps the old hardware payload used by the balancer; `/requests` returns
parsed `[tensorfold] done/ended` log lines with cached tokens, TTFT, decode
rate, finish reason and queue time.

Runs from the existing @reboot cron loop on spark-0:
    while true; do python3 /home/naeper/telemetry/hw.py; sleep 5; done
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
    r"\[tensorfold\] done (?P<id>\S+) "
    r"prompt=(?P<prompt>\d+) cached=(?P<cached>\d+) "
    r".*?tokens=(?P<tokens>\d+) "
    r".*?finish=(?P<finish>\S+) "
    r".*?accepted=(?P<accepted>\d+)/(?P<draft>\d+) "
    r"ttft=(?P<ttft>[\d.]+) decode=(?P<decode>[\d.]+) "
    r"elapsed=(?P<elapsed>[\d.]+) queued=(?P<queued>[\d.]+) "
    r"tok/s=(?P<tok_s>[\d.]+)"
)
ENDED_RE = re.compile(
    r"\[tensorfold\] ended (?P<id>\S+) reason=(?P<reason>\S+) "
    r"prompt=(?P<prompt>\d+) tokens=(?P<tokens>\d+) after=(?P<after>[\d.]+)s"
)
STAMP_RE = re.compile(r"^(?P<stamp>\S+)\s")
_SLOTS_CACHE = {"at": 0.0, "value": None}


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


def engine_slots() -> int | None:
    """Exact concurrent slot count of the running engine, parsed from the
    container's actual command line (`--max-num-seqs`, MTPLX etc.). Cached for
    3 seconds so polling /hw every second does not spawn docker repeatedly."""
    now = time.monotonic()
    if now - _SLOTS_CACHE["at"] < 3.0:
        return _SLOTS_CACHE["value"]
    value = None
    try:
        names = subprocess.check_output(
            ["docker", "ps", "--format", "{{.Names}}"], text=True, timeout=2
        ).split()
        for name in names:
            try:
                raw = subprocess.check_output(
                    ["docker", "inspect", "-f", "{{json .Config.Cmd}}", name],
                    text=True, timeout=2,
                )
                args = json.loads(raw) or []
            except Exception:
                continue
            for i, arg in enumerate(args):
                for flag in ("--max-num-seqs", "--max-active-requests"):
                    if arg == flag and i + 1 < len(args):
                        try:
                            value = max(1, int(args[i + 1]))
                        except ValueError:
                            pass
                    elif arg.startswith(flag + "="):
                        try:
                            value = max(1, int(arg.split("=", 1)[1]))
                        except ValueError:
                            pass
                    if value is not None:
                        break
                if value is not None:
                    break
            if value is not None:
                break
    except Exception:
        value = None
    _SLOTS_CACHE["at"] = now
    _SLOTS_CACHE["value"] = value
    return value


def gpu() -> tuple[float, float | None, float | None]:
    try:
        out = subprocess.run(
            ["nvidia-smi", "--query-gpu=utilization.gpu,temperature.gpu,power.draw",
             "--format=csv,noheader,nounits"],
            capture_output=True, text=True, timeout=5,
        ).stdout.strip()
        if out:
            util, temp, power = [part.strip() for part in out.split(",")]
            return float(util), float(temp), float(power)
    except Exception:
        pass
    return 0.0, None, None


def parse_stamp(line: str) -> float:
    match = STAMP_RE.match(line)
    if not match:
        return time.time()
    raw = match.group("stamp").replace("Z", "+00:00")
    try:
        return dt.datetime.fromisoformat(raw).timestamp()
    except ValueError:
        return time.time()


class Store:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._records: list[dict] = []
        self._seen: set[str] = set()

    def add(self, record: dict) -> None:
        rid = record.get("request_id")
        if not rid:
            return
        with self._lock:
            if rid in self._seen:
                return
            self._seen.add(rid)
            self._records.append(record)
            if len(self._records) > 500:
                old = self._records.pop(0)
                self._seen.discard(old.get("request_id", ""))

    def snapshot(self) -> list[dict]:
        with self._lock:
            return list(reversed(self._records))


def parse_line(line: str, store: Store) -> None:
    stamp = parse_stamp(line)
    match = DONE_RE.search(line)
    if match:
        g = match.groupdict()
        prompt = int(g["prompt"])
        cached = int(g["cached"])
        store.add({
            "time": stamp,
            "request_id": g["id"],
            "prompt_tokens": prompt,
            "cached_tokens": cached,
            "hit_rate": (cached / prompt) if prompt else None,
            "output_tokens": int(g["tokens"]),
            "finish": g["finish"],
            "accepted_tokens": int(g["accepted"]),
            "draft_tokens": int(g["draft"]),
            "ttft_s": float(g["ttft"]),
            "decode_s": float(g["decode"]),
            "elapsed_s": float(g["elapsed"]),
            "queued_s": float(g["queued"]),
            "decode_tok_s": float(g["tok_s"]),
            "source": "tensorfold-log",
        })
        return
    match = ENDED_RE.search(line)
    if match:
        g = match.groupdict()
        store.add({
            "time": stamp,
            "request_id": g["id"],
            "prompt_tokens": int(g["prompt"]),
            "cached_tokens": None,
            "hit_rate": None,
            "output_tokens": int(g["tokens"]),
            "finish": g["reason"],
            "accepted_tokens": None,
            "draft_tokens": None,
            "ttft_s": None,
            "decode_s": None,
            "elapsed_s": float(g["after"]),
            "queued_s": None,
            "decode_tok_s": None,
            "source": "tensorfold-log",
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
                body = b'{"error":"unauthorized"}'
                self.send_response(401)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
        if path == "/health":
            body = json.dumps({"ok": True, "requests": len(self.store.snapshot())}).encode()
            status = 200
        elif path == "/requests":
            body = json.dumps(self.store.snapshot(), ensure_ascii=False).encode()
            status = 200
        elif path == "/hw":
            current = cpu_sample()
            with self.lock:
                previous = Handler.prev
                Handler.prev = current
            cpu = 0.0
            if previous:
                dt_total = current[0] - previous[0]
                dt_idle = current[1] - previous[1]
                cpu = round(100 * (1 - dt_idle / dt_total), 1) if dt_total > 0 else 0.0
            total, used = meminfo()
            swap_used, swap_total = swap_bytes()
            util, temp, power = gpu()
            body = json.dumps({
                "cpu": cpu,
                "ram_used": used,
                "ram_total": total,
        "swap_used": swap_used,
        "swap_total": swap_total,
                "gpu_util": util,
                "gpu_temp": temp,
                "gpu_power": power,
                "gpus": [{
                    "index": 0,
                    "util": util,
                    "temp": temp,
                    "power": power,
                    "mem_used": used,
                    "mem_total": total,
                }],
                "skin_temp": thermal(),
                **({"engine_slots": engine_slots()} if engine_slots() is not None else {}),
            }).encode()
            status = 200
        else:
            body = b'{"error":"not found"}'
            status = 404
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
    parser.add_argument("--port", type=int, default=8097)
    parser.add_argument("--container", default="tensorfold")
    parser.add_argument("--token", default=os.environ.get("SPARK_TELEMETRY_TOKEN", ""))
    args = parser.parse_args()

    store = Store()
    threading.Thread(target=follow, args=(args.container, store), daemon=True).start()

    class BoundHandler(Handler):
        pass

    BoundHandler.store = store
    BoundHandler.token = args.token
    print(f"spark telemetry on 0.0.0.0:{args.port} (auth={'on' if args.token else 'off'})", flush=True)
    ThreadingHTTPServer(("0.0.0.0", args.port), BoundHandler).serve_forever()


if __name__ == "__main__":
    main()
