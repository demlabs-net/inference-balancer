# TensorFold / Infernix request telemetry sidecars

## Spark / TensorFold

`spark-telemetry.py` exposes completed TensorFold requests as JSON:

- `/hw` — CPU/RAM/GPU/temperature (the old hardware payload);
- `/requests` — parsed `docker logs tensorfold` records with `cached_tokens`,
  `hit_rate`, `ttft_s`, `decode_tok_s`, `elapsed_s`, `queued_s` and `finish`;
- `/health` — `{"ok": true, "requests": N}`.

The service listens on port 8097. On Spark that port is already forwarded by
the host's existing hardware forward, so no extra port is required.

If `SPARK_TELEMETRY_TOKEN` is set in
`/home/naeper/telemetry/telemetry.env` (mode 0600), `/hw` and `/requests`
require `Authorization: Bearer <token>`; `/health` stays open. Set the same
value in the balancer environment and configure the node as:

```json
"hw_url": "http://10.0.33.2:8097/hw",
"requests_url": "http://10.0.33.2:8097/requests",
"telemetry_token": "${SPARK_TELEMETRY_TOKEN}"
```

Install as a user service on Spark:

```sh
./install.sh spark-0
```

or manually:

```sh
install -m 755 spark-telemetry.py /home/naeper/telemetry/hw.py
install -m 644 spark-telemetry.service /home/naeper/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now spark-telemetry
loginctl enable-linger naeper
```

Parser tests are offline and need no Spark or Docker:

```sh
python3 -m unittest -v test_spark_telemetry.py
```

The balancer node then uses:

```json
"hw_url": "http://10.0.33.2:8097/hw",
"requests_url": "http://10.0.33.2:8097/requests"
```

`requests_url` is optional: without it the balancer falls back to its own
proxy-observed completion log.

## Mac Studio / oMLX

`mac-telemetry.py` reads `~/.omlx/logs/launchd.err.log` on port **8099**. It
pairs each `Chat completion:` line with the `Prefix cache restore for <uuid>`
line whose `cached + suffix` equals that request's prompt size, which is where
the hit rate comes from; a cold prompt legitimately stays at 0%. `/requests`
answers `{"totals": {...}, "requests": [...]}` (newest 100) so the dashboard's
"done" works on an engine without a metrics endpoint, and `/hw` reports the
Mac's unified memory plus the model footprint from the engine's own
`model_memory=` line.

Two details that broke the first version:

- `/hw` must answer well inside the balancer's **1500 ms** timeout. `top -l 2`
  costs ~2 s here, so the hardware payload arrived only now and then and the
  dashboard showed no memory gauge; one `ps -A -o %cpu=` snapshot takes ~20 ms.
- The host locale prints `ps` values as `393,2`; `float()` throws on the comma
  and the CPU gauge silently read 0%.

Install and keep alive (a GUI-domain LaunchAgent cannot be bootstrapped over
SSH — macOS answers `125: Domain does not support specified action`):

```sh
install -m 755 mac-telemetry.py ~/telemetry/mac-telemetry.py
printf '%s' "$TOKEN" > ~/.omlx/telemetry_token && chmod 600 ~/.omlx/telemetry_token
crontab -l | { cat; echo "@reboot $HOME/telemetry/keepalive.sh"; \
  echo "*/5 * * * * $HOME/telemetry/keepalive.sh"; } | crontab -
```

`keepalive.sh` starts the sidecar only when it is not already running.
`com.naeper.omlx.telemetry.plist` is kept for a console login, where launchd
can load it normally.

Node config:

```json
"hw_url": "http://10.0.33.4:8099/hw",
"requests_url": "http://10.0.33.4:8099/requests",
"telemetry_token": "${MAC_TELEMETRY_TOKEN}"
```

## Zeus / Infernix

`infernix-telemetry.py` does the same for `docker logs infernix-zeus` on port
8098. It parses the `req#N done ...` line: prompt/output, cache hit, TTFT,
queue, prefill/decode rate and finish reason, and serves `/hw` with CPU, RAM,
GPU, temperature and power. The system service runs as `naeper` with the
docker group:

```sh
install -m 755 infernix-telemetry.py /home/naeper/infernix-telemetry.py
install -m 644 infernix-telemetry.service /etc/systemd/system/
# /etc/infernix-telemetry.env: ZEUS_TELEMETRY_TOKEN=...
systemctl daemon-reload
systemctl enable --now infernix-telemetry
```

Configure the Zeus node with:

```json
"hw_url": "http://10.0.33.2:8098/hw",
"requests_url": "http://10.0.33.2:8098/requests",
"telemetry_token": "${ZEUS_TELEMETRY_TOKEN}"
```

Tests are offline:

```sh
python3 -m unittest -v test_infernix_telemetry.py
```
