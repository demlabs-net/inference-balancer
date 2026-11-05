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
