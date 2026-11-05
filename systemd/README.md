# Systemd units

`strata.service` is the single inference-server unit. `inference-health.timer`
runs `inference-health.service`, which probes `strata.service` every two minutes
and restarts it only after the model-load grace period.

Install on the inference host:

```sh
install -m 644 strata.service inference-health.service inference-health.timer /etc/systemd/system/
install -m 755 inference-health.sh /usr/local/sbin/inference-health.sh
systemctl daemon-reload
systemctl enable --now strata.service inference-health.timer
```

Old per-model `strata-abliterated`, `strata-health` and `strata-balancer` units
are archived on the host under `/etc/systemd/system/archive/`. The production
balancer is a different unit, `inference-balancer.service`; the legacy
`strata-balancer` binary/config is archived under `/opt/archive/`.
