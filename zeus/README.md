# Inference Balancer on zeus (backup entry point)

Runs the balancer locally on zeus so LAN and wg clients do not depend on the
lossy wg path to atlant (the hub 5.128.82.19 drops ~12% of packets).

Build and run (files live in /opt/zeus-balancer on the host):

```sh
cd /opt/zeus-balancer
docker build -t inference-balancer:local .
docker run -d --name zeus-balancer --restart unless-stopped --network host \
  -v /opt/zeus-balancer/config.json:/etc/inference-balancer/config.json:ro \
  -v /run/systemd/resolve/stub-resolv.conf:/etc/resolv.conf:ro \
  --env-file /etc/zeus-balancer.env inference-balancer:local
```

- `--network host` is required: the backends are reached on loopback
  (atlant's Strata via the VPS forward on 127.0.0.1:48081, Infernix on
  127.0.0.1:8095, the sidecars on 127.0.0.1:8098).
- The base image must be `debian:trixie-slim`: the binary is linked against
  glibc 2.39 and refuses to start on bookworm.
- `admin_password` is not committed; the host copy in /opt/zeus-balancer keeps it.
- Secrets come from `/etc/zeus-balancer.env` (copied from atlant).
- Mount the host's `stub-resolv.conf` read-only: Docker snapshots
  `/etc/resolv.conf` at container creation, and a stale copy still pointing at
  the dead fs-m hub (`10.0.44.1`) resolved `atlant.demlabs` to an unreachable
  mesh address, marking the atlant backend down (30.12).

atlant is reachable for this balancer at `http://127.0.0.1:48081`, which
`atlant-vps-forwards.service` tunnels over the VPS instead of the wg hub.
