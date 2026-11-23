#!/usr/bin/env bash
# Safe deploy of Inference Balancer to BALANCER_HOST (default root@atlant-llm0).
#
# Builds the release binary, uploads it and config.json, merges runtime secrets
# on the target (admin_password/dashboard_token/queue_timeout_s), restarts the
# unit, verifies /api/dashboard and admin auth, and rolls back on failure.
set -euo pipefail

HOST="${BALANCER_HOST:-root@atlant-llm0}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STAMP="$(date +%Y%m%d-%H%M%S)"
TMP="/tmp/inference-balancer-deploy-$STAMP"
REMOTE="/opt/inference-balancer"
UNIT="inference-balancer"

echo "[deploy] build"
( cd "$ROOT" && cargo test --release && cargo build --release )

echo "[deploy] upload"
ssh "$HOST" "mkdir -p $TMP"
scp "$ROOT/target/release/inference-balancer" "$HOST:$TMP/inference-balancer"
scp "$ROOT/config.json" "$HOST:$TMP/config.json"
scp "$ROOT/deploy/merge_config.py" "$HOST:$TMP/merge_config.py"

echo "[deploy] merge + install"
ssh "$HOST" "set -e
  # Serialize deploys: two overlapping restarts (each waiting out its drain)
  # leave the unit without a listener for minutes, and that is an ECONNREFUSED
  # for every agent in the swarm. Held for this whole session.
  exec 9>/run/inference-balancer-deploy.lock
  if ! flock -n 9; then echo '[deploy] another deploy is running on the target; exiting'; exit 3; fi
  install -m 600 $REMOTE/config.json $TMP/config.json.old
  install -m 755 $REMOTE/inference-balancer $TMP/inference-balancer.old
  python3 $TMP/merge_config.py $TMP/config.json.old $TMP/config.json
  install -m 755 $TMP/inference-balancer $REMOTE/inference-balancer.new
  mv $REMOTE/inference-balancer.new $REMOTE/inference-balancer
  # Prefer a quiet moment: the drain keeps serving, but a restart at zero
  # in-flight finishes in seconds instead of waiting out the drain cap.
  for i in \$(seq 1 30); do
    n=\$(curl -s -m 2 http://127.0.0.1:20129/balancer/metrics | awk '/^inference_balancer_inflight/{s+=\$2} END{print s+0}')
    [ \"\${n:-0}\" = 0 ] && break
    sleep 1
  done
  systemctl restart $UNIT
  # Startup waits for the store: NATS connect plus the first snapshot can take
  # half a minute when the first NATS server is slow, so poll generously instead
  # of a fixed sleep — a 30 s window caused a bogus rollback.
  for i in \$(seq 1 90); do
    code=\$(curl -s -m 2 -o /dev/null -w '%{http_code}' http://127.0.0.1:20129/healthz || true)
    [ \"\$code\" = 200 ] && [ \"\$(systemctl is-active $UNIT)\" = active ] && break
    sleep 1
  done
  active=0; systemctl is-active --quiet $UNIT && active=1 || true
  dash=\$(curl -s -m 10 -o /dev/null -w '%{http_code}' http://127.0.0.1:20129/api/dashboard || true)
  admin=\$(curl -s -m 10 -o /dev/null -w '%{http_code}' http://127.0.0.1:20129/api/admin/state || true)
  echo \"[deploy] active=\$active dashboard=\$dash admin_no_auth=\$admin\"
  if [ \"\$active\" != 1 ] || [ \"\$dash\" != 200 ] || [ \"\$admin\" != 401 ]; then
    echo '[deploy] verification failed, rolling back' >&2
    install -m 640 -g inference $TMP/config.json.old $REMOTE/config.json
    install -m 755 $TMP/inference-balancer.old $REMOTE/inference-balancer
    systemctl restart $UNIT || true
    exit 1
  fi
"

echo "[deploy] ok; backups on target in $TMP"
