#!/bin/bash
# Self-healing probe for the Strata inference server (systemd timer every 2 min).
#
# Why (15.10.2026, atlant): under huge-prompt load server.py can be killed /
# exit cleanly while an orphan still holds the API port — systemd then shows
# the unit as active but the endpoint returns empty responses. Restarting the
# whole unit (cgroup kill) releases the port and reloads the model.
#
# Load grace (26.10.2026): a model load takes 10-40 min on the big splits, and
# /v1/models answers nothing until it is done. Without the grace the probe
# killed every restart while it was still loading — an endless restart loop
# that left the engine down. The probe only restarts when the unit's main
# process has been up longer than LOAD_GRACE and still reports no loaded model
# (or is dead).
#
# $1 = unit name, $2 = port, $3 = cooldown seconds between auto-restarts.
set -u
UNIT=${1:-strata.service}
PORT=${2:-48081}
COOLDOWN=${3:-600}
LOAD_GRACE=${LOAD_GRACE:-3600}   # seconds to allow for a cold model load
STAMP=/run/inference-health-$UNIT.stamp

# 30 s, not 12: a busy engine can take longer to answer /v1/models while a
# huge prompt is being read; a false timeout restarts a healthy engine.
body=$(curl -s -m 30 "http://127.0.0.1:$PORT/v1/models" 2>/dev/null)
if printf '%s' "$body" | grep -q '"status" *: *{"value": *"loaded"'; then
  exit 0
fi

main_pid=$(systemctl show "$UNIT" -p MainPID --value 2>/dev/null)
if [ "${main_pid:-0}" -gt 0 ]; then
  et=$(ps -o etimes= -p "$main_pid" 2>/dev/null | tr -d ' ')
  if [ -n "$et" ] && [ "$et" -lt "$LOAD_GRACE" ]; then
    echo "$(date -Is) health: :$PORT has no loaded model yet, but $UNIT is $et s into its load (grace $LOAD_GRACE) - leaving it alone"
    exit 0
  fi
fi

now=$(date +%s)
last=$(cat "$STAMP" 2>/dev/null || echo 0)
if [ $((now - last)) -ge "$COOLDOWN" ]; then
  echo "$now" > "$STAMP"
  echo "$(date -Is) health: no loaded model on :$PORT, restarting $UNIT"
  systemctl restart "$UNIT"
else
  echo "$(date -Is) health: :$PORT unhealthy, in cooldown, not restarting"
fi
