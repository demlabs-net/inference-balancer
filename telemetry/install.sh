#!/usr/bin/env bash
# Install the Spark telemetry sidecar (user systemd service).
# Usage: ./install.sh [ssh-host]   (default: spark-0)
set -euo pipefail

HOST="${1:-spark-0}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

scp "$HERE/spark-telemetry.py" "$HOST:/tmp/spark-telemetry.py"
scp "$HERE/spark-telemetry.service" "$HOST:/tmp/spark-telemetry.service"

ssh "$HOST" '
  set -e
  install -d -m 755 /home/naeper/telemetry /home/naeper/.config/systemd/user
  install -m 755 /tmp/spark-telemetry.py /home/naeper/telemetry/hw.py
  install -m 644 /tmp/spark-telemetry.service /home/naeper/.config/systemd/user/spark-telemetry.service
  systemctl --user daemon-reload
  systemctl --user enable spark-telemetry
  systemctl --user restart spark-telemetry
  loginctl enable-linger naeper
  systemctl --user --no-pager --lines=5 status spark-telemetry
'
