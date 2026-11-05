#!/usr/bin/env bash
# Install the Infernix telemetry sidecar on the local Zeus host.
# Requires /etc/infernix-telemetry.env with ZEUS_TELEMETRY_TOKEN.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if [ ! -r /etc/infernix-telemetry.env ]; then
    echo "missing /etc/infernix-telemetry.env (ZEUS_TELEMETRY_TOKEN)" >&2
    exit 1
fi

sudo install -m 755 -o naeper -g naeper "$HERE/infernix-telemetry.py" /home/naeper/infernix-telemetry.py
sudo install -m 644 "$HERE/infernix-telemetry.service" /etc/systemd/system/infernix-telemetry.service
sudo systemctl daemon-reload
sudo systemctl enable infernix-telemetry
sudo systemctl restart infernix-telemetry
sudo systemctl --no-pager --lines=5 status infernix-telemetry
