#!/usr/bin/env python3
"""Merge a balancer config on the target host without dropping runtime secrets.

Usage: merge_config.py CURRENT.json NEW.json
- keeps admin_password / dashboard_token / queue_timeout_s / shutdown_drain_s from CURRENT
- keeps host-specific settings (trust_forwarded_for, local_overrides): whether a
  node sits behind a proxy and which addresses only make sense on that host are
  properties of the host, not of the repo config
- if CURRENT has a literal backend api_key and /etc/inference-balancer.env is
  missing or empty, writes that key to the env file and leaves the new config's
  `${...}` placeholder in place
- writes the result atomically with 0640 root:inference
Prints a short JSON summary; never prints secret values.
"""
import grp
import json
import os
import sys
import time

CONFIG = os.environ.get("BALANCER_CONFIG", "/opt/inference-balancer/config.json")
ENV = os.environ.get("BALANCER_ENV", "/etc/inference-balancer.env")
GROUP = grp.getgrnam("inference").gr_gid

if len(sys.argv) != 3:
    raise SystemExit("usage: merge_config.py CURRENT.json NEW.json")
current_path, new_path = sys.argv[1], sys.argv[2]
cur = json.load(open(current_path))
new = json.load(open(new_path))

for secret in ("admin_password", "dashboard_token"):
    if cur.get(secret) and not new.get(secret):
        new[secret] = cur[secret]
for runtime_key in ("queue_timeout_s", "shutdown_drain_s", "trust_forwarded_for", "local_overrides"):
    if runtime_key not in new and runtime_key in cur:
        new[runtime_key] = cur[runtime_key]

env_has_key = os.path.exists(ENV) and "INFERNIX_API_KEY=" in open(ENV).read()
if not env_has_key:
    for backend in cur.get("backends", []):
        key = backend.get("api_key")
        if key and "${" not in key:
            tmp = ENV + ".tmp"
            with open(tmp, "w") as fh:
                fh.write(f"INFERNIX_API_KEY={key}\n")
            os.chmod(tmp, 0o640)
            os.chown(tmp, 0, GROUP)
            os.replace(tmp, ENV)
            env_has_key = True
            break

backup = f"{CONFIG}.bak-{time.strftime('%Y%m%d-%H%M%S')}"
os.replace(CONFIG, backup)
tmp = CONFIG + ".tmp"
with open(tmp, "w") as fh:
    json.dump(new, fh, indent=2)
    fh.write("\n")
os.chmod(tmp, 0o640)
os.chown(tmp, 0, GROUP)
os.replace(tmp, CONFIG)

print(json.dumps({
    "admin_password_kept": bool(new.get("admin_password")),
    "dashboard_token_kept": bool(new.get("dashboard_token")),
    "queue_timeout_s": new.get("queue_timeout_s"),
    "env_key_present": env_has_key,
    "backup": backup.split("/")[-1],
}))
