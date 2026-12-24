/* Fleet polling: /api/fleet/queue, /api/fleet/requests and /api/fleet/engines
 * fan out to every peer balancer, so they are only polled while a widget
 * actually shows fleet data. The last snapshots stay available for widgets
 * that fall back from "all" to local. */

import { meta } from "/static/dash-registry.js";

export const F = {
  queue: null,
  requests: null,
  engines: null,
};

/// Fleet endpoints are expensive: poll only when a widget needs them.
export function needsFleet() {
  for (const info of meta.values()) {
    // The queue view lists requests, and its rows live in `/api/fleet/queue`
    // (self + peers) even in local mode.
    if (info.type === "queue") return true;
    if (["requests", "engines", "routing"].includes(info.type)
        && (info.settings.source || "local") === "all") return true;
  }
  return false;
}

/// Every engine of the fleet, flattened: `{node, ...engine}` so a widget can
/// group by node without caring where the row came from.
export function fleetEngineRows() {
  if (!F.engines) return null;
  const rows = (F.engines.engines || []).map((e) => ({ ...e, node: F.engines.node }));
  for (const peer of F.engines.peers || []) {
    for (const e of peer.engines || []) rows.push({ ...e, node: peer.node });
  }
  return rows;
}

let fleetPolling = false;
export async function pollFleet() {
  // The fan-out can take ~1.5 s; the interval is 2 s, so a slow fleet must not
  // stack a second poll on top of the first.
  if (fleetPolling || !needsFleet()) return;
  fleetPolling = true;
  try {
    const [queue, requests, engines] = await Promise.all([
      fetch("/api/fleet/queue", { cache: "no-store" }).then((r) => (r.ok ? r.json() : null)),
      fetch("/api/fleet/requests", { cache: "no-store" }).then((r) => (r.ok ? r.json() : null)),
      fetch("/api/fleet/engines", { cache: "no-store" }).then((r) => (r.ok ? r.json() : null)),
    ]);
    F.queue = queue;
    F.requests = requests;
    if (engines) F.engines = engines;
  } catch (err) {
    /* keep the last fleet snapshot */
  } finally {
    fleetPolling = false;
  }
}
