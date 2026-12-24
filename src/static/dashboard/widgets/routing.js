/* "Routing" widget: client → engine lanes with the live stage (prefill /
 * decode) and cache share, local or across the whole fleet. */

import { esc, fmtFixed, fmtPct } from "/static/ui.js";
import { flatEngine, mergeEngines, stageWord } from "/static/dash-core.js";
import { registerWidget, requestColor } from "/static/dash-registry.js";
import { F, fleetEngineRows } from "/static/dash-fleet.js";

registerWidget("routing", {
  title: "Routing",
  size: { w: 8, h: 6 },
  describe: "client → engine lanes with the live stage (prefill / decode) and cache share",
  schema() {
    return [
      { key: "source", label: "source", type: "select", options: ["local", "all"], def: "local" },
      { key: "clients", label: "max clients", type: "number", def: 6 },
      { key: "animate", label: "flow animation", type: "select", options: ["on", "off"], def: "on" },
    ];
  },
  mount(body, settings) {
    const source = settings.source || "local";
    const maxClients = Math.max(2, Math.min(12, Number(settings.clients) || 6));
    const animate = settings.animate !== "off";
    let last = null;
    return {
      resize() { if (last) this.update(last); },
      update(d) {
        last = d;
        // Too narrow means the grid has not sized us yet: drawing now would
        // freeze a squeezed picture until the next tick.
        if (body.clientWidth < 240) return;
        // Local or whole fleet, flattened to one shape.
        let engines;
        const localNode = (d.health && d.health.node) || "";
        if (source === "all") {
          const fleet = fleetEngineRows();
          if (!fleet) {
            body.innerHTML = `<div class="muted">fleet unavailable</div>`;
            return;
          }
          engines = mergeEngines(fleet.map((e) => flatEngine(e.name, e, e.node)),
            F.engines && F.engines.node).map((e) => [e.name, e]);
        } else {
          engines = Object.entries(d.engines || {}).map(([name, e]) => [name, flatEngine(name, e, null)]);
        }
        // In-flight work per engine: the proxy knows the client, the engine
        // telemetry knows the stage.
        const lanes = [];
        for (const [name, e] of engines) {
          for (const request of (e.live || [])) {
            // Only lanes we can attribute: the backend reports its own proxied
            // rows. An engine-native row with no client/ip would otherwise draw
            // as an "anonymous" lane for traffic a peer balancer proxied.
            if (!request.user && !request.ip) continue;
            lanes.push({
              engine: name,
              // Keep the (balancer, request id) pair apart: the colour hash is
              // built from `${node}:${id}`, and passing a pre-joined id here
              // appended a second colon, so the lane hue never matched the
              // Queue chip it is supposed to mirror.
              node: request.node || localNode,
              request_id: request.request_id,
              client: request.user || request.ip,
              stage: request.state === "decoding" ? "decode" : "prefill",
              tok_s: request.tok_s, prompt: request.prompt_tokens, generated: request.generated,
            });
          }
        }
        const clients = [];
        for (const lane of lanes) if (!clients.includes(lane.client)) clients.push(lane.client);
        clients.sort((a, b) => lanes.filter((l) => l.client === b).length - lanes.filter((l) => l.client === a).length);

        // Draw at the real pixel size: a fixed viewBox scaled into a wide or
        // tall widget clipped the engine cards and produced scrollbars.
        const style = getComputedStyle(body);
        const padX = parseFloat(style.paddingLeft) + parseFloat(style.paddingRight);
        const padY = parseFloat(style.paddingTop) + parseFloat(style.paddingBottom);
        const width = Math.max(320, Math.floor(body.clientWidth - padX));
        const height = Math.max(120, Math.floor(body.clientHeight - padY - 24));
        const rows = Math.max(1, Math.max(engines.length, Math.min(clients.length, maxClients)));
        const rowHeight = Math.max(28, Math.min(56, (height - 26) / rows));
        const cardWidth = Math.min(220, Math.max(140, width * 0.34));
        const engineY = new Map();
        engines.forEach(([name], index) => engineY.set(name, 26 + index * rowHeight + rowHeight / 2));
        const clientY = new Map();
        clients.slice(0, maxClients).forEach((name, index) => clientY.set(name, 26 + index * rowHeight + rowHeight / 2));

        const paths = lanes
          .filter((lane) => clientY.has(lane.client))
          .map((lane) => {
            const y0 = clientY.get(lane.client);
            const y1 = engineY.get(lane.engine);
            if (y1 == null) return "";
            // The lane wears the request's colour (the same chip the queue
            // shows); the stage is the line style — dashed prefill, solid decode.
            const color = requestColor(lane.node, lane.request_id);
            const dash = lane.stage === "prefill" ? ' stroke-dasharray="5 4"' : "";
            const cx = width * 0.45;
            return `<path class="lane${animate ? "" : " static"}" d="M ${Math.round(width * 0.22)} ${y0} C ${cx} ${y0}, ${cx} ${y1}, ${width - cardWidth - 8} ${y1}"
              stroke="${color}" stroke-width="${lane.tok_s > 40 ? 2.4 : 1.6}" fill="none" opacity=".9"${dash}/>`;
          }).join("");

        const clientLabels = clients.slice(0, maxClients).map((name) => {
          const y = clientY.get(name);
          const count = lanes.filter((l) => l.client === name).length;
          return `<g><circle cx="${Math.round(width * 0.22)}" cy="${y}" r="5" fill="#38d9f5"/>
            <text x="${Math.round(width * 0.22) - 10}" y="${y + 2}" text-anchor="end" fill="#d7e3f4" font-size="11">${esc(name)}</text>
            <text x="${Math.round(width * 0.22) - 10}" y="${y + 13}" text-anchor="end" fill="#7f93ac" font-size="9">${count} lane(s)</text></g>`;
        }).join("");

        const engineCards = engines.map(([name, e]) => {
          const y = engineY.get(name);
          const mine = lanes.filter((l) => l.engine === name);
          const prefill = mine.filter((l) => l.stage === "prefill").length;
          const decode = mine.length - prefill;
          const cache = e.cache;
          const tokS = e.tok_s || 0;
          // In the fleet view each balancer reports the same engine-level busy
          // count: the maximum is the engine's load, the sum would be a
          // multiple of it.
          const slotRatio = ((e.busy_max ?? e.busy) || 0) / Math.max(1, e.gate_slots || 1);
          // No measured rate yet (prefill / first decode step): "0.0 tok/s"
          // reads as idle. Show the stage instead, pulsing in the stage colour.
          const stageColor = e.stage === "reading" ? "#ffc857" : e.stage === "generating" ? "#3ee08f" : "#7f93ac";
          const active = prefill + decode > 0 || ((e.busy_max ?? e.busy) || 0) > 0;
          const rateText = tokS > 0
            ? `${fmtFixed(tokS, 1)} tok/s`
            : (active ? `<tspan fill="${stageColor}" class="pulse">${stageWord(e.stage)}…</tspan>` : "idle");
          const x = width - cardWidth;
          return `<g>
            <rect x="${x}" y="${y - 17}" width="${cardWidth - 4}" height="34" rx="8"
              fill="rgba(13,21,34,.95)" stroke="${e.up ? "#24374f" : "#4a2430"}"/>
            <text x="${x + 8}" y="${y - 3}" fill="#d7e3f4" font-size="11">${esc(name)}${e.up ? "" : " · down"}</text>
            <text x="${x + 8}" y="${y + 9}" fill="#7f93ac" font-size="9">${rateText} · ${prefill} prefill · ${decode} decode${cache == null ? "" : " · cache " + fmtPct(cache)}</text>
            <rect x="${x}" y="${y + 20}" width="${cardWidth - 4}" height="3" rx="1.5" fill="#0a1019"/>
            <rect x="${x}" y="${y + 20}" width="${Math.round((cardWidth - 4) * Math.min(1, slotRatio))}" height="3" rx="1.5"
              fill="${slotRatio >= 0.9 ? "#ff5b6e" : slotRatio >= 0.6 ? "#ffc857" : "#3ee08f"}"/>
          </g>`;
        }).join("");

        const idle = lanes.length === 0;
        body.innerHTML = `<div style="position:relative">
            <svg viewBox="0 0 ${width} ${height}" width="${width}" height="${height}" style="display:block">
              <text x="0" y="12" fill="#7f93ac" font-size="9">CLIENTS</text>
              <text x="${width - cardWidth}" y="12" fill="#7f93ac" font-size="9">ENGINES</text>
              ${clientLabels}
              ${paths}
              ${engineCards}
            </svg>
            <div class="legend" style="margin-top:6px">
              <span class="muted">line colour = request (same as Queue)</span>
              <span><i style="background:#7f93ac"></i>dashed — prefill</span>
              <span><i style="background:#7f93ac"></i>solid — decode</span>
              ${idle ? '<span class="muted">no active requests</span>' : ""}
            </div>
          </div>`;
      },
    };
  },
});
