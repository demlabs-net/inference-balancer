/* "Chart" widget: a rolling time series per engine (tps, queue, busy, temp,
 * cpu, mem) drawn by IBCharts — hover tooltip, toggleable legend, DPR-aware. */

import { esc, fmtCompact } from "/static/ui.js";
import IBCharts, { colorFor } from "/static/charts.js";
import { clock, flatEngine } from "/static/dash-core.js";
import { registerWidget } from "/static/dash-registry.js";

registerWidget("chart", {
  title: "Chart",
  size: { w: 6, h: 4 },
  describe: "a time series per engine: metric, palette, fixed or automatic scale, area fill",
  schema() {
    return [
      { key: "metric", label: "metric", type: "select", options: ["tps", "queue", "busy", "temp", "cpu", "mem"], def: "tps" },
      { key: "limit", label: "samples", type: "number", def: 120 },
      { key: "palette", label: "palette", type: "select", options: ["auto", "vivid", "cool", "warm", "mono"], def: "auto" },
      { key: "scale", label: "scale", type: "select", options: ["auto", "fixed"], def: "auto" },
      { key: "max", label: "scale max (fixed)", type: "number", def: 0 },
      { key: "fill", label: "area fill", type: "select", options: ["on", "off"], def: "on" },
      { key: "legend", label: "legend", type: "select", options: ["on", "off"], def: "on" },
    ];
  },
  mount(body, settings) {
    const metric = settings.metric || "tps";
    const capacity = Math.max(20, Math.min(600, Number(settings.limit) || 120));
    const palette = settings.palette || "auto";
    const history = new Map();   // engine name -> rolling values
    const times = [];            // one label per sample, aligned with history

    body.innerHTML = `<div class="muted" style="font-size:10px;margin:0 0 3px"></div><canvas height="120"></canvas>`;
    // gridstack lays a 10px-tall resize strip across the bottom edge of every
    // item (z-index 100). A legend drawn under it can only ever start a
    // resize, so keep the body clear of that strip.
    body.style.paddingBottom = "14px";
    const caption = body.querySelector("div");
    const canvas = body.querySelector("canvas");
    let chart = null;

    const sample = (d) => {
      const points = new Map();
      for (const [name, e] of Object.entries(d.engines || {})) {
        // One normalisation (flatEngine) for every widget: the Mac sidecar's
        // GiB-shaped memory block and Strata's null tok_s must read the same
        // here as on the engine card.
        const fe = flatEngine(name, e, null);
        let value = 0;
        if (metric === "tps") value = fe.tok_s || 0;
        else if (metric === "queue") value = fe.queued || 0;
        else if (metric === "busy") value = fe.busy || 0;
        else if (metric === "temp") value = fe.gpu_temp || 0;
        else if (metric === "cpu") value = fe.cpu || 0;
        else if (metric === "mem") value = fe.ram_used || 0;
        points.set(name, value);
      }
      return points;
    };

    const chartHeight = () => {
      /* clientHeight includes the body padding — subtract it, the caption and
         the legend so the canvas never spills and the body keeps no scrollbar */
      const style = getComputedStyle(body);
      const padY = parseFloat(style.paddingTop) + parseFloat(style.paddingBottom);
      return Math.max(48, Math.floor(body.clientHeight - padY - 40));
    };

    return {
      resize() { if (chart) chart.update({ height: chartHeight() }); },
      update(d) {
        // A backend removed from the roster must not keep a dead flat line in
        // the legend forever.
        for (const name of Array.from(history.keys())) {
          if (!Object.prototype.hasOwnProperty.call(d.engines || {}, name)) history.delete(name);
        }
        for (const [name, value] of sample(d)) {
          const series = history.get(name) || [];
          series.push(value);
          while (series.length > capacity) series.shift();
          history.set(name, series);
        }
        times.push(clock(d.now || Date.now() / 1000));
        while (times.length > capacity) times.shift();

        const fixed = settings.scale === "fixed" ? Number(settings.max) || 0 : 0;
        let peak = 1;
        for (const series of history.values()) for (const value of series) peak = Math.max(peak, value);
        const max = fixed > 0 ? fixed : peak;
        caption.textContent = `${metric} · max ${max.toFixed(max >= 10 ? 0 : 1)}${fixed ? " (fixed)" : ""}`;

        const series = Array.from(history.entries())
          .map(([name, values]) => ({ name, values, color: colorFor(name, palette) }))
          .sort((a, b) => a.name.localeCompare(b.name));
        const options = {
          type: settings.fill === "off" ? "line" : "area",
          labels: times,
          series,
          palette,
          yMin: 0,
          yMax: fixed > 0 ? fixed : undefined,
          legend: settings.legend !== "off",
          tooltip: true,
          smooth: false,
          height: chartHeight(),
          emptyText: "collecting samples…",
          format: {
            y: (v) => fmtCompact(v),
            tooltip: (v, name) => `${esc(name)} <b>${typeof v === "number" && Number.isFinite(v) ? v.toFixed(1) : "—"}</b>`,
          },
        };
        if (!chart) chart = IBCharts.plot(canvas, options);
        else chart.update(options);
      },
    };
  },
});
