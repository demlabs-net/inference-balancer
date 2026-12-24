/* IBCharts — hand-rolled canvas charts for the Inference Balancer UI.
 *
 * One reusable renderer behind `IBCharts.plot(canvas, options)`: line/area/bar
 * charts with devicePixelRatio-aware backing stores, a hover tooltip, a
 * toggleable legend, compact axes and a ResizeObserver-driven redraw. The
 * dashboard chart widget and future admin pages build on it; there are no
 * external dependencies and no CDN.
 * Exposed as ES named exports and as `window.IBCharts` for classic scripts. */

import { esc, fmtCompact } from "/static/ui.js";

/// Named palettes (the dashboard chart widget exposes them as a setting).
export const PALETTES = {
  auto: ["#38d9f5", "#a78bfa", "#3ee08f", "#ffc857", "#ff5b6e", "#7dd3fc", "#f472b6", "#facc15"],
  vivid: ["#ff2d95", "#00e5ff", "#7cff00", "#ffb300", "#8a2bff", "#00ffa3"],
  cool: ["#38d9f5", "#4aa8ff", "#7c8cff", "#a78bfa", "#5eead4", "#67e8f9"],
  warm: ["#ffc857", "#ff8a5b", "#ff5b6e", "#f472b6", "#facc15", "#fb7185"],
  mono: ["#d7e3f4", "#a8b7cc", "#7f93ac", "#5c6f8a", "#93a9c4", "#c3d2e6"],
};
export const PALETTE = PALETTES.auto;

/// Stable colour per name: the same series reads the same colour in every
/// chart and legend on the page.
export function colorFor(name, palette) {
  const list = PALETTES[palette] || PALETTE;
  let hash = 0;
  for (const ch of String(name)) hash = (hash * 31 + ch.charCodeAt(0)) >>> 0;
  return list[hash % list.length];
}

const FONT = "10px ui-sans-serif, system-ui, -apple-system, sans-serif";
const TEXT_COLOR = "#7f93ac";
const GRID_COLOR = "rgba(29, 42, 61, .8)";

const clamp = (v, lo, hi) => Math.max(lo, Math.min(hi, v));

/// A "nice" ceiling for the y axis: 3.7 -> 4, 37 -> 40, 0.37 -> 0.4.
function niceCeil(value) {
  if (!Number.isFinite(value) || value <= 0) return 1;
  const exp = Math.floor(Math.log10(value));
  const base = 10 ** exp;
  for (const m of [1, 2, 2.5, 5, 10]) {
    if (value <= m * base + 1e-9) return m * base;
  }
  return 10 * base;
}

function niceStep(range, target) {
  const raw = range / Math.max(1, target);
  const exp = Math.floor(Math.log10(raw || 1));
  const base = 10 ** exp;
  for (const m of [1, 2, 2.5, 5, 10]) {
    if (raw <= m * base + 1e-9) return m * base;
  }
  return 10 * base;
}

/// Catmull-Rom → cubic bezier through the given points (skipping nulls breaks
/// the path; smoothing resumes per run).
function smoothPath(ctx, pts) {
  if (!pts.length) return;
  if (pts.length < 3) {
    ctx.moveTo(pts[0][0], pts[0][1]);
    for (let i = 1; i < pts.length; i += 1) ctx.lineTo(pts[i][0], pts[i][1]);
    return;
  }
  ctx.moveTo(pts[0][0], pts[0][1]);
  for (let i = 0; i < pts.length - 1; i += 1) {
    const p0 = pts[Math.max(0, i - 1)];
    const p1 = pts[i];
    const p2 = pts[i + 1];
    const p3 = pts[Math.min(pts.length - 1, i + 2)];
    const c1x = p1[0] + (p2[0] - p0[0]) / 6;
    const c1y = p1[1] + (p2[1] - p0[1]) / 6;
    const c2x = p2[0] - (p3[0] - p1[0]) / 6;
    const c2y = p2[1] - (p3[1] - p1[1]) / 6;
    ctx.bezierCurveTo(c1x, c1y, c2x, c2y, p2[0], p2[1]);
  }
}

function defaultTip(v) {
  return v == null ? "—" : fmtCompact(v);
}

/// Build (or reuse) the DOM around the canvas: a positioned wrapper with the
/// canvas, a tooltip box and a legend row. Returns the pieces.
function prepareDom(canvas) {
  let wrap = canvas.parentElement;
  if (!wrap || !wrap.classList.contains("ib-chart-wrap")) {
    wrap = document.createElement("div");
    wrap.className = "ib-chart-wrap";
    wrap.style.cssText = "position:relative;min-width:0;";
    if (canvas.parentNode) canvas.parentNode.insertBefore(wrap, canvas);
    wrap.appendChild(canvas);
  }
  let tip = wrap.querySelector(".ib-chart-tip");
  if (!tip) {
    tip = document.createElement("div");
    tip.className = "ib-chart-tip";
    tip.style.cssText = "position:absolute;display:none;pointer-events:none;z-index:20;"
      + "background:rgba(9,14,22,.96);border:1px solid #24374f;border-radius:8px;"
      + "padding:6px 8px;font:10px/1.5 ui-sans-serif, system-ui, sans-serif;color:#d7e3f4;"
      + "white-space:nowrap;box-shadow:0 10px 30px rgba(0,0,0,.55)";
    wrap.appendChild(tip);
  }
  let legend = wrap.querySelector(".ib-chart-legend");
  if (!legend) {
    legend = document.createElement("div");
    legend.className = "legend ib-chart-legend";
    legend.style.cssText = "display:flex;gap:10px;flex-wrap:wrap;font-size:11px;color:#7f93ac;margin-top:4px";
    wrap.appendChild(legend);
  }
  return { wrap, tip, legend };
}

/// IBCharts.plot(canvas, options) → { update(options), destroy() }.
export function plot(canvas, initialOptions) {
  const { wrap, tip, legend } = prepareDom(canvas);
  const raw = Object.assign({}, initialOptions || {});  // last caller options
  let options = normalize(raw);
  const hidden = new Set();       // series names toggled off in the legend
  let hoverIndex = -1;
  let geometry = null;            // last computed layout, reused by hover

  const observer = new ResizeObserver(() => render());
  observer.observe(wrap);

  canvas.addEventListener("pointermove", onMove);
  canvas.addEventListener("pointerleave", onLeave);
  legend.addEventListener("click", onLegendClick);

  function normalize(next) {
    const o = next || {};
    return {
      type: o.type === "bar" || o.type === "area" ? o.type : "line",
      stacked: o.stacked === true,
      labels: Array.isArray(o.labels) ? o.labels : [],
      series: Array.isArray(o.series) ? o.series.filter((s) => s && Array.isArray(s.values)) : [],
      format: { y: (o.format && o.format.y) || defaultTip, tooltip: (o.format && o.format.tooltip) || null },
      yMin: typeof o.yMin === "number" && Number.isFinite(o.yMin) ? o.yMin : null,
      yMax: typeof o.yMax === "number" && Number.isFinite(o.yMax) ? o.yMax : undefined,
      smooth: o.smooth === true,
      legend: o.legend !== false,
      tooltip: o.tooltip !== false,
      xAxis: o.xAxis !== false,
      palette: o.palette || "auto",
      height: typeof o.height === "number" && o.height > 0 ? o.height : null,
      emptyText: o.emptyText ?? "no data",
    };
  }

  /// Right-align a short series against the labels (rolling charts: a series
  /// that started later must still end at the right edge, exactly where the
  /// newest sample belongs).
  function valuesOf(series, count) {
    const values = series.values.slice(-count);
    while (values.length < count) values.unshift(null);
    return values;
  }

  function render() {
    const cssWidth = wrap.clientWidth;
    if (!cssWidth || cssWidth < 40) return;   // hidden tab / not laid out yet
    const cssHeight = Math.max(48, Math.round(options.height || canvas.clientHeight || 160));
    const dpr = window.devicePixelRatio || 1;
    canvas.width = Math.round(cssWidth * dpr);
    canvas.height = Math.round(cssHeight * dpr);
    canvas.style.width = `${cssWidth}px`;
    canvas.style.height = `${cssHeight}px`;
    const ctx = canvas.getContext("2d");
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, cssWidth, cssHeight);

    const series = options.series.filter((s) => !hidden.has(String(s.name ?? "")));
    const visibleNames = options.series.map((s) => String(s.name ?? ""));
    for (const name of Array.from(hidden)) if (!visibleNames.includes(name)) hidden.delete(name);
    renderLegend(options.series);

    const count = options.labels.length;
    const hasData = count > 0 && options.series.some((s) => s.values.some((v) => v != null));
    if (!hasData) {
      ctx.fillStyle = TEXT_COLOR;
      ctx.font = FONT;
      ctx.textAlign = "center";
      ctx.fillText(String(options.emptyText), cssWidth / 2, cssHeight / 2);
      ctx.textAlign = "start";
      geometry = null;
      tip.style.display = "none";
      return;
    }

    const columns = options.series.map((s) => ({ name: String(s.name ?? ""), values: valuesOf(s, count), color: s.color || colorFor(s.name, options.palette) }));

    // ── scale ────────────────────────────────────────────────────────────
    let dataMin = Infinity;
    let dataMax = -Infinity;
    for (const col of columns) {
      for (const v of col.values) {
        if (v == null || !Number.isFinite(v)) continue;
        dataMin = Math.min(dataMin, v);
        dataMax = Math.max(dataMax, v);
      }
    }
    if (!Number.isFinite(dataMin)) { dataMin = 0; dataMax = 1; }
    let yMin = options.yMin != null ? options.yMin : (dataMin >= 0 ? 0 : Math.floor(dataMin));
    let yMax = options.yMax != null ? options.yMax : niceCeil(dataMax <= yMin ? yMin + 1 : dataMax);
    if (yMax <= yMin) yMax = yMin + 1;

    // ── layout ───────────────────────────────────────────────────────────
    const padTop = 6;
    const padRight = 8;
    ctx.font = FONT;
    const yLabelWidth = (() => {
      let w = 0;
      for (let i = 0; i <= 3; i += 1) {
        const v = yMin + ((yMax - yMin) / 3) * i;
        w = Math.max(w, ctx.measureText(options.format.y(v)).width);
      }
      return Math.ceil(w);
    })();
    const padLeft = yLabelWidth + 10;
    const padBottom = options.xAxis && count > 1 ? 16 : 4;
    const plotWidth = Math.max(10, cssWidth - padLeft - padRight);
    const plotHeight = Math.max(10, cssHeight - padTop - padBottom);
    const x = (index) => padLeft + (count <= 1 ? plotWidth / 2 : (index / (count - 1)) * plotWidth);
    const y = (value) => padTop + plotHeight - ((clamp(value, yMin, yMax) - yMin) / (yMax - yMin)) * plotHeight;

    // ── grid + y labels ──────────────────────────────────────────────────
    ctx.strokeStyle = GRID_COLOR;
    ctx.fillStyle = TEXT_COLOR;
    ctx.lineWidth = 1;
    ctx.textAlign = "end";
    ctx.textBaseline = "middle";
    const step = niceStep(yMax - yMin, 3);
    const first = Math.ceil(yMin / step) * step;
    const gridLines = [];
    for (let v = first; v <= yMax + 1e-9; v += step) gridLines.push(v);
    if (!gridLines.length || gridLines[gridLines.length - 1] < yMax - 1e-9) gridLines.push(yMax);
    if (yMin !== 0 && !gridLines.includes(yMin)) gridLines.push(yMin);
    for (const v of gridLines) {
      const yy = Math.round(y(v)) + 0.5;
      ctx.beginPath();
      ctx.moveTo(padLeft, yy);
      ctx.lineTo(cssWidth - padRight, yy);
      ctx.stroke();
      ctx.fillText(options.format.y(v), padLeft - 6, yy);
    }
    ctx.textBaseline = "alphabetic";

    // ── x labels (sparse, non-overlapping) ───────────────────────────────
    if (options.xAxis && count > 1) {
      ctx.fillStyle = TEXT_COLOR;
      ctx.textAlign = "center";
      const slots = Math.max(1, Math.floor(plotWidth / 64));
      const stride = Math.max(1, Math.ceil(count / slots));
      const offset = (count - 1) % stride;          // keep the newest label
      for (let i = offset; i < count; i += stride) {
        const label = String(options.labels[i] ?? "");
        ctx.fillText(label, x(i), cssHeight - 3);
      }
      ctx.textAlign = "start";
    }

    // ── series ───────────────────────────────────────────────────────────
    const drawSeries = (col, pts) => {
      if (options.type === "bar") {
        const slot = plotWidth / count;
        const barWidth = options.stacked ? Math.max(2, slot * 0.72) : Math.max(2, (slot * 0.72) / columns.length);
        columns.forEach((c, ci) => {
          ctx.fillStyle = c.color;
          for (let i = 0; i < count; i += 1) {
            const v = c.values[i];
            if (v == null || !Number.isFinite(v) || v <= 0) continue;
            const base = options.stacked
              ? columns.slice(0, ci).reduce((sum, prev) => sum + (prev.values[i] || 0), 0)
              : 0;
            const x0 = padLeft + i * slot + (slot - (options.stacked ? barWidth : barWidth * columns.length)) / 2
              + (options.stacked ? 0 : ci * barWidth);
            const y0 = y((options.stacked ? base : 0) + v);
            const y1 = y(options.stacked ? base : 0);
            ctx.fillRect(Math.round(x0), Math.round(y0), Math.max(1, Math.round(barWidth)), Math.max(1, Math.round(y1 - y0)));
          }
        });
        return;
      }
      const runs = [];
      let run = [];
      for (const pt of pts) {
        if (pt[2] == null) { if (run.length) runs.push(run); run = []; }
        else run.push(pt);
      }
      if (run.length) runs.push(run);
      for (const points of runs) {
        if (options.type === "area") {
          const gradient = ctx.createLinearGradient(0, padTop, 0, padTop + plotHeight);
          gradient.addColorStop(0, col.color + "55");
          gradient.addColorStop(1, col.color + "00");
          ctx.fillStyle = gradient;
          ctx.beginPath();
          if (options.smooth) smoothPath(ctx, points);
          else points.forEach((p, i) => (i === 0 ? ctx.moveTo(p[0], p[1]) : ctx.lineTo(p[0], p[1])));
          ctx.lineTo(points[points.length - 1][0], padTop + plotHeight);
          ctx.lineTo(points[0][0], padTop + plotHeight);
          ctx.closePath();
          ctx.fill();
        }
        ctx.strokeStyle = col.color;
        ctx.lineWidth = 1.6;
        ctx.lineJoin = "round";
        ctx.beginPath();
        if (options.smooth) smoothPath(ctx, points);
        else points.forEach((p, i) => (i === 0 ? ctx.moveTo(p[0], p[1]) : ctx.lineTo(p[0], p[1])));
        ctx.stroke();
      }
    };

    if (options.stacked && (options.type === "area" || options.type === "line")) {
      // Cumulative top line per series, drawn from the last one down so the
      // fills layer correctly.
      const cumulative = columns.map((col, ci) => ({
        col,
        pts: col.values.map((v, i) => {
          if (v == null) return [x(i), y(0), null];
          const sum = columns.slice(0, ci + 1).reduce((s, c) => s + (c.values[i] || 0), 0);
          return [x(i), y(sum), sum];
        }),
      }));
      for (let ci = cumulative.length - 1; ci >= 0; ci -= 1) drawSeries(cumulative[ci].col, cumulative[ci].pts);
    } else {
      for (const col of columns) {
        drawSeries(col, col.values.map((v, i) => [x(i), v == null ? y(0) : y(v), v]));
      }
    }

    // ── hover marker ─────────────────────────────────────────────────────
    geometry = { padLeft, plotWidth, count, columns, x, y, padTop, plotHeight };
    if (hoverIndex >= 0 && hoverIndex < count) drawHover();

    function drawHover() {
      const hx = x(hoverIndex);
      ctx.strokeStyle = "rgba(127, 147, 172, .45)";
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(Math.round(hx) + 0.5, padTop);
      ctx.lineTo(Math.round(hx) + 0.5, padTop + plotHeight);
      ctx.stroke();
      // On stacked charts a per-series dot at its raw value sits below the
      // cumulative top line and reads as a bug — the guide line is enough.
      if (options.stacked) return;
      for (const col of columns) {
        const v = col.values[hoverIndex];
        if (v == null) continue;
        ctx.fillStyle = col.color;
        ctx.beginPath();
        ctx.arc(hx, y(v), 2.6, 0, Math.PI * 2);
        ctx.fill();
      }
    }
  }

  function renderLegend(allSeries) {
    if (!options.legend) { legend.style.display = "none"; legend.innerHTML = ""; return; }
    legend.style.display = "";
    legend.innerHTML = allSeries.map((s) => {
      const name = String(s.name ?? "");
      const off = hidden.has(name);
      return `<span data-series="${esc(name)}" style="cursor:pointer;${off ? "opacity:.4;" : ""}">`
        + `<i style="display:inline-block;width:8px;height:8px;border-radius:50%;margin-right:4px;vertical-align:middle;`
        + `background:${s.color || colorFor(name, options.palette)}"></i>${esc(name)}</span>`;
    }).join("");
  }

  function onLegendClick(event) {
    const target = event.target.closest("[data-series]");
    if (!target) return;
    const name = target.dataset.series;
    if (hidden.has(name)) hidden.delete(name); else hidden.add(name);
    render();
  }

  function onMove(event) {
    if (!options.tooltip || !geometry) return;
    const rect = canvas.getBoundingClientRect();
    const px = event.clientX - rect.left;
    const { padLeft, plotWidth, count } = geometry;
    const rel = (px - padLeft) / Math.max(1, plotWidth);
    const index = count <= 1 ? 0 : clamp(Math.round(rel * (count - 1)), 0, count - 1);
    if (index !== hoverIndex) { hoverIndex = index; render(); }
    showTip(event, index);
  }

  function onLeave() {
    if (hoverIndex !== -1) { hoverIndex = -1; render(); }
    tip.style.display = "none";
  }

  function showTip(event, index) {
    const { columns, x } = geometry;
    const label = options.labels[index];
    const rows = columns.map((col) => {
      const v = col.values[index];
      const text = options.format.tooltip
        ? options.format.tooltip(v, col.name)
        : `${col.name} <b>${esc(defaultTip(v))}</b>`;
      return `<div><i style="display:inline-block;width:7px;height:7px;border-radius:50%;margin-right:5px;background:${col.color}"></i>${text}</div>`;
    }).join("");
    tip.innerHTML = `<div style="color:#7f93ac;margin-bottom:2px">${esc(label ?? "#"
      + (index + 1))}</div>${rows}`;
    tip.style.display = "block";
    const wrapWidth = wrap.clientWidth;
    const tipWidth = tip.offsetWidth;
    let left = x(index) + 12;
    if (left + tipWidth > wrapWidth - 4) left = x(index) - tipWidth - 12;
    tip.style.left = `${Math.max(2, left)}px`;
    tip.style.top = "4px";
  }

  const handle = {
    update(next) {
      const n = next || {};
      Object.assign(raw, n);
      // `format` merges key-by-key: passing only format.y must not lose a
      // previously set format.tooltip.
      if (n.format) raw.format = Object.assign({}, initialOptions && initialOptions.format, raw.format);
      options = normalize(raw);
      render();
    },
    destroy() {
      observer.disconnect();
      canvas.removeEventListener("pointermove", onMove);
      canvas.removeEventListener("pointerleave", onLeave);
      legend.removeEventListener("click", onLegendClick);
      if (tip.parentNode) tip.remove();
      if (legend.parentNode) legend.remove();
      // The wrapper div stays (it is the widget's own layout box); the canvas
      // keeps its last frame until the owner clears it.
    },
  };
  render();
  return handle;
}

const IBCharts = { plot, colorFor, PALETTE, PALETTES };
window.IBCharts = IBCharts;
export default IBCharts;
