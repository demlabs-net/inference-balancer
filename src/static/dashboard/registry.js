/* Widget registry for the dashboard board.
 *
 * Every widget type lives in its own file under widgets/ and registers itself
 * here on import: `registerWidget("models", {...})`. The registry also owns
 * the per-widget-instance state (metadata, live handles, resize observers)
 * and the shared table helpers every list widget renders with. */

import { esc } from "/static/ui.js";

/// type → widget definition ({title, size, describe?, columns?, schema?, mount}).
export const REGISTRY = {};

/// Adding a widget type is a one-file change: create widgets/foo.js that calls
/// registerWidget, import it in main.js, list the file in embedded_assets!.
export function registerWidget(type, def) {
  REGISTRY[type] = def;
}

// ── per-widget instance state (keyed by widget id) ──────────────────────
export const meta = new Map();      // id -> {type, settings}
export const live = new Map();      // id -> {update(data), resize?}
export const observers = new Map(); // id -> ResizeObserver

// ── table helpers ───────────────────────────────────────────────────────

/// Columns a widget shows: `settings.columns` (array of keys) or all of them.
export function visibleCols(all, settings) {
  const wanted = settings && Array.isArray(settings.columns) ? settings.columns : null;
  if (!wanted || !wanted.length) return all;
  const kept = all.filter((col) => wanted.includes(col.key));
  return kept.length ? kept : all;
}

/// One table renderer for every widget: each column knows its label, class and
/// how to render a row, so the settings modal can list the same columns.
export function renderTable(all, settings, rows, emptyText) {
  const cols = visibleCols(all, settings);
  const head = cols.map((c) => `<th>${esc(c.label)}</th>`).join("");
  const body = rows.length
    ? rows.map((row) => `<tr>${cols.map((c) => `<td class="${c.cls || ""}">${c.render(row)}</td>`).join("")}</tr>`).join("")
    : `<tr><td colspan="${cols.length}" class="muted">${emptyText}</td></tr>`;
  return `<table><thead><tr>${head}</tr></thead><tbody>${body}</tbody></table>`;
}

/// The settings-modal entry that lets the user pick visible columns.
export function columnsSchema(all, extra) {
  return {
    key: "columns",
    label: "columns",
    type: "columns",
    options: all.map((c) => [c.key, c.label]),
    def: all.map((c) => c.key),
    ...(extra || {}),
  };
}

/// A 0..1 bar: the visual weight a number alone does not carry.
export function bar(value, max, extraClass) {
  const ratio = max > 0 ? Math.max(0, Math.min(1, value / max)) : 0;
  const cls = extraClass || (ratio >= 0.9 ? "bad" : ratio >= 0.6 ? "warn" : "");
  return `<div class="bar ${cls}"><i style="width:${(ratio * 100).toFixed(1)}%"></i></div>`;
}

// ── request colouring ───────────────────────────────────────────────────

/// The same request must look the same on every widget: the queue lists it with
/// a colour chip and the routing lane is drawn in that colour. The hue is
/// derived from the request id, so no state has to be shared between widgets.
export function requestColor(node, id) {
  // Balancer + request id: ids are per balancer ("proxy-4" exists on all three),
  // and two different requests must not share a colour.
  const text = `${node || ""}:${id || ""}`;
  // FNV-1a plus an avalanche step: sequential ids ("queue-2", "queue-3") must
  // land on distant hues, not on neighbouring ones that all read as orange.
  let hash = 2166136261;
  for (let i = 0; i < text.length; i += 1) {
    hash ^= text.charCodeAt(i);
    hash = Math.imul(hash, 16777619) >>> 0;
  }
  hash ^= hash >>> 13;
  hash = Math.imul(hash, 0x5bd1e995) >>> 0;
  hash ^= hash >>> 15;
  return `hsl(${hash % 360} 72% 60%)`;
}

export function requestChip(node, id) {
  return `<i class="reqdot" style="background:${requestColor(node, id)}"></i>`;
}

// ── request stage wording ───────────────────────────────────────────────

export function stateBadge(state) {
  if (state === "queued") return `<span class="pill">queued</span>`;
  if (state === "reading") return `<span class="warnc">prefill</span>`;
  if (state === "decoding") return `<span class="ok">decode</span>`;
  return `<span class="muted">${esc(state || "—")}</span>`;
}

/// A request that has been admitted but has no measured rate yet is in a stage,
/// not at "0.0 tok/s": prefill (reading the prompt), the first decode step, or
/// waiting for a slot. The widget shows that stage instead of a fake zero.
export function stageWord(stage) {
  if (stage === "reading") return "prefill";
  if (stage === "generating") return "decode";
  if (stage === "queued") return "queued";
  return "busy";
}

export function stageLoader(stage, label) {
  const word = label || stageWord(stage);
  const cls = stage === "reading" ? "prefill" : stage === "generating" ? "decode" : "queued";
  const color = cls === "prefill" ? "warnc" : cls === "decode" ? "ok" : "muted";
  // The dots sit inside the coloured span so they inherit the stage colour.
  return `<span class="loader ${cls}"></span><span class="${color}"> ${word}<span class="dots"><i></i><i></i><i></i></span></span>`;
}
