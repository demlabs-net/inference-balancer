/* Shared UI helpers for the dashboard and the admin: escaping, number/date
 * formatting, clipboard, debounce and a strict JSON fetch. Both pages must
 * use these instead of keeping their own drifting copies (they already had
 * two different `esc` and three different number formatters).
 * Exposed both as ES named exports and as `window.IBUI` for classic scripts. */

/// Escape a value for interpolation into HTML markup. Unknown/absent becomes
/// an empty string, not the literal "undefined"/"null".
export function esc(value) {
  return String(value ?? "").replace(/[&<>"']/g, (ch) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
  }[ch]));
}

const GROUPED = new Intl.NumberFormat("en-US");

/// 1234567 -> "1,234,567". Non-numbers read "—".
export function fmtInt(value) {
  const n = Number(value);
  return Number.isFinite(n) ? GROUPED.format(Math.round(n)) : "—";
}

/// 1234567 -> "1.23M": token counters are large and nobody reads six digits.
/// Thresholds follow the old dashboard formatter (K starts at 10 000, where a
/// 1-decimal K is still shorter than the digits it replaces).
export function fmtCompact(value) {
  const n = Number(value);
  if (!Number.isFinite(n) || n === 0) return "0";
  const sign = n < 0 ? "-" : "";
  const a = Math.abs(n);
  if (a >= 1e12) return sign + (a / 1e12).toFixed(2) + "T";
  if (a >= 1e9) return sign + (a / 1e9).toFixed(2) + "B";
  if (a >= 1e6) return sign + (a / 1e6).toFixed(2) + "M";
  if (a >= 1e4) return sign + (a / 1e3).toFixed(1) + "K";
  return sign + String(Math.round(a));
}

/// Bytes → "236G" / "1.2G": hardware numbers are huge and unreadable raw.
/// Absent/zero reads "—" (a missing reading must not look like zero bytes).
export function fmtBytes(value) {
  const n = Number(value);
  if (!Number.isFinite(n) || n <= 0) return "—";
  if (n >= 1024 ** 4) return (n / 1024 ** 4).toFixed(1) + "T";
  if (n >= 1024 ** 3) return (n / 1024 ** 3).toFixed(0) + "G";
  if (n >= 1024 ** 2) return (n / 1024 ** 2).toFixed(0) + "M";
  return Math.round(n / 1024) + "K";
}

/// Milliseconds for humans: "812 ms", "3.25 s", "2m 5s". Absent reads "—".
export function fmtMs(value) {
  const n = Number(value);
  if (!Number.isFinite(n)) return "—";
  if (n < 1000) return `${Math.round(n)} ms`;
  if (n < 60000) return `${(n / 1000).toFixed(n < 10000 ? 2 : 1)} s`;
  const total = Math.round(n / 1000);
  const minutes = Math.floor(total / 60);
  const seconds = total % 60;
  return minutes ? `${minutes}m ${seconds}s` : `${seconds}s`;
}

/// A 0..1 share → "37%". Non-numbers read "—".
export function fmtPct(value) {
  return typeof value === "number" && Number.isFinite(value)
    ? `${Math.round(value * 100)}%`
    : "—";
}

/// Fixed decimals with an em-dash for missing numbers: the dashboard's old
/// `fmt(value, digits)` — throughput and elapsed columns lean on it.
export function fmtFixed(value, digits = 1) {
  return typeof value === "number" && Number.isFinite(value)
    ? value.toFixed(digits)
    : "—";
}

/// Money for the usage widgets: fmtMoney(12.5, "USD") -> "$12.50". An unknown
/// currency code falls back to "12.50 USD" instead of throwing.
export function fmtMoney(amount, currency) {
  const n = Number(amount);
  if (!Number.isFinite(n)) return "—";
  const code = String(currency ?? "").trim();
  if (code) {
    try {
      return new Intl.NumberFormat("en-US", { style: "currency", currency: code }).format(n);
    } catch { /* unknown code — fall through */ }
  }
  return code ? `${n.toFixed(2)} ${code}` : n.toFixed(2);
}

/// Clipboard with a fallback: `navigator.clipboard` is only available in a
/// secure context, and half of our admin pages are plain http:// on a LAN.
export async function copy(text) {
  try {
    if (navigator.clipboard && window.isSecureContext) {
      await navigator.clipboard.writeText(text);
      return true;
    }
  } catch { /* fall through to execCommand */ }
  const area = document.createElement("textarea");
  area.value = text;
  area.setAttribute("readonly", "");
  area.style.position = "fixed";
  area.style.top = "-1000px";
  area.style.opacity = "0";
  document.body.appendChild(area);
  area.select();
  let ok = false;
  try { ok = document.execCommand("copy"); } catch { ok = false; }
  area.remove();
  return ok;
}

/// Trailing-edge debounce with an explicit cancel (a pending persist must be
/// cancellable when the board is torn down).
export function debounce(fn, ms) {
  let timer = null;
  const wrapped = (...args) => {
    clearTimeout(timer);
    timer = setTimeout(() => fn(...args), ms);
  };
  wrapped.cancel = () => clearTimeout(timer);
  return wrapped;
}

/// Human-readable server error out of the response shapes this balancer uses
/// ({error: "..."} / {errors: [...]} / {error: {message}} / plain text).
function messageOf(data, status) {
  if (data && typeof data === "object") {
    if (typeof data.error === "string" && data.error) return data.error;
    if (data.error && typeof data.error.message === "string") return data.error.message;
    if (Array.isArray(data.errors) && data.errors.length) return data.errors.join("; ");
    if (typeof data.message === "string" && data.message) return data.message;
  }
  return `HTTP ${status}`;
}

/// fetch + JSON with the house rules: never serve a cached answer, throw a
/// plain Error carrying the server's message. 401 gets `err.status = 401` so
/// each page can run its own re-login flow (dashboard → /dashboard, admin
/// → /admin) — fetchJson stays page-agnostic.
export async function fetchJson(url, opts) {
  const res = await fetch(url, Object.assign({ cache: "no-store" }, opts || {}));
  const text = await res.text();
  let data = null;
  try { data = text ? JSON.parse(text) : null; } catch { data = { error: text }; }
  if (res.status === 401) {
    const err = new Error(messageOf(data, res.status));
    err.status = 401;
    err.body = data;
    throw err;
  }
  if (!res.ok) throw new Error(messageOf(data, res.status));
  return data;
}

const IBUI = {
  esc, fmtInt, fmtCompact, fmtBytes, fmtMs, fmtPct, fmtFixed, fmtMoney,
  copy, debounce, fetchJson,
};
window.IBUI = IBUI;
export default IBUI;
