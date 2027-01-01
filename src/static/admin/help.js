/* Admin "Help" tab: static explainer content, mounted as markup. */

import { registerTab } from "/static/admin-tabs.js";

registerTab({
  id: "help",
  title: "Help",
  order: 50,
  mount(section) {
    section.innerHTML = `
    <div class="panel">
      <h2>How the balancer works</h2>
      <details open><summary>Node (backend)</summary>
        <div class="muted">One inference engine the balancer can send work to. It has a type (protocol), a transport (network or local IPC), a slot count and an optional model label. Engines running on one physical machine can share a <code>compute_node</code> name: the dashboard then shows a single Compute Node card listing its engines and its hardware once. Add nodes on the Nodes tab; changes need <b>apply &amp; restart</b>.</div></details>
      <details><summary>Slot and hard gate</summary>
        <div class="muted">A slot is one concurrent request a node may run. Capacity is collected live from the engine telemetry (Strata <code>/v1/status</code> concurrency, vLLM KV concurrency / sidecar <code>--max-num-seqs</code>, MTPLX <code>/health</code> max_active_requests). For an engine that publishes none of these (muse answers <code>/health</code> with a bare status and has no <code>/metrics</code>), an optional <code>engine_slots</code> pin in the node config sets the count; any live telemetry source still wins. Extra requests wait in the balancer's own queue so engines are not over-admitted.</div></details>
      <details><summary>Drain vs pause</summary>
        <div class="muted"><b>Drain</b> stops new work to one node while others keep serving (use before maintenance). <b>Pause admissions</b> stops all new inference fleet-wide; in-flight requests finish. Both are runtime switches and are not written to config.</div></details>
      <details><summary>Model routing and context</summary>
        <div class="muted">Each node advertises its models in <code>/v1/models</code>. A request goes only to nodes that serve its <code>model</code> and whose context window can hold it. Engines that do not report a window (LM Studio, MLX-VLM) need <b>max context override</b>.</div></details>
      <details><summary>Sticky conversations</summary>
        <div class="muted">Requests carrying <code>x-conversation-id</code>, <code>x-session-id</code> or <code>x-thread-id</code> stay on one node while it has a free slot, so the engine's prompt/prefix cache is reused. Clear sticky pins on the Nodes tab.</div></details>
      <details><summary>Network vs local IPC</summary>
        <div class="muted">Network nodes use an http(s) base URL. IPC nodes use HTTP over a Unix domain socket, e.g. <code>unix:/run/inference.sock</code>; no TCP port is opened and traffic never leaves the machine. Streaming (SSE) works on both.</div></details>
      <details><summary>Node types</summary>
        <div class="muted"><b>Strata</b> and <b>Inference Server</b>: native <code>/v1/status</code> + JSON <code>/metrics</code> (slots, expert cache, queue). <b>vLLM</b>: OpenAI API + Prometheus metrics (running/waiting, KV, MTP). <b>LM Studio</b>, <b>MLX-VLM</b>, <b>HyperQwen</b>, <b>OpenAI-compatible</b>: OpenAI API, metrics optional.</div></details>
      <details><summary>Apply, restart, rollback</summary>
        <div class="muted">The config is validated, backed up, written atomically and the process exits; systemd restarts it in about five seconds. A bad config is rejected before writing. Roll back from Diagnostics → Config backups.</div></details>
      <details><summary>Security</summary>
        <div class="muted">Set <b>Dashboard token</b> to protect the dashboard and admin (append <code>?token=…</code> to the URL once; a Strict cookie is set). Without it, anyone who can reach the port can administer the balancer. Node API keys are stored in the config file (mode 0600 after a save) and never shown back by the UI.</div></details>
    </div>`;
  },
});
