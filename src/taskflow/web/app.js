/* TaskFlow console: vanilla JS, no build step. Talks only to the public API. */
"use strict";

const STATUSES = ["blocked", "pending", "running", "succeeded", "failed", "dead", "cancelled"];
const LABEL = { failed: "retrying" };
const TERMINAL = new Set(["succeeded", "dead", "cancelled"]);
const POLL_MS = 2500;

const state = {
  key: safeGet("taskflow.key"),
  config: {},
  tasks: [],
  filters: new Set(),
  type: "",
  jobs: [],
  cursor: null,
  counts: {},
  stats: null,
  view: "jobs",
  openJob: null,
  sse: null,
  live: "connecting",
  ticking: false,
  timer: null,
};

const $ = (sel, root = document) => root.querySelector(sel);
const $$ = (sel, root = document) => [...root.querySelectorAll(sel)];

function safeGet(k) { try { return localStorage.getItem(k); } catch { return null; } }
function safeSet(k, v) { try { v == null ? localStorage.removeItem(k) : localStorage.setItem(k, v); } catch { /* private mode */ } }

function esc(v) {
  return String(v ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);
}
const short = (id) => (id ? id.slice(0, 8) : "");
const label = (s) => LABEL[s] || s;

function rel(iso) {
  if (!iso) return "–";
  const d = (new Date(iso).getTime() - Date.now()) / 1000;
  const a = Math.abs(d);
  const fmt = a < 60 ? `${Math.round(a)}s` : a < 3600 ? `${Math.round(a / 60)}m` : a < 86400 ? `${Math.round(a / 3600)}h` : `${Math.round(a / 86400)}d`;
  return d > 1 ? `in ${fmt}` : a < 2 ? "just now" : `${fmt} ago`;
}
function clock(iso) { return iso ? new Date(iso).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" }) : ""; }
function fmtMs(v) { return v == null ? "–" : v >= 10000 ? `${(v / 1000).toFixed(1)}k` : Math.round(v).toLocaleString(); }

/* ------------------------------------------------------------------ API */

async function api(path, opts = {}) {
  const headers = { Accept: "application/json", ...(opts.headers || {}) };
  if (state.key) headers["X-API-Key"] = state.key;
  if (opts.body && typeof opts.body !== "string") {
    headers["Content-Type"] = "application/json";
    opts = { ...opts, body: JSON.stringify(opts.body) };
  }
  const res = await fetch(path, { ...opts, headers });
  if (res.status === 204) return null;
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    const err = new Error(data.detail || data.title || `HTTP ${res.status}`);
    err.status = res.status;
    err.data = data;
    throw err;
  }
  return data;
}

function toast(msg, bad = false) {
  const el = document.createElement("div");
  el.className = `toast${bad ? " bad" : ""}`;
  el.textContent = msg;
  $("#toasts").append(el);
  setTimeout(() => el.remove(), bad ? 6000 : 3200);
}

function problem(err) {
  if (err.status === 429) return `Rate limit reached. Try again in ${err.data?.retry_after_seconds ?? "a few"} s.`;
  if (err.data?.errors?.length) return `${err.message}: ${err.data.errors.map((e) => `${e.loc.slice(1).join(".")} ${e.msg}`).join("; ")}`;
  return err.message;
}

/* ------------------------------------------------------------------ connection */

function setConn(ok, text) {
  const c = $(".conn");
  c.classList.toggle("ok", ok === true);
  c.classList.toggle("err", ok === false);
  $("#connLabel").textContent = text;
}

async function connect(key) {
  state.key = key;
  try {
    await api("/v1/stats");
    safeSet("taskflow.key", key);
    setConn(true, state.key === state.config.demo_api_key ? "Connected to the demo tenant" : "Connected");
    $("#connect").close();
    refreshAll();
    return true;
  } catch (err) {
    state.key = null;
    $("#connectError").textContent = err.status === 401 ? "That API key was not accepted." : problem(err);
    setConn(false, "Not connected");
    return false;
  }
}

function openConnect() {
  $("#connectError").textContent = "";
  const dlg = $("#connect");
  if (!dlg.open) dlg.showModal();
  $("input[name=key]", dlg).focus();
}

/* ------------------------------------------------------------------ pipeline + vitals */

function renderCounts(counts) {
  for (const s of STATUSES) {
    const st = $(`.station[data-status="${s}"]`);
    if (!st) continue;
    const n = counts[s] ?? 0;
    const b = $("[data-count]", st);
    if (b.textContent !== String(n)) {
      b.textContent = n.toLocaleString();
      st.classList.remove("bump");
      void st.offsetWidth; // restart the animation so the change is visible
      if (state.counts[s] !== undefined) st.classList.add("bump");
    }
    st.classList.toggle("is-zero", n === 0);
  }
  state.counts = { ...counts };
}

function renderVitals(s) {
  $("#vThroughput").textContent = s.throughput_per_min.toLocaleString(undefined, { maximumFractionDigits: 1 });
  $("#vP50").textContent = fmtMs(s.duration_p50_ms);
  $("#vP95").textContent = fmtMs(s.duration_p95_ms);
  $("#vLag").textContent = fmtMs(s.lag_p95_ms);
  $("#vWorkers").textContent = s.workers_online;
  $("#vWorkersHint").textContent = s.workers_online ? "heartbeating" : "none online";
  const waiting = (s.queue_depth.pending || 0) + (s.queue_depth.failed || 0);
  $("#serverlessBar").hidden = s.workers_online > 0 && !state.ticking;
  if ($("#autoTick").checked && waiting > 0 && !state.ticking && s.workers_online === 0) runTick(true);
}

function renderChart(points) {
  const el = $("#chart");
  const W = el.clientWidth || 600;
  const H = el.clientHeight || 168;
  const padL = 30, padB = 20, padT = 6;
  const max = Math.max(4, ...points.map((p) => p.succeeded + p.failed + p.dead));
  const step = (W - padL) / points.length;
  const bw = Math.max(2, step * 0.68);
  const y = (v) => H - padB - (v / max) * (H - padB - padT);
  const ticks = [0, Math.round(max / 2), max];
  let svg = `<svg viewBox="0 0 ${W} ${H}" preserveAspectRatio="none">`;
  for (const t of ticks) {
    svg += `<line class="grid" x1="${padL}" x2="${W}" y1="${y(t)}" y2="${y(t)}"/><text class="axis" x="${padL - 6}" y="${y(t) + 4}" text-anchor="end">${t}</text>`;
  }
  points.forEach((p, i) => {
    const x = padL + i * step + (step - bw) / 2;
    let base = 0;
    for (const [k, color] of [["succeeded", "--s-succeeded"], ["failed", "--s-failed"], ["dead", "--s-dead"]]) {
      const v = p[k];
      if (!v) continue;
      const top = y(base + v);
      svg += `<rect x="${x}" y="${top}" width="${bw}" height="${y(base) - top}" fill="var(${color})" rx="1"><title>${clock(p.minute)}: ${v} ${k}</title></rect>`;
      base += v;
    }
    const every = Math.max(1, Math.ceil(64 / step)); // keep ~64px between labels
    if ((i % every === 0 && i <= points.length - 1 - every) || i === points.length - 1) {
      const t = new Date(p.minute).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
      const last = i === points.length - 1;
      svg += `<text class="axis" x="${last ? x + bw : x + bw / 2}" y="${H - 4}" text-anchor="${last ? "end" : "middle"}">${t}</text>`;
    }
  });
  el.innerHTML = svg + "</svg>";
}

/* ------------------------------------------------------------------ jobs table */

function renderChips() {
  const box = $("#statusChips");
  const all = `<button class="chip" data-all aria-pressed="${state.filters.size === 0}">All</button>`;
  box.innerHTML = all + STATUSES.map((s) => `<button class="chip" data-s="${s}" aria-pressed="${state.filters.has(s)}">${label(s)}</button>`).join("");
}

function jobRow(j) {
  return `<tr tabindex="0" data-id="${j.id}">
    <td><span class="pill" data-s="${j.status}">${label(j.status)}</span></td>
    <td class="mono">${esc(j.type)}</td>
    <td class="mono dim">${short(j.id)}${j.depends_on.length ? ` <span title="has dependencies">⤴</span>` : ""}</td>
    <td class="num">${j.attempts}/${j.max_attempts}</td>
    <td class="num">${j.priority}</td>
    <td class="dim" title="${esc(j.created_at)}">${rel(j.created_at)}</td>
    <td class="err" title="${esc(j.last_error || "")}">${esc(j.last_error || "")}</td>
  </tr>`;
}

function jobQuery(cursor) {
  const p = new URLSearchParams({ limit: "40" });
  for (const s of state.filters) p.append("status", s);
  if (state.type) p.set("type", state.type);
  if (cursor) p.set("cursor", cursor);
  return `/v1/jobs?${p}`;
}

async function loadJobs() {
  const page = await api(jobQuery());
  // Keep rows the user already paged into, refreshed in place.
  const extra = state.jobs.slice(page.items.length).filter((j) => !page.items.some((p) => p.id === j.id));
  state.jobs = state.cursor && extra.length ? [...page.items, ...extra] : page.items;
  if (!state.cursor || !extra.length) state.cursor = page.next_cursor;
  renderJobs();
}

async function loadMore() {
  if (!state.cursor) return;
  const page = await api(jobQuery(state.cursor));
  state.jobs.push(...page.items);
  state.cursor = page.next_cursor;
  renderJobs();
}

function renderJobs() {
  $("#jobsBody").innerHTML = state.jobs.map(jobRow).join("");
  $("#jobsEmpty").hidden = state.jobs.length > 0;
  $("#loadMore").hidden = !state.cursor;
}

/* ------------------------------------------------------------------ job drawer */

function openDrawer(id) {
  closeDrawers();
  $("#scrim").hidden = false;
  const d = id === "composer" ? $("#composer") : $("#jobDrawer");
  d.classList.add("is-open");
  d.setAttribute("aria-hidden", "false");
  setTimeout(() => $("[data-close]", d).focus(), 50);
}

function closeDrawers() {
  $$(".drawer").forEach((d) => { d.classList.remove("is-open"); d.setAttribute("aria-hidden", "true"); });
  $("#scrim").hidden = true;
  if (state.openJob) history.replaceState(null, "", "#/");
  if (state.sse) { state.sse.close(); state.sse = null; }
  state.openJob = null;
}

async function showJob(id) {
  openDrawer("job");
  history.replaceState(null, "", `#/jobs/${id}`);
  state.openJob = id;
  $("#drawerTitle").textContent = id;
  $("#drawerType").textContent = "Loading…";
  $("#drawerBody").innerHTML = "";
  await renderJob(id);
  streamJob(id);
}

async function renderJob(id) {
  let job, runs;
  try {
    [job, runs] = await Promise.all([api(`/v1/jobs/${id}`), api(`/v1/jobs/${id}/runs`)]);
  } catch (err) { toast(problem(err), true); return; }
  if (state.openJob !== id) return;
  $("#drawerType").innerHTML = `<span class="pill" data-s="${job.status}">${label(job.status)}</span> &nbsp;${esc(job.type)}`;
  const canCancel = ["pending", "blocked", "failed"].includes(job.status);
  const canRetry = ["dead", "cancelled"].includes(job.status);
  const events = $("#eventLog")?.innerHTML || "";
  $("#drawerBody").innerHTML = `
    <dl class="facts">
      <div><dt>Attempts</dt><dd>${job.attempts} of ${job.max_attempts}</dd></div>
      <div><dt>Priority</dt><dd>${job.priority}</dd></div>
      <div><dt>Timeout</dt><dd>${job.timeout_seconds}s</dd></div>
      <div><dt>Run at</dt><dd title="${esc(job.run_at)}">${rel(job.run_at)}</dd></div>
      <div><dt>Started</dt><dd>${rel(job.started_at)}</dd></div>
      <div><dt>Finished</dt><dd>${rel(job.finished_at)}</dd></div>
      <div><dt>Leased by</dt><dd class="mono">${esc(job.locked_by || "–")}</dd></div>
      <div><dt>Lease expires</dt><dd>${rel(job.lease_expires_at)}</dd></div>
      <div><dt>Idempotency key</dt><dd class="mono">${esc(job.idempotency_key || "–")}</dd></div>
    </dl>
    ${job.depends_on.length ? `<div class="block"><h3>Runs after</h3><div class="deps">${job.depends_on.map((d) => `<button class="dep" data-job="${d}">${short(d)}</button>`).join("")}</div></div>` : ""}
    ${job.last_error ? `<div class="block"><h3>Last error</h3><pre class="code">${esc(job.last_error)}</pre></div>` : ""}
    <div class="block"><h3>Attempts</h3>${runs.length ? `<ol class="timeline">${runs.map(runItem).join("")}</ol>` : `<p class="dim">Not started yet.</p>`}</div>
    <div class="block"><h3>Live events <span class="live${state.live === "streaming" ? "" : " off"}" id="liveBadge">${state.live}</span></h3><ul class="events" id="eventLog">${events}</ul></div>
    <div class="block"><h3>Payload</h3><pre class="code">${esc(JSON.stringify(job.payload, null, 2))}</pre></div>
    ${job.result ? `<div class="block"><h3>Result</h3><pre class="code">${esc(JSON.stringify(job.result, null, 2))}</pre></div>` : ""}
    <div class="drawer-actions">
      ${canCancel ? `<button class="btn btn-danger" data-act="cancel">Cancel job</button>` : ""}
      ${canRetry ? `<button class="btn btn-primary" data-act="retry">Retry job</button>` : ""}
      <button class="btn" data-act="copy">Copy job ID</button>
    </div>`;
}

function runItem(r) {
  const dur = r.duration_ms != null ? `${r.duration_ms.toLocaleString()} ms` : "in progress";
  return `<li data-r="${r.status}"><strong>Attempt ${r.attempt}: ${esc(r.status)}</strong>
    <p>${clock(r.started_at)}, ${dur}, worker <span class="mono">${esc(r.worker_id)}</span></p>
    ${r.error ? `<p class="e">${esc(r.error)}</p>` : ""}</li>`;
}

function setLive(text) {
  state.live = text;
  const b = $("#liveBadge");
  if (!b) return;
  b.classList.toggle("off", text !== "streaming");
  b.textContent = text;
}

function streamJob(id) {
  if (state.sse) state.sse.close();
  const es = new EventSource(`/v1/jobs/${id}/events?api_key=${encodeURIComponent(state.key)}`);
  state.sse = es;
  setLive("connecting");
  const log = (status, ts) => {
    const ul = $("#eventLog");
    if (!ul) return;
    ul.insertAdjacentHTML("beforeend", `<li><time>${clock(ts || new Date().toISOString())}</time><span class="pill" data-s="${status}">${label(status)}</span></li>`);
    ul.scrollTop = ul.scrollHeight;
  };
  es.addEventListener("open", () => setLive("streaming"));
  es.addEventListener("snapshot", (e) => { const d = JSON.parse(e.data); if (!$("#eventLog")?.children.length) log(d.status, d.updated_at); });
  es.addEventListener("status", async (e) => {
    const d = JSON.parse(e.data);
    log(d.status, d.ts);
    if (state.openJob === id) await renderJob(id);
  });
  es.addEventListener("end", (e) => {
    const d = JSON.parse(e.data);
    if (d.reason === "terminal") { es.close(); state.sse = null; setLive("finished"); }
  });
  es.onerror = () => { if (state.sse === es) setLive("reconnecting"); };
}

async function jobAction(act) {
  const id = state.openJob;
  if (!id) return;
  if (act === "copy") { await navigator.clipboard?.writeText(id); toast("Job ID copied"); return; }
  try {
    await api(`/v1/jobs/${id}/${act}`, { method: "POST" });
    toast(act === "cancel" ? "Job cancelled" : "Job queued for retry");
    await renderJob(id);
    if (act === "retry") streamJob(id);
    refreshAll();
  } catch (err) { toast(problem(err), true); }
}

/* ------------------------------------------------------------------ composer */

function renderHandlers() {
  const order = ["sleep", "generate_report", "flaky", "fibonacci", "http_request", "exactly_once_probe"];
  const rank = (n) => (order.includes(n) ? order.indexOf(n) : 99);
  const visible = state.tasks.filter((t) => !t.name.startsWith("test_")).sort((a, b) => rank(a.name) - rank(b.name));
  $("#handlerList").innerHTML = visible.map((t, i) => `
    <label class="handler"><input type="radio" name="type" value="${esc(t.name)}" ${i === 0 ? "checked" : ""}>
      <b>${esc(t.name)}</b><span>${esc(t.description)}</span></label>`).join("");
  const opts = state.tasks.map((t) => `<option value="${esc(t.name)}">${esc(t.name)}</option>`).join("");
  $("#typeFilter").innerHTML = `<option value="">All types</option>${opts}`;
  $("#schedType").innerHTML = opts;
  syncPayload();
}

function syncPayload() {
  const type = $("#jobForm input[name=type]:checked")?.value;
  const t = state.tasks.find((x) => x.name === type);
  if (t) $("#payloadInput").value = JSON.stringify(t.example, null, 2);
}

async function submitJob(ev) {
  ev.preventDefault();
  const f = new FormData(ev.target);
  let payload;
  try { payload = JSON.parse(f.get("payload") || "{}"); } catch { toast("Payload is not valid JSON.", true); return; }
  const body = {
    type: f.get("type"),
    payload,
    priority: Number(f.get("priority") || 0),
    max_attempts: Number(f.get("max_attempts") || 5),
    timeout_seconds: Number(f.get("timeout_seconds") || 60),
  };
  const delay = Number(f.get("delay_seconds") || 0);
  if (delay > 0) body.delay_seconds = delay;
  const deps = String(f.get("depends_on") || "").split(/[\s,]+/).filter(Boolean);
  if (deps.length) body.depends_on = deps;
  const copies = Math.min(500, Math.max(1, Number(f.get("copies") || 1)));
  const idem = String(f.get("idem") || "").trim();
  try {
    if (copies === 1) {
      const job = await api("/v1/jobs", { method: "POST", body, headers: idem ? { "Idempotency-Key": idem } : {} });
      toast(job.idempotency_key && idem ? `Job ${short(job.id)} submitted (key ${idem})` : `Job ${short(job.id)} submitted`);
    } else {
      const out = await api("/v1/jobs/batch", { method: "POST", body: { jobs: Array.from({ length: copies }, () => ({ ...body })) } });
      toast(`${out.created} jobs submitted in one batch`);
    }
    closeDrawers();
    refreshAll();
  } catch (err) { toast(problem(err), true); }
}

async function submitDemoDag() {
  const jobs = [
    { ref: "extract", type: "sleep", payload: { seconds: 1 } },
    { ref: "transform-a", type: "fibonacci", payload: { n: 20000 }, depends_on_refs: ["extract"] },
    { ref: "transform-b", type: "flaky", payload: { fail_rate: 0.4 }, max_attempts: 4, backoff_base_seconds: 1, depends_on_refs: ["extract"] },
    { ref: "load", type: "generate_report", payload: { rows: 300 }, depends_on_refs: ["transform-a", "transform-b"] },
  ];
  try {
    const out = await api("/v1/jobs/batch", { method: "POST", body: { jobs } });
    toast("Pipeline submitted: extract, two transforms, then load");
    closeDrawers();
    await refreshAll();
    showJob(out.items[3].id);
  } catch (err) { toast(problem(err), true); }
}

/* ------------------------------------------------------------------ schedules */

async function loadSchedules() {
  const rows = await api("/v1/schedules");
  $("#schedEmpty").hidden = rows.length > 0;
  $("#schedBody").innerHTML = rows.map((s) => `<tr data-id="${s.id}">
    <td><strong>${esc(s.name)}</strong></td>
    <td class="mono">${esc(s.cron_expr)}<br><span class="dim">${esc(s.timezone)}</span></td>
    <td class="mono">${esc(s.job_type)}</td>
    <td title="${esc(s.next_run_at)}">${s.enabled ? rel(s.next_run_at) : '<span class="dim">paused</span>'}</td>
    <td class="dim">${rel(s.last_run_at)}</td>
    <td><button class="switch" role="switch" aria-checked="${s.enabled}" aria-label="Enable ${esc(s.name)}" data-toggle="${s.enabled}"></button></td>
    <td><div class="actions"><button class="btn btn-sm" data-trigger>Run now</button><button class="btn btn-sm btn-danger" data-delete>Delete</button></div></td>
  </tr>`).join("");
}

async function scheduleAction(ev) {
  const row = ev.target.closest("tr[data-id]");
  if (!row) return;
  const id = row.dataset.id;
  try {
    if (ev.target.matches("[data-toggle]")) {
      const on = ev.target.dataset.toggle !== "true";
      await api(`/v1/schedules/${id}`, { method: "PATCH", body: { enabled: on } });
      toast(on ? "Schedule resumed" : "Schedule paused");
    } else if (ev.target.matches("[data-trigger]")) {
      const job = await api(`/v1/schedules/${id}/trigger`, { method: "POST" });
      toast(`Job ${short(job.id)} queued from schedule`);
    } else if (ev.target.matches("[data-delete]")) {
      if (!confirm("Delete this schedule? Jobs it already created are kept.")) return;
      await api(`/v1/schedules/${id}`, { method: "DELETE" });
      toast("Schedule deleted");
    } else return;
    loadSchedules();
  } catch (err) { toast(problem(err), true); }
}

async function createSchedule(ev) {
  ev.preventDefault();
  const f = new FormData(ev.target);
  let payload;
  try { payload = JSON.parse(f.get("payload") || "{}"); } catch { toast("Payload is not valid JSON.", true); return; }
  try {
    await api("/v1/schedules", { method: "POST", body: {
      name: f.get("name"), cron_expr: f.get("cron_expr"), timezone: f.get("timezone") || "UTC",
      job_type: f.get("job_type"), payload, priority: Number(f.get("priority") || 0), max_attempts: Number(f.get("max_attempts") || 5),
    } });
    toast("Schedule created");
    ev.target.reset();
    loadSchedules();
  } catch (err) { toast(problem(err), true); }
}

/* ------------------------------------------------------------------ workers */

async function loadWorkers() {
  const rows = await api("/v1/workers");
  $("#workersEmpty").hidden = rows.length > 0;
  $("#workersGrid").innerHTML = rows.map((w) => {
    const slots = Math.min(w.concurrency, 48);
    return `<article class="worker">
      <header><h3>${esc(w.id)}</h3><span class="wstate" data-w="${esc(w.status)}">${esc(w.status)}</span></header>
      <div class="slots" aria-label="${w.running_jobs} of ${w.concurrency} slots busy">${Array.from({ length: slots }, (_, i) => `<span class="slot${i < w.running_jobs ? " on" : ""}"></span>`).join("")}</div>
      <p>${w.running_jobs} of ${w.concurrency} slots busy. Last heartbeat ${rel(w.last_heartbeat_at)}, started ${rel(w.started_at)}.</p>
    </article>`;
  }).join("");
}

/* ------------------------------------------------------------------ API snippets */

function renderSnippets() {
  const base = location.origin;
  const key = state.key ? `${state.key.slice(0, 6)}…` : "$TASKFLOW_KEY";
  const items = [
    ["Submit a job", `curl -X POST ${base}/v1/jobs \\\n  -H "X-API-Key: ${key}" -H "Content-Type: application/json" \\\n  -H "Idempotency-Key: order-1042" \\\n  -d '{"type":"generate_report","payload":{"rows":500},"priority":5}'`],
    ["Run B after A", `curl -X POST ${base}/v1/jobs \\\n  -H "X-API-Key: ${key}" -H "Content-Type: application/json" \\\n  -d '{"type":"sleep","payload":{"seconds":1},"depends_on":["<job A id>"]}'`],
    ["Schedule with cron", `curl -X POST ${base}/v1/schedules \\\n  -H "X-API-Key: ${key}" -H "Content-Type: application/json" \\\n  -d '{"name":"nightly","cron_expr":"0 2 * * *","timezone":"Asia/Kolkata","job_type":"generate_report","payload":{"rows":1000}}'`],
    ["Follow a job live", `curl -N "${base}/v1/jobs/<job id>/events" -H "X-API-Key: ${key}"`],
    ["Queue stats", `curl ${base}/v1/stats -H "X-API-Key: ${key}"`],
  ];
  $("#snippets").innerHTML = items.map(([t, code]) => `<section class="snippet"><header><h3>${esc(t)}</h3><button class="btn btn-sm" data-copy>Copy</button></header><pre>${esc(code)}</pre></section>`).join("");
}

/* ------------------------------------------------------------------ serverless tick */

async function runTick(auto = false) {
  if (state.ticking) return;
  state.ticking = true;
  const btn = $("#runTick");
  btn.disabled = true;
  btn.textContent = "Workers running…";
  try {
    const out = await api("/v1/tick", { method: "POST" });
    if (!auto || out.processed) toast(`Processed ${out.processed} job${out.processed === 1 ? "" : "s"} in ${out.seconds.toFixed(1)} s`);
  } catch (err) {
    toast(problem(err), true);
    $("#autoTick").checked = false;
  } finally {
    state.ticking = false;
    btn.disabled = false;
    btn.textContent = "Run workers for 8 s";
    refreshAll();
  }
}

/* ------------------------------------------------------------------ refresh loop */

async function refreshAll() {
  if (!state.key || document.hidden) return;
  try {
    const [stats, series] = await Promise.all([api("/v1/stats"), api("/v1/stats/timeseries?minutes=30")]);
    state.stats = stats;
    renderCounts(stats.queue_depth);
    renderVitals(stats);
    renderChart(series);
    if (state.view === "jobs") await loadJobs();
    if (state.view === "schedules") await loadSchedules();
    if (state.view === "workers") await loadWorkers();
    setConn(true, state.key === state.config.demo_api_key ? "Connected to the demo tenant" : "Connected");
  } catch (err) {
    if (err.status === 401) { setConn(false, "API key rejected"); openConnect(); }
    else setConn(false, "Connection problem, retrying");
  }
}

function setView(view, push = true) {
  state.view = view;
  if (push) history.replaceState(null, "", view === "jobs" ? "#/" : `#/${view}`);
  $$(".tab").forEach((t) => t.classList.toggle("is-active", t.dataset.view === view));
  $$(".view").forEach((v) => v.classList.toggle("is-active", v.dataset.view === view));
  if (view === "api") renderSnippets();
  refreshAll();
}

/* ------------------------------------------------------------------ wiring */

function wire() {
  $$(".tab").forEach((t) => t.addEventListener("click", () => setView(t.dataset.view)));
  $("#changeKey").addEventListener("click", openConnect);

  $("#statusChips").addEventListener("click", (e) => {
    const chip = e.target.closest(".chip");
    if (!chip) return;
    if (chip.dataset.all !== undefined) state.filters.clear();
    else state.filters.has(chip.dataset.s) ? state.filters.delete(chip.dataset.s) : state.filters.add(chip.dataset.s);
    state.cursor = null; state.jobs = [];
    renderChips(); loadJobs();
  });
  $$(".station").forEach((st) => st.addEventListener("click", () => {
    state.filters = new Set([st.dataset.status]);
    state.cursor = null; state.jobs = [];
    setView("jobs"); renderChips();
  }));
  $("#typeFilter").addEventListener("change", (e) => { state.type = e.target.value; state.cursor = null; state.jobs = []; loadJobs(); });
  $("#loadMore").addEventListener("click", loadMore);

  const openRow = (e) => { const tr = e.target.closest("tr[data-id]"); if (tr) showJob(tr.dataset.id); };
  $("#jobsBody").addEventListener("click", openRow);
  $("#jobsBody").addEventListener("keydown", (e) => { if (e.key === "Enter") openRow(e); });

  $("#drawerBody").addEventListener("click", (e) => {
    const act = e.target.closest("[data-act]");
    if (act) jobAction(act.dataset.act);
    const dep = e.target.closest("[data-job]");
    if (dep) showJob(dep.dataset.job);
  });
  $$("[data-close]").forEach((b) => b.addEventListener("click", closeDrawers));
  $("#scrim").addEventListener("click", closeDrawers);
  document.addEventListener("keydown", (e) => { if (e.key === "Escape") closeDrawers(); });

  $("#newJobBtn").addEventListener("click", () => openDrawer("composer"));
  document.addEventListener("click", (e) => { if (e.target.closest("[data-open-composer]")) openDrawer("composer"); });
  $("#handlerList").addEventListener("change", syncPayload);
  $("#jobForm").addEventListener("submit", submitJob);
  $("#demoDag").addEventListener("click", submitDemoDag);

  $("#schedBody").addEventListener("click", scheduleAction);
  $("#schedForm").addEventListener("submit", createSchedule);

  $("#runTick").addEventListener("click", () => runTick(false));
  $("#snippets").addEventListener("click", async (e) => {
    if (!e.target.matches("[data-copy]")) return;
    const pre = e.target.closest(".snippet").querySelector("pre");
    await navigator.clipboard?.writeText(pre.textContent.replace(`${state.key?.slice(0, 6)}…`, state.key || ""));
    toast("Command copied with your key");
  });

  $("#connectForm").addEventListener("submit", async (e) => {
    if (e.submitter?.value === "cancel") return;
    e.preventDefault();
    await connect(String(new FormData(e.target).get("key")).trim());
  });
  $("#createTenant").addEventListener("click", async () => {
    const f = new FormData($("#connectForm"));
    try {
      const res = await fetch("/admin/tenants", {
        method: "POST",
        headers: { "Content-Type": "application/json", "X-Admin-Key": String(f.get("admin")) },
        body: JSON.stringify({ name: String(f.get("tenant") || "").trim() }),
      });
      const data = await res.json();
      if (!res.ok) throw Object.assign(new Error(data.detail || data.title), { status: res.status, data });
      toast(`Tenant created. Save this key now: ${data.api_key}`);
      await connect(data.api_key);
    } catch (err) { $("#connectError").textContent = problem(err); }
  });

  document.addEventListener("visibilitychange", () => { if (!document.hidden) refreshAll(); });
  window.addEventListener("resize", () => { if (state.key) api("/v1/stats/timeseries?minutes=30").then(renderChart).catch(() => {}); });
}

async function boot() {
  wire();
  renderChips();
  try { state.config = await api("/demo/config"); } catch { state.config = {}; }
  try { state.tasks = await api("/v1/tasks"); renderHandlers(); } catch { /* shown on connect */ }
  if (!state.key && state.config.demo_api_key) state.key = state.config.demo_api_key;
  if (!state.key || !(await connect(state.key))) openConnect();
  state.timer = setInterval(refreshAll, POLL_MS);
  route();
}

/* Deep links: #/schedules, #/workers, #/api, #/new, #/jobs/<id> */
function route() {
  const [, section, id] = location.hash.split("/");
  if (section === "jobs" && id) showJob(id);
  else if (section === "new") openDrawer("composer");
  else if (["schedules", "workers", "api"].includes(section)) setView(section, false);
}

boot();
