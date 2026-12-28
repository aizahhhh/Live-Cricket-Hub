(() => {
  const cfg = window.CLH_CONFIG || {};
  const $ = id => document.getElementById(id);
  const esc = v => String(v ?? "").replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
  const overs = b => `${Math.floor(b / 6)}.${b % 6}`;
  const matches = new Map();
  let results = [], selected = null, alerts = [], latestBatchId = null, lastSnapshot = null, runtimeInfo = null;
  let apiBase = "";
  let toastTimer = null;
  let pollingTimer = null, pollingLabel = "HTTP polling";
  const apiUrl = path => `${apiBase}${path}`;
  const isRecordedMatch = m => /recorded|demo/i.test(m?.source_attribution || "");
  function normalizeBackendUrl(raw) {
    if (!raw) return "";
    try {
      const u = new URL(String(raw).trim());
      if (!["http:", "https:"].includes(u.protocol)) return "";
      return u.origin + u.pathname.replace(/\/+$/, "");
    } catch { return ""; }
  }

  /* ---------- tabs & status ---------- */
  function setActiveTab(name) {
    const isPipe = name === "pipeline";
    $("tab-scorecard").setAttribute("aria-selected", String(!isPipe));
    $("tab-pipeline").setAttribute("aria-selected", String(isPipe));
    $("view-scorecard").hidden = isPipe;
    $("view-pipeline").hidden = !isPipe;
    if (!isPipe && matches.size) renderChart();
  }
  $("tab-scorecard").onclick = () => setActiveTab("scorecard");
  $("tab-pipeline").onclick = () => setActiveTab("pipeline");

  function notify(text, kind = "ok") {
    const el = $("actionStatus");
    el.textContent = text;
    el.dataset.kind = kind;
    el.hidden = false;
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => { el.hidden = true; }, 4800);
  }

  /* ---------- state ---------- */
  // Same key as the database: (innings, legal_balls). A replayed batch changes nothing.
  function merge(incoming) {
    const old = matches.get(incoming.match_id);
    const incomingScores = incoming.score_updates || incoming.history || [];
    const byKey = new Map();
    for (const u of [...(old?.score_updates || []), ...incomingScores])
      byKey.set(`${u.innings}:${u.legal_balls}`, u);
    const list = [...byKey.values()].sort((a, b) => a.innings - b.innings || a.legal_balls - b.legal_balls);
    const seen = old ? new Set(old.score_updates.map(u => `${u.innings}:${u.legal_balls}`)) : null;
    list.forEach((u, i) => {
      const p = list[i - 1];
      const before = p && p.innings === u.innings ? p.wickets : 0;
      const isNew = seen ? !seen.has(`${u.innings}:${u.legal_balls}`) : i === list.length - 1;
      if (isNew && (u.wickets > before || u.wicket_flag)) {
        addAlert("wicket", incoming,
          `Wicket. ${u.batting || "Innings " + u.innings} ${u.runs}/${u.wickets} after ${overs(u.legal_balls)} overs`, u.observed_at);
      }
    });
    matches.set(incoming.match_id, { ...old, ...incoming, score_updates: list, stallSent: old?.stallSent });
  }

  function addAlert(kind, m, text, at) {
    alerts.unshift({ kind, name: m.name, text, at: at || new Date().toISOString() });
    alerts = alerts.slice(0, 30);
  }

  const stalled = m => m.is_stalled || m.status === "stalled" ||
    (m.status === "live" && Date.now() - new Date(m.last_updated) > (cfg.stallMinutes || 10) * 60000);

  function derive(m) {
    const u = m.score_updates.at(-1);
    if (!u) return null;
    const d = { u, batting: u.batting || `Innings ${u.innings}` };
    if (u.innings === 2) {
      const firstInn = m.score_updates.filter(x => x.innings === 1).at(-1);
      d.target = m.target ?? m.target_runs ?? (firstInn && firstInn.runs + 1);
      if (d.target && m.max_overs) {
        d.need = Math.max(0, d.target - u.runs);
        d.left = Math.max(0, m.max_overs * 6 - u.legal_balls);
        d.rrr = u.required_run_rate ?? (d.left && d.need ? d.need / d.left * 6 : (d.need === 0 ? 0 : null));
      }
    }
    return d;
  }

  function checkStalls() {
    for (const m of matches.values()) {
      if (stalled(m) && !m.stallSent) {
        const mins = Math.max(1, Math.round((Date.now() - new Date(m.last_updated)) / 60000));
        addAlert("stall", m, `No update for ${mins} minutes`);
        m.stallSent = true;
      } else if (!stalled(m)) m.stallSent = false;
    }
  }

  /* ---------- rendering ---------- */
  function render() {
    checkStalls();
    if (!matches.has(selected)) {
      const liveWithScore = [...matches.values()].find(m => m.status === "live" && m.score_updates.length > 0);
      const firstWithScore = [...matches.values()].find(m => m.score_updates.length > 0);
      selected = liveWithScore?.match_id || firstWithScore?.match_id || matches.keys().next().value;
    }
    renderMatches(); renderBoard(); renderChart(); renderAlerts();
  }

  const stateOf = m => stalled(m) ? ["stalled", isRecordedMatch(m) ? "Stalled (recorded)" : "Stalled"]
    : m.status === "live" ? (isRecordedMatch(m) ? ["stalled", "Recorded"] : ["live", "Live"])
    : ["done", m.winner ? `${m.winner} won` : m.status];

  function renderMatches() {
    const nav = $("matches");
    const rank = m => stalled(m) ? 1 : m.status === "live" && m.score_updates.length ? 0 : m.score_updates.length ? 2 : 3;
    const ordered = [...matches.values()].sort((a, b) => rank(a) - rank(b));
    for (const m of ordered) {
      if (!m.score_updates.length && m.status === "completed") continue;
      let b = [...nav.children].find(x => x.dataset.id === String(m.match_id));
      if (!b) {
        b = document.createElement("button");
        b.className = "match glow"; b.dataset.id = m.match_id;
        b.onclick = () => { selected = m.match_id; hover = null; render(); };
      }
      const d = derive(m), [s, label] = stateOf(m);
      b.setAttribute("aria-pressed", m.match_id === selected);
      b.innerHTML = `<b>${esc(m.team_a)} v ${esc(m.team_b)}</b>
        <span class="line"><span>${d ? `<span class="mini">${+d.u.runs}/${+d.u.wickets}</span> <span class="tag">${esc(d.batting)}</span>` : "–"}</span><span class="tag" data-s="${s}">${esc(label)}</span></span>`;
      nav.append(b);
    }
  }

  // Digits roll like an odometer. The strip is kept between updates so CSS can animate it.
  function roll(el, value) {
    const s = String(value);
    if (!/^\d+$/.test(s)) { el.textContent = s; return; }
    if (el.children.length !== s.length)
      el.innerHTML = [...s].map(() => `<span class="digit"><span>${[0,1,2,3,4,5,6,7,8,9].map(n => `<i>${n}</i>`).join("")}</span></span>`).join("");
    [...s].forEach((c, i) => el.children[i].firstChild.style.transform = `translateY(${-c * 10}%)`);
  }

  // Only balls we saw one after another. With gaps in the history nothing is guessed.
  function recentBalls(list, innings) {
    const pts = [{ legal_balls: 0, runs: 0, wickets: 0 }, ...list.filter(u => u.innings === innings)];
    const out = [];
    for (let i = pts.length - 1; i > 0 && out.length < 12; i--) {
      const u = pts[i], p = pts[i - 1];
      if (u.legal_balls - p.legal_balls !== 1) break;
      out.unshift({ out: u.wickets > p.wickets || u.wicket_flag, runs: u.runs - p.runs });
    }
    return out;
  }

  let boardFor = null;
  function renderBoard() {
    const m = matches.get(selected), box = $("board");
    const d = m && derive(m);
    if (!d) { boardFor = null; box.innerHTML = `<p class="empty">${m ? "No score yet for this match." : "Waiting for the first match update."}</p>`; return; }
    const { u } = d, [state] = stateOf(m);
    if (boardFor !== m.match_id) {
      boardFor = m.match_id;
      box.innerHTML = `<div class="board-top"><div><h1></h1><p data-f="venue"></p></div><p class="chip"></p></div>
        <div class="stage"><div>
          <p class="batting"></p>
          <div class="score" role="img"><span data-f="runs" aria-hidden="true"></span><span class="slash">/</span><span data-f="wk" aria-hidden="true"></span></div>
          <dl class="figures"></dl></div>
          <div class="ring" hidden><svg viewBox="0 0 120 120" aria-hidden="true"><circle cx="60" cy="60" r="52"/><circle class="arc" cx="60" cy="60" r="52" pathLength="100"/></svg><p><b></b><span></span></p></div>
        </div>
        <p class="equation"></p><ol class="balls" aria-label="Latest balls"></ol>`;
    }
    const q = s => box.querySelector(s);
    q("h1").textContent = m.name;
    q('[data-f=venue]').textContent = m.source_attribution ? `${m.venue} · ${m.source_attribution}` : m.venue;
    q(".chip").dataset.s = state;
    q(".chip").textContent = state === "stalled"
      ? (isRecordedMatch(m) && m.status === "live" ? "Recorded sample (not live feed)" : "Stalled, showing last score")
      : state === "done" ? (m.winner ? `${m.winner} won` : "Finished")
      : "Live, updated " + new Date(m.last_updated).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
    q(".batting").textContent = d.batting;
    q(".score").setAttribute("aria-label", `${u.runs} runs, ${u.wickets} wickets`);
    roll(q('[data-f=runs]'), +u.runs); roll(q('[data-f=wk]'), +u.wickets);
    const fig = (t, v) => `<div class="figure"><dt>${t}</dt><dd>${v}</dd></div>`;
    q(".figures").innerHTML = fig("Overs", overs(u.legal_balls)) + fig("Run rate", Number(u.run_rate).toFixed(2)) + (d.rrr != null ? fig("Required rate", Number(d.rrr).toFixed(2)) : "");
    const chase = d.need !== undefined;
    q(".ring").hidden = !chase;
    if (chase) {
      q(".arc").style.strokeDashoffset = 100 - Math.min(100, u.runs / d.target * 100);
      q(".ring b").textContent = d.need;
      q(".ring span").textContent = "runs to get";
    }
    q(".equation").textContent = m.status !== "live" ? (m.winner ? `${m.winner} won` : m.status) + (chase ? `. Target ${d.target}.` : "")
      : chase ? `${d.batting} need ${d.need} runs from ${d.left} balls. Target ${d.target}.` : "";
    q(".balls").innerHTML = recentBalls(m.score_updates, u.innings).map(b =>
      `<li class="${b.out ? "w" : b.runs >= 4 ? "big" : ""}">${b.out ? "W" : +b.runs}</li>`).join("");
    $("announce").textContent = `${m.name}: ${d.batting} ${u.runs} for ${u.wickets} after ${overs(u.legal_balls)} overs`;
  }

  let hover = null;  // ball number under the pointer; survives re-renders
  function renderChart() {
    const m = matches.get(selected), box = $("chart");
    if (!m?.score_updates.length) { box.innerHTML = `<p class="empty">The chart starts with the first score update.</p>`; $("legend").innerHTML = ""; return; }
    const list = m.score_updates, colors = { 1: "var(--white)", 2: "var(--yellow)" };
    const W = Math.max(300, box.clientWidth), H = 270, L = 34, R = 10, T = 12, B = 30;
    const maxB = m.max_overs ? m.max_overs * 6 : Math.max(...list.map(u => u.legal_balls), 30);
    const maxR = Math.ceil((Math.max(...list.map(u => u.runs)) + 10) / 50) * 50;
    const x = b => L + b / maxB * (W - L - R), y = r => T + (1 - r / maxR) * (H - T - B);
    let svg = "";
    for (let r = 0; r <= maxR; r += 50) svg += `<line x1="${L}" x2="${W - R}" y1="${y(r)}" y2="${y(r)}" stroke="var(--line)"/><text x="${L - 6}" y="${y(r) + 4}" text-anchor="end">${r}</text>`;
    const step = m.max_overs > 20 ? 10 : 5;
    for (let o = 0; o * 6 <= maxB; o += step) svg += `<text x="${x(o * 6)}" y="${H - 8}" text-anchor="middle">${o}</text>`;
    svg += `<text x="${W - R}" y="${H - 8}" text-anchor="end">${maxB % (step * 6) ? "overs" : ""}</text>`;
    const inns = [...new Set(list.map(u => u.innings))];
    for (const i of inns) {
      const pts = list.filter(u => u.innings === i), c = colors[i] || "var(--green)";
      svg += `<polygon fill="${c}" opacity=".14" points="${x(0)},${y(0)} ${pts.map(u => `${x(u.legal_balls)},${y(u.runs)}`).join(" ")} ${x(pts.at(-1).legal_balls)},${y(0)}"/>`;
      svg += `<polyline fill="none" stroke="${c}" stroke-width="3" stroke-linejoin="round" points="${x(0)},${y(0)} ${pts.map(u => `${x(u.legal_balls)},${y(u.runs)}`).join(" ")}"/>`;
      pts.forEach((u, k) => { if (u.wickets > (k ? pts[k - 1].wickets : 0) || u.wicket_flag) svg += `<circle cx="${x(u.legal_balls)}" cy="${y(u.runs)}" r="5" fill="var(--yellow)" stroke="var(--night)" stroke-width="2"/>`; });
    }
    $("legend").innerHTML = inns.map(i => `<span style="--c:${colors[i] || "var(--green)"}">${esc(list.find(u => u.innings === i).batting || "Innings " + i)}</span>`).join("") + `<span style="--c:var(--yellow)">Wicket</span>`;
    box.innerHTML = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="Runs against overs for each innings">${svg}<line id="cross" y1="${T}" y2="${H - B}" stroke="var(--text)" stroke-dasharray="3 4" visibility="hidden"/></svg><div class="tip" hidden></div>`;

    const el = box.querySelector("svg"), tip = box.querySelector(".tip"), cross = box.querySelector("#cross");
    const show = () => {
      if (hover === null) return;
      const rows = inns.map(i => list.filter(u => u.innings === i && u.legal_balls <= hover).at(-1)).filter(Boolean);
      cross.setAttribute("x1", x(hover)); cross.setAttribute("x2", x(hover)); cross.setAttribute("visibility", "visible");
      tip.hidden = !rows.length;
      tip.innerHTML = `Over ${overs(hover)}<br>` + rows.map(u => `${esc(u.batting || "Innings " + u.innings)} ${+u.runs}/${+u.wickets}${u.legal_balls < hover ? ` (at ${overs(u.legal_balls)})` : ""}`).join("<br>");
      const half = tip.offsetWidth / 2;
      tip.style.left = Math.min(Math.max(x(hover), half), box.clientWidth - half) + "px";
    };
    el.onpointermove = e => {
      const px = (e.clientX - el.getBoundingClientRect().left) * W / el.clientWidth;
      hover = Math.round(Math.min(maxB, Math.max(0, (px - L) / (W - L - R) * maxB))); show();
    };
    el.onpointerleave = () => { hover = null; tip.hidden = true; cross.setAttribute("visibility", "hidden"); };
    show();
  }

  let alertsSig = "";
  function renderAlerts() {
    const sig = alerts.length + (alerts[0]?.at || "") + (alerts[0]?.text || "");
    if (!alerts.length || sig === alertsSig) return;
    alertsSig = sig;
    $("alerts").innerHTML = alerts.map(a => `<li><span class="mark${a.kind === "stall" ? " stall" : ""}" aria-hidden="true">${a.kind === "stall" ? "!" : "W"}</span>
      <div>${esc(a.text)}<small>${esc(a.name)}, ${new Date(a.at).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" })}</small></div></li>`).join("");
  }

  function renderResults() {
    const q = $("search").value.trim().toLowerCase();
    const rows = results.filter(r => `${r.team_a} ${r.team_b} ${r.venue}`.toLowerCase().includes(q));
    $("results").innerHTML = rows.map(r => {
      const attr = r.source_attribution ? ` <small class="kpi-sub">(${esc(r.source_attribution)})</small>` : "";
      return `<tr><td>${esc(r.date)}</td><td>${esc(r.team_a)} v ${esc(r.team_b)}</td><td>${esc(r.venue)}</td><td><b>${esc(r.winner)}</b>${attr}</td></tr>`;
    }).join("")
      || `<tr><td colspan="4" class="empty">${results.length ? "No results match that search. Try a team or city." : "No past results received yet."}</td></tr>`;
  }

  function isLocalHost(host) {
    return ["localhost", "127.0.0.1", "::1"].includes(host) || host.endsWith(".local");
  }

  function renderObsLinks() {
    if (runtimeInfo?.runtime_mode === "serverless" && !apiBase) {
      $("obsLinks").innerHTML = [
        ["Grafana Health Dashboard", "Docker Compose only — set BACKEND_API_URL"],
        ["Prometheus Targets & Alerts", "Docker Compose only — set BACKEND_API_URL"],
        ["RabbitMQ Management", "Docker Compose only — not available on Vercel"],
      ].map(([title, sub]) => `<div class="obs-link"><b>${esc(title)}</b><small>${esc(sub)}</small></div>`).join("")
        + `<a class="obs-link" href="/metrics" target="_blank" rel="noopener"><b>Serverless API Metrics</b><small>Fallback exposition (no workers)</small></a>`;
      return;
    }
    const host = apiBase ? new URL(apiBase).hostname : (location.hostname || "localhost");
    if (!isLocalHost(host)) {
      $("obsLinks").innerHTML = [
        ["Grafana Health Dashboard", "Internal only (not exposed publicly)"],
        ["Prometheus Targets & Alerts", "Internal only (not exposed publicly)"],
        ["RabbitMQ Management", "Internal only (not exposed publicly)"],
      ].map(([title, sub]) => `<div class="obs-link"><b>${esc(title)}</b><small>${esc(sub)}</small></div>`).join("")
        + `<a class="obs-link" href="${esc(apiUrl("/metrics"))}" target="_blank" rel="noopener"><b>FastAPI Metrics</b><small>Prometheus exposition</small></a>`;
      return;
    }
    const links = [
      ["Grafana Health Dashboard", `http://${host}:3000`, "Login configured via GRAFANA_ADMIN_USER"],
      ["Prometheus Targets & Alerts", `http://${host}:9090/targets`, "15s scrape interval"],
      ["RabbitMQ Management", `http://${host}:15672`, "Local broker UI · batches.raw & dlq"],
      ["FastAPI Metrics", apiUrl("/metrics"), "Prometheus exposition"],
    ];
    $("obsLinks").innerHTML = links.map(([title, href, sub]) =>
      `<a class="obs-link" href="${esc(href)}" target="_blank" rel="noopener"><b>${esc(title)}</b><small>${esc(sub)}</small></a>`
    ).join("");
  }

  function renderPipelinePanel(snap) {
    if (!snap?.pipeline) return;
    const p = snap.pipeline, b = snap.budget || {}, s = snap.stats || {};
    const isServerless = p.mode === "serverless";
    const isLocal = p.mode === "local";
    const workersLabel = isServerless ? "Inline" : `${p.workers_up}/${p.workers_target}`;
    $("pipelineStats").textContent =
      `${isServerless ? "Mode: Serverless fallback" : isLocal ? `Simulated workers: ${workersLabel}` : `Workers: ${workersLabel}`} · Queue: ${p.queue_depth} · DLQ: ${p.dlq_depth} · Rows: ${s.total_score_rows ?? 0} · API: ${b.cricketdata_hits ?? 0}/${b.daily_limit ?? 100}`;

    $("kpiWorkers").textContent = workersLabel;
    $("kpiWorkers").dataset.state = (isServerless || isLocal || p.workers_up < p.workers_target) ? "warn" : "ok";
    $("kpiMode").textContent = isServerless
      ? "Fallback · Not RabbitMQ"
      : isLocal
        ? "Fallback · Simulated (not RabbitMQ)"
        : `Mode: ${p.mode}`;

    $("kpiQueue").textContent = String(p.queue_depth ?? 0);
    $("kpiQueue").dataset.state = (p.queue_depth || 0) > 5 ? "warn" : "ok";

    $("kpiDlq").textContent = String(p.dlq_depth ?? 0);
    $("kpiDlq").dataset.state = (p.dlq_depth || 0) > 0 ? "warn" : "ok";
    const dlqSub = $("kpiDlqSub");
    if (dlqSub) {
      dlqSub.textContent = isServerless
        ? "dead-lettered batches (DB)"
        : "batches.dlq (3× failed)";
    }

    $("kpiRows").textContent = String(s.total_score_rows ?? 0);
    $("kpiMatches").textContent = `${s.total_matches ?? 0} matches tracked`;

    const used = Number(b.cricketdata_hits ?? 0), limit = Number(b.daily_limit ?? 100);
    $("kpiBudget").textContent = `${used}/${limit}`;
    $("kpiBudget").dataset.state = used >= limit ? "warn" : "ok";
    $("kpiBudgetBar").style.width = `${Math.min(100, limit ? (used / limit) * 100 : 0)}%`;

    $("scaleNote").textContent = p.mode === "distributed"
      ? "Docker scaling: docker compose up -d --scale worker=1 or worker=4"
      : p.mode === "local"
        ? "Simulated in-process task scaling (not Docker/RabbitMQ)"
        : "Serverless fallback — no RabbitMQ workers. Set BACKEND_API_URL for distributed scaling.";

    const workers = p.workers || [];
    $("workerCards").innerHTML = workers.length
      ? workers.map(w => {
          const st = String(w.state || "unknown");
          const badgeCls = st.startsWith("processing") ? "processing" : st;
          return `<div class="worker-card"><b>${esc(w.id)}</b><span class="badge" data-s="${esc(badgeCls)}">${esc(st)}</span></div>`;
        }).join("")
      : `<p class="empty">No active workers connected.</p>`;

    const batches = snap.batches || [];
    $("batchesTable").innerHTML = batches.length
      ? batches.map(bt => {
          const errHtml = bt.error_message ? `<span class="err-line" title="${esc(bt.error_message)}">${esc(bt.error_message)}</span>` : "";
          const ts = bt.updated_at ? new Date(bt.updated_at).toISOString().replace("T", " ").slice(0, 19) : "–";
          return `<tr>
            <td class="mono">${esc(bt.batch_id)}${errHtml}</td>
            <td>${esc(bt.source)}</td>
            <td><span class="badge" data-s="${esc(bt.status)}">${esc(bt.status)}</span></td>
            <td>${+bt.retries || 0}</td>
            <td>${+bt.records_inserted || 0}</td>
            <td>${+bt.records_rejected || 0}</td>
            <td class="mono">${esc(ts)}</td>
            <td><button class="btn btn-sm" type="button" data-replay="${esc(bt.batch_id)}">Replay</button></td>
          </tr>`;
        }).join("")
      : `<tr><td colspan="8" class="empty">No batches recorded yet.</td></tr>`;

    const evs = snap.recent_events || p.recent_events || [];
    $("eventFeed").innerHTML = evs.length
      ? evs.map(ev => {
          const isDlq = ev.type === "batch_dead_letter";
          const txt = ev.type === "score_update"
            ? `${ev.worker_id || "worker"} processed ${ev.batch_id}: +${ev.inserted ?? 0} rows, ${ev.deduplicated ?? 0} dedup, ${ev.rejected ?? 0} rejected`
            : isDlq
              ? `DLQ: ${ev.batch_id} failed ${ev.retries}× (${ev.error || "error"})`
              : `${ev.type}: ${ev.batch_id || ev.match_ids?.join(", ") || ""}`;
          return `<li><span class="mark${isDlq ? " stall" : ""}" aria-hidden="true">${isDlq ? "!" : "E"}</span>
            <div>${esc(txt)}<small>${esc(ev.timestamp ? new Date(ev.timestamp).toLocaleTimeString() : "")}</small></div></li>`;
        }).join("")
      : `<li class="empty">${isServerless ? "Inline fallback events (not Redis Pub/Sub)." : isLocal ? "Simulated in-process events (not Redis Pub/Sub)." : "Events published through Redis Pub/Sub appear here."}</li>`;
  }

  /* ---------- transport ---------- */
  function applySnapshot(snap) {
    lastSnapshot = snap;
    (snap.matches || []).forEach(merge);
    if (snap.results) results = snap.results;
    if (Array.isArray(snap.batches) && snap.batches.length) latestBatchId = snap.batches[0].batch_id;
    renderResults();
    renderPipelinePanel(snap);
    render();
  }

  function handle(msg) {
    if (msg.type === "pong") return;
    if (msg.type === "snapshot") {
      applySnapshot(msg);
    } else if (msg.type === "event") {
      if (msg.snapshot) applySnapshot(msg.snapshot);
      if (msg.event?.type === "batch_dead_letter") {
        addAlert("stall", { name: msg.event.batch_id || "Pipeline" }, `Dead-lettered after ${msg.event.retries} retries`, msg.event.timestamp);
        renderAlerts();
      }
      pulse();
    } else if (msg.type === "match") {
      merge(msg.match);
      pulse();
      render();
    }
  }

  function pulse() {
    const ol = $("pipeline");
    ol.classList.remove("run"); void ol.offsetWidth; ol.classList.add("run");
  }

  document.addEventListener("pointermove", e => {
    const el = e.target.closest?.(".glow");
    if (!el) return;
    const r = el.getBoundingClientRect();
    el.style.setProperty("--mx", `${e.clientX - r.left}px`);
    el.style.setProperty("--my", `${e.clientY - r.top}px`);
  });

  function setConn(state, text) { $("conn").dataset.state = state; $("conn").textContent = text; }

  async function callApi(url, btn, label) {
    if (btn) btn.disabled = true;
    try {
      const res = await fetch(apiUrl(url), { method: "POST" });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) {
        notify(`${label} failed (${res.status})`, "warn");
        return;
      }
      if (data.snapshot) { applySnapshot(data.snapshot); pulse(); }
      if (data.message) notify(data.message, "ok");
      else notify(`${label} queued.`, "ok");
    } catch (err) {
      notify(`${label} error: ${err.message}`, "warn");
    } finally {
      if (btn) btn.disabled = false;
    }
  }

  function showBackendButtons() {
    const nextBtn = $("nextBallBtn"), burstBtn = $("burstBtn"), replayBtn = $("replayBtn");
    nextBtn.hidden = false; burstBtn.hidden = false; replayBtn.hidden = false;

    nextBtn.onclick = () => callApi("/api/demo/next-ball", nextBtn, "Next ball");
    burstBtn.onclick = () => callApi("/api/demo/burst?count=8", burstBtn, "Burst 8");
    replayBtn.onclick = () => latestBatchId && callApi(`/api/demo/replay/${encodeURIComponent(latestBatchId)}`, replayBtn, `Replay ${latestBatchId}`);

    $("ingestNowBtn").onclick = () => callApi("/api/demo/ingest", $("ingestNowBtn"), "Ingest cycle");
    $("pipeBurstBtn").onclick = () => callApi("/api/demo/burst?count=8", $("pipeBurstBtn"), "Burst 8");
    $("poisonBtn").onclick = () => callApi("/api/demo/poison", $("poisonBtn"), "Poison batch");

    document.querySelectorAll(".scale-btn").forEach(btn => {
      btn.onclick = () => callApi(`/api/demo/workers/scale?count=${btn.dataset.scale}`, btn, `Scale workers=${btn.dataset.scale}`);
    });

    $("batchesTable").onclick = e => {
      const btn = e.target.closest?.("[data-replay]");
      if (!btn) return;
      const bid = btn.dataset.replay;
      callApi(`/api/demo/replay/${encodeURIComponent(bid)}`, btn, `Replay ${bid}`);
    };
  }

  let retry = 1000;
  function connect(wsUrl) {
    let ws;
    try {
      ws = new WebSocket(wsUrl);
    } catch (err) {
      console.error("WebSocket connection could not start:", err);
      if (!pollingTimer) setConn("down", "WebSocket unavailable · Retrying");
      startPollingFallback("HTTP fallback");
      setTimeout(() => connect(wsUrl), retry);
      retry = Math.min(retry * 2, 30000);
      return;
    }
    let pingTimer = null;
    ws.onopen = () => {
      retry = 1000;
      stopPollingFallback();
      if (runtimeInfo?.runtime_mode === "local") setConn("demo", "Local fallback · Simulated WS");
      else setConn("live", "Connected · WS");
      pingTimer = setInterval(() => {
        if (ws.readyState === WebSocket.OPEN) ws.send("ping");
      }, 25000);
    };
    ws.onmessage = e => { try { handle(JSON.parse(e.data)); } catch (err) { console.error("Bad message", err); } };
    ws.onclose = () => {
      if (pingTimer) clearInterval(pingTimer);
      if (!pollingTimer) setConn("down", `Disconnected · retrying WS in ${retry / 1000}s`);
      startPollingFallback("HTTP fallback");
      setTimeout(() => connect(wsUrl), retry);
      retry = Math.min(retry * 2, 30000);
    };
    ws.onerror = () => ws.close();
  }

  async function fetchSnapshotOnce() {
    const res = await fetch(apiUrl("/api/snapshot"));
    if (!res.ok) throw new Error("Snapshot fetch failed");
    const snap = await res.json();
    applySnapshot(snap);
  }

  async function pollSnapshot() {
    try {
      await fetchSnapshotOnce();
      if (pollingTimer) setConn("polling", `Connected · ${pollingLabel}`);
    } catch (err) {
      console.error("Snapshot polling failed:", err);
      if (pollingTimer) setConn("down", "Backend unavailable · Retrying");
    }
  }

  function startPollingFallback(label) {
    pollingLabel = label;
    if (pollingTimer) return;
    setConn("polling", `Connecting · ${label}`);
    pollSnapshot();
    pollingTimer = setInterval(
      () => document.visibilityState === "visible" && pollSnapshot(),
      20000
    );
  }

  function stopPollingFallback() {
    if (!pollingTimer) return;
    clearInterval(pollingTimer);
    pollingTimer = null;
  }

  function startStaticDemo(backendUnavailable = false) {
    setConn(backendUnavailable ? "down" : "demo", backendUnavailable ? "Backend unavailable · Demo replay" : "Demo replay");
    $("demoNote").hidden = false;
    $("demoNote").textContent = backendUnavailable
      ? "Backend unavailable. Showing a clearly labelled offline demo; start the backend to load persisted scores."
      : "Demo replay with made-up scores and results. It runs much faster than the 5-minute ingest cycle.";
    $("scaleNote").textContent = "Offline demo mode — start Docker Compose or local_preview.py for live pipeline controls.";
    const demo = window.startDemo(handle), btn = $("pause");
    btn.hidden = false;
    btn.onclick = () => (btn.textContent = demo.toggle() ? "Resume demo" : "Pause demo");
  }

  /* ---------- pipeline explainer ---------- */
  const stages = [
    ["Sources", "Two cricket APIs and a CSV inbox. CricketData uses the configured daily request cap."],
    ["Ingestor", "A cron job runs every 5 minutes and stages provider data with echoed credentials removed."],
    ["Staging", "Raw files are kept and tracked in the batches table, so any batch can be replayed."],
    ["RabbitMQ", "One message per batch. A batch that fails 3 times moves to the dead-letter queue."],
    ["4 workers", "Validate, clean and remove duplicates. They acknowledge only after the write succeeds."],
    ["Supabase", "A unique key on match, innings and ball count means a repeat adds no row."],
    ["Redis", "Workers publish an event after each batch."],
    ["FastAPI", "Pushes events over WebSocket; the page falls back to HTTP snapshot polling if needed."]
  ];
  $("pipeline").innerHTML = stages.map(([n], i) => `<li style="--i:${i}"><button type="button" data-i="${i}">${n}</button></li>`).join("");
  for (const ev of ["pointerover", "focusin", "click"])
    $("pipeline").addEventListener(ev, e => { const i = e.target.dataset.i; if (i) $("stageText").textContent = stages[i][1]; });

  /* ---------- start ---------- */
  $("search").oninput = renderResults;
  renderResults();
  renderObsLinks();
  new ResizeObserver(() => matches.size && !$("view-scorecard").hidden && renderChart()).observe($("chart"));
  setInterval(() => matches.size && render(), 30000);  // local clock for stall alerts; no network calls

  function applyRuntimeNotice(info) {
    const note = $("demoNote");
    if (!info) return;
    if (info.runtime_mode === "serverless") {
      note.textContent = "Serverless fallback mode (Vercel): HTTP polling every 20s, inline batch processing, and ephemeral /tmp staging — not RabbitMQ workers, Redis, or WebSockets. Configure BACKEND_API_URL to connect to the distributed Docker Compose backend.";
      note.hidden = false;
    } else if (info.runtime_mode === "local") {
      const dbNote = info.database_backend === "sqlite" ? " SQLite fallback active (not PostgreSQL)." : " Connected to PostgreSQL.";
      note.textContent = "Local fallback mode: in-process simulated queue and async tasks (not RabbitMQ/Redis)." + dbNote;
      note.hidden = false;
    } else if (info.database_backend === "sqlite") {
      note.textContent = "Warning: SQLite fallback is active instead of PostgreSQL.";
      note.hidden = false;
    } else {
      note.hidden = true;
    }
  }

  async function boot() {
    if (cfg.wsUrl && cfg.wsUrl !== "auto") {
      apiBase = normalizeBackendUrl(cfg.backendUrl);
      renderObsLinks();
      showBackendButtons();
      connect(cfg.wsUrl);
      return;
    }
    try {
      const presetRaw = String(cfg.backendUrl || "").trim();
      const preset = normalizeBackendUrl(cfg.backendUrl);
      if (presetRaw && !preset) throw new Error("Configured backend URL is invalid");
      if (preset) {
        apiBase = preset;
        const remoteRes = await fetch(apiUrl("/api/config"));
        if (!remoteRes.ok) throw new Error("Configured backend unreachable");
        runtimeInfo = await remoteRes.json();
      } else {
        const res = await fetch("/api/config");
        if (!res.ok) throw new Error("No backend");
        runtimeInfo = await res.json();
        const backendRaw = String(runtimeInfo.backend_url || "").trim();
        const envBackend = normalizeBackendUrl(runtimeInfo.backend_url);
        if (backendRaw && !envBackend) throw new Error("Configured backend URL is invalid");
        if (envBackend && envBackend !== location.origin) {
          apiBase = envBackend;
          const remoteRes = await fetch(apiUrl("/api/config"));
          if (!remoteRes.ok) throw new Error("Configured backend is unreachable");
          runtimeInfo = await remoteRes.json();
        }
      }
      renderObsLinks();
      applyRuntimeNotice(runtimeInfo);
      showBackendButtons();
      if (runtimeInfo.supports_websocket) {
        const target = apiBase ? new URL(apiBase) : location;
        const proto = target.protocol === "https:" ? "wss:" : "ws:";
        const basePath = apiBase ? target.pathname.replace(/\/+$/, "") : "";
        connect(`${proto}//${target.host}${basePath}/ws/scores`);
      } else {
        startPollingFallback("Serverless polling");
      }
    } catch (err) {
      console.error("Backend startup failed:", err);
      startStaticDemo(true);
    }
  }

  boot();
})();
