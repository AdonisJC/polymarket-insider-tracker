"use strict";

/* ──────────────────────────────────────────────
   Polymarket Market Maker Dashboard
   Front-end logic — consumes /api/* from dashboard_api.py
   ────────────────────────────────────────────── */

const REFRESH_INTERVAL = 10000; // 10s auto-refresh
let currentPage = "overview";
let refreshTimer = null;

/* ── Helpers ──────────────────────────────── */

function $(id) { return document.getElementById(id); }
function fmt(v, dp) {
  if (v === null || v === undefined || v === "--") return "--";
  const n = Number(v);
  if (isNaN(n)) return String(v);
  return dp !== undefined ? n.toFixed(dp) : n.toLocaleString();
}
function fmtUSD(v) {
  if (v === null || v === undefined) return "--";
  const n = Number(v);
  if (isNaN(n)) return "--";
  return "$" + n.toFixed(2);
}
function fmtTime(s) {
  if (!s) return "--";
  return s.replace("T", " ").replace(/\.\d+Z$/, "Z").replace(/\+00:00$/, " UTC");
}
function showPage(name) {
  document.querySelectorAll(".page").forEach(p => p.classList.add("hidden"));
  const target = $("page-" + name);
  if (target) target.classList.remove("hidden");
  document.querySelectorAll(".nav-item").forEach(a => a.classList.remove("active"));
  const nav = document.querySelector(`.nav-item[data-page="${name}"]`);
  if (nav) nav.classList.add("active");
  currentPage = name;
}
function setRow(tbody, cells) {
  const tr = document.createElement("tr");
  cells.forEach(c => {
    const td = document.createElement("td");
    td.textContent = c === null || c === undefined ? "--" : String(c);
    tr.appendChild(td);
  });
  tbody.appendChild(tr);
}
function clearTable(tbody, emptyEl) {
  tbody.innerHTML = "";
  if (emptyEl) emptyEl.style.display = "none";
}
function statusColor(status) {
  if (status === "OK" || status === "active" || status === "running") return "var(--success)";
  if (status === "BREAK" || status === "failed" || status === "CRITICAL") return "var(--danger)";
  if (status === "inactive" || status === "dead" || status === "OPEN") return "var(--warning)";
  return "var(--text-secondary)";
}

/* ── Navigation ───────────────────────────── */

document.querySelectorAll(".nav-item").forEach(a => {
  a.addEventListener("click", e => {
    e.preventDefault();
    showPage(a.dataset.page);
  });
});

$("refresh-btn").addEventListener("click", () => fetchAll());

/* ── Data Fetch ───────────────────────────── */

async function fetchJSON(url) {
  const resp = await fetch(url);
  if (!resp.ok) throw new Error(`${url}: ${resp.status}`);
  return resp.json();
}

async function fetchAll() {
  try {
    const data = await fetchJSON("/api/all");
    renderOverview(data.overview, data.audit, data.watermarks);
    renderMaker(data.maker);
    renderAccount(data.account);
    renderPositions(data.positions);
    renderLedger(data.ledger);
    renderSignals(data.signals);
    renderServices(data.services);
    $("last-updated").textContent = "更新于 " + new Date().toLocaleTimeString();
    $("mode-badge").textContent = (data.overview?.mode || "?").toUpperCase();
    $("mode-badge").style.color = data.overview?.mode === "live" ? "var(--danger)" : "var(--success)";
  } catch (err) {
    console.error("fetch error:", err);
    $("last-updated").textContent = "刷新失败: " + err.message;
  }
}

/* ── Render: Overview ─────────────────────── */

function renderOverview(ov, audit, watermarks) {
  if (!ov) return;
  $("ov-mode").textContent = (ov.mode || "?").toUpperCase();
  $("ov-mode").style.color = ov.mode === "live" ? "var(--danger)" : "var(--success)";
  $("ov-equity").textContent = fmtUSD(ov.equity);
  $("ov-cash").textContent = fmtUSD(ov.cash);
  $("ov-positions-value").textContent = fmtUSD(ov.positions_value);
  $("ov-active-tokens").textContent = fmt(ov.active_tokens);
  $("ov-resting-orders").textContent = ov.maker_state?.resting_count ?? "--";
  $("ov-position-count").textContent = fmt(ov.total_positions);
  $("ov-open-breaks").textContent = fmt(ov.open_breaks);
  $("ov-open-breaks").style.color = ov.open_breaks > 0 ? "var(--danger)" : "var(--success)";
  $("ov-ledger-batches").textContent = fmt(ov.ledger_batches);
  $("ov-signal-total").textContent = fmt(ov.signal_total);

  // Audit
  const auditEl = $("ov-audit");
  auditEl.innerHTML = "";
  if (audit && audit.checks) {
    audit.checks.forEach(c => {
      const item = document.createElement("div");
      item.className = "status-item";
      item.innerHTML = `<span class="status-dot" style="background:${c.passed ? "var(--success)" : "var(--danger)"}"></span>
        <span>${c.name}: ${c.value ?? "?"} / ${c.requirement ?? "?"}</span>`;
      auditEl.appendChild(item);
    });
    const passItem = document.createElement("div");
    passItem.className = "status-item";
    passItem.innerHTML = `<span class="status-dot" style="background:${audit.passed ? "var(--success)" : "var(--danger)"}"></span>
      <span>总体审计: ${audit.passed ? "通过" : "未通过"}</span>`;
    auditEl.appendChild(passItem);
  } else {
    auditEl.innerHTML = '<div class="status-item"><span class="status-dot" style="background:var(--text-muted)"></span><span>无审计数据</span></div>';
  }

  // Watermarks
  const wmEl = $("ov-watermarks");
  wmEl.innerHTML = "";
  if (watermarks && watermarks.watermarks) {
    watermarks.watermarks.forEach(w => {
      if (!w.stream || w.stream.includes(":")) return; // skip shard-level
      const item = document.createElement("div");
      item.className = "status-item";
      const fresh = w.complete ? "var(--success)" : "var(--warning)";
      item.innerHTML = `<span class="status-dot" style="background:${fresh}"></span>
        <span>${w.source}/${w.stream}: ${w.observed_count ?? 0} 条, ${w.complete ? "完整" : "不完整"}</span>`;
      wmEl.appendChild(item);
    });
    if (wmEl.children.length === 0) {
      wmEl.innerHTML = '<div class="status-item"><span class="status-dot" style="background:var(--text-muted)"></span><span>无水位数据</span></div>';
    }
  } else {
    wmEl.innerHTML = '<div class="status-item"><span class="status-dot" style="background:var(--text-muted)"></span><span>无水位数据</span></div>';
  }
}

/* ── Render: Maker ────────────────────────── */

function renderMaker(mk) {
  if (!mk) return;
  const running = mk.running ?? false;
  $("mk-running").textContent = running ? "运行中" : "未运行";
  $("mk-running").style.color = running ? "var(--success)" : "var(--text-muted)";
  $("mk-last-cycle").textContent = fmtTime(mk.last_cycle || mk.timestamp);
  $("mk-evaluated").textContent = fmt(mk.tokens_evaluated);
  $("mk-resting").textContent = fmt(mk.resting_count);
  $("mk-inventory").textContent = fmtUSD(mk.inventory_total_usdc);
  $("mk-submitted").textContent = fmt(mk.orders_submitted);
  $("mk-canceled").textContent = fmt(mk.orders_canceled);
  $("mk-errors").textContent = fmt(mk.errors);

  const tbody = $("mk-details-tbody");
  const empty = $("mk-details-empty");
  clearTable(tbody, empty);
  if (mk.details && mk.details.length > 0) {
    mk.details.forEach(d => {
      setRow(tbody, [
        d.token_id || "--",
        d.bid_price?.toFixed(3) || "--",
        d.ask_price?.toFixed(3) || "--",
        d.bid_size?.toFixed(2) || "--",
        d.ask_size?.toFixed(2) || "--",
        d.spread?.toFixed(3) || "--",
        d.inventory_shares?.toFixed(2) || "0",
        d.sigma?.toFixed(4) || "--",
        d.reason || "--",
      ]);
    });
  } else {
    empty.style.display = "block";
  }
}

/* ── Render: Account ──────────────────────── */

function renderAccount(ac) {
  if (!ac) return;
  const snaps = ac.snapshots || [];
  const breaks = ac.breaks || [];
  const obs = ac.observations || [];
  const truth = ac.account_truth;

  // Latest observation
  const latest = obs.length > 0 ? obs[0] : null;
  if (latest) {
    $("ac-external-equity").textContent = fmtUSD(latest.external_equity_usdc);
    $("ac-internal-equity").textContent = fmtUSD(latest.internal_equity_usdc);
    $("ac-difference").textContent = fmtUSD(latest.equity_difference_usdc);
    $("ac-status").textContent = latest.status || "--";
    $("ac-status").style.color = statusColor(latest.status);
  } else if (truth) {
    $("ac-external-equity").textContent = fmtUSD(truth.equity);
    $("ac-status").textContent = "从 account-truth";
  } else {
    $("ac-external-equity").textContent = "--";
    $("ac-internal-equity").textContent = "--";
    $("ac-difference").textContent = "--";
    $("ac-status").textContent = "无数据";
  }

  // Snapshots
  const snapBody = $("ac-snapshots-tbody");
  clearTable(snapBody);
  snaps.forEach(s => {
    setRow(snapBody, [
      fmtTime(s.observed_at),
      fmtUSD(s.cash_usdc),
      fmtUSD(s.positions_value_usdc),
      fmtUSD(s.equity_usdc),
    ]);
  });

  // Breaks
  const breakBody = $("ac-breaks-tbody");
  const breakEmpty = $("ac-breaks-empty");
  clearTable(breakBody, breakEmpty);
  if (breaks.length > 0) {
    breaks.forEach(b => {
      const tr = document.createElement("tr");
      const cells = [
        b.break_id?.substring(0, 30) + "..." || "--",
        b.severity || "--",
        fmtUSD(b.difference_usdc),
        b.status || "--",
        fmtTime(b.detected_at),
      ];
      cells.forEach(c => {
        const td = document.createElement("td");
        td.textContent = c;
        if (c === b.status) td.style.color = statusColor(b.status);
        tr.appendChild(td);
      });
      breakBody.appendChild(tr);
    });
  } else {
    breakEmpty.style.display = "block";
  }
}

/* ── Render: Positions ────────────────────── */

function renderPositions(pos) {
  if (!pos) return;
  const positions = pos.positions || [];
  $("pos-count").textContent = `共 ${positions.length} 条`;
  const tbody = $("pos-tbody");
  const empty = $("pos-empty");
  clearTable(tbody, empty);
  if (positions.length > 0) {
    positions.forEach(p => {
      const tr = document.createElement("tr");
      const cells = [
        p.status || "--",
        p.strategy_version || "--",
        p.mode || "--",
        p.token_id?.substring(0, 16) + "..." || "--",
        fmtTime(p.opened_at),
        fmtTime(p.closed_at),
        fmt(p.shares),
        fmtUSD(p.cost_basis_usdc),
        fmtUSD(p.realized_pnl_usdc),
      ];
      cells.forEach(c => {
        const td = document.createElement("td");
        td.textContent = c;
        if (c === p.status) td.style.color = statusColor(p.status);
        tr.appendChild(td);
      });
      tbody.appendChild(tr);
    });
  } else {
    empty.style.display = "block";
  }
}

/* ── Render: Ledger ───────────────────────── */

function renderLedger(ld) {
  if (!ld) return;
  $("ld-sealed").textContent = fmt(ld.sealed_batches);
  const lines = ld.lines || [];
  const tbody = $("ld-lines-tbody");
  const empty = $("ld-lines-empty");
  clearTable(tbody, empty);
  if (lines.length > 0) {
    $("ld-latest").textContent = fmtTime(lines[0] ? ld.batches?.find(b => b.batch_id === lines[0].batch_id)?.created_at : "--");
    lines.forEach(l => {
      setRow(tbody, [
        l.batch_id?.substring(0, 20) + "..." || "--",
        l.account || "--",
        l.asset?.substring(0, 16) || "--",
        l.debit ? "$" + Number(l.debit).toFixed(2) : "",
        l.credit ? "$" + Number(l.credit).toFixed(2) : "",
        fmtUSD(l.valuation_usdc),
        l.memo || "--",
      ]);
    });
  } else {
    empty.style.display = "block";
  }
}

/* ── Render: Signals ──────────────────────── */

function renderSignals(sg) {
  if (!sg) return;
  const summary = sg.summary || {};
  const decisions = sg.decisions || [];
  $("sg-total").textContent = fmt(sg.summary ? Object.values(summary).reduce((a, b) => a + b, 0) : 0);
  $("sg-abstain").textContent = fmt(summary.ABSTAIN || 0);
  $("sg-trade").textContent = fmt(summary.TRADE || 0);

  const tbody = $("sg-tbody");
  const empty = $("sg-empty");
  clearTable(tbody, empty);
  if (decisions.length > 0) {
    decisions.forEach(d => {
      const tr = document.createElement("tr");
      const cells = [
        fmtTime(d.as_of),
        d.decision || "--",
        d.edge !== undefined ? Number(d.edge).toFixed(4) : "--",
        d.edge_lcb !== undefined ? Number(d.edge_lcb).toFixed(4) : "--",
        d.probability !== undefined ? Number(d.probability).toFixed(3) : "--",
        d.executable_price !== undefined ? Number(d.executable_price).toFixed(3) : "--",
        d.reason || "--",
      ];
      cells.forEach(c => {
        const td = document.createElement("td");
        td.textContent = c;
        if (c === d.decision) td.style.color = d.decision === "TRADE" ? "var(--success)" : "var(--text-secondary)";
        tr.appendChild(td);
      });
      tbody.appendChild(tr);
    });
  } else {
    empty.style.display = "block";
  }
}

/* ── Render: Services ─────────────────────── */

function renderServices(sv) {
  if (!sv) return;
  const services = sv.services || {};
  const tbody = $("sv-tbody");
  clearTable(tbody);
  const sorted = Object.entries(services).sort((a, b) => a[0].localeCompare(b[0]));
  sorted.forEach(([name, info]) => {
    const tr = document.createElement("tr");
    const cells = [name, info.load, info.active, info.sub];
    cells.forEach(c => {
      const td = document.createElement("td");
      td.textContent = c;
      if (c === info.active) td.style.color = statusColor(info.active);
      tr.appendChild(td);
    });
    tbody.appendChild(tr);
  });
}

/* ── Auto-refresh ─────────────────────────── */

function startRefresh() {
  if (refreshTimer) clearInterval(refreshTimer);
  refreshTimer = setInterval(fetchAll, REFRESH_INTERVAL);
}

/* ── Init ─────────────────────────────────── */

showPage("overview");
fetchAll();
startRefresh();