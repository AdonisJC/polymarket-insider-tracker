"use strict";

const REFRESH_MS = 10_000;
const PAGE_TITLES = {
  cockpit: "前向准入控制台",
  evidence: "成交证据与事件样本",
  risk: "条件风险与活跃订单",
  system: "系统健康与正式账户",
};
let currentPage = "cockpit";
let refreshTimer = null;

const $ = id => document.getElementById(id);
const finite = value => Number.isFinite(Number(value));
const number = (value, digits = 0) => finite(value)
  ? Number(value).toLocaleString("zh-CN", {minimumFractionDigits: digits, maximumFractionDigits: digits})
  : "—";
const usd = value => finite(value) ? `${Number(value) >= 0 ? "" : "−"}$${Math.abs(Number(value)).toFixed(2)}` : "—";
const pct = value => finite(value) ? `${(Number(value) * 100).toFixed(1)}%` : "—";
const short = (value, left = 7, right = 5) => {
  const text = String(value || "");
  return text.length > left + right + 2 ? `${text.slice(0, left)}…${text.slice(-right)}` : text || "—";
};
const timeText = value => {
  if (!value) return "—";
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? String(value) : date.toLocaleString("zh-CN", {hour12: false});
};
const remainingSize = row => Math.max(0, Number(row.size || 0) - Number(row.filled_size || 0));

function setText(id, value) {
  const node = $(id);
  if (node) node.textContent = value === null || value === undefined ? "—" : String(value);
}

function setTone(id, value, {warningAtZero = false} = {}) {
  const node = $(id);
  if (!node) return;
  node.classList.remove("positive", "negative", "warning");
  if (!finite(value)) return;
  const numeric = Number(value);
  if (numeric > 0) node.classList.add("positive");
  else if (numeric < 0) node.classList.add("negative");
  else if (warningAtZero) node.classList.add("warning");
}

function statusBadge(node, value) {
  const text = String(value || "unknown");
  node.textContent = text.toUpperCase();
  node.className = "badge " + (
    text === "shadow" || text === "passed" ? "good" :
    text.startsWith("degraded") || text === "economic_abstain" ? "warn" :
    text === "blocked" || text.includes("fail") ? "bad" : "neutral"
  );
}

function showPage(page) {
  if (!PAGE_TITLES[page]) page = "cockpit";
  currentPage = page;
  document.querySelectorAll(".page").forEach(node => node.classList.toggle("hidden", node.id !== `page-${page}`));
  document.querySelectorAll(".nav-item").forEach(node => node.classList.toggle("active", node.dataset.page === page));
  setText("page-title", PAGE_TITLES[page]);
  history.replaceState(null, "", `#${page}`);
}

document.querySelectorAll(".nav-item").forEach(node => {
  node.addEventListener("click", () => showPage(node.dataset.page));
});
$("refresh-btn").addEventListener("click", () => refresh(true));

async function fetchJSON(path) {
  const response = await fetch(path, {cache: "no-store"});
  if (!response.ok) throw new Error(`${path} 返回 ${response.status}`);
  return response.json();
}

async function refresh(manual = false) {
  const button = $("refresh-btn");
  button.classList.add("loading");
  try {
    const [maker, services, watermarks, account] = await Promise.all([
      fetchJSON("/api/maker-v5"),
      fetchJSON("/api/services"),
      fetchJSON("/api/watermarks"),
      fetchJSON("/api/account"),
    ]);
    if (!maker.available) throw new Error(maker.reason || "Maker v5 数据暂不可用");
    $("error-banner").classList.add("hidden");
    renderMaker(maker);
    renderSystem(maker, services, watermarks, account);
    setText("last-updated", `${manual ? "手动" : "自动"}更新 ${new Date().toLocaleTimeString("zh-CN", {hour12: false})}`);
  } catch (error) {
    const banner = $("error-banner");
    banner.textContent = `只读监控获取失败：${error.message}`;
    banner.classList.remove("hidden");
    setText("last-updated", "更新失败");
  } finally {
    button.classList.remove("loading");
  }
}

function renderMaker(data) {
  const identity = data.identity || {};
  const worker = data.worker || {};
  const metrics = data.metrics || {};
  const admission = data.admission || {};
  const orders = data.orders || {};
  const fills = data.fills || {};
  const risk = data.risk || {};
  const markouts = data.markouts || {};
  const episodes = data.episodes || {};
  const health = data.health || {};

  setText("side-mode", String(identity.mode || "—").toUpperCase());
  setText("side-strategy", identity.strategy_version || "—");
  setText("side-evidence", identity.evidence_version || "—");
  setText("worker-status", worker.running ? "Maker 正常运行" : "Maker 未运行");
  setText("worker-cycle", `周期 ${timeText(worker.last_cycle)}`);
  $("worker-dot").className = `status-dot ${worker.running && worker.errors === 0 ? (String(worker.gate_status).startsWith("degraded") ? "warn" : "ok") : "bad"}`;
  statusBadge($("gate-badge"), worker.gate_status);
  setText("query-ms", `${number(data.query_ms, 1)} ms`);

  const passed = Boolean(admission.passed);
  setText("admission-headline", passed ? "正式准入已通过，等待人工 tiny-live 审批" : "证据积累中，Live 继续保持封闭");
  setText("admission-time", timeText(admission.official_created_at));
  const coreGates = (admission.gates || []).filter(gate => ["evidence_days", "fills", "closed_events"].includes(gate.key));
  const coreProgress = coreGates.length ? coreGates.reduce((sum, gate) => sum + Number(gate.progress || 0), 0) / coreGates.length : 0;
  $("admission-ring").style.setProperty("--progress", Math.round(coreProgress * 100));
  setText("admission-core-progress", `${Math.round(coreProgress * 100)}%`);
  renderCoreProgress(coreGates);

  setText("metric-total-pnl", usd(metrics.total_pnl_usdc));
  setTone("metric-total-pnl", metrics.total_pnl_usdc, {warningAtZero: true});
  setText("metric-realized", usd(metrics.realized_pnl_usdc));
  setTone("metric-realized", metrics.realized_pnl_usdc);
  setText("metric-unrealized", usd(metrics.unrealized_pnl_usdc));
  setTone("metric-unrealized", metrics.unrealized_pnl_usdc);
  setText("metric-reserved", usd(metrics.cash_reserved_usdc));
  setText("metric-orders", number(orders.active_count));
  setText("metric-order-sides", `BUY ${number(orders.side_counts?.BUY || 0)} · SELL ${number(orders.side_counts?.SELL || 0)}`);
  setText("metric-inventory", usd(metrics.inventory_value_usdc));

  renderFunnel(data.funnel || {});
  renderReasons(admission.reasons || []);
  renderGates(admission.gates || []);

  setText("ev-fill-count", number(fills.fill_count));
  setText("ev-fill-sides", `BUY ${number(fills.buy_count)} · SELL ${number(fills.sell_count)}`);
  setText("ev-coverage", pct(markouts.coverage_60s));
  setText("ev-complete", pct(markouts.complete_60s));
  setText("ev-censored", pct(markouts.censored_60s));
  setTone("ev-censored", Number(markouts.censored_60s) > .01 ? -1 : 1);
  renderMarkouts(markouts.horizons || []);
  setText("episode-total", number(episodes.total_count));
  setText("episode-closed", number(episodes.closed_count));
  setText("episode-pnl", usd(episodes.closed_realized_pnl_usdc));
  setTone("episode-pnl", episodes.closed_realized_pnl_usdc);
  renderFills(fills.recent || []);
  renderEpisodes(episodes.recent || []);

  renderRisk(risk);
  renderConditions(risk.conditions || []);
  renderOrders(orders.active || []);
  renderHealth(health);
}

function renderCoreProgress(gates) {
  const grid = $("core-progress-grid");
  grid.replaceChildren();
  gates.forEach(gate => {
    const card = document.createElement("article");
    card.className = "progress-card";
    const top = document.createElement("div"); top.className = "progress-card-top";
    const label = document.createElement("span"); label.textContent = gate.label;
    const value = document.createElement("strong"); value.textContent = `${formatGateValue(gate)} / ${formatTarget(gate)}`;
    top.append(label, value);
    const track = document.createElement("div"); track.className = "progress-track";
    const bar = document.createElement("i"); bar.style.width = `${Math.round(Number(gate.progress || 0) * 100)}%`; track.append(bar);
    const note = document.createElement("small"); note.textContent = gate.passed ? "已达到门槛" : `完成 ${Math.round(Number(gate.progress || 0) * 100)}%`;
    card.append(top, track, note); grid.append(card);
  });
}

function renderFunnel(funnel) {
  const stages = [
    ["评估 Token", funnel.evaluated_tokens],
    ["计划 Token", funnel.planned_tokens],
    ["活跃 Token", funnel.active_tokens],
    ["有效 Fill", funnel.fills],
    ["关闭 Event", funnel.closed_events],
  ];
  const root = $("funnel"); root.replaceChildren();
  stages.forEach(([label, value]) => {
    const node = document.createElement("div"); node.className = "funnel-step";
    const strong = document.createElement("strong"); strong.textContent = number(value);
    const span = document.createElement("span"); span.textContent = label;
    node.append(strong, span); root.append(node);
  });
}

function translateReason(reason) {
  const text = String(reason || "");
  const rules = [
    [/shadow days/i, "影子证据运行时间不足"],
    [/fills .* </i, "有效成交数量不足"],
    [/healthy actual-fill 60s markout/i, "60秒健康 Markout 比例不足"],
    [/actual-fill 60s censored/i, "60秒 Markout 删失率超限"],
    [/closed independent events/i, "独立关闭事件数量不足"],
    [/event-level block-bootstrap/i, "事件级收益置信下界尚未为正"],
    [/removing the largest winner/i, "删除最大赢家后收益尚未为正"],
    [/complete evidence exposure days/i, "完整证据暴露时间不足"],
    [/net mark-to-market PnL/i, "净 MTM PnL 尚未为正"],
    [/daily PnL/i, "日收益单边95%下界尚未为正"],
  ];
  const matched = rules.find(([pattern]) => pattern.test(text));
  return matched ? `${matched[1]} · ${text}` : text;
}

function renderReasons(reasons) {
  const list = $("admission-reasons"); list.replaceChildren();
  if (!reasons.length) {
    const item = document.createElement("li"); item.textContent = "当前正式快照没有阻断原因"; list.append(item); return;
  }
  reasons.forEach(reason => { const item = document.createElement("li"); item.textContent = translateReason(reason); list.append(item); });
}

function formatGateValue(gate) {
  if (gate.value === null || gate.value === undefined) return "无样本";
  if (["markout_coverage", "markout_complete", "markout_censored", "gap_censored"].includes(gate.key)) return pct(gate.value);
  if (["evidence_days"].includes(gate.key)) return number(gate.value, 2);
  if (["pnl", "daily_lcb", "event_lcb", "leave_best_out", "drawdown"].includes(gate.key)) return usd(gate.value);
  return number(gate.value);
}

function formatTarget(gate) {
  if (["markout_coverage", "markout_complete", "markout_censored", "gap_censored"].includes(gate.key)) return `${gate.operator} ${pct(gate.target)}`;
  if (["pnl", "daily_lcb", "event_lcb", "leave_best_out", "drawdown"].includes(gate.key)) return `${gate.operator} ${usd(gate.target)}`;
  return `${gate.operator} ${number(gate.target)}`;
}

function renderGates(gates) {
  const grid = $("gate-grid"); grid.replaceChildren();
  const passed = gates.filter(gate => gate.passed).length;
  setText("gate-summary", `${passed} / ${gates.length} 已通过`);
  gates.forEach(gate => {
    const item = document.createElement("div"); item.className = `gate-item ${gate.passed ? "pass" : "fail"}`;
    const icon = document.createElement("span"); icon.className = "gate-icon"; icon.textContent = gate.passed ? "✓" : "!";
    const copy = document.createElement("div"); copy.className = "gate-copy";
    const title = document.createElement("strong"); title.textContent = gate.label;
    const value = document.createElement("span"); value.textContent = `${formatGateValue(gate)} · 目标 ${formatTarget(gate)}`;
    copy.append(title, value); item.append(icon, copy); grid.append(item);
  });
}

function renderRows(bodyId, rows, mapper, emptyText = "暂无数据") {
  const body = $(bodyId); body.replaceChildren();
  if (!rows.length) {
    const tr = document.createElement("tr"); const td = document.createElement("td");
    td.className = "empty-cell"; td.colSpan = 12; td.textContent = emptyText; tr.append(td); body.append(tr); return;
  }
  rows.forEach(row => {
    const tr = document.createElement("tr");
    mapper(row).forEach(value => {
      const td = document.createElement("td");
      if (value && typeof value === "object" && "text" in value) {
        td.textContent = value.text; if (value.className) td.className = value.className; if (value.title) td.title = value.title;
      } else td.textContent = value === null || value === undefined ? "—" : String(value);
      tr.append(td);
    });
    body.append(tr);
  });
}

function renderMarkouts(rows) {
  renderRows("markout-body", rows, row => [
    `${number(row.horizon_seconds)}s`, number(row.projected_count), number(row.complete_count), number(row.censored_count),
    pct(row.complete_ratio), finite(row.mean_signed_markout) ? `${(Number(row.mean_signed_markout) * 100).toFixed(3)}¢` : "—",
  ]);
}

function renderFills(rows) {
  renderRows("fill-body", rows, row => [
    timeText(row.occurred_at),
    {text: row.question || short(row.market_id), title: row.question || row.market_id},
    row.outcome_label || short(row.token_id),
    {text: row.side, className: row.side === "BUY" ? "side-buy" : "side-sell"},
    number(row.price, 3), number(row.size, 2), usd(row.fee_usdc),
  ]);
}

function renderEpisodes(rows) {
  renderRows("episode-body", rows, row => [
    timeText(row.first_at),
    {text: row.question || short(row.event_id), title: row.question || row.event_id},
    number(row.fill_count), number(row.market_count), number(row.open_shares, 2),
    {text: usd(row.realized_pnl_usdc), className: Number(row.realized_pnl_usdc) >= 0 ? "positive" : "negative"},
    {text: row.closed ? "CLOSED" : "OPEN", className: row.closed ? "positive" : "warning"},
  ]);
}

function renderRisk(risk) {
  const portfolio = Number(risk.portfolio_worst_case_loss_usdc || 0);
  const portfolioLimit = Number(risk.portfolio_limit_usdc || 0);
  const gross = Number(risk.cash_reserved_usdc || 0) + Number(risk.inventory_value_usdc || 0);
  const grossLimit = Number(risk.gross_limit_usdc || 0);
  setText("risk-portfolio", usd(portfolio));
  setText("risk-portfolio-limit", `上限 ${usd(portfolioLimit)} · 使用 ${pct(risk.portfolio_utilization)}`);
  $("portfolio-gauge").style.setProperty("--value", Math.min(100, Math.round(Number(risk.portfolio_utilization || 0) * 100)));
  setText("risk-gross", usd(gross));
  setText("risk-gross-limit", `上限 ${usd(grossLimit)} · 使用 ${pct(risk.gross_utilization)}`);
  $("gross-gauge").style.setProperty("--value", Math.min(100, Math.round(Number(risk.gross_utilization || 0) * 100)));
  setText("risk-inventory", usd(risk.inventory_value_usdc));
  setText("risk-reserved", usd(risk.cash_reserved_usdc));
}

function renderConditions(rows) {
  renderRows("condition-body", rows, row => [
    short(row.market_id), String(row.phase || "unknown").toUpperCase(), usd(row.risk_before_usdc), usd(row.risk_after_usdc),
    usd(row.limit_usdc), finite(row.complete_set_edge) ? number(row.complete_set_edge, 4) : "—",
    (row.purposes || []).join(", ") || "—", timeText(row.safe_cutoff),
  ]);
}

function renderOrders(rows) {
  setText("active-order-count", `${rows.length} 个订单`);
  renderRows("order-body", rows, row => [
    timeText(row.updated_at),
    {text: row.question || short(row.market_id), title: row.question || row.market_id},
    row.outcome_label || short(row.token_id),
    {text: row.side, className: row.side === "BUY" ? "side-buy" : "side-sell"},
    number(row.price, 3), number(remainingSize(row), 2), number(row.queue_ahead, 2),
    String(row.market_phase || "—").toUpperCase(), row.status,
  ]);
}

function renderHealth(health) {
  const reasons = Object.entries(health.reason_counts || {});
  const root = $("health-reasons"); root.replaceChildren();
  if (!reasons.length) root.textContent = "暂无降级原因";
  reasons.forEach(([reason, count]) => {
    const row = document.createElement("div"); row.className = "health-row";
    const label = document.createElement("span"); label.textContent = reason === "quote_ready" ? "报价计划已生成" : reason;
    const value = document.createElement("strong"); value.textContent = number(count);
    row.append(label, value); root.append(row);
  });
  const phaseRoot = $("phase-list"); phaseRoot.replaceChildren();
  Object.entries(health.phase_counts || {}).forEach(([phase, count]) => {
    const item = document.createElement("div"); item.className = "phase-item";
    const strong = document.createElement("strong"); strong.textContent = number(count);
    const span = document.createElement("span"); span.textContent = phase;
    item.append(strong, span); phaseRoot.append(item);
  });
  if (!phaseRoot.children.length) phaseRoot.textContent = "暂无阶段数据";
}

function renderSystem(maker, services, watermarks, account) {
  const control = maker.control || {};
  const decisionCounts = control.decision_counts || {};
  const commandCounts = control.command_counts || {};
  const decisionTotal = Object.values(decisionCounts).reduce((sum, value) => sum + Number(value || 0), 0);
  setText("control-unresolved", number(control.unresolved_command_count || 0));
  setTone("control-unresolved", Number(control.unresolved_command_count || 0) === 0 ? 1 : -1);
  setText("control-acked", number(commandCounts.ACKED || 0));
  setText("control-replacements", number(decisionCounts.cancel_then_replace || 0));
  setText("control-decisions", number(decisionTotal));
  const serviceRows = Object.entries(services.services || {}).filter(([name]) => [
    "polymarket-trading-core-maker.service",
    "polymarket-trading-core-clob.service",
    "polymarket-smart-money-dashboard.service",
    "polymarket-trading-core-account.service",
  ].includes(name));
  renderStatusList("service-list", serviceRows.map(([name, state]) => ({
    label: name.replace("polymarket-", ""), value: `${state.active}/${state.sub}`,
    ok: state.active === "active",
  })));
  const watermarkRows = (watermarks.watermarks || []).filter(row => row.stream && !String(row.stream).includes(":"));
  renderStatusList("watermark-list", watermarkRows.map(row => ({
    label: `${row.source}/${row.stream}`,
    value: `${number(row.observed_count)} · ${timeText(row.checked_at)}`,
    ok: Boolean(row.complete),
  })));
  const latest = (account.observations || [])[0];
  setText("account-external", latest ? usd(latest.external_equity_usdc) : "—");
  setText("account-internal", latest ? usd(latest.internal_equity_usdc) : "—");
  setText("account-diff", latest ? usd(latest.equity_difference_usdc) : "—");
  if (latest) setTone("account-diff", Math.abs(Number(latest.equity_difference_usdc || 0)) < .01 ? 1 : -1);
  setText("account-status", latest?.status || "—");
  setText("account-time", timeText(latest?.observed_at));
  if (latest) setTone("account-status", latest.status === "OK" ? 1 : -1);
}

function renderStatusList(id, rows) {
  const root = $(id); root.replaceChildren();
  if (!rows.length) { root.textContent = "暂无数据"; return; }
  rows.forEach(row => {
    const node = document.createElement("div"); node.className = "status-row";
    const dot = document.createElement("i"); dot.className = `status-dot ${row.ok ? "ok" : "bad"}`;
    const label = document.createElement("span"); label.textContent = row.label;
    const value = document.createElement("strong"); value.textContent = row.value;
    node.append(dot, label, value); root.append(node);
  });
}

showPage(location.hash.slice(1) || "cockpit");
refresh();
refreshTimer = window.setInterval(() => refresh(), REFRESH_MS);
