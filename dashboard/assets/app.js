/* ──────────────────────────────────────────────
   Polymarket Smart Money — SPA Application
   Pages: Insider, Positions, Live Positions, Status, Settings
   ────────────────────────────────────────────── */

// ──────────────────────────────────────────────
// State
// ──────────────────────────────────────────────
const state = {
  payload: null,
  opportunities: [],
  selectedId: null,
  sort: { key: 'edge', dir: 'desc' },
  filter: 'all',
  search: '',
  settings: null,
  insiderPayload: null,
  insiderSignals: [],
  livePayload: null,
  control: null,
};
let livePositionsPromise = null;

// ──────────────────────────────────────────────
// Helpers
// ──────────────────────────────────────────────
function escapeHtml(value) {
  return String(value ?? '')
    .replaceAll('&', '&amp;').replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;').replaceAll('"', '&quot;');
}

function formatMoney(value, digits = 0) {
  if (value === null || value === undefined || value === '') return '--';
  return new Intl.NumberFormat('en-US', {
    style: 'currency', currency: 'USD',
    maximumFractionDigits: digits, minimumFractionDigits: 0,
  }).format(Number(value || 0));
}

function formatNumber(value, digits = 2) {
  if (value === null || value === undefined || value === '') return '--';
  return new Intl.NumberFormat('en-US', { maximumFractionDigits: digits }).format(Number(value || 0));
}

function formatAge(hours) {
  if (hours === null || hours === undefined || hours === '') return '--';
  const v = Number(hours || 0);
  if (v < 1) return `${Math.max(1, Math.round(v * 60))}m`;
  if (v < 24) return `${v.toFixed(1)}h`;
  return `${(v / 24).toFixed(1)}d`;
}

function ageClass(hours) {
  const v = Number(hours || 0);
  if (v < 2) return 'time-fresh';
  if (v < 6) return 'time-warm';
  return 'time-stale';
}

function decisionBadge(value) {
  const t = String(value || '').toLowerCase();
  if (t === 'follow') return '<span class="badge badge-follow">FOLLOW</span>';
  if (t === 'observe') return '<span class="badge badge-observe">OBSERVE</span>';
  if (t === 'skip') return '<span class="badge badge-skip">SKIP</span>';
  return `<span>${escapeHtml(value || '未知')}</span>`;
}

function decisionEdge(value) {
  const v = Number(value || 0);
  if (v > 0) return `<span class="text-success mono">+${(v * 100).toFixed(1)}%</span>`;
  if (v < 0) return `<span class="text-danger mono">${(v * 100).toFixed(1)}%</span>`;
  return `<span class="text-muted mono">0.0%</span>`;
}

function formatUsdc(value) {
  const v = Number(value || 0);
  if (v >= 1000000) return `$${(v / 1000000).toFixed(1)}M`;
  if (v >= 1000) return `$${(v / 1000).toFixed(1)}K`;
  return `$${v.toFixed(0)}`;
}

function timeAgo(isoStr) {
  if (!isoStr) return '--';
  const diff = Math.max(0, (Date.now() - new Date(isoStr).getTime()) / 1000);
  if (diff < 60) return `${Math.round(diff)}s 前`;
  if (diff < 3600) return `${Math.round(diff / 60)}m 前`;
  if (diff < 86400) return `${Math.round(diff / 3600)}h 前`;
  return `${Math.round(diff / 86400)}d 前`;
}

// ──────────────────────────────────────────────
// SPA Routing
// ──────────────────────────────────────────────

function renderSystemControl(control) {
  state.control = control || state.control || {};
  const paused = Boolean(state.control.paused);
  const liveMode = (state.payload?.trading_settings?.mode || state.payload?.wallet?.mode || '') === 'live';
  const pauseBtn = document.getElementById('pause-trading-btn');
  const resumeBtn = document.getElementById('resume-trading-btn');
  const statusEl = document.getElementById('control-status');
  const modeBadge = document.getElementById('mode-badge');
  if (pauseBtn) pauseBtn.disabled = liveMode || paused;
  if (resumeBtn) resumeBtn.disabled = liveMode || !paused;
  if (statusEl) {
    if (liveMode) {
      statusEl.textContent = '\u5b9e\u76d8\u8fd0\u884c\u4e2d\uff0c\u6a21\u62df\u76d8\u63a7\u5236\u5df2\u9501\u5b9a';
    } else {
      const reason = state.control.reason ? ` - ${state.control.reason}` : '';
      const openCount = state.control.open_positions != null ? ` - \u5f53\u524d${state.control.open_positions}\u7b14` : '';
      statusEl.textContent = paused ? `\u6a21\u62df\u76d8\u5df2\u6682\u505c${openCount}${reason}` : `\u6a21\u62df\u76d8\u8fd0\u884c\u4e2d${openCount}`;
    }
  }
  if (modeBadge && paused) {
    modeBadge.textContent = 'PAUSED';
    modeBadge.className = 'mode-badge paused';
  }
}

async function postSystemControl(action) {
  const message = action === 'pause'
    ? '\u786e\u8ba4\u6682\u505c\u6a21\u62df\u76d8\u81ea\u52a8\u4ea4\u6613\uff0c\u5e76\u6e05\u7a7a\u6a21\u62df\u76d8\u5f53\u524d\u6301\u4ed3\uff1f\u8fd9\u4e2a\u64cd\u4f5c\u4e0d\u4f1a\u63d0\u4ea4\u5b9e\u76d8\u8ba2\u5355\u3002'
    : '\u786e\u8ba4\u5f00\u542f\u6a21\u62df\u76d8\uff1f\u7cfb\u7edf\u4f1a\u5148\u8865\u9f50\u5173\u952e\u6570\u636e\uff0c\u518d\u6062\u590d\u6a21\u62df\u76d8\u81ea\u52a8\u4ea4\u6613\u3002';
  if (!window.confirm(message)) return;
  const pauseBtn = document.getElementById('pause-trading-btn');
  const resumeBtn = document.getElementById('resume-trading-btn');
  if (pauseBtn) pauseBtn.disabled = true;
  if (resumeBtn) resumeBtn.disabled = true;
  const statusEl = document.getElementById('control-status');
  if (statusEl) statusEl.textContent = action === 'pause' ? '\u6b63\u5728\u6682\u505c\u6a21\u62df\u76d8\u5e76\u6e05\u7406\u6301\u4ed3...' : '\u6b63\u5728\u8865\u6570\u636e\u5e76\u5f00\u542f\u6a21\u62df\u76d8...';
  try {
    const tokenEl = document.getElementById('s-admin-token');
    const token = tokenEl ? tokenEl.value.trim() : '';
    const resp = await fetch('/api/system-control', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        ...(token ? { 'X-Admin-Token': token } : {}),
      },
      body: JSON.stringify({ action }),
    });
    const result = await resp.json();
    if (!resp.ok || !result.success) throw new Error(result.error || `request failed: ${resp.status}`);
    renderSystemControl(result.control);
    await fetchOpportunities();
    if ((window.location.hash.replace('#', '') || 'insider') === 'live-positions') await loadLivePositions();
  } catch (err) {
    if (statusEl) statusEl.textContent = `\u64cd\u4f5c\u5931\u8d25: ${err.message}`;
    await fetchOpportunities();
  }
}

function liveSettingsFromPayload(payload) {
  return payload?.trading_settings || state.settings || null;
}

function renderLiveControl(settingsPayload) {
  const settings = settingsPayload || liveSettingsFromPayload(state.payload) || {};
  const mode = settings.mode || state.payload?.wallet?.mode || 'dry-run';
  const readinessBlockers = settings.live_readiness_blockers || settings.live_blockers || [];
  const liveEnabled = mode === 'live';
  const enableBtn = document.getElementById('enable-live-btn');
  const disableBtn = document.getElementById('disable-live-btn');
  const liquidateBtn = document.getElementById('liquidate-live-btn');
  const statusEl = document.getElementById('live-control-status');
  if (enableBtn) enableBtn.disabled = liveEnabled;
  if (disableBtn) disableBtn.disabled = !liveEnabled;
  if (liquidateBtn) liquidateBtn.disabled = readinessBlockers.length > 0;
  if (statusEl) {
    if (liveEnabled) {
      statusEl.textContent = '\u5b9e\u76d8\u5df2\u5f00\u542f\uff0c\u81ea\u52a8\u4ea4\u6613\u4f7f\u7528\u771f\u5b9e\u4e0b\u5355';
    } else if (readinessBlockers.length) {
      statusEl.textContent = `\u5b9e\u76d8\u672a\u5f00\u542f - ${readinessBlockers.length}\u9879\u5f85\u5904\u7406`;
    } else {
      statusEl.textContent = '\u5b9e\u76d8\u672a\u5f00\u542f\uff0c\u94fe\u8def\u51c6\u5907\u5c31\u7eea';
    }
  }
}

async function postLiveLiquidation() {
  const confirmLiquidate = window.prompt('\u8f93\u5165 LIQUIDATE LIVE POSITIONS \u786e\u8ba4\u5b9e\u76d8\u4e00\u952e\u6e05\u4ed3\u3002\u8fd9\u4f1a\u5bf9\u771f\u5b9e\u8d26\u6237\u5f53\u524d\u6301\u4ed3\u9010\u7b14\u63d0\u4ea4\u9000\u51fa\u5356\u5355\uff0c\u4e0d\u4f1a\u5f71\u54cd\u6a21\u62df\u76d8\u8d26\u672c\u3002');
  if (confirmLiquidate !== 'LIQUIDATE LIVE POSITIONS') return;
  if (!window.confirm('\u6700\u540e\u786e\u8ba4\uff1a\u7acb\u5373\u6e05\u6389\u771f\u5b9e Polymarket \u6301\u4ed3\uff1f')) return;

  const liquidateBtn = document.getElementById('liquidate-live-btn');
  const statusEl = document.getElementById('live-control-status');
  if (liquidateBtn) liquidateBtn.disabled = true;
  if (statusEl) statusEl.textContent = '\u6b63\u5728\u6267\u884c\u5b9e\u76d8\u6e05\u4ed3...';
  try {
    const tokenEl = document.getElementById('s-admin-token');
    const token = tokenEl ? tokenEl.value.trim() : '';
    const resp = await fetch('/api/live-liquidate', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        ...(token ? { 'X-Admin-Token': token } : {}),
      },
      body: JSON.stringify({ confirm_liquidate: confirmLiquidate }),
    });
    const result = await resp.json();
    if (!resp.ok || !result.success) throw new Error(result.error || `request failed: ${resp.status}`);
    if (statusEl) statusEl.textContent = `\u5b9e\u76d8\u6e05\u4ed3\u5b8c\u6210\uff1a\u6210\u529f ${result.closed_success || 0}\u7b14\uff0c\u5931\u8d25 ${result.closed_failed || 0}\u7b14`;
    await loadLivePositions();
    await fetchOpportunities();
  } catch (err) {
    if (statusEl) statusEl.textContent = `\u5b9e\u76d8\u6e05\u4ed3\u5931\u8d25: ${err.message}`;
    renderLiveControl(liveSettingsFromPayload(state.payload));
  }
}

async function postLiveControl(action) {
  const tokenEl = document.getElementById('s-admin-token');
  const token = tokenEl ? tokenEl.value.trim() : '';
  let confirmLive = '';
  if (action === 'enable') {
    confirmLive = window.prompt('\u8f93\u5165 ENABLE LIVE TRADING \u786e\u8ba4\u5f00\u542f\u5b9e\u76d8\u81ea\u52a8\u4ea4\u6613\u3002\u5f00\u542f\u540e\uff0c\u8c03\u5ea6\u4efb\u52a1\u4f1a\u628a\u540c\u4e00\u5957\u4fe1\u53f7\u3001\u98ce\u63a7\u3001\u6b62\u76c8\u6b62\u635f\u6267\u884c\u5230\u771f\u5b9e\u8d26\u6237\u3002');
    if (confirmLive !== 'ENABLE LIVE TRADING') return;
  } else if (!window.confirm('\u786e\u8ba4\u5173\u95ed\u5b9e\u76d8\u81ea\u52a8\u4ea4\u6613\uff1f\u8fd9\u4f1a\u5207\u56de\u6a21\u62df\u6267\u884c\uff0c\u4e0d\u4f1a\u5f3a\u5236\u5e73\u6389\u5df2\u6709\u5b9e\u76d8\u6301\u4ed3\u3002')) {
    return;
  }

  const enableBtn = document.getElementById('enable-live-btn');
  const disableBtn = document.getElementById('disable-live-btn');
  const statusEl = document.getElementById('live-control-status');
  if (enableBtn) enableBtn.disabled = true;
  if (disableBtn) disableBtn.disabled = true;
  if (statusEl) statusEl.textContent = action === 'enable' ? '\u6b63\u5728\u5f00\u542f\u5b9e\u76d8...' : '\u6b63\u5728\u5173\u95ed\u5b9e\u76d8...';
  try {
    const resp = await fetch('/api/live-control', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        ...(token ? { 'X-Admin-Token': token } : {}),
      },
      body: JSON.stringify({ action, confirm_live: confirmLive }),
    });
    const result = await resp.json();
    if (!resp.ok || !result.success) throw new Error(result.error || `request failed: ${resp.status}`);
    state.settings = result.trading_settings || state.settings;
    renderLiveControl(result.trading_settings);
    await fetchOpportunities();
    if ((window.location.hash.replace('#', '') || 'insider') === 'live-positions') await loadLivePositions();
  } catch (err) {
    if (statusEl) statusEl.textContent = `\u5b9e\u76d8\u64cd\u4f5c\u5931\u8d25: ${err.message}`;
    await fetchOpportunities();
  }
}

const pages = ['insider', 'positions', 'live-positions', 'status', 'settings'];

function navigateTo(page) {
  pages.forEach(p => {
    const el = document.getElementById(`page-${p}`);
    const nav = document.querySelector(`.nav-item[data-page="${p}"]`);
    if (p === page) {
      el.classList.remove('hidden');
      nav.classList.add('active');
    } else {
      el.classList.add('hidden');
      nav.classList.remove('active');
    }
  });
  window.location.hash = page === 'insider' ? '' : page;

  // Load page-specific data
  if (page === 'insider') loadInsiderSignals();
  if (page === 'live-positions') loadLivePositions();
  if (page === 'status') renderStatus();
  if (page === 'settings' && !state.settings) loadSettings();
}

function initRouting() {
  document.querySelectorAll('.nav-item').forEach(item => {
    item.addEventListener('click', (e) => {
      e.preventDefault();
      navigateTo(item.dataset.page);
    });
  });

  // Handle browser back/forward
  window.addEventListener('hashchange', () => {
    const hash = window.location.hash.replace('#', '') || 'insider';
    if (pages.includes(hash)) navigateTo(hash);
  });

  // Init from hash
  const initial = window.location.hash.replace('#', '') || 'insider';
  if (pages.includes(initial)) navigateTo(initial);
  else navigateTo('insider');
}

// ──────────────────────────────────────────────
// Opportunities Page
// ──────────────────────────────────────────────
function getFilteredOpportunities() {
  let rows = state.opportunities;
  if (state.filter !== 'all') {
    rows = rows.filter(r => r.decision === state.filter);
  }
  if (state.search) {
    const q = state.search.toLowerCase();
    rows = rows.filter(r => (r.market || '').toLowerCase().includes(q));
  }
  // Sort
  const { key, dir } = state.sort;
  rows = [...rows].sort((a, b) => {
    let va, vb;
    switch (key) {
      case 'market': va = a.market || ''; vb = b.market || ''; break;
      case 'decision': va = { follow: 0, observe: 1, skip: 2 }[a.decision] ?? 3; vb = { follow: 0, observe: 1, skip: 2 }[b.decision] ?? 3; break;
      case 'edge': va = Number(a.follow_edge || 0); vb = Number(b.follow_edge || 0); break;
      case 'confidence': va = Number(a.follow_confidence || 0); vb = Number(b.follow_confidence || 0); break;
      case 'usdc': va = Number(a.total_usdc || 0); vb = Number(b.total_usdc || 0); break;
      case 'time': va = Number(a.latest_hours_ago || 999); vb = Number(b.latest_hours_ago || 999); break;
      default: va = 0; vb = 0;
    }
    if (typeof va === 'string') return dir === 'asc' ? va.localeCompare(vb) : vb.localeCompare(va);
    return dir === 'asc' ? va - vb : vb - va;
  });
  return rows;
}

function renderOpportunities() {
  const rows = getFilteredOpportunities();
  const tbody = document.getElementById('opp-tbody');
  const count = document.getElementById('opp-count');

  if (rows.length === 0) {
    tbody.innerHTML = '';
    empty.style.display = 'block';
    count.textContent = '0 项';
    return;
  }
  empty.style.display = 'none';
  count.textContent = `${rows.length} 项`;

  tbody.innerHTML = rows.map(item => {
    const isSelected = item.id === state.selectedId;
    return `<tr class="${isSelected ? 'selected' : ''}" data-id="${escapeHtml(item.id)}">
      <td><span class="market-name" title="${escapeHtml(item.market)}">${escapeHtml(item.market)}</span></td>
      <td>${decisionBadge(item.decision)}</td>
      <td style="text-align:right">${decisionEdge(item.follow_edge)}</td>
      <td style="text-align:center"><span class="mono">${formatNumber(item.follow_confidence, 0)}</span></td>
      <td style="text-align:right"><span class="mono">${formatUsdc(item.total_usdc)}</span></td>
      <td style="text-align:right"><span class="${ageClass(item.latest_hours_ago)} mono">${formatAge(item.latest_hours_ago)}</span></td>
      <td style="text-align:center"><span class="addr-short">${escapeHtml(item.distinct_addresses || 0)}</span></td>
      <td style="text-align:center"><button class="expand-btn" type="button">${isSelected ? '−' : '+'}</button></td>
    </tr>`;
  }).join('');

  // Wire row clicks
  tbody.querySelectorAll('tr').forEach(tr => {
    tr.addEventListener('click', () => {
      const id = tr.dataset.id;
      if (state.selectedId === id) {
        state.selectedId = null;
      } else {
        state.selectedId = id;
      }
      renderOpportunities();
      renderDetail();
    });
  });

  // Update metrics
  const summary = state.payload?.summary || {};
  document.getElementById('metric-follow').textContent = summary.follow_count ?? '--';
  document.getElementById('metric-observe').textContent = summary.observe_count ?? '--';
  document.getElementById('metric-tracking').textContent = state.opportunities.reduce((s, r) => s + Number(r.distinct_addresses || 0), 0) || '--';

  const latest = state.opportunities.reduce((min, r) => {
    const v = Number(r.latest_hours_ago || 999);
    return v < min ? v : min;
  }, 999);
  document.getElementById('metric-latest').innerHTML = latest < 999
    ? `<span class="${ageClass(latest)}">${formatAge(latest)}</span>`
    : '--';

  // Sort headers
  document.querySelectorAll('.data-table th[data-sort]').forEach(th => {
    th.classList.toggle('sorted', th.dataset.sort === state.sort.key);
  });
}

function renderDetail() {
  const panel = document.getElementById('detail-panel');
  if (!state.selectedId) {
    panel.classList.add('hidden');
    return;
  }

  const item = state.opportunities.find(r => r.id === state.selectedId);
  if (!item) { panel.classList.add('hidden'); return; }

  panel.classList.remove('hidden');
  document.getElementById('detail-market').textContent = item.market;

  // Meta row
  document.getElementById('detail-meta').innerHTML = `
    <div class="detail-meta-item">
      <span class="detail-meta-label">决策</span>
      <span class="detail-meta-value">${decisionBadge(item.decision)}</span>
    </div>
    <div class="detail-meta-item">
      <span class="detail-meta-label">方向</span>
      <span class="detail-meta-value">${escapeHtml(item.direction_label || '--')}</span>
    </div>
    <div class="detail-meta-item">
      <span class="detail-meta-label">当前价</span>
      <span class="detail-meta-value mono">${formatNumber(item.current_price, 3)}</span>
    </div>
    <div class="detail-meta-item">
      <span class="detail-meta-label">聪明钱均价</span>
      <span class="detail-meta-value mono">${formatNumber(item.smart_avg_price, 3)}</span>
    </div>
    <div class="detail-meta-item">
      <span class="detail-meta-label">信号类型</span>
      <span class="detail-meta-value">${escapeHtml(item.signal_tier || '--')}</span>
    </div>
    <div class="detail-meta-item" style="grid-column: 1 / -1; margin-top: 4px;">
      <a href="${escapeHtml(item.market_url || '#')}" target="_blank" rel="noreferrer" class="open-market-link">
        <button type="button" class="open-market-btn">打开 Polymarket 市场 ↗</button>
      </a>
    </div>
  `;

  // Actions table
  const actionRows = (item.actions || []).slice(0, 10).map(a => `
    <tr>
      <td><span class="addr-short">${escapeHtml(a.address_short)}</span></td>
      <td>${escapeHtml(a.side || '')} ${escapeHtml(a.outcome || '')}</td>
      <td class="mono">${formatNumber(a.price, 3)}</td>
      <td class="mono">${formatMoney(a.usdc_size)}</td>
      <td class="${ageClass(a.hours_ago)} mono">${formatAge(a.hours_ago)}</td>
    </tr>
  `).join('');
  document.getElementById('detail-actions-tbody').innerHTML = actionRows || '<tr><td colspan="5" class="text-muted">无动作数据</td></tr>';

  // Signals
  document.getElementById('detail-signals').innerHTML = `
    <div class="signal-item">
      <div class="signal-label">净优势</div>
      <div class="signal-value ${(item.follow_edge || 0) > 0 ? 'text-success' : 'text-danger'}">${(item.follow_edge * 100).toFixed(1)}%</div>
    </div>
    <div class="signal-item">
      <div class="signal-label">置信度</div>
      <div class="signal-value">${formatNumber(item.follow_confidence, 0)}</div>
    </div>
    <div class="signal-item">
      <div class="signal-label">剩余利润</div>
      <div class="signal-value">${(item.remaining_profit * 100).toFixed(1)}%</div>
    </div>
    <div class="signal-item">
      <div class="signal-label">估计胜率</div>
      <div class="signal-value">${(item.estimated_win_prob * 100).toFixed(1)}%</div>
    </div>
    <div class="signal-item">
      <div class="signal-label">强度</div>
      <div class="signal-value">${formatNumber(item.strength, 1)}</div>
    </div>
    <div class="signal-item">
      <div class="signal-label">总金额</div>
      <div class="signal-value">${formatUsdc(item.total_usdc)}</div>
    </div>
  `;

  // Suggestions
  document.getElementById('detail-suggestions').innerHTML = `
    <div class="suggestion-row"><span class="suggestion-label">建议仓位</span><span class="suggestion-value">${escapeHtml(item.suggested_size || '无')}</span></div>
    <div class="suggestion-row"><span class="suggestion-label">入场上限</span><span class="suggestion-value">${escapeHtml(item.entry_guidance || '无')}</span></div>
    <div class="suggestion-row"><span class="suggestion-label">止损</span><span class="suggestion-value">${escapeHtml(item.stop_loss || '无')}</span></div>
    <div class="suggestion-row"><span class="suggestion-label">止盈</span><span class="suggestion-value">${escapeHtml(item.take_profit || '无')}</span></div>
  `;
}

// ──────────────────────────────────────────────
// Positions Page
// ──────────────────────────────────────────────

// Insider Money Page
// ----------------------------------------------
function insiderTierBadge(value) {
  const tier = String(value || '').toLowerCase();
  if (tier === 'highly_suspicious') return '<span class="badge badge-follow">\u9ad8\u5ea6\u7591\u4f3c</span>';
  if (tier === 'watch') return '<span class="badge badge-observe">WATCH</span>';
  if (tier === 'abnormal_flow') return '<span class="badge badge-skip">\u5f02\u5e38\u6d41\u91cf</span>';
  return '<span class="text-muted">LOW</span>';
}

function v16DecisionBadge(row) {
  const status = String(row.decision_status || '').toUpperCase();
  if (status === 'CONFIRMED' || status === 'CLOSED') {
    return '<span class="badge badge-follow">\u5df2\u6210\u4ea4</span>';
  }
  if (['READY', 'CLAIMED', 'SUBMITTING', 'PREFLIGHT_OK', 'SUBMITTED'].includes(status)) {
    return '<span class="badge badge-observe">\u5f85\u6267\u884c</span>';
  }
  if (['RETRY', 'PAUSED', 'SUBMITTED_UNKNOWN'].includes(status)) {
    return '<span class="badge badge-observe">\u5f85\u6062\u590d</span>';
  }
  if (status === 'V16_BLOCKED') {
    return '<span class="badge badge-skip">V16 \u62d2\u7edd</span>';
  }
  if (status.startsWith('NOT_ACTIONABLE')) {
    return '<span class="badge badge-skip">\u4e0d\u53ef\u4ea4\u6613</span>';
  }
  if (status === 'NOT_ECONOMIC_SIZE') {
    return '<span class="badge badge-skip">\u91d1\u989d\u4e0d\u53ef\u6267\u884c</span>';
  }
  if (status === 'DUPLICATE_SUPPRESSED') {
    return '<span class="badge badge-skip">\u91cd\u590d\u6291\u5236</span>';
  }
  if (['SKIPPED', 'FAILED_FINAL', 'RECONCILED_UNKNOWN', 'EXPIRED'].includes(status)) {
    return '<span class="badge badge-skip">\u6267\u884c\u8df3\u8fc7</span>';
  }
  if (status === 'HISTORICAL_NO_AUDIT') {
    return '<span class="text-muted">\u5386\u53f2\u65e0\u5ba1\u8ba1</span>';
  }
  return '<span class="text-muted">\u7b49\u5f85 V16</span>';
}

async function loadInsiderSignals() {
  try {
    const response = await fetch('/api/insider-signals', { cache: 'no-store' });
    if (!response.ok) throw new Error(`insider request failed: ${response.status}`);
    state.insiderPayload = await response.json();
    state.insiderSignals = state.insiderPayload?.signals || [];
    renderInsiderSignals();
  } catch (err) {
    console.error('Insider fetch error:', err);
    const empty = document.getElementById('insider-empty');
    if (empty) {
      empty.style.display = 'block';
      empty.textContent = `\u52a0\u8f7d\u5931\u8d25: ${err.message}`;
    }
  }
}

function renderInsiderSignals() {
  const payload = state.insiderPayload || {};
  const summary = payload.summary || {};
  const rows = state.insiderSignals || [];
  const tbody = document.getElementById('insider-tbody');
  const empty = document.getElementById('insider-empty');
  const count = document.getElementById('insider-count');
  if (!tbody || !empty) return;

  document.getElementById('insider-high').textContent = summary.highly_suspicious ?? 0;
  document.getElementById('insider-watch').textContent = summary.intents_created ?? 0;
  document.getElementById('insider-total').textContent = summary.total_signals ?? rows.length;
  document.getElementById('insider-updated').textContent = payload.generated_at ? timeAgo(payload.generated_at) : '--';
  count.textContent = `${rows.length} \u9879`;

  if (!rows.length) {
    tbody.innerHTML = '';
    empty.style.display = 'block';
    return;
  }
  empty.style.display = 'none';
  tbody.innerHTML = rows.map(row => {
    const statusReason = row.decision_reason || '--';
    const entry = row.entry_price == null ? '--' : formatNumber(row.entry_price, 3);
    const baseAmount = row.base_amount_usdc == null ? '--' : formatMoney(row.base_amount_usdc, 2);
    const finalAmount = row.amount_usdc == null ? '--' : formatMoney(row.amount_usdc, 2);
    const ppi = row.ppi == null ? '--' : formatNumber(row.ppi, 3);
    const ppiMult = row.ppi_size_mult == null ? '--' : `x${formatNumber(row.ppi_size_mult, 2)}`;
    const ppiLabel = row.ppi_action ? `${ppi} / ${ppiMult} ${row.ppi_action}` : `${ppi} / ${ppiMult}`;
    return `<tr>
      <td><a href="${escapeHtml(row.market_url || '#')}" target="_blank" rel="noreferrer" class="market-name" title="${escapeHtml(row.market)}">${escapeHtml(row.market)}</a></td>
      <td>${insiderTierBadge(row.tier)}</td>
      <td style="text-align:center"><span class="mono">${formatNumber(row.score, 0)}</span></td>
      <td title="${escapeHtml(statusReason)}">${v16DecisionBadge(row)}<br><span class="text-muted">${escapeHtml(statusReason)}</span></td>
      <td>${escapeHtml(row.side || '')} ${escapeHtml(row.outcome || '')}<br><span class="mono text-muted">${entry}</span></td>
      <td style="text-align:right"><span class="mono">${baseAmount} / ${finalAmount}</span></td>
      <td title="${escapeHtml(row.ppi_reason || '--')}"><span class="mono">${escapeHtml(ppiLabel)}</span></td>
      <td style="text-align:center"><span class="addr-short">${escapeHtml(row.distinct_addresses || 0)}</span></td>
      <td style="text-align:right"><span class="${ageClass(row.latest_hours_ago)} mono">${formatAge(row.latest_hours_ago)}</span></td>
    </tr>`;
  }).join('');
}


function positionStatusBadge(position) {
  const bucket = String(position.status_bucket || position.status || '').toLowerCase();
  if (bucket === 'open') return '<span class="badge badge-observe">OPEN</span>';
  if (bucket === 'state_only') return '<span class="badge badge-skip">待核</span>';
  if (bucket === 'dry_run_legacy') return '<span class="badge badge-skip">\u6a21\u62df\u9057\u7559</span>';
  if (bucket === 'historical_stale') return '<span class="badge badge-skip">\u5386\u53f2\u6b8b\u7559</span>';
  if (bucket === 'residual') return '<span class="badge badge-skip">RESIDUAL</span>';
  if (bucket === 'stale') return '<span class="badge badge-skip">STALE</span>';
  return '<span class="badge badge-follow">CLOSED</span>';
}

function formatSignedMoney(value) {
  if (value === null || value === undefined || value === '') return '--';
  const num = Number(value || 0);
  if (!Number.isFinite(num)) return '--';
  if (num > 0) return `<span class="text-success mono">+${formatMoney(num, 2)}</span>`;
  if (num < 0) return `<span class="text-danger mono">-${formatMoney(Math.abs(num), 2)}</span>`;
  return '<span class="text-muted mono">$0.00</span>';
}

function formatSignedPct(value) {
  if (value === null || value === undefined || value === '') return '--';
  const num = Number(value || 0);
  if (num > 0) return `<span class="text-success mono">+${formatNumber(num, 2)}%</span>`;
  if (num < 0) return `<span class="text-danger mono">${formatNumber(num, 2)}%</span>`;
  return '<span class="text-muted mono">0.00%</span>';
}

function formatAgeSeconds(seconds) {
  if (seconds === null || seconds === undefined || seconds === '') return '';
  const v = Number(seconds || 0);
  if (!Number.isFinite(v)) return '';
  if (v < 60) return `${Math.max(0, Math.round(v))}s`;
  if (v < 3600) return `${Math.round(v / 60)}m`;
  return `${(v / 3600).toFixed(1)}h`;
}

function renderMarketCell(position) {
  const market = escapeHtml(position.market || '--');
  const href = escapeHtml(position.market_url || '#');
  return `<a href="${href}" target="_blank" rel="noreferrer" class="market-name" title="${market}">${market}</a>`;
}

function renderSourceAddressCell(position) {
  const full = String(position.source_address || '').trim();
  if (!full) {
    const source = String(position.signal_source || '').replace(/_/g, ' ').trim();
    return source
      ? `<span class="text-muted" title="source wallet unavailable">${escapeHtml(source)}</span>`
      : '<span class="text-muted">--</span>';
  }
  const short = escapeHtml(position.source_address_short || full);
  const title = escapeHtml(full);
  return `<span class="mono" title="${title}">${short}</span>`;
}

function renderTruthProvenanceCell(position) {
  const confidence = String(position.provenance_confidence || '').toUpperCase();
  if (!confidence) return '<span class="text-muted">--</span>';
  const intent = position.intent_id ? `#${position.intent_id}` : '--';
  const detail = position.provenance_reason || '';
  return `<span class="mono" title="${escapeHtml(detail)}">${escapeHtml(intent)} / ${escapeHtml(confidence)}</span>`;
}

function renderTruthExposureCell(position) {
  if (position.market_value_pct_of_equity == null && position.entry_exposure_pct_of_equity == null) {
    return '<span class="text-muted">--</span>';
  }
  const valuePct = position.market_value_pct_of_equity == null ? '--' : `${formatNumber(position.market_value_pct_of_equity, 1)}%`;
  const entryPct = position.entry_exposure_pct_of_equity == null ? '--' : `${formatNumber(position.entry_exposure_pct_of_equity, 1)}%`;
  const marker = position.is_large_relative_to_equity ? 'LARGE' : '';
  return `<span class="${marker ? 'text-warning' : 'text-muted'}" title="current value / entry cost as account equity">${valuePct}<br>${entryPct}${marker ? ` / ${marker}` : ''}</span>`;
}

function renderCurrentPositionRows(positions, includeTruth = false) {
  return positions.map(p => {
    const ts = p.entered_at || p.date;
    const sourceLabel = p.price_source
      ? `${p.price_fallback ? 'cache' : p.price_source}${p.price_age_seconds != null ? ` ${formatAgeSeconds(p.price_age_seconds)}` : ''}`
      : '';
    const priceCell = p.current_price != null
      ? `${formatNumber(p.current_price, 3)} / ${formatMoney(p.market_value_usdc || 0, 2)}${sourceLabel ? `<br><span class="text-muted">${escapeHtml(sourceLabel)}</span>` : ''}`
      : (p.market_value_usdc != null ? `-- / Est. ${formatMoney(p.market_value_usdc, 2)}` : '--');
    const reason = p.price_status_note
      || (p.market_error
        ? (p.price_fallback ? `live price unavailable; using ${sourceLabel}` : p.market_error)
        : (p.note || (p.market_value_estimated ? 'price unavailable; carrying at cost' : '--')));
    const truthCells = includeTruth
      ? `<td>${renderTruthProvenanceCell(p)}</td><td>${renderTruthExposureCell(p)}</td>`
      : '';
    return `
      <tr>
        <td class="mono">${timeAgo(ts)}</td>
        <td>${renderMarketCell(p)}</td>
        <td>${renderSourceAddressCell(p)}</td>
        <td>${escapeHtml(p.direction || '')} ${escapeHtml(p.outcome || '')}</td>
        <td class="mono">${formatNumber(p.entry_price, 3)} / ${formatMoney(p.entry_amount || 0, 2)}</td>
        <td class="mono">${priceCell}</td>
        <td>${formatSignedPct(p.unrealized_pnl_pct)}<br>${formatSignedMoney(p.unrealized_pnl_usdc)}</td>
        ${truthCells}
        <td>${positionStatusBadge(p)}</td>
        <td><span class="text-muted" title="${escapeHtml(reason)}">${escapeHtml(reason)}</span></td>
      </tr>
    `;
  }).join('');
}

function renderClosedPositionRows(positions) {
  return positions.map(p => {
    const ts = p.closed_at || p.date;
    const reason = p.exit_reason || p.market_error || p.note || '--';
    const exitCell = p.exit_price != null ? formatNumber(p.exit_price, 3) : '--';
    return `
      <tr>
        <td class="mono">${timeAgo(ts)}</td>
        <td>${renderMarketCell(p)}</td>
        <td>${renderSourceAddressCell(p)}</td>
        <td>${escapeHtml(p.direction || '')} ${escapeHtml(p.outcome || '')}</td>
        <td class="mono">${formatNumber(p.entry_price, 3)} / ${formatMoney(p.entry_amount || 0, 2)}</td>
        <td class="mono">${exitCell}</td>
        <td>${formatSignedPct(p.realized_pnl_pct)}<br>${formatSignedMoney(p.realized_pnl_usdc)}</td>
        <td>${positionStatusBadge(p)}</td>
        <td><span class="text-muted" title="${escapeHtml(reason)}">${escapeHtml(reason)}</span></td>
      </tr>
    `;
  }).join('');
}

function renderResidualPositionRows(positions) {
  return positions.map(p => {
    const reason = p.residual_reason || p.position_lifecycle_reason || p.note || '--';
    const value = p.market_value_usdc == null ? '--' : formatMoney(p.market_value_usdc, 2);
    return `
      <tr>
        <td>${renderMarketCell(p)}</td>
        <td>${escapeHtml(p.direction || '')} ${escapeHtml(p.outcome || '')}</td>
        <td class="mono">${formatNumber(p.entry_price, 3)} / ${formatMoney(p.entry_amount || 0, 2)}</td>
        <td class="mono">${value}</td>
        <td>${renderTruthProvenanceCell(p)}</td>
        <td>${positionStatusBadge(p)}</td>
        <td><span class="text-muted" title="${escapeHtml(reason)}">${escapeHtml(reason)}</span></td>
      </tr>
    `;
  }).join('');
}

function renderPositions() {
  const summary = state.payload?.position_summary || {};
  const dryRunAccount = state.payload?.dry_run_account || null;
  const currentPositions = state.payload?.current_positions || (state.payload?.positions || []).filter((p) => {
    const bucket = String(p.status_bucket || p.status || '').toLowerCase();
    return bucket === 'open';
  });
  const closedPositions = state.payload?.closed_positions || (state.payload?.positions || []).filter((p) => {
    const bucket = String(p.status_bucket || p.status || '').toLowerCase();
    return bucket === 'closed';
  });

  const cashBalance = dryRunAccount?.cash_balance_usdc;
  const marketValue = dryRunAccount?.market_value_usdc;
  const totalEquity = dryRunAccount?.total_equity_usdc;

  document.getElementById('pos-wallet-mode').textContent = 'DRY-RUN';
  document.getElementById('pos-wallet-mode').className = 'metric-value text-warning';
  document.getElementById('pos-starting-balance').textContent = dryRunAccount ? formatMoney(dryRunAccount.starting_balance_usdc, 2) : '--';
  document.getElementById('pos-cash').textContent = cashBalance != null ? formatMoney(cashBalance, 2) : '--';
  document.getElementById('pos-market-value').textContent = marketValue != null ? formatMoney(marketValue, 2) : '--';
  document.getElementById('pos-equity').textContent = totalEquity != null ? formatMoney(totalEquity, 2) : '--';
  document.getElementById('pos-total-return').innerHTML = dryRunAccount ? formatSignedPct(dryRunAccount.total_return_pct) : '--';
  document.getElementById('pos-realized').innerHTML = formatSignedMoney(summary.realized_pnl_usdc);
  document.getElementById('pos-unrealized').innerHTML = formatSignedMoney(summary.unrealized_pnl_usdc);
  document.getElementById('pos-win-rate').textContent = summary.closed_count ? `${formatNumber(summary.win_rate, 1)}%` : '--';
  document.getElementById('pos-count').textContent = summary.current_count ?? currentPositions.length;

  const openTbody = document.getElementById('pos-open-tbody');
  const openEmpty = document.getElementById('pos-open-empty');
  if (!currentPositions.length) {
    openTbody.innerHTML = '';
    openEmpty.style.display = 'block';
  } else {
    openEmpty.style.display = 'none';
    openTbody.innerHTML = renderCurrentPositionRows(currentPositions);
  }

  const closedTbody = document.getElementById('pos-closed-tbody');
  const closedEmpty = document.getElementById('pos-closed-empty');
  if (!closedPositions.length) {
    closedTbody.innerHTML = '';
    closedEmpty.style.display = 'block';
  } else {
    closedEmpty.style.display = 'none';
    closedTbody.innerHTML = renderClosedPositionRows(closedPositions);
  }
}

async function loadLivePositions() {
  if (livePositionsPromise) return livePositionsPromise;
  const openEmpty = document.getElementById('live-open-empty');
  if (!state.livePayload && openEmpty) {
    openEmpty.style.display = 'block';
    openEmpty.textContent = '\u6b63\u5728\u52a0\u8f7d\u771f\u5b9e\u6301\u4ed3\u4e0e\u8d26\u6237\u6743\u76ca...';
  }
  livePositionsPromise = (async () => {
    try {
      const response = await fetch('/api/live-positions', { cache: 'no-store' });
      if (!response.ok) throw new Error(`live positions request failed: ${response.status}`);
      state.livePayload = await response.json();
    } catch (err) {
      state.livePayload = { error: err.message, current_positions: [], closed_positions: [] };
    }
    renderLivePositions();
  })().finally(() => {
    livePositionsPromise = null;
  });
  return livePositionsPromise;
}

function renderLivePositions() {
  const payload = state.livePayload || {};
  const wallet = payload.wallet || state.payload?.wallet || {};
  const account = payload.live_account || {};
  const summary = payload.summary || {};
  const executionSummary = payload.execution_summary || {};
  const currentPositions = payload.current_positions || [];
  const closedPositions = payload.closed_positions || [];
  const residualPositions = payload.residual_positions || [];
  const stateOnlyPositions = payload.state_only_positions || [];
  const dryRunLegacyPositions = payload.dry_run_legacy_positions || [];
  const historicalStalePositions = payload.historical_stale_positions || [];
  const mode = String(wallet.mode || 'dry-run').toUpperCase();

  const modeEl = document.getElementById('live-wallet-mode');
  const startingBalanceEl = document.getElementById('live-starting-balance');
  const usdcEl = document.getElementById('live-usdc');
  const maticEl = document.getElementById('live-matic');
  const countEl = document.getElementById('live-count');
  const equityEl = document.getElementById('live-equity');
  const totalReturnEl = document.getElementById('live-total-return');
  const riskStateEl = document.getElementById('live-risk-state');
  const realizedEl = document.getElementById('live-realized');
  const unrealizedEl = document.getElementById('live-unrealized');
  const winRateEl = document.getElementById('live-win-rate');
  const ledgerClosedEl = document.getElementById('live-ledger-closed');
  const residualCountEl = document.getElementById('live-residual-count');
  const truthLargeEl = document.getElementById('live-truth-large');
  const truthOrphanEl = document.getElementById('live-truth-orphan');
  const truthAttentionEl = document.getElementById('live-truth-attention');
  const truthSummaryEl = document.getElementById('live-truth-summary');
  const openTbody = document.getElementById('live-open-tbody');
  const residualTbody = document.getElementById('live-residual-tbody');
  const closedTbody = document.getElementById('live-closed-tbody');
  const openEmpty = document.getElementById('live-open-empty');
  const residualEmpty = document.getElementById('live-residual-empty');
  const closedEmpty = document.getElementById('live-closed-empty');
  if (!modeEl || !usdcEl || !maticEl || !countEl) return;

  modeEl.textContent = mode;
  if (startingBalanceEl) {
    startingBalanceEl.textContent = account.starting_balance_usdc == null
      ? '--'
      : formatMoney(account.starting_balance_usdc, 2);
  }
  usdcEl.textContent = wallet.usdc == null ? '--' : formatMoney(wallet.usdc, 2);
  maticEl.textContent = wallet.matic == null ? '--' : formatNumber(wallet.matic, 4);
  countEl.textContent = summary.current_count ?? currentPositions.length;
  if (equityEl) equityEl.textContent = account.total_equity_usdc == null ? '--' : formatMoney(account.total_equity_usdc, 2);
  if (totalReturnEl) {
    totalReturnEl.innerHTML = account.total_return_pct == null
      ? '--'
      : formatSignedPct(account.total_return_pct);
  }
  if (riskStateEl) {
    const riskState = account.account_risk_state || {};
    const stateLabel = riskState.kernel_type === 'continuous_drawdown'
      ? '连续风险'
      : (riskState.state || '--');
    const multiplier = riskState.position_multiplier == null ? '' : ` x${formatNumber(riskState.position_multiplier, 2)}`;
    riskStateEl.textContent = `${stateLabel}${multiplier}`;
    const capName = riskState.cap_scope === 'pre_ppi_base_amount'
      ? 'PPI 前基础仓上限'
      : '单笔上限';
    const cap = riskState.position_cap_usdc == null
      ? ''
      : ` | ${capName} ${formatMoney(riskState.position_cap_usdc)}`;
    const drawdown = riskState.drawdown_pct == null
      ? ''
      : ` | 回撤 ${formatNumber(riskState.drawdown_pct, 2)}%`;
    riskStateEl.title = `${riskState.reason || ''}${cap}${drawdown}`;
  }
  if (realizedEl) realizedEl.innerHTML = formatSignedMoney(summary.realized_pnl_usdc);
  if (unrealizedEl) unrealizedEl.innerHTML = formatSignedMoney(summary.unrealized_pnl_usdc);
  if (winRateEl) {
    winRateEl.textContent = executionSummary.closed_count
      ? `${formatNumber(executionSummary.win_rate, 1)}%`
      : '--';
  }
  if (ledgerClosedEl) ledgerClosedEl.textContent = executionSummary.closed_count ?? summary.ledger_closed_count ?? '--';
  if (residualCountEl) residualCountEl.textContent = summary.residual_count ?? executionSummary.residual_count ?? 0;
  const truthPlane = payload.account_truth_plane || {};
  const truth = truthPlane.snapshot || {};
  const truthOutput = payload.account_truth_output || {};
  if (truthLargeEl) {
    const actualLarge = truth.large_position_count ?? '--';
    const stateOnlyLarge = truth.state_only_large_position_count ?? 0;
    const dryRunLarge = truth.large_dry_run_legacy_count ?? 0;
    truthLargeEl.textContent = `\u5b9e\u76d8 ${actualLarge} / \u5f85\u6838 ${stateOnlyLarge} / \u6a21\u62df\u9057\u7559 ${dryRunLarge}`;
    truthLargeEl.title = `\u771f\u5b9e\u8d26\u6237\u5927\u655e\u53e3 ${actualLarge}; \u72b6\u6001\u5f85\u6838\u5927\u655e\u53e3 ${stateOnlyLarge}; \u6a21\u62df\u9057\u7559\u5927\u4ed3 ${dryRunLarge} \u7b14\uff0c\u4e0d\u8ba1\u5165\u5b9e\u76d8\u6743\u76ca`;
  }
  if (truthOrphanEl) truthOrphanEl.textContent = truth.orphan_active_position_count ?? '--';
  if (truthAttentionEl) truthAttentionEl.textContent = truth.current_attention_count ?? '--';
  if (truthSummaryEl) {
    if (truthPlane.errors?.length) {
      truthSummaryEl.textContent = `\u8d26\u6237\u4e8b\u5b9e\u5c42\u8bfb\u53d6\u5f02\u5e38: ${truthPlane.errors.join('; ')}`;
    } else if (truthPlane.version) {
      const outputLabel = truthOutput.fresh ? '\u6743\u5a01\u5feb\u7167\u5df2\u5237\u65b0' : '\u6743\u5a01\u5feb\u7167\u5f85\u5237\u65b0';
      const legacyAmount = formatMoney(truth.dry_run_legacy_display_exposure_usdc ?? 0, 2);
      truthSummaryEl.textContent = `\u5b9e\u76d8${outputLabel} | \u6b8b\u7559\u4ed3 ${truth.residual_position_count ?? 0} (\u672a\u5f52\u56e0 ${truth.orphan_residual_position_count ?? 0}) | \u72b6\u6001\u5f85\u6838 ${truth.state_only_open_position_count ?? 0} | \u6a21\u62df\u9057\u7559 ${truth.dry_run_legacy_position_count ?? 0} / ${legacyAmount} (\u4e0d\u8ba1\u6743\u76ca) | \u65b0 DB lock ${truth.new_db_lock_count ?? 0}`;
    } else {
      truthSummaryEl.textContent = '--';
    }
  }

  if (openTbody && openEmpty) {
    if (!currentPositions.length) {
      openTbody.innerHTML = '';
      openEmpty.style.display = 'block';
      openEmpty.textContent = payload.error ? `加载失败: ${payload.error}` : '暂无真实当前持仓。这里不显示模拟盘持仓。';
    } else {
      openEmpty.style.display = 'none';
      openTbody.innerHTML = renderCurrentPositionRows(currentPositions, true);
    }
  }

  if (residualTbody && residualEmpty) {
    const auditPositions = residualPositions.concat(stateOnlyPositions, dryRunLegacyPositions, historicalStalePositions);
    if (!auditPositions.length) {
      residualTbody.innerHTML = '';
      residualEmpty.style.display = 'block';
    } else {
      residualEmpty.style.display = 'none';
      residualTbody.innerHTML = renderResidualPositionRows(auditPositions);
    }
  }

  if (closedTbody && closedEmpty) {
    if (!closedPositions.length) {
      closedTbody.innerHTML = '';
      closedEmpty.style.display = 'block';
      closedEmpty.textContent = '暂无真实历史平仓。';
    } else {
      closedEmpty.style.display = 'none';
      closedTbody.innerHTML = renderClosedPositionRows(closedPositions);
    }
  }
}
// Status Page
// ──────────────────────────────────────────────
async function renderStatus() {
  const tasksEl = document.getElementById('status-tasks');
  const freshEl = document.getElementById('status-freshness');
  const alertsEl = document.getElementById('status-alerts');
  const apiEl = document.getElementById('status-api');

  tasksEl.innerHTML = '<div class="status-item"><span class="text-muted">加载中...</span></div>';

  try {
    const resp = await fetch('/api/dashboard', { cache: 'no-store' });
    if (!resp.ok) throw new Error(`Status request failed: ${resp.status}`);
    const data = await resp.json();

    // Tasks - scheduler data from /api/dashboard
    const tasks = data.scheduler || [];
    tasksEl.innerHTML = tasks.map(t => {
      const exitCode = t.exit_status || t.last_exit;
      const ok = exitCode == 0 || (exitCode === null && t.service_state !== 'failed');
      const nextRun = t.next_run ? `next: ${t.next_run}` : '';
      const lastTrigger = t.last_trigger ? `last: ${timeAgo(t.last_trigger)}` : '';
      return `<div class="status-item">
        <span class="status-dot ${ok ? 'ok' : 'error'}"></span>
        <span class="status-item-label">${escapeHtml(t.label || t.key)}</span>
        <span class="status-item-value">${lastTrigger} ${nextRun ? '| ' + nextRun : ''}</span>
      </div>`;
    }).join('') || '<div class="status-item"><span class="text-muted">无调度任务</span></div>';

    // Freshness
    const overview = data.overview || {};
    const artifacts = data.artifacts || {};
    const freshness = [
      ['\u8f85\u52a9\u68c0\u6d4b\u62a5\u544a', `${overview.insider_signals ?? '--'} \u6761`, artifacts.insider_signals?.modified_at],
      ['\u62a5\u544a\u9ad8\u7591\u4f3c', `${overview.insider_highly_suspicious ?? '--'} \u6761`, artifacts.insider_signals?.modified_at],
      ['\u62a5\u544a\u89c2\u5bdf\u9879', `${overview.insider_watch ?? '--'} \u6761`, artifacts.insider_signals?.modified_at],
      ['\u6a21\u62df\u76d8\u8d26\u672c', artifacts.trade_state?.exists ? '\u53ef\u7528' : '\u7f3a\u5931', artifacts.trade_state?.modified_at],
    ];
    freshEl.innerHTML = freshness.map(([label, value, mtime]) => {
      const ageStr = mtime ? timeAgo(mtime) : '';
      return `<div class="status-item">
        <span class="status-item-label">${escapeHtml(label)}</span>
        <span class="status-item-value">${escapeHtml(value)}</span>
        ${ageStr ? `<span class="text-muted" style="font-size:11px;margin-left:8px">${ageStr}</span>` : ''}
      </div>`;
    }).join('');

    // Alerts (mock for now — no dedicated API endpoint)
    alertsEl.innerHTML = '<div class="status-item"><span class="status-dot ok"></span><span class="status-item-label">无活跃告警</span></div>';

    // API health (from opportunities payload if available)
    const apiHealth = state.payload?.api_health || {};
    if (Object.keys(apiHealth).length) {
      apiEl.innerHTML = Object.entries(apiHealth).map(([api, fails]) => `
        <div class="status-item">
          <span class="status-dot ${fails > 0 ? 'warn' : 'ok'}"></span>
          <span class="status-item-label">${escapeHtml(api)}</span>
          <span class="status-item-value">${fails} failures</span>
        </div>
      `).join('');
    } else {
      apiEl.innerHTML = '<div class="status-item"><span class="status-dot ok"></span><span class="status-item-label">API 正常</span></div>';
    }
  } catch (err) {
    tasksEl.innerHTML = `<div class="status-item"><span class="status-dot error"></span><span class="status-item-value text-danger">${escapeHtml(err.message)}</span></div>`;
  }
}

// ──────────────────────────────────────────────
// Settings Page
// ──────────────────────────────────────────────
async function loadSettings() {
  try {
    const resp = await fetch('/api/trading-settings', { cache: 'no-store' });
    if (!resp.ok) throw new Error(`Settings request failed: ${resp.status}`);
    const data = await resp.json();
    state.settings = data;
    renderLiveControl(data);
    populateSettings(data.settings || {});
  } catch (err) {
    showSettingsMsg(`加载失败: ${err.message}`, 'error');
  }
}

function populateSettings(s) {
  const setVal = (id, v) => { const el = document.getElementById(id); if (el) el.value = v ?? ''; };
  const setCheck = (id, v) => { const el = document.getElementById(id); if (el) el.checked = String(v || '0') === '1'; };

  setCheck('s-dry-run', s.POLYMARKET_DRY_RUN);
  setCheck('s-dry-run-persist', s.POLYMARKET_DRY_RUN_PERSIST);
  setVal('s-wallet-address', s.POLYMARKET_WALLET_ADDRESS);
  setVal('s-funder-address', s.POLYMARKET_FUNDER_ADDRESS);
  setVal('s-rpc-url', s.POLYGON_RPC_URL);
  setVal('s-sig-type', s.POLYMARKET_SIGNATURE_TYPE || '0');
  setVal('s-clob-api-key', '');
  setVal('s-clob-api-secret', '');
  setVal('s-clob-api-passphrase', '');
  setVal('s-max-single', s.POLYMARKET_MAX_SINGLE_TRADE);
  setVal('s-dry-starting-balance', s.POLYMARKET_DRY_RUN_INITIAL_BALANCE);
  setVal('s-max-daily', s.POLYMARKET_MAX_DAILY_TRADE);
  setVal('s-min-usdc', s.POLYMARKET_MIN_BALANCE_USDC);
  setVal('s-min-matic', s.POLYMARKET_MIN_BALANCE_MATIC);
  setVal('s-timeout', s.POLYMARKET_REQUEST_TIMEOUT);
  setVal('s-poll-attempts', s.POLYMARKET_POLL_ATTEMPTS);
  setVal('s-poll-delay', s.POLYMARKET_POLL_DELAY_SECONDS);
  setVal('s-insider-lookback', s.POLYMARKET_INSIDER_LOOKBACK_HOURS);
  setVal('s-insider-max-trades', s.POLYMARKET_INSIDER_MAX_TRADES);
  setVal('s-insider-min-group', s.POLYMARKET_INSIDER_MIN_GROUP_USDC);
  setVal('s-insider-top-groups', s.POLYMARKET_INSIDER_TOP_GROUPS);
  setVal('s-insider-output-limit', s.POLYMARKET_INSIDER_OUTPUT_LIMIT);
  setVal('s-insider-min-remaining', s.POLYMARKET_INSIDER_MIN_REMAINING_MINUTES);
  setCheck('s-insider-include-expired', s.POLYMARKET_INSIDER_INCLUDE_EXPIRED);
  setCheck('s-insider-gamma', s.POLYMARKET_INSIDER_GAMMA_LOOKUP);
  setVal('s-insider-event-window', s.POLYMARKET_INSIDER_EVENT_WINDOW_HOURS);
  setVal('s-insider-fast-window', s.POLYMARKET_INSIDER_FAST_EVENT_WINDOW_MINUTES);
  setVal('s-insider-concentration', s.POLYMARKET_INSIDER_DIRECTIONAL_CONCENTRATION_MIN);
  setVal('s-insider-low-trades', s.POLYMARKET_INSIDER_LOW_HISTORY_MAX_TRADES);
  setVal('s-insider-low-markets', s.POLYMARKET_INSIDER_LOW_HISTORY_MAX_MARKETS);
  setVal('s-insider-abnormal-usdc', s.POLYMARKET_INSIDER_ABNORMAL_MIN_USDC);
  setVal('s-insider-abnormal-mult', s.POLYMARKET_INSIDER_ABNORMAL_MEDIAN_MULTIPLIER);
  setVal('s-insider-coord-addrs', s.POLYMARKET_INSIDER_COORDINATION_MIN_ADDRESSES);
  setVal('s-insider-coord-window', s.POLYMARKET_INSIDER_COORDINATION_WINDOW_MINUTES);
  setVal('s-insider-price-range', s.POLYMARKET_INSIDER_PRICE_RANGE_MIN);
  setVal('s-insider-price-push', s.POLYMARKET_INSIDER_PRICE_PUSH_MIN);
  setVal('s-insider-cold-prior', s.POLYMARKET_INSIDER_COLD_PRIOR_MAX_USDC);
  setVal('s-insider-cold-recent', s.POLYMARKET_INSIDER_COLD_RECENT_MIN_USDC);
}

function collectSettings() {
  const getVal = id => { const el = document.getElementById(id); return el ? el.value : undefined; };
  const getCheck = id => { const el = document.getElementById(id); return el ? (el.checked ? '1' : '0') : undefined; };
  return {
    POLYMARKET_DRY_RUN: getCheck('s-dry-run'),
    POLYMARKET_DRY_RUN_PERSIST: getCheck('s-dry-run-persist'),
    POLYMARKET_WALLET_ADDRESS: getVal('s-wallet-address').trim(),
    POLYMARKET_FUNDER_ADDRESS: getVal('s-funder-address').trim(),
    POLYGON_RPC_URL: getVal('s-rpc-url').trim(),
    POLYMARKET_SIGNATURE_TYPE: getVal('s-sig-type'),
    POLYMARKET_CLOB_API_KEY: getVal('s-clob-api-key').trim(),
    POLYMARKET_CLOB_API_SECRET: getVal('s-clob-api-secret').trim(),
    POLYMARKET_CLOB_API_PASSPHRASE: getVal('s-clob-api-passphrase').trim(),
    POLYMARKET_MAX_SINGLE_TRADE: getVal('s-max-single'),
    POLYMARKET_DRY_RUN_INITIAL_BALANCE: getVal('s-dry-starting-balance'),
    POLYMARKET_MAX_DAILY_TRADE: getVal('s-max-daily'),
    POLYMARKET_MIN_BALANCE_USDC: getVal('s-min-usdc'),
    POLYMARKET_MIN_BALANCE_MATIC: getVal('s-min-matic'),
    POLYMARKET_REQUEST_TIMEOUT: getVal('s-timeout'),
    POLYMARKET_POLL_ATTEMPTS: getVal('s-poll-attempts'),
    POLYMARKET_POLL_DELAY_SECONDS: getVal('s-poll-delay'),
    POLYMARKET_INSIDER_LOOKBACK_HOURS: getVal('s-insider-lookback'),
    POLYMARKET_INSIDER_MAX_TRADES: getVal('s-insider-max-trades'),
    POLYMARKET_INSIDER_MIN_GROUP_USDC: getVal('s-insider-min-group'),
    POLYMARKET_INSIDER_TOP_GROUPS: getVal('s-insider-top-groups'),
    POLYMARKET_INSIDER_OUTPUT_LIMIT: getVal('s-insider-output-limit'),
    POLYMARKET_INSIDER_MIN_REMAINING_MINUTES: getVal('s-insider-min-remaining'),
    POLYMARKET_INSIDER_INCLUDE_EXPIRED: getCheck('s-insider-include-expired'),
    POLYMARKET_INSIDER_GAMMA_LOOKUP: getCheck('s-insider-gamma'),
    POLYMARKET_INSIDER_EVENT_WINDOW_HOURS: getVal('s-insider-event-window'),
    POLYMARKET_INSIDER_FAST_EVENT_WINDOW_MINUTES: getVal('s-insider-fast-window'),
    POLYMARKET_INSIDER_DIRECTIONAL_CONCENTRATION_MIN: getVal('s-insider-concentration'),
    POLYMARKET_INSIDER_LOW_HISTORY_MAX_TRADES: getVal('s-insider-low-trades'),
    POLYMARKET_INSIDER_LOW_HISTORY_MAX_MARKETS: getVal('s-insider-low-markets'),
    POLYMARKET_INSIDER_ABNORMAL_MIN_USDC: getVal('s-insider-abnormal-usdc'),
    POLYMARKET_INSIDER_ABNORMAL_MEDIAN_MULTIPLIER: getVal('s-insider-abnormal-mult'),
    POLYMARKET_INSIDER_COORDINATION_MIN_ADDRESSES: getVal('s-insider-coord-addrs'),
    POLYMARKET_INSIDER_COORDINATION_WINDOW_MINUTES: getVal('s-insider-coord-window'),
    POLYMARKET_INSIDER_PRICE_RANGE_MIN: getVal('s-insider-price-range'),
    POLYMARKET_INSIDER_PRICE_PUSH_MIN: getVal('s-insider-price-push'),
    POLYMARKET_INSIDER_COLD_PRIOR_MAX_USDC: getVal('s-insider-cold-prior'),
    POLYMARKET_INSIDER_COLD_RECENT_MIN_USDC: getVal('s-insider-cold-recent'),
    POLYMARKET_WALLET_MNEMONIC: getVal('s-mnemonic').trim(),
  };
}

function showSettingsMsg(msg, type = '') {
  const el = document.getElementById('settings-msg');
  el.textContent = msg;
  el.className = `settings-msg ${type}`;
  setTimeout(() => { if (el.textContent === msg) el.textContent = ''; }, 5000);
}

async function saveSettings() {
  showSettingsMsg('正在保存...', '');
  try {
    const token = document.getElementById('s-admin-token').value.trim();
    const resp = await fetch('/api/trading-settings', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        ...(token ? { 'X-Admin-Token': token } : {}),
      },
      body: JSON.stringify({
        settings: collectSettings(),
        clear_wallet_mnemonic: document.getElementById('s-clear-mnemonic').checked,
        clear_clob_credentials: document.getElementById('s-clear-clob-creds').checked,
        confirm_live: document.getElementById('s-live-confirm').value.trim(),
      }),
    });
    const result = await resp.json();
    if (!resp.ok || !result.success) {
      const blockers = (result.live_blockers || []).join('；');
      showSettingsMsg(`保存失败: ${result.error || resp.status}${blockers ? ' | ' + blockers : ''}`, 'error');
      return;
    }
    document.getElementById('s-mnemonic').value = '';
    document.getElementById('s-clear-mnemonic').checked = false;
    document.getElementById('s-clob-api-key').value = '';
    document.getElementById('s-clob-api-secret').value = '';
    document.getElementById('s-clob-api-passphrase').value = '';
    document.getElementById('s-clear-clob-creds').checked = false;
    showSettingsMsg(result.message || '已保存', 'success');
    state.settings = result;
    renderLiveControl(result);
    populateSettings(result.settings || {});
  } catch (err) {
    showSettingsMsg(`保存失败: ${err.message}`, 'error');
  }
}

function renderWalletTestResult(result) {
  const box = document.getElementById('wallet-test-result');
  const checks = result.checks || [];
  box.innerHTML = `
    <div class="test-result-card ${result.success ? 'pass' : 'fail'}">
      <div class="test-result-title">
        <span class="badge ${result.success ? 'badge-follow' : 'badge-skip'}">${result.success ? '通过' : '失败'}</span>
        <h4>${result.success ? '钱包配置测试通过' : '钱包配置测试未通过'}</h4>
      </div>
      <p style="font-size:12px;color:var(--text-muted);margin-bottom:12px">
        RPC: ${escapeHtml(result.rpc?.url_used || '未连接')} | chain ${escapeHtml(result.rpc?.chain_id || '--')}
        | USDC: ${escapeHtml(result.balances?.usdc ?? '未知')} | MATIC: ${escapeHtml(result.balances?.matic ?? '未知')}
      </p>
      <div class="test-checks">
        ${checks.map(c => `
          <div class="test-check">
            <div class="test-check-name">${c.ok ? '✓' : '✗'} ${escapeHtml(c.name)}</div>
            <div class="test-check-detail">${escapeHtml(c.detail)}</div>
          </div>
        `).join('')}
      </div>
    </div>
  `;
}

async function testWallet() {
  document.getElementById('wallet-test-result').innerHTML = '<div class="text-muted">正在测试...</div>';
  try {
    const token = document.getElementById('s-admin-token').value.trim();
    const resp = await fetch('/api/test-wallet', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        ...(token ? { 'X-Admin-Token': token } : {}),
      },
      body: JSON.stringify({ settings: collectSettings() }),
    });
    const result = await resp.json();
    renderWalletTestResult(result);
  } catch (err) {
    document.getElementById('wallet-test-result').innerHTML = `<div class="text-danger">测试失败: ${escapeHtml(err.message)}</div>`;
  }
}

// ──────────────────────────────────────────────
// Data Fetching
// ──────────────────────────────────────────────
async function fetchOpportunities() {
  try {
    const response = await fetch('/api/opportunities', { cache: 'no-store' });
    if (!response.ok) throw new Error(`opportunity request failed: ${response.status}`);
    state.payload = await response.json();
    state.opportunities = state.payload?.opportunities || [];
    renderSystemControl(state.payload?.system_control || null);
    renderLiveControl(state.payload?.trading_settings || null);

    // Update sidebar mode badge
    const wallet = state.payload?.wallet || {};
    const modeBadge = document.getElementById('mode-badge');
    if (modeBadge && !(state.control && state.control.paused)) {
      modeBadge.textContent = wallet.mode === 'live' ? 'LIVE' : 'dry-run';
      modeBadge.className = `mode-badge ${wallet.mode === 'live' ? 'live' : 'dry-run'}`;
    }

    // Update sidebar last-updated
    document.getElementById('last-updated').textContent = `更新于 ${new Date().toLocaleTimeString('zh-CN')}`;

    renderPositions();
    if ((window.location.hash.replace('#', '') || 'insider') === 'live-positions') {
      loadLivePositions();
    }
  } catch (err) {
    console.error('Fetch error:', err);
  }
}

// ──────────────────────────────────────────────
// Events
// ──────────────────────────────────────────────
function wireEvents() {
  // Refresh button
  document.getElementById('refresh-btn').addEventListener('click', () => {
    fetchOpportunities();
    if ((window.location.hash.replace('#', '') || 'insider') === 'insider') loadInsiderSignals();
    if ((window.location.hash.replace('#', '') || 'insider') === 'live-positions') loadLivePositions();
  });
  document.getElementById('pause-trading-btn')?.addEventListener('click', () => postSystemControl('pause'));
  document.getElementById('resume-trading-btn')?.addEventListener('click', () => postSystemControl('resume'));
  document.getElementById('enable-live-btn')?.addEventListener('click', () => postLiveControl('enable'));
  document.getElementById('disable-live-btn')?.addEventListener('click', () => postLiveControl('disable'));
  document.getElementById('liquidate-live-btn')?.addEventListener('click', () => postLiveLiquidation());

  // Search
  document.getElementById('search-input')?.addEventListener('input', (e) => {
    state.search = e.target.value;
    renderOpportunities();
  });

  // Filter
  document.getElementById('filter-decision')?.addEventListener('change', (e) => {
    state.filter = e.target.value;
    renderOpportunities();
  });

  // Sort headers
  document.querySelectorAll('.data-table th[data-sort]').forEach(th => {
    th.addEventListener('click', () => {
      const key = th.dataset.sort;
      if (state.sort.key === key) {
        state.sort.dir = state.sort.dir === 'asc' ? 'desc' : 'asc';
      } else {
        state.sort.key = key;
        state.sort.dir = key === 'market' ? 'asc' : 'desc';
      }
      renderOpportunities();
    });
  });

  // Detail close
  document.getElementById('detail-close')?.addEventListener('click', () => {
    state.selectedId = null;
    renderOpportunities();
    renderDetail();
  });

  // Export CSV
  document.getElementById('export-csv')?.addEventListener('click', () => {
    const rows = getFilteredOpportunities();
    if (!rows.length) return;
    const headers = ['market', 'decision', 'follow_edge', 'follow_confidence', 'total_usdc', 'latest_hours_ago', 'distinct_addresses'];
    const csv = [headers.join(','), ...rows.map(r => headers.map(h => `"${(r[h] ?? '').toString().replace(/"/g, '""')}"`).join(','))].join('\n');
    const blob = new Blob(['\uFEFF' + csv], { type: 'text/csv;charset=utf-8' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = `opportunities_${new Date().toISOString().slice(0, 10)}.csv`;
    a.click();
    URL.revokeObjectURL(url);
  });

  // Settings
  document.getElementById('btn-save-settings').addEventListener('click', saveSettings);
  document.getElementById('btn-test-wallet').addEventListener('click', testWallet);

  // Keyboard navigation
  document.addEventListener('keydown', (e) => {
    if (e.key === 'Escape' && state.selectedId) {
      state.selectedId = null;
      renderOpportunities();
      renderDetail();
    }
    if (e.key === 'ArrowDown' && document.activeElement?.closest('.table-wrap')) {
      e.preventDefault();
      const rows = document.querySelectorAll('#opp-tbody tr');
      const current = [...rows].findIndex(r => r.classList.contains('selected'));
      const next = current < rows.length - 1 ? current + 1 : 0;
      if (rows[next]) rows[next].click();
    }
    if (e.key === 'ArrowUp' && document.activeElement?.closest('.table-wrap')) {
      e.preventDefault();
      const rows = document.querySelectorAll('#opp-tbody tr');
      const current = [...rows].findIndex(r => r.classList.contains('selected'));
      const prev = current > 0 ? current - 1 : rows.length - 1;
      if (rows[prev]) rows[prev].click();
    }
  });
}

// ──────────────────────────────────────────────
// Init
// ──────────────────────────────────────────────
(function init() {
  initRouting();
  wireEvents();
  fetchOpportunities();
  window.setInterval(() => {
    fetchOpportunities();
    if ((window.location.hash.replace('#', '') || 'insider') === 'insider') loadInsiderSignals();
  }, 60000);
})();
