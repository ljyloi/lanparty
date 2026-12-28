function $(id) {
  return document.getElementById(id);
}

function backend() {
  return window.go.main.App;
}

function value(id) {
  const el = $(id);
  return el ? el.value.trim() : '';
}

function rawValue(id) {
  const el = $(id);
  return el ? el.value : '';
}

function errorText(err) {
  if (!err) return '未知错误';
  if (typeof err === 'string') return err;
  if (err.message) return err.message;
  return JSON.stringify(err);
}

let toastTimer = null;
function toast(message, ok) {
  const el = $('toast');
  if (!el) return;
  el.textContent = message;
  el.classList.toggle('ok', !!ok);
  el.hidden = false;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(function () { el.hidden = true; }, ok ? 2600 : 5600);
}

const eventLogEntries = [];

async function copyText(text, label, customToast) {
  if (!text) return;
  try {
    if (navigator.clipboard && navigator.clipboard.writeText) {
      await navigator.clipboard.writeText(text);
    } else {
      const ta = document.createElement('textarea');
      ta.value = text;
      ta.style.position = 'fixed';
      ta.style.opacity = '0';
      document.body.appendChild(ta);
      ta.select();
      document.execCommand('copy');
      document.body.removeChild(ta);
    }
    if (customToast) {
      toast(customToast, true);
    } else {
      const preview = text.indexOf('\n') >= 0 ? '' : ('：' + text);
      toast('已复制 ' + label + preview, true);
    }
  } catch (err) {
    toast('复制失败：' + errorText(err));
  }
}

function addLog(tag, message) {
  const log = $('eventLog');
  const tsText = new Date().toLocaleTimeString('en-GB', { hour12: false });
  const kind = (tag || 'sys').toLowerCase();

  if (log) {
    const li = document.createElement('li');

    const ts = document.createElement('span');
    ts.className = 'ts';
    ts.textContent = tsText;

    const badge = document.createElement('span');
    badge.className = 'tag ' + kind;
    badge.textContent = '[' + kind.toUpperCase() + ']';

    const body = document.createElement('span');
    body.textContent = message;

    li.appendChild(ts);
    li.appendChild(badge);
    li.appendChild(body);
    log.prepend(li);
    while (log.children.length > 120) {
      log.removeChild(log.lastChild);
    }
  }

  eventLogEntries.unshift(tsText + ' [' + kind.toUpperCase() + '] ' + message);
  if (eventLogEntries.length > 120) {
    eventLogEntries.length = 120;
  }
  const latest = $('eventLogLatest');
  if (latest) {
    const summary = '[' + kind.toUpperCase() + '] ' + message;
    latest.textContent = summary;
    latest.title = tsText + ' ' + summary;
  }
}

let eventLogExpanded = false;
let eventLogUserToggled = false;
function setEventLogExpanded(expanded) {
  eventLogExpanded = !!expanded;
  const panel = $('eventLogPanel');
  const list = $('eventLog');
  const btn = $('toggleEventLog');
  if (panel) panel.classList.toggle('collapsed', !eventLogExpanded);
  if (list) list.hidden = !eventLogExpanded;
  if (btn) btn.textContent = eventLogExpanded ? '收起' : '展开';
}

/* Theme management: dark / light / auto (1-click icon cycle) */
const themeMedia = window.matchMedia ? window.matchMedia('(prefers-color-scheme: light)') : null;
const themeOrder = ['dark', 'light', 'auto'];
const themeLabels = { dark: '深色主题', light: '浅色主题', auto: '跟随系统' };
let themePreference = 'auto';

function resolveTheme(pref) {
  if (pref === 'light' || pref === 'dark') return pref;
  return (themeMedia && themeMedia.matches) ? 'light' : 'dark';
}

function applyTheme(pref) {
  themePreference = themeLabels[pref] ? pref : 'auto';
  const actual = resolveTheme(themePreference);
  document.documentElement.setAttribute('data-theme', actual);

  if ($('themeIconDark')) $('themeIconDark').hidden = (themePreference !== 'dark');
  if ($('themeIconLight')) $('themeIconLight').hidden = (themePreference !== 'light');
  if ($('themeIconAuto')) $('themeIconAuto').hidden = (themePreference !== 'auto');

  const btn = $('themeToggleBtn');
  if (btn) {
    const next = themeOrder[(themeOrder.indexOf(themePreference) + 1) % themeOrder.length];
    const tip = '当前：' + themeLabels[themePreference] + '（点击切换至' + themeLabels[next] + '）';
    btn.title = tip;
    btn.setAttribute('aria-label', tip);
  }
  try {
    localStorage.setItem('lanparty.theme', themePreference);
  } catch (_) {}
  renderTopology(currentMembers);
}

function initTheme() {
  let saved = 'auto';
  try {
    saved = localStorage.getItem('lanparty.theme') || 'auto';
  } catch (_) {}
  applyTheme(saved);
  const btn = $('themeToggleBtn');
  if (btn) {
    btn.addEventListener('click', function () {
      const next = themeOrder[(themeOrder.indexOf(themePreference) + 1) % themeOrder.length];
      applyTheme(next);
      toast('已切换至' + themeLabels[next], true);
    });
  }
  if (themeMedia && themeMedia.addEventListener) {
    themeMedia.addEventListener('change', function () {
      if (themePreference === 'auto') applyTheme('auto');
    });
  }
}

/* Navigation & view state */
let activeView = 'session';
let currentMembers = [];
let currentStatus = {};
let signalingProbeState = {
  checking: false,
  connected: false,
  unconfigured: false,
  disconnectedByUser: false,
  latencyMs: 0,
  serverUrl: '',
  error: ''
};
let signalingReqSeq = 0;
let lastNetworkResult = null;
let cachedRooms = [];
let pendingPasswordRoom = null;

function getViewMeta(name) {
  if (name === 'session') {
    if (currentStatus && currentStatus.running) {
      const code = currentStatus.room_code ? (' #' + currentStatus.room_code) : '';
      const isMesh = currentTopologyMode() === 'mesh';
      return {
        title: '房间' + code + ' · 联机工作台',
        subtitle: isMesh
          ? '网状全互联 Mesh 虚拟局域网 · 实时路径与拓扑遥测'
          : '星形 Star 虚拟局域网 · 实时路径与拓扑遥测'
      };
    }
    return {
      title: '联机大厅',
      subtitle: '自动连接信令并检测本机网络 · 大厅内创建或加入房间后建立虚拟局域网'
    };
  }
  return {
    title: '网络体检',
    subtitle: '双栈 UDP Echo / STUN 探测、代理 TUN 绕过与运行环境自检'
  };
}

function updateTopHeading() {
  const meta = getViewMeta(activeView);
  $('viewHeading').textContent = meta.title;
  $('viewSubtitle').textContent = meta.subtitle;
}

function switchView(name) {
  activeView = (name === 'diagnostics') ? 'diagnostics' : 'session';
  ['session', 'diagnostics'].forEach(function (key) {
    const el = $('view-' + key);
    if (el) el.hidden = (key !== activeView);
  });
  document.querySelectorAll('.nav-item[data-view]').forEach(function (btn) {
    btn.classList.toggle('active', btn.dataset.view === activeView);
  });
  updateTopHeading();
}

let settingsModalSnapshot = null;

function showSettingsModal() {
  const modal = $('settingsModal');
  if (!modal) return;
  settingsModalSnapshot = {
    serverUrl: $('serverUrl') ? $('serverUrl').value : '',
    groupSecret: $('groupSecret') ? $('groupSecret').value : '',
    playerName: $('playerName') ? $('playerName').value : '',
    relayAddr: $('relayAddr') ? $('relayAddr').value : '',
    relayOnly: $('relayOnly') ? $('relayOnly').checked : false
  };
  renderServerProfiles();
  modal.hidden = false;
  if ($('serverUrl') && !$('serverUrl').value.trim()) {
    setTimeout(function () { $('serverUrl').focus(); }, 30);
  }
}

function hideSettingsModal(revert) {
  const modal = $('settingsModal');
  if (revert && settingsModalSnapshot) {
    if ($('serverUrl')) $('serverUrl').value = settingsModalSnapshot.serverUrl;
    if ($('groupSecret')) $('groupSecret').value = settingsModalSnapshot.groupSecret;
    if ($('playerName')) $('playerName').value = settingsModalSnapshot.playerName;
    if ($('relayAddr')) $('relayAddr').value = settingsModalSnapshot.relayAddr;
    if ($('relayOnly')) $('relayOnly').checked = settingsModalSnapshot.relayOnly;
    renderServerProfiles();
  }
  settingsModalSnapshot = null;
  if (modal) modal.hidden = true;
}

function portValue(id) {
  const raw = value(id);
  if (!raw) return 0;
  const port = Number(raw);
  if (!Number.isInteger(port) || port < 0 || port > 65535) {
    throw new Error('游戏端口必须是 0 到 65535 的整数');
  }
  return port;
}

function baseRequest() {
  return {
    server_url: value('serverUrl'),
    relay_addr: value('relayAddr'),
    group_secret: rawValue('groupSecret'),
    player_name: value('playerName'),
    disable_direct: $('relayOnly').checked
  };
}

function cell(row, text, cls) {
  const td = document.createElement('td');
  td.textContent = text || '-';
  if (cls) td.className = cls;
  row.appendChild(td);
  return td;
}

function displayServerHost(urlStr) {
  if (!urlStr) return '-';
  try {
    const u = new URL(urlStr);
    return u.host || urlStr;
  } catch (_) {
    return urlStr;
  }
}

/* Preflight checks & version status */
let currentVersionLabel = '';
let latestUpdateInfo = null;
let lastPreflightRes = null;

function renderPreflightTable(res) {
  const tbody = $('preflightTableBody');
  if (!tbody || !res) return;
  tbody.textContent = '';
  const permHint = res.platform === 'windows'
    ? '需要以管理员身份运行'
    : (res.platform === 'darwin' ? '需要 root / sudo 权限创建 utun 网卡并配置路由' : '需要 root 或 CAP_NET_ADMIN');
  const driverHint = res.platform === 'windows'
    ? '需同目录放置官方签名 wintun.dll (amd64)'
    : (res.platform === 'darwin' ? '使用 macOS 内置 utun 驱动（无需额外安装）' : '依赖内核 /dev/net/tun');

  let verStatus = currentVersionLabel || 'dev';
  let verTier = 'self';
  let verHint = '点击右上角「检查更新」获取最新正式版';
  if (latestUpdateInfo) {
    const curVer = latestUpdateInfo.current_version || '';
    if (latestUpdateInfo.has_update) {
      verStatus = '发现 ' + latestUpdateInfo.latest_version;
      verTier = 'v6';
      verHint = '当前 ' + (currentVersionLabel || curVer) + ' · 点击顶部更新徽章前往下载';
    } else if (latestUpdateInfo.latest_version) {
      verStatus = currentVersionLabel || curVer || 'dev';
      const isDev = !curVer || curVer === 'dev';
      const isLatest = !isDev && curVer === latestUpdateInfo.latest_version;
      verTier = isLatest ? 'lan' : 'self';
      if (isLatest) {
        verHint = '最新正式版：' + latestUpdateInfo.latest_version + '（已是最新）';
      } else if (isDev) {
        verHint = '当前为开发版 · 最新正式版：' + latestUpdateInfo.latest_version;
      } else {
        verHint = '最新正式版：' + latestUpdateInfo.latest_version;
      }
    }
  }

  const rows = [
    ['客户端版本', verStatus, verHint, verTier],
    ['运行平台', res.platform || '-', '虚拟网卡 MTU 1280 · 子网 10.10.0.0/24', 'self'],
    ['网络配置权限', res.is_elevated ? '已就绪' : '缺少权限', permHint, res.is_elevated ? 'lan' : 'relay'],
    ['虚拟网卡驱动', res.wintun_found ? '已就绪' : '缺失', driverHint, res.wintun_found ? 'lan' : 'relay']
  ];
  rows.forEach(function (r) {
    const tr = document.createElement('tr');
    cell(tr, r[0]);
    const td = document.createElement('td');
    const tag = document.createElement('span');
    tag.className = 'path-tag ' + r[3];
    tag.textContent = r[1];
    td.appendChild(tag);
    tr.appendChild(td);
    cell(tr, r[2], 'muted wrap-cell');
    tbody.appendChild(tr);
  });
}

async function refreshPreflight() {
  try {
    const res = await backend().Preflight();
    lastPreflightRes = res;
    const banner = $('preflightBanner');
    const list = $('preflightList');
    list.textContent = '';
    if (!res || !res.warnings || res.warnings.length === 0) {
      banner.hidden = true;
    } else {
      res.warnings.forEach(function (w) {
        const li = document.createElement('li');
        li.textContent = w;
        list.appendChild(li);
      });
      banner.hidden = false;
    }
    renderPreflightTable(res);
  } catch (_) {}
}

/* Hub-and-Spoke SVG Topology Visualizer */
function svgEl(tag, attrs) {
  const el = document.createElementNS('http://www.w3.org/2000/svg', tag);
  if (attrs) {
    Object.keys(attrs).forEach(function (k) {
      el.setAttribute(k, String(attrs[k]));
    });
  }
  return el;
}

function tierColor(tier) {
  const style = getComputedStyle(document.documentElement);
  switch (tier) {
    case 'lan': return style.getPropertyValue('--ok').trim() || '#10b981';
    case 'v6': return style.getPropertyValue('--v6').trim() || '#38bdf8';
    case 'v4': return style.getPropertyValue('--v4').trim() || '#14b8a6';
    case 'relay': return style.getPropertyValue('--warn').trim() || '#f59e0b';
    default: return style.getPropertyValue('--hub').trim() || '#64748b';
  }
}

let topologySwitchPending = false;

function currentTopologyMode() {
  return (currentStatus && currentStatus.topology_mode === 'mesh') ? 'mesh' : 'star';
}

function isLocalRoomOwner() {
  if (!currentStatus || !currentStatus.running) return false;
  if (typeof currentStatus.is_owner === 'boolean') return currentStatus.is_owner;
  return currentStatus.role === 'host';
}

let ownerTransferPending = false;
let roomLockPending = false;
let moderationPending = false;

function serverSupportsDynamicTopology() {
  return !!(currentStatus && Number(currentStatus.topology_rev) > 0);
}

function syncMemberRoleButtonsDisabled() {
  const disabled = !!(topologySwitchPending || ownerTransferPending);
  document.querySelectorAll('.member-role-btn').forEach(function (btn) {
    btn.disabled = disabled;
  });
  document.querySelectorAll('.member-mod-btn').forEach(function (btn) {
    btn.disabled = !!moderationPending;
  });
}

function renderRoomLockControl() {
  const running = !!(currentStatus && currentStatus.running);
  const isOwner = isLocalRoomOwner();
  const locked = !!(currentStatus && currentStatus.room_locked);
  const btn = $('roomLockToggleBtn');
  const badge = $('roomLockBadge');

  if (btn) {
    const showBtn = running && isOwner;
    btn.hidden = !showBtn;
    if (showBtn) {
      btn.textContent = locked ? '🔒 已锁定' : '🔓 开放加入';
      btn.classList.toggle('locked', locked);
      btn.disabled = !!roomLockPending;
      btn.title = locked
        ? '点击解锁房间，恢复允许新成员加入'
        : '点击锁定房间，禁止新成员加入（断线重连成员仍可恢复）';
    }
  }
  if (badge) {
    badge.hidden = !(running && !isOwner && locked);
  }
}

function renderTopologyControls() {
  const running = !!(currentStatus && currentStatus.running);
  const mode = currentTopologyMode();
  const isOwner = isLocalRoomOwner();
  const topoSupported = serverSupportsDynamicTopology();
  const busy = topologySwitchPending || ownerTransferPending;
  const starBtn = $('topoModeStarBtn');
  const meshBtn = $('topoModeMeshBtn');
  const hubWrap = $('topoHubPickerWrap');
  const hubSelect = $('topoHubSelect');
  const hint = $('topoControlHint');
  const tip = $('topoMeshTipBanner');
  const kicker = $('topoPanelKicker');

  if (kicker) {
    kicker.textContent = mode === 'mesh' ? 'FULL MESH · P2P' : 'STAR · HUB + /32';
  }
  if (starBtn) {
    starBtn.classList.toggle('active', mode !== 'mesh');
    starBtn.disabled = !running || !isOwner || !topoSupported || busy;
  }
  if (meshBtn) {
    meshBtn.classList.toggle('active', mode === 'mesh');
    meshBtn.disabled = !running || !isOwner || !topoSupported || busy;
  }
  if (hint) {
    if (running && isOwner && !topoSupported) {
      hint.textContent = '当前信令服务端版本较旧（v0.6.x），升级服务端至 v0.7.0+ 后支持热切拓扑与房主转让';
      hint.hidden = false;
    } else if (running && !isOwner) {
      hint.textContent = '仅当前房主可切换星形/网状拓扑或指定转发中心';
      hint.hidden = false;
    } else {
      hint.hidden = true;
    }
  }

  const onlineMembers = (currentMembers || []).filter(function (m) { return m.online && m.peer_id; });
  if (hubWrap && hubSelect) {
    const showHubPicker = running && isOwner && topoSupported && mode === 'star' && onlineMembers.length > 0;
    hubWrap.hidden = !showHubPicker;
    if (showHubPicker) {
      const currentHubID = (currentStatus && currentStatus.hub_peer_id) ||
        ((onlineMembers.find(function (m) { return m.is_hub; }) || {}).peer_id) || '';
      const prevHTML = hubSelect.dataset.renderSig || '';
      const sig = onlineMembers.map(function (m) { return m.peer_id + ':' + m.player_name + ':' + (m.is_hub ? '1' : '0'); }).join('|') + '=>' + currentHubID;
      if (sig !== prevHTML) {
        hubSelect.textContent = '';
        onlineMembers.forEach(function (m) {
          const opt = document.createElement('option');
          opt.value = String(m.peer_id);
          opt.textContent = (m.player_name || 'Player') + (m.is_self ? ' (我)' : '') + ' (' + (m.virtual_ip || '-') + ')';
          if (String(m.peer_id) === String(currentHubID)) opt.selected = true;
          hubSelect.appendChild(opt);
        });
        hubSelect.dataset.renderSig = sig;
      }
      hubSelect.value = String(currentHubID);
      hubSelect.disabled = busy;
    }
  }

  if (tip) {
    tip.hidden = !(running && mode === 'mesh' && (currentMembers || []).length > 8);
  }
  renderRoomLockControl();
  syncMemberRoleButtonsDisabled();
}

async function toggleRoomLock() {
  if (!isLocalRoomOwner()) {
    toast('只有当前房主才能锁定或解锁房间');
    return;
  }
  if (roomLockPending) return;
  const nextLocked = !(currentStatus && currentStatus.room_locked);
  roomLockPending = true;
  renderRoomLockControl();
  try {
    await backend().SetRoomLocked(nextLocked);
  } catch (err) {
    toast(errorText(err));
  } finally {
    setTimeout(function () {
      roomLockPending = false;
      renderRoomLockControl();
    }, 300);
  }
}

async function kickRoomMember(peerID, playerName) {
  if (!isLocalRoomOwner()) {
    toast('只有当前房主才能移出房间成员');
    return;
  }
  if (moderationPending) return;
  const ok = window.confirm('确定将「' + (playerName || '该成员') + '」移出房间吗？\n移出后将立即断开其虚拟局域网连接与房间语音。');
  if (!ok) return;
  moderationPending = true;
  syncMemberRoleButtonsDisabled();
  try {
    await backend().KickRoomMember(String(peerID), '');
    toast('已发送移出请求：' + (playerName || '该成员'), true);
  } catch (err) {
    toast(errorText(err));
  } finally {
    setTimeout(function () {
      moderationPending = false;
      syncMemberRoleButtonsDisabled();
    }, 300);
  }
}

async function toggleVoiceMemberMute(peerID, playerName, nextMuted) {
  if (!isLocalRoomOwner()) {
    toast('只有当前房主才能对房间语音成员禁麦/解禁');
    return;
  }
  if (moderationPending) return;
  moderationPending = true;
  syncMemberRoleButtonsDisabled();
  try {
    await backend().SetVoiceMemberMuted(String(peerID), !!nextMuted);
    toast((nextMuted ? '已发送禁麦请求：' : '已发送解禁请求：') + (playerName || '该成员'), true);
  } catch (err) {
    toast(errorText(err));
  } finally {
    setTimeout(function () {
      moderationPending = false;
      syncMemberRoleButtonsDisabled();
    }, 250);
  }
}

async function switchRoomTopology(mode, hubPeerID) {
  if (!isLocalRoomOwner()) {
    toast('只有当前房主才能切换房间网络拓扑');
    return;
  }
  if (!serverSupportsDynamicTopology()) {
    toast('当前信令服务端版本较旧，不支持动态拓扑切换（请升级服务端至 v0.7.0+）');
    return;
  }
  if (topologySwitchPending || ownerTransferPending) return;
  topologySwitchPending = true;
  renderTopologyControls();
  try {
    await backend().SetRoomTopology(mode, hubPeerID ? String(hubPeerID) : '');
    if (mode === 'mesh') {
      toast('已请求热切换为网状 Mesh（全员直连）', true);
    } else if (hubPeerID) {
      const target = (currentMembers || []).find(function (m) { return String(m.peer_id) === String(hubPeerID); });
      toast('已请求将星形转发中心切换为 ' + (target ? target.player_name : '指定成员'), true);
    } else {
      toast('已请求热切换为星形 Star 拓扑（自动优选中心）', true);
    }
  } catch (err) {
    toast(errorText(err));
  } finally {
    setTimeout(function () {
      topologySwitchPending = false;
      renderTopologyControls();
    }, 420);
  }
}

async function transferRoomOwnerTo(peerID, playerName) {
  if (!isLocalRoomOwner()) {
    toast('只有当前房主才能转让房主权限');
    return;
  }
  if (!serverSupportsDynamicTopology()) {
    toast('当前信令服务端版本较旧，不支持房主转让（请升级服务端至 v0.7.0+）');
    return;
  }
  if (ownerTransferPending || topologySwitchPending) return;
  const ok = window.confirm('确定将房主权限转让给「' + (playerName || '该成员') + '」吗？\n转让后对方将获得切换拓扑与管理房间的权限，现有连接不会中断。');
  if (!ok) return;
  ownerTransferPending = true;
  renderTopologyControls();
  try {
    await backend().TransferRoomOwner(String(peerID));
    toast('已发送房主转让请求给 ' + (playerName || '指定成员'), true);
  } catch (err) {
    toast(errorText(err));
  } finally {
    setTimeout(function () {
      ownerTransferPending = false;
      renderTopologyControls();
    }, 420);
  }
}

function renderTopology(members) {
  currentMembers = members || [];
  renderTopologyControls();

  const svg = $('topologySvg');
  if (!svg) return;
  svg.setAttribute('viewBox', '0 0 320 232');
  while (svg.firstChild) svg.removeChild(svg.firstChild);

  const mode = currentTopologyMode();
  svg.setAttribute('aria-label', mode === 'mesh' ? '网状全互联网络拓扑图' : '星形网络拓扑图');

  const style = getComputedStyle(document.documentElement);
  const cSurface = style.getPropertyValue('--surface').trim() || '#131822';
  const cBorder = style.getPropertyValue('--border-strong').trim() || '#313c50';
  const cText = style.getPropertyValue('--text').trim() || '#edf1f7';
  const cTextSec = style.getPropertyValue('--text-secondary').trim() || '#9aa8be';
  const cMuted = style.getPropertyValue('--text-muted').trim() || '#677389';
  const cOk = style.getPropertyValue('--ok').trim() || '#10b981';
  const cWarn = style.getPropertyValue('--warn').trim() || '#f59e0b';
  const cAccent = style.getPropertyValue('--accent').trim() || '#38bdf8';

  const cx = 160;
  const cy = 122;

  if (!currentMembers.length) {
    svg.appendChild(svgEl('circle', { cx: cx, cy: cy, r: 58, fill: 'none', stroke: cBorder, 'stroke-dasharray': '3 4', 'stroke-width': 1.2 }));
    svg.appendChild(svgEl('circle', { cx: cx, cy: cy, r: 22, fill: cSurface, stroke: cBorder, 'stroke-width': 1.5 }));
    const t1 = svgEl('text', { x: cx, y: cy + 4, 'text-anchor': 'middle', fill: cTextSec, 'font-size': 11, 'font-family': 'var(--font-mono)' });
    t1.textContent = mode === 'mesh' ? 'MESH' : 'HUB';
    svg.appendChild(t1);
    const t2 = svgEl('text', { x: cx, y: cy + 84, 'text-anchor': 'middle', fill: cTextSec, 'font-size': 12 });
    t2.textContent = '等待成员加入...';
    svg.appendChild(t2);
    return;
  }

  // FULL MESH MODE: circular ring with pairwise mesh chords and live RTT on self-incident edges
  if (mode === 'mesh') {
    const nCount = currentMembers.length;
    const rx = nCount <= 4 ? 102 : 108;
    const ry = nCount <= 4 ? 68 : 72;
    const startAngle = -Math.PI / 2;
    const ringNodes = currentMembers.map(function (m, i) {
      const angle = startAngle + (2 * Math.PI * i) / Math.max(nCount, 1);
      return {
        member: m,
        x: nCount === 1 ? cx : (cx + Math.cos(angle) * rx),
        y: nCount === 1 ? cy : (cy + Math.sin(angle) * ry)
      };
    });

    // Subtle background chords between remote peers
    for (let i = 0; i < ringNodes.length; i++) {
      for (let j = i + 1; j < ringNodes.length; j++) {
        const a = ringNodes[i];
        const b = ringNodes[j];
        if (a.member.is_self || b.member.is_self) continue;
        const bothOnline = a.member.online && b.member.online;
        svg.appendChild(svgEl('line', {
          x1: a.x, y1: a.y, x2: b.x, y2: b.y,
          stroke: cBorder,
          'stroke-width': 1,
          'stroke-opacity': bothOnline ? 0.42 : 0.18,
          'stroke-dasharray': bothOnline ? '' : '3 3'
        }));
      }
    }

    // Top-left mesh summary badge (avoids colliding with RTT pills on center/diagonal chords)
    if (nCount >= 2) {
      const meshLabel = svgEl('text', {
        x: 8, y: 14, 'text-anchor': 'start',
        fill: cTextSec, 'fill-opacity': 0.85,
        'font-size': 9.5, 'font-family': 'var(--font-mono)', 'font-weight': 700
      });
      meshLabel.textContent = 'FULL MESH · ' + (nCount * (nCount - 1) / 2) + ' 链路';
      svg.appendChild(meshLabel);
    }

    // Active self-incident mesh edges (live RTT & path color)
    const selfNode = ringNodes.find(function (n) { return n.member.is_self; });
    if (selfNode) {
      ringNodes.forEach(function (n) {
        if (n === selfNode) return;
        const m = n.member;
        const stroke = tierColor(m.path_tier);
        const attrs = {
          x1: selfNode.x, y1: selfNode.y, x2: n.x, y2: n.y,
          stroke: stroke,
          'stroke-width': 1.9,
          'stroke-opacity': m.online ? 0.92 : 0.4
        };
        if (m.path_tier === 'relay' || !m.online) attrs['stroke-dasharray'] = '4 3';
        const line = svgEl('line', attrs);
        const lineTip = svgEl('title', {});
        lineTip.textContent = (m.player_name || 'Player') + ' · ' + (m.path_kind || '-') + (m.has_rtt ? (' · ' + m.rtt_ms.toFixed(1) + 'ms') : '');
        line.appendChild(lineTip);
        svg.appendChild(line);

        if (m.has_rtt && nCount <= 6) {
          const mx = selfNode.x + (n.x - selfNode.x) * 0.55;
          const my = selfNode.y + (n.y - selfNode.y) * 0.55;
          svg.appendChild(svgEl('rect', {
            x: mx - 19, y: my - 7, width: 38, height: 14, rx: 4,
            fill: cSurface, stroke: cBorder, 'stroke-width': 0.8
          }));
          const lbl = svgEl('text', {
            x: mx, y: my + 3, 'text-anchor': 'middle',
            fill: stroke, 'font-size': 9, 'font-family': 'var(--font-mono)', 'font-weight': 600
          });
          lbl.textContent = m.rtt_ms.toFixed(1) + 'ms';
          svg.appendChild(lbl);
        }
      });
    }

    // Draw mesh member nodes
    ringNodes.forEach(function (n) {
      const m = n.member;
      const dotColor = m.online ? (m.is_self ? cAccent : cOk) : cWarn;
      const isTopHalf = n.y < cy - 18;
      const g = svgEl('g', {});
      const tip = svgEl('title', {});
      tip.textContent = (m.is_owner ? '👑 房主 · ' : '') + (m.player_name || 'Player') + ' (' + m.virtual_ip + ')' + (m.network_label ? (' · ' + m.network_label) : '');
      g.appendChild(tip);

      g.appendChild(svgEl('circle', {
        cx: n.x, cy: n.y, r: m.is_self ? 17 : 15,
        fill: cSurface,
        stroke: m.is_owner ? cWarn : (m.is_self ? cAccent : cBorder),
        'stroke-width': (m.is_self || m.is_owner) ? 2 : 1.4
      }));
      g.appendChild(svgEl('circle', {
        cx: n.x + 11, cy: n.y - 11, r: 3.2,
        fill: dotColor
      }));
      const octet = (m.virtual_ip || '').split('.').pop() || '?';
      const ipTxt = svgEl('text', {
        x: n.x, y: n.y + 3.5, 'text-anchor': 'middle',
        fill: cText, 'font-size': 9.5, 'font-family': 'var(--font-mono)', 'font-weight': 600
      });
      ipTxt.textContent = '.' + octet;
      g.appendChild(ipTxt);

      const rawName = (m.is_owner ? '👑' : '') + (m.player_name || 'Player');
      const dispName = (rawName.length > 10 ? (rawName.slice(0, 9) + '…') : rawName) + (m.is_self ? '(我)' : '');
      const nameY = isTopHalf ? (n.y - 25) : (n.y + 29);
      const nameTxt = svgEl('text', {
        x: n.x, y: nameY, 'text-anchor': 'middle',
        fill: m.is_self ? cText : cTextSec,
        'font-size': 9.5,
        'font-weight': m.is_self ? 600 : 500
      });
      nameTxt.textContent = dispName;
      g.appendChild(nameTxt);
      svg.appendChild(g);
    });
    return;
  }

  // STAR MODE: dynamically centered on designated HubPeerID (decoupled from Room Owner!)
  const hubPeerID = (currentStatus && currentStatus.hub_peer_id) || '';
  const hub = currentMembers.find(function (m) { return m.is_hub; }) ||
    (hubPeerID ? currentMembers.find(function (m) { return String(m.peer_id) === String(hubPeerID); }) : null) ||
    currentMembers.find(function (m) { return m.is_owner || m.role === 'host'; }) ||
    currentMembers[0];
  const spokes = currentMembers.filter(function (m) { return m !== hub; });

  const rx = spokes.length <= 2 ? 98 : 96;
  const ry = 68;
  const startAngle = spokes.length === 2 ? Math.PI : (-Math.PI / 2);
  const nodes = spokes.map(function (g, i) {
    const angle = startAngle + (2 * Math.PI * i) / Math.max(spokes.length, 1);
    return {
      member: g,
      x: cx + Math.cos(angle) * rx,
      y: cy + Math.sin(angle) * ry
    };
  });

  nodes.forEach(function (n) {
    const m = n.member;
    let edgeTier = m.path_tier;
    let rttLabel = m.has_rtt ? (m.rtt_ms.toFixed(1) + 'ms') : '';
    if (m.is_self && hub && !hub.is_self) {
      edgeTier = hub.path_tier;
      rttLabel = hub.has_rtt ? (hub.rtt_ms.toFixed(1) + 'ms') : '';
    }
    const stroke = tierColor(edgeTier);
    const lineAttrs = {
      x1: cx, y1: cy, x2: n.x, y2: n.y,
      stroke: stroke,
      'stroke-width': m.is_self || hub.is_self ? 2 : 1.4,
      'stroke-opacity': m.online ? 0.9 : 0.45
    };
    if (edgeTier === 'relay' || !m.online) {
      lineAttrs['stroke-dasharray'] = '4 3';
    }
    svg.appendChild(svgEl('line', lineAttrs));

    if (rttLabel) {
      const mx = cx + (n.x - cx) * 0.52;
      const my = cy + (n.y - cy) * 0.52;
      svg.appendChild(svgEl('rect', {
        x: mx - 21, y: my - 7.5, width: 42, height: 15, rx: 4,
        fill: cSurface, stroke: cBorder, 'stroke-width': 0.8
      }));
      const lbl = svgEl('text', {
        x: mx, y: my + 3, 'text-anchor': 'middle',
        fill: stroke, 'font-size': 9.5, 'font-family': 'var(--font-mono)', 'font-weight': 600
      });
      lbl.textContent = rttLabel;
      svg.appendChild(lbl);
    }
  });

  // Hub center circle with actual last octet and ⭐/👑 marker
  const hubG = svgEl('g', {});
  const hubTip = svgEl('title', {});
  hubTip.textContent = '⭐ 转发中心' + (hub.is_owner ? ' · 👑 房主' : '') + ' · ' + (hub.player_name || 'Hub') + ' (' + (hub.virtual_ip || '-') + ')';
  hubG.appendChild(hubTip);
  hubG.appendChild(svgEl('circle', {
    cx: cx, cy: cy, r: 23,
    fill: cSurface,
    stroke: hub.online ? cAccent : cWarn,
    'stroke-width': 2.2
  }));
  const hubOctet = (hub.virtual_ip || '').split('.').pop() || '1';
  const hubIp = svgEl('text', {
    x: cx, y: cy - 2, 'text-anchor': 'middle',
    fill: cText, 'font-size': 10, 'font-family': 'var(--font-mono)', 'font-weight': 600
  });
  hubIp.textContent = '⭐ .' + hubOctet;
  hubG.appendChild(hubIp);

  const hubName = svgEl('text', {
    x: cx, y: cy + 10, 'text-anchor': 'middle',
    fill: cTextSec, 'font-size': 8.8, 'font-weight': 500
  });
  hubName.textContent = ((hub.is_owner ? '👑' : '') + (hub.player_name || 'Hub')).slice(0, 9);
  hubG.appendChild(hubName);

  if (hub.network_label) {
    const natText = String(hub.network_label);
    const pillW = Math.min(110, Math.max(46, natText.length * 5.6 + 10));
    hubG.appendChild(svgEl('rect', {
      x: cx - pillW / 2, y: cy + 25, width: pillW, height: 12, rx: 3,
      fill: cSurface, 'fill-opacity': 0.92
    }));
    const hubNat = svgEl('text', {
      x: cx, y: cy + 34, 'text-anchor': 'middle',
      fill: cTextSec, 'font-size': 8.2, 'font-family': 'var(--font-mono)'
    });
    hubNat.textContent = natText;
    hubG.appendChild(hubNat);
  }
  svg.appendChild(hubG);

  nodes.forEach(function (n) {
    const m = n.member;
    const dotColor = m.online ? (m.is_self ? cAccent : cOk) : cWarn;
    const isTopHalf = n.y < cy - 24;
    const g = svgEl('g', {});
    const tip = svgEl('title', {});
    tip.textContent = (m.is_owner ? '👑 房主 · ' : '') + (m.player_name || 'Player') + ' (' + m.virtual_ip + ')' + (m.network_label ? (' · ' + m.network_label) : '');
    g.appendChild(tip);

    g.appendChild(svgEl('circle', {
      cx: n.x, cy: n.y, r: 16,
      fill: cSurface,
      stroke: m.is_owner ? cWarn : (m.is_self ? cAccent : cBorder),
      'stroke-width': (m.is_self || m.is_owner) ? 2 : 1.4
    }));
    g.appendChild(svgEl('circle', {
      cx: n.x + 11.5, cy: n.y - 11.5, r: 3.3,
      fill: dotColor
    }));
    const octet = (m.virtual_ip || '').split('.').pop() || '?';
    const ipTxt = svgEl('text', {
      x: n.x, y: n.y + 3.5, 'text-anchor': 'middle',
      fill: cText, 'font-size': 10, 'font-family': 'var(--font-mono)', 'font-weight': 600
    });
    ipTxt.textContent = '.' + octet;
    g.appendChild(ipTxt);

    const rawName = (m.is_owner ? '👑' : '') + (m.player_name || 'Player');
    const dispName = (rawName.length > 11 ? (rawName.slice(0, 10) + '…') : rawName) + (m.is_self ? ' (我)' : '');
    const nameY = isTopHalf ? (n.y - 24) : (n.y + 29);
    const natY = isTopHalf ? (n.y - 36) : (n.y + 41);

    const nameTxt = svgEl('text', {
      x: n.x, y: nameY, 'text-anchor': 'middle',
      fill: m.is_self ? cText : cTextSec,
      'font-size': 10,
      'font-weight': m.is_self ? 600 : 500
    });
    nameTxt.textContent = dispName;
    g.appendChild(nameTxt);

    if (m.network_label) {
      const natTxt = svgEl('text', {
        x: n.x, y: natY, 'text-anchor': 'middle',
        fill: cTextSec, 'font-size': 8.2, 'font-family': 'var(--font-mono)'
      });
      natTxt.textContent = m.network_label;
      g.appendChild(natTxt);
    }
    svg.appendChild(g);
  });

  if (window.LPTransferUI && typeof window.LPTransferUI.decorateTopology === 'function') {
    window.LPTransferUI.decorateTopology(svg, nodes, { cx: cx, cy: cy, host: hub });
  }
}

function formatRate(bps) {
  if (!bps || bps < 10) return '0 B/s';
  if (bps < 1024) return Math.round(bps) + ' B/s';
  if (bps < 1024 * 1024) return (bps / 1024).toFixed(1) + ' KB/s';
  return (bps / (1024 * 1024)).toFixed(2) + ' MB/s';
}

function formatCompactRate(bps) {
  if (!bps || bps < 10) return '0';
  if (bps < 1024) return Math.round(bps) + 'B';
  if (bps < 1024 * 1024) return (bps / 1024).toFixed(0) + 'K';
  return (bps / (1024 * 1024)).toFixed(1) + 'M';
}

function formatBytes(bytes) {
  if (!bytes) return '0 B';
  if (bytes < 1024) return bytes + ' B';
  if (bytes < 1024 * 1024) return (bytes / 1024).toFixed(1) + ' KB';
  return (bytes / (1024 * 1024)).toFixed(2) + ' MB';
}

async function pingVirtualTarget(targetIP, label) {
  if (!targetIP) return;
  addLog('sys', '正在测速虚拟局域网节点 ' + (label ? (label + ' ') : '') + targetIP + ' (4 次加密探测)...');
  toast('正在测速 ' + targetIP + ' ...', true);
  try {
    const res = await backend().PingMember(targetIP);
    if (res.received === 0) {
      const msg = '测速 ' + res.target_ip + ' 全部超时（0/' + res.sent + '，丢包 100%）';
      addLog('err', msg);
      toast(msg);
      return;
    }
    const summary = '测速 ' + res.target_ip + '：' +
      res.received + '/' + res.sent + ' 成功' +
      ' · 平均 ' + res.avg_ms.toFixed(1) + ' ms' +
      '（最小 ' + res.min_ms.toFixed(1) + ' / 最大 ' + res.max_ms.toFixed(1) + ' / 抖动 ' + res.jitter_ms.toFixed(1) + ' ms' +
      (res.loss_pct > 0 ? (' / 丢包 ' + res.loss_pct.toFixed(0) + '%') : '') + '）';
    addLog('ok', summary);
    toast(res.target_ip + ' 平均 ' + res.avg_ms.toFixed(1) + ' ms · 抖动 ' + res.jitter_ms.toFixed(1) + ' ms', true);
  } catch (err) {
    addLog('err', '测速失败：' + errorText(err));
    toast(errorText(err));
  }
}

function updateNavSessionBadge() {
  const running = !!(currentStatus && currentStatus.running);
  const label = $('navSessionLabel');
  const count = $('navSessionCount');
  if (label) {
    label.textContent = running ? '当前房间' : '联机大厅';
  }
  if (count) {
    if (running) {
      count.textContent = String(currentMembers.length);
    } else if (signalingProbeState.connected) {
      count.textContent = String(cachedRooms.length);
    } else {
      count.textContent = '-';
    }
  }
}

function renderMembers(members) {
  currentMembers = members || [];
  renderTopology(currentMembers);
  updateNavSessionBadge();

  const onlineCount = currentMembers.filter(function (m) { return m.online; }).length;
  $('memberSummary').textContent = onlineCount + '/' + currentMembers.length + ' ONLINE';

  let totalTxBps = 0;
  let totalRxBps = 0;
  currentMembers.forEach(function (m) {
    totalTxBps += m.tx_bps || 0;
    totalRxBps += m.rx_bps || 0;
  });
  const trafficEl = $('trafficSummary');
  if (trafficEl) {
    trafficEl.textContent = currentMembers.length
      ? ('↑ ' + formatRate(totalTxBps) + '  ↓ ' + formatRate(totalRxBps))
      : '';
  }

  if (window.LPVoiceUI && typeof window.LPVoiceUI.isDraggingVolumeSlider === 'function' && window.LPVoiceUI.isDraggingVolumeSlider()) {
    if (typeof window.LPVoiceUI.markDeferredMemberRender === 'function') {
      window.LPVoiceUI.markDeferredMemberRender();
    }
    return;
  }

  const tbody = $('membersBody');
  tbody.textContent = '';
  if (!currentMembers.length) {
    const empty = document.createElement('tr');
    const td = cell(empty, '正在同步房间成员、网络类型与实时链路...', 'muted');
    td.colSpan = 5;
    tbody.appendChild(empty);
    return;
  }

  const topoMode = currentTopologyMode();
  const isOwnerLocal = isLocalRoomOwner();
  const canManage = isOwnerLocal && serverSupportsDynamicTopology();
  const roleBtnsBusy = !!(topologySwitchPending || ownerTransferPending);

  currentMembers.forEach(function (m) {
    const row = document.createElement('tr');
    if (m.peer_id) row.setAttribute('data-peer-id', String(m.peer_id));

    const memberIsOwner = typeof m.is_owner === 'boolean' ? m.is_owner : (m.role === 'host');
    const memberIsHub = topoMode === 'star' && (typeof m.is_hub === 'boolean' ? m.is_hub : memberIsOwner);

    // Col 1: Online dot + Player name + Decoupled Owner / Hub / Mesh chips (+ Voice decoration)
    const nameTd = document.createElement('td');
    const idWrap = document.createElement('div');
    idWrap.className = 'member-id-wrap';

    const dot = document.createElement('span');
    dot.className = 'dot ' + (m.online ? 'online' : 'reconnecting');
    dot.title = m.online ? '在线' : '重连中';
    idWrap.appendChild(dot);

    const nameSpan = document.createElement('span');
    nameSpan.className = 'member-name-text';
    nameSpan.textContent = m.player_name + (m.is_self ? ' (我)' : '');
    nameSpan.title = m.player_name + (m.online ? ' · 在线' : ' · 重连中');
    idWrap.appendChild(nameSpan);

    if (memberIsOwner && memberIsHub) {
      const bothChip = document.createElement('span');
      bothChip.className = 'role-chip owner-hub';
      bothChip.textContent = '👑⭐ 房主·中心';
      bothChip.title = '房间管理员兼当前星形拓扑转发中心';
      idWrap.appendChild(bothChip);
    } else if (memberIsOwner) {
      const ownerChip = document.createElement('span');
      ownerChip.className = 'role-chip owner';
      ownerChip.textContent = '👑 房主';
      ownerChip.title = '房间管理员（可切换星形/网状拓扑、指定转发中心、转让房主与房主秩序控制）';
      idWrap.appendChild(ownerChip);
    } else if (memberIsHub) {
      const hubChip = document.createElement('span');
      hubChip.className = 'role-chip hub';
      hubChip.textContent = '⭐ 中心';
      hubChip.title = '当前星形拓扑转发中心（承载转发与局域网广播汇总）';
      idWrap.appendChild(hubChip);
    } else {
      const roleChip = document.createElement('span');
      roleChip.className = 'role-chip' + (topoMode === 'mesh' ? ' mesh' : '');
      roleChip.textContent = topoMode === 'mesh' ? 'MESH' : 'SPK';
      idWrap.appendChild(roleChip);
    }

    if (m.voice_server_muted) {
      const muteChip = document.createElement('span');
      muteChip.className = 'role-chip server-muted';
      muteChip.textContent = '已禁麦';
      muteChip.title = '已被房主强制禁麦';
      idWrap.appendChild(muteChip);
    }

    nameTd.appendChild(idWrap);
    row.appendChild(nameTd);

    // Col 2: Virtual IP
    cell(row, m.virtual_ip, 'mono member-ip-cell');

    // Col 3: Stacked Transport Path + NAT Type pill (punch strategy in tooltip to prevent column blow-out)
    const netTd = document.createElement('td');
    const netStack = document.createElement('div');
    netStack.className = 'member-net-stack';

    const tag = document.createElement('span');
    tag.className = 'path-tag ' + (m.path_tier || 'relay');
    tag.textContent = m.path_kind || '-';
    const pathTipParts = [];
    if (m.punch_strategy) pathTipParts.push('打洞策略 ' + m.punch_strategy);
    if (m.path_addr) pathTipParts.push(m.path_addr);
    if (typeof m.direct_pct === 'number' && m.direct_pct >= 0) pathTipParts.push('直连包占比 ' + m.direct_pct + '%');
    if (pathTipParts.length) tag.title = pathTipParts.join(' · ');
    netStack.appendChild(tag);

    const natSub = document.createElement('div');
    natSub.className = 'member-net-sub';
    const natTag = document.createElement('span');
    natTag.className = 'nat-mini ' + (m.network_tier || 'muted');
    natTag.textContent = m.network_label || '待探测';
    if (m.punch_strategy) natTag.title = '打洞策略：' + m.punch_strategy;
    natSub.appendChild(natTag);
    netStack.appendChild(natSub);

    netTd.appendChild(netStack);
    row.appendChild(netTd);

    // Col 4: RTT / Jitter + compact live throughput sub-line
    const rttTd = document.createElement('td');
    if (m.has_rtt) {
      const rttSpan = document.createElement('span');
      rttSpan.className = m.rtt_ms < 20 ? 'mono rtt-good' : (m.rtt_ms < 60 ? 'mono rtt-mid' : 'mono rtt-slow');
      rttSpan.textContent = m.rtt_ms.toFixed(1) + 'ms' + (m.has_jitter ? (' ±' + m.jitter_ms.toFixed(1)) : '');
      rttTd.appendChild(rttSpan);
    } else {
      const dash = document.createElement('span');
      dash.className = 'mono muted';
      dash.textContent = '-';
      rttTd.appendChild(dash);
    }
    if (!m.is_self && ((m.tx_bytes || 0) > 0 || (m.rx_bytes || 0) > 0)) {
      const rateSpan = document.createElement('span');
      rateSpan.className = 'member-rate-sub';
      rateSpan.textContent = '↑' + formatCompactRate(m.tx_bps || 0) + ' ↓' + formatCompactRate(m.rx_bps || 0);
      rateSpan.title = '当前 ↑' + formatRate(m.tx_bps || 0) + ' ↓' + formatRate(m.rx_bps || 0) +
        ' · 累计发 ' + formatBytes(m.tx_bytes || 0) + ' / 收 ' + formatBytes(m.rx_bytes || 0) +
        (m.direct_pct >= 0 ? (' · 直连 ' + m.direct_pct + '%') : '');
      rttTd.appendChild(rateSpan);
    }
    row.appendChild(rttTd);

    // Col 5: Compact Actions (Ping + Send File/Folder + Owner Topology/Moderation actions)
    const actionTd = document.createElement('td');
    const wrap = document.createElement('div');
    wrap.className = 'member-action-group';
    if (m.is_self) {
      if (canManage && m.online && !(topoMode === 'star' && memberIsHub)) {
        const selfHubBtn = document.createElement('button');
        selfHubBtn.type = 'button';
        selfHubBtn.className = 'copy-mini member-role-btn hub-btn';
        selfHubBtn.disabled = roleBtnsBusy;
        selfHubBtn.textContent = '⭐ 中心';
        selfHubBtn.title = '将星形拓扑转发中心切回本机（热切换，不断线）';
        selfHubBtn.addEventListener('click', function () {
          switchRoomTopology('star', m.peer_id);
        });
        wrap.appendChild(selfHubBtn);
      } else {
        const selfSpan = document.createElement('span');
        selfSpan.className = 'mono muted';
        selfSpan.textContent = '本机';
        wrap.appendChild(selfSpan);
      }
    } else if (m.online && m.virtual_ip) {
      const pingBtn = document.createElement('button');
      pingBtn.type = 'button';
      pingBtn.className = 'copy-mini member-icon-btn';
      pingBtn.title = '对 ' + m.player_name + ' (' + m.virtual_ip + ') 发起加密隧道测速';
      pingBtn.setAttribute('aria-label', '测速');
      if (window.LPIcons) {
        pingBtn.appendChild(window.LPIcons.create('activity', 12));
      } else {
        pingBtn.textContent = '测';
      }
      pingBtn.addEventListener('click', function () {
        pingVirtualTarget(m.virtual_ip, m.player_name);
      });
      wrap.appendChild(pingBtn);

      if (window.LPTransferUI && typeof window.LPTransferUI.appendSendButton === 'function') {
        window.LPTransferUI.appendSendButton(wrap, m);
      }

      if (canManage && !(topoMode === 'star' && memberIsHub)) {
        const hubBtn = document.createElement('button');
        hubBtn.type = 'button';
        hubBtn.className = 'copy-mini member-role-btn hub-btn';
        hubBtn.disabled = roleBtnsBusy;
        hubBtn.textContent = '⭐ 中心';
        hubBtn.title = '将 ' + m.player_name + ' 设为星形拓扑转发中心（热切换，不断线）';
        hubBtn.addEventListener('click', function () {
          switchRoomTopology('star', m.peer_id);
        });
        wrap.appendChild(hubBtn);
      }
      if (canManage && !memberIsOwner) {
        const ownerBtn = document.createElement('button');
        ownerBtn.type = 'button';
        ownerBtn.className = 'copy-mini member-role-btn owner-btn';
        ownerBtn.disabled = roleBtnsBusy;
        ownerBtn.textContent = '👑 转让';
        ownerBtn.title = '将房主管理权限转让给 ' + m.player_name;
        ownerBtn.addEventListener('click', function () {
          transferRoomOwnerTo(m.peer_id, m.player_name);
        });
        wrap.appendChild(ownerBtn);
      }
      if (isOwnerLocal && !memberIsOwner && (m.in_voice || m.voice_server_muted)) {
        const muteBtn = document.createElement('button');
        muteBtn.type = 'button';
        const nextMuted = !m.voice_server_muted;
        muteBtn.className = 'copy-mini member-mod-btn ' + (nextMuted ? 'mute-btn' : 'unmute-btn');
        muteBtn.disabled = !!moderationPending;
        muteBtn.textContent = nextMuted ? '禁麦' : '解禁';
        muteBtn.title = nextMuted
          ? ('强制静音 ' + m.player_name + ' 的房间语音发言')
          : ('解除 ' + m.player_name + ' 的房间语音禁麦');
        muteBtn.addEventListener('click', function () {
          toggleVoiceMemberMute(m.peer_id, m.player_name, nextMuted);
        });
        wrap.appendChild(muteBtn);
      }
      if (isOwnerLocal && !memberIsOwner) {
        const kickBtn = document.createElement('button');
        kickBtn.type = 'button';
        kickBtn.className = 'copy-mini member-mod-btn kick-btn';
        kickBtn.disabled = !!moderationPending;
        kickBtn.textContent = '踢出';
        kickBtn.title = '将 ' + m.player_name + ' 移出房间并断开连接';
        kickBtn.addEventListener('click', function () {
          kickRoomMember(m.peer_id, m.player_name);
        });
        wrap.appendChild(kickBtn);
      }
    } else {
      const offSpan = document.createElement('span');
      offSpan.className = 'muted';
      offSpan.style.fontSize = '11px';
      offSpan.textContent = '离线';
      wrap.appendChild(offSpan);
      if (isOwnerLocal && !memberIsOwner) {
        const kickBtn = document.createElement('button');
        kickBtn.type = 'button';
        kickBtn.className = 'copy-mini member-mod-btn kick-btn';
        kickBtn.disabled = !!moderationPending;
        kickBtn.textContent = '踢出';
        kickBtn.title = '将离线成员 ' + m.player_name + ' 移出房间';
        kickBtn.addEventListener('click', function () {
          kickRoomMember(m.peer_id, m.player_name);
        });
        wrap.appendChild(kickBtn);
      }
    }
    actionTd.appendChild(wrap);
    row.appendChild(actionTd);

    if (window.LPVoiceUI && typeof window.LPVoiceUI.decorateMemberRow === 'function') {
      window.LPVoiceUI.decorateMemberRow(row, nameTd, m);
    }

    tbody.appendChild(row);
  });
}

/* Network diagnostics rendering (shared between Lobby overview strip & Dual-Stack Cards) */
function setMetricTone(el, tone) {
  if (!el) return;
  el.classList.remove('tone-ok', 'tone-v6', 'tone-warn', 'tone-err');
  if (tone) el.classList.add(tone);
}

function setDiagTag(el, text, tier) {
  if (!el) return;
  el.textContent = text;
  el.className = 'path-tag ' + (tier || 'self');
}

function setDiagRTT(el, m) {
  if (!el) return;
  if (m && m.reachable) {
    const cls = m.rtt_ms < 25 ? 'rtt-good' : (m.rtt_ms < 60 ? 'rtt-mid' : 'rtt-slow');
    el.textContent = m.rtt_ms.toFixed(1) + ' ms';
    el.className = 'mono diag-rtt ' + cls;
  } else {
    el.textContent = '-';
    el.className = 'mono diag-rtt muted';
  }
}

function computePunchReadiness(result) {
  if (!result) return { label: '待探测', tier: 'self', tone: '' };
  const v6Reachable = !!(result.ipv6 && result.ipv6.reachable);
  const hasLocalV6 = !!(result.ipv6 && result.ipv6.local && result.ipv6.local !== '-');
  const hasV6 = v6Reachable || hasLocalV6;
  const nat = result.nat_type || '';
  if (hasV6 && (nat === 'public' || nat === 'cone')) {
    return { label: '极佳 · 双栈直连打洞', tier: 'lan', tone: 'tone-ok' };
  }
  if (v6Reachable) {
    return { label: '极佳 · IPv6 直连就绪', tier: 'v6', tone: 'tone-v6' };
  }
  if (nat === 'public' || nat === 'cone') {
    return { label: hasV6 ? '良好 · IPv6 + Cone' : '良好 · IPv4 可常规打洞', tier: 'v4', tone: 'tone-ok' };
  }
  if (nat === 'symmetric_seq') {
    return { label: hasV6 ? '良好 · IPv6 + 线性对称' : '中等 · 预测/反对角打洞', tier: hasV6 ? 'v6' : 'relay', tone: hasV6 ? 'tone-v6' : 'tone-warn' };
  }
  if (nat === 'symmetric_rand') {
    return { label: hasV6 ? '良好 · IPv6 + 随机对称' : '受限 · 生日悖论 / 中继', tier: hasV6 ? 'v6' : 'relay', tone: hasV6 ? 'tone-v6' : 'tone-warn' };
  }
  if (hasLocalV6 || (result.ipv4 && result.ipv4.reachable)) {
    return { label: '可用 · 等待进一步确认', tier: 'v4', tone: 'tone-v6' };
  }
  return { label: '受限 · 中继不可达', tier: 'relay', tone: 'tone-err' };
}

function resetDiagnosticsCards(message) {
  setDiagTag($('diagReadinessPill'), '未探测', 'self');
  if ($('diagRelayMeta')) $('diagRelayMeta').textContent = '中继：-';
  if ($('netSummary')) $('netSummary').textContent = message || '连接信令节点后将自动进行双栈网络体检。';
  if ($('proxyBypassNotice')) $('proxyBypassNotice').hidden = true;

  setDiagTag($('diagV4Status'), '未探测', 'self');
  setDiagRTT($('diagV4RTT'), null);
  if ($('diagV4NAT')) $('diagV4NAT').textContent = '-';
  if ($('diagV4Local')) $('diagV4Local').textContent = '-';
  if ($('diagV4Observed')) $('diagV4Observed').textContent = '-';
  if ($('diagV4Result')) $('diagV4Result').textContent = message || '等待探测';

  setDiagTag($('diagV6Status'), '未探测', 'self');
  setDiagRTT($('diagV6RTT'), null);
  if ($('diagV6Cap')) $('diagV6Cap').textContent = '-';
  if ($('diagV6Local')) $('diagV6Local').textContent = '-';
  if ($('diagV6Observed')) $('diagV6Observed').textContent = '-';
  if ($('diagV6Result')) $('diagV6Result').textContent = message || '等待探测';
}

function summarizeLocalNetwork(result) {
  if (!result) {
    return { badge: '未检测', sub: '连接信令节点后自动检测本机 IPv6 与 NAT', rtt: '-', advice: '等待网络体检结果', tone: '' };
  }
  const hasV6 = !!(result.ipv6 && (result.ipv6.reachable || (result.ipv6.local && result.ipv6.local !== '-')));
  const natShort = (function () {
    switch (result.nat_type) {
      case 'public': return '公网 IPv4';
      case 'cone': return 'Cone NAT';
      case 'symmetric_seq': return '对称 NAT ' + (result.port_stride >= 0 ? '+' : '') + result.port_stride;
      case 'symmetric_rand': return '随机对称 NAT';
      default: return (result.ipv4 && result.ipv4.reachable) ? 'IPv4 可达' : 'IPv4 不可达';
    }
  })();

  const badge = hasV6 ? ('IPv6 · ' + natShort) : ('IPv4 · ' + natShort);
  const punchHint = (function () {
    switch (result.nat_type) {
      case 'public': return 'IPv4 无 NAT 直连';
      case 'cone': return 'IPv4 可常规打洞';
      case 'symmetric_seq': return 'IPv4 预测/反对角打洞';
      case 'symmetric_rand': return 'IPv4 生日悖论打洞';
      default: return '';
    }
  })();
  const subParts = [];
  if (punchHint) subParts.push(punchHint);
  if (result.proxy_tun_detected) {
    const pName = result.proxy_tun_name || 'Proxy TUN';
    if (result.proxy_tun_bypassed) {
      const phys = result.physical_v6_if || result.physical_v4_if || '物理网卡';
      subParts.push('已绕过 ' + pName + ' → ' + phys);
    } else {
      subParts.push('检测到 ' + pName + ' 接管路由');
    }
  }
  if (!subParts.length && hasV6 && result.ipv6 && result.ipv6.local && result.ipv6.local !== '-') {
    subParts.push('v6 ' + result.ipv6.local);
  }
  const sub = subParts.length ? subParts.join(' · ') : (result.nat_label || '双栈探测完成');

  let rttText = '-';
  if (result.ipv6 && result.ipv6.reachable) {
    rttText = result.ipv6.rtt_ms.toFixed(1) + ' ms (v6)';
  } else if (result.ipv4 && result.ipv4.reachable) {
    rttText = result.ipv4.rtt_ms.toFixed(1) + ' ms (v4)';
  } else {
    rttText = 'UDP 不可达';
  }
  const advice = (result.relay ? (result.relay + ' · ') : '') + (result.preference || '');
  const readiness = computePunchReadiness(result);
  return { badge: badge, sub: sub, rtt: rttText, advice: advice, tone: readiness.tone };
}

function renderNetworkResult(result) {
  lastNetworkResult = result;
  const proxyNotice = $('proxyBypassNotice');

  if (result) {
    const readiness = computePunchReadiness(result);
    setDiagTag($('diagReadinessPill'), readiness.label, readiness.tier);
    if ($('diagRelayMeta')) $('diagRelayMeta').textContent = '中继：' + (result.relay || '-');

    const natText = result.nat_label ? (' · NAT: ' + result.nat_label) : '';
    if ($('netSummary')) {
      $('netSummary').textContent = (result.preference || '双栈网络探测完成') + (natText ? '' : '');
    }
    if (proxyNotice) {
      if (result.proxy_tun_detected) {
        const pName = result.proxy_tun_name || '代理 TUN';
        const phys = result.physical_v6_if || result.physical_v4_if || '物理网卡';
        proxyNotice.textContent = result.proxy_tun_bypassed
          ? ('检测到系统代理 TUN（' + pName + '）接管默认路由：LANParty 已自动绑定物理网卡（' + phys + '）绕过 TUN 进行直连探测与 4-over-6 打洞。')
          : ('检测到系统代理 TUN（' + pName + '）接管默认路由：建议在代理软件中为 LANParty 添加直连规则以提高 P2P 直连率。');
        proxyNotice.hidden = false;
      } else {
        proxyNotice.hidden = true;
      }
    }

    // Populate IPv4 Card
    const v4 = result.ipv4 || {};
    if (v4.reachable) {
      setDiagTag($('diagV4Status'), 'UDP 可达', 'lan');
    } else if (result.nat_label) {
      setDiagTag($('diagV4Status'), 'STUN 已识别', 'v4');
    } else {
      setDiagTag($('diagV4Status'), '超时 / 不可达', 'relay');
    }
    setDiagRTT($('diagV4RTT'), v4);
    if ($('diagV4NAT')) $('diagV4NAT').textContent = result.nat_label || '未检出';
    if ($('diagV4Local')) $('diagV4Local').textContent = v4.local || '-';
    if ($('diagV4Observed')) $('diagV4Observed').textContent = v4.observed || '-';
    if ($('diagV4Result')) {
      $('diagV4Result').textContent = v4.error ? (v4.result + '：' + v4.error) : (v4.result || '-');
    }

    // Populate IPv6 Card
    const v6 = result.ipv6 || {};
    const hasLocalV6 = !!(v6.local && v6.local !== '-');
    if (v6.reachable) {
      setDiagTag($('diagV6Status'), '原生可达', 'v6');
      if ($('diagV6Cap')) $('diagV6Cap').textContent = '支持原生 4-over-6 直连与双栈中继';
    } else if (hasLocalV6) {
      setDiagTag($('diagV6Status'), '本机公网 IPv6 就绪', 'v6');
      if ($('diagV6Cap')) $('diagV6Cap').textContent = '中继无 IPv6，但本机已发现 Preferred 公网 IPv6，双栈好友间自动直连';
    } else {
      setDiagTag($('diagV6Status'), '无可用公网 IPv6', 'self');
      if ($('diagV6Cap')) $('diagV6Cap').textContent = '未检测到可用公网 IPv6，将使用 IPv4 打洞或中继';
    }
    setDiagRTT($('diagV6RTT'), v6);
    if ($('diagV6Local')) $('diagV6Local').textContent = v6.local || '-';
    if ($('diagV6Observed')) $('diagV6Observed').textContent = v6.observed || '-';
    if ($('diagV6Result')) {
      $('diagV6Result').textContent = v6.error ? (v6.result + '：' + v6.error) : (v6.result || '-');
    }
  }

  const brief = summarizeLocalNetwork(result);
  if ($('lobbyNetBadge')) {
    $('lobbyNetBadge').textContent = brief.badge;
    setMetricTone($('lobbyNetBadge'), brief.tone);
  }
  if ($('lobbyNetSub')) {
    $('lobbyNetSub').textContent = brief.sub;
    $('lobbyNetSub').title = brief.sub;
  }
  if ($('lobbyRelayRTT')) {
    $('lobbyRelayRTT').textContent = brief.rtt;
    const rttTone = (result && ((result.ipv6 && result.ipv6.reachable) || (result.ipv4 && result.ipv4.reachable)))
      ? 'tone-ok'
      : (result ? 'tone-warn' : '');
    setMetricTone($('lobbyRelayRTT'), rttTone);
  }
  if ($('lobbyNetAdvice')) {
    $('lobbyNetAdvice').textContent = brief.advice;
    $('lobbyNetAdvice').title = brief.advice;
  }
}

function renderSignalingOverview() {
  const running = !!(currentStatus && currentStatus.running);
  const sigEl = $('lobbySigState');
  const hostEl = $('lobbySigHost');
  const configuredUrl = value('serverUrl');
  const hostStr = displayServerHost(signalingProbeState.serverUrl || configuredUrl);
  if (hostEl) hostEl.textContent = configuredUrl ? hostStr : '尚未配置信令地址';

  if (signalingProbeState.unconfigured) {
    if (sigEl) sigEl.textContent = '未配置';
    setMetricTone(sigEl, '');
  } else if (signalingProbeState.disconnectedByUser) {
    if (sigEl) sigEl.textContent = '已断开';
    setMetricTone(sigEl, '');
  } else if (signalingProbeState.checking) {
    if (sigEl) sigEl.textContent = '连接中...';
    setMetricTone(sigEl, 'tone-warn');
  } else if (signalingProbeState.connected) {
    if (sigEl) sigEl.textContent = '已连接 · ' + signalingProbeState.latencyMs.toFixed(0) + ' ms';
    setMetricTone(sigEl, 'tone-ok');
  } else if (signalingProbeState.error) {
    if (sigEl) sigEl.textContent = '连接失败';
    setMetricTone(sigEl, 'tone-err');
    if (hostEl) hostEl.textContent = hostStr + ' · ' + signalingProbeState.error;
  } else {
    if (sigEl) sigEl.textContent = '未连接';
    setMetricTone(sigEl, '');
  }

  const showSetup = !running && (
    signalingProbeState.unconfigured ||
    signalingProbeState.disconnectedByUser ||
    (!signalingProbeState.checking && !signalingProbeState.connected)
  );
  const setupCard = $('signalingSetupCard');
  if (setupCard) {
    setupCard.hidden = !showSetup;
    if (showSetup) {
      const titleEl = $('setupCardTitle');
      const kickerEl = $('setupCardKicker');
      const descEl = $('setupCardDesc');
      if (signalingProbeState.unconfigured) {
        if (titleEl) titleEl.textContent = '请先配置信令服务器';
        if (kickerEl) kickerEl.textContent = 'FIRST-TIME SETUP';
        if (descEl) descEl.textContent = '尚未配置信令服务器地址。请填写或选择一个信令节点后连接，即可自动检测本机网络并查看大厅房间；如果你是受邀玩家，也可以直接粘贴下方邀请口令加入。';
      } else if (signalingProbeState.disconnectedByUser) {
        if (titleEl) titleEl.textContent = '已断开当前信令服务器';
        if (kickerEl) kickerEl.textContent = 'SWITCH NODE';
        if (descEl) descEl.textContent = '当前未连接到任何信令节点。你可以在下方快速切换已保存的常用节点，或输入新的信令服务器地址重新连接。';
      } else {
        if (titleEl) titleEl.textContent = '无法连接到信令服务器';
        if (kickerEl) kickerEl.textContent = 'CONNECTION FAILED';
        if (descEl) descEl.textContent = '连接 ' + hostStr + ' 失败' + (signalingProbeState.error ? ('（' + signalingProbeState.error + '）') : '') + '。请检查服务器地址/网络，或切换到其他信令节点。';
      }
      if ($('quickServerUrl') && document.activeElement !== $('quickServerUrl')) {
        $('quickServerUrl').value = configuredUrl;
      }
      if ($('quickGroupSecret') && document.activeElement !== $('quickGroupSecret')) {
        $('quickGroupSecret').value = rawValue('groupSecret');
      }
    }
  }

  if ($('lobbyStatusStrip')) {
    $('lobbyStatusStrip').hidden = signalingProbeState.unconfigured;
  }

  const canDisconnect = !running && (signalingProbeState.connected || signalingProbeState.checking);
  if ($('disconnectNodeBtn')) $('disconnectNodeBtn').hidden = !canDisconnect;
  if ($('disconnectNodeQuick')) $('disconnectNodeQuick').hidden = !canDisconnect;
  if ($('disconnectNodeSettings')) $('disconnectNodeSettings').hidden = !canDisconnect;

  if ($('reconnectNodeBtn')) {
    $('reconnectNodeBtn').hidden = running || signalingProbeState.unconfigured;
    $('reconnectNodeBtn').textContent = signalingProbeState.disconnectedByUser ? '连接信令' : '重连信令';
  }
  if ($('toggleCreateRoom')) {
    $('toggleCreateRoom').disabled = running || !signalingProbeState.connected;
  }
  if ($('refreshRooms')) {
    $('refreshRooms').disabled = running || !signalingProbeState.connected;
  }

  updateConnectionChip();
  updateNavSessionBadge();
}

function updateConnectionChip() {
  const running = !!(currentStatus && currentStatus.running);
  const reconnecting = running && currentStatus.signaling_state === 'reconnecting';
  const chip = $('connectionBadge');
  const dot = $('badgeDot');
  const text = $('badgeText');
  if (!chip || !dot || !text) return;

  if (running) {
    chip.classList.toggle('running', !reconnecting);
    chip.classList.toggle('reconnecting', reconnecting);
    dot.className = 'dot' + (reconnecting ? ' reconnecting' : ' online');
    text.textContent = reconnecting
      ? '信令重连中'
      : ('房间 #' + (currentStatus.room_code || '-') + ' · 隧道运行中');
  } else if (signalingProbeState.unconfigured) {
    chip.classList.remove('running', 'reconnecting');
    dot.className = 'dot';
    text.textContent = '未配置信令';
  } else if (signalingProbeState.disconnectedByUser) {
    chip.classList.remove('running', 'reconnecting');
    dot.className = 'dot';
    text.textContent = '已断开信令';
  } else if (signalingProbeState.checking) {
    chip.classList.remove('running');
    chip.classList.add('reconnecting');
    dot.className = 'dot reconnecting';
    text.textContent = '正在连接信令...';
  } else if (signalingProbeState.connected) {
    chip.classList.add('running');
    chip.classList.remove('reconnecting');
    dot.className = 'dot online';
    text.textContent = '信令在线 · ' + signalingProbeState.latencyMs.toFixed(0) + 'ms';
  } else {
    chip.classList.remove('running', 'reconnecting');
    dot.className = 'dot';
    text.textContent = '信令未连接';
  }
}

function disconnectSignaling(silent) {
  if (currentStatus && currentStatus.running) {
    toast('请先退出当前房间，再断开或切换信令服务器');
    return;
  }
  signalingReqSeq++;
  const configuredUrl = value('serverUrl');
  signalingProbeState = {
    checking: false,
    connected: false,
    unconfigured: !configuredUrl,
    disconnectedByUser: !!configuredUrl,
    latencyMs: 0,
    serverUrl: configuredUrl,
    error: ''
  };
  cachedRooms = [];
  lastNetworkResult = null;
  setCreateDrawerOpen(false);
  if ($('lobbyNetBadge')) {
    $('lobbyNetBadge').textContent = '未检测';
    setMetricTone($('lobbyNetBadge'), '');
  }
  if ($('lobbyNetSub')) $('lobbyNetSub').textContent = '连接信令节点后自动检测本机 IPv6 与 NAT';
  if ($('lobbyRelayRTT')) {
    $('lobbyRelayRTT').textContent = '-';
    setMetricTone($('lobbyRelayRTT'), '');
  }
  if ($('lobbyNetAdvice')) $('lobbyNetAdvice').textContent = '已断开信令服务器';
  resetDiagnosticsCards('已断开信令服务器，连接新节点后将自动进行双栈网络体检。');
  renderSignalingOverview();
  renderRooms(configuredUrl ? '已断开当前信令服务器，请在上方切换或重新连接节点' : '尚未配置信令服务器，请在上方配置后连接');
  if (!silent) {
    addLog('sig', '已手动断开信令服务器：' + displayServerHost(configuredUrl));
    toast('已断开信令服务器，可切换其他节点重新连接', true);
  }
}

/* Unified Startup / Server-Switch Signaling Connect + Network Check + Lobby Load */
async function connectSignalingAndRefresh(manual) {
  const serverUrl = value('serverUrl');
  const relayAddr = value('relayAddr');
  const groupSecret = rawValue('groupSecret');

  if (!serverUrl) {
    signalingReqSeq++;
    signalingProbeState = {
      checking: false,
      connected: false,
      unconfigured: true,
      disconnectedByUser: false,
      latencyMs: 0,
      serverUrl: '',
      error: ''
    };
    cachedRooms = [];
    renderSignalingOverview();
    renderRooms('尚未配置信令服务器，请在上方填写信令地址，或直接粘贴下方邀请口令加入');
    if (manual) {
      toast('请先填写信令服务器地址');
      if ($('quickServerUrl')) $('quickServerUrl').focus();
    }
    return;
  }

  const reqSeq = ++signalingReqSeq;
  signalingProbeState = {
    checking: true,
    connected: false,
    unconfigured: false,
    disconnectedByUser: false,
    latencyMs: 0,
    serverUrl: serverUrl,
    error: ''
  };
  renderSignalingOverview();

  if ($('lobbyNetBadge')) {
    $('lobbyNetBadge').textContent = '检测中...';
    setMetricTone($('lobbyNetBadge'), 'tone-warn');
  }
  if ($('lobbyNetSub')) $('lobbyNetSub').textContent = '正在探测双栈 IPv6 与 NAT...';
  if ($('lobbyRelayRTT')) {
    $('lobbyRelayRTT').textContent = '...';
    setMetricTone($('lobbyRelayRTT'), '');
  }
  resetDiagnosticsCards('正在探测双栈中继可达性与本机 NAT 类型，请稍候...');
  setDiagTag($('diagReadinessPill'), '探测中...', 'v6');

  const tbody = $('roomsBody');
  if (tbody && !cachedRooms.length) {
    tbody.textContent = '';
    const loading = document.createElement('tr');
    cell(loading, '正在连接信令节点并拉取大厅房间...', 'muted').colSpan = 8;
    tbody.appendChild(loading);
  }

  try {
    const res = await backend().ConnectSignaling(serverUrl, relayAddr, groupSecret);
    if (reqSeq !== signalingReqSeq) return;

    signalingProbeState = {
      checking: false,
      connected: !!res.connected,
      unconfigured: false,
      disconnectedByUser: false,
      latencyMs: res.latency_ms || 0,
      serverUrl: res.server_url || serverUrl,
      error: res.error || res.rooms_error || ''
    };
    renderSignalingOverview();

    if (res.connected) {
      addLog('sig', '信令节点已连接：' + displayServerHost(res.server_url) + ' (' + (res.latency_ms || 0).toFixed(0) + ' ms)');
      if (res.rooms_error) {
        cachedRooms = [];
        renderRooms('拉取房间失败：' + res.rooms_error);
        if (manual) toast('房间列表加载失败：' + res.rooms_error);
      } else {
        cachedRooms = res.rooms || [];
        renderRooms();
      }
      if (window.LPVoiceUI && typeof window.LPVoiceUI.refreshLobbyChannels === 'function') {
        window.LPVoiceUI.refreshLobbyChannels();
      }
    } else {
      cachedRooms = [];
      renderRooms('未连接到信令服务器，请检查上方地址或切换其他节点');
      addLog('err', '连接信令失败：' + (res.error || '无法连接'));
      if (manual) toast('连接信令失败：' + (res.error || '无法连接'));
    }

    if (res.network) {
      renderNetworkResult(res.network);
      const brief = summarizeLocalNetwork(res.network);
      addLog('probe', '本机网络体检：' + brief.badge + ' · ' + brief.sub + ' · 中继 ' + brief.rtt);
    } else if (res.network_error) {
      if ($('lobbyNetBadge')) {
        $('lobbyNetBadge').textContent = '检测失败';
        setMetricTone($('lobbyNetBadge'), 'tone-err');
      }
      if ($('lobbyNetSub')) $('lobbyNetSub').textContent = res.network_error;
      if ($('lobbyRelayRTT')) {
        $('lobbyRelayRTT').textContent = '-';
        setMetricTone($('lobbyRelayRTT'), '');
      }
      if ($('lobbyNetAdvice')) $('lobbyNetAdvice').textContent = '无法完成 UDP 中继探测';
      resetDiagnosticsCards('探测失败：' + res.network_error);
      setDiagTag($('diagReadinessPill'), '探测失败', 'relay');
    }

    if (manual && res.connected) {
      toast('信令已连接，网络检测与大厅已刷新', true);
    }
  } catch (err) {
    if (reqSeq !== signalingReqSeq) return;
    signalingProbeState = {
      checking: false,
      connected: false,
      unconfigured: false,
      disconnectedByUser: false,
      latencyMs: 0,
      serverUrl: serverUrl,
      error: errorText(err)
    };
    renderSignalingOverview();
    cachedRooms = [];
    renderRooms('连接信令失败：' + errorText(err));
    if (manual) toast(errorText(err));
  }
}

/* Lobby list + inline room creation + direct join */
function renderRooms(customEmptyMessage) {
  const tbody = $('roomsBody');
  if (!tbody) return;
  tbody.textContent = '';

  const badge = $('lobbyRoomCountBadge');
  if (badge) {
    badge.textContent = signalingProbeState.connected
      ? (cachedRooms.length + ' 个在线房间')
      : 'OFFLINE';
  }
  updateNavSessionBadge();

  const q = value('lobbyFilter').toLowerCase();
  const filtered = cachedRooms.filter(function (room) {
    if (!q) return true;
    return [room.room_code, room.game, room.title, room.host_name]
      .join(' ')
      .toLowerCase()
      .indexOf(q) !== -1;
  });

  if (!filtered.length) {
    const tr = document.createElement('tr');
    const td = document.createElement('td');
    td.colSpan = 8;
    td.className = 'empty-lobby-cell';
    const msg = document.createElement('div');
    msg.textContent = customEmptyMessage || (cachedRooms.length ? '没有匹配的房间' : '当前大厅暂无在线房间，可以直接创建一个房间开黑');
    td.appendChild(msg);

    if (!customEmptyMessage && !cachedRooms.length && signalingProbeState.connected) {
      const actions = document.createElement('div');
      actions.className = 'empty-lobby-actions';
      const createBtn = document.createElement('button');
      createBtn.type = 'button';
      createBtn.className = 'btn btn-primary btn-sm';
      createBtn.textContent = '+ 创建新房间';
      createBtn.addEventListener('click', function () { setCreateDrawerOpen(true); });
      actions.appendChild(createBtn);
      td.appendChild(actions);
    }
    tr.appendChild(td);
    tbody.appendChild(tr);
    return;
  }

  filtered.forEach(function (room) {
    const row = document.createElement('tr');
    row.dataset.room = room.room_code;
    cell(row, '#' + room.room_code, 'mono');
    cell(row, room.game, 'wrap-cell');
    cell(row, room.title, 'wrap-cell');
    cell(row, room.host_name);
    cell(row, String(room.player_count) + '/' + String(room.max_players), 'mono');
    cell(row, room.game_port ? String(room.game_port) : '-', 'mono muted');
    const accessLabel = room.locked ? '🔒 已锁定' : (room.has_password ? '需密码' : '公开');
    cell(row, accessLabel, (room.locked || room.has_password) ? 'muted' : '');

    const actTd = document.createElement('td');
    const btn = document.createElement('button');
    btn.type = 'button';
    btn.className = 'btn ' + (room.locked ? '' : 'btn-primary ') + 'btn-sm';
    btn.textContent = room.locked ? '已锁定' : '进入房间';
    btn.disabled = !!room.locked;
    if (room.locked) btn.title = '该房间已被房主锁定，暂不接受新成员加入';
    btn.addEventListener('click', function (e) {
      e.stopPropagation();
      enterLobbyRoom(room);
    });
    actTd.appendChild(btn);
    row.appendChild(actTd);

    row.addEventListener('click', function () {
      enterLobbyRoom(room);
    });
    tbody.appendChild(row);
  });
}

function enterLobbyRoom(room) {
  if (!room || !room.room_code) return;
  if (room.locked) {
    toast('房间 #' + room.room_code + ' 已被房主锁定，暂不允许新成员加入');
    return;
  }
  if (room.has_password) {
    showJoinPassModal(room);
    return;
  }
  joinRoomDirect(room.room_code, '');
}

function showJoinPassModal(room) {
  pendingPasswordRoom = room;
  const modal = $('joinPassModal');
  if (!modal) return;
  if ($('joinPassRoomTag')) $('joinPassRoomTag').textContent = '#' + room.room_code;
  if ($('joinPassDesc')) {
    const title = [room.game, room.title].filter(Boolean).join(' · ');
    $('joinPassDesc').textContent = (title ? ('房间「' + title + '」已设置密码，') : '该房间已设置密码，') + '请输入密码后进入房间并启动虚拟局域网。';
  }
  const input = $('joinPassModalInput');
  if (input) {
    input.value = '';
    setTimeout(function () { input.focus(); }, 30);
  }
  modal.hidden = false;
}

function hideJoinPassModal() {
  pendingPasswordRoom = null;
  const modal = $('joinPassModal');
  if (modal) modal.hidden = true;
}

function syncGamePresetChips() {
  const curGame = ($('hostGame') ? $('hostGame').value.trim() : '').toLowerCase();
  const curPort = ($('hostGamePort') ? $('hostGamePort').value.trim() : '');
  document.querySelectorAll('[data-preset-game]').forEach(function (chip) {
    const match =
      curGame !== '' &&
      (chip.dataset.presetGame || '').toLowerCase() === curGame &&
      (!curPort || (chip.dataset.presetPort || '') === curPort);
    chip.classList.toggle('active', match);
    chip.setAttribute('aria-pressed', match ? 'true' : 'false');
  });
}

async function setCreateDrawerOpen(open) {
  const modal = $('createRoomModal');
  if (!modal) return;
  modal.hidden = !open;
  if (open) {
    syncGamePresetChips();
  }
  if (open && !$('hostRoomCode').value.trim()) {
    await randomRoom();
  }
  if (open && $('hostGame')) {
    setTimeout(function () { $('hostGame').focus(); }, 30);
  }
}

async function refreshRooms() {
  const tbody = $('roomsBody');
  tbody.textContent = '';
  const loading = document.createElement('tr');
  cell(loading, '正在从信令服务器拉取房间列表...', 'muted').colSpan = 8;
  tbody.appendChild(loading);
  try {
    const rooms = await backend().ListRooms(value('serverUrl'), rawValue('groupSecret'));
    signalingProbeState.connected = true;
    signalingProbeState.unconfigured = false;
    signalingProbeState.disconnectedByUser = false;
    signalingProbeState.serverUrl = value('serverUrl');
    signalingProbeState.error = '';
    cachedRooms = rooms || [];
    renderSignalingOverview();
    renderRooms();
  } catch (err) {
    cachedRooms = [];
    renderRooms('拉取房间失败：' + errorText(err));
    toast(errorText(err));
  }
}

async function joinRoomDirect(roomCode, roomPass) {
  try {
    const req = baseRequest();
    req.role = 'guest';
    req.room_code = (roomCode || '').trim();
    req.room_pass = roomPass || '';
    req.game_port = 0;
    if (!req.room_code) {
      toast('请输入房间号或粘贴邀请口令');
      return;
    }
    if (!req.server_url) {
      toast('请先配置信令服务器地址，或粘贴完整邀请口令（LP1-...）');
      switchView('session');
      if ($('quickServerUrl')) $('quickServerUrl').focus();
      return;
    }
    await backend().StartAgent(req);
    addLog('sys', '正在进入房间 #' + req.room_code + ' 并建立虚拟局域网连接...');
  } catch (err) {
    toast(errorText(err));
  }
}

async function startHostRoom() {
  try {
    if (!$('hostRoomCode').value.trim()) {
      await randomRoom();
    }
    const req = baseRequest();
    req.role = 'host';
    req.room_code = value('hostRoomCode');
    req.room_pass = rawValue('hostPassword');
    req.game = value('hostGame');
    req.title = value('hostTitle');
    req.game_port = portValue('hostGamePort');
    req.topology = ($('hostTopology') && $('hostTopology').value) || 'star';
    saveForm();
    await backend().StartAgent(req);
    setCreateDrawerOpen(false);
    addLog('sys', '正在创建房间 #' + req.room_code + '（' + (req.topology === 'mesh' ? '网状 Mesh' : '星形 Star') + '）并建立虚拟局域网连接...');
  } catch (err) {
    toast(errorText(err));
  }
}

async function stopAgent() {
  try {
    await backend().StopAgent();
  } catch (err) {
    toast(errorText(err));
  }
}

async function runNetCheck() {
  if (!value('serverUrl') && !value('relayAddr')) {
    toast('请先配置信令服务器地址后再进行网络体检');
    switchView('session');
    if ($('quickServerUrl')) $('quickServerUrl').focus();
    return;
  }
  resetDiagnosticsCards('正在发送 IPv4 / IPv6 UDP Echo 与 STUN 探测包，请稍候...');
  setDiagTag($('diagReadinessPill'), '探测中...', 'v6');
  try {
    const result = await backend().CheckNetwork(value('serverUrl'), value('relayAddr'));
    renderNetworkResult(result);
    const brief = summarizeLocalNetwork(result);
    addLog('probe', '重新网络体检：' + brief.badge + ' · ' + brief.sub + ' · 中继 ' + brief.rtt);
  } catch (err) {
    resetDiagnosticsCards('探测失败：' + errorText(err));
    setDiagTag($('diagReadinessPill'), '探测失败', 'relay');
    toast(errorText(err));
  }
}

async function randomRoom() {
  try {
    $('hostRoomCode').value = await backend().GenerateRoomCode();
  } catch (err) {
    toast(errorText(err));
  }
}

function updateStatus(status) {
  const wasRunning = !!(currentStatus && currentStatus.running);
  status = status || {};
  currentStatus = status;
  const running = !!status.running;
  const reconnecting = running && status.signaling_state === 'reconnecting';
  if (wasRunning !== running && !eventLogUserToggled) {
    setEventLogExpanded(running);
  }

  updateConnectionChip();
  updateTopHeading();
  updateNavSessionBadge();

  $('lobbyStage').hidden = running;
  $('roomStage').hidden = !running;
  $('stopAgent').hidden = !running;
  $('stopAgent').disabled = !running;
  renderSignalingOverview();

  const topoMode = currentTopologyMode();
  const isOwner = isLocalRoomOwner();
  const isHub = topoMode === 'star' && (typeof status.is_hub === 'boolean' ? status.is_hub : isOwner);

  $('dockDot').className = 'dot' + (reconnecting ? ' reconnecting' : (running ? ' online' : (signalingProbeState.connected ? ' online' : '')));
  $('dockStateText').textContent = reconnecting
    ? '信令重连中'
    : (running ? ('房间 #' + (status.room_code || '-')) : (signalingProbeState.connected ? '大厅待机中' : '未进入房间'));
  $('dockMeta').textContent = running
    ? ((status.assigned_ip || '10.10.0.x') + ' · ' + (topoMode === 'mesh' ? 'MESH' : (isHub ? 'HUB' : 'STAR')))
    : '进入房间后才启动虚拟网卡';
  $('dockStop').hidden = !running;

  $('statusIP').textContent = status.assigned_ip || '-';
  let roleSummary = '待分配';
  if (running) {
    if (topoMode === 'mesh') {
      roleSummary = isOwner ? '👑 房主 · 网状 Mesh' : '成员 · 网状 Mesh';
    } else if (isOwner && isHub) {
      roleSummary = '👑 房主 · ⭐ 转发中心';
    } else if (isOwner) {
      roleSummary = '👑 房主（非转发中心）';
    } else if (isHub) {
      roleSummary = '⭐ 星形转发中心';
    } else {
      roleSummary = '成员 SPOKE';
    }
  }
  $('statusRole').textContent = roleSummary;

  // Always show & copy the Room Owner's game-connect IP in the primary banner card so players
  // pasting the IP into Minecraft/Terraria/Palworld connect to the game host even when Star
  // forwarding is delegated to a separate Hub member (shown clearly in subtext).
  const targetDisplayIP = status.host_ip || status.hub_ip || '10.10.0.1';
  const decoupledHub = topoMode === 'star' && status.hub_ip && status.host_ip && status.hub_ip !== status.host_ip;
  const hubLabelEl = $('statusHubLabel');
  const hubSubEl = $('statusHubSub');
  if (hubLabelEl) {
    if (topoMode === 'mesh') {
      hubLabelEl.textContent = '全互联 MESH · 房主 IP';
    } else if (decoupledHub) {
      hubLabelEl.textContent = '👑 房主游戏 IP';
    } else {
      hubLabelEl.textContent = '房主 HUB IP';
    }
  }
  if (hubSubEl) {
    if (!running) {
      hubSubEl.textContent = '游戏直连目标地址';
    } else if (topoMode === 'mesh') {
      hubSubEl.textContent = '全员直连 · 无需中心转发';
    } else if (decoupledHub) {
      hubSubEl.textContent = '⭐ 星形转发中心 ' + status.hub_ip + ' · 联机请填上方 IP';
    } else {
      hubSubEl.textContent = '游戏直连与星形转发中心';
    }
  }
  $('statusHostIP').textContent = running ? targetDisplayIP : '-';
  $('statusRoom').textContent = status.room_code ? ('#' + status.room_code) : '-';
  $('statusPeerID').textContent = status.peer_id ? ('Peer ' + status.peer_id.slice(-6)) : 'Peer -';
  $('statusMessage').textContent = status.message || '未连接';

  if (!running) {
    $('statusSignaling').textContent = 'STANDBY';
  } else if (reconnecting) {
    $('statusSignaling').textContent = 'RECONNECTING';
  } else if (status.signaling_state === 'connected') {
    $('statusSignaling').textContent = 'ONLINE';
  } else {
    $('statusSignaling').textContent = 'CONNECTING';
  }

  $('copyLocalIP').disabled = !running || !status.assigned_ip;
  $('copyRoomCode').disabled = !running || !status.room_code;
  $('copyInviteCode').disabled = !running || !status.invite_code;
  if ($('copyInviteLink')) $('copyInviteLink').disabled = !running || !status.invite_code;
  $('copyHostIP').disabled = !running;
  $('pingHostBtn').disabled = !running || !targetDisplayIP || targetDisplayIP === status.assigned_ip;
  $('startHost').disabled = running;

  renderTopologyControls();
  if (running && currentMembers.length) {
    renderTopology(currentMembers);
  }

  if (status.last_error) {
    $('lastError').textContent = status.last_error;
    $('lastError').hidden = false;
  } else {
    $('lastError').hidden = true;
  }
}

function looksLikeShareToken(raw) {
  if (!raw) return false;
  const s = raw.trim();
  const lower = s.toLowerCase();
  return s.indexOf('LP1-') === 0 ||
    s.indexOf('LPN1-') === 0 ||
    lower.indexOf('lanparty://') === 0 ||
    lower.indexOf('http://') === 0 ||
    lower.indexOf('https://') === 0;
}

async function applyImportedNodeConfig(cfg, connectNow) {
  if (!cfg || !cfg.s) return false;
  $('serverUrl').value = cfg.s;
  $('groupSecret').value = typeof cfg.k === 'string' ? cfg.k : '';
  $('relayAddr').value = typeof cfg.l === 'string' ? cfg.l : '';
  if ($('quickServerUrl')) $('quickServerUrl').value = cfg.s;
  if ($('quickGroupSecret')) $('quickGroupSecret').value = typeof cfg.k === 'string' ? cfg.k : '';
  if (cfg.n) {
    const profiles = loadServerProfiles();
    const relay = typeof cfg.l === 'string' ? cfg.l : '';
    const exists = profiles.some(function (p) { return p.server_url === cfg.s && (p.relay_addr || '') === relay; });
    if (!exists) {
      profiles.unshift({
        name: cfg.n,
        server_url: cfg.s,
        group_secret: typeof cfg.k === 'string' ? cfg.k : '',
        relay_addr: relay
      });
      writeServerProfiles(profiles.slice(0, 12));
    }
  }
  saveForm();
  renderServerProfiles();
  addLog('sys', '已导入节点配置：' + (cfg.n ? (cfg.n + ' · ') : '') + cfg.s);
  toast('已导入节点配置' + (cfg.n ? ('：' + cfg.n) : ''), true);
  if (connectNow) {
    await connectSignalingAndRefresh(true);
  }
  return true;
}

let invitePreviewTimer = null;
async function previewInviteInput() {
  const preview = $('invitePreview');
  if (!preview) return;
  const raw = value('inviteInput');
  if (!looksLikeShareToken(raw)) {
    preview.hidden = true;
    preview.textContent = '';
    return;
  }
  try {
    const inv = await backend().ParseInvite(raw);
    const parts = ['已识别房间邀请：#' + inv.r];
    if (inv.g) parts.push(inv.g);
    if (inv.s) parts.push(inv.s);
    if (inv.l) parts.push('中继 ' + inv.l);
    preview.textContent = parts.join(' · ');
    preview.hidden = false;
    return;
  } catch (_) {}
  if (typeof backend().ParseNodeShareCode === 'function') {
    try {
      const cfg = await backend().ParseNodeShareCode(raw);
      const parts = ['已识别节点配置'];
      if (cfg.n) parts.push(cfg.n);
      if (cfg.s) parts.push(cfg.s);
      if (cfg.l) parts.push('中继 ' + cfg.l);
      preview.textContent = parts.join(' · ') + '（点击「加入 / 导入」立即生效）';
      preview.hidden = false;
      return;
    } catch (_) {}
  }
  preview.hidden = true;
  preview.textContent = '';
}

async function joinFromQuickInput() {
  const raw = value('inviteInput');
  if (!raw) {
    toast('请先输入房间号或粘贴邀请/节点分享口令');
    $('inviteInput').focus();
    return;
  }
  if (looksLikeShareToken(raw)) {
    try {
      const inv = await backend().ParseInvite(raw);
      if (inv.s) {
        $('serverUrl').value = inv.s;
        $('groupSecret').value = typeof inv.k === 'string' ? inv.k : '';
        $('relayAddr').value = typeof inv.l === 'string' ? inv.l : '';
      } else {
        if (typeof inv.k === 'string') $('groupSecret').value = inv.k;
        if (typeof inv.l === 'string') $('relayAddr').value = inv.l;
      }
      saveForm();
      renderServerProfiles();
      const label = inv.g ? ('#' + inv.r + ' · ' + inv.g) : ('#' + inv.r);
      addLog('sys', '已解析邀请口令：房间 ' + label + ' (' + inv.s + ')');
      await joinRoomDirect(inv.r, inv.p || rawValue('joinPassword'));
      return;
    } catch (_) {}

    if (typeof backend().ParseNodeShareCode === 'function') {
      try {
        const cfg = await backend().ParseNodeShareCode(raw);
        $('inviteInput').value = '';
        previewInviteInput();
        await applyImportedNodeConfig(cfg, true);
        return;
      } catch (err) {
        toast('口令或链接无效：' + errorText(err));
        return;
      }
    }
    toast('口令或链接无效，请检查是否复制完整');
    return;
  }
  const code = raw.replace(/^#/, '').trim();
  await joinRoomDirect(code, rawValue('joinPassword'));
}

/* Diagnostics report export */
async function copyDiagnosticsReport() {
  try {
    const report = await backend().ExportDiagnostics(value('serverUrl'), eventLogEntries.slice(0, 40));
    await copyText(report, '诊断报告', '已复制脱敏诊断报告（可直接发给房主或开发者排障）');
  } catch (err) {
    toast('导出诊断报告失败：' + errorText(err));
  }
}

/* Update check & In-App Auto-Update Modal */
let updateDownloadBusy = false;

function showUpdateModal(info) {
  const modal = $('updateModal');
  if (!modal || !info) return;
  latestUpdateInfo = info;
  const curVer = info.current_version || currentVersionLabel || 'dev';
  const latestVer = info.latest_version || '';
  if ($('updateModalTitle')) {
    $('updateModalTitle').textContent = info.has_update
      ? ('发现新版本 ' + latestVer)
      : ('软件更新（最新正式版 ' + latestVer + '）');
  }
  if ($('updateVersionMeta')) {
    const srcLabel = info.source === 'vps_mirror' ? 'VPS 节点镜像' : 'GitHub 官方源';
    $('updateVersionMeta').textContent = curVer + ' → ' + latestVer + ' · ' + srcLabel + ' · SHA-256 校验';
  }
  if ($('updateAssetLine')) {
    const parts = [];
    if (info.asset_name) parts.push('匹配安装包：' + info.asset_name);
    if (info.asset_size > 0) parts.push(formatBytes(info.asset_size));
    $('updateAssetLine').textContent = parts.length ? parts.join(' · ') : '点击下方按钮查看发布页并下载对应平台安装包。';
  }
  if ($('updateNotesBox')) {
    $('updateNotesBox').textContent = info.body || info.summary || '包含最新稳定性修复与性能优化。';
  }
  const mirrorRow = $('updatePreferMirrorRow');
  const mirrorChk = $('updatePreferMirror');
  if (mirrorRow && mirrorChk) {
    mirrorRow.hidden = !info.mirror_ready;
    mirrorChk.checked = info.source === 'vps_mirror';
  }
  const startBtn = $('startAutoUpdateBtn');
  if (startBtn) {
    const supported = !!(info.can_auto_apply && typeof backend().DownloadAndApplyUpdate === 'function');
    startBtn.hidden = !supported;
    startBtn.disabled = updateDownloadBusy;
    startBtn.textContent = updateDownloadBusy ? '正在更新...' : '一键下载并更新';
  }
  if (!updateDownloadBusy && $('updateProgressWrap')) {
    $('updateProgressWrap').hidden = true;
  }
  modal.hidden = false;
}

function hideUpdateModal() {
  if (updateDownloadBusy) return;
  const modal = $('updateModal');
  if (modal) modal.hidden = true;
}

function handleUpdateProgress(ev) {
  if (!ev) return;
  const wrap = $('updateProgressWrap');
  const bar = $('updateProgressBar');
  const txt = $('updateProgressText');
  if (wrap) wrap.hidden = false;
  if (bar && typeof ev.percent === 'number') {
    bar.style.width = Math.max(0, Math.min(100, ev.percent)) + '%';
  }
  if (txt) {
    if (ev.phase === 'error') {
      txt.textContent = '更新失败：' + (ev.error || ev.message || '未知错误');
    } else if (ev.phase === 'downloading') {
      const srcTag = ev.source === 'vps_mirror' ? 'VPS 加速' : 'GitHub';
      const sizeStr = ev.total_bytes > 0
        ? (formatBytes(ev.downloaded_bytes) + ' / ' + formatBytes(ev.total_bytes))
        : formatBytes(ev.downloaded_bytes);
      txt.textContent = '正在下载（' + srcTag + '）' + ev.percent + '% · ' + sizeStr;
    } else {
      txt.textContent = ev.message || '正在处理更新...';
    }
  }
}

async function startAutoUpdate() {
  if (updateDownloadBusy || typeof backend().DownloadAndApplyUpdate !== 'function') return;
  updateDownloadBusy = true;
  const startBtn = $('startAutoUpdateBtn');
  const cancelBtn = $('cancelUpdateModal');
  const closeBtn = $('closeUpdateModal');
  if (startBtn) {
    startBtn.disabled = true;
    startBtn.textContent = '正在下载校验...';
  }
  if (cancelBtn) cancelBtn.disabled = true;
  if (closeBtn) closeBtn.disabled = true;
  const preferMirror = !!($('updatePreferMirror') && !$('updatePreferMirrorRow').hidden && $('updatePreferMirror').checked);
  try {
    const res = await backend().DownloadAndApplyUpdate(preferMirror);
    addLog('sys', res.message || ('已完成 ' + res.version + ' 更新准备'));
    toast(res.message || '校验通过，正在启动更新...', true);
    if (!res.will_quit && startBtn) {
      startBtn.textContent = '已就绪';
    }
  } catch (err) {
    const msg = errorText(err);
    addLog('err', '自动更新失败：' + msg);
    toast('自动更新失败：' + msg);
    if (startBtn) {
      startBtn.disabled = false;
      startBtn.textContent = '重试下载更新';
    }
  } finally {
    updateDownloadBusy = false;
    if (cancelBtn) cancelBtn.disabled = false;
    if (closeBtn) closeBtn.disabled = false;
  }
}

async function checkForUpdates(manual) {
  if (typeof backend().CheckUpdate !== 'function') return;
  const btn = $('checkUpdateBtn');
  if (manual && btn) {
    btn.disabled = true;
    btn.textContent = '检查中...';
  }
  try {
    const info = await backend().CheckUpdate();
    latestUpdateInfo = info;
    const badge = $('updateBadge');
    if (badge) {
      if (info && info.has_update) {
        badge.textContent = '发现新版本 ' + info.latest_version + ' ↗';
        badge.title = info.summary || ('点击一键更新至 ' + info.latest_version);
        badge.hidden = false;
      } else {
        badge.hidden = true;
      }
    }
    if (lastPreflightRes) renderPreflightTable(lastPreflightRes);
    if (manual) {
      if (info && info.has_update) {
        showUpdateModal(info);
      } else if (info && info.latest_version) {
        const isDev = !info.current_version || info.current_version === 'dev';
        if (isDev) {
          toast('当前为开发版（dev），最新正式版为 ' + info.latest_version, true);
        } else {
          toast('当前已是最新版本（' + info.latest_version + '）', true);
        }
      }
    }
  } catch (err) {
    if (manual) {
      toast('检查更新失败：' + errorText(err));
    }
  } finally {
    if (manual && btn) {
      btn.disabled = false;
      btn.textContent = '检查更新';
    }
  }
}

/* Saved Server Profiles */
const PROFILES_STORAGE_KEY = 'lanparty.profiles.v1';

function loadServerProfiles() {
  try {
    const raw = localStorage.getItem(PROFILES_STORAGE_KEY);
    if (!raw) return [];
    const parsed = JSON.parse(raw);
    if (!Array.isArray(parsed)) return [];
    let migrated = false;
    const norm = parsed.map(function (p) {
      if (!p || typeof p !== 'object') return null;
      if (!p.server_url && p.serverUrl) {
        migrated = true;
        return {
          name: p.name || defaultProfileName(p.serverUrl),
          server_url: p.serverUrl,
          group_secret: typeof p.groupSecret === 'string' ? p.groupSecret : (p.group_secret || ''),
          relay_addr: typeof p.relayAddr === 'string' ? p.relayAddr : (p.relay_addr || '')
        };
      }
      return p;
    }).filter(function (p) { return p && p.server_url; });
    if (migrated) writeServerProfiles(norm);
    return norm;
  } catch (_) {
    return [];
  }
}

function writeServerProfiles(profiles) {
  try {
    localStorage.setItem(PROFILES_STORAGE_KEY, JSON.stringify(profiles));
  } catch (_) {}
}

function defaultProfileName(serverUrl) {
  try {
    const u = new URL(serverUrl);
    return u.hostname || '自定义节点';
  } catch (_) {
    return '自定义节点';
  }
}

function renderServerProfiles() {
  const wrap = $('serverProfilesList');
  const quickWrap = $('quickProfilesWrap');
  const quickList = $('quickProfilesList');
  const profiles = loadServerProfiles();
  const curUrl = value('serverUrl');
  const curRelay = value('relayAddr');
  const curSecret = rawValue('groupSecret');

  if (wrap) {
    wrap.textContent = '';
    if (!profiles.length) {
      const empty = document.createElement('span');
      empty.className = 'muted';
      empty.style.fontSize = '12px';
      empty.textContent = '暂无预设，填写下方地址后可一键保存切换';
      wrap.appendChild(empty);
    } else {
      profiles.forEach(function (p, idx) {
        const chip = document.createElement('span');
        const isActive = p.server_url === curUrl && (p.relay_addr || '') === curRelay && (p.group_secret || '') === curSecret;
        chip.className = 'profile-chip' + (isActive ? ' active' : '');

        const useBtn = document.createElement('button');
        useBtn.type = 'button';
        useBtn.className = 'profile-chip-use';
        useBtn.textContent = p.name;
        useBtn.title = p.server_url + (p.relay_addr ? (' · 中继 ' + p.relay_addr) : '');
        useBtn.addEventListener('click', function () {
          selectServerProfile(p);
        });

        const delBtn = document.createElement('button');
        delBtn.type = 'button';
        delBtn.className = 'profile-chip-del';
        delBtn.textContent = '×';
        delBtn.title = '删除预设 ' + p.name;
        delBtn.addEventListener('click', function () {
          const next = loadServerProfiles();
          next.splice(idx, 1);
          writeServerProfiles(next);
          renderServerProfiles();
          toast('已删除预设：' + p.name, true);
        });

        chip.appendChild(useBtn);
        chip.appendChild(delBtn);
        wrap.appendChild(chip);
      });
    }
  }

  if (quickWrap && quickList) {
    quickList.textContent = '';
    quickWrap.hidden = !profiles.length;
    profiles.forEach(function (p) {
      const chip = document.createElement('span');
      const isActive = p.server_url === curUrl && (p.relay_addr || '') === curRelay && (p.group_secret || '') === curSecret;
      chip.className = 'profile-chip' + (isActive ? ' active' : '');

      const useBtn = document.createElement('button');
      useBtn.type = 'button';
      useBtn.className = 'profile-chip-use';
      useBtn.textContent = p.name;
      useBtn.title = p.server_url;
      useBtn.addEventListener('click', function () {
        selectServerProfile(p);
      });

      chip.appendChild(useBtn);
      quickList.appendChild(chip);
    });
  }
}

function selectServerProfile(p) {
  if (!p) return;
  $('serverUrl').value = p.server_url || '';
  $('relayAddr').value = p.relay_addr || '';
  $('groupSecret').value = p.group_secret || '';
  if ($('quickServerUrl')) $('quickServerUrl').value = p.server_url || '';
  if ($('quickGroupSecret')) $('quickGroupSecret').value = p.group_secret || '';
  saveForm();
  renderServerProfiles();
  hideSettingsModal();
  switchView('session');
  toast('已切换节点预设：' + p.name + '，正在连接信令...', true);
  connectSignalingAndRefresh(false);
}

function saveCurrentAsProfile() {
  const serverUrl = value('serverUrl');
  if (!serverUrl) {
    toast('请先填写信令服务器地址');
    $('serverUrl').focus();
    return;
  }
  const nameInput = $('profileNameInput');
  const name = (nameInput ? nameInput.value.trim() : '') || defaultProfileName(serverUrl);
  const profiles = loadServerProfiles();
  const entry = {
    name: name,
    server_url: serverUrl,
    relay_addr: value('relayAddr'),
    group_secret: rawValue('groupSecret')
  };
  const existingIdx = profiles.findIndex(function (p) { return p.name === name; });
  if (existingIdx >= 0) {
    profiles[existingIdx] = entry;
  } else {
    profiles.push(entry);
    if (profiles.length > 12) profiles.shift();
  }
  writeServerProfiles(profiles);
  if (nameInput) nameInput.value = '';
  renderServerProfiles();
  toast('已保存节点预设：' + name, true);
}

/* Close guard modal (covers active game room, active voice channel, and ongoing transfers) */
let trayAvailableState = false;

function showCloseGuard(evt) {
  const modal = $('closeGuardModal');
  const title = $('closeGuardTitle');
  const desc = $('closeGuardDesc');
  if (!modal) return;
  const quitBtn = $('closeGuardQuit');
  const minBtn = $('closeGuardMinimise');
  const cancelBtn = $('closeGuardCancel');
  const hasTray = (evt && typeof evt.tray_available === 'boolean') ? evt.tray_available : trayAvailableState;
  if (quitBtn) { quitBtn.disabled = false; quitBtn.textContent = '断开并退出'; }
  if (minBtn) {
    minBtn.disabled = false;
    minBtn.textContent = hasTray ? '收进托盘继续挂机' : '最小化继续挂机';
  }
  if (cancelBtn) cancelBtn.disabled = false;

  const inRoom = !!(evt && (typeof evt.in_room === 'boolean' ? evt.in_room : evt.room_code));
  const inVoice = !!(evt && evt.in_voice);
  const activeTransfers = (evt && Number(evt.active_transfers)) || 0;
  const streaming = !!(evt && evt.streaming);
  const parts = [];
  if (inRoom) {
    const room = evt.room_code ? ('#' + evt.room_code) : '当前房间';
    const isOwner = typeof evt.is_owner === 'boolean' ? evt.is_owner : (evt.role === 'host');
    const isHub = !!evt.is_hub;
    const topoMode = evt.topology_mode || 'star';
    const topoSupported = Number(evt.topology_rev) > 0;
    const memberCount = Number(evt.member_count) || 0;
    let roleLabel = '成员';
    if (isOwner) {
      if (!topoSupported) {
        roleLabel = memberCount > 1
          ? '房主 HUB（旧版服务端，退出将导致全房断连）'
          : '房主 HUB';
      } else if (memberCount <= 1) {
        roleLabel = '房主（当前仅剩你一人，退出后房间将自动回收）';
      } else if (topoMode === 'mesh') {
        roleLabel = '房主（退出后房主权限将自动移交给下一位在线成员，房间继续保留）';
      } else if (isHub) {
        roleLabel = '房主兼转发中心（退出后房主与转发中心将自动移交给下一位在线成员，房间继续保留）';
      } else {
        roleLabel = '房主（退出后房主权限将自动移交给下一位在线成员，当前转发中心与房间继续保留）';
      }
    } else if (isHub && topoSupported) {
      roleLabel = '星形转发中心（退出后系统将自动切由其他在线成员接管，房间继续保留）';
    }
    parts.push('游戏房间 ' + room + '（' + roleLabel + '）');
  }
  if (streaming) {
    parts.push('正在向房间直播共享游戏画面');
  }
  if (inVoice) {
    parts.push('语音频道「' + (evt.voice_channel || '开黑语音') + '」');
  }
  if (activeTransfers > 0) {
    parts.push(activeTransfers + ' 项进行中的文件传输');
  }

  if (title) {
    if (inRoom) title.textContent = '联机隧道正在运行中';
    else if (inVoice) title.textContent = '语音频道正在通话中';
    else title.textContent = '仍有活跃任务正在运行';
  }
  const suggest = hasTray ? '建议收进系统托盘继续后台挂机。' : '建议最小化继续后台挂机。';
  if (desc) {
    desc.textContent = parts.length
      ? ('当前正在运行：' + parts.join('、') + '。直接退出会中断连接，' + suggest)
      : ('当前仍有活跃连接，' + suggest);
  }
  modal.hidden = false;
}

function hideCloseGuard() {
  const modal = $('closeGuardModal');
  if (modal) modal.hidden = true;
}

const CLOSE_TO_TRAY_KEY = 'lanparty.close_to_tray';
function syncCloseToTrayPref(enabled) {
  const on = !!enabled;
  try { localStorage.setItem(CLOSE_TO_TRAY_KEY, on ? '1' : '0'); } catch (_) {}
  if (typeof backend().SetCloseToTray === 'function') {
    backend().SetCloseToTray(on).catch(function () {});
  }
}

function applyTrayAvailability(avail) {
  trayAvailableState = !!avail;
  const row = $('closeToTrayRow');
  if (row) row.hidden = !trayAvailableState;
}

function initTrayPreference() {
  const toggle = $('closeToTray');
  let saved = false;
  try { saved = localStorage.getItem(CLOSE_TO_TRAY_KEY) === '1'; } catch (_) {}
  if (toggle) {
    toggle.checked = saved;
    toggle.addEventListener('change', function () {
      syncCloseToTrayPref(toggle.checked);
      toast(toggle.checked ? '已开启：关闭窗口时直接收进系统托盘' : '已关闭：关闭窗口时按常规方式确认退出', true);
    });
  }
  syncCloseToTrayPref(saved);

  if (typeof backend().TrayAvailable === 'function') {
    backend().TrayAvailable().then(applyTrayAvailability).catch(function () {});
  }
  if (window.runtime && typeof window.runtime.EventsOn === 'function') {
    window.runtime.EventsOn('app:tray-state', function (evt) {
      if (evt && typeof evt.available === 'boolean') {
        applyTrayAvailability(evt.available);
      }
    });
  }
}

/* Sound cue toggle */
function syncSoundToggleUI() {
  const on = window.LPSound ? window.LPSound.isEnabled() : true;
  if ($('soundIconOn')) $('soundIconOn').hidden = !on;
  if ($('soundIconOff')) $('soundIconOff').hidden = on;
  const btn = $('soundToggleBtn');
  if (btn) {
    const tip = on ? '提示音：已开启（点击静音）' : '提示音：已静音（点击开启）';
    btn.title = tip;
    btn.setAttribute('aria-label', tip);
  }
}

function initSoundToggle() {
  syncSoundToggleUI();
  const btn = $('soundToggleBtn');
  if (!btn || !window.LPSound) return;
  btn.addEventListener('click', function () {
    const next = window.LPSound.setEnabled(!window.LPSound.isEnabled());
    syncSoundToggleUI();
    if (next) window.LPSound.voiceJoin();
    toast(next ? '已开启开黑提示音' : '已静音开黑提示音', true);
  });
}

/* Collapsible Topology panel */
const TOPO_COLLAPSE_KEY = 'lanparty.topo_collapsed';
function applyTopoCollapsed(collapsed) {
  const grid = $('roomLiveGrid');
  const panel = $('topoPanel');
  const btn = $('toggleTopoBtn');
  if (grid) grid.classList.toggle('topo-collapsed', !!collapsed);
  if (panel) panel.classList.toggle('collapsed', !!collapsed);
  if (btn) btn.textContent = collapsed ? '展开' : '收起';
  try { localStorage.setItem(TOPO_COLLAPSE_KEY, collapsed ? '1' : '0'); } catch (_) {}
}

function initTopologyCollapse() {
  let saved = false;
  try { saved = localStorage.getItem(TOPO_COLLAPSE_KEY) === '1'; } catch (_) {}
  applyTopoCollapsed(saved);
  const btn = $('toggleTopoBtn');
  if (btn) {
    btn.addEventListener('click', function () {
      const panel = $('topoPanel');
      const next = !(panel && panel.classList.contains('collapsed'));
      applyTopoCollapsed(next);
    });
  }
}

function syncLocalConfigToBackend() {
  if (typeof backend().SaveLocalConfig !== 'function') return;
  try {
    backend().SaveLocalConfig({
      server_url: value('serverUrl'),
      relay_addr: value('relayAddr'),
      group_secret: rawValue('groupSecret'),
      player_name: value('playerName') || 'Player'
    }).catch(function () {});
  } catch (_) {}
}

function saveForm() {
  ['serverUrl', 'groupSecret', 'playerName', 'relayAddr', 'hostGame', 'hostTitle', 'hostGamePort'].forEach(function (id) {
    const el = $(id);
    if (!el) return;
    try { localStorage.setItem('lanparty.' + id, el.value); } catch (_) {}
  });
  syncLocalConfigToBackend();
}

function loadForm() {
  ['serverUrl', 'groupSecret', 'playerName', 'relayAddr', 'hostGame', 'hostTitle', 'hostGamePort'].forEach(function (id) {
    const el = $(id);
    if (!el) return;
    try {
      const saved = localStorage.getItem('lanparty.' + id);
      if (saved) el.value = saved;
    } catch (_) {}
  });
  if ($('quickServerUrl')) $('quickServerUrl').value = value('serverUrl');
  if ($('quickGroupSecret')) $('quickGroupSecret').value = rawValue('groupSecret');
  ['hostGame', 'hostTitle', 'hostGamePort'].forEach(function (id) {
    const input = $(id);
    if (!input) return;
    input.addEventListener('change', function () {
      saveForm();
    });
  });
  ['serverUrl', 'relayAddr', 'groupSecret'].forEach(function (id) {
    const input = $(id);
    if (!input) return;
    input.addEventListener('change', function () {
      renderServerProfiles();
    });
  });
}

async function hydrateLocalConfigFromBackend() {
  if (typeof backend().GetLocalConfig !== 'function') return;
  try {
    const cfg = await backend().GetLocalConfig();
    if (cfg && cfg.server_url && !value('serverUrl')) {
      $('serverUrl').value = cfg.server_url;
      if (cfg.group_secret) $('groupSecret').value = cfg.group_secret;
      if (cfg.relay_addr) $('relayAddr').value = cfg.relay_addr;
      if (cfg.player_name && !value('playerName')) $('playerName').value = cfg.player_name;
      if ($('quickServerUrl')) $('quickServerUrl').value = cfg.server_url;
      if ($('quickGroupSecret')) $('quickGroupSecret').value = cfg.group_secret || '';
      saveForm();
      renderServerProfiles();
    } else if (value('serverUrl')) {
      // Existing user upgrading from localStorage-only config: mirror to Go config.json.
      syncLocalConfigToBackend();
    }
  } catch (_) {}
}

async function handleDeepLinkAction(act) {
  if (!act || !act.action || act.action === 'launch') return;
  switchView('session');

  if (act.action === 'setup' && act.node_config) {
    const curUrl = value('serverUrl');
    const targetUrl = act.node_config.s || '';
    if (currentStatus && currentStatus.running) {
      if (!window.confirm('收到外部节点配置（' + targetUrl + '），当前正在联机房间 #' + currentStatus.room_code + ' 中。\n确定要导入新节点配置吗？（不会自动断开当前房间）')) {
        return;
      }
      await applyImportedNodeConfig(act.node_config, false);
      return;
    }
    if (curUrl && curUrl !== targetUrl) {
      if (!window.confirm('确定导入并切换到好友分享的节点配置？\n\n目标节点：' + (act.node_config.n ? (act.node_config.n + ' · ') : '') + targetUrl)) {
        return;
      }
    }
    await applyImportedNodeConfig(act.node_config, true);
    return;
  }

  if (act.action === 'join') {
    const targetRoom = act.room_code || (act.invite && act.invite.r) || '';
    if (currentStatus && currentStatus.running) {
      if (currentStatus.room_code === targetRoom) {
        toast('你已经在房间 #' + targetRoom + ' 中', true);
        return;
      }
      if (!window.confirm('当前正在房间 #' + currentStatus.room_code + ' 中，是否退出当前房间并加入房间 #' + targetRoom + '？')) {
        return;
      }
      if (typeof backend().StopAgentAndWait === 'function') {
        try { await backend().StopAgentAndWait(); } catch (_) {}
      } else {
        try { await backend().StopAgent(); } catch (_) {}
        await new Promise(function (r) { setTimeout(r, 350); });
      }
    }
    if (act.invite && act.invite.s) {
      $('serverUrl').value = act.invite.s;
      $('groupSecret').value = typeof act.invite.k === 'string' ? act.invite.k : '';
      $('relayAddr').value = typeof act.invite.l === 'string' ? act.invite.l : '';
      if ($('quickServerUrl')) $('quickServerUrl').value = act.invite.s;
      if ($('quickGroupSecret')) $('quickGroupSecret').value = typeof act.invite.k === 'string' ? act.invite.k : '';
      saveForm();
      renderServerProfiles();
    }
    if (!targetRoom) {
      toast('外部进房链接缺少房间号');
      return;
    }
    addLog('sys', '通过外部链接加入房间 #' + targetRoom);
    await joinRoomDirect(targetRoom, act.room_pass || (act.invite && act.invite.p) || '');
    return;
  }

  if (act.action === 'host') {
    if (act.game && $('hostGame')) $('hostGame').value = act.game;
    if (act.title && $('hostTitle')) $('hostTitle').value = act.title;
    if (act.game_port && $('hostGamePort')) $('hostGamePort').value = String(act.game_port);
    if (act.room_code && $('hostRoomCode')) $('hostRoomCode').value = act.room_code;
    if (typeof act.room_pass === 'string' && $('hostPassword')) $('hostPassword').value = act.room_pass;
    saveForm();

    if (currentStatus && currentStatus.running) {
      toast('当前已在房间 #' + currentStatus.room_code + ' 中，如需新建请先退出', false);
      return;
    }
    if (act.auto_start && value('serverUrl')) {
      addLog('sys', '通过外部链接自动创建房间' + (act.game ? ('（' + act.game + '）') : ''));
      await startHostRoom();
    } else {
      await setCreateDrawerOpen(true);
      toast('已从外部链接预填建房参数，确认后点击「创建房间」', true);
    }
  }
}

function init() {
  initTheme();
  initSoundToggle();
  initTopologyCollapse();
  initTrayPreference();
  loadForm();
  renderServerProfiles();
  refreshPreflight();
  renderTopology([]);

  document.querySelectorAll('.nav-item[data-view]').forEach(function (btn) {
    btn.addEventListener('click', function () {
      switchView(btn.dataset.view);
    });
  });

  $('openSettingsModal').addEventListener('click', showSettingsModal);
  $('openSettingsQuick').addEventListener('click', showSettingsModal);
  $('openFullSettingsBtn').addEventListener('click', showSettingsModal);
  $('closeSettingsModal').addEventListener('click', function () { hideSettingsModal(true); });
  $('cancelSettingsModal').addEventListener('click', function () { hideSettingsModal(true); });
  $('settingsModal').addEventListener('click', function (e) {
    if (e.target === $('settingsModal')) hideSettingsModal(true);
  });
  $('openDiagQuick').addEventListener('click', function () { switchView('diagnostics'); });
  $('recheckNetQuick').addEventListener('click', function () { runNetCheck(); });
  $('reconnectNodeBtn').addEventListener('click', function () { connectSignalingAndRefresh(true); });
  $('disconnectNodeBtn').addEventListener('click', function () { disconnectSignaling(false); });
  $('disconnectNodeQuick').addEventListener('click', function () { disconnectSignaling(false); });
  $('disconnectNodeSettings').addEventListener('click', function () {
    hideSettingsModal();
    disconnectSignaling(false);
    switchView('session');
  });
  $('quickConnectBtn').addEventListener('click', async function () {
    const url = value('quickServerUrl');
    if (!url) {
      toast('请先填写信令服务器地址，或直接粘贴好友分享的 LPN1- 节点口令');
      $('quickServerUrl').focus();
      return;
    }
    if (looksLikeShareToken(url) && typeof backend().ParseNodeShareCode === 'function') {
      try {
        const cfg = await backend().ParseNodeShareCode(url);
        await applyImportedNodeConfig(cfg, true);
        return;
      } catch (_) {}
    }
    $('serverUrl').value = url;
    $('groupSecret').value = rawValue('quickGroupSecret');
    saveForm();
    renderServerProfiles();
    connectSignalingAndRefresh(true);
  });
  $('quickServerUrl').addEventListener('keydown', function (e) {
    if (e.key === 'Enter') $('quickConnectBtn').click();
  });
  $('quickGroupSecret').addEventListener('keydown', function (e) {
    if (e.key === 'Enter') $('quickConnectBtn').click();
  });
  $('applyAndReconnectNode').addEventListener('click', function () {
    saveForm();
    if ($('quickServerUrl')) $('quickServerUrl').value = value('serverUrl');
    if ($('quickGroupSecret')) $('quickGroupSecret').value = rawValue('groupSecret');
    renderServerProfiles();
    hideSettingsModal();
    switchView('session');
    connectSignalingAndRefresh(true);
  });

  $('toggleCreateRoom').addEventListener('click', function () {
    setCreateDrawerOpen(true);
  });
  $('closeCreateRoom').addEventListener('click', function () {
    setCreateDrawerOpen(false);
  });
  $('cancelCreateRoom').addEventListener('click', function () {
    setCreateDrawerOpen(false);
  });
  $('createRoomModal').addEventListener('click', function (e) {
    if (e.target === $('createRoomModal')) setCreateDrawerOpen(false);
  });
  $('toggleEventLog').addEventListener('click', function () {
    eventLogUserToggled = true;
    setEventLogExpanded(!eventLogExpanded);
  });

  document.querySelectorAll('[data-preset-game]').forEach(function (chip) {
    chip.addEventListener('click', function () {
      $('hostGame').value = chip.dataset.presetGame;
      $('hostGamePort').value = chip.dataset.presetPort;
      if (!$('hostTitle').value) $('hostTitle').value = chip.dataset.presetGame + ' Party';
      syncGamePresetChips();
      saveForm();
      toast('已套用预设：' + chip.dataset.presetGame + ' (' + chip.dataset.presetPort + ')', true);
    });
  });
  if ($('hostGame')) $('hostGame').addEventListener('input', syncGamePresetChips);
  if ($('hostGamePort')) $('hostGamePort').addEventListener('input', syncGamePresetChips);

  $('toggleSecret').addEventListener('click', function () {
    const input = $('groupSecret');
    const hidden = input.type === 'password';
    input.type = hidden ? 'text' : 'password';
    $('toggleSecret').textContent = hidden ? '隐藏' : '显示';
  });

  $('inviteInput').addEventListener('input', function () {
    clearTimeout(invitePreviewTimer);
    invitePreviewTimer = setTimeout(previewInviteInput, 120);
  });
  $('inviteInput').addEventListener('keydown', function (e) {
    if (e.key === 'Enter') joinFromQuickInput();
  });

  $('lobbyFilter').addEventListener('input', function () { renderRooms(); });
  $('recheckPreflight').addEventListener('click', refreshPreflight);
  $('recheckPreflightSettings').addEventListener('click', refreshPreflight);
  $('checkUpdateBtn').addEventListener('click', function () { checkForUpdates(true); });
  $('saveServerProfile').addEventListener('click', saveCurrentAsProfile);
  $('copyDiagnostics').addEventListener('click', copyDiagnosticsReport);
  $('copyDiagnosticsNet').addEventListener('click', copyDiagnosticsReport);
  $('refreshRooms').addEventListener('click', refreshRooms);
  $('runNetCheck').addEventListener('click', runNetCheck);
  $('randomRoom').addEventListener('click', randomRoom);
  $('startHost').addEventListener('click', startHostRoom);
  $('applyAndJoinInvite').addEventListener('click', joinFromQuickInput);
  $('stopAgent').addEventListener('click', stopAgent);
  $('dockStop').addEventListener('click', stopAgent);
  $('clearLog').addEventListener('click', function () {
    $('eventLog').textContent = '';
    eventLogEntries.length = 0;
    if ($('eventLogLatest')) {
      $('eventLogLatest').textContent = '暂无日志';
      $('eventLogLatest').title = '';
    }
  });

  $('joinPassCancel').addEventListener('click', hideJoinPassModal);
  $('joinPassConfirm').addEventListener('click', function () {
    if (!pendingPasswordRoom) return;
    const room = pendingPasswordRoom;
    const pass = rawValue('joinPassModalInput');
    hideJoinPassModal();
    joinRoomDirect(room.room_code, pass);
  });
  $('joinPassModalInput').addEventListener('keydown', function (e) {
    if (e.key === 'Enter') $('joinPassConfirm').click();
  });
  $('joinPassModal').addEventListener('click', function (e) {
    if (e.target === $('joinPassModal')) hideJoinPassModal();
  });

  $('updateBadge').addEventListener('click', function () {
    if (latestUpdateInfo && $('updateModal')) {
      showUpdateModal(latestUpdateInfo);
      return;
    }
    const url = (latestUpdateInfo && latestUpdateInfo.release_url) || '';
    if (typeof backend().OpenReleaseURL === 'function') {
      backend().OpenReleaseURL(url).catch(function (err) {
        toast('打开下载页失败：' + errorText(err));
      });
    }
  });
  if ($('closeUpdateModal')) $('closeUpdateModal').addEventListener('click', hideUpdateModal);
  if ($('cancelUpdateModal')) $('cancelUpdateModal').addEventListener('click', hideUpdateModal);
  if ($('updateModal')) {
    $('updateModal').addEventListener('click', function (e) {
      if (e.target === $('updateModal')) hideUpdateModal();
    });
  }
  if ($('openUpdateReleasePage')) {
    $('openUpdateReleasePage').addEventListener('click', function () {
      const url = (latestUpdateInfo && latestUpdateInfo.release_url) || '';
      if (typeof backend().OpenReleaseURL === 'function') {
        backend().OpenReleaseURL(url).catch(function (err) {
          toast('打开下载页失败：' + errorText(err));
        });
      }
    });
  }
  if ($('startAutoUpdateBtn')) {
    $('startAutoUpdateBtn').addEventListener('click', startAutoUpdate);
  }

  $('closeGuardCancel').addEventListener('click', hideCloseGuard);
  $('closeGuardMinimise').addEventListener('click', function () {
    hideCloseGuard();
    if (typeof backend().HideToTray === 'function') {
      backend().HideToTray().catch(function () {
        if (typeof backend().MinimiseWindow === 'function') backend().MinimiseWindow();
      });
    } else if (typeof backend().MinimiseWindow === 'function') {
      backend().MinimiseWindow();
    }
  });
  $('closeGuardQuit').addEventListener('click', function () {
    const quitBtn = $('closeGuardQuit');
    const minBtn = $('closeGuardMinimise');
    const cancelBtn = $('closeGuardCancel');
    if (quitBtn) { quitBtn.disabled = true; quitBtn.textContent = '正在断开...'; }
    if (minBtn) minBtn.disabled = true;
    if (cancelBtn) cancelBtn.disabled = true;
    if (typeof backend().ForceQuit === 'function') {
      backend().ForceQuit();
    }
  });
  $('closeGuardModal').addEventListener('click', function (e) {
    if (e.target === $('closeGuardModal')) hideCloseGuard();
  });

  // Global desktop keyboard shortcuts
  document.addEventListener('keydown', function (e) {
    if (e.key === 'Escape') {
      if ($('createRoomModal') && !$('createRoomModal').hidden) setCreateDrawerOpen(false);
      if ($('settingsModal') && !$('settingsModal').hidden) hideSettingsModal(true);
      if ($('joinPassModal') && !$('joinPassModal').hidden) hideJoinPassModal();
      if ($('closeGuardModal') && !$('closeGuardModal').hidden) hideCloseGuard();
      if ($('updateModal') && !$('updateModal').hidden) hideUpdateModal();
      if ($('voiceSettingsModal') && !$('voiceSettingsModal').hidden) $('voiceSettingsModal').hidden = true;
      if ($('publishShelfModal') && !$('publishShelfModal').hidden) $('publishShelfModal').hidden = true;
      if ($('streamStartModal') && !$('streamStartModal').hidden) $('streamStartModal').hidden = true;
      return;
    }

    const mod = e.ctrlKey || e.metaKey;
    if (!mod || e.altKey) return;
    const tgt = e.target;
    if (tgt && (tgt.isContentEditable || /^(INPUT|TEXTAREA|SELECT)$/i.test(tgt.tagName || ''))) {
      return;
    }
    const k = (e.key || '').toLowerCase();

    if (k === 'm') {
      e.preventDefault();
      if (window.LPVoiceUI && typeof window.LPVoiceUI.toggleMute === 'function') {
        window.LPVoiceUI.toggleMute();
      }
      return;
    }
    if (k === 'd') {
      e.preventDefault();
      if (window.LPVoiceUI && typeof window.LPVoiceUI.toggleDeafen === 'function') {
        window.LPVoiceUI.toggleDeafen();
      }
      return;
    }
    if (k === ',') {
      e.preventDefault();
      showSettingsModal();
      return;
    }
    if (k === 'k') {
      e.preventDefault();
      switchView('session');
      if (currentStatus && currentStatus.running) {
        if ($('openPublishShelfBtn') && !$('openPublishShelfBtn').disabled) {
          $('openPublishShelfBtn').click();
        }
      } else if ($('lobbyFilter')) {
        $('lobbyFilter').focus();
        $('lobbyFilter').select();
      }
    }
  });

  $('copyLocalIP').addEventListener('click', function () {
    copyText(currentStatus.assigned_ip || '', '本机虚拟 IP');
  });
  $('copyRoomCode').addEventListener('click', function () {
    copyText(currentStatus.room_code || '', '房间号');
  });
  $('copyInviteCode').addEventListener('click', function () {
    copyText(currentStatus.invite_code || '', '房间邀请口令');
  });
  if ($('copyInviteLink')) {
    $('copyInviteLink').addEventListener('click', async function () {
      const code = currentStatus.invite_code || '';
      if (!code) return;
      if (typeof backend().BuildInviteShareLinks === 'function') {
        try {
          const links = await backend().BuildInviteShareLinks(code);
          await copyText(links.web_link || links.deep_link || code, '进房直达链接', '已复制进房直达链接（发到微信/QQ 群可直接点开）');
          return;
        } catch (err) {
          toast('生成分享链接失败：' + errorText(err));
          return;
        }
      }
      copyText(code, '房间邀请口令');
    });
  }
  async function shareCurrentNodeConfig(useWebLink) {
    const serverUrl = value('serverUrl');
    if (!serverUrl) {
      toast('请先填写信令服务器地址');
      if ($('serverUrl')) $('serverUrl').focus();
      return;
    }
    if (typeof backend().BuildNodeShareCode !== 'function') {
      toast('当前运行环境不支持生成节点分享码');
      return;
    }
    const name = value('profileNameInput') || defaultProfileName(serverUrl);
    try {
      const links = await backend().BuildNodeShareCode(name, serverUrl, rawValue('groupSecret'), value('relayAddr'));
      if (useWebLink) {
        await copyText(links.web_link, '节点分享链接', '已复制节点分享链接（发给好友点击即可一键导入节点与群密钥）');
      } else {
        await copyText(links.code, '节点配置口令', '已复制节点配置口令 (LPN1-...)，好友粘贴即可一键配置');
      }
    } catch (err) {
      toast('生成节点分享失败：' + errorText(err));
    }
  }
  if ($('copyNodeShareLink')) {
    $('copyNodeShareLink').addEventListener('click', function () { shareCurrentNodeConfig(true); });
  }
  if ($('copyNodeShareCode')) {
    $('copyNodeShareCode').addEventListener('click', function () { shareCurrentNodeConfig(false); });
  }
  if ($('copyLocalApiPath')) {
    $('copyLocalApiPath').addEventListener('click', async function () {
      if (typeof backend().LocalAPIDiscoveryPath !== 'function') return;
      try {
        const p = await backend().LocalAPIDiscoveryPath();
        await copyText(p || '', '插件发现文件路径', '已复制本地插件控制接口 ipc.json 路径');
      } catch (err) {
        toast('获取插件接口路径失败：' + errorText(err));
      }
    });
  }
  $('copyHostIP').addEventListener('click', function () {
    const targetIP = currentStatus.host_ip || currentStatus.hub_ip || '10.10.0.1';
    copyText(targetIP, '房主虚拟 IP');
  });
  $('pingHostBtn').addEventListener('click', function () {
    const targetIP = currentStatus.host_ip || currentStatus.hub_ip || '10.10.0.1';
    pingVirtualTarget(targetIP, '房主');
  });
  if ($('topoModeStarBtn')) {
    $('topoModeStarBtn').addEventListener('click', function () {
      if (currentTopologyMode() === 'star') return;
      // Pass empty hubPeerID so the server automatically elects the best-NAT/IPv6 online member as Star Hub.
      switchRoomTopology('star', '');
    });
  }
  if ($('topoModeMeshBtn')) {
    $('topoModeMeshBtn').addEventListener('click', function () {
      if (currentTopologyMode() === 'mesh') return;
      switchRoomTopology('mesh', '');
    });
  }
  if ($('topoHubSelect')) {
    $('topoHubSelect').addEventListener('change', function (e) {
      const nextHub = e.target.value;
      if (!nextHub) return;
      if (currentStatus && String(currentStatus.hub_peer_id) === String(nextHub) && currentTopologyMode() === 'star') return;
      switchRoomTopology('star', nextHub);
    });
  }
  if ($('roomLockToggleBtn')) {
    $('roomLockToggleBtn').addEventListener('click', toggleRoomLock);
  }

  window.LPApp = {
    backend: backend,
    getStatus: function () { return currentStatus; },
    getMembers: function () { return currentMembers; },
    getServerConfig: function () {
      return {
        serverUrl: ($('serverUrl') && $('serverUrl').value.trim()) || ($('quickServerUrl') && $('quickServerUrl').value.trim()) || '',
        groupSecret: ($('groupSecret') && $('groupSecret').value.trim()) || ($('quickGroupSecret') && $('quickGroupSecret').value.trim()) || '',
        playerName: ($('playerName') && $('playerName').value.trim()) || 'Player'
      };
    },
    showToast: function (msg, isError) { toast(msg, !isError); },
    addLog: addLog,
    formatBytes: formatBytes,
    formatRate: formatRate,
    rerenderMembers: function () { renderMembers(currentMembers); },
    rerenderTopology: function () { renderTopology(currentMembers); }
  };

  window.runtime.EventsOn('agent:state', function (st) {
    updateStatus(st);
    if (window.LPVoiceUI && typeof window.LPVoiceUI.onRoomStatusChange === 'function') {
      window.LPVoiceUI.onRoomStatusChange(st);
    }
    if (window.LPTransferUI && typeof window.LPTransferUI.onRoomStatusChange === 'function') {
      window.LPTransferUI.onRoomStatusChange(st);
    }
    if (window.LPStreamUI && typeof window.LPStreamUI.onRoomStatusChange === 'function') {
      window.LPStreamUI.onRoomStatusChange(st);
    }
  });
  window.runtime.EventsOn('agent:members', renderMembers);
  window.runtime.EventsOn('agent:error', function (evt) {
    if (!evt || !evt.message) return;
    toast(evt.message, false);
    topologySwitchPending = false;
    ownerTransferPending = false;
    roomLockPending = false;
    moderationPending = false;
    renderTopologyControls();
  });
  window.runtime.EventsOn('agent:kicked', function (evt) {
    let msg = '你已被房主移出房间';
    if (evt && evt.by_name) {
      msg = '你已被房主 ' + evt.by_name + ' 移出房间';
    }
    if (evt && evt.reason) {
      msg += '：' + evt.reason;
    }
    toast(msg, false);
    addLog('err', msg);
    switchView('session');
  });
  window.runtime.EventsOn('room:moderation', function (evt) {
    if (!evt) return;
    roomLockPending = false;
    if (currentStatus) {
      currentStatus.room_locked = !!evt.locked;
    }
    renderRoomLockControl();
    if (evt.reason !== 'reconnected') {
      toast(evt.locked ? '房主已锁定房间（禁止新成员加入）' : '房主已解锁房间（恢复开放加入）', true);
    }
  });
  window.runtime.EventsOn('topology:update', function (evt) {
    if (!evt) return;
    if (evt.reason === 'reconnected') {
      // Silent state sync after signaling reconnect; do not show a topology-switch toast.
    } else if (evt.reason === 'owner_changed') {
      toast('房主权限已变更，连接持续保持不断线', true);
    } else if (evt.reason === 'owner_left' || evt.reason === 'hub_left') {
      toast('原房主/中心已离开，系统已自动接管并保持房间在线', true);
    } else if (evt.mode === 'mesh') {
      toast('房间已热切换为网状拓扑 Mesh（全员直连）', true);
    } else if (evt.mode === 'star') {
      toast('房间星形拓扑已更新（中心 IP: ' + (evt.hub_ip || '-') + '）', true);
    }
    updateTopHeading();
    renderTopologyControls();
    renderMembers(currentMembers);
  });
  window.runtime.EventsOn('app:confirm-close', showCloseGuard);
  window.runtime.EventsOn('app:deeplink', handleDeepLinkAction);
  window.runtime.EventsOn('app:update-progress', handleUpdateProgress);
  window.runtime.EventsOn('app:file-drop', function (evt) {
    if (window.LPTransferUI && typeof window.LPTransferUI.handleFileDrop === 'function') {
      window.LPTransferUI.handleFileDrop(evt);
    }
  });
  window.runtime.EventsOn('agent:signaling', function (evt) {
    if (evt && evt.message) {
      addLog('sig', evt.message);
    }
  });
  window.runtime.EventsOn('agent:log', function (evt) {
    if (evt && evt.message) {
      addLog(evt.tag || 'sys', evt.message);
    }
  });
  window.runtime.EventsOn('agent:path', function (evt) {
    addLog('path', 'peer=' + evt.peer_id + ' ' + evt.old_kind + ' -> ' + evt.new_kind + ' (' + evt.addr + ', ' + evt.rtt_ms.toFixed(1) + 'ms)');
  });
  window.runtime.EventsOn('agent:exit', function (evt) {
    if (evt && evt.error) {
      addLog('err', '已退出房间：' + evt.error);
    } else {
      addLog('sys', '已退出房间，虚拟局域网已断开');
    }
    setTimeout(function () {
      const curUrl = value('serverUrl');
      if (curUrl && (!lastNetworkResult || signalingProbeState.serverUrl !== curUrl || signalingProbeState.unconfigured || signalingProbeState.disconnectedByUser)) {
        connectSignalingAndRefresh(false);
      } else {
        refreshRooms();
      }
      if (window.LPVoiceUI && typeof window.LPVoiceUI.refreshLobbyChannels === 'function') {
        window.LPVoiceUI.refreshLobbyChannels();
      }
    }, 300);
  });

  if (window.LPVoiceUI && typeof window.LPVoiceUI.init === 'function') {
    window.LPVoiceUI.init();
  }
  if (window.LPTransferUI && typeof window.LPTransferUI.init === 'function') {
    window.LPTransferUI.init();
  }
  if (window.LPStreamUI && typeof window.LPStreamUI.init === 'function') {
    window.LPStreamUI.init();
  }

  hydrateLocalConfigFromBackend().then(function () {
    return backend().Status().then(function (st) {
      updateStatus(st);
      if (!st || !st.running) {
        connectSignalingAndRefresh(false);
      }
      if (window.LPVoiceUI && typeof window.LPVoiceUI.onRoomStatusChange === 'function') {
        window.LPVoiceUI.onRoomStatusChange(st);
      }
      if (window.LPTransferUI && typeof window.LPTransferUI.onRoomStatusChange === 'function') {
        window.LPTransferUI.onRoomStatusChange(st);
      }
      if (window.LPStreamUI && typeof window.LPStreamUI.onRoomStatusChange === 'function') {
        window.LPStreamUI.onRoomStatusChange(st);
      }
    }).catch(function () {
      connectSignalingAndRefresh(false);
    });
  }).then(function () {
    if (typeof backend().GetPendingDeepLink === 'function') {
      backend().GetPendingDeepLink().then(function (act) {
        if (act) handleDeepLinkAction(act);
      }).catch(function () {});
    }
  });
  backend().Members().then(renderMembers).catch(function () {});
  if (typeof backend().Version === 'function') {
    backend().Version().then(function (v) {
      currentVersionLabel = v || '';
      const sub = $('brandSub');
      if (sub && v) sub.textContent = v + ' · 10.10.0.0/24';
      if (lastPreflightRes) renderPreflightTable(lastPreflightRes);
    }).catch(function () {});
  }

  setTimeout(function () { checkForUpdates(false); }, 1500);
}

function waitForWails() {
  if (window.go && window.go.main && window.go.main.App && window.runtime) {
    init();
  } else {
    setTimeout(waitForWails, 50);
  }
}

waitForWails();
