function $(id) {
  return document.getElementById(id);
}

function backend() {
  return window.go.main.App;
}

function value(id) {
  return $(id).value.trim();
}

function rawValue(id) {
  return $(id).value;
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
  const li = document.createElement('li');

  const tsText = new Date().toLocaleTimeString('en-GB', { hour12: false });
  const ts = document.createElement('span');
  ts.className = 'ts';
  ts.textContent = tsText;

  const badge = document.createElement('span');
  const kind = (tag || 'sys').toLowerCase();
  badge.className = 'tag ' + kind;
  badge.textContent = '[' + kind.toUpperCase() + ']';

  const body = document.createElement('span');
  body.textContent = message;

  li.appendChild(ts);
  li.appendChild(badge);
  li.appendChild(body);
  log.prepend(li);
  while (log.children.length > 100) {
    log.removeChild(log.lastChild);
  }

  eventLogEntries.unshift(tsText + ' [' + kind.toUpperCase() + '] ' + message);
  if (eventLogEntries.length > 100) {
    eventLogEntries.length = 100;
  }
}

/* Theme management: dark / light / auto */
const themeMedia = window.matchMedia ? window.matchMedia('(prefers-color-scheme: light)') : null;
let themePreference = 'auto';

function resolveTheme(pref) {
  if (pref === 'light' || pref === 'dark') return pref;
  return (themeMedia && themeMedia.matches) ? 'light' : 'dark';
}

function applyTheme(pref) {
  themePreference = pref || 'auto';
  const actual = resolveTheme(themePreference);
  document.documentElement.setAttribute('data-theme', actual);
  document.querySelectorAll('[data-theme-choice]').forEach(function (btn) {
    btn.classList.toggle('active', btn.dataset.themeChoice === themePreference);
  });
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
  document.querySelectorAll('[data-theme-choice]').forEach(function (btn) {
    btn.addEventListener('click', function () {
      applyTheme(btn.dataset.themeChoice);
    });
  });
  if (themeMedia && themeMedia.addEventListener) {
    themeMedia.addEventListener('change', function () {
      if (themePreference === 'auto') applyTheme('auto');
    });
  }
}

/* Navigation & mode switching */
const viewMeta = {
  session: {
    title: '联机工作台',
    subtitle: '星型 Hub-and-Spoke 虚拟局域网 · 实时路径与拓扑遥测'
  },
  lobby: {
    title: '游戏大厅',
    subtitle: '查看当前在线房间，一键填入房间号加入开黑'
  },
  diagnostics: {
    title: '网络体检',
    subtitle: '双栈 UDP Echo 探测，判断最适合担任房主的玩家'
  },
  settings: {
    title: '节点设置',
    subtitle: '信令服务器、群密钥、玩家昵称与运行环境自检'
  }
};

function switchView(name) {
  Object.keys(viewMeta).forEach(function (key) {
    const el = $('view-' + key);
    if (el) el.hidden = (key !== name);
  });
  document.querySelectorAll('.nav-item[data-view]').forEach(function (btn) {
    btn.classList.toggle('active', btn.dataset.view === name);
  });
  const meta = viewMeta[name] || viewMeta.session;
  $('viewHeading').textContent = meta.title;
  $('viewSubtitle').textContent = meta.subtitle;
}

function setConnectMode(mode) {
  const isHost = mode !== 'guest';
  $('modeHost').classList.toggle('active', isHost);
  $('modeHost').setAttribute('aria-selected', String(isHost));
  $('modeGuest').classList.toggle('active', !isHost);
  $('modeGuest').setAttribute('aria-selected', String(!isHost));
  $('hostFormWrap').hidden = !isHost;
  $('guestFormWrap').hidden = isHost;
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
    cell(tr, r[2], 'muted');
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
let currentMembers = [];
let currentStatus = {};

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

function renderTopology(members) {
  currentMembers = members || [];
  const svg = $('topologySvg');
  if (!svg) return;
  while (svg.firstChild) svg.removeChild(svg.firstChild);

  const style = getComputedStyle(document.documentElement);
  const cSurface = style.getPropertyValue('--surface').trim() || '#131822';
  const cBorder = style.getPropertyValue('--border-strong').trim() || '#313c50';
  const cText = style.getPropertyValue('--text').trim() || '#edf1f7';
  const cMuted = style.getPropertyValue('--text-muted').trim() || '#677389';
  const cOk = style.getPropertyValue('--ok').trim() || '#10b981';
  const cWarn = style.getPropertyValue('--warn').trim() || '#f59e0b';
  const cAccent = style.getPropertyValue('--accent').trim() || '#38bdf8';

  const cx = 160;
  const cy = 104;

  if (!currentMembers.length) {
    svg.appendChild(svgEl('circle', { cx: cx, cy: cy, r: 58, fill: 'none', stroke: cBorder, 'stroke-dasharray': '3 4', 'stroke-width': 1.2 }));
    svg.appendChild(svgEl('circle', { cx: cx, cy: cy, r: 22, fill: cSurface, stroke: cBorder, 'stroke-width': 1.5 }));
    const t1 = svgEl('text', { x: cx, y: cy + 4, 'text-anchor': 'middle', fill: cMuted, 'font-size': 11, 'font-family': 'var(--font-mono)' });
    t1.textContent = 'HUB';
    svg.appendChild(t1);
    const t2 = svgEl('text', { x: cx, y: cy + 82, 'text-anchor': 'middle', fill: cMuted, 'font-size': 12 });
    t2.textContent = '未加入房间 · 待机中';
    svg.appendChild(t2);
    return;
  }

  let host = currentMembers.find(function (m) { return m.role === 'host'; }) || currentMembers[0];
  const guests = currentMembers.filter(function (m) { return m !== host; });

  const radius = guests.length <= 2 ? 78 : 82;
  const nodes = guests.map(function (g, i) {
    const angle = (-Math.PI / 2) + (2 * Math.PI * i) / Math.max(guests.length, 1);
    return {
      member: g,
      x: cx + Math.cos(angle) * radius,
      y: cy + Math.sin(angle) * (radius * 0.82)
    };
  });

  // Draw edges from Hub to every Spoke
  nodes.forEach(function (n) {
    const m = n.member;
    let edgeTier = m.path_tier;
    let rttLabel = m.has_rtt ? (m.rtt_ms.toFixed(1) + 'ms') : '';
    if (m.is_self && host && !host.is_self) {
      edgeTier = host.path_tier;
      rttLabel = host.has_rtt ? (host.rtt_ms.toFixed(1) + 'ms') : '';
    }
    const stroke = tierColor(edgeTier);
    const lineAttrs = {
      x1: cx, y1: cy, x2: n.x, y2: n.y,
      stroke: stroke,
      'stroke-width': m.is_self || host.is_self ? 2 : 1.4,
      'stroke-opacity': m.online ? 0.9 : 0.45
    };
    if (edgeTier === 'relay' || !m.online) {
      lineAttrs['stroke-dasharray'] = '4 3';
    }
    svg.appendChild(svgEl('line', lineAttrs));

    if (rttLabel) {
      const mx = (cx + n.x) / 2;
      const my = (cy + n.y) / 2;
      svg.appendChild(svgEl('rect', {
        x: mx - 22, y: my - 9, width: 44, height: 16, rx: 4,
        fill: cSurface, stroke: cBorder, 'stroke-width': 0.8
      }));
      const lbl = svgEl('text', {
        x: mx, y: my + 2.5, 'text-anchor': 'middle',
        fill: stroke, 'font-size': 10, 'font-family': 'var(--font-mono)', 'font-weight': 600
      });
      lbl.textContent = rttLabel;
      svg.appendChild(lbl);
    }
  });

  // Draw Center Hub node
  svg.appendChild(svgEl('circle', {
    cx: cx, cy: cy, r: 24,
    fill: cSurface,
    stroke: host.online ? cAccent : cWarn,
    'stroke-width': 2
  }));
  const hubIp = svgEl('text', {
    x: cx, y: cy - 2, 'text-anchor': 'middle',
    fill: cText, 'font-size': 10, 'font-family': 'var(--font-mono)', 'font-weight': 600
  });
  hubIp.textContent = '.1';
  svg.appendChild(hubIp);

  const hubName = svgEl('text', {
    x: cx, y: cy + 11, 'text-anchor': 'middle',
    fill: cMuted, 'font-size': 9.5
  });
  hubName.textContent = (host.player_name || 'Host').slice(0, 8);
  svg.appendChild(hubName);

  if (host.network_label) {
    const hubNat = svgEl('text', {
      x: cx, y: cy + 35, 'text-anchor': 'middle',
      fill: cMuted, 'font-size': 8.5, 'font-family': 'var(--font-mono)'
    });
    hubNat.textContent = host.network_label;
    svg.appendChild(hubNat);
  }

  // Draw Spoke nodes
  nodes.forEach(function (n) {
    const m = n.member;
    const dotColor = m.online ? (m.is_self ? cAccent : cOk) : cWarn;
    const g = svgEl('g', {});
    const tip = svgEl('title', {});
    tip.textContent = (m.player_name || 'Player') + ' (' + m.virtual_ip + ')' + (m.network_label ? (' · ' + m.network_label) : '');
    g.appendChild(tip);

    g.appendChild(svgEl('circle', {
      cx: n.x, cy: n.y, r: 17,
      fill: cSurface,
      stroke: m.is_self ? cAccent : cBorder,
      'stroke-width': m.is_self ? 2 : 1.4
    }));
    g.appendChild(svgEl('circle', {
      cx: n.x + 12, cy: n.y - 12, r: 3.5,
      fill: dotColor
    }));
    const octet = (m.virtual_ip || '').split('.').pop() || '?';
    const ipTxt = svgEl('text', {
      x: n.x, y: n.y + 3.5, 'text-anchor': 'middle',
      fill: cText, 'font-size': 10.5, 'font-family': 'var(--font-mono)', 'font-weight': 600
    });
    ipTxt.textContent = '.' + octet;
    g.appendChild(ipTxt);

    const nameTxt = svgEl('text', {
      x: n.x, y: n.y + 29, 'text-anchor': 'middle',
      fill: m.is_self ? cText : cMuted,
      'font-size': 10.5,
      'font-weight': m.is_self ? 600 : 400
    });
    nameTxt.textContent = (m.player_name || 'Player').slice(0, 10) + (m.is_self ? ' (我)' : '');
    g.appendChild(nameTxt);

    if (m.network_label) {
      const natTxt = svgEl('text', {
        x: n.x, y: n.y + 40, 'text-anchor': 'middle',
        fill: cMuted, 'font-size': 8.5, 'font-family': 'var(--font-mono)'
      });
      natTxt.textContent = m.network_label;
      g.appendChild(natTxt);
    }
    svg.appendChild(g);
  });
}

function formatRate(bps) {
  if (!bps || bps < 10) return '0 B/s';
  if (bps < 1024) return Math.round(bps) + ' B/s';
  if (bps < 1024 * 1024) return (bps / 1024).toFixed(1) + ' KB/s';
  return (bps / (1024 * 1024)).toFixed(2) + ' MB/s';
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

function renderMembers(members) {
  currentMembers = members || [];
  renderTopology(currentMembers);

  const onlineCount = currentMembers.filter(function (m) { return m.online; }).length;
  $('navMemberCount').textContent = String(currentMembers.length);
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

  const tbody = $('membersBody');
  tbody.textContent = '';
  if (!currentMembers.length) {
    const empty = document.createElement('tr');
    const td = cell(empty, '加入或创建房间后显示在线成员、网络类型与实时链路', 'muted');
    td.colSpan = 7;
    tbody.appendChild(empty);
    return;
  }

  currentMembers.forEach(function (m) {
    const row = document.createElement('tr');

    const nameTd = document.createElement('td');
    nameTd.appendChild(document.createTextNode(m.player_name + (m.is_self ? '（本机）' : '')));
    const roleChip = document.createElement('span');
    roleChip.className = 'role-chip' + (m.role === 'host' ? ' hub' : '');
    roleChip.textContent = m.role === 'host' ? 'HUB' : 'SPK';
    nameTd.appendChild(roleChip);
    row.appendChild(nameTd);

    cell(row, m.virtual_ip, 'mono');

    const natTd = document.createElement('td');
    const natTag = document.createElement('span');
    natTag.className = 'nat-tag ' + (m.network_tier || 'muted');
    natTag.textContent = m.network_label || '待探测';
    natTd.appendChild(natTag);
    row.appendChild(natTd);

    const statusTd = document.createElement('td');
    const dot = document.createElement('span');
    dot.className = 'dot ' + (m.online ? 'online' : 'reconnecting');
    statusTd.appendChild(dot);
    statusTd.appendChild(document.createTextNode(' ' + (m.online ? '在线' : '重连中')));
    row.appendChild(statusTd);

    const pathTd = document.createElement('td');
    const tag = document.createElement('span');
    tag.className = 'path-tag ' + (m.path_tier || 'relay');
    tag.textContent = (m.path_kind || '-') + (m.punch_strategy ? (' · ' + m.punch_strategy) : '');
    const pathTipParts = [];
    if (m.path_addr) pathTipParts.push(m.path_addr);
    if (typeof m.direct_pct === 'number' && m.direct_pct >= 0) pathTipParts.push('直连包占比 ' + m.direct_pct + '%');
    if (pathTipParts.length) tag.title = pathTipParts.join(' · ');
    pathTd.appendChild(tag);
    row.appendChild(pathTd);

    if (m.has_rtt) {
      const rttCls = m.rtt_ms < 20 ? 'mono rtt-good' : (m.rtt_ms < 60 ? 'mono rtt-mid' : 'mono rtt-slow');
      const rttStr = m.rtt_ms.toFixed(1) + ' ms' + (m.has_jitter ? (' ±' + m.jitter_ms.toFixed(1)) : '');
      cell(row, rttStr, rttCls);
    } else {
      cell(row, '-', 'mono muted');
    }

    const trafficTd = document.createElement('td');
    const wrap = document.createElement('span');
    wrap.className = 'traffic-cell';
    if (!m.is_self && ((m.tx_bytes || 0) > 0 || (m.rx_bytes || 0) > 0)) {
      const rateSpan = document.createElement('span');
      rateSpan.className = 'traffic-rate';
      rateSpan.textContent = '↑' + formatRate(m.tx_bps || 0) + ' ↓' + formatRate(m.rx_bps || 0);
      rateSpan.title = '累计发送 ' + formatBytes(m.tx_bytes || 0) + ' · 累计接收 ' + formatBytes(m.rx_bytes || 0) +
        (m.direct_pct >= 0 ? (' · 直连占比 ' + m.direct_pct + '%') : '');
      wrap.appendChild(rateSpan);
    } else if (m.is_self) {
      const selfSpan = document.createElement('span');
      selfSpan.className = 'mono muted';
      selfSpan.textContent = '-';
      wrap.appendChild(selfSpan);
    }
    if (!m.is_self && m.online && m.virtual_ip) {
      const pingBtn = document.createElement('button');
      pingBtn.type = 'button';
      pingBtn.className = 'copy-mini';
      pingBtn.textContent = '测速';
      pingBtn.addEventListener('click', function () {
        pingVirtualTarget(m.virtual_ip, m.player_name);
      });
      wrap.appendChild(pingBtn);
    }
    trafficTd.appendChild(wrap);
    row.appendChild(trafficTd);

    tbody.appendChild(row);
  });
}

/* Lobby list + client-side filtering */
let cachedRooms = [];

function renderRooms() {
  const tbody = $('roomsBody');
  tbody.textContent = '';
  const q = value('lobbyFilter').toLowerCase();
  const filtered = cachedRooms.filter(function (room) {
    if (!q) return true;
    return [room.room_code, room.game, room.title, room.host_name]
      .join(' ')
      .toLowerCase()
      .indexOf(q) !== -1;
  });

  if (!filtered.length) {
    const empty = document.createElement('tr');
    const td = cell(empty, cachedRooms.length ? '没有匹配的房间' : '大厅暂无在线房间', 'muted');
    td.colSpan = 8;
    tbody.appendChild(empty);
    return;
  }

  filtered.forEach(function (room) {
    const row = document.createElement('tr');
    row.dataset.room = room.room_code;
    cell(row, room.room_code, 'mono');
    cell(row, room.game);
    cell(row, room.title);
    cell(row, room.host_name);
    cell(row, String(room.player_count) + '/' + String(room.max_players), 'mono');
    cell(row, room.game_port ? String(room.game_port) : '-', 'mono muted');
    cell(row, room.has_password ? '需密码' : '公开', room.has_password ? 'muted' : '');

    const actTd = document.createElement('td');
    const btn = document.createElement('button');
    btn.className = 'btn btn-sm';
    btn.textContent = '填入加入';
    btn.addEventListener('click', function (e) {
      e.stopPropagation();
      pickRoomToJoin(room.room_code);
    });
    actTd.appendChild(btn);
    row.appendChild(actTd);

    row.addEventListener('click', function () {
      pickRoomToJoin(room.room_code);
    });
    tbody.appendChild(row);
  });
}

function pickRoomToJoin(code) {
  $('joinRoomCode').value = code || '';
  switchView('session');
  setConnectMode('guest');
  $('joinPassword').focus();
  toast('已填入房间 #' + code, true);
}

async function refreshRooms() {
  const tbody = $('roomsBody');
  tbody.textContent = '';
  const loading = document.createElement('tr');
  cell(loading, '正在从信令服务器拉取房间列表...', 'muted').colSpan = 8;
  tbody.appendChild(loading);
  try {
    const rooms = await backend().ListRooms(value('serverUrl'), rawValue('groupSecret'));
    cachedRooms = rooms || [];
    $('navRoomCount').textContent = String(cachedRooms.length);
    renderRooms();
  } catch (err) {
    tbody.textContent = '';
    const failed = document.createElement('tr');
    cell(failed, '拉取失败', 'muted').colSpan = 8;
    tbody.appendChild(failed);
    toast(errorText(err));
  }
}

async function startAgent(role) {
  try {
    const req = baseRequest();
    req.role = role;
    if (role === 'host') {
      req.room_code = value('hostRoomCode');
      req.room_pass = rawValue('hostPassword');
      req.game = value('hostGame');
      req.title = value('hostTitle');
      req.game_port = portValue('hostGamePort');
    } else {
      req.room_code = value('joinRoomCode');
      req.room_pass = rawValue('joinPassword');
      req.game_port = 0;
    }
    await backend().StartAgent(req);
    addLog('sys', role === 'host' ? ('正在创建房间 #' + req.room_code) : ('正在加入房间 #' + req.room_code));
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

function measurementRow(name, m) {
  const row = document.createElement('tr');
  cell(row, name, 'mono');
  if (m.reachable) {
    const rttCls = m.rtt_ms < 25 ? 'mono rtt-good' : (m.rtt_ms < 60 ? 'mono rtt-mid' : 'mono rtt-slow');
    cell(row, m.rtt_ms.toFixed(1) + ' ms', rttCls);
  } else {
    cell(row, '-', 'mono muted');
  }
  cell(row, m.local || '-', 'mono');
  cell(row, m.observed || '-', 'mono');
  cell(row, m.error ? (m.result + '：' + m.error) : m.result);
  return row;
}

async function runNetCheck() {
  const tbody = $('netBody');
  tbody.textContent = '';
  const loading = document.createElement('tr');
  cell(loading, '正在发送 IPv4 / IPv6 UDP Echo 探测包...', 'muted').colSpan = 5;
  tbody.appendChild(loading);
  $('netSummary').textContent = '正在探测双栈中继可达性，请稍候...';
  try {
    const result = await backend().CheckNetwork(value('serverUrl'), value('relayAddr'));
    tbody.textContent = '';
    tbody.appendChild(measurementRow('IPv4', result.ipv4));
    tbody.appendChild(measurementRow('IPv6', result.ipv6));
    const natText = result.nat_label ? (' · NAT: ' + result.nat_label) : '';
    $('netSummary').textContent = 'UDP 中继 ' + result.relay + natText + ' · ' + result.preference;
  } catch (err) {
    tbody.textContent = '';
    const failed = document.createElement('tr');
    cell(failed, '探测失败', 'muted').colSpan = 5;
    tbody.appendChild(failed);
    $('netSummary').textContent = '探测失败：' + errorText(err);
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
  status = status || {};
  currentStatus = status;
  const running = !!status.running;
  const reconnecting = running && status.signaling_state === 'reconnecting';

  const chip = $('connectionBadge');
  chip.classList.toggle('running', running && !reconnecting);
  chip.classList.toggle('reconnecting', reconnecting);
  $('badgeDot').className = 'dot' + (reconnecting ? ' reconnecting' : (running ? ' online' : ''));
  $('badgeText').textContent = reconnecting ? '信令重连中' : (running ? '隧道已就绪' : '未连接');

  $('dockDot').className = 'dot' + (reconnecting ? ' reconnecting' : (running ? ' online' : ''));
  $('dockStateText').textContent = reconnecting ? '信令重连中' : (running ? ('#' + (status.room_code || '-')) : '隧道未启动');
  $('dockMeta').textContent = running ? ((status.assigned_ip || '10.10.0.x') + ' · ' + (status.role || '-').toUpperCase()) : 'MTU 1280 · 4-over-6';
  $('dockStop').hidden = !running;

  $('statusIP').textContent = status.assigned_ip || '-';
  $('statusRole').textContent = status.role === 'host' ? '房主 HUB' : (status.role === 'guest' ? '玩家 SPOKE' : '待分配');
  $('statusHostIP').textContent = running ? (status.host_ip || '10.10.0.1') : '-';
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

  $('connectPanel').hidden = running;
  $('stopAgent').disabled = !running;
  $('copyLocalIP').disabled = !running || !status.assigned_ip;
  $('copyRoomCode').disabled = !running || !status.room_code;
  $('copyInviteCode').disabled = !running || !status.invite_code;
  $('copyHostIP').disabled = !running;
  $('pingHostBtn').disabled = !running || status.role === 'host';
  $('startHost').disabled = running;
  $('joinRoom').disabled = running;

  if (status.last_error) {
    $('lastError').textContent = status.last_error;
    $('lastError').hidden = false;
  } else {
    $('lastError').hidden = true;
  }
}

let invitePreviewTimer = null;
async function previewInviteInput() {
  const preview = $('invitePreview');
  if (!preview) return;
  const raw = value('inviteInput');
  if (!raw || raw.indexOf('LP1-') !== 0) {
    preview.hidden = true;
    preview.textContent = '';
    return;
  }
  try {
    const inv = await backend().ParseInvite(raw);
    const parts = ['已识别口令：房间 #' + inv.r];
    if (inv.g) parts.push(inv.g);
    if (inv.s) parts.push(inv.s);
    if (inv.l) parts.push('中继 ' + inv.l);
    preview.textContent = parts.join(' · ');
    preview.hidden = false;
  } catch (_) {
    preview.hidden = true;
    preview.textContent = '';
  }
}

async function applyInviteFromInput(autoJoin) {
  const raw = value('inviteInput');
  if (!raw) {
    toast('请先粘贴房主发来的邀请口令 (LP1-...)');
    $('inviteInput').focus();
    return;
  }
  try {
    const inv = await backend().ParseInvite(raw);
    if (inv.s) $('serverUrl').value = inv.s;
    if (typeof inv.k === 'string') $('groupSecret').value = inv.k;
    if (typeof inv.l === 'string') $('relayAddr').value = inv.l;
    if (inv.r) $('joinRoomCode').value = inv.r;
    $('joinPassword').value = inv.p || '';
    saveForm();
    renderServerProfiles();
    const label = inv.g ? ('#' + inv.r + ' · ' + inv.g) : ('#' + inv.r);
    addLog('sys', '已解析邀请口令：房间 ' + label + ' (' + inv.s + ')');
    toast('已填入房间 ' + label, true);
    if (autoJoin) {
      await startAgent('guest');
    }
  } catch (err) {
    toast('邀请口令无效：' + errorText(err));
  }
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

/* Update check */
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
        badge.title = info.summary || ('前往下载 ' + info.latest_version);
        badge.hidden = false;
      } else {
        badge.hidden = true;
      }
    }
    if (lastPreflightRes) renderPreflightTable(lastPreflightRes);
    if (manual) {
      if (info && info.has_update) {
        toast('发现新版本 ' + info.latest_version + '，可点击顶部徽章前往下载', true);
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
    return Array.isArray(parsed) ? parsed : [];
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
  if (!wrap) return;
  wrap.textContent = '';
  const profiles = loadServerProfiles();
  if (!profiles.length) {
    const empty = document.createElement('span');
    empty.className = 'muted';
    empty.style.fontSize = '12px';
    empty.textContent = '暂无预设，填写下方地址后可一键保存切换';
    wrap.appendChild(empty);
    return;
  }
  const curUrl = value('serverUrl');
  const curRelay = value('relayAddr');
  const curSecret = rawValue('groupSecret');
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
      $('serverUrl').value = p.server_url || '';
      $('relayAddr').value = p.relay_addr || '';
      $('groupSecret').value = p.group_secret || '';
      saveForm();
      renderServerProfiles();
      toast('已切换节点预设：' + p.name, true);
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

/* Close guard modal */
function showCloseGuard(evt) {
  const modal = $('closeGuardModal');
  const desc = $('closeGuardDesc');
  if (!modal) return;
  const quitBtn = $('closeGuardQuit');
  const minBtn = $('closeGuardMinimise');
  const cancelBtn = $('closeGuardCancel');
  if (quitBtn) { quitBtn.disabled = false; quitBtn.textContent = '断开并退出'; }
  if (minBtn) minBtn.disabled = false;
  if (cancelBtn) cancelBtn.disabled = false;
  const room = evt && evt.room_code ? ('#' + evt.room_code) : '当前房间';
  const roleLabel = evt && evt.role === 'host' ? '房主 HUB（退出会导致房内全员断开）' : '玩家 SPOKE';
  if (desc) {
    desc.textContent = '正在 ' + room + ' 以 ' + roleLabel + ' 身份联机，建议最小化继续后台挂机。';
  }
  modal.hidden = false;
}

function hideCloseGuard() {
  const modal = $('closeGuardModal');
  if (modal) modal.hidden = true;
}

function saveForm() {
  ['serverUrl', 'groupSecret', 'playerName', 'relayAddr', 'hostGame', 'hostTitle', 'hostGamePort'].forEach(function (id) {
    try { localStorage.setItem('lanparty.' + id, $(id).value); } catch (_) {}
  });
}

function loadForm() {
  ['serverUrl', 'groupSecret', 'playerName', 'relayAddr', 'hostGame', 'hostTitle', 'hostGamePort'].forEach(function (id) {
    try {
      const saved = localStorage.getItem('lanparty.' + id);
      if (saved) $(id).value = saved;
    } catch (_) {}
  });
  if (!$('serverUrl').value) $('serverUrl').value = 'ws://127.0.0.1:8080/ws';
  document.querySelectorAll('input').forEach(function (input) {
    input.addEventListener('change', function () {
      saveForm();
      if (input.id === 'serverUrl' || input.id === 'relayAddr' || input.id === 'groupSecret') {
        renderServerProfiles();
      }
    });
  });
}

function init() {
  initTheme();
  loadForm();
  renderServerProfiles();
  refreshPreflight();
  renderTopology([]);

  document.querySelectorAll('.nav-item[data-view]').forEach(function (btn) {
    btn.addEventListener('click', function () {
      switchView(btn.dataset.view);
    });
  });

  $('modeHost').addEventListener('click', function () { setConnectMode('host'); });
  $('modeGuest').addEventListener('click', function () { setConnectMode('guest'); });
  $('openLobbyShortcut').addEventListener('click', function () {
    switchView('lobby');
    refreshRooms();
  });

  document.querySelectorAll('[data-preset-game]').forEach(function (chip) {
    chip.addEventListener('click', function () {
      $('hostGame').value = chip.dataset.presetGame;
      $('hostGamePort').value = chip.dataset.presetPort;
      if (!$('hostTitle').value) $('hostTitle').value = chip.dataset.presetGame + ' Party';
      saveForm();
      toast('已套用预设：' + chip.dataset.presetGame + ' (' + chip.dataset.presetPort + ')', true);
    });
  });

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

  $('lobbyFilter').addEventListener('input', renderRooms);
  $('recheckPreflight').addEventListener('click', refreshPreflight);
  $('recheckPreflightSettings').addEventListener('click', refreshPreflight);
  $('checkUpdateBtn').addEventListener('click', function () { checkForUpdates(true); });
  $('saveServerProfile').addEventListener('click', saveCurrentAsProfile);
  $('copyDiagnostics').addEventListener('click', copyDiagnosticsReport);
  $('copyDiagnosticsNet').addEventListener('click', copyDiagnosticsReport);
  $('refreshRooms').addEventListener('click', refreshRooms);
  $('runNetCheck').addEventListener('click', runNetCheck);
  $('randomRoom').addEventListener('click', randomRoom);
  $('startHost').addEventListener('click', function () { startAgent('host'); });
  $('joinRoom').addEventListener('click', function () { startAgent('guest'); });
  $('applyInvite').addEventListener('click', function () { applyInviteFromInput(false); });
  $('applyAndJoinInvite').addEventListener('click', function () { applyInviteFromInput(true); });
  $('stopAgent').addEventListener('click', stopAgent);
  $('dockStop').addEventListener('click', stopAgent);
  $('clearLog').addEventListener('click', function () {
    $('eventLog').textContent = '';
    eventLogEntries.length = 0;
  });

  $('updateBadge').addEventListener('click', function () {
    const url = (latestUpdateInfo && latestUpdateInfo.release_url) || '';
    if (typeof backend().OpenReleaseURL === 'function') {
      backend().OpenReleaseURL(url).catch(function (err) {
        toast('打开下载页失败：' + errorText(err));
      });
    }
  });

  $('closeGuardCancel').addEventListener('click', hideCloseGuard);
  $('closeGuardMinimise').addEventListener('click', function () {
    hideCloseGuard();
    if (typeof backend().MinimiseWindow === 'function') {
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
  document.addEventListener('keydown', function (e) {
    if (e.key === 'Escape' && $('closeGuardModal') && !$('closeGuardModal').hidden) {
      hideCloseGuard();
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
  $('copyHostIP').addEventListener('click', function () {
    copyText(currentStatus.host_ip || '10.10.0.1', '房主虚拟 IP');
  });
  $('pingHostBtn').addEventListener('click', function () {
    pingVirtualTarget(currentStatus.host_ip || '10.10.0.1', '房主');
  });

  window.runtime.EventsOn('agent:state', updateStatus);
  window.runtime.EventsOn('agent:members', renderMembers);
  window.runtime.EventsOn('app:confirm-close', showCloseGuard);
  window.runtime.EventsOn('agent:signaling', function (evt) {
    if (evt && evt.message) {
      addLog('sig', evt.message);
    }
  });
  window.runtime.EventsOn('agent:path', function (evt) {
    addLog('path', 'peer=' + evt.peer_id + ' ' + evt.old_kind + ' -> ' + evt.new_kind + ' (' + evt.addr + ', ' + evt.rtt_ms.toFixed(1) + 'ms)');
  });
  window.runtime.EventsOn('agent:exit', function (evt) {
    if (evt && evt.error) {
      addLog('err', '会话退出：' + evt.error);
    } else {
      addLog('sys', '虚拟局域网已断开');
    }
  });

  backend().Status().then(updateStatus).catch(function () {});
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
