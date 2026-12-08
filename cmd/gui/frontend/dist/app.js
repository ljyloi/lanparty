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
function toast(message) {
  const el = $('toast');
  el.textContent = message;
  el.hidden = false;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(function () { el.hidden = true; }, 6000);
}

function addLog(message) {
  const log = $('eventLog');
  const item = document.createElement('li');
  item.textContent = new Date().toLocaleTimeString() + ' ' + message;
  log.prepend(item);
  while (log.children.length > 80) log.removeChild(log.lastChild);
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

function cell(row, text) {
  const td = document.createElement('td');
  td.textContent = text || '-';
  row.appendChild(td);
  return td;
}

async function refreshRooms() {
  const tbody = $('roomsBody');
  tbody.textContent = '';
  const loading = document.createElement('tr');
  cell(loading, '正在加载').colSpan = 7;
  tbody.appendChild(loading);
  try {
    const rooms = await backend().ListRooms(value('serverUrl'), rawValue('groupSecret'));
    tbody.textContent = '';
    if (!rooms || rooms.length === 0) {
      const empty = document.createElement('tr');
      cell(empty, '大厅暂无房间').colSpan = 7;
      tbody.appendChild(empty);
      return;
    }
    rooms.forEach(function (room) {
      const row = document.createElement('tr');
      row.dataset.room = room.room_code;
      cell(row, room.room_code);
      cell(row, room.game);
      cell(row, room.title);
      cell(row, room.host_name);
      cell(row, String(room.player_count) + '/' + String(room.max_players));
      cell(row, room.game_port ? String(room.game_port) : '-');
      cell(row, room.has_password ? 'yes' : 'no');
      row.addEventListener('click', function () {
        $('joinRoomCode').value = room.room_code || '';
        $('joinPassword').focus();
      });
      tbody.appendChild(row);
    });
  } catch (err) {
    tbody.textContent = '';
    const failed = document.createElement('tr');
    cell(failed, '加载失败').colSpan = 7;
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
    addLog(role === 'host' ? '正在创建房间' : '正在加入房间');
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
  cell(row, name);
  cell(row, m.reachable ? m.rtt_ms.toFixed(1) + ' ms' : '-');
  cell(row, m.local || '-');
  cell(row, m.observed || '-');
  cell(row, m.error ? (m.result + '：' + m.error) : m.result);
  return row;
}

async function runNetCheck() {
  const tbody = $('netBody');
  tbody.textContent = '';
  const loading = document.createElement('tr');
  cell(loading, '正在检测').colSpan = 5;
  tbody.appendChild(loading);
  $('netSummary').textContent = '正在检测，请稍候。';
  try {
    const result = await backend().CheckNetwork(value('serverUrl'), value('relayAddr'));
    tbody.textContent = '';
    tbody.appendChild(measurementRow('IPv4', result.ipv4));
    tbody.appendChild(measurementRow('IPv6', result.ipv6));
    $('netSummary').textContent = 'UDP 中继 ' + result.relay + '；' + result.preference + '。结果只反映到中继的路径，不能证明玩家之间可直连。';
  } catch (err) {
    tbody.textContent = '';
    const failed = document.createElement('tr');
    cell(failed, '检测失败').colSpan = 5;
    tbody.appendChild(failed);
    $('netSummary').textContent = '检测失败。';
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
  const running = !!status.running;
  $('connectionBadge').textContent = running ? '连接中' : '未连接';
  $('connectionBadge').classList.toggle('running', running);
  $('statusMessage').textContent = status.message || '未连接';
  $('statusRole').textContent = status.role || '-';
  $('statusRoom').textContent = status.room_code || '-';
  $('statusIP').textContent = status.assigned_ip || '-';
  $('stopAgent').disabled = !running;
  $('startHost').disabled = running;
  $('joinRoom').disabled = running;
  if (status.last_error) {
    $('lastError').textContent = status.last_error;
    $('lastError').hidden = false;
  } else {
    $('lastError').hidden = true;
  }
}

function saveForm() {
  ['serverUrl', 'playerName', 'relayAddr', 'hostGame', 'hostTitle', 'hostGamePort'].forEach(function (id) {
    localStorage.setItem('lanparty.' + id, $(id).value);
  });
}

function loadForm() {
  ['serverUrl', 'playerName', 'relayAddr', 'hostGame', 'hostTitle', 'hostGamePort'].forEach(function (id) {
    const saved = localStorage.getItem('lanparty.' + id);
    if (saved) $(id).value = saved;
  });
  if (!$('serverUrl').value) $('serverUrl').value = 'ws://127.0.0.1:8080/ws';
  document.querySelectorAll('input').forEach(function (input) {
    input.addEventListener('change', saveForm);
  });
}

function init() {
  loadForm();
  $('refreshRooms').addEventListener('click', refreshRooms);
  $('runNetCheck').addEventListener('click', runNetCheck);
  $('randomRoom').addEventListener('click', randomRoom);
  $('startHost').addEventListener('click', function () { startAgent('host'); });
  $('joinRoom').addEventListener('click', function () { startAgent('guest'); });
  $('stopAgent').addEventListener('click', stopAgent);

  window.runtime.EventsOn('agent:state', updateStatus);
  window.runtime.EventsOn('agent:path', function (evt) {
    addLog('Peer ' + evt.peer_id + ' 路径 ' + evt.old_kind + ' → ' + evt.new_kind + '（' + evt.addr + '，' + evt.rtt_ms.toFixed(1) + ' ms）');
  });
  window.runtime.EventsOn('agent:exit', function (evt) {
    if (evt && evt.error) {
      addLog('连接退出：' + evt.error);
    } else {
      addLog('连接已断开');
    }
  });
  backend().Status().then(updateStatus).catch(function () {});
}

function waitForWails() {
  if (window.go && window.go.main && window.go.main.App && window.runtime) {
    init();
  } else {
    setTimeout(waitForWails, 50);
  }
}

waitForWails();
