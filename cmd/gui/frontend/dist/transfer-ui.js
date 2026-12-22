/* LANParty Modular Room Shared Shelf, Direct 1-to-1 Transfer, & Shortcut Topology UI
 * Features:
 *   - Direct 1-to-1 "发文件" & "发文件夹" action buttons integrated into each Room Member row
 *   - Room Shared Shelf (publish files/game folders, category pills, download & incremental Mod sync)
 *   - Live Transfer Queue with explicit path badges (LAN / P2P / 临时直连 / 经房主转发 / 经 VPS 中继),
 *     progress bars, ETA, skipped incremental bytes, game-protect rate limiter, pause/resume/cancel/open-folder/clear
 *   - FIFO modal queue for concurrent incoming transfer offers & shelf pull approvals
 *   - On-demand Guest<->Guest /32 Shortcut dashed lines drawn on #topologySvg
 */
(function () {
  'use strict';

  function $(id) { return document.getElementById(id); }
  function app() { return window.LPApp; }
  function backend() { return window.go && window.go.main && window.go.main.App; }

  let shelfState = { host_only: false, items: [] };
  let activeTransfers = [];
  let activeShortcuts = [];
  let pendingModalQueue = []; // FIFO array of { key, type: 'offer' | 'pull', data }
  let activeModalPayload = null;
  let activeTab = 'shelf';
  let completedTransferIDs = {};

  const categoryMeta = {
    game: { icon: 'gamepad', label: '游戏本体' },
    modpack: { icon: 'layers', label: 'Mod 整合包' },
    save: { icon: 'save', label: '联机存档' },
    other: { icon: 'file', label: '文件资源' }
  };

  function fmtBytes(n) {
    if (!n || n <= 0) return '0 B';
    if (n < 1024) return n + ' B';
    if (n < 1024 * 1024) return (n / 1024).toFixed(1) + ' KB';
    if (n < 1024 * 1024 * 1024) return (n / (1024 * 1024)).toFixed(1) + ' MB';
    return (n / (1024 * 1024 * 1024)).toFixed(2) + ' GB';
  }

  function fmtETA(sec) {
    if (!sec || sec <= 0 || !isFinite(sec)) return '';
    const s = Math.max(1, Math.round(sec));
    if (s < 60) return '剩余 ' + s + ' 秒';
    const m = Math.floor(s / 60);
    const remS = s % 60;
    if (m < 60) return '剩余 ' + m + ' 分 ' + remS + ' 秒';
    const h = Math.floor(m / 60);
    const remM = m % 60;
    return '剩余 ' + h + ' 小时 ' + remM + ' 分';
  }

  function routeBadgeClass(route) {
    switch (route) {
      case 'lan': return 'path-tag lan';
      case 'p2p_direct': return 'path-tag v6';
      case 'shortcut_direct': return 'path-tag shortcut-tag';
      case 'host_forward': return 'path-tag v4';
      case 'vps_relay': return 'path-tag relay';
      default: return 'path-tag self';
    }
  }

  function stateLabel(st) {
    switch (st) {
      case 'pending': return '等待确认';
      case 'probing': return '协商直连中...';
      case 'transferring': return '传输中';
      case 'paused': return '已暂停';
      case 'completed': return '已完成';
      case 'canceled': return '已取消';
      case 'failed': return '失败';
      default: return st || '-';
    }
  }

  function switchTab(tab) {
    activeTab = tab;
    const isShelf = tab === 'shelf';
    if ($('tabShelfBtn')) $('tabShelfBtn').classList.toggle('active', isShelf);
    if ($('tabTransfersBtn')) $('tabTransfersBtn').classList.toggle('active', !isShelf);
    if ($('shelfTabBody')) $('shelfTabBody').hidden = !isShelf;
    if ($('transfersTabBody')) $('transfersTabBody').hidden = isShelf;
  }

  function findShelfItemName(shareID) {
    const items = (shelfState && shelfState.items) || [];
    for (let i = 0; i < items.length; i++) {
      if (items[i] && items[i].share_id === shareID && items[i].name) {
        return items[i].name;
      }
    }
    return '';
  }

  function renderShelf() {
    const listEl = $('shelfList');
    const countEl = $('shelfCountBadge');
    const items = (shelfState && shelfState.items) || [];
    if (countEl) countEl.textContent = String(items.length);

    const st = app() ? app().getStatus() : {};
    const isHost = !!(st && (typeof st.is_owner === 'boolean' ? st.is_owner : st.role === 'host'));
    const selfPeerID = st ? String(st.peer_id || '') : '';
    const hostOnlyWrap = $('shelfHostOnlyWrap');
    const hostOnlyToggle = $('shelfHostOnlyToggle');
    if (hostOnlyWrap) hostOnlyWrap.hidden = !isHost;
    if (hostOnlyToggle) hostOnlyToggle.checked = !!(shelfState && shelfState.host_only);

    const pubBtn = $('openPublishShelfBtn');
    if (pubBtn) {
      const blocked = !isHost && shelfState && shelfState.host_only;
      pubBtn.disabled = blocked;
      pubBtn.title = blocked ? '房主已开启「仅房主上架」' : '将本地文件或游戏目录上架到共享架（也支持直接拖入窗口）';
    }

    if (!listEl) return;
    listEl.textContent = '';
    if (!items.length) {
      const empty = document.createElement('div');
      empty.className = 'muted';
      empty.style.fontSize = '12px';
      empty.textContent = '共享架暂无内容。直接把游戏本体、Mod 整合包或联机存档拖入此窗口，或点击右上角「+ 上架游戏 / 文件」，全房成员即可按需直连下载或增量同步。';
      listEl.appendChild(empty);
      return;
    }

    items.forEach(function (item) {
      const card = document.createElement('div');
      card.className = 'shelf-card';

      const head = document.createElement('div');
      head.className = 'shelf-card-head';
      const titleWrap = document.createElement('div');
      titleWrap.className = 'shelf-title-wrap';
      const cat = document.createElement('span');
      cat.className = 'shelf-cat-pill';
      const cm = categoryMeta[item.category] || { icon: 'box', label: '共享资源' };
      if (window.LPIcons) cat.appendChild(window.LPIcons.create(cm.icon, 11));
      const catTxt = document.createElement('span');
      catTxt.textContent = cm.label;
      cat.appendChild(catTxt);

      const name = document.createElement('strong');
      name.textContent = item.name;
      titleWrap.appendChild(cat);
      titleWrap.appendChild(name);

      const ownerTag = document.createElement('span');
      ownerTag.className = 'muted shelf-owner';
      const ownerDot = document.createElement('span');
      ownerDot.className = 'dot ' + (item.owner_online ? 'online' : 'reconnecting');
      ownerTag.appendChild(ownerDot);
      const ownerName = document.createElement('span');
      ownerName.textContent = item.owner_name || '成员';
      ownerTag.appendChild(ownerName);
      head.appendChild(titleWrap);
      head.appendChild(ownerTag);
      card.appendChild(head);

      const meta = document.createElement('div');
      meta.className = 'shelf-meta mono';
      meta.textContent = fmtBytes(item.total_bytes) + ' · ' + (item.file_count || 1) + ' 个文件' +
        (item.kind === 'directory' ? '（文件夹）' : '') +
        (item.require_ack ? ' · 需确认' : '');
      card.appendChild(meta);

      if (item.note) {
        const note = document.createElement('div');
        note.className = 'shelf-note';
        note.textContent = item.note;
        card.appendChild(note);
      }

      const actions = document.createElement('div');
      actions.className = 'shelf-actions';
      const isMine = selfPeerID && String(item.owner_peer_id) === selfPeerID;
      if (!isMine) {
        const dlBtn = document.createElement('button');
        dlBtn.type = 'button';
        dlBtn.className = 'btn btn-primary btn-xs';
        dlBtn.textContent = '下载';
        dlBtn.disabled = !item.owner_online;
        dlBtn.addEventListener('click', function () {
          startShelfDownload(item, false);
        });
        actions.appendChild(dlBtn);

        const syncBtn = document.createElement('button');
        syncBtn.type = 'button';
        syncBtn.className = 'btn btn-xs';
        syncBtn.textContent = '增量同步到目录';
        syncBtn.title = '选择已有的本地游戏/Mod 目录，自动跳过一致文件，只下载更新部分';
        syncBtn.disabled = !item.owner_online;
        syncBtn.addEventListener('click', function () {
          startShelfDownload(item, true);
        });
        actions.appendChild(syncBtn);
      }
      if (isMine || isHost) {
        const rmBtn = document.createElement('button');
        rmBtn.type = 'button';
        rmBtn.className = 'btn btn-danger btn-xs';
        rmBtn.textContent = '下架';
        rmBtn.addEventListener('click', async function () {
          try {
            await backend().UnpublishFromShelf(item.share_id);
            if (app()) app().showToast('已从共享架下架：' + item.name);
          } catch (err) {
            if (app()) app().showToast('下架失败：' + (err && err.message ? err.message : err), true);
          }
        });
        actions.appendChild(rmBtn);
      }
      card.appendChild(actions);
      listEl.appendChild(card);
    });
  }

  async function startShelfDownload(item, incrementalSync) {
    if (!backend()) return;
    try {
      let saveDir = '';
      if (incrementalSync && typeof backend().PickSaveDirectory === 'function') {
        saveDir = await backend().PickSaveDirectory();
        if (!saveDir) return;
      } else if (typeof backend().DefaultDownloadDir === 'function') {
        saveDir = await backend().DefaultDownloadDir();
      }
      await backend().DownloadFromShelf(item.share_id, saveDir, !!incrementalSync);
      switchTab('transfers');
      if (app()) app().showToast((incrementalSync ? '开始增量同步：' : '开始下载：') + item.name);
    } catch (err) {
      if (app()) app().showToast('启动下载失败：' + (err && err.message ? err.message : err), true);
    }
  }

  function renderTransfers() {
    const listEl = $('transferList');
    const countEl = $('transferCountBadge');
    const clearBtn = $('clearCompletedTransfersBtn');
    const summaryEl = $('transferQueueSummary');

    const activeCount = activeTransfers.filter(function (t) {
      return t.state === 'transferring' || t.state === 'probing' || t.state === 'pending';
    }).length;
    const clearableCount = activeTransfers.filter(function (t) {
      return t.state === 'completed' || t.state === 'canceled' || t.state === 'failed';
    }).length;

    if (countEl) countEl.textContent = String(activeCount || activeTransfers.length);
    if (clearBtn) clearBtn.disabled = clearableCount === 0;
    if (summaryEl) {
      summaryEl.textContent = activeTransfers.length
        ? ('进行中 ' + activeCount + ' 项 · 已结束 ' + clearableCount + ' 项')
        : '实时传输队列 · 支持按需临时直连与断点续传';
    }

    if (!listEl) return;
    listEl.textContent = '';
    if (!activeTransfers.length) {
      const empty = document.createElement('div');
      empty.className = 'muted';
      empty.style.fontSize = '12px';
      empty.textContent = '暂无进行中或历史传输任务。可在成员列表点击「发文件 / 发文件夹」或从「房间共享架」下载。';
      listEl.appendChild(empty);
      return;
    }

    activeTransfers.forEach(function (tr) {
      const row = document.createElement('div');
      row.className = 'transfer-row';

      const top = document.createElement('div');
      top.className = 'transfer-row-top';
      const title = document.createElement('div');
      title.className = 'transfer-title';
      const dirTag = document.createElement('span');
      dirTag.className = 'role-chip';
      dirTag.textContent = (tr.direction === 'send' ? '↑ 发送' : '↓ 接收') + (tr.mode === 'shelf' ? '·共享架' : '·点对点');
      const name = document.createElement('strong');
      name.textContent = tr.name;
      const peer = document.createElement('span');
      peer.className = 'muted';
      peer.textContent = tr.peer_name ? ('(' + tr.peer_name + ')') : '';
      title.appendChild(dirTag);
      title.appendChild(name);
      title.appendChild(peer);

      const badges = document.createElement('div');
      badges.className = 'transfer-badges';
      if (tr.path_badge) {
        const pTag = document.createElement('span');
        pTag.className = routeBadgeClass(tr.route);
        pTag.textContent = tr.path_badge;
        badges.appendChild(pTag);
      }
      const stTag = document.createElement('span');
      stTag.className = 'mono muted';
      stTag.textContent = stateLabel(tr.state);
      badges.appendChild(stTag);
      top.appendChild(title);
      top.appendChild(badges);
      row.appendChild(top);

      const doneBytes = (tr.transferred_bytes || 0) + (tr.skipped_bytes || 0);
      const pct = tr.total_bytes > 0 ? Math.min(100, Math.round((doneBytes / tr.total_bytes) * 100)) : (tr.state === 'completed' ? 100 : 0);
      const barWrap = document.createElement('div');
      barWrap.className = 'transfer-bar';
      const barFill = document.createElement('div');
      barFill.className = 'transfer-bar-fill' + (tr.state === 'completed' ? ' done' : (tr.state === 'failed' ? ' err' : ''));
      barFill.style.width = pct + '%';
      barWrap.appendChild(barFill);
      row.appendChild(barWrap);

      const bottom = document.createElement('div');
      bottom.className = 'transfer-row-bottom';
      const stats = document.createElement('span');
      stats.className = 'mono muted';
      const speedStr = tr.bytes_per_sec > 0 ? ((tr.bytes_per_sec / (1024 * 1024)).toFixed(2) + ' MB/s') : '-';
      const etaStr = (tr.state === 'transferring' && tr.eta_seconds > 0) ? (' · ' + fmtETA(tr.eta_seconds)) : '';
      const skipStr = tr.skipped_bytes > 0 ? (' · 增量跳过 ' + fmtBytes(tr.skipped_bytes)) : '';
      stats.textContent = pct + '% · ' + fmtBytes(doneBytes) + ' / ' + fmtBytes(tr.total_bytes) + ' · ' + speedStr + etaStr + skipStr;
      bottom.appendChild(stats);

      const ctrls = document.createElement('div');
      ctrls.className = 'transfer-ctrls';
      if (tr.direction === 'receive' && (tr.state === 'transferring' || tr.state === 'probing')) {
        const pauseBtn = document.createElement('button');
        pauseBtn.type = 'button';
        pauseBtn.className = 'btn btn-xs';
        pauseBtn.textContent = '暂停';
        pauseBtn.addEventListener('click', function () {
          backend().PauseTransfer(tr.transfer_id).catch(function (err) {
            if (app()) app().showToast('暂停失败：' + (err && err.message ? err.message : err), true);
          });
        });
        ctrls.appendChild(pauseBtn);
      }
      if (tr.state === 'paused' && tr.direction === 'receive') {
        const resumeBtn = document.createElement('button');
        resumeBtn.type = 'button';
        resumeBtn.className = 'btn btn-primary btn-xs';
        resumeBtn.textContent = '继续';
        resumeBtn.addEventListener('click', function () {
          if (typeof backend().ResumeTransfer !== 'function') return;
          backend().ResumeTransfer(tr.transfer_id).catch(function (err) {
            if (app()) app().showToast('继续传输失败：' + (err && err.message ? err.message : err), true);
          });
        });
        ctrls.appendChild(resumeBtn);
      }
      if (tr.state === 'completed' && tr.direction === 'receive') {
        const openBtn = document.createElement('button');
        openBtn.type = 'button';
        openBtn.className = 'btn btn-xs';
        openBtn.textContent = '打开目录';
        openBtn.addEventListener('click', function () {
          if (typeof backend().OpenTransferFolder !== 'function') return;
          backend().OpenTransferFolder(tr.transfer_id).catch(function (err) {
            if (app()) app().showToast('打开目录失败：' + (err && err.message ? err.message : err), true);
          });
        });
        ctrls.appendChild(openBtn);
      }
      if (tr.state !== 'completed' && tr.state !== 'canceled' && tr.state !== 'failed') {
        const cancelBtn = document.createElement('button');
        cancelBtn.type = 'button';
        cancelBtn.className = 'btn btn-danger btn-xs';
        cancelBtn.textContent = '取消';
        cancelBtn.addEventListener('click', function () {
          backend().CancelTransfer(tr.transfer_id).catch(function (err) {
            if (app()) app().showToast('取消失败：' + (err && err.message ? err.message : err), true);
          });
        });
        ctrls.appendChild(cancelBtn);
      }
      bottom.appendChild(ctrls);
      row.appendChild(bottom);

      if (tr.warning || tr.error) {
        const note = document.createElement('div');
        note.className = tr.error ? 'transfer-err' : 'transfer-warn';
        note.textContent = tr.error || tr.warning;
        row.appendChild(note);
      }

      listEl.appendChild(row);
    });
  }

  function makeDirectSendButton(m, isDir, label, tip) {
    const btn = document.createElement('button');
    btn.type = 'button';
    btn.className = 'copy-mini accent member-icon-btn';
    const iconName = isDir ? 'folder' : 'file';
    function renderIcon(busy) {
      btn.textContent = '';
      if (busy) {
        btn.textContent = '…';
      } else if (window.LPIcons) {
        btn.appendChild(window.LPIcons.create(iconName, 12));
      } else {
        btn.textContent = label;
      }
    }
    renderIcon(false);
    btn.title = tip;
    btn.setAttribute('aria-label', tip);
    btn.addEventListener('click', async function () {
      if (!backend() || typeof backend().PickFileOrDir !== 'function') return;
      if (btn.disabled) return;
      try {
        const p = await backend().PickFileOrDir(isDir);
        if (!p) return;
        btn.disabled = true;
        renderIcon(true);
        await backend().SendFileToPeer(String(m.peer_id), p);
        switchTab('transfers');
        if (app()) app().showToast('已向 ' + m.player_name + ' 发送' + (isDir ? '文件夹' : '文件') + '请求，等待对方确认');
      } catch (err) {
        if (app()) app().showToast('发送失败：' + (err && err.message ? err.message : err), true);
      } finally {
        btn.disabled = false;
        renderIcon(false);
      }
    });
    return btn;
  }

  // Tightly integrated Member Row compact icon buttons (File + Folder, zero horizontal overflow)
  function appendSendButton(wrap, m) {
    wrap.appendChild(makeDirectSendButton(
      m,
      false,
      '文件',
      '发送单个文件给 ' + m.player_name + '（大文件自动按需临时直连）'
    ));
    wrap.appendChild(makeDirectSendButton(
      m,
      true,
      '目录',
      '发送游戏目录 / Mod 文件夹给 ' + m.player_name + '（支持断点续传与增量跳过）'
    ));
  }

  // Draw active Guest<->Guest /32 on-demand shortcut dashed arcs on #topologySvg
  function decorateTopology(svg, nodes) {
    if (!svg || !nodes || !nodes.length || !activeShortcuts.length) return;
    const ns = 'http://www.w3.org/2000/svg';
    const byPeer = {};
    let selfNode = null;
    nodes.forEach(function (n) {
      byPeer[String(n.member.peer_id)] = n;
      if (n.member.is_self) selfNode = n;
    });
    if (!selfNode) return;

    activeShortcuts.forEach(function (sc) {
      if (sc.state !== 'direct_active') return;
      const peerNode = byPeer[String(sc.peer_id)];
      if (!peerNode) return;
      const line = document.createElementNS(ns, 'line');
      line.setAttribute('x1', selfNode.x);
      line.setAttribute('y1', selfNode.y);
      line.setAttribute('x2', peerNode.x);
      line.setAttribute('y2', peerNode.y);
      line.setAttribute('stroke', '#22d3ee');
      line.setAttribute('stroke-width', '2');
      line.setAttribute('stroke-dasharray', '5 4');
      line.setAttribute('stroke-linecap', 'round');
      const tip = document.createElementNS(ns, 'title');
      tip.textContent = '按需临时直连 (/32) · ' + (sc.path_label || sc.path_kind) + ' · ' + sc.rtt_ms + 'ms';
      line.appendChild(tip);
      svg.insertBefore(line, svg.firstChild);
    });
  }

  // --- FIFO Queue for Concurrent Transfer Offers & Shelf Pull Approvals ---
  function enqueueModal(item) {
    if (!item || !item.key) return;
    if (activeModalPayload && activeModalPayload.key === item.key) return;
    for (let i = 0; i < pendingModalQueue.length; i++) {
      if (pendingModalQueue[i].key === item.key) return;
    }
    pendingModalQueue.push(item);
    if (!activeModalPayload) {
      pumpModalQueue();
    } else {
      updateModalQueueBadge();
    }
  }

  function updateModalQueueBadge() {
    if (!activeModalPayload || !$('transferOfferTag')) return;
    const baseTag = activeModalPayload.type === 'offer' ? 'DIRECT OFFER' : 'SHELF PULL';
    $('transferOfferTag').textContent = pendingModalQueue.length > 0
      ? (baseTag + ' · +' + pendingModalQueue.length + ' 待处理')
      : baseTag;
  }

  async function pumpModalQueue() {
    if (activeModalPayload || !pendingModalQueue.length) return;
    const next = pendingModalQueue.shift();
    activeModalPayload = next;
    if (next.type === 'offer') {
      await renderOfferModal(next.data);
    } else {
      renderShelfPullModal(next.data);
    }
    updateModalQueueBadge();
  }

  function resetModalsOnRoomExit() {
    pendingModalQueue = [];
    activeModalPayload = null;
    if ($('transferOfferModal')) $('transferOfferModal').hidden = true;
    if ($('publishShelfModal')) $('publishShelfModal').hidden = true;
  }

  async function renderOfferModal(offer) {
    const expectedKey = 'offer:' + offer.transfer_id;
    if ($('transferOfferTitle')) $('transferOfferTitle').textContent = '收到点对点文件发送';
    if ($('transferOfferDesc')) {
      $('transferOfferDesc').textContent = (offer.from_name || ('Peer ' + offer.from_peer_id)) +
        ' 想向你发送「' + offer.name + '」（' + fmtBytes(offer.total_bytes) + '，共 ' + (offer.file_count || 1) + ' 个文件' +
        (offer.kind === 'directory' ? '，文件夹' : '') + '）。大文件将自动尝试临时直连传输。';
    }
    if ($('transferSaveDirWrap')) $('transferSaveDirWrap').hidden = false;
    if ($('transferSaveDirInput') && !$('transferSaveDirInput').value && backend() && typeof backend().DefaultDownloadDir === 'function') {
      try {
        const defaultDir = await backend().DefaultDownloadDir();
        if (!activeModalPayload || activeModalPayload.key !== expectedKey) return;
        if ($('transferSaveDirInput') && !$('transferSaveDirInput').value) {
          $('transferSaveDirInput').value = defaultDir;
        }
      } catch (_) {}
    }
    if (!activeModalPayload || activeModalPayload.key !== expectedKey) return;
    const incWrap = $('transferOfferIncrementalWrap');
    const incCheck = $('transferOfferIncrementalCheck');
    if (incWrap && incCheck) {
      incWrap.hidden = offer.kind !== 'directory';
      incCheck.checked = false;
    }
    if ($('acceptTransferOfferBtn')) $('acceptTransferOfferBtn').textContent = '接受并下载';
    if ($('transferOfferModal')) $('transferOfferModal').hidden = false;
  }

  function renderShelfPullModal(req) {
    const itemName = findShelfItemName(req.share_id);
    if ($('transferOfferTitle')) $('transferOfferTitle').textContent = '共享架下载确认';
    if ($('transferOfferDesc')) {
      const targetLabel = itemName ? ('「' + itemName + '」') : '共享架资源';
      $('transferOfferDesc').textContent = (req.from_name || ('Peer ' + req.from_peer_id)) +
        ' 请求下载你在共享架发布的' + targetLabel + '，是否允许？';
    }
    if ($('transferSaveDirWrap')) $('transferSaveDirWrap').hidden = true;
    if ($('transferOfferIncrementalWrap')) $('transferOfferIncrementalWrap').hidden = true;
    if ($('acceptTransferOfferBtn')) $('acceptTransferOfferBtn').textContent = '允许下载';
    if ($('transferOfferModal')) $('transferOfferModal').hidden = false;
  }

  function applyRateSettings() {
    if (!backend() || typeof backend().SetTransferRateLimit !== 'function') return;
    const gameProtect = !!($('transferGameProtect') && $('transferGameProtect').checked);
    const mbps = Number(($('transferSpeedLimit') && $('transferSpeedLimit').value) || 0);
    backend().SetTransferRateLimit(isNaN(mbps) ? 0 : mbps, gameProtect);
  }

  function init() {
    if ($('tabShelfBtn')) $('tabShelfBtn').addEventListener('click', function () { switchTab('shelf'); });
    if ($('tabTransfersBtn')) $('tabTransfersBtn').addEventListener('click', function () { switchTab('transfers'); });

    if ($('transferGameProtect')) $('transferGameProtect').addEventListener('change', applyRateSettings);
    if ($('transferSpeedLimit')) $('transferSpeedLimit').addEventListener('change', applyRateSettings);

    if ($('clearCompletedTransfersBtn')) {
      $('clearCompletedTransfersBtn').addEventListener('click', async function () {
        if (!backend() || typeof backend().ClearCompletedTransfers !== 'function') return;
        try {
          await backend().ClearCompletedTransfers();
          if (app()) app().showToast('已清理已完成/已结束的传输记录');
        } catch (err) {
          if (app()) app().showToast('清理失败：' + (err && err.message ? err.message : err), true);
        }
      });
    }

    if ($('shelfHostOnlyToggle')) {
      $('shelfHostOnlyToggle').addEventListener('change', async function () {
        try {
          await backend().SetShelfHostOnly($('shelfHostOnlyToggle').checked);
        } catch (err) {
          if (app()) app().showToast('修改共享架权限失败：' + (err && err.message ? err.message : err), true);
        }
      });
    }

    if ($('openPublishShelfBtn')) {
      $('openPublishShelfBtn').addEventListener('click', function () {
        if ($('publishShelfModal')) $('publishShelfModal').hidden = false;
      });
    }
    ['closePublishShelf', 'cancelPublishShelf'].forEach(function (id) {
      if ($(id)) $(id).addEventListener('click', function () { $('publishShelfModal').hidden = true; });
    });
    if ($('publishShelfModal')) {
      $('publishShelfModal').addEventListener('click', function (e) {
        if (e.target === $('publishShelfModal')) $('publishShelfModal').hidden = true;
      });
    }
    if ($('pickShelfFileBtn')) {
      $('pickShelfFileBtn').addEventListener('click', async function () {
        const p = await backend().PickFileOrDir(false);
        if (p && $('shelfLocalPath')) $('shelfLocalPath').value = p;
      });
    }
    if ($('pickShelfDirBtn')) {
      $('pickShelfDirBtn').addEventListener('click', async function () {
        const p = await backend().PickFileOrDir(true);
        if (p && $('shelfLocalPath')) $('shelfLocalPath').value = p;
      });
    }
    if ($('confirmPublishShelf')) {
      $('confirmPublishShelf').addEventListener('click', async function () {
        const localPath = ($('shelfLocalPath') && $('shelfLocalPath').value.trim()) || '';
        const category = ($('shelfCategory') && $('shelfCategory').value) || 'game';
        const note = ($('shelfNote') && $('shelfNote').value.trim()) || '';
        const requireAck = !!($('shelfRequireAck') && $('shelfRequireAck').checked);
        if (!localPath) {
          if (app()) app().showToast('请先选择文件或游戏目录', true);
          return;
        }
        const btn = $('confirmPublishShelf');
        btn.disabled = true;
        btn.textContent = '扫描校验中...';
        try {
          const item = await backend().PublishToShelf(localPath, category, note, requireAck);
          $('publishShelfModal').hidden = true;
          if ($('shelfLocalPath')) $('shelfLocalPath').value = '';
          if ($('shelfNote')) $('shelfNote').value = '';
          if (app()) app().showToast('已上架到共享架：' + item.name);
        } catch (err) {
          if (app()) app().showToast('上架失败：' + (err && err.message ? err.message : err), true);
        } finally {
          btn.disabled = false;
          btn.textContent = '扫描并上架';
        }
      });
    }

    if ($('pickTransferSaveDirBtn')) {
      $('pickTransferSaveDirBtn').addEventListener('click', async function () {
        const dir = await backend().PickSaveDirectory();
        if (dir && $('transferSaveDirInput')) $('transferSaveDirInput').value = dir;
      });
    }
    if ($('rejectTransferOfferBtn')) {
      $('rejectTransferOfferBtn').addEventListener('click', async function () {
        if (!activeModalPayload) return;
        const p = activeModalPayload;
        activeModalPayload = null;
        $('transferOfferModal').hidden = true;
        try {
          if (p.type === 'offer') {
            await backend().RespondTransferOffer(p.data.transfer_id, false, '', false);
          } else {
            await backend().RespondShelfPull(p.data.pull_id, false);
          }
        } catch (_) {}
        pumpModalQueue();
      });
    }
    if ($('acceptTransferOfferBtn')) {
      $('acceptTransferOfferBtn').addEventListener('click', async function () {
        if (!activeModalPayload) return;
        const p = activeModalPayload;
        activeModalPayload = null;
        $('transferOfferModal').hidden = true;
        try {
          if (p.type === 'offer') {
            const dir = ($('transferSaveDirInput') && $('transferSaveDirInput').value.trim()) || '';
            const incremental = !!($('transferOfferIncrementalCheck') && $('transferOfferIncrementalCheck').checked && p.data.kind === 'directory');
            await backend().RespondTransferOffer(p.data.transfer_id, true, dir, incremental);
            switchTab('transfers');
            if (app()) app().showToast((incremental ? '已开始增量同步：' : '已开始接收：') + p.data.name);
          } else {
            await backend().RespondShelfPull(p.data.pull_id, true);
            if (app()) app().showToast('已允许下载请求');
          }
        } catch (err) {
          if (app()) app().showToast('操作失败：' + (err && err.message ? err.message : err), true);
        }
        pumpModalQueue();
      });
    }

    // Visual drag-and-drop overlay when dragging files from OS into an active room
    window.addEventListener('dragenter', function (e) {
      const st = app() ? app().getStatus() : {};
      if (!st || !st.running) return;
      if (e.dataTransfer && e.dataTransfer.types && Array.from(e.dataTransfer.types).indexOf('Files') < 0) return;
      dragDepth++;
      setDropOverlayVisible(true);
    });
    window.addEventListener('dragleave', function () {
      if (dragDepth > 0) dragDepth--;
      if (dragDepth === 0) setDropOverlayVisible(false);
    });
    window.addEventListener('drop', resetDropOverlay);
    window.addEventListener('blur', resetDropOverlay);
    document.addEventListener('keydown', function (e) {
      if (e.key === 'Escape') resetDropOverlay();
    });

    if (window.runtime && typeof window.runtime.EventsOn === 'function') {
      window.runtime.EventsOn('shelf:sync', function (st) {
        shelfState = st || { host_only: false, items: [] };
        renderShelf();
      });
      window.runtime.EventsOn('transfer:list', function (list) {
        activeTransfers = Array.isArray(list) ? list : [];
        let newlyCompleted = false;
        activeTransfers.forEach(function (tr) {
          if (tr && tr.transfer_id && tr.state === 'completed' && tr.direction === 'receive') {
            if (!completedTransferIDs[tr.transfer_id]) {
              completedTransferIDs[tr.transfer_id] = true;
              newlyCompleted = true;
            }
          }
        });
        if (newlyCompleted && window.LPSound) window.LPSound.transferDone();
        renderTransfers();
      });
      window.runtime.EventsOn('transfer:offer', function (offer) {
        if (offer && offer.transfer_id) {
          if (window.LPSound) window.LPSound.offerReceived();
          enqueueModal({ key: 'offer:' + offer.transfer_id, type: 'offer', data: offer });
        }
      });
      window.runtime.EventsOn('shelf:pull-request', function (req) {
        if (req && req.pull_id) {
          if (window.LPSound) window.LPSound.offerReceived();
          enqueueModal({ key: 'pull:' + req.pull_id, type: 'pull', data: req });
        }
      });
      window.runtime.EventsOn('shortcut:list', function (list) {
        activeShortcuts = Array.isArray(list) ? list : [];
        if (app()) app().rerenderTopology();
      });
    }
  }

  let dragDepth = 0;
  function setDropOverlayVisible(show) {
    const ov = $('fileDropOverlay');
    if (ov) ov.hidden = !show;
  }
  function resetDropOverlay() {
    dragDepth = 0;
    setDropOverlayVisible(false);
  }

  function guessCategoryFromPath(name, isDir) {
    const lower = String(name || '').toLowerCase();
    if (lower.indexOf('save') >= 0 || lower.indexOf('world') >= 0 || lower.endsWith('.sav') || lower.endsWith('.wld')) {
      return 'save';
    }
    if (lower.indexOf('mod') >= 0 || lower.endsWith('.jar') || lower.endsWith('.mrpack') || lower.endsWith('.pak')) {
      return 'modpack';
    }
    if (isDir) return 'game';
    return 'other';
  }

  async function handleFileDrop(evt) {
    resetDropOverlay();
    const paths = evt && Array.isArray(evt.paths) ? evt.paths : [];
    if (!paths.length) return;

    const st = app() ? app().getStatus() : {};
    if (!st || !st.running) {
      if (app()) app().showToast('请先进入游戏房间后再拖入文件上架', true);
      return;
    }
    const isHost = typeof st.is_owner === 'boolean' ? st.is_owner : st.role === 'host';
    if (!isHost && shelfState && shelfState.host_only) {
      if (app()) app().showToast('房主已开启「仅房主上架」，暂不可上架共享架', true);
      return;
    }

    const firstPath = paths[0];
    let info = { path: firstPath, name: firstPath.split(/[\\/]/).pop() || firstPath, is_dir: false };
    if (backend() && typeof backend().InspectDropPath === 'function') {
      try {
        info = await backend().InspectDropPath(firstPath);
      } catch (err) {
        if (app()) app().showToast('读取拖入路径失败：' + (err && err.message ? err.message : err), true);
        return;
      }
    }

    if ($('shelfLocalPath')) $('shelfLocalPath').value = info.path || firstPath;
    if ($('shelfCategory')) $('shelfCategory').value = guessCategoryFromPath(info.name, info.is_dir);
    if ($('shelfNote')) $('shelfNote').value = '';
    if ($('publishShelfModal')) $('publishShelfModal').hidden = false;
    if (app()) {
      app().showToast('已载入拖入' + (info.is_dir ? '文件夹' : '文件') + '：' + info.name + '，点击「扫描并上架」即可发布');
    }
  }

  let transferUIInitialized = false;
  function safeInit() {
    if (transferUIInitialized) return;
    transferUIInitialized = true;
    init();
    if (app() && typeof app().getStatus === 'function') {
      const st = app().getStatus();
      if (st && st.running) {
        window.LPTransferUI.onRoomStatusChange(st);
        if (typeof app().rerenderMembers === 'function') {
          app().rerenderMembers();
        }
      }
    }
  }

  window.LPTransferUI = {
    init: safeInit,
    appendSendButton: appendSendButton,
    decorateTopology: decorateTopology,
    handleFileDrop: handleFileDrop,
    onRoomStatusChange: function (st) {
      if (!st || !st.running) {
        resetModalsOnRoomExit();
        shelfState = { host_only: false, items: [] };
        activeTransfers = [];
        activeShortcuts = [];
        completedTransferIDs = {};
        renderShelf();
        renderTransfers();
        return;
      }
      renderShelf();
      renderTransfers();
      if (backend() && typeof backend().ListShelf === 'function') {
        backend().ListShelf().then(function (s) { shelfState = s; renderShelf(); }).catch(function () {});
      }
      if (backend() && typeof backend().ActiveTransfers === 'function') {
        backend().ActiveTransfers().then(function (list) {
          activeTransfers = list || [];
          activeTransfers.forEach(function (tr) {
            if (tr && tr.transfer_id && tr.state === 'completed') completedTransferIDs[tr.transfer_id] = true;
          });
          renderTransfers();
        }).catch(function () {});
      }
    }
  };

  if (window.LPApp) {
    safeInit();
  }
})();
