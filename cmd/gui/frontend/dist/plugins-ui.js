(function () {
  'use strict';

  function $(id) { return document.getElementById(id); }
  function backend() { return window.go && window.go.main && window.go.main.App; }
  function app() { return window.LPApp; }

  let audioPlugins = [];
  let wasiTools = [];
  let sdkStatus = null;
  let sdkApps = [];
  let pendingConsents = [];
  let roomEvents = [];
  let recentEvents = [];
  let initialized = false;

  function toast(msg, isErr) {
    if (app() && typeof app().showToast === 'function') {
      app().showToast(msg, !!isErr);
    }
  }

  function parsePayload(raw) {
    if (!raw) return {};
    if (typeof raw === 'object') return raw;
    try { return JSON.parse(raw); } catch (_) { return {}; }
  }

  function updateNavBadge() {
    const badge = $('navPluginsBadge');
    if (!badge) return;
    const enabledAudio = audioPlugins.filter((p) => p.state && p.state.enabled).length;
    const activeCount = pendingConsents.length || (enabledAudio + wasiTools.filter((t) => t.enabled).length + sdkApps.filter((a) => a.connected > 0).length);
    if (pendingConsents.length > 0) {
      badge.textContent = '!' + pendingConsents.length;
      badge.hidden = false;
    } else if (activeCount > 0) {
      badge.textContent = String(activeCount);
      badge.hidden = false;
    } else {
      badge.hidden = true;
    }
  }

  // =========================================================================
  // 1. Audio DSP Wasm Plugins (lp.audio.v1)
  // =========================================================================

  async function syncActiveAudioWorklet() {
    if (!backend() || typeof backend().ActiveAudioPluginBundles !== 'function') return;
    try {
      const bundles = await backend().ActiveAudioPluginBundles();
      if (window.LPVoiceUI && typeof window.LPVoiceUI.syncAudioPlugins === 'function') {
        window.LPVoiceUI.syncAudioPlugins(bundles || []);
      }
    } catch (_) {}
  }

  function renderAudioPluginCard(p, compact) {
    const m = p.manifest || {};
    const st = p.state || { enabled: false, params: {} };
    const card = document.createElement('div');
    card.className = 'plugin-card';

    const head = document.createElement('div');
    head.className = 'plugin-card-head';

    const titleWrap = document.createElement('div');
    titleWrap.className = 'plugin-card-title';
    const strong = document.createElement('strong');
    strong.textContent = m.name || m.id || 'Audio Plugin';
    titleWrap.appendChild(strong);

    const pill = document.createElement('span');
    pill.className = 'plugin-pill' + (st.enabled ? ' ok' : '');
    pill.textContent = st.enabled ? '已启用' : (m.builtin ? '内置试验' : '未启用');
    titleWrap.appendChild(pill);

    const actions = document.createElement('div');
    actions.style.display = 'flex';
    actions.style.alignItems = 'center';
    actions.style.gap = '6px';

    const toggle = document.createElement('input');
    toggle.type = 'checkbox';
    toggle.checked = !!st.enabled;
    toggle.title = '启用/关闭此音频 Wasm 插件';
    toggle.addEventListener('change', async function () {
      try {
        await backend().SetAudioPluginEnabled(m.id, toggle.checked);
        await refreshAudioPlugins();
        await syncActiveAudioWorklet();
        toast((toggle.checked ? '已启用 ' : '已关闭 ') + (m.name || m.id), false);
      } catch (err) {
        toggle.checked = !toggle.checked;
        toast('切换音频插件失败：' + (err && err.message ? err.message : err), true);
      }
    });
    actions.appendChild(toggle);

    if (!compact && !m.builtin) {
      const rmBtn = document.createElement('button');
      rmBtn.className = 'btn btn-danger btn-xs';
      rmBtn.type = 'button';
      rmBtn.textContent = '卸载';
      rmBtn.addEventListener('click', async function () {
        try {
          await backend().UninstallAudioPlugin(m.id);
          await refreshAudioPlugins();
          await syncActiveAudioWorklet();
          toast('已卸载 ' + (m.name || m.id), false);
        } catch (err) {
          toast('卸载失败：' + (err && err.message ? err.message : err), true);
        }
      });
      actions.appendChild(rmBtn);
    }

    head.appendChild(titleWrap);
    head.appendChild(actions);
    card.appendChild(head);

    if (!compact && m.description) {
      const desc = document.createElement('div');
      desc.className = 'plugin-card-desc';
      desc.textContent = m.description;
      card.appendChild(desc);
    }

    const params = Array.isArray(m.params) ? m.params : [];
    if (params.length > 0) {
      const paramsBox = document.createElement('div');
      paramsBox.className = 'plugin-params';

      params.forEach(function (spec) {
        const row = document.createElement('div');
        row.className = 'plugin-param-row';

        const lbl = document.createElement('span');
        lbl.textContent = spec.label || spec.key;

        const curVal = (st.params && st.params[String(spec.id)] !== undefined)
          ? Number(st.params[String(spec.id)])
          : Number(spec.default || 0);

        const slider = document.createElement('input');
        slider.type = 'range';
        slider.min = String(spec.min !== undefined ? spec.min : 0);
        slider.max = String(spec.max !== undefined ? spec.max : 1);
        slider.step = String(spec.step || 0.1);
        slider.value = String(curVal);

        const valEl = document.createElement('span');
        valEl.className = 'mono muted';
        valEl.style.textAlign = 'right';
        function formatVal(v) {
          const num = Number(v);
          const sign = (spec.min < 0 && num > 0) ? '+' : '';
          return sign + (Math.round(num * 100) / 100) + (spec.unit ? (' ' + spec.unit) : '');
        }
        valEl.textContent = formatVal(curVal);

        slider.addEventListener('input', function () {
          const v = Number(slider.value);
          valEl.textContent = formatVal(v);
          if (window.LPVoiceUI && typeof window.LPVoiceUI.setAudioPluginParam === 'function') {
            window.LPVoiceUI.setAudioPluginParam(m.id, spec.id, v);
          }
        });
        slider.addEventListener('change', async function () {
          const v = Number(slider.value);
          try {
            await backend().SetAudioPluginParam(m.id, spec.id, v);
            // Keep both views (Voice modal + Extensions page) in sync.
            await refreshAudioPlugins();
          } catch (err) {
            toast('保存参数失败：' + (err && err.message ? err.message : err), true);
          }
        });

        row.appendChild(lbl);
        row.appendChild(slider);
        row.appendChild(valEl);
        paramsBox.appendChild(row);
      });

      card.appendChild(paramsBox);
    }

    return card;
  }

  function renderAudioPlugins() {
    const mainList = $('audioPluginsList');
    const modalList = $('voiceModalAudioPluginsList');
    [
      { el: mainList, compact: false },
      { el: modalList, compact: true }
    ].forEach(function (target) {
      if (!target.el) return;
      target.el.innerHTML = '';
      if (!audioPlugins.length) {
        const empty = document.createElement('div');
        empty.className = 'muted';
        empty.style.fontSize = '12px';
        empty.textContent = '暂无可用音频插件。';
        target.el.appendChild(empty);
        return;
      }
      audioPlugins.forEach(function (p) {
        target.el.appendChild(renderAudioPluginCard(p, target.compact));
      });
    });
    updateNavBadge();
  }

  async function refreshAudioPlugins() {
    if (!backend() || typeof backend().ListAudioPlugins !== 'function') return;
    try {
      const list = await backend().ListAudioPlugins();
      audioPlugins = Array.isArray(list) ? list : [];
      renderAudioPlugins();
    } catch (_) {}
  }

  // =========================================================================
  // 2. WASI Tool Plugin Sandbox (lp.wasi.v1)
  // =========================================================================

  function renderWASIResult(pluginName, out) {
    const card = $('wasiResultCard');
    if (!card || !out) return;
    card.hidden = false;
    $('wasiResultTitle').textContent = pluginName + ' · 耗时 ' + (out.duration_ms || 0) + 'ms';
    const badge = $('wasiResultBadge');
    badge.textContent = (out.status || 'ok').toUpperCase();
    $('wasiResultSummary').textContent = out.summary || '执行完成';

    const ul = $('wasiResultDiags');
    ul.innerHTML = '';
    (out.diagnostics || []).forEach(function (d) {
      const li = document.createElement('li');
      const sev = (d.severity || 'info').toUpperCase();
      li.textContent = '[' + sev + '] ' + (d.path ? (d.path + ': ') : '') + (d.message || d.code || '');
      ul.appendChild(li);
    });

    const actRow = $('wasiResultActions');
    actRow.innerHTML = '';
    (out.suggested_actions || []).forEach(function (act) {
      const btn = document.createElement('button');
      btn.className = 'btn btn-xs';
      btn.type = 'button';
      btn.textContent = act.label || act.type;
      btn.addEventListener('click', async function () {
        if (act.type === 'copy_text' && act.payload && act.payload.text) {
          if (app() && typeof app().copyText === 'function') {
            app().copyText(String(act.payload.text), '诊断文本');
          }
        } else if (act.type === 'publish_event' && act.payload && act.payload.topic) {
          try {
            await backend().PublishRoomEvent(String(act.payload.topic), '', JSON.stringify(act.payload.data || {}), 120);
            toast('已广播事件：' + act.payload.topic, false);
          } catch (err) {
            toast('广播事件失败：' + (err && err.message ? err.message : err), true);
          }
        }
      });
      actRow.appendChild(btn);
    });
  }

  function renderWASITools() {
    const box = $('wasiToolsList');
    if (!box) return;
    box.innerHTML = '';
    if (!wasiTools.length) {
      const empty = document.createElement('div');
      empty.className = 'muted';
      empty.style.fontSize = '12px';
      empty.textContent = '暂无已安装的 WASI 本地工具插件。点击右上角「导入 .zip」可安装遵循 lp.wasi.v1 规范的第三方校验器或工具。';
      box.appendChild(empty);
      updateNavBadge();
      return;
    }

    wasiTools.forEach(function (t) {
      const m = t.manifest || {};
      const card = document.createElement('div');
      card.className = 'plugin-card';

      const head = document.createElement('div');
      head.className = 'plugin-card-head';

      const titleWrap = document.createElement('div');
      titleWrap.className = 'plugin-card-title';
      const strong = document.createElement('strong');
      strong.textContent = m.name || m.id;
      titleWrap.appendChild(strong);

      const pill = document.createElement('span');
      pill.className = 'plugin-pill' + (t.enabled ? ' ok' : '');
      pill.textContent = (m.permissions && m.permissions.fs === 'none') ? '无磁盘权限' : '只读 /workspace';
      titleWrap.appendChild(pill);

      const actions = document.createElement('div');
      actions.style.display = 'flex';
      actions.style.alignItems = 'center';
      actions.style.gap = '6px';

      const runBtn = document.createElement('button');
      runBtn.className = 'btn btn-primary btn-xs';
      runBtn.type = 'button';
      runBtn.textContent = '选目录运行';
      runBtn.disabled = !t.enabled;
      runBtn.addEventListener('click', async function () {
        try {
          let dir = '';
          if (!m.permissions || m.permissions.fs !== 'none') {
            dir = await backend().PickDirectory('选择挂载到 /workspace (只读) 的目录');
            if (!dir) return;
          }
          runBtn.disabled = true;
          runBtn.textContent = '运行中...';
          const out = await backend().RunWASITool(m.id, dir, 'manual', '{}');
          renderWASIResult(m.name || m.id, out);
          toast('WASI 工具运行完成：' + (out.summary || out.status), false);
        } catch (err) {
          toast('WASI 工具运行失败：' + (err && err.message ? err.message : err), true);
        } finally {
          runBtn.disabled = !t.enabled;
          runBtn.textContent = '选目录运行';
        }
      });

      const toggle = document.createElement('input');
      toggle.type = 'checkbox';
      toggle.checked = !!t.enabled;
      toggle.addEventListener('change', async function () {
        try {
          await backend().SetWASIToolEnabled(m.id, toggle.checked);
          await refreshWASITools();
        } catch (err) {
          toggle.checked = !toggle.checked;
          toast('切换失败：' + (err && err.message ? err.message : err), true);
        }
      });

      const rmBtn = document.createElement('button');
      rmBtn.className = 'btn btn-danger btn-xs';
      rmBtn.type = 'button';
      rmBtn.textContent = '卸载';
      rmBtn.addEventListener('click', async function () {
        try {
          await backend().UninstallWASITool(m.id);
          await refreshWASITools();
          toast('已卸载 ' + (m.name || m.id), false);
        } catch (err) {
          toast('卸载失败：' + (err && err.message ? err.message : err), true);
        }
      });

      actions.appendChild(runBtn);
      actions.appendChild(toggle);
      actions.appendChild(rmBtn);
      head.appendChild(titleWrap);
      head.appendChild(actions);
      card.appendChild(head);

      if (m.description) {
        const desc = document.createElement('div');
        desc.className = 'plugin-card-desc';
        desc.textContent = m.description;
        card.appendChild(desc);
      }

      box.appendChild(card);
    });
    updateNavBadge();
  }

  async function refreshWASITools() {
    if (!backend() || typeof backend().ListWASITools !== 'function') return;
    try {
      const list = await backend().ListWASITools();
      wasiTools = Array.isArray(list) ? list : [];
      renderWASITools();
    } catch (_) {}
  }

  // =========================================================================
  // 3. Local SDK Gateway, App Consent & Room Event Bus (lp.event.v1)
  // =========================================================================

  function renderConsentBanner() {
    const banner = $('sdkConsentBanner');
    if (!banner) return;
    if (!pendingConsents.length) {
      banner.hidden = true;
      updateNavBadge();
      return;
    }
    const req = pendingConsents[0];
    $('sdkConsentDesc').textContent = '本机应用「' + (req.app_name || req.app_id) + '」(' + req.app_id + ') 正在请求接入本地事件总线（权限：' + ((req.scopes || []).join(', ') || 'event') + '）。仅允许你信任的游戏或模组。';
    banner.dataset.appId = req.app_id;
    banner.hidden = false;
    updateNavBadge();
  }

  function renderSDKStatus() {
    if (!sdkStatus) return;
    if ($('sdkEnabledToggle')) $('sdkEnabledToggle').checked = !!sdkStatus.enabled;
    if ($('sdkConsentToggle')) $('sdkConsentToggle').checked = !!sdkStatus.require_consent;
    const epEl = $('sdkEndpointText');
    if (epEl) {
      epEl.textContent = '';
      if (sdkStatus.enabled && sdkStatus.http_base) {
        const httpLine = document.createElement('span');
        httpLine.textContent = sdkStatus.http_base;
        epEl.appendChild(httpLine);
        if (sdkStatus.ws_url) {
          const wsLine = document.createElement('span');
          wsLine.className = 'muted';
          wsLine.textContent = sdkStatus.ws_url;
          epEl.appendChild(wsLine);
        }
      } else {
        epEl.textContent = '已暂停（未对外监听）';
      }
    }
    if ($('sdkDiscoveryPathText')) {
      $('sdkDiscoveryPathText').textContent = sdkStatus.discovery_path || '-';
    }
  }

  function renderSDKApps() {
    const box = $('sdkAppsList');
    if (!box) return;
    box.innerHTML = '';
    if (!sdkApps.length) {
      const empty = document.createElement('div');
      empty.className = 'muted';
      empty.style.fontSize = '12px';
      empty.textContent = '暂无外部本地应用接入。游戏/Mod 可读取 sdk-discovery.json 发起接入。';
      box.appendChild(empty);
      updateNavBadge();
      return;
    }

    sdkApps.forEach(function (a) {
      const card = document.createElement('div');
      card.className = 'plugin-card';

      const head = document.createElement('div');
      head.className = 'plugin-card-head';

      const titleWrap = document.createElement('div');
      titleWrap.className = 'plugin-card-title';
      const strong = document.createElement('strong');
      strong.textContent = a.app_name || a.app_id;
      titleWrap.appendChild(strong);

      const idSpan = document.createElement('span');
      idSpan.className = 'mono muted';
      idSpan.style.fontSize = '11px';
      idSpan.textContent = a.app_id;
      titleWrap.appendChild(idSpan);

      const pill = document.createElement('span');
      pill.className = 'plugin-pill' + (a.status === 'allowed' || a.status === 'once' ? ' ok' : (a.status === 'pending' ? ' warn' : ''));
      pill.textContent = a.status === 'allowed'
        ? ('已授权' + (a.connected > 0 ? (' · ' + a.connected + ' 连接') : ''))
        : (a.status === 'once' ? '本次允许' : (a.status === 'pending' ? '等待确认' : '已拒绝'));
      titleWrap.appendChild(pill);

      const actions = document.createElement('div');
      actions.style.display = 'flex';
      actions.style.gap = '6px';

      if (a.status !== 'allowed') {
        const allowBtn = document.createElement('button');
        allowBtn.className = 'btn btn-primary btn-xs';
        allowBtn.type = 'button';
        allowBtn.textContent = '允许';
        allowBtn.addEventListener('click', async function () {
          await backend().ResolveSDKAppConsent(a.app_id, 'allowed');
          await refreshSDKState();
        });
        actions.appendChild(allowBtn);
      }
      const revokeBtn = document.createElement('button');
      revokeBtn.className = 'btn btn-danger btn-xs';
      revokeBtn.type = 'button';
      revokeBtn.textContent = '撤销';
      revokeBtn.addEventListener('click', async function () {
        await backend().RevokeSDKApp(a.app_id);
        await refreshSDKState();
        toast('已撤销应用授权并断开连接：' + a.app_id, false);
      });
      actions.appendChild(revokeBtn);

      head.appendChild(titleWrap);
      head.appendChild(actions);
      card.appendChild(head);
      box.appendChild(card);
    });
    updateNavBadge();
  }

  function renderEventCard(evt) {
    const p = parsePayload(evt.payload);
    const src = evt.source || {};
    const card = document.createElement('div');
    card.className = 'room-event-card';

    const head = document.createElement('div');
    head.className = 'room-event-head';
    const title = document.createElement('strong');
    title.textContent = p.title || p.join_prompt || evt.topic;
    const tag = document.createElement('span');
    tag.className = 'plugin-pill';
    tag.textContent = evt.topic;
    head.appendChild(title);
    head.appendChild(tag);
    card.appendChild(head);

    const meta = document.createElement('div');
    meta.className = 'room-event-meta';
    const parts = [];
    if (src.player_name) parts.push('来源：' + src.player_name);
    else if (src.app_name) parts.push('来源：' + src.app_name);
    const host = p.connect_host || src.virtual_ip || '';
    const port = p.connect_port || p.port || 0;
    const addr = host && port ? (host + ':' + port) : host;
    if (addr) parts.push('地址：' + addr);
    if (p.version) parts.push('版本：' + p.version);
    meta.textContent = parts.join(' · ') || ('事件 ID：' + (evt.event_id || '-'));
    card.appendChild(meta);

    const actRow = document.createElement('div');
    actRow.className = 'room-event-actions';
    if (addr) {
      const copyBtn = document.createElement('button');
      copyBtn.className = 'btn btn-primary btn-xs';
      copyBtn.type = 'button';
      copyBtn.textContent = '复制连接地址 ' + addr;
      copyBtn.addEventListener('click', function () {
        if (app() && typeof app().copyText === 'function') {
          app().copyText(addr, '游戏服务器地址');
        }
      });
      actRow.appendChild(copyBtn);
    }
    if (evt.event_id && src.peer_id && backend() && typeof backend().SendEventAck === 'function') {
      const joinAckBtn = document.createElement('button');
      joinAckBtn.className = 'btn btn-xs';
      joinAckBtn.type = 'button';
      joinAckBtn.textContent = '回执：准备加入';
      joinAckBtn.addEventListener('click', async function () {
        try {
          await backend().SendEventAck(evt.event_id, String(src.peer_id), 'accepted', '正在加入游戏');
          toast('已通知房主/发送方：准备加入', false);
        } catch (err) {
          toast('发送回执失败：' + (err && err.message ? err.message : err), true);
        }
      });
      actRow.appendChild(joinAckBtn);
    }
    if (actRow.children.length > 0) {
      card.appendChild(actRow);
    }
    return card;
  }

  function renderRoomEvents() {
    const banner = $('roomEventsBanner');
    const grid = $('roomEventsList');
    const feed = $('pluginsEventFeed');

    const visibleRoomEvents = roomEvents.filter(function (e) {
      return e && !e.deleted && e.topic && !e.topic.startsWith('system.');
    });

    if (banner && grid) {
      grid.innerHTML = '';
      if (!visibleRoomEvents.length) {
        banner.hidden = true;
      } else {
        banner.hidden = false;
        visibleRoomEvents.forEach(function (evt) {
          grid.appendChild(renderEventCard(evt));
        });
      }
    }

    if (feed) {
      feed.innerHTML = '';
      const combined = recentEvents.slice().reverse().slice(0, 12);
      if (!combined.length) {
        const empty = document.createElement('div');
        empty.className = 'muted';
        empty.style.fontSize = '12px';
        empty.textContent = '加入房间后，游戏开服通知、成员动态或外部机器人事件将实时显示在此处。';
        feed.appendChild(empty);
      } else {
        combined.forEach(function (evt) {
          feed.appendChild(renderEventCard(evt));
        });
      }
    }
  }

  async function refreshSDKState() {
    if (!backend() || typeof backend().SDKGatewayStatus !== 'function') return;
    try {
      const st = await backend().SDKGatewayStatus();
      sdkStatus = st || null;
      sdkApps = (st && Array.isArray(st.apps)) ? st.apps : [];
      pendingConsents = (st && Array.isArray(st.pending_consents)) ? st.pending_consents : [];
      roomEvents = (st && Array.isArray(st.retained_events)) ? st.retained_events : [];
      recentEvents = (st && Array.isArray(st.recent_events)) ? st.recent_events : [];
      renderSDKStatus();
      renderSDKApps();
      renderConsentBanner();
      renderRoomEvents();
    } catch (_) {}
  }

  function bindEvents() {
    if ($('importAudioPluginBtn')) {
      $('importAudioPluginBtn').addEventListener('click', async function () {
        try {
          const p = await backend().ImportAudioPluginZip();
          if (!p) return;
          await refreshAudioPlugins();
          await syncActiveAudioWorklet();
          toast('已导入音频插件：' + (p.manifest ? p.manifest.name : ''), false);
        } catch (err) {
          toast('导入音频插件失败：' + (err && err.message ? err.message : err), true);
        }
      });
    }
    if ($('openVoiceFromPluginsBtn')) {
      $('openVoiceFromPluginsBtn').addEventListener('click', function () {
        const btn = $('voiceQuickSettingsBtn') || $('voiceSettingsBtn');
        if (btn) btn.click();
      });
    }
    if ($('importWASIToolBtn')) {
      $('importWASIToolBtn').addEventListener('click', async function () {
        try {
          const t = await backend().ImportWASIToolZip();
          if (!t) return;
          await refreshWASITools();
          toast('已导入 WASI 工具：' + (t.manifest ? t.manifest.name : ''), false);
        } catch (err) {
          toast('导入 WASI 工具失败：' + (err && err.message ? err.message : err), true);
        }
      });
    }
    if ($('refreshPluginsBtn')) {
      $('refreshPluginsBtn').addEventListener('click', function () {
        refreshAll();
        toast('已刷新插件与 SDK 状态', false);
      });
    }
    if ($('openPluginsFromRoomBtn')) {
      $('openPluginsFromRoomBtn').addEventListener('click', function () {
        if (app() && typeof app().switchView === 'function') {
          app().switchView('plugins');
        }
      });
    }

    if ($('sdkEnabledToggle')) {
      $('sdkEnabledToggle').addEventListener('change', async function () {
        try {
          await backend().SetSDKGatewayEnabled($('sdkEnabledToggle').checked);
          await refreshSDKState();
        } catch (err) {
          toast('切换 SDK 网关失败：' + (err && err.message ? err.message : err), true);
        }
      });
    }
    if ($('sdkConsentToggle')) {
      $('sdkConsentToggle').addEventListener('change', async function () {
        try {
          await backend().SetSDKRequireConsent($('sdkConsentToggle').checked);
          await refreshSDKState();
        } catch (err) {
          toast('切换授权策略失败：' + (err && err.message ? err.message : err), true);
        }
      });
    }
    if ($('copySdkTokenBtn')) {
      $('copySdkTokenBtn').addEventListener('click', function () {
        if (sdkStatus && sdkStatus.token && app() && typeof app().copyText === 'function') {
          app().copyText(sdkStatus.token, '本地 SDK 会话 Token');
        }
      });
    }
    if ($('copySdkCurlBtn')) {
      $('copySdkCurlBtn').addEventListener('click', function () {
        if (!sdkStatus || !sdkStatus.http_base || !sdkStatus.token) return;
        const cmd = 'curl -sS -X POST "' + sdkStatus.http_base + '/events" -H "Authorization: Bearer ' + sdkStatus.token + '" -H "X-LP-App-ID: demo-game" -H "X-LP-App-Name: Demo Game" -H "Content-Type: application/json" -d \'{"topic":"game.server.started","retain_key":"main","ttl_sec":300,"payload":{"title":"开服测试","connect_host":"$self.virtual_ip","connect_port":25565}}\'';
        if (app() && typeof app().copyText === 'function') {
          app().copyText(cmd, '测试命令', '已复制本地 SDK 开服事件 curl 测试命令');
        }
      });
    }

    ['sdkConsentOnceBtn', 'sdkConsentAllowBtn', 'sdkConsentDenyBtn'].forEach(function (btnId) {
      const el = $(btnId);
      if (!el) return;
      el.addEventListener('click', async function () {
        const banner = $('sdkConsentBanner');
        const appID = banner ? banner.dataset.appId : '';
        if (!appID) return;
        const decision = btnId === 'sdkConsentAllowBtn' ? 'allowed' : (btnId === 'sdkConsentOnceBtn' ? 'once' : 'denied');
        try {
          await backend().ResolveSDKAppConsent(appID, decision);
          await refreshSDKState();
        } catch (err) {
          toast('处理授权失败：' + (err && err.message ? err.message : err), true);
        }
      });
    });

    if ($('toggleTestEventBtn')) {
      $('toggleTestEventBtn').addEventListener('click', function () {
        const form = $('testEventForm');
        if (form) form.hidden = !form.hidden;
      });
    }
    if ($('sendTestEventBtn')) {
      $('sendTestEventBtn').addEventListener('click', async function () {
        const topic = ($('testEventTopic') && $('testEventTopic').value.trim()) || 'game.server.started';
        const port = Number(($('testEventPort') && $('testEventPort').value) || 25565);
        const title = ($('testEventTitle') && $('testEventTitle').value.trim()) || '游戏服务器已开启';
        const payload = JSON.stringify({
          title: title,
          connect_host: '$self.virtual_ip',
          connect_port: port,
          join_prompt: title
        });
        try {
          await backend().PublishRoomEvent(topic, 'gui-test', payload, 300);
          toast('已发送房间事件：' + topic, false);
          await refreshSDKState();
        } catch (err) {
          toast('发送事件失败（请先进入房间）：' + (err && err.message ? err.message : err), true);
        }
      });
    }

    if (window.runtime && typeof window.runtime.EventsOn === 'function') {
      window.runtime.EventsOn('sdk:consent', function (req) {
        if (!req || !req.app_id) return;
        if (!pendingConsents.some((x) => x.app_id === req.app_id)) {
          pendingConsents.push(req);
          if (window.LPSound && typeof window.LPSound.offerReceived === 'function') {
            window.LPSound.offerReceived();
          }
        }
        renderConsentBanner();
      });
      window.runtime.EventsOn('sdk:apps', function (apps) {
        sdkApps = Array.isArray(apps) ? apps : [];
        renderSDKApps();
      });
      window.runtime.EventsOn('event:deliver', function (evt) {
        if (!evt) return;
        if (evt.retain_key) {
          roomEvents = roomEvents.filter((x) => !(x.topic === evt.topic && x.retain_key === evt.retain_key));
          if (!evt.deleted) roomEvents.unshift(evt);
        }
        if (!evt.deleted) {
          recentEvents.push(evt);
          if (recentEvents.length > 64) recentEvents = recentEvents.slice(-64);
        }
        renderRoomEvents();
      });
      window.runtime.EventsOn('event:ack', function (ack) {
        if (!ack) return;
        toast((ack.from_name || '队友') + ' 回执：' + (ack.message || ack.status), false);
      });
    }
  }

  async function refreshAll() {
    await Promise.all([
      refreshAudioPlugins(),
      refreshWASITools(),
      refreshSDKState()
    ]);
    await syncActiveAudioWorklet();
  }

  function safeInit() {
    if (initialized) return;
    initialized = true;
    bindEvents();
    refreshAll();
  }

  window.LPPluginsUI = {
    init: safeInit,
    refresh: refreshAll,
    onRoomStatusChange: function () {
      refreshSDKState();
    }
  };

  if (window.LPApp) {
    safeInit();
  }
})();
