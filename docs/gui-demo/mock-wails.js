// Interactive browser mock for the Wails v2 Go runtime used on the GitHub Pages
// live preview (docs/gui-preview.html -> gui-demo/index.html).
// This file lets the real cmd/gui/frontend/dist/ application run directly in any
// browser with realistic room, voice, shared shelf, and transfer state.
(function () {
  if (window.go && window.go.main && window.go.main.App) {
    return;
  }

  const listeners = {};
  window.runtime = {
    EventsOn: function (ev, cb) {
      (listeners[ev] = listeners[ev] || []).push(cb);
      return function () {
        const list = listeners[ev];
        if (!list) return;
        const idx = list.indexOf(cb);
        if (idx >= 0) list.splice(idx, 1);
      };
    },
    EventsOff: function (ev) {
      delete listeners[ev];
    },
    EventsEmit: function (ev, data) {
      (listeners[ev] || []).forEach((fn) => {
        try { fn(data); } catch (_) {}
      });
    },
  };

  function emit(ev, data) {
    window.runtime.EventsEmit(ev, data);
  }

  // Provide realistic demo audio devices in the browser docs preview when real devices aren't exposed.
  (function installPreviewAudioDevices() {
    const demoDevices = [
      { deviceId: 'demo-mic-1', kind: 'audioinput', label: 'HyperX QuadCast S (USB 麦克风)', groupId: 'g1' },
      { deviceId: 'demo-mic-2', kind: 'audioinput', label: 'AirPods Pro Hands-Free', groupId: 'g2' },
      { deviceId: 'demo-out-1', kind: 'audiooutput', label: 'HyperX Cloud II Wireless 耳机', groupId: 'g1' },
      { deviceId: 'demo-out-2', kind: 'audiooutput', label: 'Realtek(R) Audio 桌面音箱', groupId: 'g3' },
      { deviceId: 'demo-out-3', kind: 'audiooutput', label: 'HDMI 显示器音频', groupId: 'g4' },
    ];
    try {
      if (!navigator.mediaDevices) {
        Object.defineProperty(navigator, 'mediaDevices', {
          configurable: true,
          value: {
            enumerateDevices: async () => demoDevices,
            addEventListener: () => {},
          },
        });
      } else {
        const origEnum = navigator.mediaDevices.enumerateDevices
          ? navigator.mediaDevices.enumerateDevices.bind(navigator.mediaDevices)
          : null;
        navigator.mediaDevices.enumerateDevices = async function () {
          if (origEnum) {
            try {
              const real = await origEnum();
              if (Array.isArray(real) && real.some((d) => d && d.label)) {
                return real;
              }
            } catch (_) {}
          }
          return demoDevices;
        };
      }
      const ACtx = window.AudioContext || window.webkitAudioContext;
      if (ACtx && ACtx.prototype && typeof ACtx.prototype.setSinkId === 'function') {
        const origSink = ACtx.prototype.setSinkId;
        ACtx.prototype.setSinkId = function (id) {
          if (typeof id === 'string' && id.indexOf('demo-') === 0) {
            return Promise.resolve();
          }
          return origSink.call(this, id);
        };
      }
    } catch (_) {}
  })();

  const DEMO_INVITE =
    'LP1-eyJzIjoid3NzOi8vcGFydHkuZXhhbXBsZS5jb206ODQ0My93cyIsInIiOiI4ODQ4IiwicCI6IiIsImciOiJNaW5lY3JhZnQifQ';

  let voiceSettings = {
    input_mode: 'vad',
    vad_threshold: 0.025,
    ptt_hotkey: 'V',
    aec_enabled: true,
    denoise_enabled: true,
    denoise_mode: 'ai',
    agc_enabled: true,
    bitrate_kbps: 64,
    route_preference: 'auto',
    loopback_test: false,
  };

  let curStatus = makeRoomStatus();
  let voiceSnap = makeRoomVoice();
  let members = makeMembers();
  let shelf = makeShelf();
  let transfers = makeTransfers();
  let shortcuts = [
    {
      peer_id: '102',
      player_name: 'Kira',
      virtual_ip: '10.10.0.2',
      state: 'direct_active',
      path_kind: 'LAN',
      path_label: 'LAN 直连',
      rtt_ms: 2,
    },
  ];
  let seqId = 10;

  function makeRoomStatus() {
    return {
      running: true,
      role: 'host',
      is_owner: true,
      owner_peer_id: '101',
      topology_mode: 'star',
      hub_peer_id: '101',
      room_code: '8848',
      invite_code: DEMO_INVITE,
      assigned_ip: '10.10.0.1',
      host_ip: '10.10.0.1',
      peer_id: '101',
      signaling_state: 'connected',
      message: '房主 HUB 运行中（在线预览模式）',
    };
  }

  function makeRoomVoice() {
    const forceVPS = voiceSettings.route_preference === 'force_vps' || voiceSettings.route_preference === 'vps';
    return {
      connected: true,
      channel_id: '8848',
      channel_title: '房间 #8848 语音',
      muted: false,
      deafened: false,
      local_speaking: true,
      local_level: 0.24,
      ptt_supported: true,
      local_preview_only: false,
      active_codec: 'opus_48k',
      denoiser_engine: voiceSettings.denoise_enabled ? 'deepfilternet3' : 'off',
      route_badge: forceVPS
        ? {
            mode: 'vps_sfu',
            label: 'VPS SFU 兜底',
            detail: '强制经 VPS 加密转发（E2EE 密文）',
            rtt_ms: 26,
            loss_pct: 0,
          }
        : {
            mode: 'host_p2p',
            label: '房主直连 SFU',
            detail: '走房主虚拟网直连转发，零 VPS 流量',
            rtt_ms: 11,
            loss_pct: 0,
          },
      peers: [
        {
          peer_id: '102',
          player_name: 'Kira',
          speaking: true,
          muted: false,
          deafened: false,
          local_muted: false,
          gain: 1.0,
          is_host: false,
        },
        {
          peer_id: '103',
          player_name: 'Neko',
          speaking: false,
          muted: true,
          deafened: false,
          local_muted: false,
          gain: 0.85,
          is_host: false,
        },
      ],
    };
  }

  function makeStandbyVoice() {
    return {
      connected: false,
      local_preview_only: false,
      muted: false,
      deafened: false,
      route_badge: { mode: 'disconnected', label: '未连接语音' },
      peers: [],
    };
  }

  function makeMembers() {
    return [
      {
        peer_id: '101',
        player_name: 'Alice',
        role: 'host',
        is_owner: true,
        is_hub: true,
        virtual_ip: '10.10.0.1',
        online: true,
        is_self: true,
        network_label: 'IPv6 + Cone',
        network_tier: 'public',
        path_kind: '本机 HUB',
        path_tier: 'hub',
        has_rtt: false,
      },
      {
        peer_id: '102',
        player_name: 'Kira',
        role: 'guest',
        virtual_ip: '10.10.0.2',
        online: true,
        is_self: false,
        network_label: 'IPv6 + Cone',
        network_tier: 'good',
        path_kind: 'IPv6 直连',
        path_tier: 'v6',
        has_rtt: true,
        rtt_ms: 11.4,
        has_jitter: true,
        jitter_ms: 1.2,
        tx_bps: 420000,
        rx_bps: 185000,
        tx_bytes: 5200000,
        rx_bytes: 2100000,
        direct_pct: 100,
      },
      {
        peer_id: '103',
        player_name: 'Neko',
        role: 'guest',
        virtual_ip: '10.10.0.3',
        online: true,
        is_self: false,
        network_label: '线性对称 NAT',
        network_tier: 'warn',
        path_kind: 'IPv4 P2P',
        path_tier: 'v4',
        punch_strategy: 'PortPredict',
        has_rtt: true,
        rtt_ms: 28.6,
        has_jitter: true,
        jitter_ms: 3.1,
        tx_bps: 92000,
        rx_bps: 64000,
        tx_bytes: 1200000,
        rx_bytes: 900000,
        direct_pct: 98,
      },
      {
        peer_id: '104',
        player_name: 'Tablet-Android',
        role: 'guest',
        virtual_ip: '10.10.0.4',
        online: true,
        is_self: false,
        network_label: '随机对称 NAT',
        network_tier: 'hard',
        path_kind: 'VPS 中继',
        path_tier: 'relay',
        has_rtt: true,
        rtt_ms: 52.0,
        has_jitter: true,
        jitter_ms: 4.5,
        tx_bps: 12000,
        rx_bps: 18000,
        tx_bytes: 340000,
        rx_bytes: 410000,
        direct_pct: 0,
      },
    ];
  }

  function makeShelf() {
    return {
      host_only: false,
      items: [
        {
          share_id: 's1',
          name: 'Create-Modpack-v2.4',
          category: 'modpack',
          kind: 'directory',
          total_bytes: 642000000,
          file_count: 148,
          owner_peer_id: '101',
          owner_name: 'Alice',
          owner_online: true,
          note: '新增机械动力 0.5.1 + 光影整合包',
        },
        {
          share_id: 's2',
          name: 'Friday-World-Save',
          category: 'save',
          kind: 'directory',
          total_bytes: 128000000,
          file_count: 42,
          owner_peer_id: '102',
          owner_name: 'Kira',
          owner_online: true,
          note: '上周五进度备份',
        },
      ],
    };
  }

  function makeTransfers() {
    return [
      {
        transfer_id: 't1',
        direction: 'receive',
        mode: 'shelf',
        name: 'Create-Modpack-v2.4',
        peer_name: 'Kira',
        route: 'shortcut_direct',
        path_badge: '临时直连',
        state: 'transferring',
        total_bytes: 642000000,
        transferred_bytes: 398000000,
        skipped_bytes: 120000000,
        bytes_per_sec: 42500000,
        eta_seconds: 3,
      },
    ];
  }

  const demoRooms = [
    {
      room_code: '8848',
      game: 'Minecraft',
      title: '机械动力开荒服',
      host_name: 'Alice',
      player_count: 4,
      max_players: 16,
      game_port: 25565,
      has_password: false,
    },
    {
      room_code: '2077',
      game: 'CS2',
      title: '周末练枪自定义图',
      host_name: 'Kira',
      player_count: 6,
      max_players: 10,
      game_port: 27015,
      has_password: true,
    },
  ];

  const demoNetwork = {
    relay: 'party.example.com:3478',
    nat_type: 'cone',
    nat_label: 'Cone NAT',
    ipv4: {
      reachable: true,
      rtt_ms: 24.1,
      local: '192.168.1.10:51820',
      observed: '112.1.2.3:51820',
      result: '可达',
    },
    ipv6: {
      reachable: true,
      rtt_ms: 19.8,
      local: '[240e::1]:51820',
      observed: '[240e::1]:51820',
      result: '可达',
    },
    preference: 'IPv6 4-over-6 直连优先',
  };

  // Seed a demo server URL in fresh preview sessions so lobby mode connects immediately.
  try {
    if (!localStorage.getItem('lanparty.serverUrl')) {
      localStorage.setItem('lanparty.serverUrl', 'wss://party.example.com:8443/ws');
    }
    if (!localStorage.getItem('lanparty.playerName')) {
      localStorage.setItem('lanparty.playerName', 'Alice');
    }
  } catch (_) {}

  function setPreviewMode(mode) {
    if (mode === 'lobby') {
      curStatus = { running: false };
      voiceSnap = makeStandbyVoice();
      const srvInput = document.getElementById('serverUrl');
      if (srvInput && !srvInput.value) srvInput.value = 'wss://party.example.com:8443/ws';
      emit('agent:state', curStatus);
      emit('voice:state', voiceSnap);
      setTimeout(() => {
        const reconnectBtn = document.getElementById('reconnectNodeBtn');
        if (reconnectBtn) reconnectBtn.click();
        if (window.LPVoiceUI && typeof window.LPVoiceUI.refreshLobbyChannels === 'function') {
          window.LPVoiceUI.refreshLobbyChannels();
        }
      }, 40);
      return;
    }
    curStatus = makeRoomStatus();
    voiceSnap = makeRoomVoice();
    emit('agent:state', curStatus);
    emit('agent:members', members);
    emit('voice:state', voiceSnap);
    emit('shelf:sync', shelf);
    emit('transfer:list', transfers);
    emit('shortcut:list', shortcuts);
  }

  window.__setPreviewMode = setPreviewMode;
  window.__simulateDrop = function () {
    if (!curStatus.running) setPreviewMode('room');
    emit('app:file-drop', {
      paths: ['D:\\Games\\Minecraft\\Create-Modpack-v2.5'],
    });
  };
  window.__simulateCloseGuard = function () {
    emit('app:confirm-close', {
      in_room: curStatus.running,
      room_code: curStatus.room_code || '8848',
      role: curStatus.role || 'host',
      in_voice: voiceSnap.connected,
      voice_channel: voiceSnap.channel_title || '房间 #8848 语音',
      active_transfers: transfers.filter((t) => t.state === 'transferring').length,
      tray_available: true,
    });
  };

  window.addEventListener('message', (ev) => {
    const msg = ev && ev.data;
    if (!msg || typeof msg !== 'object') return;
    if (msg.type === 'lp-preview-mode') {
      setPreviewMode(msg.mode === 'lobby' ? 'lobby' : 'room');
    } else if (msg.type === 'lp-preview-drop') {
      window.__simulateDrop();
    } else if (msg.type === 'lp-preview-guard') {
      window.__simulateCloseGuard();
    } else if (msg.type === 'lp-preview-theme' && (msg.theme === 'dark' || msg.theme === 'light')) {
      document.documentElement.setAttribute('data-theme', msg.theme);
      try { localStorage.setItem('lanparty.theme', msg.theme); } catch (_) {}
    }
  });

  window.go = {
    main: {
      App: {
        Status: async () => curStatus,
        Members: async () => (curStatus.running ? members : []),
        Version: async () => 'v0.4.1-preview',
        Preflight: async () => ({
          platform: 'windows',
          ready: true,
          is_elevated: true,
          wintun_found: true,
          warnings: [],
        }),
        CheckUpdate: async () => ({
          current_version: 'v0.4.1-preview',
          latest_version: 'v0.4.1',
          has_update: false,
          release_url: 'https://github.com/ljyloi/lanparty/releases/latest',
          asset_name: 'LANParty-Setup-windows-amd64.exe',
          source: 'github',
          mirror_ready: true,
          can_auto_apply: true,
        }),
        OpenReleaseURL: async () => {},
        GenerateRoomCode: async () => String(Math.floor(1000 + Math.random() * 9000)),
        ParseInvite: async (code) => ({
          server_url: 'wss://party.example.com:8443/ws',
          room_code: '8848',
          game: 'Minecraft',
          raw: code,
        }),
        ConnectSignaling: async () => ({
          server_url: 'wss://party.example.com:8443/ws',
          connected: true,
          latency_ms: 24,
          rooms: demoRooms,
          network: demoNetwork,
        }),
        ListRooms: async () => demoRooms,
        CheckNetwork: async () => demoNetwork,
        StartAgent: async () => {
          setPreviewMode('room');
          return curStatus;
        },
        StopAgent: async () => {
          setPreviewMode('lobby');
        },
        ForceQuit: async () => {
          emit('agent:log', '[preview] 在线预览模式不会退出浏览器窗口');
        },
        TrayAvailable: async () => true,
        SetCloseToTray: async () => {},
        HideToTray: async () => {
          emit('agent:log', '[preview] 在真实桌面端中，窗口会隐藏到系统托盘继续后台挂机');
          return true;
        },
        ShowWindow: async () => {},
        MinimiseWindow: async () => {},
        ExportDiagnostics: async () => 'LANParty Diagnostics Preview OK (IPv6 4-over-6 + Cone NAT)',
        PingMember: async (peerID) => {
          const m = members.find((x) => String(x.peer_id) === String(peerID));
          const base = m && m.rtt_ms ? m.rtt_ms : 14.2;
          return {
            target_ip: m ? m.virtual_ip : '10.10.0.2',
            sent: 4,
            received: 4,
            loss_pct: 0,
            min_ms: +(base - 0.8).toFixed(1),
            avg_ms: +base.toFixed(1),
            max_ms: +(base + 1.1).toFixed(1),
            jitter_ms: +(m && m.jitter_ms ? m.jitter_ms : 1.1).toFixed(1),
          };
        },
        SetRoomTopology: async (mode, hubPeerID) => {
          const nextMode = mode === 'mesh' ? 'mesh' : 'star';
          const nextHub = nextMode === 'mesh' ? '' : (hubPeerID || curStatus.hub_peer_id || '101');
          curStatus = Object.assign({}, curStatus, {
            topology_mode: nextMode,
            hub_peer_id: nextHub,
          });
          members = members.map((m) => Object.assign({}, m, { is_hub: nextMode === 'star' && String(m.peer_id) === String(nextHub) }));
          emit('agent:status', curStatus);
          emit('agent:members', members);
          return curStatus;
        },
        TransferRoomOwner: async (peerID) => {
          const targetID = String(peerID || '');
          curStatus = Object.assign({}, curStatus, {
            is_owner: targetID === String(curStatus.peer_id),
            owner_peer_id: targetID,
          });
          members = members.map((m) => Object.assign({}, m, { is_owner: String(m.peer_id) === targetID }));
          emit('agent:status', curStatus);
          emit('agent:members', members);
          return curStatus;
        },
        VoiceState: async () => voiceSnap,
        VoiceSettings: async () => voiceSettings,
        VoiceAudioBridgeURL: async () => '',
        SetVoiceExternalDenoiseKind: async () => {},
        SetVoiceSettings: async (next) => {
          voiceSettings = Object.assign({}, voiceSettings, next || {}, { bitrate_kbps: 64 });
          if (voiceSnap.connected) voiceSnap = makeRoomVoice();
          emit('voice:state', voiceSnap);
          return voiceSnap;
        },
        SetVoiceRoutePreference: async (pref) => {
          voiceSettings.route_preference = pref || 'auto';
          if (voiceSnap.connected) voiceSnap = makeRoomVoice();
          emit('voice:state', voiceSnap);
          return voiceSnap;
        },
        SetVoiceMuted: async (m) => {
          voiceSnap.muted = !!m;
          emit('voice:state', voiceSnap);
          return voiceSnap;
        },
        SetVoiceDeafened: async (d) => {
          voiceSnap.deafened = !!d;
          if (voiceSnap.deafened) voiceSnap.muted = true;
          emit('voice:state', voiceSnap);
          return voiceSnap;
        },
        SetVoicePTTPressed: async () => {},
        SetVoicePeerVolume: async (peerID, gain, localMuted) => {
          const p = (voiceSnap.peers || []).find((x) => String(x.peer_id) === String(peerID));
          if (p) {
            if (typeof gain === 'number') p.gain = gain;
            if (typeof localMuted === 'boolean') p.local_muted = localMuted;
          }
          emit('voice:state', voiceSnap);
        },
        JoinVoiceChannel: async (req) => {
          voiceSnap = makeRoomVoice();
          if (req && req.channel_id) {
            voiceSnap.channel_id = req.channel_id;
            voiceSnap.channel_title =
              req.channel_id === 'lobby:general' ? '开黑总大厅' : `房间 #${req.channel_id} 语音`;
          }
          emit('voice:state', voiceSnap);
          return voiceSnap;
        },
        LeaveVoiceChannel: async () => {
          voiceSnap = makeStandbyVoice();
          emit('voice:state', voiceSnap);
          return voiceSnap;
        },
        ListVoiceChannels: async () => [
          {
            channel_id: 'lobby:general',
            title: '开黑总大厅',
            active_hub: 'vps',
            member_count: 2,
            max_members: 32,
            members: ['Alice', 'Kira'],
          },
          {
            channel_id: '8848',
            title: '房间 #8848 语音',
            room_code: '8848',
            active_hub: 'host',
            member_count: 3,
            max_members: 16,
            members: ['Alice', 'Kira', 'Neko'],
          },
        ],
        ListShelf: async () => shelf,
        ActiveTransfers: async () => transfers,
        ActiveShelfDownloads: async () => [],
        PendingTransferOffers: async () => [],
        ActiveShortcuts: async () => shortcuts,
        DefaultDownloadDir: async () => 'C:\\Users\\Player\\Downloads\\LANParty',
        PickFileOrDir: async (isDir) =>
          isDir ? 'D:\\Games\\Minecraft\\Create-Modpack-v2.5' : 'D:\\Saves\\Friday-Save.zip',
        PickSaveDirectory: async () => 'C:\\Users\\Player\\Downloads\\LANParty',
        InspectDropPath: async (rawPath) => {
          const name = String(rawPath || 'Create-Modpack-v2.5').split(/[\\/]/).pop() || 'Create-Modpack-v2.5';
          const isDir = !/\.[a-z0-9]{1,5}$/i.test(name);
          return {
            path: rawPath,
            name,
            is_dir: isDir,
            total_bytes: isDir ? 528000000 : 84200000,
            file_count: isDir ? 96 : 1,
          };
        },
        PublishToShelf: async (req) => {
          const id = 's' + ++seqId;
          const item = {
            share_id: id,
            name: (req && req.name) || 'New-Share-Pack',
            category: (req && req.category) || 'modpack',
            kind: 'directory',
            total_bytes: 528000000,
            file_count: 96,
            owner_peer_id: '101',
            owner_name: 'Alice',
            owner_online: true,
            note: (req && req.note) || '通过拖拽上架到共享架',
          };
          shelf.items = [item].concat(shelf.items);
          emit('shelf:sync', shelf);
          return item;
        },
        UnpublishFromShelf: async (shareID) => {
          shelf.items = shelf.items.filter((x) => x.share_id !== shareID);
          emit('shelf:sync', shelf);
        },
        SetShelfHostOnly: async (hostOnly) => {
          shelf.host_only = !!hostOnly;
          emit('shelf:sync', shelf);
        },
        DownloadFromShelf: async (shareID) => {
          const item = shelf.items.find((x) => x.share_id === shareID);
          const tr = {
            transfer_id: 't' + ++seqId,
            direction: 'receive',
            mode: 'shelf',
            name: item ? item.name : shareID,
            peer_name: item ? item.owner_name : 'Kira',
            route: 'shortcut_direct',
            path_badge: '临时直连',
            state: 'transferring',
            total_bytes: item ? item.total_bytes : 128000000,
            transferred_bytes: item ? Math.floor(item.total_bytes * 0.45) : 56000000,
            skipped_bytes: 0,
            bytes_per_sec: 38400000,
            eta_seconds: 2,
          };
          transfers = [tr].concat(transfers);
          emit('transfer:list', transfers);
          return tr.transfer_id;
        },
        SendFileToPeer: async (peerID) => {
          const m = members.find((x) => String(x.peer_id) === String(peerID));
          const tr = {
            transfer_id: 't' + ++seqId,
            direction: 'send',
            mode: 'direct',
            name: 'Friday-Save.zip',
            peer_name: m ? m.player_name : 'Kira',
            route: 'hub_direct',
            path_badge: 'IPv6 直连',
            state: 'transferring',
            total_bytes: 84200000,
            transferred_bytes: 42100000,
            skipped_bytes: 0,
            bytes_per_sec: 31200000,
            eta_seconds: 1,
          };
          transfers = [tr].concat(transfers);
          emit('transfer:list', transfers);
          return tr.transfer_id;
        },
        RespondTransferOffer: async () => {},
        RespondShelfPull: async () => {},
        PauseTransfer: async () => {},
        ResumeTransfer: async () => {},
        CancelTransfer: async (id) => {
          transfers = transfers.filter((x) => x.transfer_id !== id);
          emit('transfer:list', transfers);
        },
        ClearCompletedTransfers: async () => {
          transfers = transfers.filter((x) => x.state !== 'completed');
          emit('transfer:list', transfers);
        },
        SetTransferRateLimit: async () => {},
        OpenTransferFolder: async () => {},
        GetLocalConfig: async () => ({
          server_url: 'wss://party.example.com:8443/ws',
          player_name: 'HostPlayer',
        }),
        SaveLocalConfig: async () => {},
        BuildNodeShareCode: async (name, serverURL) => {
          const code = 'LPN1-eyJuIjoiRGVtbyIsInMiOiJ3c3M6Ly9wYXJ0eS5leGFtcGxlLmNvbTo4NDQzL3dzIn0';
          return {
            kind: 'setup',
            code: code,
            deep_link: 'lanparty://setup/' + code,
            web_link: 'https://ljyloi.github.io/lanparty/go.html#setup=' + encodeURIComponent(code),
          };
        },
        ParseNodeShareCode: async () => ({
          n: 'Demo VPS',
          s: 'wss://party.example.com:8443/ws',
        }),
        BuildInviteShareLinks: async (inviteCode) => ({
          kind: 'join',
          code: inviteCode || DEMO_INVITE,
          deep_link: 'lanparty://join/' + encodeURIComponent(inviteCode || DEMO_INVITE),
          web_link: 'https://ljyloi.github.io/lanparty/go.html#join=' + encodeURIComponent(inviteCode || DEMO_INVITE),
        }),
        GetPendingDeepLink: async () => null,
        LocalAPIDiscoveryPath: async () => '~/.config/LANParty/ipc.json',
        DownloadAndApplyUpdate: async () => ({
          version: 'v0.5.0',
          asset_name: 'LANParty-Setup-windows-amd64.exe',
          source: 'vps_mirror',
          will_quit: false,
          message: '预览模式：已模拟 SHA-256 校验通过并准备安装 v0.5.0',
        }),
        StreamCapabilities: async () => ({
          os: 'windows',
          native_capture: true,
          process_audio_loopback: true,
          hardware_encoders: ['av1', 'hevc', 'h264', 'synthetic'],
          encoder_label: '硬件编码 · NVIDIA AV1 / HEVC / H.264 MFT',
        }),
        ListStreamSources: async () => [
          {
            id: 'monitor:0:0:0:2560:1440',
            kind: 'monitor',
            title: '显示器 1（主屏）',
            width: 2560,
            height: 1440,
            is_primary: true,
          },
          {
            id: 'monitor:1:2560:0:1920:1080',
            kind: 'monitor',
            title: '显示器 2',
            width: 1920,
            height: 1080,
            is_primary: false,
          },
          {
            id: 'window:197420',
            kind: 'window',
            title: "Sid Meier's Civilization VI (DX12)",
            process_name: 'CivilizationVI_DX12.exe',
            pid: 14820,
            width: 1920,
            height: 1080,
          },
          {
            id: 'window:264108',
            kind: 'window',
            title: 'Minecraft* 1.21.4 - 多人游戏',
            process_name: 'javaw.exe',
            pid: 22190,
            width: 1920,
            height: 1080,
          },
          {
            id: 'synthetic',
            kind: 'synthetic',
            title: 'Stage-1 联调测试画面（无显卡依赖）',
            width: 1280,
            height: 720,
          },
        ],
        StreamBridgeInfo: async () => ({ url: 'demo://synthetic' }),
        StreamState: async () => getDemoStreamState(),
        StartLiveStream: async (req) => {
          demoStreamState = makeDemoBroadcastState(req || {});
          emit('stream:state', demoStreamState);
        },
        StopLiveStream: async () => {
          demoStreamState = {
            room_active: false,
            mode: 'idle',
            local_peer_id: 101,
            allow_relay: demoStreamAllowRelay,
            upload_budget_mbps: demoStreamBudgetMbps,
          };
          emit('stream:state', demoStreamState);
        },
        WatchLiveStream: async () => {
          if (!demoStreamState.room_active) {
            demoStreamState = makeDemoWatchState();
          } else {
            demoStreamState.mode = demoStreamAllowRelay ? 'relaying' : 'watching';
          }
          emit('stream:state', demoStreamState);
        },
        LeaveLiveStream: async () => {
          if (demoStreamState.room_active && demoStreamState.mode !== 'broadcasting') {
            demoStreamState = Object.assign({}, demoStreamState, { mode: 'idle' });
            emit('stream:state', demoStreamState);
          }
        },
        SetStreamPrefs: async (allowRelay, uploadBudgetMbps) => {
          demoStreamAllowRelay = !!allowRelay;
          demoStreamBudgetMbps = Number(uploadBudgetMbps);
          demoStreamState = Object.assign({}, demoStreamState, {
            allow_relay: demoStreamAllowRelay,
            upload_budget_mbps: demoStreamBudgetMbps,
          });
          emit('stream:state', demoStreamState);
        },
        SetStreamDecoders: async () => {},
        SetStreamWindowVisible: async (visible) => {
          if (demoStreamState.mode === 'watching' || demoStreamState.mode === 'relaying') {
            demoStreamState = Object.assign({}, demoStreamState, { paused_by_background: !visible });
            emit('stream:state', demoStreamState);
          }
        },
      },
    },
  };

  let demoStreamAllowRelay = true;
  let demoStreamBudgetMbps = 12;
  let demoStreamState = {
    room_active: false,
    mode: 'idle',
    local_peer_id: 101,
    allow_relay: true,
    upload_budget_mbps: 12,
  };

  function getDemoStreamState() {
    return demoStreamState;
  }

  function makeDemoBroadcastState(req) {
    const width = Number(req.width) || 1280;
    const height = Number(req.height) || 720;
    const fps = Number(req.fps) || 30;
    const bitrateKbps = Number(req.bitrate_kbps) || 2500;
    const budget = typeof req.upload_budget_mbps === 'number' ? req.upload_budget_mbps : demoStreamBudgetMbps;
    demoStreamBudgetMbps = budget;
    const title = (req.title && req.title.trim()) || 'HostPlayer 的游戏画面';
    const codec = (req.codec && String(req.codec).trim()) || 'h264';
    return {
      room_active: true,
      mode: 'broadcasting',
      local_peer_id: 101,
      local_port: 48200,
      depth: 0,
      codec: codec,
      decode_hint: codec === 'synthetic' ? 'synthetic' : 'hw',
      width: width,
      height: height,
      fps: fps,
      target_bitrate_kbps: bitrateKbps,
      send_kbps: Math.round(bitrateKbps * 1.95),
      recv_kbps: 0,
      relay_mbps: 0,
      loss_percent: 0.0,
      rtt_ms: 14,
      allow_relay: demoStreamAllowRelay,
      upload_budget_mbps: demoStreamBudgetMbps,
      children: [
        { peer_id: 102, player_name: 'Kira', virtual_ip: '10.10.0.2', stream_port: 48200 },
        { peer_id: 103, player_name: 'Moko', virtual_ip: '10.10.0.3', stream_port: 48200 },
      ],
      stream: {
        stream_id: 'demo-stream-1',
        streamer_peer_id: 101,
        streamer_name: 'HostPlayer',
        streamer_virtual_ip: '10.10.0.1',
        stream_port: 48200,
        title: title,
        codec: codec,
        width: width,
        height: height,
        fps: fps,
        bitrate_kbps: bitrateKbps,
        upload_budget_mbps: demoStreamBudgetMbps,
        audio_enabled: !!req.audio_enabled,
        viewer_count: 3,
      },
      topology: {
        room_code: '8848',
        stream_id: 'demo-stream-1',
        version: 2,
        active: true,
        negotiated_codec: codec,
        nodes: [
          {
            peer_id: 101,
            player_name: 'HostPlayer',
            virtual_ip: '10.10.0.1',
            depth: 0,
            children: [
              { peer_id: 102, player_name: 'Kira', virtual_ip: '10.10.0.2', stream_port: 48200 },
              { peer_id: 103, player_name: 'Moko', virtual_ip: '10.10.0.3', stream_port: 48200 },
            ],
          },
          {
            peer_id: 102,
            player_name: 'Kira',
            virtual_ip: '10.10.0.2',
            depth: 1,
            parent_peer_id: 101,
            children: [
              { peer_id: 104, player_name: 'Neo', virtual_ip: '10.10.0.4', stream_port: 48200 },
            ],
          },
          {
            peer_id: 103,
            player_name: 'Moko',
            virtual_ip: '10.10.0.3',
            depth: 1,
            parent_peer_id: 101,
          },
          {
            peer_id: 104,
            player_name: 'Neo',
            virtual_ip: '10.10.0.4',
            depth: 2,
            parent_peer_id: 102,
          },
        ],
      },
    };
  }

  function makeDemoWatchState() {
    const s = makeDemoBroadcastState({ title: 'Kira 的游戏画面' });
    s.mode = demoStreamAllowRelay ? 'relaying' : 'watching';
    s.depth = 1;
    s.parent_peer_id = 102;
    s.parent_name = 'Kira';
    s.parent_path_label = 'LAN 直连';
    s.recv_kbps = 2480;
    s.relay_mbps = demoStreamAllowRelay ? 2.5 : 0;
    return s;
  }
})();
