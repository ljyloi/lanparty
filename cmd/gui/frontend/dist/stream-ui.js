// In-room game live stream UI & universal canvas/WebCodecs player.
// Talks to Go Wails bindings (cmd/gui/stream_bridge.go) and receives live frames over
// the authenticated loopback WebSocket bridge (or demo synthetic renderer in docs preview).
(function () {
  const $ = (id) => document.getElementById(id);

  let latestState = {
    room_active: false,
    mode: 'idle',
    allow_relay: true,
    upload_budget_mbps: 12,
  };
  let selectedPreset = { width: 1280, height: 720, fps: 30, bitrate_kbps: 2500 };
  let streamWS = null;
  let streamWSUrl = '';
  let bridgeEpoch = 0;
  let demoRaf = 0;
  let demoFrameSeq = 0;
  let probedCodecs = { hw: ['h264'], sw: ['h264'] };
  let webDecoder = null;
  let webDecoderCodec = '';
  let waitingForKeyframe = true;
  let preferSoftwareDecode = false;
  let decoderErrorText = '';
  let decoderFailedCodec = '';
  let decodedFramesForCodec = 0;
  let consecutiveDecodeErrors = 0;
  let lastVideoFrameID = 0;
  let activeStreamID = '';
  let activePlayerMode = 'idle';
  let wsReconnectTimer = 0;
  let startSubmitting = false;
  let streamUIInitialized = false;
  let streamEventsBound = false;
  let canvasCtx = null;
  let lastRawTsUs = -1;
  let tsWrapEpoch = 0;

  // Stage 2/3 capture source & platform capabilities state.
  let platformCaps = null;
  let captureSources = [];
  let selectedSource = null;
  let preferredNativeCodec = 'auto';
  let refreshReqSeq = 0;

  // Stage 2 low-latency WebAudio stereo game-audio playback state.
  let audioCtx = null;
  let audioGain = null;
  let audioMuted = false;
  let audioVolume = 0.85;
  let nextAudioTime = 0;

  function appApi() {
    return (window.go && window.go.main && window.go.main.App) || null;
  }

  function showToastMsg(msg, isError) {
    if (window.LPApp && typeof window.LPApp.showToast === 'function') {
      window.LPApp.showToast(msg, !!isError);
      return;
    }
    const toast = $('toast');
    if (!toast) return;
    toast.textContent = msg;
    toast.classList.toggle('ok', !isError);
    toast.hidden = false;
    clearTimeout(toast._streamTimer);
    toast._streamTimer = setTimeout(() => {
      toast.hidden = true;
    }, 2600);
  }

  function esc(str) {
    return String(str == null ? '' : str)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;');
  }

  function hasExpectedBitstreamFormat(item, res) {
    if (!res || !res.supported) return false;
    if (item.hevc && (!res.config || !res.config.hevc || res.config.hevc.format !== 'annexb')) {
      return false;
    }
    if (item.avc && (!res.config || !res.config.avc || res.config.avc.format !== 'annexb')) {
      return false;
    }
    return true;
  }

  async function probePowerEfficientHW(codecStr, mime) {
    if (!navigator.mediaCapabilities || typeof navigator.mediaCapabilities.decodingInfo !== 'function') {
      return null;
    }
    try {
      const info = await navigator.mediaCapabilities.decodingInfo({
        type: 'file',
        video: {
          contentType: `${mime}; codecs="${codecStr}"`,
          width: 1920,
          height: 1080,
          bitrate: 6000000,
          framerate: 60,
        },
      });
      if (info && info.supported) {
        return !!info.powerEfficient;
      }
    } catch (_) {}
    return null;
  }

  async function probeWebCodecsSupport() {
    const hw = [];
    const sw = [];
    // Use 1080p60-capable level strings matching Windows MF & Apple VideoToolbox output profiles.
    const tests = [
      { id: 'av1', codec: 'av01.0.09M.08', mime: 'video/mp4' },
      { id: 'hevc', codec: 'hev1.1.6.L123.B0', mime: 'video/mp4', hevc: { format: 'annexb' } },
      { id: 'h264', codec: 'avc1.4D002A', mime: 'video/mp4', avc: { format: 'annexb' } },
    ];
    if (typeof window.VideoDecoder === 'function' && typeof window.VideoDecoder.isConfigSupported === 'function') {
      for (const item of tests) {
        const base = { codec: item.codec, optimizeForLatency: true };
        if (item.avc) base.avc = item.avc;
        if (item.hevc) base.hevc = item.hevc;
        let hwSupported = false;
        try {
          const hwRes = await window.VideoDecoder.isConfigSupported(
            Object.assign({}, base, { hardwareAcceleration: 'prefer-hardware' })
          );
          if (hasExpectedBitstreamFormat(item, hwRes)) {
            const powerEff = await probePowerEfficientHW(item.codec, item.mime);
            // If MediaCapabilities explicitly says powerEfficient=false (e.g. SW dav1d), treat as SW instead of HW.
            hwSupported = powerEff !== false;
          }
        } catch (_) {}
        if (hwSupported) hw.push(item.id);
        try {
          const swRes = await window.VideoDecoder.isConfigSupported(
            Object.assign({}, base, { hardwareAcceleration: 'prefer-software' })
          );
          if (hasExpectedBitstreamFormat(item, swRes)) sw.push(item.id);
        } catch (_) {}
      }
    }
    if (sw.length === 0) sw.push('h264');
    probedCodecs = { hw, sw };

    const hint = $('streamCodecCapabilityHint');
    if (hint) {
      const hwText = hw.length > 0 ? hw.map((c) => c.toUpperCase()).join(' / ') : '无';
      const swText = sw.map((c) => c.toUpperCase()).join(' / ');
      hint.textContent = `硬件解码：${hwText} · 软解兜底：${swText}`;
    }

    const api = appApi();
    if (api && typeof api.SetStreamDecoders === 'function') {
      try {
        await api.SetStreamDecoders(hw, sw);
      } catch (_) {}
    }
    renderCodecSelectOptions();
  }

  function ensureCanvasCtx() {
    const canvas = $('streamCanvas');
    if (!canvas) return null;
    if (!canvasCtx) {
      canvasCtx = canvas.getContext('2d');
    }
    return canvasCtx;
  }

  function drawSyntheticFrame(meta, state) {
    const canvas = $('streamCanvas');
    const ctx = ensureCanvasCtx();
    if (!canvas || !ctx) return;

    const w = canvas.width;
    const h = canvas.height;
    const phase = Number(meta.phase || 0);

    // Sleek dark telemetry backdrop.
    const grad = ctx.createLinearGradient(0, 0, w, h);
    grad.addColorStop(0, '#070c18');
    grad.addColorStop(0.5, '#0d1729');
    grad.addColorStop(1, '#08101e');
    ctx.fillStyle = grad;
    ctx.fillRect(0, 0, w, h);

    // Subtle tactical grid.
    ctx.strokeStyle = 'rgba(56, 189, 248, 0.08)';
    ctx.lineWidth = 1;
    const step = 48;
    const offsetX = (phase * 36) % step;
    for (let x = offsetX; x < w; x += step) {
      ctx.beginPath();
      ctx.moveTo(x, 0);
      ctx.lineTo(x, h);
      ctx.stroke();
    }
    for (let y = 0; y < h; y += step) {
      ctx.beginPath();
      ctx.moveTo(0, y);
      ctx.lineTo(w, y);
      ctx.stroke();
    }

    // Animated low-latency wave sweep (visually proves live 30/60fps delivery).
    ctx.beginPath();
    ctx.strokeStyle = meta.is_keyframe ? '#34d399' : '#38bdf8';
    ctx.lineWidth = 3;
    for (let x = 80; x <= w - 80; x += 12) {
      const t = (x / w) * Math.PI * 4 + phase * 3.8;
      const y = h * 0.56 + Math.sin(t) * 48 + Math.cos(t * 0.5) * 20;
      if (x === 80) ctx.moveTo(x, y);
      else ctx.lineTo(x, y);
    }
    ctx.stroke();

    // Moving latency marker orb.
    const orbX = 120 + ((phase * 220) % (w - 240));
    const orbY = h * 0.56 + Math.sin((orbX / w) * Math.PI * 4 + phase * 3.8) * 48;
    ctx.beginPath();
    ctx.fillStyle = meta.is_keyframe ? '#10b981' : '#38bdf8';
    ctx.arc(orbX, orbY, 10, 0, Math.PI * 2);
    ctx.fill();

    // Center HUD card.
    const boxW = 680;
    const boxH = 190;
    const bx = (w - boxW) / 2;
    const by = 110;
    ctx.fillStyle = 'rgba(9, 15, 28, 0.78)';
    ctx.strokeStyle = meta.is_keyframe ? 'rgba(52, 211, 153, 0.55)' : 'rgba(56, 189, 248, 0.35)';
    ctx.lineWidth = 2;
    ctx.fillRect(bx, by, boxW, boxH);
    ctx.strokeRect(bx, by, boxW, boxH);

    ctx.fillStyle = '#f8fafc';
    ctx.font = '700 28px system-ui, -apple-system, sans-serif';
    ctx.fillText(meta.label || 'LANParty Live Stream', bx + 28, by + 54);

    ctx.fillStyle = '#94a3b8';
    ctx.font = '500 18px ui-monospace, SFMono-Regular, monospace';
    const modeLabel =
      state.mode === 'broadcasting'
        ? 'ROOT BROADCASTER (Depth-0)'
        : state.mode === 'relaying'
        ? 'CUT-THROUGH RELAY (Depth-1)'
        : `P2P VIEWER (Depth-${state.depth || 1})`;
    ctx.fillText(modeLabel, bx + 28, by + 92);

    ctx.fillStyle = '#38bdf8';
    ctx.font = '600 20px ui-monospace, SFMono-Regular, monospace';
    const brMbps = ((meta.bitrate_kbps || state.target_bitrate_kbps || 2500) / 1000).toFixed(1);
    ctx.fillText(
      `FRAME #${meta.frame_id || 0}  ·  ${meta.width || 1280}x${meta.height || 720} @ ${meta.fps || 30}fps  ·  ${brMbps} Mbps`,
      bx + 28,
      by + 132
    );

    ctx.fillStyle = meta.is_keyframe ? '#34d399' : '#cbd5e1';
    ctx.font = '500 16px ui-monospace, SFMono-Regular, monospace';
    ctx.fillText(
      `${meta.is_keyframe ? '[IDR KEYFRAME]' : '[P-FRAME]'}  ·  P2 QoS (UDP 48200)  ·  2ms Interleaved Pacer  ·  VPS Zero Video Traffic`,
      bx + 28,
      by + 166
    );
  }

  function drawDecoderNotice(title, detail) {
    const canvas = $('streamCanvas');
    const ctx = ensureCanvasCtx();
    if (!canvas || !ctx) return;

    const w = canvas.width || 1280;
    const h = canvas.height || 720;
    const grad = ctx.createLinearGradient(0, 0, w, h);
    grad.addColorStop(0, '#090e1a');
    grad.addColorStop(1, '#111827');
    ctx.fillStyle = grad;
    ctx.fillRect(0, 0, w, h);

    const boxW = Math.min(820, w - 80);
    const boxH = 196;
    const bx = (w - boxW) / 2;
    const by = (h - boxH) / 2;
    ctx.fillStyle = 'rgba(15, 23, 42, 0.92)';
    ctx.strokeStyle = 'rgba(245, 158, 11, 0.55)';
    ctx.lineWidth = 2;
    ctx.fillRect(bx, by, boxW, boxH);
    ctx.strokeRect(bx, by, boxW, boxH);

    ctx.fillStyle = '#fbbf24';
    ctx.font = '700 26px system-ui, -apple-system, sans-serif';
    ctx.fillText(title || '当前环境无法解码该视频流', bx + 32, by + 64);

    ctx.fillStyle = '#cbd5e1';
    ctx.font = '500 18px system-ui, -apple-system, sans-serif';
    const lines = String(detail || '').split('\n');
    lines.forEach((line, idx) => {
      ctx.fillText(line, bx + 32, by + 110 + idx * 32);
    });
  }

  function syncDecodeOverlayBadge(snap) {
    const ovDecode = $('streamOverlayDecode');
    if (!ovDecode) return;
    if (decoderErrorText) {
      ovDecode.textContent = decoderErrorText;
      return;
    }
    const dh = (snap && snap.decode_hint) || (snap && snap.codec === 'synthetic' ? 'synthetic' : 'hw');
    if (dh === 'synthetic') {
      ovDecode.textContent = 'Stage-1 测试画面';
    } else if (preferSoftwareDecode || dh !== 'hw') {
      ovDecode.textContent = '软件解码兜底 (CPU)';
    } else {
      ovDecode.textContent = '硬件解码 (GPU)';
    }
  }

  function reportDecoderFailure(codecId, codecStr) {
    const names = { 1: 'H.264', 2: 'HEVC (H.265)', 3: 'AV1' };
    const label = names[codecId] || codecStr || '视频';
    const isBroadcaster = !!(latestState && latestState.mode === 'broadcasting');
    decoderFailedCodec = codecStr || String(codecId);
    decoderErrorText = isBroadcaster ? `本地预览不支持 ${label}` : `${label} 解码不可用`;
    syncDecodeOverlayBadge(latestState);
    if (isBroadcaster && codecId === 2) {
      drawDecoderNotice(
        `本机预览未安装 ${label} 扩展（推流正常）`,
        '你的直播画面正在正常向房间推送，支持 HEVC 的观众（如手机/已装扩展的 PC）可正常观看。\n如需本机实时预览，建议在开播设置选择「自动协商」或「H.264」。'
      );
      return;
    }
    const tip =
      codecId === 2
        ? '当前 WebView/浏览器未启用 HEVC 解码（Windows 需安装 HEVC 视频扩展）。\n建议主播在开播设置中切换为「自动协商」或 H.264，或安装系统 HEVC 扩展后重试。'
        : `当前 WebView/浏览器不支持 ${label} WebCodecs 解码，画面无法渲染。\n请确认系统 WebView2 运行时完整，或让主播切换其他编码格式。`;
    drawDecoderNotice(`无法解码 ${label} 直播画面`, tip);
  }

  function unwrapTimestampUs(rawTsUs) {
    if (lastRawTsUs >= 0 && lastRawTsUs - rawTsUs > 0x80000000) {
      tsWrapEpoch += 0x100000000;
    }
    lastRawTsUs = rawTsUs;
    return tsWrapEpoch + rawTsUs;
  }

  function decodeWebCodecsFrame(codecId, isKey, frameID, tsUs, payload) {
    if (typeof window.VideoDecoder !== 'function') {
      if (!decoderErrorText) {
        decoderErrorText = '环境不支持 WebCodecs';
        syncDecodeOverlayBadge(latestState);
        drawDecoderNotice('当前运行环境不支持 WebCodecs 解码', '请更新系统 WebView2 / 浏览器内核后再观看原生视频直播。');
      }
      return;
    }
    const codecMap = { 1: 'avc1.4D002A', 2: 'hev1.1.6.L123.B0', 3: 'av01.0.09M.08' };
    const codecStr = codecMap[codecId];
    if (!codecStr) return;

    if (decoderFailedCodec === codecStr) {
      return;
    }

    if (!webDecoder || webDecoder.state === 'closed' || webDecoderCodec !== codecStr) {
      if (webDecoder) {
        try { webDecoder.close(); } catch (_) {}
      }
      if (webDecoderCodec !== codecStr) {
        preferSoftwareDecode = false;
        decoderErrorText = '';
        decoderFailedCodec = '';
        decodedFramesForCodec = 0;
        consecutiveDecodeErrors = 0;
        lastVideoFrameID = 0;
        lastRawTsUs = -1;
        tsWrapEpoch = 0;
      }
      webDecoderCodec = codecStr;
      waitingForKeyframe = true;
      const tryingHardware = !preferSoftwareDecode;
      const dec = new window.VideoDecoder({
        output: (videoFrame) => {
          try {
            if (webDecoder === dec) {
              decodedFramesForCodec++;
              consecutiveDecodeErrors = 0;
              if (decoderErrorText || decoderFailedCodec) {
                decoderErrorText = '';
                decoderFailedCodec = '';
                syncDecodeOverlayBadge(latestState);
              }
              const canvas = $('streamCanvas');
              const ctx = ensureCanvasCtx();
              if (canvas && ctx) {
                if (canvas.width !== videoFrame.displayWidth || canvas.height !== videoFrame.displayHeight) {
                  canvas.width = videoFrame.displayWidth || 1280;
                  canvas.height = videoFrame.displayHeight || 720;
                }
                ctx.drawImage(videoFrame, 0, 0, canvas.width, canvas.height);
              }
            }
          } finally {
            videoFrame.close();
          }
        },
        error: () => {
          if (webDecoder !== dec) return;
          try { dec.close(); } catch (_) {}
          webDecoder = null;
          waitingForKeyframe = true;
          consecutiveDecodeErrors++;
          // If hardware acceleration failed asynchronously (e.g. GPU contention when opening a video player),
          // fall back to software decode on the next IDR keyframe.
          if (tryingHardware) {
            preferSoftwareDecode = true;
            syncDecodeOverlayBadge(latestState);
            return;
          }
          // Only latch permanent unsupported-codec failure if ZERO frames ever decoded for this codec
          // (e.g. missing HEVC extension). Once frames have decoded, transient mid-stream errors/drops
          // must recover seamlessly on the next IDR keyframe instead of freezing forever.
          if (decodedFramesForCodec === 0 && consecutiveDecodeErrors >= 2) {
            reportDecoderFailure(codecId, codecStr);
          }
        },
      });
      webDecoder = dec;
      const baseCfg = {
        codec: codecStr,
        optimizeForLatency: true,
      };
      if (codecId === 1) {
        baseCfg.avc = { format: 'annexb' };
      } else if (codecId === 2) {
        baseCfg.hevc = { format: 'annexb' };
      }
      const primaryAccel = preferSoftwareDecode ? 'prefer-software' : 'prefer-hardware';
      try {
        dec.configure(Object.assign({}, baseCfg, { hardwareAcceleration: primaryAccel }));
      } catch (_) {
        preferSoftwareDecode = true;
        try {
          dec.configure(Object.assign({}, baseCfg, { hardwareAcceleration: 'prefer-software' }));
          syncDecodeOverlayBadge(latestState);
        } catch (_) {
          try { dec.close(); } catch (__) {}
          webDecoder = null;
          if (decodedFramesForCodec === 0) {
            reportDecoderFailure(codecId, codecStr);
          }
          return;
        }
      }
    }

    // Detect dropped frames, stream restarts, or duplicates: never feed a delta frame with missing
    // reference frames into WebCodecs, which would otherwise trigger decoder errors / frozen output.
    if (!isKey && !waitingForKeyframe && lastVideoFrameID > 0 && ((frameID - lastVideoFrameID) >>> 0) !== 1) {
      waitingForKeyframe = true;
    }

    if (waitingForKeyframe) {
      if (!isKey) return;
      waitingForKeyframe = false;
    }

    // Backpressure: if decoder lags >8 frames (e.g. heavy SW decode), drop deltas until the next keyframe.
    if (!isKey && typeof webDecoder.decodeQueueSize === 'number' && webDecoder.decodeQueueSize > 8) {
      waitingForKeyframe = true;
      return;
    }

    try {
      webDecoder.decode(
        new window.EncodedVideoChunk({
          type: isKey ? 'key' : 'delta',
          timestamp: unwrapTimestampUs(tsUs),
          data: payload,
        })
      );
      if (frameID > 0) {
        lastVideoFrameID = frameID;
      }
    } catch (_) {
      if (webDecoder) {
        try { webDecoder.close(); } catch (__) {}
        webDecoder = null;
      }
      waitingForKeyframe = true;
    }
  }

  function ensureAudioContext(sampleRate) {
    const AudioCtx = window.AudioContext || window.webkitAudioContext;
    if (!AudioCtx) return null;
    if (!audioCtx || audioCtx.state === 'closed') {
      try {
        audioCtx = new AudioCtx({ sampleRate: sampleRate || 48000, latencyHint: 'interactive' });
      } catch (_) {
        audioCtx = new AudioCtx();
      }
      audioGain = audioCtx.createGain();
      audioGain.gain.value = audioMuted ? 0 : audioVolume;
      audioGain.connect(audioCtx.destination);
      nextAudioTime = 0;
    }
    if (audioCtx.state === 'suspended') {
      audioCtx.resume().catch(() => {});
    }
    return audioCtx;
  }

  function syncAudioGain() {
    if (audioGain && audioCtx) {
      const target = audioMuted ? 0 : audioVolume;
      if (typeof audioGain.gain.setTargetAtTime === 'function') {
        audioGain.gain.setTargetAtTime(target, audioCtx.currentTime, 0.015);
      } else {
        audioGain.gain.setValueAtTime(target, audioCtx.currentTime);
      }
    }
    const muteBtn = $('streamAudioMuteBtn');
    if (muteBtn) {
      muteBtn.textContent = audioMuted || audioVolume <= 0 ? '已静音' : '声音开';
      muteBtn.classList.toggle('btn-danger', audioMuted || audioVolume <= 0);
    }
    const volSlider = $('streamAudioVolumeSlider');
    if (volSlider) {
      const pct = Math.round((audioMuted ? 0 : audioVolume) * 100);
      if (Number(volSlider.value) !== pct) {
        volSlider.value = String(pct);
      }
    }
    const volText = $('streamAudioVolText');
    if (volText) {
      volText.textContent = `${Math.round((audioMuted ? 0 : audioVolume) * 100)}%`;
    }
  }

  function closeAudioOutput() {
    if (audioCtx) {
      try { audioCtx.close(); } catch (_) {}
      audioCtx = null;
      audioGain = null;
      nextAudioTime = 0;
    }
  }

  function resetVideoDecoderState() {
    if (webDecoder) {
      try { webDecoder.close(); } catch (_) {}
      webDecoder = null;
    }
    webDecoderCodec = '';
    waitingForKeyframe = true;
    preferSoftwareDecode = false;
    decoderErrorText = '';
    decoderFailedCodec = '';
    decodedFramesForCodec = 0;
    consecutiveDecodeErrors = 0;
    lastVideoFrameID = 0;
    lastRawTsUs = -1;
    tsWrapEpoch = 0;
  }

  function handleBinaryAudioFrame(buf) {
    if (buf.byteLength < 12) return;
    if (latestState && latestState.mode === 'broadcasting') return;
    if (audioMuted || audioVolume <= 0) return;
    const view = new DataView(buf);
    const channels = Math.max(1, Math.min(2, view.getUint8(1) || 2));
    const sampleRate = view.getUint16(2, false) || 48000;
    const totalSamples = (buf.byteLength - 8) / 2;
    const frames = Math.floor(totalSamples / channels);
    if (frames <= 0) return;

    const ctx = ensureAudioContext(sampleRate);
    if (!ctx || !audioGain || ctx.state !== 'running') return;

    const audioBuf = ctx.createBuffer(channels, frames, sampleRate);
    const left = audioBuf.getChannelData(0);
    const right = channels > 1 ? audioBuf.getChannelData(1) : null;
    for (let i = 0; i < frames; i++) {
      const base = 8 + i * channels * 2;
      left[i] = view.getInt16(base, true) / 32768.0;
      if (right) {
        right[i] = view.getInt16(base + 2, true) / 32768.0;
      }
    }

    const now = ctx.currentTime;
    // If queued audio drifted >180 ms ahead, drop this chunk so we catch up cleanly without overlapping echo.
    if (nextAudioTime > now + 0.18) {
      return;
    }
    if (nextAudioTime < now) {
      nextAudioTime = now + 0.03;
    }
    const src = ctx.createBufferSource();
    src.buffer = audioBuf;
    src.connect(audioGain);
    src.start(nextAudioTime);
    nextAudioTime += audioBuf.duration;
  }

  function handleBinaryBridgeFrame(buf) {
    if (!(buf instanceof ArrayBuffer) || buf.byteLength < 8) return;
    const view = new DataView(buf);
    const firstByte = view.getUint8(0);
    if (firstByte === 0x80) {
      handleBinaryAudioFrame(buf);
      return;
    }
    if (buf.byteLength < 14) return;
    const codecId = firstByte;
    const flags = view.getUint8(1);
    const frameID = view.getUint32(2, false);
    const tsUs = view.getUint32(6, false);
    const payload = new Uint8Array(buf, 10);

    if (codecId === 0) {
      // Stage 1 synthetic frame: [4B BE metaLen][JSON meta][padding...]
      if (payload.byteLength < 4) return;
      const metaLen = new DataView(payload.buffer, payload.byteOffset, 4).getUint32(0, false);
      if (metaLen <= 0 || 4 + metaLen > payload.byteLength) return;
      try {
        const jsonStr = new TextDecoder().decode(payload.subarray(4, 4 + metaLen));
        const meta = JSON.parse(jsonStr);
        drawSyntheticFrame(meta, latestState);
      } catch (_) {}
      return;
    }

    decodeWebCodecsFrame(codecId, (flags & 1) !== 0, frameID, tsUs, payload);
  }

  function stopMediaBridge() {
    bridgeEpoch++;
    if (wsReconnectTimer) {
      clearTimeout(wsReconnectTimer);
      wsReconnectTimer = 0;
    }
    if (demoRaf) {
      cancelAnimationFrame(demoRaf);
      demoRaf = 0;
    }
    if (streamWS) {
      try { streamWS.close(); } catch (_) {}
      streamWS = null;
      streamWSUrl = '';
    }
    resetVideoDecoderState();
    closeAudioOutput();
    activeStreamID = '';
    activePlayerMode = 'idle';
    if (document.fullscreenElement && document.fullscreenElement === $('streamStage')) {
      document.exitFullscreen().catch(() => {});
    }
  }

  function startDemoCanvasLoop() {
    if (demoRaf) return;
    const startTs = performance.now();
    const tick = (now) => {
      if (!latestState || (latestState.mode !== 'broadcasting' && latestState.mode !== 'watching' && latestState.mode !== 'relaying')) {
        demoRaf = 0;
        return;
      }
      demoFrameSeq++;
      const s = latestState.stream || {};
      drawSyntheticFrame(
        {
          frame_id: demoFrameSeq,
          width: latestState.width || s.width || 1280,
          height: latestState.height || s.height || 720,
          fps: latestState.fps || s.fps || 30,
          bitrate_kbps: latestState.target_bitrate_kbps || s.bitrate_kbps || 2500,
          is_keyframe: demoFrameSeq % 60 === 1,
          phase: (now - startTs) / 1000,
          label: s.title || 'LANParty Stage-1 Live Test Stream',
        },
        latestState
      );
      demoRaf = requestAnimationFrame(tick);
    };
    demoRaf = requestAnimationFrame(tick);
  }

  async function ensureMediaBridge() {
    if (demoRaf) return;
    if (streamWS && (streamWS.readyState === WebSocket.OPEN || streamWS.readyState === WebSocket.CONNECTING)) {
      return;
    }
    const api = appApi();
    if (!api || typeof api.StreamBridgeInfo !== 'function') return;
    const myEpoch = ++bridgeEpoch;
    try {
      const info = await api.StreamBridgeInfo();
      if (myEpoch !== bridgeEpoch) return;
      const mode = latestState && latestState.mode;
      if (mode !== 'broadcasting' && mode !== 'watching' && mode !== 'relaying') return;
      const url = info && info.url;
      if (!url) return;
      if (url === 'demo://synthetic') {
        startDemoCanvasLoop();
        return;
      }
      if (streamWS && streamWSUrl === url && (streamWS.readyState === WebSocket.OPEN || streamWS.readyState === WebSocket.CONNECTING)) {
        return;
      }
      stopMediaBridge();
      const connectEpoch = bridgeEpoch;
      streamWSUrl = url;
      const ws = new WebSocket(url);
      ws.binaryType = 'arraybuffer';
      ws.onmessage = (ev) => handleBinaryBridgeFrame(ev.data);
      ws.onclose = () => {
        if (streamWS === ws) {
          streamWS = null;
          streamWSUrl = '';
          const modeNow = latestState && latestState.mode;
          if (modeNow === 'broadcasting' || modeNow === 'watching' || modeNow === 'relaying') {
            clearTimeout(wsReconnectTimer);
            wsReconnectTimer = setTimeout(() => {
              wsReconnectTimer = 0;
              ensureMediaBridge();
            }, 500);
          }
        }
      };
      if (connectEpoch !== bridgeEpoch) {
        try { ws.close(); } catch (_) {}
        return;
      }
      streamWS = ws;
    } catch (_) {}
  }

  function codecLabel(codec) {
    switch (String(codec || '').toLowerCase()) {
      case 'av1':
        return 'AV1';
      case 'hevc':
        return 'HEVC (H.265)';
      case 'h264':
        return 'H.264';
      case 'synthetic':
        return 'Stage-1 测试流';
      default:
        return codec || '-';
    }
  }

  function renderTreeStrip(topo, localPeerID) {
    const wrap = $('streamTreeStrip');
    if (!wrap) return;
    if (!topo || !Array.isArray(topo.nodes) || topo.nodes.length === 0) {
      wrap.innerHTML = '';
      return;
    }
    const items = topo.nodes.map((n) => {
      const depth = Number(n.depth || 0);
      const roleTag = depth === 0 ? '主播 Root' : depth === 1 ? '接力 D1' : '观众 D2';
      const selfMark = String(n.peer_id) === String(localPeerID) ? ' (我)' : '';
      const childCount = Array.isArray(n.children) ? n.children.length : 0;
      const fanout = childCount > 0 ? ` → ${childCount}人` : '';
      return `<span class="stream-node-pill depth-${depth}">${esc(roleTag)} · ${esc(n.player_name || n.virtual_ip)}${esc(selfMark)}${esc(fanout)}</span>`;
    });
    wrap.innerHTML = items.join('');
  }

  function renderStreamState(snap) {
    if (!snap) return;
    latestState = snap;

    const panel = $('roomStreamPanel');
    const livePill = $('streamLivePill');
    const titleEl = $('streamPanelTitle');
    const kickerEl = $('streamPanelKicker');
    const relayBadge = $('streamRelayBadge');
    const startBtn = $('openStreamStartBtn');
    const watchBtn = $('watchStreamBtn');
    const leaveBtn = $('leaveStreamBtn');
    const stopBtn = $('stopStreamBtn');
    const fsBtn = $('streamFullscreenBtn');
    const idleBar = $('streamIdleBar');
    const idleText = $('streamIdleText');
    const playerWrap = $('streamPlayerWrap');
    const allowToggle = $('streamAllowRelayToggle');
    const budgetSelect = $('streamUploadBudgetSelect');

    const mode = snap.mode || 'idle';
    const roomActive = !!snap.room_active && !!snap.stream;
    const isBroadcasting = mode === 'broadcasting';
    const isWatching = mode === 'watching' || mode === 'relaying';
    const showPlayer = isBroadcasting || isWatching;

    if (panel) panel.classList.toggle('live-active', roomActive);
    if (livePill) livePill.hidden = !roomActive;

    if (allowToggle) allowToggle.checked = snap.allow_relay !== false;
    if (budgetSelect && typeof snap.upload_budget_mbps === 'number') {
      const val = String(snap.upload_budget_mbps);
      if ([...budgetSelect.options].some((o) => o.value === val)) {
        budgetSelect.value = val;
      }
    }

    if (roomActive && snap.stream) {
      if (titleEl) titleEl.textContent = snap.stream.title || `${snap.stream.streamer_name || '队友'} 的游戏画面`;
      if (kickerEl) {
        const viewers = snap.stream.viewer_count || 0;
        kickerEl.textContent = `主播：${snap.stream.streamer_name || snap.stream.streamer_virtual_ip} · ${viewers} 人观看 · P2 QoS`;
      }
    } else {
      if (titleEl) titleEl.textContent = '房间游戏直播';
      if (kickerEl) kickerEl.textContent = 'P2P 接力树 · 零 VPS 视频流量';
    }

    // Transparent anti-PCDN relay indicator.
    const childCount = Array.isArray(snap.children) ? snap.children.length : 0;
    if (relayBadge) {
      if (mode === 'relaying' && childCount > 0) {
        const mbps = Number(snap.relay_mbps || 0).toFixed(1);
        relayBadge.textContent = `正在为 ${childCount} 位队友接力 (${mbps} Mbps)`;
        relayBadge.hidden = false;
      } else {
        relayBadge.hidden = true;
      }
    }

    const roomSt = (window.LPApp && typeof window.LPApp.getStatus === 'function') ? window.LPApp.getStatus() : null;
    const isHost = roomSt
      ? (typeof roomSt.is_owner === 'boolean' ? roomSt.is_owner : roomSt.role === 'host')
      : ($('statusRole') && $('statusRole').textContent.includes('房主'));
    if (startBtn) {
      startBtn.hidden = isBroadcasting || (roomActive && !isHost);
      startBtn.textContent = roomActive && isHost ? '房主接管开播' : '共享画面';
    }
    if (watchBtn) watchBtn.hidden = !roomActive || isBroadcasting || isWatching;
    if (leaveBtn) leaveBtn.hidden = !isWatching;
    if (stopBtn) stopBtn.hidden = !isBroadcasting && !(roomActive && isHost);
    if (fsBtn) fsBtn.hidden = !showPlayer;

    if (idleBar) {
      idleBar.hidden = false;
      if (idleText) {
        if (!roomActive) {
          idleText.textContent = '当前房间暂无画面共享。点击「共享画面」即可通过 P2P 2 层接力树向房内队友直播（严格保护游戏与语音低延迟，绝不消耗 VPS 流量）。';
        } else if (isBroadcasting) {
          idleText.textContent = `你正在向房间直播画面（本机直出扇出上限 2 路，剩余观众由房内接力树自动分担）。`;
        } else if (isWatching) {
          idleText.textContent = snap.depth === 2
            ? `正在通过房内队友「${snap.parent_name || snap.parent_peer_id}」接力观看（2 跳低延迟），不消耗任何 VPS 流量。`
            : `正在直连主播「${snap.parent_name || (snap.stream && snap.stream.streamer_name) || ''}」观看画面。`;
        } else {
          idleText.textContent = `${snap.stream.streamer_name || '队友'} 正在直播「${snap.stream.title || '游戏画面'}」，点击右侧「观看直播」立即加入。`;
        }
      }
    }

    if (playerWrap) playerWrap.hidden = !showPlayer;

    if (showPlayer) {
      const ovTitle = $('streamOverlayTitle');
      const ovRoute = $('streamOverlayRoute');
      const ovDecode = $('streamOverlayDecode');
      const blockedBanner = $('streamBlockedBanner');
      const pausedBanner = $('streamPausedBanner');

      if (ovTitle) ovTitle.textContent = (snap.stream && snap.stream.title) || '房间直播画面';
      if (ovRoute) {
        if (isBroadcasting) {
          ovRoute.textContent = `主播 Root · 扇出 ${childCount}/2`;
        } else if (mode === 'relaying') {
          ovRoute.textContent = `接力 Depth-1 (${snap.parent_path_label || 'P2P'}) · 转发 ${childCount} 路`;
        } else {
          ovRoute.textContent = `观众 Depth-${snap.depth || 1} (${snap.parent_path_label || 'P2P'})`;
        }
      }
      syncDecodeOverlayBadge(snap);
      if (blockedBanner) {
        blockedBanner.hidden = !snap.relay_blocked;
        blockedBanner.textContent = snap.relay_blocked_reason || '检测到链路降级为 VPS 中继，已自动阻断视频流量';
      }
      if (pausedBanner) {
        pausedBanner.hidden = !snap.paused_by_background;
      }

      const statRes = $('streamStatRes');
      const statBr = $('streamStatBitrate');
      const statNet = $('streamStatNet');
      const statCodec = $('streamStatCodec');
      const statViewers = $('streamStatViewers');
      const audioCtrl = $('streamAudioControls');

      if (statRes) statRes.textContent = `${snap.width || 1280}×${snap.height || 720} · ${snap.fps || 30}fps`;
      if (statBr) {
        const targetM = ((snap.target_bitrate_kbps || 0) / 1000).toFixed(1);
        const liveK = isBroadcasting ? snap.send_kbps || 0 : snap.recv_kbps || 0;
        const liveM = (liveK / 1000).toFixed(1);
        statBr.textContent = `${liveM} / ${targetM} Mbps`;
      }
      if (statNet) {
        const loss = Number(snap.loss_percent || 0).toFixed(1);
        statNet.textContent = `${snap.rtt_ms || 0} ms · ${loss}% 丢包`;
      }
      if (statCodec) {
        const audioOn = !!(snap.stream && snap.stream.audio_enabled);
        const audioTag = audioOn
          ? (snap.audio_codec === 'opus' ? ' · Opus 128k' : (snap.audio_codec === 'adpcm' ? ' · ADPCM' : ''))
          : '';
        statCodec.textContent = codecLabel(snap.codec) + audioTag;
      }
      if (statViewers) statViewers.textContent = `${(snap.stream && snap.stream.viewer_count) || 0} / 6`;
      if (audioCtrl) {
        audioCtrl.hidden = !isWatching;
        syncAudioGain();
      }

      const nextStreamID = (snap.stream && snap.stream.stream_id) || '';
      if (
        (nextStreamID && activeStreamID && nextStreamID !== activeStreamID) ||
        (activePlayerMode !== 'idle' && (activePlayerMode === 'broadcasting') !== isBroadcasting)
      ) {
        resetVideoDecoderState();
      }
      if (isBroadcasting) {
        closeAudioOutput();
      }
      activeStreamID = nextStreamID;
      activePlayerMode = mode;

      renderTreeStrip(snap.topology, snap.local_peer_id);
      ensureMediaBridge();
    } else {
      const audioCtrl = $('streamAudioControls');
      if (audioCtrl) audioCtrl.hidden = true;
      stopMediaBridge();
    }
  }

  function getNativeHardwareEncoders() {
    const raw = (platformCaps && Array.isArray(platformCaps.hardware_encoders) && platformCaps.hardware_encoders) || [];
    const allowed = ['av1', 'hevc', 'h264'];
    const filtered = raw.filter((c) => allowed.includes(c));
    if (filtered.length > 0) return filtered;
    return platformCaps && platformCaps.native_capture ? ['h264'] : [];
  }

  function canLocalWebViewDecode(codec) {
    const hw = (probedCodecs && Array.isArray(probedCodecs.hw) && probedCodecs.hw) || [];
    const sw = (probedCodecs && Array.isArray(probedCodecs.sw) && probedCodecs.sw) || [];
    return hw.includes(codec) || sw.includes(codec);
  }

  function getAutoNegotiateEncoders() {
    const nativeEncs = getNativeHardwareEncoders();
    // Only auto-offer codecs that this local WebView2/browser can actually decode so starting a stream
    // with default "自动协商" never immediately hits an unsupported HEVC/AV1 preview error.
    const decodable = nativeEncs.filter((c) => canLocalWebViewDecode(c));
    if (decodable.length > 0) return decodable;
    return nativeEncs.includes('h264') ? ['h264'] : nativeEncs.slice();
  }

  function renderCodecSelectOptions() {
    const sel = $('streamCodecSelect');
    if (!sel) return;
    const src = selectedSource;
    const isNative = !!(src && src.kind !== 'synthetic' && platformCaps && platformCaps.native_capture);
    const nativeEncs = getNativeHardwareEncoders();
    if (!sel.disabled && sel.value && sel.value !== 'synthetic') {
      preferredNativeCodec = sel.value;
    }

    if (!isNative || nativeEncs.length === 0) {
      sel.innerHTML = '<option value="synthetic">Stage-1 联调合成流（无显卡编码）</option>';
      sel.value = 'synthetic';
      sel.disabled = true;
      return;
    }

    const shortLabel = { av1: 'AV1', hevc: 'HEVC', h264: 'H.264' };
    const autoEncs = getAutoNegotiateEncoders();
    const optionDesc = {
      av1: canLocalWebViewDecode('av1')
        ? '优先 AV1 硬件编码（高压缩率，支持回退）'
        : '强制 AV1 硬件编码（本机暂不支持预览，兼容观众可播）',
      hevc: canLocalWebViewDecode('hevc')
        ? '优先 HEVC / H.265 硬件编码（省带宽）'
        : '强制 HEVC / H.265（本机需装系统扩展才可预览，兼容观众可播）',
      h264: '仅 H.264（最高兼容）',
    };
    const opts = [
      `<option value="auto">自动协商（${autoEncs.map((c) => shortLabel[c] || c.toUpperCase()).join(' / ')} · 推荐）</option>`,
    ];
    nativeEncs.forEach((c) => {
      opts.push(`<option value="${esc(c)}">${esc(optionDesc[c] || codecLabel(c))}</option>`);
    });
    sel.innerHTML = opts.join('');
    sel.disabled = false;
    if (preferredNativeCodec === 'auto' || nativeEncs.includes(preferredNativeCodec)) {
      sel.value = preferredNativeCodec;
    } else {
      sel.value = 'auto';
      preferredNativeCodec = 'auto';
    }
  }

  function updateAudioOptionHint() {
    const check = $('streamAudioEnableCheck');
    const hint = $('streamAudioHint');
    const label = $('streamAudioCheckLabel');
    if (!check || !hint) return;

    if (label) {
      if (platformCaps && platformCaps.os === 'darwin') {
        label.textContent = '共享游戏声音（48 kHz 立体声 · 原生防回声抓音）';
      } else if (platformCaps && platformCaps.os === 'linux') {
        label.textContent = '共享游戏声音（48 kHz 立体声 · 系统监听流抓音）';
      } else {
        label.textContent = '共享游戏声音（48 kHz 立体声 · 单进程抓音防回声）';
      }
    }

    const src = selectedSource;
    const isNative = !!(src && src.kind !== 'synthetic' && platformCaps && platformCaps.native_capture);
    if (!isNative) {
      check.checked = false;
      check.disabled = true;
      hint.textContent = '当前选中测试画面源（或当前系统尚未接入原生抓音），不会采集本地游戏声音。';
      return;
    }

    if (platformCaps && platformCaps.os === 'darwin') {
      if (!platformCaps.process_audio_loopback) {
        check.checked = false;
        check.disabled = true;
        hint.textContent = 'macOS 13.0+ 才支持 ScreenCaptureKit 原生防回声抓音（当前系统版本仅推送画面）。';
        return;
      }
      check.disabled = false;
      hint.textContent = 'macOS ScreenCaptureKit 原生防回声抓音：48 kHz 立体声采集，自动剔除 LANParty 房内队友语音回声。';
      return;
    }

    if (platformCaps && platformCaps.os === 'linux') {
      if (!platformCaps.process_audio_loopback) {
        check.checked = false;
        check.disabled = true;
        hint.textContent = '未检测到可用 PipeWire / PulseAudio 监听工具（需 pw-record，或 parec + pactl），当前仅推送画面。';
        return;
      }
      check.disabled = false;
      hint.textContent = 'Linux PipeWire / PulseAudio 48 kHz 立体声抓音：仅采集系统输出监听流（绝不录麦克风，建议佩戴耳机防回声）。';
      return;
    }

    check.disabled = false;
    if (src.kind === 'window' && src.pid > 0) {
      const procLabel = src.process_name ? `「${src.process_name}」` : `PID ${src.pid}`;
      hint.textContent = `Windows WASAPI 单进程抓音：仅采集 ${procLabel} 声音，彻底隔绝房内队友语音回声。`;
    } else {
      hint.textContent = '全屏显示器模式将采集系统默认播放声音（推荐优先选择具体游戏窗口以隔绝队友语音回声）。';
    }
  }

  function renderCaptureSources() {
    const grid = $('streamSourceGrid');
    if (!grid) return;
    if (!Array.isArray(captureSources) || captureSources.length === 0) {
      grid.innerHTML = '<div class="muted" style="font-size:12px;">未检测到可用画面源，点击「刷新列表」重试。</div>';
      updateAudioOptionHint();
      renderCodecSelectOptions();
      return;
    }

    const audioCheck = $('streamAudioEnableCheck');
    const prevWasDisabled = !!(audioCheck && audioCheck.disabled);
    const refreshedMatch = selectedSource && captureSources.find((s) => s.id === selectedSource.id);
    if (refreshedMatch) {
      // Refresh object metadata (PID/title/resolution) in place.
      selectedSource = refreshedMatch;
    } else {
      selectedSource =
        captureSources.find((s) => s.kind === 'window') ||
        captureSources.find((s) => s.kind === 'monitor' && s.is_primary) ||
        captureSources[0];
    }
    const canAudioNow = !!(
      platformCaps &&
      platformCaps.native_capture &&
      ((platformCaps.os !== 'darwin' && platformCaps.os !== 'linux') || platformCaps.process_audio_loopback)
    );
    if (audioCheck && prevWasDisabled && selectedSource && selectedSource.kind !== 'synthetic' && canAudioNow) {
      audioCheck.checked = true;
    }

    const isDarwin = !!(platformCaps && platformCaps.os === 'darwin');
    const isLinux = !!(platformCaps && platformCaps.os === 'linux');
    grid.innerHTML = captureSources
      .map((src) => {
        const active = selectedSource && selectedSource.id === src.id ? ' active' : '';
        const kindLabel = src.kind === 'window' ? '游戏窗口' : src.kind === 'monitor' ? '显示器' : '测试源';
        const res = src.width && src.height ? `${src.width}×${src.height}` : '';
        const metaParts = [];
        if (src.process_name) metaParts.push(src.process_name);
        if (src.kind === 'window' && src.pid) {
          metaParts.push(isDarwin ? '防回声抓音' : isLinux ? '窗口采集' : '单进程抓音');
        }
        if (src.kind === 'monitor' && src.is_primary) metaParts.push('主显示器');
        if (src.kind === 'synthetic') metaParts.push('纯 P2P 压测流');
        return `<button class="stream-source-card${active}" type="button" role="option" aria-selected="${active ? 'true' : 'false'}" data-source-id="${esc(src.id)}">
          <div class="stream-source-card-top">
            <span class="stream-source-kind ${esc(src.kind)}">${esc(kindLabel)}</span>
            <span class="mono muted" style="font-size:10.5px;">${esc(res)}</span>
          </div>
          <div class="stream-source-title" title="${esc(src.title)}">${esc(src.title)}</div>
          <div class="stream-source-meta">${esc(metaParts.join(' · ') || src.id)}</div>
        </button>`;
      })
      .join('');

    grid.querySelectorAll('[data-source-id]').forEach((btn) => {
      btn.addEventListener('click', () => {
        const id = btn.getAttribute('data-source-id');
        const found = captureSources.find((s) => s.id === id);
        if (!found) return;
        selectedSource = found;
        const chk = $('streamAudioEnableCheck');
        const wasDisabled = !!(chk && chk.disabled);
        const canAudio = !!(
          platformCaps &&
          platformCaps.native_capture &&
          ((platformCaps.os !== 'darwin' && platformCaps.os !== 'linux') || platformCaps.process_audio_loopback)
        );
        if (chk && wasDisabled && found.kind !== 'synthetic' && canAudio) {
          chk.checked = true;
        }
        renderCaptureSources();
      });
    });

    updateAudioOptionHint();
    renderCodecSelectOptions();
    updatePresetFeedback();
  }

  function updatePresetFeedback() {
    const presetRow = $('streamPresetRow');
    if (presetRow) {
      presetRow.querySelectorAll('[data-stream-preset]').forEach((btn) => {
        const isSel =
          Number(btn.dataset.w) === selectedPreset.width &&
          Number(btn.dataset.h) === selectedPreset.height &&
          Number(btn.dataset.fps) === selectedPreset.fps;
        btn.classList.toggle('active', isSel);
        btn.setAttribute('aria-pressed', isSel ? 'true' : 'false');
      });
    }
    const hint = $('streamPresetHint');
    if (!hint) return;

    const rawBudget = $('streamModalBudget') ? $('streamModalBudget').value : '12';
    const budgetMbps = rawBudget === '' || Number.isNaN(Number(rawBudget)) ? 12 : Number(rawBudget);
    const audioOn = !!($('streamAudioEnableCheck') && $('streamAudioEnableCheck').checked && !$('streamAudioEnableCheck').disabled);
    const videoMbps = selectedPreset.bitrate_kbps / 1000;
    const perLinkNeedMbps = videoMbps + (audioOn ? 0.4 : 0);
    const peak2WayMbps = perLinkNeedMbps * 2;
    const presetName = `${selectedPreset.height}p ${selectedPreset.fps}fps (${videoMbps.toFixed(1)} Mbps)`;

    let srcNote = '';
    if (selectedSource && selectedSource.width > 0 && selectedSource.height > 0 && selectedSource.kind !== 'synthetic') {
      if (selectedPreset.width > selectedSource.width || selectedPreset.height > selectedSource.height) {
        srcNote = `；当前画面源为 ${selectedSource.width}×${selectedSource.height}，超过原分辨率不会更清晰`;
      }
    }

    hint.classList.remove('ok', 'warn');
    if (budgetMbps === 0) {
      hint.classList.add('ok');
      hint.textContent = `✓ 已选 ${presetName}：上传预算不限（局域网满速），2 路直出峰值约 ${peak2WayMbps.toFixed(1)} Mbps${srcNote}。`;
      return;
    }

    const ceil1WayKbps = Math.floor((budgetMbps * 1000) / 1.1);
    const ceil2WayKbps = Math.floor((budgetMbps * 1000) / (2 * 1.1));
    if (selectedPreset.bitrate_kbps > ceil1WayKbps) {
      hint.classList.add('warn');
      hint.textContent = `⚠ 已选 ${presetName} 超过当前 ${budgetMbps} Mbps 预算（单路上限 ${(ceil1WayKbps / 1000).toFixed(1)} Mbps），开播后会自动限速；建议选更低预设或调高预算${srcNote}。`;
    } else if (selectedPreset.bitrate_kbps > ceil2WayKbps) {
      hint.classList.add('warn');
      hint.textContent = `⚠ 已选 ${presetName}：1 位观众直连可满速，但 2 位直出观众时单路上限约 ${(ceil2WayKbps / 1000).toFixed(1)} Mbps（会自动降码率）；多人观看建议选低一档或提高预算${srcNote}。`;
    } else {
      hint.classList.add('ok');
      hint.textContent = `✓ 已选 ${presetName}：2 路直出峰值约 ${peak2WayMbps.toFixed(1)} Mbps，在 ${budgetMbps} Mbps 预算内运行从容${srcNote}。`;
    }
  }

  async function refreshCaptureSources() {
    const reqToken = ++refreshReqSeq;
    const api = appApi();
    const banner = $('streamPlatformBanner');
    const confirmBtn = $('confirmStreamStartBtn');
    const codecSel = $('streamCodecSelect');
    const initialLoad = !platformCaps;
    if (initialLoad) {
      if (confirmBtn) confirmBtn.disabled = true;
      if (codecSel) codecSel.disabled = true;
    }

    let nextCaps = platformCaps;
    if (api && typeof api.StreamCapabilities === 'function') {
      try {
        nextCaps = await api.StreamCapabilities();
      } catch (_) {}
    }
    if (reqToken !== refreshReqSeq) return;
    platformCaps = nextCaps;

    if (banner && platformCaps) {
      if (platformCaps.native_capture) {
        if (platformCaps.os === 'darwin') {
          banner.innerHTML = `<strong>${esc(platformCaps.encoder_label || 'Apple VideoToolbox 硬件编码就绪')}</strong> · 支持 ScreenCaptureKit 桌面/窗口零拷贝采集、HEVC/H.264 硬件编码与防回声抓音（零 VPS 视频流量）。`;
        } else if (platformCaps.os === 'linux') {
          banner.innerHTML = `<strong>${esc(platformCaps.encoder_label || 'Linux 原生推流就绪')}</strong> · 支持 X11/XWayland 桌面与窗口采集、VA-API / NVENC / QSV 硬件编码（自动兜底 libx264）与 PipeWire/PulseAudio 48 kHz 抓音（零 VPS 视频流量）。`;
        } else {
          banner.innerHTML = `<strong>${esc(platformCaps.encoder_label || '原生硬件编码就绪')}</strong> · 支持 DXGI 桌面采集、AV1/HEVC/H.264 硬件编码与 48 kHz WASAPI 单进程防回声抓音（零 VPS 视频流量）。`;
        }
      } else {
        banner.innerHTML = `<strong>${esc(platformCaps.encoder_label || 'Stage-1 联调源')}</strong> · 当前环境可使用测试画面验证 2 层 P2P 接力树、2ms 平滑发包与 ABR；Windows、macOS 12.3+ 与 Linux 桌面端均已支持原生推流。`;
      }
    }

    let nextSources = captureSources;
    if (api && typeof api.ListStreamSources === 'function') {
      try {
        const list = await api.ListStreamSources();
        if (Array.isArray(list) && list.length > 0) {
          nextSources = list;
        }
      } catch (_) {}
    }
    if (reqToken !== refreshReqSeq) return;
    captureSources = nextSources;
    if (captureSources.length === 0) {
      captureSources = [{ id: 'synthetic', kind: 'synthetic', title: 'Stage-1 联调测试画面（无显卡依赖）', width: 1280, height: 720 }];
    }
    renderCaptureSources();
    if (confirmBtn) confirmBtn.disabled = startSubmitting;
  }

  function openStartModal() {
    const modal = $('streamStartModal');
    if (!modal) return;
    const titleInput = $('streamTitleInput');
    if (titleInput && !titleInput.value.trim()) {
      const playerName = ($('playerName') && $('playerName').value.trim()) || '房主';
      titleInput.value = `${playerName} 的游戏画面`;
    }
    const modalBudget = $('streamModalBudget');
    const inlineBudget = $('streamUploadBudgetSelect');
    if (modalBudget && inlineBudget) {
      modalBudget.value = inlineBudget.value;
    }
    const takeoverWrap = $('streamForceTakeoverWrap');
    const takeoverCheck = $('streamForceTakeoverCheck');
    const isOtherStreaming = !!(latestState.room_active && latestState.mode !== 'broadcasting');
    if (takeoverWrap) takeoverWrap.hidden = !isOtherStreaming;
    if (takeoverCheck) takeoverCheck.checked = isOtherStreaming;
    modal.hidden = false;
    updatePresetFeedback();
    refreshCaptureSources();
  }

  function closeStartModal() {
    const modal = $('streamStartModal');
    if (modal) modal.hidden = true;
  }

  function bindEvents() {
    const startBtn = $('openStreamStartBtn');
    if (startBtn) startBtn.addEventListener('click', openStartModal);

    const closeBtn = $('closeStreamStartModal');
    if (closeBtn) closeBtn.addEventListener('click', closeStartModal);

    const cancelBtn = $('cancelStreamStartBtn');
    if (cancelBtn) cancelBtn.addEventListener('click', closeStartModal);

    const startModal = $('streamStartModal');
    if (startModal) {
      startModal.addEventListener('click', (e) => {
        if (e.target === startModal) closeStartModal();
      });
    }

    const codecSel = $('streamCodecSelect');
    if (codecSel) {
      codecSel.addEventListener('change', () => {
        if (!codecSel.disabled && codecSel.value && codecSel.value !== 'synthetic') {
          preferredNativeCodec = codecSel.value;
        }
      });
    }

    const refreshBtn = $('refreshStreamSourcesBtn');
    if (refreshBtn) {
      refreshBtn.addEventListener('click', async () => {
        refreshBtn.disabled = true;
        try {
          await refreshCaptureSources();
        } finally {
          refreshBtn.disabled = false;
        }
      });
    }

    const muteBtn = $('streamAudioMuteBtn');
    if (muteBtn) {
      muteBtn.addEventListener('click', () => {
        if (audioMuted || audioVolume <= 0) {
          audioMuted = false;
          if (audioVolume <= 0) audioVolume = 0.85;
          ensureAudioContext(48000);
        } else {
          audioMuted = true;
        }
        syncAudioGain();
      });
    }

    const volSlider = $('streamAudioVolumeSlider');
    if (volSlider) {
      volSlider.addEventListener('input', () => {
        audioVolume = Math.max(0, Math.min(1, Number(volSlider.value) / 100));
        if (audioVolume > 0) {
          audioMuted = false;
          ensureAudioContext(48000);
        }
        syncAudioGain();
      });
    }

    const presetRow = $('streamPresetRow');
    if (presetRow) {
      presetRow.querySelectorAll('[data-stream-preset]').forEach((btn) => {
        btn.addEventListener('click', () => {
          selectedPreset = {
            width: Number(btn.dataset.w) || 1280,
            height: Number(btn.dataset.h) || 720,
            fps: Number(btn.dataset.fps) || 30,
            bitrate_kbps: Number(btn.dataset.br) || 2500,
          };
          updatePresetFeedback();
        });
      });
    }

    const modalBudgetSel = $('streamModalBudget');
    if (modalBudgetSel) {
      modalBudgetSel.addEventListener('change', updatePresetFeedback);
    }
    const audioEnableCheck = $('streamAudioEnableCheck');
    if (audioEnableCheck) {
      audioEnableCheck.addEventListener('change', updatePresetFeedback);
    }

    const confirmBtn = $('confirmStreamStartBtn');
    if (confirmBtn) {
      confirmBtn.addEventListener('click', async () => {
        const api = appApi();
        if (!api || typeof api.StartLiveStream !== 'function') return;
        const title = ($('streamTitleInput') && $('streamTitleInput').value.trim()) || '';
        const rawBudget = $('streamModalBudget') ? $('streamModalBudget').value : '12';
        const budget = rawBudget === '' || Number.isNaN(Number(rawBudget)) ? 12 : Number(rawBudget);
        const forceTakeover = !!($('streamForceTakeoverCheck') && $('streamForceTakeoverCheck').checked);
        const src = selectedSource || { id: 'synthetic', kind: 'synthetic', pid: 0 };
        const useNative = src.kind !== 'synthetic' && !!(platformCaps && platformCaps.native_capture);
        const audioEnabled = useNative && !!($('streamAudioEnableCheck') && $('streamAudioEnableCheck').checked);

        let encoders = ['synthetic'];
        let primaryCodec = 'synthetic';
        if (useNative) {
          const nativeEncs = getNativeHardwareEncoders();
          const pref = ($('streamCodecSelect') && $('streamCodecSelect').value) || 'auto';
          let chosen = getAutoNegotiateEncoders();
          if (pref === 'h264') {
            chosen = ['h264'];
          } else if (pref === 'hevc') {
            chosen = nativeEncs.filter((c) => c === 'hevc' || c === 'h264');
            if (!chosen.includes('hevc')) chosen.unshift('hevc');
          } else if (pref === 'av1') {
            chosen = nativeEncs.slice();
            if (!chosen.includes('av1')) chosen.unshift('av1');
          }
          if (chosen.length === 0) chosen = ['h264'];
          primaryCodec = chosen[0];
          encoders = chosen.concat(['synthetic']);
        }

        try {
          startSubmitting = true;
          confirmBtn.disabled = true;
          await api.StartLiveStream({
            title,
            source_id: src.id,
            source_kind: src.kind,
            source_pid: Number(src.pid) || 0,
            codec: primaryCodec,
            encoders: encoders,
            width: selectedPreset.width,
            height: selectedPreset.height,
            fps: selectedPreset.fps,
            bitrate_kbps: selectedPreset.bitrate_kbps,
            upload_budget_mbps: budget,
            audio_enabled: audioEnabled,
            force_takeover: forceTakeover,
          });
          closeStartModal();
          const isSoftwareFallback = !!(
            platformCaps &&
            typeof platformCaps.encoder_label === 'string' &&
            platformCaps.encoder_label.includes('软件')
          );
          showToastMsg(
            useNative
              ? `已开启原生${isSoftwareFallback ? '低延迟' : '硬件编码'}直播（${codecLabel(primaryCodec)} · P2P 2 层接力树）`
              : '已开启房间游戏直播（P2P 2 层接力树）',
            false
          );
        } catch (err) {
          showToastMsg('开启直播失败：' + (err && err.message ? err.message : String(err)), true);
        } finally {
          startSubmitting = false;
          confirmBtn.disabled = false;
        }
      });
    }

    const watchBtn = $('watchStreamBtn');
    if (watchBtn) {
      watchBtn.addEventListener('click', async () => {
        const api = appApi();
        if (!api || typeof api.WatchLiveStream !== 'function') return;
        // Unlock WebAudio synchronously inside the click gesture so browser autoplay never mutes game audio.
        ensureAudioContext(48000);
        try {
          watchBtn.disabled = true;
          await api.WatchLiveStream();
        } catch (err) {
          showToastMsg('观看直播失败：' + (err && err.message ? err.message : String(err)), true);
        } finally {
          watchBtn.disabled = false;
        }
      });
    }

    const leaveBtn = $('leaveStreamBtn');
    if (leaveBtn) {
      leaveBtn.addEventListener('click', async () => {
        const api = appApi();
        if (!api || typeof api.LeaveLiveStream !== 'function') return;
        try {
          await api.LeaveLiveStream('user_left');
          showToastMsg('已离开直播观看', false);
        } catch (_) {}
      });
    }

    const stopBtn = $('stopStreamBtn');
    if (stopBtn) {
      stopBtn.addEventListener('click', async () => {
        const api = appApi();
        if (!api || typeof api.StopLiveStream !== 'function') return;
        try {
          await api.StopLiveStream('user_stopped');
          showToastMsg('已停止房间游戏直播', false);
        } catch (err) {
          showToastMsg('停止直播失败：' + (err && err.message ? err.message : String(err)), true);
        }
      });
    }

    const fsBtn = $('streamFullscreenBtn');
    if (fsBtn) {
      const syncFsBtnLabel = () => {
        fsBtn.textContent = document.fullscreenElement === $('streamStage') ? '退出全屏' : '全屏';
      };
      document.addEventListener('fullscreenchange', syncFsBtnLabel);
      fsBtn.addEventListener('click', () => {
        const stage = $('streamStage');
        if (!stage) return;
        if (document.fullscreenElement) {
          document.exitFullscreen().catch(() => {});
        } else if (stage.requestFullscreen) {
          stage.requestFullscreen().catch(() => {});
        }
      });
    }

    async function pushPrefs() {
      const api = appApi();
      if (!api || typeof api.SetStreamPrefs !== 'function') return;
      const allow = $('streamAllowRelayToggle') ? $('streamAllowRelayToggle').checked : true;
      const budget = $('streamUploadBudgetSelect') ? Number($('streamUploadBudgetSelect').value) : 12;
      try {
        await api.SetStreamPrefs(allow, budget);
        showToastMsg(allow ? `已允许房内接力（预算 ${budget === 0 ? '不限' : budget + ' Mbps'}）` : '已关闭房内接力转发（仅作为观众节点）');
      } catch (_) {}
    }

    const allowToggle = $('streamAllowRelayToggle');
    if (allowToggle) allowToggle.addEventListener('change', pushPrefs);
    const budgetSelect = $('streamUploadBudgetSelect');
    if (budgetSelect) budgetSelect.addEventListener('change', pushPrefs);

    // Pause video pull automatically when browser/webview tab is hidden.
    document.addEventListener('visibilitychange', () => {
      const api = appApi();
      if (api && typeof api.SetStreamWindowVisible === 'function') {
        api.SetStreamWindowVisible(!document.hidden);
      }
    });

    if (!streamEventsBound && window.runtime && typeof window.runtime.EventsOn === 'function') {
      streamEventsBound = true;
      window.runtime.EventsOn('stream:state', renderStreamState);
    }
  }

  async function init() {
    if (!streamUIInitialized) {
      streamUIInitialized = true;
      bindEvents();
      syncAudioGain();
    } else if (!streamEventsBound && window.runtime && typeof window.runtime.EventsOn === 'function') {
      streamEventsBound = true;
      window.runtime.EventsOn('stream:state', renderStreamState);
    }
    await probeWebCodecsSupport();
    const api = appApi();
    if (api && typeof api.StreamState === 'function') {
      try {
        const snap = await api.StreamState();
        renderStreamState(snap);
      } catch (_) {}
    }
  }

  window.LPStreamUI = {
    init: init,
    onRoomStatusChange: function (st) {
      if (st && !st.running) {
        closeStartModal();
      }
      if (latestState) {
        renderStreamState(latestState);
      }
    }
  };

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', () => {
      if (appApi()) init();
    });
  } else if (appApi()) {
    init();
  }
})();
