/* LANParty Modular Voice UI & Low-Latency AudioWorklet <-> Go PCM Bridge
 * Features:
 *   - Pre-game Lobby Voice Channels (zero TUN / zero admin) + active members drawer with per-peer gain
 *   - Persistent KOOK-style Sidebar Voice Dock with explicit 4-tier transport badge
 *     (Host LAN / Host P2P / Host via Tunnel Relay / VPS SFU Relay + reason & failover toast)
 *   - Inline per-member (including self) speaking ring & 0%~200% volume control in Room Members table
 *   - Voice Settings Modal (device picker, VAD/PTT, AEC/Denoise/AGC, offline loopback self-test, Auto vs Force VPS)
 */
(function () {
  'use strict';

  function $(id) { return document.getElementById(id); }
  function app() { return window.LPApp; }
  function backend() { return window.go && window.go.main && window.go.main.App; }

  const SETTINGS_STORAGE_KEY = 'lp_voice_settings_v1';

  let voiceState = {
    connected: false,
    channel_id: '',
    channel_title: '',
    muted: false,
    deafened: false,
    server_muted: false,
    local_level: 0,
    local_speaking: false,
    loopback_test: false,
    local_preview_only: false,
    ptt_active: false,
    ptt_supported: false,
    route_badge: { mode: 'disconnected', label: '未连接语音', detail: '可在大厅直接开麦，或进房后一键加入语音频道' },
    peers: []
  };

  function normalizeDenoiseMode(mode, enabledFallback) {
    const m = typeof mode === 'string' ? mode.trim().toLowerCase() : '';
    if (m === 'off') return 'off';
    if (m) return 'ai';
    return enabledFallback === false ? 'off' : 'ai';
  }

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
    loopback_test: false
  };

  let rnnoiseWasmCachePromise = null;
  function loadRNNoiseWasmBytes() {
    if (!rnnoiseWasmCachePromise) {
      rnnoiseWasmCachePromise = fetch('vendor/rnnoise/rnnoise.wasm')
        .then(function (resp) {
          if (!resp.ok) throw new Error('HTTP ' + resp.status);
          return resp.arrayBuffer();
        })
        .catch(function (err) {
          rnnoiseWasmCachePromise = null;
          throw err;
        });
    }
    return rnnoiseWasmCachePromise;
  }

  let peerStateByID = {};
  let lobbyChannels = [];
  let selectedInputDeviceId = localStorage.getItem('lp_voice_in_dev') || '';
  let selectedOutputDeviceId = localStorage.getItem('lp_voice_out_dev') || '';
  let lastRouteToastKey = '';
  let lobbyRefreshTimer = null;

  // Slider drag guard: prevents 100ms voice:levels / 2s agent:members from destroying an actively dragged range slider.
  let draggingSliderPeerID = null;
  let deferredMemberRender = false;
  let deferredVoiceDrawerRender = false;
  let lastActiveMembersKey = '';

  // Track window-focused WebView PTT state so blur/keyup always releases cleanly.
  let pttFallbackDown = false;

  function loadSavedVoiceSettings() {
    try {
      const raw = localStorage.getItem(SETTINGS_STORAGE_KEY);
      if (!raw) return;
      const parsed = JSON.parse(raw);
      if (!parsed || typeof parsed !== 'object') return;
      const dMode = normalizeDenoiseMode(parsed.denoise_mode, parsed.denoise_enabled !== false);
      voiceSettings = {
        input_mode: parsed.input_mode === 'ptt' ? 'ptt' : 'vad',
        vad_threshold: typeof parsed.vad_threshold === 'number' && parsed.vad_threshold > 0 ? parsed.vad_threshold : 0.025,
        ptt_hotkey: typeof parsed.ptt_hotkey === 'string' && parsed.ptt_hotkey ? parsed.ptt_hotkey : 'V',
        aec_enabled: parsed.aec_enabled !== false,
        denoise_enabled: dMode !== 'off',
        denoise_mode: dMode,
        agc_enabled: parsed.agc_enabled !== false,
        bitrate_kbps: 64,
        route_preference: parsed.route_preference === 'force_vps' ? 'force_vps' : 'auto',
        // Never auto-enable loopback test across app restarts.
        loopback_test: false
      };
    } catch (_) {}
  }

  function persistVoiceSettings() {
    try {
      const toSave = Object.assign({}, voiceSettings, { loopback_test: false });
      localStorage.setItem(SETTINGS_STORAGE_KEY, JSON.stringify(toSave));
    } catch (_) {}
  }

  // --- Inline AudioWorklet Processor Source (Capture + Worker Port Forwarding / RNNoise WASM + Smooth Ring-Buffer Playback) ---
  const WORKLET_PROCESSOR_SOURCE = [
    'class LPCaptureProcessor extends AudioWorkletProcessor {',
    '  constructor(options) {',
    '    super();',
    '    const po = (options && options.processorOptions) || {};',
    '    this.targetRate = po.targetRate || 48000;',
    '    this.frameSamples = po.frameSamples || 960;',
    '    this.rnnoiseEnabled = !!po.rnnoiseEnabled;',
    '    this.forwardToWorker = false;',
    '    this.workerPort = null;',
    '    this.acc = new Float32Array(this.frameSamples * 4);',
    '    this.accLen = 0;',
    '    this.rsPos = 0;',
    '    this.rsH0 = 0;',
    '    this.rsH1 = 0;',
    '    this.rsH2 = 0;',
    '    this.rsReady = false;',
    '    this.rsOut = new Float32Array(256);',
    '    this.rnn = null;',
    '    this.rnnMem = null;',
    '    this.rnnState = 0;',
    '    this.rnnInPtr = 0;',
    '    this.rnnOutPtr = 0;',
    '    this.disposed = false;',
    '    this.port.onmessage = (ev) => {',
    '      const msg = ev && ev.data;',
    '      if (!msg || typeof msg !== "object") return;',
    '      if (msg.type === "rnnoise-enable") {',
    '        this.rnnoiseEnabled = !!msg.enabled;',
    '        this.port.postMessage({ type: "rnnoise-status", ready: !!this.rnn, active: !!(this.rnn && this.rnnoiseEnabled && !this.forwardToWorker) });',
    '      } else if (msg.type === "attach-worker-port" && msg.port) {',
    '        if (this.workerPort) { try { this.workerPort.close(); } catch (_) {} }',
    '        this.workerPort = msg.port;',
    '      } else if (msg.type === "set-worker-forward") {',
    '        this.forwardToWorker = !!(msg.enabled && this.workerPort);',
    '      } else if (msg.type === "rnnoise-wasm" && msg.bytes instanceof ArrayBuffer) {',
    '        this.initRNNoise(msg.bytes);',
    '      } else if (msg.type === "dispose") {',
    '        this.disposeRNNoise();',
    '      }',
    '    };',
    '  }',
    '  initRNNoise(bytes) {',
    '    if (this.disposed || this.rnn || typeof WebAssembly === "undefined") return;',
    '    let mem = null;',
    '    const imports = {',
    '      a: {',
    '        a: (req) => {',
    '          if (!mem) return 0;',
    '          try {',
    '            const pages = ((req - mem.buffer.byteLength + 65535) >>> 16);',
    '            if (pages > 0) mem.grow(pages);',
    '            return 1;',
    '          } catch (_) { return 0; }',
    '        },',
    '        b: (dest, src, num) => {',
    '          if (!mem) return;',
    '          new Uint8Array(mem.buffer).copyWithin(dest, src, src + num);',
    '        }',
    '      }',
    '    };',
    '    WebAssembly.instantiate(bytes, imports).then((res) => {',
    '      const ex = res && res.instance && res.instance.exports;',
    '      if (this.disposed || !ex || !ex.c || !ex.f || !ex.g || !ex.j) {',
    '        this.port.postMessage({ type: "rnnoise-status", ready: false, active: false });',
    '        return;',
    '      }',
    '      mem = ex.c;',
    '      if (typeof ex.d === "function") ex.d();',
    '      const st = ex.f(0);',
    '      const inPtr = ex.g(480 * 4);',
    '      const outPtr = ex.g(480 * 4);',
    '      if (!st || !inPtr || !outPtr) {',
    '        this.port.postMessage({ type: "rnnoise-status", ready: false, active: false });',
    '        return;',
    '      }',
    '      this.rnn = ex;',
    '      this.rnnMem = mem;',
    '      this.rnnState = st;',
    '      this.rnnInPtr = inPtr;',
    '      this.rnnOutPtr = outPtr;',
    '      this.port.postMessage({ type: "rnnoise-status", ready: true, active: !!(this.rnnoiseEnabled && !this.forwardToWorker) });',
    '    }).catch(() => {',
    '      this.port.postMessage({ type: "rnnoise-status", ready: false, active: false });',
    '    });',
    '  }',
    '  disposeRNNoise() {',
    '    this.disposed = true;',
    '    this.forwardToWorker = false;',
    '    if (this.workerPort) {',
    '      try { this.workerPort.close(); } catch (_) {}',
    '      this.workerPort = null;',
    '    }',
    '    if (this.rnn) {',
    '      try {',
    '        if (this.rnnInPtr && this.rnn.i) this.rnn.i(this.rnnInPtr);',
    '        if (this.rnnOutPtr && this.rnn.i) this.rnn.i(this.rnnOutPtr);',
    '        if (this.rnnState && this.rnn.h) this.rnn.h(this.rnnState);',
    '      } catch (_) {}',
    '    }',
    '    this.rnn = null;',
    '    this.rnnMem = null;',
    '    this.rnnState = 0;',
    '    this.rnnInPtr = 0;',
    '    this.rnnOutPtr = 0;',
    '  }',
    '  resample(input, fromRate, toRate) {',
    '    if (!fromRate || fromRate === toRate) return input;',
    '    const n = input.length;',
    '    if (n === 0) return input;',
    '    if (!this.rsReady) {',
    '      this.rsH0 = input[0];',
    '      this.rsH1 = input[0];',
    '      this.rsH2 = input[0];',
    '      this.rsPos = 0;',
    '      this.rsReady = true;',
    '    }',
    '    const ratio = fromRate / toRate;',
    '    const need = Math.ceil((n + 4) / ratio) + 4;',
    '    if (this.rsOut.length < need) {',
    '      this.rsOut = new Float32Array(need * 2);',
    '    }',
    '    const out = this.rsOut;',
    '    const h0 = this.rsH0;',
    '    const h1 = this.rsH1;',
    '    const h2 = this.rsH2;',
    '    let pos = this.rsPos;',
    '    let written = 0;',
    '    if (n >= 3) {',
    '      const limit = n - 2;',
    '      while (pos < limit) {',
    '        const i = Math.floor(pos);',
    '        const t = pos - i;',
    '        const im1 = i - 1;',
    '        const y0 = im1 >= 0 ? input[im1] : (im1 === -1 ? h2 : (im1 === -2 ? h1 : h0));',
    '        const y1 = i >= 0 ? input[i] : (i === -1 ? h2 : h1);',
    '        const ip1 = i + 1;',
    '        const y2 = ip1 >= 0 ? input[ip1] : h2;',
    '        const y3 = input[i + 2];',
    '        const c0 = y1;',
    '        const c1 = 0.5 * (y2 - y0);',
    '        const c2 = y0 - 2.5 * y1 + 2.0 * y2 - 0.5 * y3;',
    '        const c3 = 0.5 * (y3 - y0) + 1.5 * (y1 - y2);',
    '        out[written++] = ((c3 * t + c2) * t + c1) * t + c0;',
    '        pos += ratio;',
    '      }',
    '      this.rsH0 = input[n - 3];',
    '      this.rsH1 = input[n - 2];',
    '      this.rsH2 = input[n - 1];',
    '    } else {',
    '      for (let k = 0; k < n; k++) {',
    '        this.rsH0 = this.rsH1;',
    '        this.rsH1 = this.rsH2;',
    '        this.rsH2 = input[k];',
    '      }',
    '    }',
    '    this.rsPos = pos - n;',
    '    return out.subarray(0, written);',
    '  }',
    '  process(inputs) {',
    '    const ch = inputs && inputs[0] && inputs[0][0];',
    '    if (!ch || !ch.length) return true;',
    '    const data = this.resample(ch, sampleRate, this.targetRate);',
    '    if (this.accLen + data.length > this.acc.length) {',
    '      const grown = new Float32Array((this.accLen + data.length) * 2);',
    '      grown.set(this.acc.subarray(0, this.accLen), 0);',
    '      this.acc = grown;',
    '    }',
    '    this.acc.set(data, this.accLen);',
    '    this.accLen += data.length;',
    '    let offset = 0;',
    '    const useWorker = !!(this.forwardToWorker && this.workerPort && this.targetRate === 48000);',
    '    const useRNN = !useWorker && !!(this.rnnoiseEnabled && this.rnn && this.rnnState && this.targetRate === 48000 && (this.frameSamples % 480 === 0));',
    '    while (offset + this.frameSamples <= this.accLen) {',
    '      if (useWorker) {',
    '        const f32 = new Float32Array(this.frameSamples);',
    '        f32.set(this.acc.subarray(offset, offset + this.frameSamples), 0);',
    '        this.workerPort.postMessage(f32, [f32.buffer]);',
    '      } else {',
    '        const pcm = new Int16Array(this.frameSamples);',
    '        if (useRNN) {',
    '          const hops = this.frameSamples / 480;',
    '          for (let h = 0; h < hops; h++) {',
    '            const base = offset + h * 480;',
    '            const inView = new Float32Array(this.rnnMem.buffer, this.rnnInPtr, 480);',
    '            for (let i = 0; i < 480; i++) {',
    '              let s = this.acc[base + i];',
    '              if (s > 1) s = 1; else if (s < -1) s = -1;',
    '              inView[i] = s * 32768.0;',
    '            }',
    '            this.rnn.j(this.rnnState, this.rnnOutPtr, this.rnnInPtr);',
    '            const outView = new Float32Array(this.rnnMem.buffer, this.rnnOutPtr, 480);',
    '            const dstBase = h * 480;',
    '            for (let i = 0; i < 480; i++) {',
    '              let v = Math.round(outView[i]);',
    '              if (v > 32767) v = 32767; else if (v < -32768) v = -32768;',
    '              pcm[dstBase + i] = v;',
    '            }',
    '          }',
    '        } else {',
    '          for (let i = 0; i < this.frameSamples; i++) {',
    '            const s = Math.max(-1, Math.min(1, this.acc[offset + i]));',
    '            pcm[i] = s < 0 ? (s * 32768) : (s * 32767);',
    '          }',
    '        }',
    '        this.port.postMessage(pcm.buffer, [pcm.buffer]);',
    '      }',
    '      offset += this.frameSamples;',
    '    }',
    '    if (offset > 0) {',
    '      const rem = this.accLen - offset;',
    '      if (rem > 0) this.acc.copyWithin(0, offset, this.accLen);',
    '      this.accLen = rem;',
    '    }',
    '    return true;',
    '  }',
    '}',
    'class LPPlaybackProcessor extends AudioWorkletProcessor {',
    '  constructor(options) {',
    '    super();',
    '    const po = (options && options.processorOptions) || {};',
    '    this.sourceRate = po.sourceRate || 48000;',
    '    this.capacity = Math.max(16384, Math.round(sampleRate * 0.4));',
    '    this.ring = new Float32Array(this.capacity);',
    '    this.readIdx = 0;',
    '    this.writeIdx = 0;',
    '    this.available = 0;',
    '    this.primed = false;',
    '    this.minPrime = Math.round(sampleRate * 0.03);',
    '    this.maxBuffered = Math.round(sampleRate * 0.16);',
    '    this.fadeLen = Math.max(32, Math.round(sampleRate * 0.003));',
    '    this.fadeInLeft = 0;',
    '    this.fadeStart = 0;',
    '    this.lastOut = 0;',
    '    this.rsPos = 0;',
    '    this.rsH0 = 0;',
    '    this.rsH1 = 0;',
    '    this.rsH2 = 0;',
    '    this.rsReady = false;',
    '    this.port.onmessage = (ev) => {',
    '      if (!(ev.data instanceof ArrayBuffer)) return;',
    '      const int16 = new Int16Array(ev.data);',
    '      const n = int16.length;',
    '      if (!n) return;',
    '      if (this.sourceRate === sampleRate) {',
    '        for (let i = 0; i < n; i++) {',
    '          this.pushSample(int16[i] / 32768.0);',
    '        }',
    '      } else {',
    '        if (!this.rsReady) {',
    '          const first = int16[0] / 32768.0;',
    '          this.rsH0 = first;',
    '          this.rsH1 = first;',
    '          this.rsH2 = first;',
    '          this.rsPos = 0;',
    '          this.rsReady = true;',
    '        }',
    '        const ratio = this.sourceRate / sampleRate;',
    '        const h0 = this.rsH0;',
    '        const h1 = this.rsH1;',
    '        const h2 = this.rsH2;',
    '        let pos = this.rsPos;',
    '        if (n >= 3) {',
    '          const limit = n - 2;',
    '          while (pos < limit) {',
    '            const i = Math.floor(pos);',
    '            const t = pos - i;',
    '            const im1 = i - 1;',
    '            const y0 = im1 >= 0 ? (int16[im1] / 32768.0) : (im1 === -1 ? h2 : (im1 === -2 ? h1 : h0));',
    '            const y1 = i >= 0 ? (int16[i] / 32768.0) : (i === -1 ? h2 : h1);',
    '            const ip1 = i + 1;',
    '            const y2 = ip1 >= 0 ? (int16[ip1] / 32768.0) : h2;',
    '            const y3 = int16[i + 2] / 32768.0;',
    '            const c0 = y1;',
    '            const c1 = 0.5 * (y2 - y0);',
    '            const c2 = y0 - 2.5 * y1 + 2.0 * y2 - 0.5 * y3;',
    '            const c3 = 0.5 * (y3 - y0) + 1.5 * (y1 - y2);',
    '            let s = ((c3 * t + c2) * t + c1) * t + c0;',
    '            if (s > 1) s = 1; else if (s < -1) s = -1;',
    '            this.pushSample(s);',
    '            pos += ratio;',
    '          }',
    '          this.rsH0 = int16[n - 3] / 32768.0;',
    '          this.rsH1 = int16[n - 2] / 32768.0;',
    '          this.rsH2 = int16[n - 1] / 32768.0;',
    '        } else {',
    '          for (let k = 0; k < n; k++) {',
    '            this.rsH0 = this.rsH1;',
    '            this.rsH1 = this.rsH2;',
    '            this.rsH2 = int16[k] / 32768.0;',
    '          }',
    '        }',
    '        this.rsPos = pos - n;',
    '      }',
    '      if (this.available > this.maxBuffered) {',
    '        const drop = this.available - this.minPrime;',
    '        const newRead = (this.readIdx + drop) % this.capacity;',
    '        const xfade = Math.min(this.fadeLen, this.minPrime, drop);',
    '        for (let k = 0; k < xfade; k++) {',
    '          const t = (k + 1) / (xfade + 1);',
    '          const oldPos = (this.readIdx + k) % this.capacity;',
    '          const newPos = (newRead + k) % this.capacity;',
    '          this.ring[newPos] = this.ring[oldPos] * (1 - t) + this.ring[newPos] * t;',
    '        }',
    '        this.readIdx = newRead;',
    '        this.available -= drop;',
    '      }',
    '      if (!this.primed && this.available >= this.minPrime) {',
    '        this.primed = true;',
    '        this.fadeInLeft = this.fadeLen;',
    '        this.fadeStart = this.lastOut;',
    '      }',
    '    };',
    '  }',
    '  pushSample(s) {',
    '    this.ring[this.writeIdx] = s;',
    '    this.writeIdx = (this.writeIdx + 1) % this.capacity;',
    '    if (this.available < this.capacity) {',
    '      this.available++;',
    '    } else {',
    '      this.readIdx = (this.readIdx + 1) % this.capacity;',
    '    }',
    '  }',
    '  process(_inputs, outputs) {',
    '    const out = outputs && outputs[0] && outputs[0][0];',
    '    if (!out) return true;',
    '    if (!this.primed || this.available === 0) {',
    '      this.primed = false;',
    '      if (this.lastOut === 0) {',
    '        out.fill(0);',
    '      } else {',
    '        for (let i = 0; i < out.length; i++) {',
    '          this.lastOut *= 0.96;',
    '          if (Math.abs(this.lastOut) < 1e-5) this.lastOut = 0;',
    '          out[i] = this.lastOut;',
    '        }',
    '      }',
    '      return true;',
    '    }',
    '    for (let i = 0; i < out.length; i++) {',
    '      if (this.available > 0) {',
    '        let s = this.ring[this.readIdx];',
    '        this.readIdx = (this.readIdx + 1) % this.capacity;',
    '        this.available--;',
    '        if (this.fadeInLeft > 0) {',
    '          const progress = 1 - (this.fadeInLeft / this.fadeLen);',
    '          const g = 0.5 - 0.5 * Math.cos(Math.PI * progress);',
    '          s = this.fadeStart * (1 - g) + s * g;',
    '          this.fadeInLeft--;',
    '        }',
    '        if (s > 1) s = 1; else if (s < -1) s = -1;',
    '        out[i] = s;',
    '        this.lastOut = s;',
    '      } else {',
    '        this.primed = false;',
    '        this.lastOut *= 0.96;',
    '        if (Math.abs(this.lastOut) < 1e-5) this.lastOut = 0;',
    '        out[i] = this.lastOut;',
    '      }',
    '    }',
    '    return true;',
    '  }',
    '}',
    'registerProcessor("lp-capture-processor", LPCaptureProcessor);',
    'registerProcessor("lp-playback-processor", LPPlaybackProcessor);'
  ].join('\n');

  function supportsAudioContextSinkId() {
    const Ctx = window.AudioContext || window.webkitAudioContext;
    return !!(Ctx && Ctx.prototype && typeof Ctx.prototype.setSinkId === 'function');
  }

  function supportsElementSinkId() {
    return typeof HTMLMediaElement !== 'undefined' &&
      HTMLMediaElement.prototype &&
      typeof HTMLMediaElement.prototype.setSinkId === 'function';
  }

  function isOutputRoutingSupported() {
    return supportsAudioContextSinkId() || supportsElementSinkId();
  }

  // --- Low-Latency WebAudio (AudioWorklet + ScriptProcessor fallback) <-> Go Loopback Binary PCM Bridge ---
  const audioBridge = {
    ws: null,
    ctx: null,
    stream: null,
    source: null,
    captureNode: null,
    playbackNode: null,
    playbackTarget: null,
    sinkDest: null,
    sinkAudio: null,
    silentGain: null,
    usingWorklet: false,
    nextPlayTime: 0,
    sampleRate: 48000,
    frameSamples: 960,
    pcmAcc: new Float32Array(0),
    activeInputDeviceId: '',
    activeOutputDeviceId: '',
    activeAEC: true,
    activeDenoise: true,
    activeDenoiseMode: 'ai',
    activeAGC: true,
    rnnoiseReady: false,
    rnnoiseActive: false,
    dfWorker: null,
    dfReady: false,
    dfLoading: false,
    dfOverloaded: false,
    dfFailed: false,
    dfInitMs: 0,
    externalDenoiseKind: '',
    startGen: 0,
    reconnectTimer: null,
    reconnectAttempts: 0,

    isRunning() {
      return !!(this.ctx && this.ws && (this.ws.readyState === WebSocket.OPEN || this.ws.readyState === WebSocket.CONNECTING));
    },

    hasActiveResources() {
      return !!(this.ctx || this.stream || this.ws || this.reconnectTimer || this.sinkAudio || this.dfWorker);
    },

    setExternalDenoiseKind(kind) {
      const norm = (kind === 'dfn3' || kind === 'rnnoise') ? kind : '';
      this.externalDenoiseKind = norm;
      this.rnnoiseActive = (norm === 'rnnoise');
      if (backend()) {
        if (typeof backend().SetVoiceExternalDenoiseKind === 'function') {
          try { backend().SetVoiceExternalDenoiseKind(norm); } catch (_) {}
        } else if (typeof backend().SetVoiceExternalDenoise === 'function') {
          try { backend().SetVoiceExternalDenoise(norm !== ''); } catch (_) {}
        }
      }
      updateDenoiseRuntimeHint();
    },

    _fallbackFromDFWorker(worker, isOverload) {
      if (isOverload) {
        this.dfOverloaded = true;
      } else {
        this.dfFailed = true;
      }
      this.dfReady = false;
      this.dfLoading = false;
      if (worker && this.dfWorker === worker) {
        try {
          worker.onmessage = null;
          worker.onerror = null;
          worker.postMessage({ type: 'dispose' });
          worker.terminate();
        } catch (_) {}
        this.dfWorker = null;
      }
      const wantAI = this.activeDenoiseMode === 'ai';
      if (this.captureNode && this.usingWorklet && this.captureNode.port) {
        try {
          this.captureNode.port.postMessage({ type: 'set-worker-forward', enabled: false });
          this.captureNode.port.postMessage({ type: 'rnnoise-enable', enabled: wantAI });
        } catch (_) {}
      }
      this.setExternalDenoiseKind(wantAI && this.rnnoiseReady ? 'rnnoise' : '');
      if (isOverload && app()) {
        app().addLog('voice', '检测到 CPU 负载较高，AI 降噪已自动切换为轻量 RNNoise 保障游戏帧率');
      }
    },

    _attachWorkerToCapture() {
      if (!this.dfWorker || !this.dfReady || !this.captureNode || !this.usingWorklet || !this.captureNode.port) {
        return false;
      }
      if (typeof MessageChannel !== 'function') return false;
      try {
        const ch = new MessageChannel();
        this.dfWorker.postMessage({ type: 'set-enabled', enabled: true });
        this.captureNode.port.postMessage({ type: 'attach-worker-port', port: ch.port1 }, [ch.port1]);
        this.dfWorker.postMessage({ type: 'attach-port', port: ch.port2 }, [ch.port2]);
        this.captureNode.port.postMessage({ type: 'rnnoise-enable', enabled: false });
        this.captureNode.port.postMessage({ type: 'set-worker-forward', enabled: true });
        this.setExternalDenoiseKind('dfn3');
        return true;
      } catch (_) {
        return false;
      }
    },

    _startDFWorker(gen) {
      if (this.dfOverloaded || this.dfFailed || typeof Worker !== 'function') {
        return;
      }
      if (this.dfWorker) {
        if (this.dfReady && this.activeDenoiseMode === 'ai' && this.externalDenoiseKind !== 'dfn3') {
          if (this.usingWorklet) {
            if (!this._attachWorkerToCapture()) {
              this._fallbackFromDFWorker(this.dfWorker, false);
            }
          } else {
            this.dfWorker.postMessage({ type: 'set-enabled', enabled: true });
            this.setExternalDenoiseKind('dfn3');
          }
        }
        return;
      }
      this.dfLoading = true;
      updateDenoiseRuntimeHint();
      let worker;
      try {
        worker = new Worker('vendor/deepfilternet/df-worker.js');
      } catch (_) {
        this.dfLoading = false;
        this.dfFailed = true;
        updateDenoiseRuntimeHint();
        return;
      }
      this.dfWorker = worker;
      worker.onmessage = (ev) => {
        if (gen !== this.startGen || this.dfWorker !== worker) return;
        const msg = ev && ev.data;
        if (!msg || typeof msg !== 'object') return;
        if (msg.type === 'ready') {
          this.dfReady = true;
          this.dfLoading = false;
          this.dfInitMs = msg.initMs || 0;
          if (this.activeDenoiseMode === 'ai' && !this.dfOverloaded) {
            if (this.usingWorklet) {
              if (!this._attachWorkerToCapture()) {
                this._fallbackFromDFWorker(worker, false);
                return;
              }
            } else {
              worker.postMessage({ type: 'set-enabled', enabled: true });
              this.setExternalDenoiseKind('dfn3');
            }
          } else {
            worker.postMessage({ type: 'set-enabled', enabled: false });
          }
          updateDenoiseRuntimeHint();
        } else if (msg.type === 'frame' && msg.buffer instanceof ArrayBuffer) {
          if (this.activeDenoiseMode === 'ai' && this.dfReady && !this.dfOverloaded &&
              this.ws && this.ws.readyState === WebSocket.OPEN) {
            this.ws.send(msg.buffer);
          }
        } else if (msg.type === 'overload') {
          this._fallbackFromDFWorker(worker, true);
        } else if (msg.type === 'error') {
          this._fallbackFromDFWorker(worker, false);
        }
      };
      worker.onerror = () => {
        if (gen !== this.startGen || this.dfWorker !== worker) return;
        this._fallbackFromDFWorker(worker, false);
      };
      try {
        worker.postMessage({
          type: 'init',
          wasmUrl: 'df_bg.wasm.gz',
          modelUrl: 'DeepFilterNet3_onnx.tar.gz',
          speechAttenuationDb: 25,
          maxLoad: 0.75
        });
      } catch (_) {
        this._fallbackFromDFWorker(worker, false);
      }
    },

    setDenoiseMode(mode, userTriggered) {
      const norm = normalizeDenoiseMode(mode, true);
      this.activeDenoiseMode = norm;
      this.activeDenoise = norm !== 'off';
      const wantAI = norm === 'ai';

      if (wantAI && userTriggered) {
        // Explicit user re-enabling of AI denoise allows retrying after a transient CPU spike.
        this.dfOverloaded = false;
        this.dfFailed = false;
      }

      if (wantAI && !this.dfOverloaded && !this.dfFailed && this.dfReady && this.dfWorker) {
        if (this.externalDenoiseKind === 'dfn3') {
          // Already attached and streaming through DeepFilterNet3 Worker: avoid recreating MessageChannel.
          updateDenoiseRuntimeHint();
          return;
        }
        if (this.captureNode && this.usingWorklet && this.captureNode.port) {
          if (this._attachWorkerToCapture()) {
            return;
          }
        } else if (this.captureNode) {
          try { this.dfWorker.postMessage({ type: 'set-enabled', enabled: true }); } catch (_) {}
          this.setExternalDenoiseKind('dfn3');
          return;
        }
      }

      // Disable DFN3 worker forwarding whenever not actively running DFN3.
      if (this.captureNode && this.usingWorklet && this.captureNode.port) {
        try { this.captureNode.port.postMessage({ type: 'set-worker-forward', enabled: false }); } catch (_) {}
      }
      if (this.dfWorker) {
        try { this.dfWorker.postMessage({ type: 'set-enabled', enabled: false }); } catch (_) {}
      }

      if (this.captureNode && this.usingWorklet && this.captureNode.port) {
        try { this.captureNode.port.postMessage({ type: 'rnnoise-enable', enabled: wantAI }); } catch (_) {}
        this.setExternalDenoiseKind(wantAI && this.rnnoiseReady ? 'rnnoise' : '');
      } else {
        this.setExternalDenoiseKind('');
      }

      if (wantAI && this.isRunning() && this.captureNode && !this.dfOverloaded && !this.dfFailed && !this.dfLoading) {
        this._startDFWorker(this.startGen);
      }
    },

    async setOutputDevice(deviceId) {
      const targetId = deviceId || '';
      this.activeOutputDeviceId = targetId;
      if (!this.ctx) return true;
      if (typeof this.ctx.setSinkId === 'function') {
        try {
          await this.ctx.setSinkId(targetId);
          return true;
        } catch (err) {
          if (app()) app().addLog('voice', '切换音频输出设备失败：' + (err && err.message ? err.message : err));
          return false;
        }
      }
      if (this.sinkAudio && typeof this.sinkAudio.setSinkId === 'function') {
        try {
          await this.sinkAudio.setSinkId(targetId);
          return true;
        } catch (err) {
          if (app()) app().addLog('voice', '切换音频输出设备失败：' + (err && err.message ? err.message : err));
          return false;
        }
      }
      return false;
    },

    _cleanup() {
      if (this.reconnectTimer) {
        clearTimeout(this.reconnectTimer);
        this.reconnectTimer = null;
      }
      if (this.dfWorker) {
        try {
          this.dfWorker.onmessage = null;
          this.dfWorker.onerror = null;
          this.dfWorker.postMessage({ type: 'dispose' });
          this.dfWorker.terminate();
        } catch (_) {}
        this.dfWorker = null;
      }
      this.dfReady = false;
      this.dfLoading = false;
      if (this.captureNode) {
        try {
          if (this.captureNode.port) {
            try { this.captureNode.port.postMessage({ type: 'dispose' }); } catch (_) {}
            this.captureNode.port.onmessage = null;
          }
          if ('onaudioprocess' in this.captureNode) this.captureNode.onaudioprocess = null;
          this.captureNode.disconnect();
        } catch (_) {}
        this.captureNode = null;
      }
      if (this.playbackNode) {
        try { this.playbackNode.disconnect(); } catch (_) {}
        this.playbackNode = null;
      }
      if (this.silentGain) {
        try { this.silentGain.disconnect(); } catch (_) {}
        this.silentGain = null;
      }
      if (this.source) {
        try { this.source.disconnect(); } catch (_) {}
        this.source = null;
      }
      if (this.sinkAudio) {
        try {
          this.sinkAudio.pause();
          this.sinkAudio.srcObject = null;
        } catch (_) {}
        this.sinkAudio = null;
      }
      this.sinkDest = null;
      this.playbackTarget = null;
      if (this.stream) {
        this.stream.getTracks().forEach(function (t) {
          try {
            t.onended = null;
            t.stop();
          } catch (_) {}
        });
        this.stream = null;
      }
      if (this.ws) {
        try {
          this.ws.onopen = null;
          this.ws.onmessage = null;
          this.ws.onclose = null;
          this.ws.onerror = null;
          this.ws.close();
        } catch (_) {}
        this.ws = null;
      }
      if (this.ctx) {
        try { this.ctx.close(); } catch (_) {}
        this.ctx = null;
      }
      this.usingWorklet = false;
      this.rnnoiseReady = false;
      this.setExternalDenoiseKind('');
      this.pcmAcc = new Float32Array(0);
    },

    async start(isReconnect) {
      const gen = ++this.startGen;
      if (!isReconnect) {
        this.reconnectAttempts = 0;
      }
      this._cleanup();
      if (!backend() || typeof backend().VoiceAudioBridgeURL !== 'function') return;
      try {
        const info = await backend().VoiceAudioBridgeURL();
        if (gen !== this.startGen) return;
        if (!info || !info.url) return;
        this.sampleRate = info.sample_rate || 48000;
        this.frameSamples = info.frame_samples || 960;

        const AudioCtx = window.AudioContext || window.webkitAudioContext;
        if (!AudioCtx) return;
        const ctx = new AudioCtx({ sampleRate: this.sampleRate, latencyHint: 'interactive' });
        this.ctx = ctx;
        if (ctx.state === 'suspended' && typeof ctx.resume === 'function') {
          await ctx.resume().catch(function () {});
          if (gen !== this.startGen) {
            try { ctx.close(); } catch (_) {}
            return;
          }
        }

        this.playbackTarget = ctx.destination;
        this.activeOutputDeviceId = selectedOutputDeviceId || '';
        if (typeof ctx.setSinkId === 'function') {
          if (selectedOutputDeviceId) {
            await ctx.setSinkId(selectedOutputDeviceId).catch(function () {});
            if (gen !== this.startGen) {
              try { ctx.close(); } catch (_) {}
              return;
            }
          }
        } else if (supportsElementSinkId() && typeof ctx.createMediaStreamDestination === 'function') {
          try {
            const dest = ctx.createMediaStreamDestination();
            const audioEl = new Audio();
            audioEl.autoplay = true;
            audioEl.srcObject = dest.stream;
            if (selectedOutputDeviceId) {
              await audioEl.setSinkId(selectedOutputDeviceId).catch(function () {});
            }
            await audioEl.play().catch(function () {});
            if (gen !== this.startGen) {
              try { audioEl.pause(); audioEl.srcObject = null; ctx.close(); } catch (_) {}
              return;
            }
            this.sinkDest = dest;
            this.sinkAudio = audioEl;
            this.playbackTarget = dest;
          } catch (_) {
            this.playbackTarget = ctx.destination;
          }
        }

        // Prefer AudioWorklet via inline Blob URL; fall back cleanly to ScriptProcessorNode if unsupported.
        this.usingWorklet = false;
        if (ctx.audioWorklet && typeof AudioWorkletNode === 'function' && typeof Blob === 'function' && typeof URL !== 'undefined') {
          let blobUrl = '';
          try {
            const blob = new Blob([WORKLET_PROCESSOR_SOURCE], { type: 'application/javascript' });
            blobUrl = URL.createObjectURL(blob);
            await ctx.audioWorklet.addModule(blobUrl);
            if (gen !== this.startGen) {
              try { ctx.close(); } catch (_) {}
              return;
            }
            this.playbackNode = new AudioWorkletNode(ctx, 'lp-playback-processor', {
              numberOfInputs: 0,
              numberOfOutputs: 1,
              outputChannelCount: [1],
              processorOptions: { sourceRate: this.sampleRate }
            });
            this.playbackNode.connect(this.playbackTarget);
            this.usingWorklet = true;
          } catch (_) {
            this.usingWorklet = false;
            if (this.playbackNode) {
              try { this.playbackNode.disconnect(); } catch (__) {}
              this.playbackNode = null;
            }
          } finally {
            if (blobUrl) {
              try { URL.revokeObjectURL(blobUrl); } catch (__) {}
            }
          }
        }

        if (gen !== this.startGen) {
          try { ctx.close(); } catch (_) {}
          return;
        }

        const ws = new WebSocket(info.url);
        ws.binaryType = 'arraybuffer';
        this.ws = ws;
        this.nextPlayTime = 0;

        ws.onopen = () => {
          if (gen === this.startGen) {
            this.reconnectAttempts = 0;
          }
        };

        ws.onclose = () => {
          if (gen !== this.startGen || this.ws !== ws) return;
          const needAudio = !!(voiceState.connected || voiceState.local_preview_only);
          if (!needAudio) {
            this._cleanup();
            return;
          }
          if (this.reconnectAttempts >= 5) {
            this._cleanup();
            if (app()) app().addLog('voice', '本地音频桥接断开且重连失败，请重新加入语音频道');
            return;
          }
          const delay = Math.min(5000, 400 * Math.pow(2, this.reconnectAttempts));
          this.reconnectAttempts++;
          this.reconnectTimer = setTimeout(() => {
            this.reconnectTimer = null;
            if (gen === this.startGen && (voiceState.connected || voiceState.local_preview_only)) {
              this.start(true);
            }
          }, delay);
        };

        ws.onmessage = (ev) => {
          if (gen !== this.startGen || !(ev.data instanceof ArrayBuffer) || !this.ctx) return;
          if (this.usingWorklet && this.playbackNode) {
            this.playbackNode.port.postMessage(ev.data, [ev.data]);
            return;
          }
          const int16 = new Int16Array(ev.data);
          if (!int16.length) return;
          const buf = this.ctx.createBuffer(1, int16.length, this.sampleRate);
          const ch = buf.getChannelData(0);
          for (let i = 0; i < int16.length; i++) {
            ch[i] = int16[i] / 32768.0;
          }
          const src = this.ctx.createBufferSource();
          src.buffer = buf;
          src.connect(this.playbackTarget || this.ctx.destination);
          const now = this.ctx.currentTime;
          if (this.nextPlayTime < now || this.nextPlayTime > now + 0.16) {
            this.nextPlayTime = now + 0.02;
          }
          src.start(this.nextPlayTime);
          this.nextPlayTime += buf.duration;
        };

        const dMode = normalizeDenoiseMode(voiceSettings.denoise_mode, voiceSettings.denoise_enabled !== false);
        this.activeInputDeviceId = selectedInputDeviceId;
        this.activeAEC = !!voiceSettings.aec_enabled;
        this.activeDenoiseMode = dMode;
        this.activeDenoise = dMode !== 'off';
        this.activeAGC = !!voiceSettings.agc_enabled;

        if (navigator.mediaDevices && navigator.mediaDevices.getUserMedia) {
          // Disable browser built-in noiseSuppression and autoGainControl so:
          //   1) DeepFilterNet3 / RNNoise WASM / Go 48kHz STFT receives clean raw audio (no double-suppression distortion)
          //   2) Go post-denoise AGC runs strictly AFTER denoising (no pre-denoise noise pumping).
          // Keep Chromium WebRTC AEC3 when AEC is enabled.
          const audioConstraints = {
            echoCancellation: this.activeAEC,
            noiseSuppression: false,
            autoGainControl: false,
            channelCount: 1,
            sampleRate: this.sampleRate
          };
          if (selectedInputDeviceId) {
            audioConstraints.deviceId = { ideal: selectedInputDeviceId };
          }
          try {
            const stream = await navigator.mediaDevices.getUserMedia({ audio: audioConstraints, video: false });
            if (gen !== this.startGen || !this.ctx) {
              stream.getTracks().forEach(function (t) { try { t.stop(); } catch (_) {} });
              return;
            }
            this.stream = stream;
            const audioTrack = stream.getAudioTracks && stream.getAudioTracks()[0];
            if (audioTrack) {
              audioTrack.onended = () => {
                if (gen !== this.startGen || this.stream !== stream) return;
                const stillActive = !!(voiceState.connected || voiceState.local_preview_only);
                if (!stillActive) return;
                if (selectedInputDeviceId) {
                  selectedInputDeviceId = '';
                  try { localStorage.setItem('lp_voice_in_dev', ''); } catch (_) {}
                }
                if (app()) app().showToast('检测到当前麦克风断开，已自动切回系统默认麦克风', true);
                refreshAudioDeviceList({ requestPermission: false }).catch(function () {});
                this.start(true);
              };
            }
            this.source = this.ctx.createMediaStreamSource(this.stream);
            const silent = this.ctx.createGain();
            silent.gain.value = 0;
            this.silentGain = silent;

            if (this.usingWorklet) {
              const wantAI = this.activeDenoiseMode === 'ai';
              const capNode = new AudioWorkletNode(this.ctx, 'lp-capture-processor', {
                numberOfInputs: 1,
                numberOfOutputs: 1,
                outputChannelCount: [1],
                processorOptions: {
                  targetRate: this.sampleRate,
                  frameSamples: this.frameSamples,
                  rnnoiseEnabled: wantAI
                }
              });
              capNode.port.onmessage = (ev) => {
                if (gen !== this.startGen) return;
                const d = ev && ev.data;
                if (d instanceof ArrayBuffer) {
                  if (this.ws && this.ws.readyState === WebSocket.OPEN) {
                    this.ws.send(d);
                  }
                } else if (d && typeof d === 'object' && d.type === 'rnnoise-status') {
                  this.rnnoiseReady = !!d.ready;
                  if (this.externalDenoiseKind !== 'dfn3') {
                    this.setExternalDenoiseKind(d.active ? 'rnnoise' : '');
                  }
                }
              };
              this.captureNode = capNode;
              this.source.connect(capNode);
              capNode.connect(silent);
              silent.connect(this.ctx.destination);

              // Load local embedded rnnoise.wasm for instant warm-up and automatic CPU-overload fallback.
              loadRNNoiseWasmBytes().then((bytes) => {
                if (gen !== this.startGen || this.captureNode !== capNode || !bytes) return;
                const copy = bytes.slice(0);
                capNode.port.postMessage({ type: 'rnnoise-wasm', bytes: copy }, [copy]);
              }).catch(() => {
                if (gen === this.startGen && this.externalDenoiseKind !== 'dfn3') {
                  this.rnnoiseReady = false;
                  this.setExternalDenoiseKind('');
                }
              });

              // Launch flagship DeepFilterNet3 48kHz Dedicated Web Worker when in 'ai' mode.
              if (this.activeDenoiseMode === 'ai') {
                this._startDFWorker(gen);
              }
            } else {
              // Fallback for WebViews without AudioWorklet support (still supports DeepFilterNet3 Worker!).
              const proc = this.ctx.createScriptProcessor(1024, 1, 1);
              this.captureNode = proc;
              this.pcmAcc = new Float32Array(0);
              const inRate = this.ctx.sampleRate || this.sampleRate;
              const resampler = createContinuousResampler(inRate, this.sampleRate);
              proc.onaudioprocess = (e) => {
                if (gen !== this.startGen || !this.ws || this.ws.readyState !== WebSocket.OPEN) return;
                const input = e.inputBuffer.getChannelData(0);
                const resampled = resampler(input);
                const combined = new Float32Array(this.pcmAcc.length + resampled.length);
                combined.set(this.pcmAcc, 0);
                combined.set(resampled, this.pcmAcc.length);
                let offset = 0;
                const useDF = this.activeDenoiseMode === 'ai' && this.dfReady && !this.dfOverloaded && this.dfWorker;
                while (offset + this.frameSamples <= combined.length) {
                  if (useDF) {
                    const f32 = new Float32Array(this.frameSamples);
                    f32.set(combined.subarray(offset, offset + this.frameSamples), 0);
                    this.dfWorker.postMessage({ type: 'process', pcm: f32 }, [f32.buffer]);
                  } else {
                    const out = new Int16Array(this.frameSamples);
                    for (let i = 0; i < this.frameSamples; i++) {
                      const s = Math.max(-1, Math.min(1, combined[offset + i]));
                      out[i] = s < 0 ? s * 32768 : s * 32767;
                    }
                    this.ws.send(out.buffer);
                  }
                  offset += this.frameSamples;
                }
                this.pcmAcc = combined.slice(offset);
              };
              this.source.connect(proc);
              proc.connect(silent);
              silent.connect(this.ctx.destination);
              if (this.activeDenoiseMode === 'ai') {
                this._startDFWorker(gen);
              }
            }
          } catch (micErr) {
            if (gen === this.startGen && app()) {
              app().addLog('voice', '麦克风采集未开启（可正常收听队友语音）：' + (micErr && micErr.message ? micErr.message : micErr));
            }
          }
        }
      } catch (err) {
        if (gen === this.startGen) {
          this._cleanup();
          if (app()) {
            app().addLog('voice', '音频桥接初始化失败：' + (err && err.message ? err.message : err));
          }
        }
      }
    },

    stop() {
      this.startGen++;
      this.reconnectAttempts = 0;
      this.dfOverloaded = false;
      this.dfFailed = false;
      this._cleanup();
    }
  };

  function createContinuousResampler(fromRate, toRate) {
    if (!fromRate || fromRate === toRate) {
      return (input) => input;
    }
    const ratio = fromRate / toRate;
    let pos = 0;
    let h0 = 0;
    let h1 = 0;
    let h2 = 0;
    let ready = false;
    let outBuf = new Float32Array(2048);
    return (input) => {
      const n = input.length;
      if (!n) return input;
      if (!ready) {
        h0 = input[0];
        h1 = input[0];
        h2 = input[0];
        pos = 0;
        ready = true;
      }
      const need = Math.ceil((n + 4) / ratio) + 4;
      if (outBuf.length < need) {
        outBuf = new Float32Array(need * 2);
      }
      let written = 0;
      if (n >= 3) {
        const limit = n - 2;
        while (pos < limit) {
          const i = Math.floor(pos);
          const t = pos - i;
          const im1 = i - 1;
          const y0 = im1 >= 0 ? input[im1] : (im1 === -1 ? h2 : (im1 === -2 ? h1 : h0));
          const y1 = i >= 0 ? input[i] : (i === -1 ? h2 : h1);
          const ip1 = i + 1;
          const y2 = ip1 >= 0 ? input[ip1] : h2;
          const y3 = input[i + 2];
          const c0 = y1;
          const c1 = 0.5 * (y2 - y0);
          const c2 = y0 - 2.5 * y1 + 2.0 * y2 - 0.5 * y3;
          const c3 = 0.5 * (y3 - y0) + 1.5 * (y1 - y2);
          outBuf[written++] = ((c3 * t + c2) * t + c1) * t + c0;
          pos += ratio;
        }
        h0 = input[n - 3];
        h1 = input[n - 2];
        h2 = input[n - 1];
      } else {
        for (let k = 0; k < n; k++) {
          h0 = h1;
          h1 = h2;
          h2 = input[k];
        }
      }
      pos -= n;
      return outBuf.subarray(0, written);
    };
  }

  function badgeClass(mode) {
    switch (mode) {
      case 'host_lan': return 'voice-badge host-lan';
      case 'host_p2p': return 'voice-badge host-p2p';
      case 'host_tunnel_relay': return 'voice-badge host-relay';
      case 'vps_sfu': return 'voice-badge vps-sfu';
      default: return 'voice-badge disconnected';
    }
  }

  function renderBadgeContent(el, mode, text, isPreview) {
    if (!el) return;
    const label = text || '未连接语音';
    const key = (isPreview ? '1' : '0') + '|' + String(mode || '') + '|' + label;
    if (el.dataset.lpBadgeKey === key && el.childNodes.length > 0) {
      return;
    }
    el.dataset.lpBadgeKey = key;
    el.textContent = '';
    if (isPreview) {
      if (window.LPIcons) el.appendChild(window.LPIcons.create('mic', 11));
      const sp = document.createElement('span');
      sp.textContent = '离线试麦预览';
      el.appendChild(sp);
      return;
    }
    if (mode === 'host_lan' || mode === 'host_p2p' || mode === 'host_tunnel_relay' || mode === 'vps_sfu') {
      const dot = document.createElement('span');
      dot.className = 'voice-dot-mini ' + (mode === 'vps_sfu' ? 'vps' : (mode === 'host_tunnel_relay' ? 'warn' : 'ok'));
      el.appendChild(dot);
    }
    const sp = document.createElement('span');
    sp.textContent = label;
    el.appendChild(sp);
  }

  function updatePeerLookup(peers) {
    peerStateByID = {};
    (peers || []).forEach(function (p) {
      peerStateByID[String(p.peer_id)] = p;
    });
  }

  function renderVoiceDock() {
    const badge = voiceState.route_badge || { mode: 'disconnected', label: '未连接语音', detail: '' };
    const connected = !!voiceState.connected;
    const previewOnly = !connected && !!voiceState.local_preview_only;

    const dockCard = $('voiceDockCard');
    if (dockCard) {
      dockCard.classList.toggle('compact', !connected && !previewOnly);
    }

    const dot = $('voiceDockDot');
    if (dot) {
      dot.className = 'dot ' + (connected ? (badge.mode === 'vps_sfu' ? 'reconnecting' : 'online') : (previewOnly ? 'reconnecting' : ''));
    }
    const chEl = $('voiceDockChannel');
    if (chEl) {
      if (connected) {
        chEl.textContent = voiceState.channel_title || voiceState.channel_id || '语音频道';
      } else if (previewOnly) {
        chEl.textContent = '本地试麦中';
      } else {
        chEl.textContent = '语音 · 待机';
      }
    }
    const leaveBtn = $('voiceLeaveBtn');
    if (leaveBtn) leaveBtn.hidden = !connected;

    const badgeEl = $('voiceRouteBadge');
    if (badgeEl) {
      badgeEl.className = badgeClass(badge.mode);
      renderBadgeContent(badgeEl, badge.mode, badge.label || '未连接语音', previewOnly);
      badgeEl.title = badge.detail || '点击查看或切换语音路由策略';
    }
    const rttEl = $('voiceRouteRTT');
    if (rttEl) {
      if (connected && badge.rtt_ms > 0) {
        rttEl.textContent = badge.rtt_ms.toFixed(0) + 'ms' + (badge.loss_pct > 0.5 ? (' · ' + badge.loss_pct.toFixed(0) + '%丢') : '');
      } else {
        rttEl.textContent = '';
      }
    }
    const codecTag = voiceState.active_codec === 'opus_48k'
      ? 'Opus 48kHz'
      : (voiceState.active_codec === 'adpcm_24k' ? 'ADPCM 24kHz 兼容' : '');
    const detailEl = $('voiceRouteDetail');
    if (detailEl) {
      if (previewOnly) {
        detailEl.textContent = '本地试麦（48kHz Opus · 未发往网络）· 可调节降噪与阈值';
      } else {
        const baseDetail = badge.detail || '大厅直接开麦 · 房主掉线自动切 VPS 不断麦';
        detailEl.textContent = (connected && codecTag) ? (codecTag + ' · ' + baseDetail) : baseDetail;
      }
    }

    const meterWrap = $('voiceMicMeterWrap');
    const meterFill = $('voiceMicMeterFill');
    if (meterWrap && meterFill) {
      meterWrap.hidden = !connected && !previewOnly;
      const pct = Math.min(100, Math.round((voiceState.local_level || 0) * 260));
      meterFill.style.width = pct + '%';
      meterFill.classList.toggle('speaking', !!voiceState.local_speaking);
    }

    const modalMeter = $('voiceSettingsMeterFill');
    if (modalMeter) {
      const pct = Math.min(100, Math.round((voiceState.local_level || 0) * 260));
      modalMeter.style.width = pct + '%';
      modalMeter.classList.toggle('speaking', !!voiceState.local_speaking);
    }
    const modalBadge = $('voiceModalRouteBadge');
    const modalDesc = $('voiceModalRouteDesc');
    if (modalBadge) {
      modalBadge.className = badgeClass(badge.mode);
      renderBadgeContent(modalBadge, badge.mode, badge.label || '未连接语音', previewOnly);
    }
    if (modalDesc) {
      if (previewOnly) {
        modalDesc.textContent = '本地试麦已开启（48kHz Opus）：可实时查看电平、VAD 阈值线并对比降噪效果';
      } else {
        const baseDesc = badge.detail || '可在大厅直接开麦，或进入游戏房后自动优选房主直连';
        modalDesc.textContent = (connected && codecTag) ? (codecTag + ' · ' + baseDesc) : baseDesc;
      }
    }

    const muteBtn = $('voiceMuteBtn');
    if (muteBtn) {
      const serverMuted = !!voiceState.server_muted;
      const effectiveMuted = !!voiceState.muted || serverMuted;
      const muteLabel = serverMuted ? '已被房主禁麦' : (voiceState.muted ? '已闭麦' : '开麦');
      if (window.LPIcons) {
        window.LPIcons.setButton(muteBtn, effectiveMuted ? 'micOff' : 'mic', muteLabel, 12);
      } else {
        muteBtn.textContent = muteLabel;
      }
      muteBtn.classList.toggle('btn-danger', effectiveMuted);
      muteBtn.disabled = serverMuted;
      muteBtn.title = serverMuted ? '你已被房主禁麦，需等待房主解禁后才能发言' : '';
    }
    const deafBtn = $('voiceDeafenBtn');
    if (deafBtn) {
      if (window.LPIcons) {
        window.LPIcons.setButton(deafBtn, voiceState.deafened ? 'headphonesOff' : 'headphones', voiceState.deafened ? '已闭耳' : '收听', 12);
      } else {
        deafBtn.textContent = voiceState.deafened ? '已闭耳' : '收听';
      }
      deafBtn.classList.toggle('btn-danger', !!voiceState.deafened);
    }
    const settingsBtn = $('voiceSettingsBtn');
    if (settingsBtn && !settingsBtn.dataset.iconInit) {
      settingsBtn.dataset.iconInit = '1';
      if (window.LPIcons) {
        window.LPIcons.setButton(settingsBtn, 'sliders', '设置', 12);
      }
    }

    // Room telemetry Voice cell
    const st = app() ? app().getStatus() : {};
    const roomBtn = $('roomVoiceToggleBtn');
    const roomSum = $('roomVoiceSummary');
    if (roomBtn && roomSum) {
      const inThisRoomVoice = connected && st.room_code && voiceState.channel_id === st.room_code;
      if (inThisRoomVoice) {
        roomBtn.textContent = '退出语音';
        roomSum.textContent = badge.label || '已连麦';
        roomSum.className = 'metric-value ' + (badge.mode === 'vps_sfu' ? 'tone-warn' : 'tone-ok');
      } else if (connected) {
        roomBtn.textContent = '切到本房语音';
        roomSum.textContent = '在 ' + (voiceState.channel_title || voiceState.channel_id);
        roomSum.className = 'metric-value tone-v6';
      } else {
        roomBtn.textContent = '加入语音';
        roomSum.textContent = '未入麦';
        roomSum.className = 'metric-value';
      }
    }
  }

  function buildPeerVolumeControls(peerID, peerObj) {
    const ctrl = document.createElement('div');
    ctrl.className = 'inline-vol-row';

    const muteBtn = document.createElement('button');
    muteBtn.type = 'button';
    muteBtn.className = 'copy-mini' + (peerObj.local_muted ? ' danger-mini' : '');
    muteBtn.textContent = peerObj.local_muted ? '已屏蔽' : '屏蔽';
    muteBtn.title = '仅在本地静音该成员';

    const slider = document.createElement('input');
    slider.type = 'range';
    slider.min = '0';
    slider.max = '200';
    slider.step = '5';
    slider.value = String(Math.round((peerObj.gain != null ? peerObj.gain : 1.0) * 100));
    slider.className = 'inline-vol-slider';
    slider.title = '独立调节该队友音量 (0%~200%)';

    const pct = document.createElement('span');
    pct.className = 'mono muted inline-vol-pct';
    pct.textContent = slider.value + '%';

    const startDrag = function () {
      draggingSliderPeerID = String(peerID);
    };
    slider.addEventListener('mousedown', startDrag);
    slider.addEventListener('pointerdown', startDrag);
    slider.addEventListener('touchstart', startDrag, { passive: true });

    slider.addEventListener('input', function () {
      pct.textContent = slider.value + '%';
      const g = Number(slider.value) / 100.0;
      peerObj.gain = g;
      if (backend() && typeof backend().SetVoicePeerVolume === 'function') {
        backend().SetVoicePeerVolume(String(peerID), g, !!peerObj.local_muted);
      }
    });

    muteBtn.addEventListener('click', function () {
      const nextMute = !peerObj.local_muted;
      peerObj.local_muted = nextMute;
      if (backend() && typeof backend().SetVoicePeerVolume === 'function') {
        backend().SetVoicePeerVolume(String(peerID), Number(slider.value) / 100.0, nextMute);
      }
      muteBtn.textContent = nextMute ? '已屏蔽' : '屏蔽';
      muteBtn.classList.toggle('danger-mini', nextMute);
      updateInlineMemberVoiceIndicators();
    });

    ctrl.appendChild(muteBtn);
    ctrl.appendChild(slider);
    ctrl.appendChild(pct);
    return ctrl;
  }

  function applyPillAppearance(pill, speaking, muted, deafened, localMuted, serverMuted) {
    const isSpeaking = !!speaking && !muted && !localMuted && !deafened && !serverMuted;
    const isMuted = !!muted || !!localMuted || !!deafened || !!serverMuted;
    pill.classList.toggle('speaking', isSpeaking);
    pill.classList.toggle('muted', isMuted);

    let iconKey = 'volume';
    let tip = '语音在线';
    if (serverMuted) {
      iconKey = 'micOff';
      tip = '已被房主禁麦';
    } else if (localMuted) {
      iconKey = 'volumeMute';
      tip = '本地已屏蔽';
    } else if (deafened) {
      iconKey = 'headphonesOff';
      tip = '已闭耳';
    } else if (muted) {
      iconKey = 'micOff';
      tip = '已闭麦';
    } else if (isSpeaking) {
      iconKey = 'volume';
      tip = '正在说话';
    }
    pill.title = tip;
    if (pill.dataset.iconKey !== iconKey) {
      pill.dataset.iconKey = iconKey;
      pill.textContent = '';
      if (window.LPIcons) {
        pill.appendChild(window.LPIcons.create(iconKey, 11));
      } else {
        pill.textContent = isMuted ? 'OFF' : 'ON';
      }
    }
  }

  // Compact Voice Channel Members drawer inside #lobbyVoicePanel (visible whenever connected to voice, even in Lobby!)
  function renderActiveVoiceMembers(force) {
    const wrap = $('lobbyVoiceActiveMembers');
    if (!wrap) return;
    if (!voiceState.connected) {
      wrap.hidden = true;
      wrap.textContent = '';
      lastActiveMembersKey = '';
      return;
    }

    const peers = voiceState.peers || [];
    const cfg = app() ? app().getServerConfig() : { playerName: 'Player' };
    const selfName = cfg.playerName || 'Player';
    const roomSt = app() ? app().getStatus() : {};
    const decoupledVoiceHub = !!(roomSt && roomSt.running &&
      roomSt.room_code && voiceState.channel_id === roomSt.room_code &&
      roomSt.topology_mode !== 'mesh' &&
      roomSt.hub_peer_id && roomSt.owner_peer_id && String(roomSt.hub_peer_id) !== String(roomSt.owner_peer_id));
    const membersKey = voiceState.channel_id + '|' + selfName + '|' + (voiceState.server_muted ? 1 : 0) + '|' + (decoupledVoiceHub ? 1 : 0) + '|' + peers.map(function (p) {
      return p.peer_id + ':' + (p.player_name || '') + ':' + (p.local_muted ? 1 : 0) + ':' + (p.server_muted ? 1 : 0) + ':' + (p.is_host ? 1 : 0);
    }).join(',');

    if (!force && membersKey === lastActiveMembersKey && !wrap.hidden) {
      updateInlineMemberVoiceIndicators();
      return;
    }
    if (draggingSliderPeerID) {
      deferredVoiceDrawerRender = true;
      updateInlineMemberVoiceIndicators();
      return;
    }

    lastActiveMembersKey = membersKey;
    wrap.hidden = false;
    wrap.textContent = '';

    const head = document.createElement('div');
    head.className = 'voice-active-members-head';
    const leftTitle = document.createElement('span');
    leftTitle.style.display = 'inline-flex';
    leftTitle.style.alignItems = 'center';
    leftTitle.style.gap = '6px';
    if (window.LPIcons) leftTitle.appendChild(window.LPIcons.create('mic', 13));
    const titleTxt = document.createElement('span');
    titleTxt.textContent = '当前语音频道成员 · ' + (voiceState.channel_title || voiceState.channel_id) + ' (' + (peers.length + 1) + ' 人)';
    leftTitle.appendChild(titleTxt);
    head.appendChild(leftTitle);
    const leaveMini = document.createElement('button');
    leaveMini.type = 'button';
    leaveMini.className = 'btn btn-danger btn-xs';
    leaveMini.textContent = '退出频道';
    leaveMini.addEventListener('click', leaveVoice);
    head.appendChild(leaveMini);
    wrap.appendChild(head);

    const list = document.createElement('div');
    list.className = 'voice-active-members-list';

    // Self row first
    const selfRow = document.createElement('div');
    selfRow.className = 'voice-active-member-row';
    const selfInfo = document.createElement('div');
    selfInfo.className = 'voice-active-member-info';
    const selfPill = document.createElement('span');
    selfPill.className = 'voice-member-dot';
    selfPill.style.marginLeft = '0';
    selfPill.setAttribute('data-voice-self-dot', '1');
    applyPillAppearance(selfPill, voiceState.local_speaking, voiceState.muted, voiceState.deafened, false, voiceState.server_muted);
    const selfNameEl = document.createElement('span');
    selfNameEl.className = 'voice-active-member-name';
    selfNameEl.textContent = selfName + ' (我)';
    selfInfo.appendChild(selfPill);
    selfInfo.appendChild(selfNameEl);
    selfRow.appendChild(selfInfo);
    const selfStatus = document.createElement('span');
    selfStatus.className = 'mono muted';
    selfStatus.style.fontSize = '11px';
    selfStatus.setAttribute('data-voice-self-label', '1');
    selfStatus.textContent = voiceState.server_muted ? '已被房主禁麦' : (voiceState.deafened ? '已闭耳' : (voiceState.muted ? '已闭麦' : '本机'));
    selfRow.appendChild(selfStatus);
    list.appendChild(selfRow);

    // Remote peers with live speaking rings, mute badges, and 0%~200% volume sliders + local mute
    peers.forEach(function (p) {
      const row = document.createElement('div');
      row.className = 'voice-active-member-row';

      const info = document.createElement('div');
      info.className = 'voice-active-member-info';
      const pill = document.createElement('span');
      pill.className = 'voice-member-dot';
      pill.style.marginLeft = '0';
      pill.setAttribute('data-voice-peer-dot', String(p.peer_id));
      applyPillAppearance(pill, p.speaking, p.muted, p.deafened, p.local_muted, p.server_muted);

      const nameEl = document.createElement('span');
      nameEl.className = 'voice-active-member-name';
      nameEl.textContent = (p.player_name || ('Peer ' + p.peer_id)) +
        (p.is_host ? (decoupledVoiceHub ? ' (语音中心)' : ' (房主)') : '') +
        (p.server_muted ? ' [已禁麦]' : '');
      info.appendChild(pill);
      info.appendChild(nameEl);
      row.appendChild(info);

      const ctrlWrap = document.createElement('div');
      ctrlWrap.className = 'voice-active-member-ctrl';
      const volRow = buildPeerVolumeControls(p.peer_id, p);
      volRow.style.marginTop = '0';
      ctrlWrap.appendChild(volRow);
      row.appendChild(ctrlWrap);

      list.appendChild(row);
    });

    wrap.appendChild(list);
  }

  function renderLobbyVoiceChannels() {
    const grid = $('lobbyVoiceGrid');
    if (!grid) return;
    grid.textContent = '';
    if (!lobbyChannels.length) {
      const empty = document.createElement('div');
      empty.className = 'muted';
      empty.style.fontSize = '12px';
      empty.textContent = '连接信令服务器后将展示大厅常驻语音频道，或点击上方「+ 新建语音房」直接开麦。';
      grid.appendChild(empty);
      return;
    }

    const st = app() ? app().getStatus() : {};

    lobbyChannels.forEach(function (ch) {
      const card = document.createElement('div');
      const isCurrent = voiceState.connected && voiceState.channel_id === ch.channel_id;
      const inMatchingGameRoom = !!(st && st.running && ch.room_code && st.room_code === ch.room_code);
      const isRoomChannel = !ch.is_lobby && !!ch.room_code;
      const lockedOut = isRoomChannel && !isCurrent && !inMatchingGameRoom;

      card.className = 'voice-channel-card' + (isCurrent ? ' active' : '');

      const head = document.createElement('div');
      head.className = 'voice-channel-head';
      const title = document.createElement('strong');
      if (window.LPIcons) {
        title.appendChild(window.LPIcons.create((ch.has_password || lockedOut) ? 'lock' : 'volume', 13));
      }
      const titleSpan = document.createElement('span');
      titleSpan.textContent = ch.title || ch.channel_id;
      title.appendChild(titleSpan);

      const pill = document.createElement('span');
      const isHostHub = ch.active_hub === 'host';
      const decoupledRoomHub = inMatchingGameRoom && st.topology_mode !== 'mesh' &&
        st.hub_peer_id && st.owner_peer_id && String(st.hub_peer_id) !== String(st.owner_peer_id);
      pill.className = isHostHub ? 'voice-badge host-p2p' : 'voice-badge vps-sfu';
      renderBadgeContent(pill, isHostHub ? 'host_p2p' : 'vps_sfu', isHostHub ? (decoupledRoomHub ? '中心网络' : '房主网络') : 'VPS 中转', false);
      head.appendChild(title);
      head.appendChild(pill);
      card.appendChild(head);

      const meta = document.createElement('div');
      meta.className = 'voice-channel-meta';
      const memberStr = (ch.members && ch.members.length) ? ch.members.join('、') : '空闲中，点击即可开麦';
      meta.textContent = (ch.member_count || 0) + '/' + (ch.max_members || 32) + ' 人 · ' + memberStr;
      card.appendChild(meta);

      const actions = document.createElement('div');
      actions.className = 'voice-channel-actions';
      if (lockedOut) {
        const lockBadge = document.createElement('span');
        lockBadge.className = 'voice-lock-badge';
        if (window.LPIcons) lockBadge.appendChild(window.LPIcons.create('lock', 11));
        const lockTxt = document.createElement('span');
        lockTxt.textContent = ch.has_password ? '加密房间' : '仅限房内成员';
        lockBadge.appendChild(lockTxt);
        lockBadge.title = ch.has_password
          ? '该语音频道属于加密游戏房间，请先输入房间密码进入房间后再加入语音'
          : '该语音频道属于游戏房间，请先加入对应游戏房间后再进入房间语音（大厅聊天请使用开黑大厅频道）';
        actions.appendChild(lockBadge);
      } else {
        const btn = document.createElement('button');
        btn.type = 'button';
        btn.className = isCurrent ? 'btn btn-danger btn-xs' : 'btn btn-primary btn-xs';
        btn.textContent = isCurrent ? '退出语音频道' : '一键加入开麦';
        btn.addEventListener('click', function () {
          if (isCurrent) {
            leaveVoice();
          } else {
            joinVoice(ch.channel_id, ch.title || ch.channel_id);
          }
        });
        actions.appendChild(btn);
      }
      card.appendChild(actions);
      grid.appendChild(card);
    });
  }

  function isLobbyStageVisible() {
    if (document.hidden) return false;
    const sessionView = $('view-session');
    const lobbyStage = $('lobbyStage');
    return !!(sessionView && !sessionView.hidden && lobbyStage && !lobbyStage.hidden);
  }

  async function refreshLobbyChannels() {
    if (!backend() || typeof backend().ListVoiceChannels !== 'function' || !app()) return;
    const cfg = app().getServerConfig();
    if (!cfg.serverUrl) return;
    try {
      const list = await backend().ListVoiceChannels(cfg.serverUrl, cfg.groupSecret);
      lobbyChannels = Array.isArray(list) ? list : [];
      renderLobbyVoiceChannels();
    } catch (_) {
      // Silent during idle refresh.
    }
  }

  async function joinVoice(channelID, title) {
    if (!backend() || typeof backend().JoinVoiceChannel !== 'function' || !app()) return;
    const cfg = app().getServerConfig();
    try {
      const snap = await backend().JoinVoiceChannel({
        server_url: cfg.serverUrl,
        group_secret: cfg.groupSecret,
        channel_id: channelID,
        title: title || '',
        player_name: cfg.playerName || 'Player'
      });
      applyVoiceSnapshot(snap);
      await audioBridge.start();
      if (window.LPSound) window.LPSound.voiceJoin();
      if (app()) app().showToast('已加入语音：' + (snap.channel_title || channelID));
      refreshLobbyChannels();
    } catch (err) {
      if (app()) app().showToast('加入语音失败：' + (err && err.message ? err.message : err), true);
    }
  }

  async function leaveVoice() {
    const wasConnected = !!voiceState.connected;
    pttFallbackDown = false;
    audioBridge.stop();
    if (!backend() || typeof backend().LeaveVoiceChannel !== 'function') return;
    try {
      await backend().LeaveVoiceChannel();
      if (wasConnected && window.LPSound) window.LPSound.voiceLeave();
      const snap = await backend().VoiceState();
      applyVoiceSnapshot(snap);
      if (snap && snap.local_preview_only) {
        await audioBridge.start();
      }
      refreshLobbyChannels();
    } catch (_) {}
  }

  let voiceControlPending = 0;
  let voiceControlGuardUntil = 0;

  function applyVoiceSnapshot(snap, fromLevels) {
    if (!snap) return;
    const prevConnected = !!voiceState.connected;
    const prevChannelID = voiceState.channel_id || '';
    const prevServerMuted = !!voiceState.server_muted;
    const peerSig = function (map) {
      return Object.keys(map).sort().map(function (id) {
        const p = map[id];
        return id + ':' + (p && p.server_muted ? 1 : 0);
      }).join(',');
    };
    const prevPeersKey = peerSig(peerStateByID);
    if (fromLevels && (voiceControlPending > 0 || Date.now() < voiceControlGuardUntil)) {
      snap = Object.assign({}, snap, {
        muted: voiceState.muted,
        deafened: voiceState.deafened
      });
    }
    voiceState = snap;
    updatePeerLookup(snap.peers);
    renderVoiceDock();
    const nextChannelID = snap.channel_id || '';
    if (prevConnected !== !!snap.connected || prevChannelID !== nextChannelID) {
      renderLobbyVoiceChannels();
    }
    if (prevConnected && !!snap.connected && prevChannelID === nextChannelID && prevServerMuted !== !!snap.server_muted && app()) {
      app().showToast(snap.server_muted ? '你已被房主强制禁麦' : '房主已解除你的禁麦', !!snap.server_muted);
    }
    renderActiveVoiceMembers(false);
    if (!snap.connected && !snap.local_preview_only && audioBridge.hasActiveResources()) {
      audioBridge.stop();
    }
    const nextPeersKey = peerSig(peerStateByID);
    if ((prevConnected !== !!snap.connected || prevServerMuted !== !!snap.server_muted || prevPeersKey !== nextPeersKey) && app()) {
      app().rerenderMembers();
    } else {
      updateInlineMemberVoiceIndicators();
    }
  }

  function updateInlineMemberVoiceIndicators() {
    document.querySelectorAll('[data-voice-self-dot]').forEach(function (el) {
      applyPillAppearance(el, voiceState.local_speaking, voiceState.muted, voiceState.deafened, false, voiceState.server_muted);
    });
    document.querySelectorAll('[data-voice-self-label]').forEach(function (el) {
      el.textContent = voiceState.server_muted ? '已被房主禁麦' : (voiceState.deafened ? '已闭耳' : (voiceState.muted ? '已闭麦' : (voiceState.local_speaking ? '说话中' : '本机')));
    });
    document.querySelectorAll('[data-voice-peer-dot]').forEach(function (el) {
      const pid = el.getAttribute('data-voice-peer-dot');
      const p = peerStateByID[pid];
      if (!p) return;
      applyPillAppearance(el, p.speaking, p.muted, p.deafened, p.local_muted, p.server_muted);
    });
  }

  // Tight UI integration: decorate each Room Member row (including self!) with inline speaking ring + 0%~200% volume slider!
  function decorateMemberRow(row, nameTd, m) {
    if (!voiceState.connected) return;
    const idHost = nameTd.querySelector('.member-id-wrap') || nameTd;

    if (m.is_self) {
      const selfPill = document.createElement('span');
      selfPill.className = 'voice-member-dot';
      selfPill.style.marginLeft = '0';
      selfPill.setAttribute('data-voice-self-dot', '1');
      applyPillAppearance(selfPill, voiceState.local_speaking, voiceState.muted, voiceState.deafened, false, voiceState.server_muted);
      idHost.appendChild(selfPill);
      return;
    }

    const p = peerStateByID[String(m.peer_id)];
    if (!p) return;

    const pill = document.createElement('span');
    pill.className = 'voice-member-dot';
    pill.style.marginLeft = '0';
    pill.setAttribute('data-voice-peer-dot', String(m.peer_id));
    applyPillAppearance(pill, p.speaking, p.muted, p.deafened, p.local_muted, p.server_muted);
    idHost.appendChild(pill);

    nameTd.appendChild(buildPeerVolumeControls(m.peer_id, p));
  }

  function setVoiceDeviceHint(msg, warn) {
    const el = $('voiceDeviceHint');
    if (!el) return;
    el.textContent = msg || '';
    el.classList.toggle('warn', !!warn);
  }

  function formatDeviceLabel(d, fallbackPrefix, idx) {
    if (d && d.deviceId === 'communications') {
      return d.label || 'Windows 默认通信设备';
    }
    return (d && d.label) ? d.label : (fallbackPrefix + ' ' + idx);
  }

  let deviceRefreshSeq = 0;
  async function refreshAudioDeviceList(opts) {
    const seq = ++deviceRefreshSeq;
    const options = opts || {};
    const inSel = $('voiceInputDevice');
    const outSel = $('voiceOutputDevice');
    if (!inSel || !outSel) return;
    if (!navigator.mediaDevices || !navigator.mediaDevices.enumerateDevices) {
      setVoiceDeviceHint('当前运行环境不支持音频设备枚举，将使用系统默认设备。', true);
      return;
    }

    let micPermDenied = false;
    try {
      let devices = await navigator.mediaDevices.enumerateDevices();
      if (seq !== deviceRefreshSeq) return;

      // Chromium/WebView2 hides real hardware labels until getUserMedia has been granted once.
      const hasAudio = devices.some(function (d) { return d && (d.kind === 'audioinput' || d.kind === 'audiooutput'); });
      const hasAnyLabel = devices.some(function (d) { return d && (d.kind === 'audioinput' || d.kind === 'audiooutput') && !!d.label; });
      if (options.requestPermission && hasAudio && !hasAnyLabel && typeof navigator.mediaDevices.getUserMedia === 'function') {
        try {
          const probe = await navigator.mediaDevices.getUserMedia({ audio: true, video: false });
          probe.getTracks().forEach(function (t) { try { t.stop(); } catch (_) {} });
          devices = await navigator.mediaDevices.enumerateDevices();
          if (seq !== deviceRefreshSeq) return;
        } catch (_) {
          micPermDenied = true;
        }
      }

      const inputs = [];
      const outputs = [];
      const seenIn = {};
      const seenOut = {};
      devices.forEach(function (d) {
        if (!d || !d.deviceId || d.deviceId === 'default') return;
        if (d.kind === 'audioinput' && !seenIn[d.deviceId]) {
          seenIn[d.deviceId] = true;
          inputs.push(d);
        } else if (d.kind === 'audiooutput' && !seenOut[d.deviceId]) {
          seenOut[d.deviceId] = true;
          outputs.push(d);
        }
      });

      const activeAudio = !!(voiceState.connected || voiceState.local_preview_only);
      let recoveredInput = false;
      let recoveredOutput = false;

      if (selectedInputDeviceId && !seenIn[selectedInputDeviceId]) {
        if (options.fromDeviceChange && activeAudio) {
          selectedInputDeviceId = '';
          try { localStorage.setItem('lp_voice_in_dev', ''); } catch (_) {}
          recoveredInput = true;
        }
      }
      if (selectedOutputDeviceId && !seenOut[selectedOutputDeviceId]) {
        if (options.fromDeviceChange && activeAudio) {
          selectedOutputDeviceId = '';
          try { localStorage.setItem('lp_voice_out_dev', ''); } catch (_) {}
          recoveredOutput = true;
        }
      }

      inSel.textContent = '';
      const defIn = document.createElement('option');
      defIn.value = '';
      defIn.textContent = '系统默认麦克风';
      inSel.appendChild(defIn);
      inputs.forEach(function (d, i) {
        const opt = document.createElement('option');
        opt.value = d.deviceId;
        opt.textContent = formatDeviceLabel(d, '麦克风', i + 1);
        if (d.deviceId === selectedInputDeviceId) opt.selected = true;
        inSel.appendChild(opt);
      });
      if (selectedInputDeviceId && !seenIn[selectedInputDeviceId]) {
        const missingIn = document.createElement('option');
        missingIn.value = selectedInputDeviceId;
        missingIn.textContent = '上次使用的麦克风（未连接）';
        missingIn.selected = true;
        inSel.appendChild(missingIn);
      }

      const canRouteOutput = isOutputRoutingSupported();
      outSel.textContent = '';
      const defOut = document.createElement('option');
      defOut.value = '';
      defOut.textContent = '系统默认输出设备';
      outSel.appendChild(defOut);
      outputs.forEach(function (d, i) {
        const opt = document.createElement('option');
        opt.value = d.deviceId;
        opt.textContent = formatDeviceLabel(d, '输出设备', i + 1);
        if (d.deviceId === selectedOutputDeviceId) opt.selected = true;
        outSel.appendChild(opt);
      });
      if (selectedOutputDeviceId && !seenOut[selectedOutputDeviceId]) {
        const missingOut = document.createElement('option');
        missingOut.value = selectedOutputDeviceId;
        missingOut.textContent = '上次使用的耳机/音箱（未连接）';
        missingOut.selected = true;
        outSel.appendChild(missingOut);
      }
      outSel.disabled = !canRouteOutput && outputs.length === 0;

      if (recoveredInput || recoveredOutput) {
        if (recoveredInput && audioBridge.isRunning()) {
          audioBridge.start(true).catch(function () {});
        } else if (recoveredOutput && audioBridge.isRunning()) {
          audioBridge.setOutputDevice('').catch(function () {});
        }
        if (app()) {
          const what = (recoveredInput && recoveredOutput) ? '麦克风和耳机' : (recoveredInput ? '麦克风' : '输出设备');
          app().showToast('检测到所选' + what + '已拔出，已自动切回系统默认设备', true);
        }
      }

      const hints = [];
      hints.push('已检测到 ' + inputs.length + ' 个麦克风 · ' + outputs.length + ' 个输出设备');
      if (micPermDenied) {
        hints.push('未获得麦克风授权，设备名称可能显示为通用编号');
      }
      if (!canRouteOutput) {
        hints.push('当前系统 WebView 输出跟随系统默认设备（请在系统声音设置中切换）');
      }
      setVoiceDeviceHint(hints.join(' · '), micPermDenied || !canRouteOutput);
    } catch (_) {
      setVoiceDeviceHint('读取音频设备列表失败，将使用系统默认设备。', true);
    }
  }

  async function handleLiveDeviceChange(kind) {
    const prevIn = selectedInputDeviceId;
    const prevOut = selectedOutputDeviceId;
    selectedInputDeviceId = ($('voiceInputDevice') && $('voiceInputDevice').value) || '';
    selectedOutputDeviceId = ($('voiceOutputDevice') && $('voiceOutputDevice').value) || '';

    const activeAudio = !!(voiceState.connected || voiceState.local_preview_only);
    if (activeAudio) {
      if (kind === 'input' && selectedInputDeviceId !== prevIn) {
        try { localStorage.setItem('lp_voice_in_dev', selectedInputDeviceId); } catch (_) {}
        await audioBridge.start();
      } else if (kind === 'output' && selectedOutputDeviceId !== prevOut) {
        const ok = await audioBridge.setOutputDevice(selectedOutputDeviceId);
        if (!ok) {
          selectedOutputDeviceId = prevOut;
          if ($('voiceOutputDevice')) $('voiceOutputDevice').value = prevOut;
          if (app()) app().showToast('切换音频输出设备失败，当前环境将使用系统默认输出', true);
          return;
        }
      }
    }

    try {
      localStorage.setItem('lp_voice_in_dev', selectedInputDeviceId);
      localStorage.setItem('lp_voice_out_dev', selectedOutputDeviceId);
    } catch (_) {}

    if (app()) {
      const sel = kind === 'input' ? $('voiceInputDevice') : $('voiceOutputDevice');
      const label = sel && sel.selectedOptions && sel.selectedOptions[0] ? sel.selectedOptions[0].textContent : '系统默认';
      app().showToast((kind === 'input' ? '麦克风已切换：' : '输出设备已切换：') + label);
    }
  }

  let testChimePlaying = false;
  async function playOutputTestChime() {
    if (testChimePlaying) return;
    const btn = $('testVoiceOutputBtn');
    const AudioCtx = window.AudioContext || window.webkitAudioContext;
    if (!AudioCtx) {
      if (app()) app().showToast('当前环境不支持播放音频测试', true);
      return;
    }
    const targetOut = ($('voiceOutputDevice') && $('voiceOutputDevice').value) || selectedOutputDeviceId || '';
    testChimePlaying = true;
    if (btn) {
      btn.disabled = true;
      btn.textContent = '播放中...';
    }

    let ctx = null;
    let audioEl = null;
    try {
      ctx = new AudioCtx({ latencyHint: 'interactive' });
      if (ctx.state === 'suspended' && typeof ctx.resume === 'function') {
        await ctx.resume().catch(function () {});
      }

      let destNode = ctx.destination;
      if (typeof ctx.setSinkId === 'function') {
        if (targetOut) {
          await ctx.setSinkId(targetOut);
        }
      } else if (targetOut && supportsElementSinkId() && typeof ctx.createMediaStreamDestination === 'function') {
        const msDest = ctx.createMediaStreamDestination();
        audioEl = new Audio();
        audioEl.autoplay = true;
        audioEl.srcObject = msDest.stream;
        await audioEl.setSinkId(targetOut);
        await audioEl.play().catch(function () {});
        destNode = msDest;
      }

      const notes = [
        { freq: 523.25, delay: 0.02, dur: 0.14 },
        { freq: 659.25, delay: 0.16, dur: 0.14 },
        { freq: 783.99, delay: 0.30, dur: 0.22 }
      ];
      const base = ctx.currentTime;
      notes.forEach(function (n) {
        const osc = ctx.createOscillator();
        const gain = ctx.createGain();
        osc.type = 'sine';
        osc.frequency.setValueAtTime(n.freq, base + n.delay);
        gain.gain.setValueAtTime(0.0001, base + n.delay);
        gain.gain.exponentialRampToValueAtTime(0.09, base + n.delay + 0.015);
        gain.gain.exponentialRampToValueAtTime(0.0001, base + n.delay + n.dur);
        osc.connect(gain);
        gain.connect(destNode);
        osc.start(base + n.delay);
        osc.stop(base + n.delay + n.dur + 0.02);
      });

      const outSel = $('voiceOutputDevice');
      const label = outSel && outSel.selectedOptions && outSel.selectedOptions[0] ? outSel.selectedOptions[0].textContent : '系统默认输出';
      if (app()) app().showToast('正在向「' + label + '」播放耳机测试音');

      await new Promise(function (resolve) { setTimeout(resolve, 680); });
    } catch (err) {
      if (app()) app().showToast('耳机测试音播放失败：' + (err && err.message ? err.message : err), true);
    } finally {
      if (audioEl) {
        try { audioEl.pause(); audioEl.srcObject = null; } catch (_) {}
      }
      if (ctx) {
        try { ctx.close(); } catch (_) {}
      }
      testChimePlaying = false;
      if (btn) {
        btn.disabled = false;
        btn.textContent = '试听耳机';
      }
    }
  }

  function updateDenoiseRuntimeHint() {
    const el = $('voiceDenoiseRuntimeHint');
    if (!el) return;
    const enabled = $('voiceDenoiseCheck')
      ? !!$('voiceDenoiseCheck').checked
      : (normalizeDenoiseMode(voiceSettings.denoise_mode, voiceSettings.denoise_enabled !== false) !== 'off');
    if (!enabled) {
      el.textContent = '已关闭（仅保留 80Hz 防喷麦滤波）';
    } else if (audioBridge.externalDenoiseKind === 'dfn3') {
      el.textContent = 'DeepFilterNet3 48kHz 运行中 · 防吞尾音';
    } else if (audioBridge.dfOverloaded) {
      el.textContent = audioBridge.externalDenoiseKind === 'rnnoise'
        ? 'CPU 负载偏高 · 已自动切轻量 RNNoise 护帧'
        : 'CPU 负载偏高 · 已自动切纯频域兜底护帧';
    } else if (audioBridge.dfLoading) {
      el.textContent = audioBridge.externalDenoiseKind === 'rnnoise'
        ? 'DeepFilterNet3 加载中（RNNoise 热接管）'
        : 'DeepFilterNet3 48kHz 加载中…';
    } else if (audioBridge.dfFailed) {
      el.textContent = audioBridge.externalDenoiseKind === 'rnnoise'
        ? '已自动回退轻量 RNNoise AI 运行中'
        : '已自动回退 48kHz 频域引擎运行中';
    } else {
      el.textContent = 'DeepFilterNet3 48kHz · 防吞尾音';
    }
  }

  function updateInputModeUI() {
    const isPTT = ($('voiceInputMode') && $('voiceInputMode').value) === 'ptt';
    const row = $('voiceInputModeRow');
    if (row) row.classList.toggle('vad-only', !isPTT);
    if ($('voicePTTHotkeyWrap')) $('voicePTTHotkeyWrap').hidden = !isPTT;
    if ($('voiceVADWrap')) $('voiceVADWrap').hidden = isPTT;
  }

  function updateAdvancedSummaryHint() {
    const el = $('voiceAdvancedHint');
    if (!el) return;
    const aec = $('voiceAECCheck') ? !!$('voiceAECCheck').checked : !!voiceSettings.aec_enabled;
    const agc = $('voiceAGCCheck') ? !!$('voiceAGCCheck').checked : !!voiceSettings.agc_enabled;
    const route = ($('voiceRoutePref') && $('voiceRoutePref').value) || voiceSettings.route_preference || 'auto';
    let dspText = '回声消除 / 自动增益已开启';
    if (!aec && !agc) {
      dspText = '回声消除 / 自动增益已关闭';
    } else if (!aec) {
      dspText = '回声消除已关闭 · 自动增益已开启';
    } else if (!agc) {
      dspText = '回声消除已开启 · 自动增益已关闭';
    }
    const routeText = route === 'force_vps' ? '强制 VPS 中转' : '自动路由';
    el.textContent = dspText + ' · ' + routeText;
  }

  async function openVoiceSettingsModal() {
    if (backend() && typeof backend().VoiceSettings === 'function') {
      try {
        voiceSettings = await backend().VoiceSettings();
      } catch (_) {}
    }
    const dMode = normalizeDenoiseMode(voiceSettings.denoise_mode, voiceSettings.denoise_enabled !== false);
    voiceSettings.denoise_mode = dMode;
    voiceSettings.denoise_enabled = dMode !== 'off';
    if ($('voiceInputMode')) $('voiceInputMode').value = voiceSettings.input_mode || 'vad';
    if ($('voicePTTHotkey')) $('voicePTTHotkey').value = voiceSettings.ptt_hotkey || 'V';
    if ($('voiceVADThreshold')) {
      $('voiceVADThreshold').value = String(voiceSettings.vad_threshold || 0.025);
      updateVADThresholdUI();
    }
    if ($('voiceDenoiseCheck')) $('voiceDenoiseCheck').checked = dMode !== 'off';
    if ($('voiceAECCheck')) $('voiceAECCheck').checked = !!voiceSettings.aec_enabled;
    if ($('voiceAGCCheck')) $('voiceAGCCheck').checked = !!voiceSettings.agc_enabled;
    if ($('voiceLoopbackCheck')) $('voiceLoopbackCheck').checked = !!voiceSettings.loopback_test;
    if ($('voiceRoutePref')) $('voiceRoutePref').value = voiceSettings.route_preference || 'auto';
    if ($('voiceAdvancedDetails')) $('voiceAdvancedDetails').open = false;
    updateInputModeUI();
    updateDenoiseRuntimeHint();
    updateAdvancedSummaryHint();

    const st = app() ? app().getStatus() : {};
    const hostPolicyWrap = $('voiceRoomPolicyWrap');
    if (hostPolicyWrap) {
      const isOwner = !!(st && st.running && (typeof st.is_owner === 'boolean' ? st.is_owner : st.role === 'host'));
      hostPolicyWrap.hidden = !isOwner;
    }

    await refreshAudioDeviceList({ requestPermission: true });
    renderVoiceDock();
    if ($('voiceSettingsModal')) $('voiceSettingsModal').hidden = false;
  }

  function updateVADThresholdUI() {
    const val = Number(($('voiceVADThreshold') && $('voiceVADThreshold').value) || 0.025);
    if ($('voiceVADVal')) $('voiceVADVal').textContent = (val * 100).toFixed(1) + '%';
    if ($('voiceSettingsThresholdMark')) {
      $('voiceSettingsThresholdMark').style.left = Math.min(100, Math.round(val * 260)) + '%';
    }
  }

  function readModalVoiceSettings() {
    const denoiseOn = $('voiceDenoiseCheck') ? !!$('voiceDenoiseCheck').checked : true;
    const dMode = denoiseOn ? 'ai' : 'off';
    return {
      input_mode: ($('voiceInputMode') && $('voiceInputMode').value) || 'vad',
      vad_threshold: Number(($('voiceVADThreshold') && $('voiceVADThreshold').value) || 0.025),
      ptt_hotkey: ($('voicePTTHotkey') && $('voicePTTHotkey').value) || 'V',
      aec_enabled: !!($('voiceAECCheck') && $('voiceAECCheck').checked),
      denoise_enabled: denoiseOn,
      denoise_mode: dMode,
      agc_enabled: !!($('voiceAGCCheck') && $('voiceAGCCheck').checked),
      bitrate_kbps: 64,
      route_preference: ($('voiceRoutePref') && $('voiceRoutePref').value) || 'auto',
      loopback_test: !!($('voiceLoopbackCheck') && $('voiceLoopbackCheck').checked)
    };
  }

  async function applySettingsToBridge(next, prevInDev, prevOutDev) {
    const needAudio = !!voiceState.connected || !!next.loopback_test;
    if (!needAudio) {
      audioBridge.stop();
      updateDenoiseRuntimeHint();
      return;
    }

    const micConstraintsChanged =
      selectedInputDeviceId !== prevInDev ||
      !!next.aec_enabled !== audioBridge.activeAEC;

    if (!audioBridge.isRunning() || micConstraintsChanged) {
      await audioBridge.start();
    } else {
      // Seamless hot-switch of AI denoise and output device without dropping capture.
      audioBridge.setDenoiseMode(next.denoise_mode);
      if (selectedOutputDeviceId !== prevOutDev) {
        await audioBridge.setOutputDevice(selectedOutputDeviceId);
      }
    }
    updateDenoiseRuntimeHint();
  }

  async function handleLiveDenoiseModeChange() {
    const denoiseOn = $('voiceDenoiseCheck') ? !!$('voiceDenoiseCheck').checked : true;
    const next = Object.assign({}, voiceSettings, {
      denoise_enabled: denoiseOn,
      denoise_mode: denoiseOn ? 'ai' : 'off'
    });
    voiceSettings = next;
    persistVoiceSettings();
    audioBridge.setDenoiseMode(next.denoise_mode, true);
    if (backend() && typeof backend().SetVoiceSettings === 'function') {
      const snap = await backend().SetVoiceSettings(next);
      applyVoiceSnapshot(snap, false);
    }
    updateDenoiseRuntimeHint();
  }

  async function handleLiveLoopbackToggle() {
    const prevIn = selectedInputDeviceId;
    const prevOut = selectedOutputDeviceId;
    if ($('voiceInputDevice')) selectedInputDeviceId = $('voiceInputDevice').value || '';
    if ($('voiceOutputDevice')) selectedOutputDeviceId = $('voiceOutputDevice').value || '';
    try {
      localStorage.setItem('lp_voice_in_dev', selectedInputDeviceId);
      localStorage.setItem('lp_voice_out_dev', selectedOutputDeviceId);
    } catch (_) {}
    const next = readModalVoiceSettings();
    voiceSettings = next;
    persistVoiceSettings();
    if (backend() && typeof backend().SetVoiceSettings === 'function') {
      const snap = await backend().SetVoiceSettings(next);
      applyVoiceSnapshot(snap);
    }
    await applySettingsToBridge(next, prevIn, prevOut);
  }

  async function saveVoiceSettings() {
    const prevIn = selectedInputDeviceId;
    const prevOut = selectedOutputDeviceId;
    selectedInputDeviceId = ($('voiceInputDevice') && $('voiceInputDevice').value) || '';
    selectedOutputDeviceId = ($('voiceOutputDevice') && $('voiceOutputDevice').value) || '';
    try {
      localStorage.setItem('lp_voice_in_dev', selectedInputDeviceId);
      localStorage.setItem('lp_voice_out_dev', selectedOutputDeviceId);
    } catch (_) {}

    const next = readModalVoiceSettings();
    voiceSettings = next;
    persistVoiceSettings();

    if (backend() && typeof backend().SetVoiceSettings === 'function') {
      const snap = await backend().SetVoiceSettings(next);
      applyVoiceSnapshot(snap);
    }
    const applyRoom = !!($('voiceApplyRoomPolicy') && $('voiceApplyRoomPolicy').checked);
    if (backend() && typeof backend().SetVoiceRoutePreference === 'function') {
      const snap = await backend().SetVoiceRoutePreference(next.route_preference, applyRoom);
      applyVoiceSnapshot(snap);
    }

    await applySettingsToBridge(next, prevIn, prevOut);
    if ($('voiceSettingsModal')) $('voiceSettingsModal').hidden = true;
    if (app()) app().showToast('语音设置已生效');
  }

  function isEditableTarget(target) {
    if (!target) return false;
    const tag = (target.tagName || '').toLowerCase();
    return tag === 'input' || tag === 'textarea' || tag === 'select' || !!target.isContentEditable;
  }

  function matchPTTKeyEvent(e) {
    const key = (voiceSettings.ptt_hotkey || 'V').toLowerCase();
    const ek = (e.key || '').toLowerCase();
    if (key === 'alt') return ek === 'alt';
    if (key === 'capslock') return ek === 'capslock';
    if (key === 'backquote') return ek === '`' || e.code === 'Backquote';
    if (key === 'mouse4' || key === 'mouse5') return false;
    return ek === key;
  }

  function matchPTTMouseButton(e) {
    const key = (voiceSettings.ptt_hotkey || '').toLowerCase();
    if (key === 'mouse4') return e.button === 3;
    if (key === 'mouse5') return e.button === 4;
    return false;
  }

  function isPTTFallbackActive() {
    return (voiceState.connected || voiceState.local_preview_only) &&
      voiceSettings.input_mode === 'ptt' &&
      !voiceState.ptt_supported;
  }

  function releasePTTFallback() {
    if (!pttFallbackDown) return;
    pttFallbackDown = false;
    if (backend() && typeof backend().SetVoicePTTPressed === 'function') {
      backend().SetVoicePTTPressed(false);
    }
  }

  function handleSliderDragEnd() {
    if (!draggingSliderPeerID) return;
    draggingSliderPeerID = null;
    if (deferredVoiceDrawerRender) {
      deferredVoiceDrawerRender = false;
      renderActiveVoiceMembers(true);
    }
    if (deferredMemberRender && app()) {
      deferredMemberRender = false;
      app().rerenderMembers();
    }
  }

  function init() {
    loadSavedVoiceSettings();

    if ($('refreshVoiceChannelsBtn')) {
      $('refreshVoiceChannelsBtn').addEventListener('click', refreshLobbyChannels);
    }
    if ($('createLobbyVoiceBtn')) {
      $('createLobbyVoiceBtn').addEventListener('click', function () {
        const raw = ($('newVoiceRoomTitle') && $('newVoiceRoomTitle').value.trim()) || '';
        const title = raw || ('临时语音房 #' + Math.floor(100 + Math.random() * 900));
        const slug = 'custom-' + Math.random().toString(36).slice(2, 8);
        if ($('newVoiceRoomTitle')) $('newVoiceRoomTitle').value = '';
        joinVoice('lobby:' + slug, title);
      });
    }
    if ($('roomVoiceToggleBtn')) {
      $('roomVoiceToggleBtn').addEventListener('click', function () {
        const st = app() ? app().getStatus() : {};
        if (!st || !st.room_code) return;
        if (voiceState.connected && voiceState.channel_id === st.room_code) {
          leaveVoice();
        } else {
          joinVoice(st.room_code, '房间 #' + st.room_code + ' 语音');
        }
      });
    }
    async function toggleMuteAction() {
      if (!voiceState.connected && !voiceState.local_preview_only) {
        if (app()) app().showToast('当前未加入语音频道');
        return;
      }
      if (voiceState.server_muted) {
        if (app()) app().showToast('你已被房主禁麦，需等待房主解禁', true);
        return;
      }
      if (!backend() || typeof backend().SetVoiceMuted !== 'function') return;
      const nextMuted = !voiceState.muted;
      const prevMuted = !!voiceState.muted;
      const prevDeafened = !!voiceState.deafened;
      voiceControlPending++;
      voiceState = Object.assign({}, voiceState, {
        muted: nextMuted,
        deafened: nextMuted ? prevDeafened : false
      });
      renderVoiceDock();
      updateInlineMemberVoiceIndicators();
      try {
        const snap = await backend().SetVoiceMuted(nextMuted);
        voiceControlGuardUntil = Date.now() + 250;
        applyVoiceSnapshot(snap, false);
        if (app()) {
          if (snap && snap.server_muted) {
            app().showToast('你已被房主禁麦，需等待房主解禁', true);
          } else {
            app().showToast(snap.muted ? '已闭麦' : '已开麦');
          }
        }
      } catch (err) {
        voiceState = Object.assign({}, voiceState, { muted: prevMuted, deafened: prevDeafened });
        renderVoiceDock();
        updateInlineMemberVoiceIndicators();
        if (app()) app().showToast('切换麦克风失败：' + (err && err.message ? err.message : err), true);
      } finally {
        voiceControlPending = Math.max(0, voiceControlPending - 1);
      }
    }
    async function toggleDeafenAction() {
      if (!voiceState.connected && !voiceState.local_preview_only) {
        if (app()) app().showToast('当前未加入语音频道');
        return;
      }
      if (!backend() || typeof backend().SetVoiceDeafened !== 'function') return;
      const nextDeafened = !voiceState.deafened;
      const prevMuted = !!voiceState.muted;
      const prevDeafened = !!voiceState.deafened;
      voiceControlPending++;
      voiceState = Object.assign({}, voiceState, {
        deafened: nextDeafened,
        muted: nextDeafened ? true : prevMuted
      });
      renderVoiceDock();
      updateInlineMemberVoiceIndicators();
      try {
        const snap = await backend().SetVoiceDeafened(nextDeafened);
        voiceControlGuardUntil = Date.now() + 250;
        applyVoiceSnapshot(snap, false);
        if (app()) app().showToast(snap.deafened ? '已闭耳' : '已恢复收听');
      } catch (err) {
        voiceState = Object.assign({}, voiceState, { muted: prevMuted, deafened: prevDeafened });
        renderVoiceDock();
        updateInlineMemberVoiceIndicators();
        if (app()) app().showToast('切换耳机静音失败：' + (err && err.message ? err.message : err), true);
      } finally {
        voiceControlPending = Math.max(0, voiceControlPending - 1);
      }
    }
    window._lpVoiceToggleMute = toggleMuteAction;
    window._lpVoiceToggleDeafen = toggleDeafenAction;

    if ($('voiceLeaveBtn')) $('voiceLeaveBtn').addEventListener('click', leaveVoice);
    if ($('voiceMuteBtn')) $('voiceMuteBtn').addEventListener('click', toggleMuteAction);
    if ($('voiceDeafenBtn')) $('voiceDeafenBtn').addEventListener('click', toggleDeafenAction);
    if ($('voiceSettingsBtn')) $('voiceSettingsBtn').addEventListener('click', openVoiceSettingsModal);
    if ($('voiceQuickSettingsBtn')) $('voiceQuickSettingsBtn').addEventListener('click', openVoiceSettingsModal);
    if ($('voiceRouteBadge')) $('voiceRouteBadge').addEventListener('click', openVoiceSettingsModal);
    if ($('closeVoiceSettings')) {
      $('closeVoiceSettings').addEventListener('click', function () { $('voiceSettingsModal').hidden = true; });
    }
    if ($('voiceSettingsModal')) {
      $('voiceSettingsModal').addEventListener('click', function (e) {
        if (e.target === $('voiceSettingsModal')) $('voiceSettingsModal').hidden = true;
      });
    }
    if ($('refreshAudioDevicesBtn')) {
      $('refreshAudioDevicesBtn').addEventListener('click', async function () {
        await refreshAudioDeviceList({ requestPermission: true });
        if (app()) app().showToast('已刷新麦克风与输出设备列表');
      });
    }
    if ($('testVoiceOutputBtn')) {
      $('testVoiceOutputBtn').addEventListener('click', function () {
        playOutputTestChime().catch(function () {});
      });
    }
    if ($('voiceInputDevice')) {
      $('voiceInputDevice').addEventListener('change', function () {
        handleLiveDeviceChange('input').catch(function () {});
      });
    }
    if ($('voiceOutputDevice')) {
      $('voiceOutputDevice').addEventListener('change', function () {
        handleLiveDeviceChange('output').catch(function () {});
      });
    }
    if ($('saveVoiceSettingsBtn')) $('saveVoiceSettingsBtn').addEventListener('click', saveVoiceSettings);
    if ($('voiceInputMode')) $('voiceInputMode').addEventListener('change', updateInputModeUI);
    if ($('voiceAECCheck')) $('voiceAECCheck').addEventListener('change', updateAdvancedSummaryHint);
    if ($('voiceAGCCheck')) $('voiceAGCCheck').addEventListener('change', updateAdvancedSummaryHint);
    if ($('voiceRoutePref')) $('voiceRoutePref').addEventListener('change', updateAdvancedSummaryHint);
    if ($('voiceVADThreshold')) $('voiceVADThreshold').addEventListener('input', updateVADThresholdUI);
    if ($('voiceDenoiseCheck')) {
      $('voiceDenoiseCheck').addEventListener('change', function () {
        handleLiveDenoiseModeChange().catch(function () {});
      });
    }
    if ($('voiceLoopbackCheck')) {
      $('voiceLoopbackCheck').addEventListener('change', function () {
        handleLiveLoopbackToggle().catch(function () {});
      });
    }

    // Release slider drag lock reliably on mouseup / pointerup / pointercancel.
    window.addEventListener('mouseup', handleSliderDragEnd);
    window.addEventListener('pointerup', handleSliderDragEnd);
    window.addEventListener('pointercancel', handleSliderDragEnd);
    window.addEventListener('touchend', handleSliderDragEnd);

    // Hot-refresh audio devices with 250ms debounce when headsets/microphones are plugged or unplugged.
    let deviceChangeTimer = null;
    function onDeviceChange() {
      if (deviceChangeTimer) clearTimeout(deviceChangeTimer);
      deviceChangeTimer = setTimeout(function () {
        deviceChangeTimer = null;
        refreshAudioDeviceList({ requestPermission: false, fromDeviceChange: true }).catch(function () {});
      }, 250);
    }
    if (navigator.mediaDevices) {
      if (typeof navigator.mediaDevices.addEventListener === 'function') {
        navigator.mediaDevices.addEventListener('devicechange', onDeviceChange);
      } else {
        navigator.mediaDevices.ondevicechange = onDeviceChange;
      }
    }

    // Window-focused PTT fallback for macOS/Linux (Windows uses native GetAsyncKeyState polling in Go).
    document.addEventListener('keydown', function (e) {
      if (e.repeat || isEditableTarget(e.target)) return;
      if (isPTTFallbackActive() && matchPTTKeyEvent(e)) {
        pttFallbackDown = true;
        if (backend() && typeof backend().SetVoicePTTPressed === 'function') {
          backend().SetVoicePTTPressed(true);
        }
      }
    });
    document.addEventListener('keyup', function (e) {
      if (pttFallbackDown && matchPTTKeyEvent(e)) {
        releasePTTFallback();
      }
    });
    document.addEventListener('mousedown', function (e) {
      if (isPTTFallbackActive() && matchPTTMouseButton(e)) {
        e.preventDefault();
        pttFallbackDown = true;
        if (backend() && typeof backend().SetVoicePTTPressed === 'function') {
          backend().SetVoicePTTPressed(true);
        }
      }
    });
    document.addEventListener('mouseup', function (e) {
      if (pttFallbackDown && matchPTTMouseButton(e)) {
        e.preventDefault();
        releasePTTFallback();
      }
    });
    window.addEventListener('blur', releasePTTFallback);

    if (window.runtime && typeof window.runtime.EventsOn === 'function') {
      window.runtime.EventsOn('voice:state', function (snap) { applyVoiceSnapshot(snap, false); });
      window.runtime.EventsOn('voice:levels', function (snap) { applyVoiceSnapshot(snap, true); });
      window.runtime.EventsOn('voice:route', function (badge) {
        if (!badge) return;
        voiceState.route_badge = badge;
        renderVoiceDock();
        if (badge.toast_message) {
          const key = badge.mode + '|' + badge.toast_message;
          if (key !== lastRouteToastKey) {
            lastRouteToastKey = key;
            if (badge.mode === 'vps_sfu' && window.LPSound) window.LPSound.voiceFailover();
            if (app()) app().showToast(badge.toast_message, badge.mode === 'vps_sfu');
          }
        }
      });
      window.runtime.EventsOn('voice:roster', function () {
        if (isLobbyStageVisible()) {
          refreshLobbyChannels();
        }
      });
    }

    // Sync persisted voiceSettings to Go backend on startup, then fetch initial voice state.
    if (backend() && typeof backend().SetVoiceSettings === 'function') {
      backend().SetVoiceSettings(voiceSettings).then(applyVoiceSnapshot).catch(function () {
        if (backend() && typeof backend().VoiceState === 'function') {
          backend().VoiceState().then(applyVoiceSnapshot).catch(function () {});
        }
      });
    } else if (backend() && typeof backend().VoiceState === 'function') {
      backend().VoiceState().then(applyVoiceSnapshot).catch(function () {});
    }

    setTimeout(function () {
      if (isLobbyStageVisible()) refreshLobbyChannels();
    }, 800);
    lobbyRefreshTimer = setInterval(function () {
      if (isLobbyStageVisible()) refreshLobbyChannels();
    }, 8000);
  }

  let voiceUIInitialized = false;
  function safeInit() {
    if (voiceUIInitialized) return;
    voiceUIInitialized = true;
    init();
  }

  window.LPVoiceUI = {
    init: safeInit,
    refreshLobbyChannels: refreshLobbyChannels,
    decorateMemberRow: decorateMemberRow,
    toggleMute: function () { if (window._lpVoiceToggleMute) window._lpVoiceToggleMute(); },
    toggleDeafen: function () { if (window._lpVoiceToggleDeafen) window._lpVoiceToggleDeafen(); },
    isDraggingVolumeSlider: function () { return !!draggingSliderPeerID; },
    markDeferredMemberRender: function () { deferredMemberRender = true; },
    onRoomStatusChange: function () {
      const st = app() ? app().getStatus() : {};
      const hostPolicyWrap = $('voiceRoomPolicyWrap');
      if (hostPolicyWrap) {
        const isOwner = !!(st && st.running && (typeof st.is_owner === 'boolean' ? st.is_owner : st.role === 'host'));
        hostPolicyWrap.hidden = !isOwner;
      }
      renderVoiceDock();
      renderActiveVoiceMembers(true);
      if (isLobbyStageVisible()) {
        refreshLobbyChannels();
      }
    }
  };

  if (window.LPApp) {
    safeInit();
  }
})();
