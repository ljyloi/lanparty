/* LANParty Dedicated Voice Denoiser Web Worker (DeepFilterNet3 48 kHz Two-Stage + Anti-Tail-Clipping PauseGate)
 *
 * Runs completely off the WebAudio render thread (zero audio glitches even under heavy gaming CPU load)
 * with a pluggable backend architecture and automatic CPU load monitoring.
 *
 * Protocol:
 *   Main -> Worker:
 *     { type: 'init', wasmUrl, modelUrl, speechAttenuationDb, pauseGate, maxLoad }
 *     { type: 'attach-port', port }          // MessagePort from LPCaptureProcessor sending raw 48kHz Float32Array frames
 *     { type: 'set-enabled', enabled }       // Toggle active neural processing
 *     { type: 'reset' }                      // Clear pause gate / accumulation buffers
 *     { type: 'process', pcm: Float32Array } // Direct frame processing (for ScriptProcessor fallback or tests)
 *     { type: 'dispose' }                    // Free WASM state cleanly
 *
 *   Worker -> Main:
 *     { type: 'ready', engine: 'dfn3', frameSamples: 480, initMs }
 *     { type: 'frame', buffer: ArrayBuffer } // 1922 bytes: [960*int16 LE | 0xA5 | int8 speechHint]
 *     { type: 'overload', load }             // Two consecutive 2s windows exceeded maxLoad -> fallback to RNNoise
 *     { type: 'error', message }
 */
'use strict';

(function () {
  const TARGET_FRAME_SAMPLES = 960; // 20 ms @ 48 kHz (2 x 480-sample DeepFilterNet3 hops)
  const TRAILER_MAGIC = 0xA5;
  const INPUT_HISTORY_FRAMES = 4;
  const DIGITAL_SILENCE_DB = -90;

  const DEFAULT_PAUSE_GATE = {
    extraAttenuationDb: 20,      // Total pause attenuation ~45 dB (25 dB DFN3 + 20 dB PauseGate)
    lookaheadFrames: 2,          // 20 ms lookahead -> gate fully open before first consonant
    hangoverFrames: 30,          // 300 ms hold after speech stops -> zero clipped trailing syllables
    releaseDbPerFrame: 0.5,      // 50 dB/s super-smooth 400 ms fade down to -20 dB
    speechAboveFloorDb: 8,       // Sensitive enough to preserve quiet Chinese endings & whispers
    maxSpeechAttenuationDb: 16,  // Rejects denoised keyboard/mouse clicks that DFN3 attenuated >16 dB
    minSpeechFrames: 1           // Instant 10 ms speech onset detection
  };

  const nowMs = (typeof performance !== 'undefined' && typeof performance.now === 'function')
    ? function () { return performance.now(); }
    : function () { return Date.now(); };

  function levelDbOf(frame) {
    let energy = 0;
    for (let i = 0; i < frame.length; i++) {
      const s = frame[i];
      energy += s * s;
    }
    return 10 * Math.log10(energy / Math.max(1, frame.length) + 1e-12);
  }

  /**
   * Anti-Tail-Clipping PauseGate:
   * DeepFilterNet3 runs at a gentle speech attenuation limit (25 dB) so active speech keeps
   * natural harmonics without robotic gating. PauseGate smoothly removes an extra 20 dB during
   * silence pauses while protecting soft word endings via 20 ms lookahead + 300 ms hangover + 50 dB/s release.
   */
  class PauseGate {
    constructor(options) {
      this.options = Object.assign({}, DEFAULT_PAUSE_GATE, options || {});
      this.reset();
    }

    reset() {
      this.queue = [];
      this.gainDb = 0;
      this.hangover = 0;
      this.speechRun = 0;
      this.floorDb = undefined;
      this.inputLevelsDb = [];
    }

    process(denoisedFrame, rawInputFrame) {
      const opts = this.options;
      const levelDb = levelDbOf(denoisedFrame);
      this.inputLevelsDb.push(levelDbOf(rawInputFrame));
      if (this.inputLevelsDb.length > INPUT_HISTORY_FRAMES) {
        this.inputLevelsDb.shift();
      }
      let maxInDb = -120;
      for (let i = 0; i < this.inputLevelsDb.length; i++) {
        if (this.inputLevelsDb[i] > maxInDb) maxInDb = this.inputLevelsDb[i];
      }
      const keptByDenoiser = (levelDb - maxInDb) > -opts.maxSpeechAttenuationDb;

      if (levelDb > DIGITAL_SILENCE_DB) {
        if (this.floorDb === undefined) {
          this.floorDb = Math.min(levelDb, -45);
        } else if (levelDb < this.floorDb) {
          // Track downward immediately when background gets quieter.
          this.floorDb = levelDb;
        }
        const speech = (levelDb > this.floorDb + opts.speechAboveFloorDb) && keptByDenoiser;
        this.speechRun = speech ? this.speechRun + 1 : 0;
        if (this.speechRun >= (opts.minSpeechFrames || 1)) {
          this.hangover = opts.lookaheadFrames + opts.hangoverFrames;
        } else if (!speech && this.hangover === 0) {
          // Adapt upward slowly (+2 dB/s, capped at -45 dBFS) strictly during confirmed pauses,
          // never during active speech or hangover so long monologues never get clamped.
          this.floorDb = Math.min(-45, levelDb, this.floorDb + 0.02);
        }
      } else {
        this.speechRun = 0;
      }

      this.queue.push(denoisedFrame.slice());
      if (this.queue.length <= opts.lookaheadFrames) {
        return new Float32Array(denoisedFrame.length);
      }

      const delayed = this.queue.shift();
      const fromDb = this.gainDb;
      if (this.hangover > 0) {
        this.hangover--;
        this.gainDb = Math.min(0, this.gainDb + opts.extraAttenuationDb / Math.max(1, opts.lookaheadFrames));
      } else {
        this.gainDb = Math.max(-opts.extraAttenuationDb, this.gainDb - opts.releaseDbPerFrame);
      }

      const len = delayed.length;
      if (fromDb !== 0 || this.gainDb !== 0) {
        for (let i = 0; i < len; i++) {
          const db = fromDb + (this.gainDb - fromDb) * (i / len);
          delayed[i] *= Math.pow(10, db / 20);
        }
      }
      return delayed;
    }

    /**
     * Returns a neural speech hint for downstream Go dual-threshold hysteresis VAD:
     *   1  = active speech / hangover (protect quiet trailing syllables)
     *  -1  = confirmed background pause (deeply attenuated, reject keyboard thumps)
     *   0  = transitional release
     */
    speechHint() {
      if (this.hangover > 0 || this.gainDb > -3.0) return 1;
      if (this.gainDb <= -14.0) return -1;
      return 0;
    }
  }

  /**
   * Real-time CPU load guard: triggers fallback if two consecutive 2-second windows
   * exceed maxLoad of real-time budget so low-end CPUs never starve games or audio.
   */
  class LoadMonitor {
    constructor(windowFrames, frameDurationMs, maxLoad) {
      this.windowFrames = windowFrames;
      this.frameDurationMs = frameDurationMs;
      this.maxLoad = maxLoad;
      this.reset();
    }

    reset() {
      this.framesInWindow = 0;
      this.busyMs = 0;
      this.overloadedWindows = 0;
      this.reported = false;
    }

    record(elapsedMs) {
      this.busyMs += elapsedMs;
      this.framesInWindow++;
      if (this.framesInWindow < this.windowFrames) return undefined;
      const load = this.busyMs / (this.windowFrames * this.frameDurationMs);
      this.framesInWindow = 0;
      this.busyMs = 0;
      this.overloadedWindows = load > this.maxLoad ? this.overloadedWindows + 1 : 0;
      if (this.overloadedWindows >= 2 && !this.reported) {
        this.reported = true;
        return load;
      }
      return undefined;
    }
  }

  async function fetchArrayBuffer(url, gunzip) {
    const resp = await fetch(url);
    if (!resp.ok) {
      throw new Error('fetch ' + url + ' failed: HTTP ' + resp.status);
    }
    if (!gunzip) {
      return await resp.arrayBuffer();
    }
    if (typeof DecompressionStream !== 'function' || !resp.body) {
      throw new Error('DecompressionStream(gzip) unavailable in this WebView');
    }
    const ds = new DecompressionStream('gzip');
    const decompressedStream = resp.body.pipeThrough(ds);
    return await new Response(decompressedStream).arrayBuffer();
  }

  /**
   * DeepFilterNet3 WASM Backend (full two-stage 48 kHz neural suppressor).
   * Designed behind a clean backend interface (init / frameLength / processHop / dispose)
   * so alternative neural engines can be plugged in without changing worker/audio plumbing.
   */
  class DeepFilterNet3Backend {
    constructor() {
      this.wasm = null;
      this.state = 0;
      this.hopSamples = 480;
      this.cachedF32 = null;
      this.cachedU8 = null;
      this.decoder = new TextDecoder('utf-8', { ignoreBOM: true, fatal: true });
    }

    _u8() {
      if (!this.cachedU8 || this.cachedU8.byteLength === 0) {
        this.cachedU8 = new Uint8Array(this.wasm.memory.buffer);
      }
      return this.cachedU8;
    }

    _f32() {
      if (!this.cachedF32 || this.cachedF32.byteLength === 0) {
        this.cachedF32 = new Float32Array(this.wasm.memory.buffer);
      }
      return this.cachedF32;
    }

    _buildImports() {
      const selfRef = this;
      return {
        './df_bg.js': {
          __wbg___wbindgen_throw_6b64449b9b9ed33c: function (ptr, len) {
            const msg = selfRef.decoder.decode(selfRef._u8().subarray(ptr >>> 0, (ptr >>> 0) + len));
            throw new Error(msg);
          },
          __wbg_getRandomValues_cc7f052a444bb2ce: function (arg0, arg1) {
            try {
              const view = selfRef._u8().subarray(arg0 >>> 0, (arg0 >>> 0) + arg1);
              if (typeof crypto !== 'undefined' && typeof crypto.getRandomValues === 'function') {
                crypto.getRandomValues(view);
              } else {
                for (let i = 0; i < view.length; i++) view[i] = (Math.random() * 256) | 0;
              }
            } catch (e) {
              const idx = selfRef.wasm.__externref_table_alloc_command_export();
              selfRef.wasm.__wbindgen_externrefs.set(idx, e);
              selfRef.wasm.__wbindgen_exn_store_command_export(idx);
            }
          },
          __wbg_new_from_slice_b6858b485924da4e: function (ptr, len) {
            const p = (ptr >>> 0) / 4;
            return new Float32Array(selfRef._f32().subarray(p, p + len));
          },
          __wbindgen_init_externref_table: function () {
            const table = selfRef.wasm.__wbindgen_externrefs;
            const offset = table.grow(4);
            table.set(0, undefined);
            table.set(offset + 0, undefined);
            table.set(offset + 1, null);
            table.set(offset + 2, true);
            table.set(offset + 3, false);
          }
        }
      };
    }

    async init(wasmUrl, modelUrl, speechAttenuationDb) {
      const results = await Promise.all([
        fetchArrayBuffer(wasmUrl, wasmUrl.endsWith('.gz')),
        fetchArrayBuffer(modelUrl, false)
      ]);
      const wasmBytes = results[0];
      const modelBytes = new Uint8Array(results[1]);

      const instantiated = await WebAssembly.instantiate(wasmBytes, this._buildImports());
      this.wasm = instantiated.instance.exports;
      this.cachedF32 = null;
      this.cachedU8 = null;
      if (typeof this.wasm.__wbindgen_start === 'function') {
        this.wasm.__wbindgen_start();
      }

      const modelPtr = this.wasm.__wbindgen_malloc_command_export(modelBytes.length, 1) >>> 0;
      this._u8().set(modelBytes, modelPtr);
      const attenLim = typeof speechAttenuationDb === 'number' && speechAttenuationDb > 0 ? speechAttenuationDb : 25;
      this.state = this.wasm.df_create(modelPtr, modelBytes.length, attenLim) >>> 0;
      if (!this.state) {
        throw new Error('df_create returned null state');
      }
      this.hopSamples = this.wasm.df_get_frame_length(this.state) >>> 0;
      // Gentle post-filter beta (0.02) sharpens SNR slightly without introducing metallic voice artifacts.
      if (typeof this.wasm.df_set_post_filter_beta === 'function') {
        try { this.wasm.df_set_post_filter_beta(this.state, 0.02); } catch (_) {}
      }
      return this.hopSamples;
    }

    processHop(inputF32) {
      const ptr = this.wasm.__wbindgen_malloc_command_export(inputF32.length * 4, 4) >>> 0;
      this._f32().set(inputF32, ptr / 4);
      return this.wasm.df_process_frame(this.state, ptr, inputF32.length);
    }

    dispose() {
      if (this.wasm && this.state && typeof this.wasm.__wbg_dfstate_free === 'function') {
        try { this.wasm.__wbg_dfstate_free(this.state, 1); } catch (_) {}
      }
      this.state = 0;
      this.wasm = null;
      this.cachedF32 = null;
      this.cachedU8 = null;
    }
  }

  let backend = null;
  let pauseGate = null;
  let loadMonitor = null;
  let audioPort = null;
  let enabled = true;
  let hopSamples = 480;
  let inAcc = new Float32Array(TARGET_FRAME_SAMPLES * 4);
  let inAccLen = 0;
  let outAcc = new Float32Array(TARGET_FRAME_SAMPLES * 4);
  let outAccLen = 0;
  let outHintAccum = 0;
  let disposed = false;

  function resetBuffers() {
    inAccLen = 0;
    outAccLen = 0;
    outHintAccum = 0;
    if (pauseGate) pauseGate.reset();
    if (loadMonitor) loadMonitor.reset();
  }

  function handleAudioSamples(rawInput) {
    if (disposed || !backend || !backend.state || !enabled) return;
    const samples = rawInput instanceof Float32Array ? rawInput : new Float32Array(rawInput);
    if (!samples.length) return;

    if (inAccLen + samples.length > inAcc.length) {
      const grown = new Float32Array((inAccLen + samples.length) * 2);
      grown.set(inAcc.subarray(0, inAccLen), 0);
      inAcc = grown;
    }
    inAcc.set(samples, inAccLen);
    inAccLen += samples.length;

    let readOff = 0;
    while (readOff + hopSamples <= inAccLen) {
      const hopIn = inAcc.subarray(readOff, readOff + hopSamples);
      const t0 = nowMs();
      let denoised;
      try {
        denoised = backend.processHop(hopIn);
      } catch (err) {
        self.postMessage({ type: 'error', message: err && err.message ? err.message : String(err) });
        return;
      }
      const gated = pauseGate ? pauseGate.process(denoised, hopIn) : denoised;
      const elapsed = nowMs() - t0;

      if (loadMonitor) {
        const overloaded = loadMonitor.record(elapsed);
        if (overloaded !== undefined) {
          self.postMessage({ type: 'overload', load: overloaded });
        }
      }

      const hint = pauseGate ? pauseGate.speechHint() : 0;
      if (hint > 0 || outHintAccum === 0) {
        outHintAccum = hint;
      }

      if (outAccLen + gated.length > outAcc.length) {
        const grown = new Float32Array((outAccLen + gated.length) * 2);
        grown.set(outAcc.subarray(0, outAccLen), 0);
        outAcc = grown;
      }
      outAcc.set(gated, outAccLen);
      outAccLen += gated.length;
      readOff += hopSamples;

      while (outAccLen >= TARGET_FRAME_SAMPLES) {
        // Pack 960 Int16 PCM samples (1920 bytes) + 2-byte trailer [0xA5, int8 speechHint].
        const packetBuf = new ArrayBuffer(TARGET_FRAME_SAMPLES * 2 + 2);
        const pcmView = new DataView(packetBuf);
        for (let i = 0; i < TARGET_FRAME_SAMPLES; i++) {
          let s = outAcc[i];
          if (s > 1) s = 1;
          else if (s < -1) s = -1;
          const v = s < 0 ? Math.round(s * 32768) : Math.round(s * 32767);
          pcmView.setInt16(i * 2, v > 32767 ? 32767 : (v < -32768 ? -32768 : v), true);
        }
        pcmView.setUint8(TARGET_FRAME_SAMPLES * 2, TRAILER_MAGIC);
        pcmView.setInt8(TARGET_FRAME_SAMPLES * 2 + 1, outHintAccum);

        self.postMessage({ type: 'frame', buffer: packetBuf }, [packetBuf]);

        const remOut = outAccLen - TARGET_FRAME_SAMPLES;
        if (remOut > 0) outAcc.copyWithin(0, TARGET_FRAME_SAMPLES, outAccLen);
        outAccLen = remOut;
        outHintAccum = 0;
      }
    }

    if (readOff > 0) {
      const remIn = inAccLen - readOff;
      if (remIn > 0) inAcc.copyWithin(0, readOff, inAccLen);
      inAccLen = remIn;
    }
  }

  self.onmessage = async function (ev) {
    const msg = ev && ev.data;
    if (!msg || typeof msg !== 'object') return;

    if (msg.type === 'init') {
      disposed = false;
      const t0 = nowMs();
      try {
        if (backend) {
          backend.dispose();
          backend = null;
        }
        const nextBackend = new DeepFilterNet3Backend();
        hopSamples = await nextBackend.init(
          msg.wasmUrl || 'df_bg.wasm.gz',
          msg.modelUrl || 'DeepFilterNet3_onnx.tar.gz',
          msg.speechAttenuationDb || 25
        );
        if (disposed) {
          nextBackend.dispose();
          return;
        }
        backend = nextBackend;
        pauseGate = new PauseGate(msg.pauseGate);
        const maxLoad = typeof msg.maxLoad === 'number' && msg.maxLoad > 0 ? msg.maxLoad : 0.75;
        loadMonitor = new LoadMonitor(200, (hopSamples / 48000) * 1000, maxLoad);
        resetBuffers();
        self.postMessage({
          type: 'ready',
          engine: 'dfn3',
          frameSamples: hopSamples,
          initMs: Math.round(nowMs() - t0)
        });
      } catch (err) {
        self.postMessage({
          type: 'error',
          message: err && err.message ? err.message : String(err)
        });
      }
      return;
    }

    if (msg.type === 'attach-port' && msg.port) {
      if (audioPort) {
        try { audioPort.onmessage = null; audioPort.close(); } catch (_) {}
      }
      audioPort = msg.port;
      audioPort.onmessage = function (pev) {
        if (pev && pev.data) {
          handleAudioSamples(pev.data);
        }
      };
      return;
    }

    if (msg.type === 'set-enabled') {
      const next = !!msg.enabled;
      if (next !== enabled) {
        enabled = next;
        resetBuffers();
      }
      return;
    }

    if (msg.type === 'reset') {
      resetBuffers();
      return;
    }

    if (msg.type === 'process' && msg.pcm) {
      handleAudioSamples(msg.pcm);
      return;
    }

    if (msg.type === 'dispose') {
      disposed = true;
      enabled = false;
      if (audioPort) {
        try { audioPort.onmessage = null; audioPort.close(); } catch (_) {}
        audioPort = null;
      }
      if (backend) {
        backend.dispose();
        backend = null;
      }
      resetBuffers();
    }
  };
})();
