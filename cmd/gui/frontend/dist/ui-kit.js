/* LANParty Precision UI Kit — Zero-dependency SVG Icons & WebAudio Cues */
(function () {
  'use strict';

  const SVG_NS = 'http://www.w3.org/2000/svg';

  /* 1. Crisp 1.9px-stroke Linear SVG Icon Set */
  const ICON_PATHS = {
    mic: '<path d="M12 2a3 3 0 0 0-3 3v7a3 3 0 0 0 6 0V5a3 3 0 0 0-3-3z"/><path d="M19 10v2a7 7 0 0 1-14 0v-2"/><line x1="12" y1="19" x2="12" y2="22"/>',
    micOff: '<line x1="2" y1="2" x2="22" y2="22"/><path d="M18.89 13.23A7.12 7.12 0 0 0 19 12v-2"/><path d="M5 10v2a7 7 0 0 0 12 5"/><path d="M15 9.34V5a3 3 0 0 0-5.68-1.33"/><path d="M9 9v3a3 3 0 0 0 5.12 2.12"/><line x1="12" y1="19" x2="12" y2="22"/>',
    headphones: '<path d="M3 18v-6a9 9 0 0 1 18 0v6"/><path d="M21 19a2 2 0 0 1-2 2h-1a2 2 0 0 1-2-2v-3a2 2 0 0 1 2-2h3z"/><path d="M3 19a2 2 0 0 0 2 2h1a2 2 0 0 0 2-2v-3a2 2 0 0 0-2-2H3z"/>',
    headphonesOff: '<path d="M21.14 15.52A2 2 0 0 1 21 16v3a2 2 0 0 1-2 2h-1a2 2 0 0 1-2-2v-3"/><path d="M3 18v-6a9 9 0 0 1 14.37-7.24"/><path d="M21 12a9 9 0 0 0-.42-2.72"/><path d="M3 19a2 2 0 0 0 2 2h1a2 2 0 0 0 2-2v-3a2 2 0 0 0-2-2H3z"/><line x1="2" y1="2" x2="22" y2="22"/>',
    sliders: '<line x1="4" y1="21" x2="4" y2="14"/><line x1="4" y1="10" x2="4" y2="3"/><line x1="12" y1="21" x2="12" y2="12"/><line x1="12" y1="8" x2="12" y2="3"/><line x1="20" y1="21" x2="20" y2="16"/><line x1="20" y1="12" x2="20" y2="3"/><line x1="1" y1="14" x2="7" y2="14"/><line x1="9" y1="8" x2="15" y2="8"/><line x1="17" y1="16" x2="23" y2="16"/>',
    volume: '<polygon points="11 5 6 9 2 9 2 15 6 15 11 19 11 5"/><path d="M15.54 8.46a5 5 0 0 1 0 7.07"/><path d="M19.07 4.93a10 10 0 0 1 0 14.14"/>',
    volumeMute: '<polygon points="11 5 6 9 2 9 2 15 6 15 11 19 11 5"/><line x1="23" y1="9" x2="17" y2="15"/><line x1="17" y1="9" x2="23" y2="15"/>',
    lock: '<rect x="3" y="11" width="18" height="11" rx="2" ry="2"/><path d="M7 11V7a5 5 0 0 1 10 0v4"/>',
    box: '<path d="M21 16V8a2 2 0 0 0-1-1.73l-7-4a2 2 0 0 0-2 0l-7 4A2 2 0 0 0 3 8v8a2 2 0 0 0 1 1.73l7 4a2 2 0 0 0 2 0l7-4A2 2 0 0 0 21 16z"/><polyline points="3.27 6.96 12 12.01 20.73 6.96"/><line x1="12" y1="22.08" x2="12" y2="12"/>',
    zap: '<polygon points="13 2 3 14 12 14 11 22 21 10 12 10 13 2"/>',
    file: '<path d="M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8z"/><polyline points="14 2 14 8 20 8"/>',
    folder: '<path d="M22 19a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h5l2 3h9a2 2 0 0 1 2 2z"/>',
    gamepad: '<line x1="6" y1="12" x2="10" y2="12"/><line x1="8" y1="10" x2="8" y2="14"/><line x1="15" y1="13" x2="15.01" y2="13"/><line x1="18" y1="11" x2="18.01" y2="11"/><rect x="2" y="6" width="20" height="12" rx="3"/>',
    layers: '<polygon points="12 2 2 7 12 12 22 7 12 2"/><polyline points="2 17 12 22 22 17"/><polyline points="2 12 12 17 22 12"/>',
    save: '<path d="M19 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h11l5 5v11a2 2 0 0 1-2 2z"/><polyline points="17 21 17 13 7 13 7 21"/><polyline points="7 3 7 8 15 8"/>',
    upload: '<path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4"/><polyline points="17 8 12 3 7 8"/><line x1="12" y1="3" x2="12" y2="15"/>',
    bell: '<path d="M18 8A6 6 0 0 0 6 8c0 7-3 9-3 9h18s-3-2-3-9"/><path d="M13.73 21a2 2 0 0 1-3.46 0"/>',
    bellOff: '<path d="M13.73 21a2 2 0 0 1-3.46 0"/><path d="M18.63 13A17.89 17.89 0 0 1 18 8"/><path d="M6.26 6.26A5.86 5.86 0 0 0 6 8c0 7-3 9-3 9h14"/><path d="M18 8a6 6 0 0 0-9.33-5"/><line x1="1" y1="1" x2="23" y2="23"/>',
    activity: '<polyline points="22 12 18 12 15 21 9 3 6 12 2 12"/>',
    phoneOff: '<path d="M10.68 13.31a16 16 0 0 0 3.41 2.6l1.27-1.27a2 2 0 0 1 2.11-.45 12.84 12.84 0 0 0 2.81.7 2 2 0 0 1 1.72 2v3a2 2 0 0 1-2.18 2 19.79 19.79 0 0 1-8.63-3.07 19.42 19.42 0 0 1-3.33-2.67m-2.67-3.34a19.79 19.79 0 0 1-3.07-8.63A2 2 0 0 1 4.11 2h3a2 2 0 0 1 2 1.72 12.84 12.84 0 0 0 .7 2.81 2 2 0 0 1-.45 2.11L8.09 9.91"/><line x1="23" y1="1" x2="1" y2="23"/>'
  };

  function createIcon(name, size) {
    const px = size || 14;
    const svg = document.createElementNS(SVG_NS, 'svg');
    svg.setAttribute('width', String(px));
    svg.setAttribute('height', String(px));
    svg.setAttribute('viewBox', '0 0 24 24');
    svg.setAttribute('fill', 'none');
    svg.setAttribute('stroke', 'currentColor');
    svg.setAttribute('stroke-width', '1.9');
    svg.setAttribute('stroke-linecap', 'round');
    svg.setAttribute('stroke-linejoin', 'round');
    svg.setAttribute('aria-hidden', 'true');
    svg.classList.add('lp-ico');
    svg.innerHTML = ICON_PATHS[name] || ICON_PATHS.box;
    return svg;
  }

  function setButtonIconLabel(btn, iconName, text, size) {
    if (!btn) return;
    const sz = size || 13;
    const key = String(iconName || '') + '|' + String(text || '') + '|' + String(sz);
    if (btn.dataset.lpBtnKey === key && btn.childNodes.length > 0) {
      return;
    }
    btn.dataset.lpBtnKey = key;
    btn.textContent = '';
    if (iconName) btn.appendChild(createIcon(iconName, sz));
    if (text) {
      const span = document.createElement('span');
      span.textContent = text;
      btn.appendChild(span);
    }
  }

  /* 2. Tasteful Zero-Asset WebAudio Synthesized UI Cues */
  const SOUND_KEY = 'lanparty.sound_enabled';
  let soundEnabled = true;
  try {
    const saved = localStorage.getItem(SOUND_KEY);
    if (saved === '0') soundEnabled = false;
  } catch (_) {}

  let soundCtx = null;
  function getAudioCtx() {
    if (!soundEnabled) return null;
    const Ctx = window.AudioContext || window.webkitAudioContext;
    if (!Ctx) return null;
    if (!soundCtx) {
      try { soundCtx = new Ctx(); } catch (_) { return null; }
    }
    if (soundCtx.state === 'suspended' && typeof soundCtx.resume === 'function') {
      soundCtx.resume().catch(function () {});
    }
    return soundCtx;
  }

  function playToneSequence(notes) {
    const ctx = getAudioCtx();
    if (!ctx) return;
    const now = ctx.currentTime + 0.01;
    notes.forEach(function (n) {
      try {
        const osc = ctx.createOscillator();
        const gain = ctx.createGain();
        osc.type = n.type || 'sine';
        osc.frequency.setValueAtTime(n.freq, now + (n.delay || 0));
        const start = now + (n.delay || 0);
        const dur = n.dur || 0.09;
        const vol = n.vol || 0.055;
        gain.gain.setValueAtTime(0.0001, start);
        gain.gain.exponentialRampToValueAtTime(vol, start + 0.012);
        gain.gain.exponentialRampToValueAtTime(0.0001, start + dur);
        osc.connect(gain);
        gain.connect(ctx.destination);
        osc.start(start);
        osc.stop(start + dur + 0.02);
      } catch (_) {}
    });
  }

  const LPSound = {
    isEnabled: function () { return soundEnabled; },
    setEnabled: function (on) {
      soundEnabled = !!on;
      try { localStorage.setItem(SOUND_KEY, soundEnabled ? '1' : '0'); } catch (_) {}
      return soundEnabled;
    },
    voiceJoin: function () {
      playToneSequence([
        { freq: 523.25, delay: 0, dur: 0.08, vol: 0.05 },
        { freq: 659.25, delay: 0.065, dur: 0.11, vol: 0.055 }
      ]);
    },
    voiceLeave: function () {
      playToneSequence([
        { freq: 587.33, delay: 0, dur: 0.075, vol: 0.045 },
        { freq: 440.0, delay: 0.06, dur: 0.11, vol: 0.045 }
      ]);
    },
    voiceFailover: function () {
      playToneSequence([
        { freq: 440.0, type: 'triangle', delay: 0, dur: 0.08, vol: 0.05 },
        { freq: 392.0, type: 'triangle', delay: 0.10, dur: 0.10, vol: 0.05 }
      ]);
    },
    offerReceived: function () {
      playToneSequence([
        { freq: 698.46, delay: 0, dur: 0.07, vol: 0.05 },
        { freq: 880.0, delay: 0.075, dur: 0.12, vol: 0.055 }
      ]);
    },
    transferDone: function () {
      playToneSequence([
        { freq: 587.33, delay: 0, dur: 0.07, vol: 0.045 },
        { freq: 783.99, delay: 0.065, dur: 0.08, vol: 0.05 },
        { freq: 1046.5, delay: 0.135, dur: 0.14, vol: 0.055 }
      ]);
    }
  };

  window.LPIcons = {
    create: createIcon,
    setButton: setButtonIconLabel
  };
  window.LPSound = LPSound;
})();
