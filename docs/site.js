(function () {
  /* Theme toggle with localStorage persistence */
  const THEME_KEY = 'lanparty.docs.theme';
  const media = window.matchMedia ? window.matchMedia('(prefers-color-scheme: light)') : null;

  function resolveInitialTheme() {
    try {
      const saved = localStorage.getItem(THEME_KEY);
      if (saved === 'dark' || saved === 'light') return saved;
    } catch (_) {}
    return (media && media.matches) ? 'light' : 'dark';
  }

  function applyTheme(theme) {
    document.documentElement.setAttribute('data-theme', theme);
    const btn = document.getElementById('themeToggle');
    if (btn) {
      btn.textContent = theme === 'dark' ? '白天模式' : '深色模式';
      btn.setAttribute('aria-label', theme === 'dark' ? '切换为白天模式' : '切换为深色模式');
    }
    try {
      localStorage.setItem(THEME_KEY, theme);
    } catch (_) {}
  }

  applyTheme(resolveInitialTheme());

  document.addEventListener('DOMContentLoaded', function () {
    const themeBtn = document.getElementById('themeToggle');
    if (themeBtn) {
      applyTheme(document.documentElement.getAttribute('data-theme') || 'dark');
      themeBtn.addEventListener('click', function () {
        const cur = document.documentElement.getAttribute('data-theme');
        applyTheme(cur === 'dark' ? 'light' : 'dark');
      });
    }

    /* Copy buttons for code blocks & invite sample */
    document.querySelectorAll('[data-copy-target], [data-copy-text]').forEach(function (btn) {
      btn.addEventListener('click', async function () {
        let text = btn.getAttribute('data-copy-text') || '';
        const targetId = btn.getAttribute('data-copy-target');
        if (targetId) {
          const el = document.getElementById(targetId);
          if (el) text = el.textContent.trim();
        }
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
          const prev = btn.textContent;
          btn.textContent = '已复制';
          btn.classList.add('copied');
          setTimeout(function () {
            btn.textContent = prev;
            btn.classList.remove('copied');
          }, 1800);
        } catch (_) {}
      });
    });

    /* Tab groups */
    document.querySelectorAll('[data-tabs]').forEach(function (group) {
      const buttons = group.querySelectorAll('[data-tab]');
      const panels = group.querySelectorAll('[data-tab-panel]');
      buttons.forEach(function (btn) {
        btn.addEventListener('click', function () {
          const name = btn.getAttribute('data-tab');
          buttons.forEach(function (b) {
            const active = b === btn;
            b.classList.toggle('active', active);
            b.setAttribute('aria-selected', String(active));
          });
          panels.forEach(function (p) {
            p.hidden = p.getAttribute('data-tab-panel') !== name;
          });
        });
      });
    });

    /* Hero interactive topology preset switcher */
    const heroScenes = {
      civ6: {
        title: 'Room #8848 · Civilization VI · 62900',
        invite: 'LP1-eyJzIjoid3NzOi8vcGFydHkuZXhhbXBsZS5jb206ODQ0My93cyIsInIiOiI4ODQ4IiwiZyI6IkNpdmlsaXphdGlvbiBWSSJ9',
        hint: '255.255.255.255 广播自动单播透传 · 4/4 在线'
      },
      mc: {
        title: 'Room #2556 · Minecraft LAN · 25565',
        invite: 'LP1-eyJzIjoid3NzOi8vcGFydHkuZXhhbXBsZS5jb206ODQ0My93cyIsInIiOiIyNTU2IiwiZyI6Ik1pbmVjcmFmdCJ9',
        hint: '224.0.2.60 组播自动发现 · 多人游戏大厅直出'
      },
      palworld: {
        title: 'Room #8211 · Palworld · 8211',
        invite: 'LP1-eyJzIjoid3NzOi8vcGFydHkuZXhhbXBsZS5jb206ODQ0My93cyIsInIiOiI4MjExIiwiZyI6IlBhbHdvcmxkIn0',
        hint: '玩家直连 10.10.0.1:8211 · 端到端 WireGuard 加密'
      }
    };

    document.querySelectorAll('[data-hero-scene]').forEach(function (pill) {
      pill.addEventListener('click', function () {
        const key = pill.getAttribute('data-hero-scene');
        const scene = heroScenes[key];
        if (!scene) return;
        document.querySelectorAll('[data-hero-scene]').forEach(function (p) {
          p.classList.toggle('active', p === pill);
        });
        const titleEl = document.getElementById('heroRoomTitle');
        const invEl = document.getElementById('heroInviteCode');
        const hintEl = document.getElementById('heroSceneHint');
        const copyBtn = document.getElementById('heroCopyInvite');
        if (titleEl) titleEl.textContent = scene.title;
        if (invEl) invEl.textContent = scene.invite;
        if (hintEl) hintEl.textContent = scene.hint;
        if (copyBtn) copyBtn.setAttribute('data-copy-text', scene.invite);
      });
    });

    /* Manual page: scrollspy TOC + keyword filter */
    const tocLinks = Array.from(document.querySelectorAll('.toc-list a[href^="#"]'));
    if (tocLinks.length) {
      const sections = tocLinks
        .map(function (a) { return document.querySelector(a.getAttribute('href')); })
        .filter(Boolean);

      function updateActiveToc() {
        let current = sections[0];
        const scrollY = window.scrollY + 110;
        for (let i = 0; i < sections.length; i++) {
          if (sections[i].offsetTop <= scrollY) {
            current = sections[i];
          }
        }
        if (!current) return;
        tocLinks.forEach(function (a) {
          a.classList.toggle('active', a.getAttribute('href') === '#' + current.id);
        });
      }

      window.addEventListener('scroll', updateActiveToc, { passive: true });
      updateActiveToc();
    }

    const searchInput = document.getElementById('guideSearch');
    if (searchInput) {
      const sections = Array.from(document.querySelectorAll('.docs-section'));
      const faqs = Array.from(document.querySelectorAll('.faq-item'));
      const emptyBanner = document.getElementById('guideSearchEmpty');

      searchInput.addEventListener('input', function () {
        const q = searchInput.value.trim().toLowerCase();
        let visibleCount = 0;
        sections.forEach(function (sec) {
          if (!q) {
            sec.hidden = false;
            visibleCount++;
            return;
          }
          const matched = sec.textContent.toLowerCase().indexOf(q) !== -1;
          sec.hidden = !matched;
          if (matched) visibleCount++;
        });
        faqs.forEach(function (item) {
          if (!q) {
            item.hidden = false;
            return;
          }
          const matched = item.textContent.toLowerCase().indexOf(q) !== -1;
          item.hidden = !matched;
          if (matched) item.open = true;
        });
        if (emptyBanner) {
          emptyBanner.hidden = visibleCount > 0;
        }
      });
    }
  });
})();
