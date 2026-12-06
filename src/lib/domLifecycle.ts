const NATIVE_TAG_RE = /^(A|BUTTON|INPUT|SELECT|TEXTAREA|SUMMARY|LABEL)$/;
const SKIP_CLICK_SEL = '.overlay,.calc-overlay,.lightbox,.onboard,.splash,.loading';
const FORM_CTRL_SEL = 'input:not([type=hidden]),select,textarea';
const FOCUSABLE_SEL =
  'a[href],button:not([disabled]),input:not([disabled]):not([type=hidden]),select:not([disabled]),textarea:not([disabled]),[tabindex]:not([tabindex="-1"])';

const ICON_BTN_NAMES: [RegExp, string][] = [
  [/^toggleDark/, 'Ganti mode gelap atau terang'],
  [/^showNotifCenter/, 'Buka notifikasi'],
  [/^openCalc\(/, 'Buka kalkulator'],
  [/^closeCalc/, 'Tutup kalkulator'],
  [/^calcDel/, 'Hapus digit terakhir'],
  [/^chM\(-1\)/, 'Bulan sebelumnya'],
  [/^chM\(1\)/, 'Bulan berikutnya'],
  [/^showTxAdvFilter/, 'Filter lanjutan'],
];

const PAGE_TITLES: Record<string, string> = {
  pHome: 'Beranda',
  pTx: 'Transaksi',
  pLap: 'Laporan',
  pTab: 'Tabungan dan perencanaan',
  pMore: 'Lainnya',
};

let labelCounter = 0;
let headingCounter = 0;
let fitScheduled = false;
let a11yScheduled = false;
let initialized = false;

interface DialogStackEntry {
  ov: HTMLElement;
  from: Element | null;
}

const dialogStack: DialogStackEntry[] = [];

export function fitBalanceNumbers(): void {
  if (fitScheduled) return;
  fitScheduled = true;
  requestAnimationFrame(() => {
    fitScheduled = false;
    document.querySelectorAll<HTMLElement>('.bal-num').forEach((el) => {
      el.style.removeProperty('font-size');
      let fs = parseFloat(getComputedStyle(el).fontSize);
      while (el.scrollWidth > el.clientWidth + 1 && fs > 18) {
        fs -= 1;
        el.style.setProperty('font-size', fs + 'px', 'important');
      }
    });
  });
}

function resolveIconButtonName(b: Element): string {
  const oc = (b.getAttribute('onclick') || '').trim();
  for (const [re, name] of ICON_BTN_NAMES) {
    if (re.test(oc)) return name;
  }
  const htmlB = b as HTMLElement;
  if (htmlB.title) return htmlB.title;
  if (
    String(b.className || '').includes('close') ||
    /^[✕×✖]$/.test((b.textContent || '').trim())
  ) {
    return 'Tutup';
  }
  return '';
}

export function enhanceAccessibility(root: ParentNode = document): void {
  root.querySelectorAll<HTMLElement>('[onclick]').forEach((el) => {
    if (
      NATIVE_TAG_RE.test(el.tagName) ||
      el.hasAttribute('role') ||
      el.hasAttribute('tabindex') ||
      el.matches(SKIP_CLICK_SEL)
    ) {
      return;
    }
    el.setAttribute('role', 'button');
    el.setAttribute('tabindex', '0');
  });

  root.querySelectorAll('button:not([aria-label])').forEach((b) => {
    if (/[A-Za-z0-9]/.test(b.textContent || '')) return;
    const nm = resolveIconButtonName(b);
    if (nm) b.setAttribute('aria-label', nm);
  });

  root.querySelectorAll('label:not([for])').forEach((l) => {
    if (l.querySelector(FORM_CTRL_SEL)) return;
    let c: Element | null = null;
    for (let s = l.nextElementSibling, i = 0; s && i < 2 && !c; s = s.nextElementSibling, i++) {
      c = s.matches(FORM_CTRL_SEL) ? s : s.querySelector(FORM_CTRL_SEL);
    }
    if (!c) return;
    if (!c.id) c.id = 'a11y-f' + ++labelCounter;
    l.setAttribute('for', c.id);
  });

  root.querySelectorAll('.sec-title,.sheet-title').forEach((e) => {
    if (!e.hasAttribute('role')) {
      e.setAttribute('role', 'heading');
      e.setAttribute('aria-level', '2');
    }
  });

  Object.keys(PAGE_TITLES).forEach((id) => {
    const p = document.getElementById(id);
    if (p && !p.querySelector(':scope > h1.sr-only')) {
      const h = document.createElement('h1');
      h.className = 'sr-only';
      h.textContent = PAGE_TITLES[id];
      p.insertBefore(h, p.firstChild);
    }
  });
}

export function schedulePostRenderLifecycle(): void {
  fitBalanceNumbers();
  if (a11yScheduled) return;
  a11yScheduled = true;
  requestAnimationFrame(() => {
    a11yScheduled = false;
    try {
      enhanceAccessibility(document);
    } catch {
      // ignore non-fatal DOM error
    }
  });
}

function sheetOf(ov: HTMLElement): HTMLElement {
  return ov.querySelector<HTMLElement>('.sheet,.calc-sheet') || ov;
}

function labelDialog(ov: HTMLElement): void {
  const sh = sheetOf(ov);
  sh.setAttribute('role', 'dialog');
  sh.setAttribute('aria-modal', 'true');
  const t = sh.querySelector<HTMLElement>('.sheet-title,.sec-title,[role=heading]');
  if (t) {
    if (!t.id) t.id = 'dlgT' + ++headingCounter;
    sh.setAttribute('aria-labelledby', t.id);
    sh.removeAttribute('aria-label');
  } else if (ov.id === 'lightbox') {
    sh.setAttribute('aria-label', 'Foto struk');
  } else if (ov.id === 'calcOverlay') {
    sh.setAttribute('aria-label', 'Kalkulator');
  } else if (!sh.getAttribute('aria-labelledby')) {
    sh.setAttribute('aria-label', (sh.textContent || '').replace(/\s+/g, ' ').trim().slice(0, 80) || 'Dialog');
  }
  if (!sh.hasAttribute('tabindex')) sh.setAttribute('tabindex', '-1');
}

function isVisible(e: Element): boolean {
  const h = e as HTMLElement;
  return !!(h.offsetWidth || h.offsetHeight || h.getClientRects().length);
}

function focusables(sh: HTMLElement): HTMLElement[] {
  return Array.from(sh.querySelectorAll<HTMLElement>(FOCUSABLE_SEL)).filter(isVisible);
}

export function onDialogOpened(ov: HTMLElement | null): void {
  if (!ov) return;
  const marked = ov as HTMLElement & { __a11yOpen?: boolean };
  if (marked.__a11yOpen) return;
  marked.__a11yOpen = true;
  dialogStack.push({ ov, from: document.activeElement });
  labelDialog(ov);
  enhanceAccessibility(ov);
  setTimeout(() => {
    if (!ov.classList.contains('open')) return;
    const sh = sheetOf(ov);
    if (!sh.contains(document.activeElement)) {
      try {
        sh.focus({ preventScroll: true });
      } catch {
        sh.focus();
      }
    }
  }, 160);
}

export function onDialogClosed(ov: HTMLElement | null): void {
  if (!ov) return;
  const marked = ov as HTMLElement & { __a11yOpen?: boolean };
  if (!marked.__a11yOpen) return;
  marked.__a11yOpen = false;
  const idx = dialogStack.map((x) => x.ov).lastIndexOf(ov);
  if (idx < 0) return;
  const from = dialogStack.splice(idx, 1)[0].from as HTMLElement | null;
  if (from && from !== document.body && document.contains(from) && isVisible(from)) {
    try {
      from.focus({ preventScroll: true });
    } catch {
      // ignore focus restore failures
    }
  }
}

export function syncNavAriaCurrent(): void {
  document.querySelectorAll('.nb').forEach((t) => {
    if (t.classList.contains('on')) t.setAttribute('aria-current', 'page');
    else t.removeAttribute('aria-current');
  });
}

export function initDomLifecycle(): void {
  if (initialized) return;
  initialized = true;

  const w = window as unknown as Record<string, unknown>;
  w._fitBal = fitBalanceNumbers;
  w._schedulePostRender = schedulePostRenderLifecycle;
  w._onDialogOpened = onDialogOpened;
  w._onDialogClosed = onDialogClosed;
  w._syncNavAria = syncNavAriaCurrent;

  window.addEventListener('resize', fitBalanceNumbers, { passive: true });

  document.addEventListener('keydown', (e: KeyboardEvent) => {
    const t = e.target as HTMLElement | null;
    if (
      (e.key === 'Enter' || e.key === ' ') &&
      t &&
      typeof t.getAttribute === 'function' &&
      t.getAttribute('role') === 'button' &&
      !NATIVE_TAG_RE.test(t.tagName)
    ) {
      e.preventDefault();
      t.click();
    }
  });

  document.addEventListener(
    'keydown',
    (e: KeyboardEvent) => {
      const hm = document.getElementById('heatmapDayModal');
      if (hm && hm.style.display !== 'none') {
        if (e.key === 'Escape') {
          e.stopImmediatePropagation();
          const closeHm = w.closeHeatmapDayModal as (() => void) | undefined;
          if (typeof closeHm === 'function') closeHm();
          else hm.style.display = 'none';
          return;
        }
        if (e.key === 'Tab') {
          const hf = focusables(hm);
          if (!hf.length) {
            e.preventDefault();
            hm.focus();
            return;
          }
          const hfirst = hf[0];
          const hlast = hf[hf.length - 1];
          const ha = document.activeElement;
          if (!hm.contains(ha)) {
            e.preventDefault();
            hfirst.focus();
          } else if (e.shiftKey && (ha === hfirst || ha === hm)) {
            e.preventDefault();
            hlast.focus();
          } else if (!e.shiftKey && ha === hlast) {
            e.preventDefault();
            hfirst.focus();
          }
        }
        return;
      }

      const top = dialogStack.length ? dialogStack[dialogStack.length - 1].ov : null;
      if (!top) {
        const lg = document.getElementById('loginScreen');
        const sp = document.getElementById('splash');
        const activeModal =
          lg && lg.classList.contains('on')
            ? lg
            : sp && sp.style.display !== 'none'
              ? sp
              : null;
        if (!activeModal) return;

        if (activeModal === lg && e.key === 'Escape') {
          const canDismiss = w._canDismissLogin as (() => boolean) | undefined;
          if (typeof canDismiss === 'function' && canDismiss()) {
            e.stopImmediatePropagation();
            (w.hideLogin as (() => void) | undefined)?.();
          }
          return;
        }

        if (e.key !== 'Tab') return;
        const mf = focusables(activeModal);
        if (!mf.length) {
          e.preventDefault();
          activeModal.focus();
          return;
        }
        const mfirst = mf[0];
        const mlast = mf[mf.length - 1];
        const ma = document.activeElement;
        if (!activeModal.contains(ma)) {
          e.preventDefault();
          mfirst.focus();
        } else if (e.shiftKey && (ma === mfirst || ma === activeModal)) {
          e.preventDefault();
          mlast.focus();
        } else if (!e.shiftKey && ma === mlast) {
          e.preventDefault();
          mfirst.focus();
        }
        return;
      }

      if (e.key === 'Escape') {
        e.stopImmediatePropagation();
        if (top.id === 'calcOverlay') (w.closeCalc as () => void)?.();
        else if (top.id === 'lightbox') (w.closeLb as () => void)?.();
        else (w.closeSheet as (id: string) => void)?.(top.id);
        return;
      }

      if (e.key !== 'Tab') return;
      const sh = sheetOf(top);
      const f = focusables(sh);
      if (!f.length) {
        e.preventDefault();
        sh.focus();
        return;
      }
      const first = f[0];
      const last = f[f.length - 1];
      const a = document.activeElement;
      if (!sh.contains(a)) {
        e.preventDefault();
        first.focus();
      } else if (e.shiftKey && (a === first || a === sh)) {
        e.preventDefault();
        last.focus();
      } else if (!e.shiftKey && a === last) {
        e.preventDefault();
        first.focus();
      }
    },
    true
  );

  enhanceAccessibility(document);
  syncNavAriaCurrent();
}
