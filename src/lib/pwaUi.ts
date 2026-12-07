import { registerSW } from 'virtual:pwa-register';

interface BeforeInstallPromptEvent extends Event {
  prompt: () => Promise<void>;
  userChoice: Promise<{ outcome: 'accepted' | 'dismissed'; platform: string }>;
}

let deferredPrompt: BeforeInstallPromptEvent | null = null;
let initialized = false;

function isAndroidWebView(): boolean {
  const w = window as unknown as { Android?: unknown; NativeBridge?: unknown };
  const ua = navigator.userAgent;
  return (
    /wv/.test(ua) ||
    (/Android.*Version\/\d/.test(ua) && !/Chrome\//.test(ua)) ||
    w.Android !== undefined ||
    (w.NativeBridge !== undefined && !ua.includes('Chrome/'))
  );
}

export function isStandaloneMode(): boolean {
  const nav = window.navigator as Navigator & { standalone?: boolean };
  return (
    window.matchMedia('(display-mode: standalone)').matches || nav.standalone === true
  );
}

function installBannerSuppressed(): boolean {
  const d = localStorage.getItem('ukp_pwa_dismissed') || '0';
  if (d === 'forever') return true;
  return Date.now() - (parseInt(d, 10) || 0) < 14 * 24 * 60 * 60 * 1000;
}

export function hideInstallBanner(): void {
  const b = document.getElementById('pwaBanner');
  if (b) b.remove();
  try {
    localStorage.setItem('ukp_pwa_dismissed', String(Date.now()));
  } catch {
    // ignore
  }
}

export function dismissInstallBannerForever(): void {
  const b = document.getElementById('pwaBanner');
  if (b) b.remove();
  try {
    localStorage.setItem('ukp_pwa_dismissed', 'forever');
  } catch {
    // ignore
  }
}

export function showManualInstall(): void {
  const isIOS = /iphone|ipad|ipod/i.test(navigator.userAgent);
  const msg = isIOS
    ? '📱 Di Safari iOS:\n1. Tap ikon Share (kotak + panah atas)\n2. Pilih "Add to Home Screen"\n3. Tap "Add" → selesai!'
    : '📱 Di Chrome Android:\n1. Tap menu ⋮ (titik 3 di kanan atas)\n2. Pilih "Add to Home Screen" / "Install App"\n3. Tap "Install" → selesai!';
  const w = window as unknown as { toast?: (m: string, ms?: number) => void };
  if (typeof w.toast === 'function') w.toast(msg, 6000);
}

export async function triggerInstall(): Promise<boolean> {
  if (!deferredPrompt) {
    showManualInstall();
    return false;
  }
  await deferredPrompt.prompt();
  const { outcome } = await deferredPrompt.userChoice;
  deferredPrompt = null;
  hideInstallBanner();
  return outcome === 'accepted';
}

export function showInstallBanner(): void {
  if (installBannerSuppressed()) return;
  if (document.getElementById('pwaBanner')) return;
  if (isStandaloneMode()) return;
  const isDesk = window.matchMedia('(hover:hover) and (pointer:fine)').matches;
  if (isDesk && !deferredPrompt) return;

  const banner = document.createElement('div');
  banner.id = 'pwaBanner';
  banner.className = 'pwa-banner';
  banner.setAttribute('role', 'region');
  banner.setAttribute('aria-label', 'Pasang aplikasi');
  banner.innerHTML =
    '<div class="pwa-ico"><svg viewBox="0 0 24 24" fill="none" stroke="rgba(255,255,255,.95)" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round"><use href="#ico-wallet"/></svg></div>' +
    '<div class="pwa-txt"><div class="pwa-t">Install UangKu Pro</div>' +
    '<div class="pwa-s">' +
    (isDesk ? 'Pasang sebagai aplikasi di komputer kamu' : 'Simpan ke layar utama HP kamu') +
    '</div></div>' +
    '<button type="button" class="pwa-go" onclick="triggerInstall()">Install</button>' +
    '<button type="button" class="pwa-x" onclick="dismissInstallBannerForever()" aria-label="Jangan tampilkan lagi" title="Jangan tampilkan lagi">&#x2715;</button>';
  document.body.appendChild(banner);
}

function updateOfflineIndicator(): void {
  let el = document.getElementById('offlineIndicatorBanner');
  if (navigator.onLine) {
    if (el) el.remove();
    return;
  }
  if (!el) {
    el = document.createElement('div');
    el.id = 'offlineIndicatorBanner';
    el.className = 'ukp-offline-pill';
    el.setAttribute('role', 'status');
    el.setAttribute('aria-live', 'polite');
    el.innerHTML =
      '<span class="ukp-offline-dot" aria-hidden="true"></span><span>Mode Offline — Data lokal tetap tersimpan</span>';
    document.body.appendChild(el);
  }
}

export function getPwaInstallStatus(): { canInstallPrompt: boolean; isStandalone: boolean; isIOS: boolean } {
  return {
    canInstallPrompt: !!deferredPrompt,
    isStandalone: isStandaloneMode(),
    isIOS: /iphone|ipad|ipod/i.test(navigator.userAgent),
  };
}

export function initPwaLifecycle(): void {
  if (initialized) return;
  initialized = true;

  const w = window as unknown as Record<string, unknown>;
  w.showInstallBanner = showInstallBanner;
  w.hideInstallBanner = hideInstallBanner;
  w.dismissInstallBannerForever = dismissInstallBannerForever;
  w.triggerInstall = triggerInstall;
  w.showManualInstall = showManualInstall;
  w.getPwaInstallStatus = getPwaInstallStatus;

  if (!isAndroidWebView() && 'serviceWorker' in navigator) {
    const isDev = Boolean((import.meta as ImportMeta & { env?: { DEV?: boolean } }).env?.DEV);
    if (isDev) {
      const ctrlUrl = navigator.serviceWorker.controller?.scriptURL || '';
      const hadStaleController = !!ctrlUrl && !ctrlUrl.endsWith('/push-sw.js');
      void navigator.serviceWorker
        .getRegistrations()
        .then(async (regs) => {
          const stale = regs.filter((r) => {
            const url = r.active?.scriptURL || r.waiting?.scriptURL || r.installing?.scriptURL || '';
            return !url.endsWith('/push-sw.js');
          });
          if (!stale.length) return;
          await Promise.all(stale.map((r) => r.unregister().catch(() => false)));
          if ('caches' in window) {
            const keys = await caches.keys().catch(() => []);
            await Promise.all(keys.map((k) => caches.delete(k).catch(() => false)));
          }
          if (hadStaleController && sessionStorage.getItem('ukp_dev_sw_cleaned') !== '1') {
            sessionStorage.setItem('ukp_dev_sw_cleaned', '1');
            window.location.reload();
          }
        })
        .catch(() => {});
    } else {
      const updateSW = registerSW({
        immediate: true,
        onNeedRefresh() {
          const busy = ['ovTx', 'ovGen'].some((id) =>
            document.getElementById(id)?.classList.contains('open')
          );
          if (busy) {
            w._swPendingReload = true;
            const toast = w.toast as ((m: string) => void) | undefined;
            toast?.('🔄 Pembaruan siap — akan diterapkan setelah form ditutup');
            return;
          }
          updateSW(true);
        },
        onOfflineReady() {
          console.log('[PWA] Offline cache siap digunakan');
        },
      });
      w._swUpdate = updateSW;
    }
  }

  window.addEventListener('beforeinstallprompt', (e) => {
    e.preventDefault();
    deferredPrompt = e as BeforeInstallPromptEvent;
    setTimeout(showInstallBanner, 2000);
  });

  window.addEventListener('appinstalled', () => {
    hideInstallBanner();
    deferredPrompt = null;
    const toast = w.toast as ((m: string) => void) | undefined;
    toast?.('🎉 UangKu Pro berhasil diinstall!');
  });

  window.addEventListener('online', updateOfflineIndicator);
  window.addEventListener('offline', updateOfflineIndicator);
  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', updateOfflineIndicator);
  } else {
    updateOfflineIndicator();
  }

  const dismissed = localStorage.getItem('ukp_pwa_dismissed') || '0';
  if (dismissed !== 'forever') {
    const numDismissed = parseInt(dismissed, 10) || 0;
    if (!isStandaloneMode() && Date.now() - numDismissed > 3 * 24 * 60 * 60 * 1000) {
      setTimeout(() => {
        if (!deferredPrompt && !document.getElementById('pwaBanner')) {
          showInstallBanner();
        }
      }, 3000);
    }
  }
}
