interface PushMessagePayload {
  notification?: { title?: string; body?: string };
  data?: { title?: string; body?: string; senderDevice?: string; source?: string };
}

interface PushGlobal {
  PUSH_CONFIG?: { vapidKey?: string; apiUrl?: string };
  firebase?: {
    messaging?: { isSupported?: () => boolean } & (() => {
      getToken: (opts: { vapidKey: string; serviceWorkerRegistration: ServiceWorkerRegistration }) => Promise<string>;
      deleteToken: () => Promise<boolean>;
      onMessage?: (cb: (payload: PushMessagePayload) => void) => () => void;
    });
  };
  _fs?: unknown;
  _auth?: { currentUser?: { uid: string; email?: string; displayName?: string; getIdToken: () => Promise<string> } | null };
  _rc?: () => { collection: (name: string) => { doc: (id: string) => { set: (d: unknown, o?: unknown) => Promise<void>; delete: () => Promise<void> } } };
  _fsReady?: boolean;
  _devId?: () => string;
  _TS?: () => unknown;
  ROOM_ID?: string;
  toast?: (msg: string, opts?: number | { duration?: number; immediate?: boolean }) => void;
  sendLocalNotif?: (title: string, body: string) => void;
  renderAll?: () => void;
  ukpPushConfigured?: () => boolean;
  ukpPushIsActive?: () => boolean;
  ukpPushSub?: () => string;
  ukpPushEnable?: () => Promise<boolean>;
  ukpPushDisable?: () => Promise<void>;
  ukpPushToggle?: () => Promise<void>;
  ukpPushNotify?: (tx: { tipe?: string; jumlah?: number; desk?: string }) => Promise<void>;
  _onPartnerTxSynced?: (payload: PushMessagePayload) => void;
}

const TOK = 'ukp_pushTok';
const RT_KEY = 'ukp_rt_notif';

export function initPushClient(): void {
  const w = window as unknown as PushGlobal;
  const CFG = () => w.PUSH_CONFIG || {};
  let fgListenerAttached = false;

  function supported(): boolean {
    return (
      typeof w.firebase !== 'undefined' &&
      !!w.firebase.messaging &&
      typeof w.firebase.messaging.isSupported === 'function' &&
      w.firebase.messaging.isSupported() &&
      'serviceWorker' in navigator &&
      'Notification' in window
    );
  }

  function configured(): boolean {
    return !!(CFG().vapidKey && CFG().apiUrl);
  }

  function getStatusUrl(): string {
    const raw = (CFG().apiUrl || '').trim();
    if (!raw) return './api/push/status';
    try {
      const target = new URL(raw, window.location.href);
      if (target.pathname.endsWith('/notify')) {
        target.pathname = target.pathname.slice(0, -'/notify'.length) + '/status';
      } else if (!target.pathname.endsWith('/status')) {
        target.pathname = target.pathname.replace(/\/+$/, '') + '/status';
      }
      target.search = '';
      target.hash = '';
      return target.toString();
    } catch {
      return './api/push/status';
    }
  }

  function isCrossOriginUrl(targetUrl: string): boolean {
    try {
      return new URL(targetUrl, window.location.href).origin !== window.location.origin;
    } catch {
      return false;
    }
  }

  function isFcmActive(): boolean {
    if (!configured()) return false;
    const permGranted = 'Notification' in window && Notification.permission === 'granted';
    if (!permGranted) {
      if (localStorage.getItem(TOK)) {
        try {
          localStorage.removeItem(TOK);
        } catch {
          // ignore
        }
      }
      return false;
    }
    return !!localStorage.getItem(TOK);
  }

  function isRealtimeActive(): boolean {
    if (localStorage.getItem(RT_KEY) !== '1') return false;
    if ('Notification' in window && Notification.permission === 'denied') {
      try {
        localStorage.removeItem(RT_KEY);
      } catch {
        // ignore
      }
      return false;
    }
    return true;
  }

  function isActive(): boolean {
    return isFcmActive() || isRealtimeActive();
  }

  let swListenerAttached = false;
  let lastNotifSignature = '';
  let lastNotifAt = 0;

  async function showBrowserNotification(title: string, body: string): Promise<void> {
    if (!('Notification' in window) || Notification.permission !== 'granted') return;
    try {
      if ('serviceWorker' in navigator) {
        const reg = await navigator.serviceWorker.getRegistration();
        if (reg && typeof reg.showNotification === 'function') {
          await reg.showNotification(title, {
            body,
            icon: './icons/icon-192.png',
            badge: './icons/icon-192.png',
            tag: 'ukp-rt-' + Date.now(),
            data: { url: './?tab=tx' },
          });
          return;
        }
      }
    } catch {
      // fall back to window.Notification
    }
    w.sendLocalNotif?.(title, body);
  }

  function handleIncomingPayload(payload: PushMessagePayload): void {
    const sender = payload?.data?.senderDevice;
    if (sender && w._devId && sender === w._devId()) return;
    const title = payload?.notification?.title || payload?.data?.title || 'Transaksi Keluarga Baru';
    const body = payload?.notification?.body || payload?.data?.body || '';
    const sig = sender && body ? `${sender}|${body}` : `${title}|${body}|${sender || ''}`;
    const now = Date.now();
    if (sig === lastNotifSignature && now - lastNotifAt < 8000) return;
    lastNotifSignature = sig;
    lastNotifAt = now;
    if (body) w.toast?.(`🔔 ${title}: ${body}`, 3500);
    else w.toast?.(`🔔 ${title}`, 3500);
    if (document.hidden) {
      void showBrowserNotification(title, body);
    }
  }

  function attachForegroundListener(): void {
    if (!swListenerAttached && 'serviceWorker' in navigator) {
      swListenerAttached = true;
      navigator.serviceWorker.addEventListener('message', (event: MessageEvent) => {
        const msg = event.data as { type?: string; payload?: PushMessagePayload } | null;
        if (msg && msg.type === 'UKP_PUSH_MESSAGE' && msg.payload) {
          handleIncomingPayload(msg.payload);
        }
      });
    }
    if (fgListenerAttached || !supported()) return;
    try {
      const msgApi = w.firebase?.messaging?.();
      if (msgApi && typeof msgApi.onMessage === 'function') {
        fgListenerAttached = true;
        msgApi.onMessage((payload: PushMessagePayload) => {
          handleIncomingPayload(payload);
        });
      }
    } catch (e: unknown) {
      console.warn('[Push] foreground listener gagal:', (e as Error).message);
    }
  }

  async function refreshPushConfigFromServer(): Promise<{
    reachable: boolean;
    vapidConfigured: boolean;
    serverReady: boolean;
    httpStatus?: number;
    errorMsg?: string;
  }> {
    const statusUrl = getStatusUrl();
    const crossOrigin = isCrossOriginUrl(statusUrl);
    try {
      const res = await fetch(statusUrl, {
        cache: 'no-store',
        credentials: crossOrigin ? 'omit' : 'same-origin',
      });
      const ct = (res.headers.get('content-type') || '').toLowerCase();
      if (!res.ok || !ct.includes('application/json')) {
        return {
          reachable: false,
          vapidConfigured: false,
          serverReady: false,
          httpStatus: res.status,
          errorMsg: res.redirected ? 'redirect' : ct || `HTTP ${res.status}`,
        };
      }
      const data = (await res.json()) as {
        ok?: boolean;
        vapidConfigured?: boolean;
        serverReady?: boolean;
        vapidKey?: string;
        apiUrl?: string;
      };
      const prevConfigured = configured();
      if (data.vapidKey && data.apiUrl) {
        let resolvedApiUrl = data.apiUrl;
        if (crossOrigin) {
          try {
            resolvedApiUrl = new URL(data.apiUrl, statusUrl).toString();
          } catch {
            resolvedApiUrl = CFG().apiUrl || data.apiUrl;
          }
        }
        w.PUSH_CONFIG = {
          ...(w.PUSH_CONFIG || {}),
          vapidKey: data.vapidKey,
          apiUrl: resolvedApiUrl,
        };
      }
      if (!prevConfigured && configured() && typeof w.renderAll === 'function') {
        try {
          w.renderAll();
        } catch {
          // ignore
        }
      }
      return {
        reachable: true,
        vapidConfigured: !!data.vapidConfigured,
        serverReady: !!data.serverReady,
        httpStatus: res.status,
      };
    } catch (err: unknown) {
      return {
        reachable: false,
        vapidConfigured: false,
        serverReady: false,
        errorMsg: (err as Error)?.message || 'network error',
      };
    }
  }

  async function ensurePushServiceWorker(): Promise<ServiceWorkerRegistration | null> {
    if (!('serviceWorker' in navigator)) return null;
    const existing = await navigator.serviceWorker.getRegistration();
    if (existing?.active) return existing;
    const isDev = Boolean((import.meta as ImportMeta & { env?: { DEV?: boolean } }).env?.DEV);
    if (isDev || !existing) {
      const reg = await navigator.serviceWorker.register('./push-sw.js');
      if (reg.active) return reg;
      const ready = await Promise.race([
        navigator.serviceWorker.ready,
        new Promise<null>((r) => setTimeout(() => r(null), 4000)),
      ]);
      return ready || reg;
    }
    const ready = await Promise.race([
      navigator.serviceWorker.ready,
      new Promise<null>((r) => setTimeout(() => r(null), 4000)),
    ]);
    return ready || existing;
  }

  async function register(): Promise<boolean> {
    try {
      if (!supported() || !configured() || Notification.permission !== 'granted') return false;
      if (!w._fsReady || !w.ROOM_ID || !w._auth || !w._auth.currentUser) return false;
      const reg = await ensurePushServiceWorker();
      if (!reg) return false;
      const token = await w.firebase!.messaging!().getToken({
        vapidKey: CFG().vapidKey!,
        serviceWorkerRegistration: reg,
      });
      if (!token) return false;
      const u = w._auth.currentUser;
      const label = u.displayName || (u.email || '').split('@')[0] || 'Anggota';
      await w._rc!()
        .collection('devices')
        .doc(w._devId!())
        .set({ token, uid: u.uid, label, updatedAt: w._TS!() }, { merge: true });
      localStorage.setItem(TOK, token);
      attachForegroundListener();
      return true;
    } catch (e: unknown) {
      const err = e as { code?: string; message?: string };
      console.warn('[Push] register gagal:', err.code || err.message);
      return false;
    }
  }

  async function enableRealtimeFallback(reasonHint?: string): Promise<boolean> {
    if (!w.ROOM_ID || !w._auth || !w._auth.currentUser) {
      w.toast?.('⚠️ Masuk dan gabung room keluarga dulu');
      return false;
    }
    if ('Notification' in window) {
      if (Notification.permission === 'denied') {
        w.toast?.('🔕 Izin notifikasi diblokir browser — aktifkan di pengaturan situs');
        return false;
      }
      if (Notification.permission !== 'granted') {
        const p = await Notification.requestPermission();
        if (p !== 'granted') {
          w.toast?.('🔕 Izin notifikasi ditolak browser');
          return false;
        }
      }
    }
    try {
      localStorage.setItem(RT_KEY, '1');
    } catch {
      // ignore
    }
    w.toast?.(
      reasonHint ||
        '🔔 Notif real-time aktif saat app terbuka. Untuk push saat app ditutup total, hubungkan PUSH_API_URL & PUSH_VAPID_KEY di GitHub.',
      5500
    );
    return true;
  }

  w.ukpPushConfigured = configured;
  w.ukpPushIsActive = isActive;

  w._onPartnerTxSynced = function (payload: PushMessagePayload) {
    if (!isActive()) return;
    handleIncomingPayload(payload);
  };

  w.ukpPushSub = function () {
    if ('Notification' in window && Notification.permission === 'denied') {
      return 'Izin notifikasi diblokir browser — aktifkan di pengaturan situs';
    }
    if (isFcmActive()) return 'Aktif penuh (FCM) · ketuk untuk mematikan';
    if (isRealtimeActive()) return 'Aktif real-time (saat app terbuka) · ketuk untuk mematikan';
    if (!configured()) return 'Ketuk untuk aktifkan notif real-time (GitHub/web)';
    return 'Dapat notif saat HP pasangan mencatat transaksi';
  };

  w.ukpPushEnable = async function () {
    const status = await refreshPushConfigFromServer();

    if (configured() && status.reachable && status.serverReady) {
      if (!supported()) {
        return enableRealtimeFallback(
          '🔔 Notif real-time diaktifkan (browser belum mendukung FCM latar belakang).'
        );
      }
      if (!w.ROOM_ID || !w._auth || !w._auth.currentUser) {
        w.toast?.('⚠️ Masuk dan gabung room keluarga dulu');
        return false;
      }
      const p = await Notification.requestPermission();
      if (p !== 'granted') {
        w.toast?.('🔕 Izin notifikasi ditolak browser');
        return false;
      }
      const ok = await register();
      if (ok) {
        try {
          localStorage.removeItem(RT_KEY);
        } catch {
          // ignore
        }
        w.toast?.('🔔 Notifikasi push aktif untuk transaksi dari HP pasangan');
        return true;
      }
      return enableRealtimeFallback(
        '🔔 Notif real-time aktif saat app terbuka (registrasi FCM sedang bermasalah).'
      );
    }

    if (status.reachable && status.vapidConfigured && !status.serverReady) {
      return enableRealtimeFallback(
        '🔔 Notif real-time aktif saat app terbuka. Isi FIREBASE_SERVICE_ACCOUNT_JSON di server untuk FCM saat app ditutup.'
      );
    }
    if (status.reachable && !status.vapidConfigured && status.serverReady) {
      return enableRealtimeFallback(
        '🔔 Notif real-time aktif saat app terbuka. Isi PUSH_VAPID_KEY di server untuk FCM saat app ditutup.'
      );
    }
    if (status.reachable) {
      return enableRealtimeFallback(
        '🔔 Notif real-time aktif saat app terbuka. Isi PUSH_VAPID_KEY & FIREBASE_SERVICE_ACCOUNT_JSON di server untuk push latar belakang.'
      );
    }

    return enableRealtimeFallback();
  };

  w.ukpPushDisable = async function () {
    try {
      try {
        await w.firebase?.messaging?.().deleteToken();
      } catch {
        // ignore
      }
      if (w._fs && w.ROOM_ID && w._rc && w._devId) {
        await w._rc().collection('devices').doc(w._devId()).delete();
      }
    } catch (e: unknown) {
      console.warn('[Push] disable:', (e as Error).message);
    }
    try {
      localStorage.removeItem(TOK);
      localStorage.removeItem(RT_KEY);
    } catch {
      // ignore
    }
    w.toast?.('🔕 Notifikasi transaksi dimatikan di HP ini');
  };

  w.ukpPushToggle = async function () {
    if (isActive()) await w.ukpPushDisable?.();
    else await w.ukpPushEnable?.();
    if (typeof w.renderAll === 'function') {
      try {
        w.renderAll();
      } catch {
        // ignore
      }
    }
  };

  w.ukpPushNotify = async function (tx) {
    try {
      if (!configured()) return;
      if (!w.ROOM_ID || !w._auth || !w._auth.currentUser || !navigator.onLine) return;
      const targetApiUrl = CFG().apiUrl!;
      const crossOrigin = isCrossOriginUrl(targetApiUrl);
      const idToken = await w._auth.currentUser.getIdToken();
      const u = w._auth.currentUser;
      const label = u.displayName || (u.email || '').split('@')[0] || 'Anggota';
      fetch(targetApiUrl, {
        method: 'POST',
        credentials: crossOrigin ? 'omit' : 'same-origin',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${idToken}`,
        },
        body: JSON.stringify({
          roomId: w.ROOM_ID,
          idToken,
          senderDevice: w._devId?.(),
          label,
          jenis: tx.tipe === 'pemasukan' ? 'masuk' : 'keluar',
          jumlah: tx.jumlah,
          desk: tx.desk,
        }),
      }).catch(() => {});
    } catch (e: unknown) {
      console.warn('[Push] notify gagal:', (e as Error).message);
    }
  };

  void refreshPushConfigFromServer();

  let tries = 0;
  const t = setInterval(() => {
    if (++tries > 40) return clearInterval(t);
    if (w._fsReady && w.ROOM_ID) {
      clearInterval(t);
      void refreshPushConfigFromServer().then(() => register());
    }
  }, 3000);
}
