interface PushMessagePayload {
  notification?: { title?: string; body?: string };
  data?: { title?: string; body?: string; senderDevice?: string };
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
}

const TOK = 'ukp_pushTok';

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

  function isActive(): boolean {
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

  let swListenerAttached = false;
  let lastNotifSignature = '';
  let lastNotifAt = 0;

  function handleIncomingPayload(payload: PushMessagePayload): void {
    const sender = payload?.data?.senderDevice;
    if (sender && w._devId && sender === w._devId()) return;
    const title = payload?.notification?.title || payload?.data?.title || 'Transaksi Keluarga Baru';
    const body = payload?.notification?.body || payload?.data?.body || '';
    const sig = `${title}|${body}|${sender || ''}`;
    const now = Date.now();
    if (sig === lastNotifSignature && now - lastNotifAt < 4000) return;
    lastNotifSignature = sig;
    lastNotifAt = now;
    if (body) w.toast?.(`🔔 ${title}: ${body}`, 3500);
    else w.toast?.(`🔔 ${title}`, 3500);
    if (typeof w.sendLocalNotif === 'function' && document.hidden) {
      w.sendLocalNotif(title, body);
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

  async function register(): Promise<boolean> {
    try {
      if (!supported() || !configured() || Notification.permission !== 'granted') return false;
      if (!w._fsReady || !w.ROOM_ID || !w._auth || !w._auth.currentUser) return false;
      const reg = await navigator.serviceWorker.ready;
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

  w.ukpPushConfigured = configured;
  w.ukpPushIsActive = isActive;

  w.ukpPushSub = function () {
    if (!configured()) return 'Server push belum diaktifkan · Sync & notif lokal tetap aktif';
    if ('Notification' in window && Notification.permission === 'denied') {
      return 'Izin notifikasi diblokir browser — aktifkan di pengaturan situs';
    }
    if (isActive()) return 'Aktif di HP ini · ketuk untuk mematikan';
    return 'Dapat notif saat HP pasangan mencatat transaksi';
  };

  w.ukpPushEnable = async function () {
    if (!configured()) {
      w.toast?.('ℹ️ Push antar-HP belum diaktifkan. Isi PUSH_VAPID_KEY & FIREBASE_SERVICE_ACCOUNT_JSON di server.', 4000);
      return false;
    }
    if (CFG().apiUrl === '/api/push/notify') {
      try {
        const st = await fetch('/api/push/status', { cache: 'no-store' });
        if (st.ok) {
          const data = (await st.json()) as { serverReady?: boolean };
          if (!data.serverReady) {
            w.toast?.('ℹ️ Endpoint server aktif, tinggal isi FIREBASE_SERVICE_ACCOUNT_JSON di environment server.', 4000);
            return false;
          }
        }
      } catch {
        // lanjutkan bila offline check gagal
      }
    }
    if (!supported()) {
      w.toast?.('⚠️ Browser ini belum mendukung notifikasi push');
      return false;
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
    w.toast?.(ok ? '🔔 Notifikasi aktif untuk transaksi dari HP pasangan' : '⚠️ Gagal mengaktifkan notifikasi push');
    return ok;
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
    } catch {
      // ignore
    }
    w.toast?.('🔕 Notifikasi push dimatikan di HP ini');
  };

  w.ukpPushToggle = async function () {
    if (!configured()) {
      await w.ukpPushEnable?.();
      return;
    }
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
      const idToken = await w._auth.currentUser.getIdToken();
      const u = w._auth.currentUser;
      const label = u.displayName || (u.email || '').split('@')[0] || 'Anggota';
      fetch(CFG().apiUrl!, {
        method: 'POST',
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

  let tries = 0;
  const t = setInterval(() => {
    if (++tries > 40) return clearInterval(t);
    if (w._fsReady && w.ROOM_ID) {
      clearInterval(t);
      void register();
    }
  }, 3000);
}
