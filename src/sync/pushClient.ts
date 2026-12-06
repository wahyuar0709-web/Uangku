interface PushGlobal {
  PUSH_CONFIG?: { vapidKey?: string; apiUrl?: string };
  firebase?: {
    messaging?: { isSupported?: () => boolean } & (() => {
      getToken: (opts: { vapidKey: string; serviceWorkerRegistration: ServiceWorkerRegistration }) => Promise<string>;
      deleteToken: () => Promise<boolean>;
    });
  };
  _fs?: unknown;
  _auth?: { currentUser?: { uid: string; email?: string; displayName?: string; getIdToken: () => Promise<string> } | null };
  _rc?: () => { collection: (name: string) => { doc: (id: string) => { set: (d: unknown, o?: unknown) => Promise<void>; delete: () => Promise<void> } } };
  _fsReady?: boolean;
  _devId?: () => string;
  _TS?: () => unknown;
  ROOM_ID?: string;
  toast?: (msg: string) => void;
  renderAll?: () => void;
  sendWANotif?: (tx: { tipe?: string; jumlah?: number; desk?: string }) => void;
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
      return true;
    } catch (e: unknown) {
      const err = e as { code?: string; message?: string };
      console.warn('[Push] register gagal:', err.code || err.message);
      return false;
    }
  }

  w.ukpPushSub = function () {
    if (!configured()) return 'Belum dikonfigurasi (PUSH_CONFIG kosong)';
    if (localStorage.getItem(TOK)) return 'Aktif di HP ini · ketuk untuk mematikan';
    return 'Dapat notif saat HP lain mencatat transaksi';
  };

  w.ukpPushEnable = async function () {
    if (!configured()) {
      w.toast?.('⚠️ Notifikasi belum dikonfigurasi (PUSH_CONFIG kosong)');
      return false;
    }
    if (!supported()) {
      w.toast?.('⚠️ Browser ini belum mendukung notifikasi push');
      return false;
    }
    if (!w.ROOM_ID || !w._auth || !w._auth.currentUser) {
      w.toast?.('⚠️ Masuk dan gabung room dulu (Sinkronisasi Multi-HP)');
      return false;
    }
    const p = await Notification.requestPermission();
    if (p !== 'granted') {
      w.toast?.('🔕 Izin notifikasi ditolak');
      return false;
    }
    const ok = await register();
    w.toast?.(ok ? '🔔 Notifikasi aktif untuk transaksi dari HP lain' : '⚠️ Gagal mengaktifkan notifikasi');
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
    localStorage.removeItem(TOK);
    w.toast?.('🔕 Notifikasi dimatikan di HP ini');
  };

  w.ukpPushToggle = async function () {
    if (localStorage.getItem(TOK)) await w.ukpPushDisable?.();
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
        headers: { 'Content-Type': 'application/json' },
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

  const orig = w.sendWANotif;
  w.sendWANotif = function (tx) {
    try {
      if (typeof orig === 'function') orig.apply(this, [tx]);
    } catch (e) {
      console.warn(e);
    }
    void w.ukpPushNotify?.(tx);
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
