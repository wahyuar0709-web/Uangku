/* UangKu Pro — push-client.js
   Notifikasi pop-up ke HP lain di room saat ada transaksi baru. Lihat PUSH-SETUP.md.
   Memakai global dari index.html: _fs, _auth, _rc, _fsReady, _devId, _TS, ROOM_ID, toast. */
(function () {
  const CFG = () => window.PUSH_CONFIG || {};
  const TOK = 'ukp_pushTok';

  function supported() {
    return typeof firebase !== 'undefined' && firebase.messaging && firebase.messaging.isSupported() &&
      'serviceWorker' in navigator && 'Notification' in window;
  }
  function configured() { return !!(CFG().vapidKey && CFG().apiUrl); }

  async function register() {
    try {
      if (!supported() || !configured() || Notification.permission !== 'granted') return false;
      if (typeof _fsReady === 'undefined' || !_fsReady || !ROOM_ID || !_auth || !_auth.currentUser) return false;
      const reg = await navigator.serviceWorker.ready;
      const token = await firebase.messaging().getToken({ vapidKey: CFG().vapidKey, serviceWorkerRegistration: reg });
      if (!token) return false;
      const u = _auth.currentUser;
      const label = u.displayName || (u.email || '').split('@')[0] || 'Anggota';
      await _rc().collection('devices').doc(_devId()).set({ token, uid: u.uid, label, updatedAt: _TS() }, { merge: true });
      localStorage.setItem(TOK, token);
      return true;
    } catch (e) { console.warn('[Push] register gagal:', e.code || e.message); return false; }
  }

  window.ukpPushSub = function () {
    if (!configured()) return 'Belum dikonfigurasi (lihat PUSH-SETUP.md)';
    if (localStorage.getItem(TOK)) return 'Aktif di HP ini · ketuk untuk mematikan';
    return 'Dapat notif saat HP lain mencatat transaksi';
  };

  window.ukpPushEnable = async function () {
    if (!configured()) { toast('⚠️ Notifikasi belum dikonfigurasi (PUSH_CONFIG kosong)'); return false; }
    if (!supported()) { toast('⚠️ Browser ini belum mendukung notifikasi push'); return false; }
    if (typeof ROOM_ID === 'undefined' || !ROOM_ID || !_auth || !_auth.currentUser) {
      toast('⚠️ Masuk dan gabung room dulu (Sinkronisasi Multi-HP)'); return false;
    }
    const p = await Notification.requestPermission();
    if (p !== 'granted') { toast('🔕 Izin notifikasi ditolak'); return false; }
    const ok = await register();
    toast(ok ? '🔔 Notifikasi aktif untuk transaksi dari HP lain' : '⚠️ Gagal mengaktifkan notifikasi');
    return ok;
  };

  window.ukpPushDisable = async function () {
    try {
      try { await firebase.messaging().deleteToken(); } catch (e) {}
      if (typeof _fs !== 'undefined' && _fs && ROOM_ID) await _rc().collection('devices').doc(_devId()).delete();
    } catch (e) { console.warn('[Push] disable:', e.message); }
    localStorage.removeItem(TOK);
    toast('🔕 Notifikasi dimatikan di HP ini');
  };

  window.ukpPushToggle = async function () {
    if (localStorage.getItem(TOK)) await window.ukpPushDisable(); else await window.ukpPushEnable();
    if (typeof renderAll === 'function') try { renderAll(); } catch (e) {}
  };

  // Kirim permintaan push ke Worker untuk transaksi BARU (bukan edit).
  window.ukpPushNotify = async function (tx) {
    try {
      if (!configured()) return;
      if (typeof ROOM_ID === 'undefined' || !ROOM_ID || !_auth || !_auth.currentUser || !navigator.onLine) return;
      const idToken = await _auth.currentUser.getIdToken();
      const u = _auth.currentUser;
      const label = u.displayName || (u.email || '').split('@')[0] || 'Anggota';
      fetch(CFG().apiUrl, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ roomId: ROOM_ID, idToken, senderDevice: _devId(), label,
          jenis: tx.tipe === 'pemasukan' ? 'masuk' : 'keluar', jumlah: tx.jumlah, desk: tx.desk }),
      }).catch(() => {});
    } catch (e) { console.warn('[Push] notify gagal:', e.message); }
  };

  // sendWANotif(tx) dipanggil app tepat saat transaksi masuk/keluar baru dibuat: dibungkus tanpa mengubah kodenya.
  const _orig = window.sendWANotif;
  window.sendWANotif = function (tx) {
    try { if (typeof _orig === 'function') _orig.apply(this, arguments); } catch (e) { console.warn(e); }
    window.ukpPushNotify(tx);
  };

  // Jika izin sudah ada, daftarkan ulang token begitu sync siap.
  let tries = 0;
  const t = setInterval(() => {
    if (++tries > 40) return clearInterval(t);
    if (typeof _fsReady !== 'undefined' && _fsReady && ROOM_ID) { clearInterval(t); register(); }
  }, 3000);
})();
