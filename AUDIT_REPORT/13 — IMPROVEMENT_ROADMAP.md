# 13 — IMPROVEMENT ROADMAP (6 FASE TERSTRUKTUR)
**Tujuan:** Peta jalan remediasi berurutan dari pengamanan darurat (`PHASE A`) hingga kesiapan produksi penuh (`PHASE F`).
*(Catatan: Sesuai prinsip audit, belum ada perubahan kode yang dilakukan—roadmap ini menunggu persetujuan implementasi).*

---

## PHASE A — Emergency Security Containment & Compliance (`P0`)
*Target: Menghentikan seluruh risiko kebocoran kredensial, akses tidak sah multi-tenant, dan pelanggaran lisensi.*
1. **Rotasi & Isolasi Kredensial (`SEC-01`, `SEC-05`):**
   - Cabut/rotasi Firebase `apiKey`, `vapidKey`, dan token worker lama yang terekspos di histori repo GitHub.
   - Hapus penyimpanan `apiKey` dari `localStorage` (`ukp_cloudCfg`) dan siapkan endpoint proxy server-side (`/api/gemini`) bila fitur Gemini ingin dipakai di produksi tanpa mengekspos kunci di query URL.
2. **Perketat Firestore Security Rules (`SEC-02`):**
   - Terapkan RBAC di `rooms/{rid}/members/{uid}` (`role: 'owner' | 'member'`), batasi operasi destruktif dan penulisan `settings`/`devices` hanya untuk pemilik atau UID terkait.
   - Tambahkan validasi tipe field, batas ukuran string/payload (`request.resource.data.keys().hasAll(...)`), serta pindahkan validasi kode undangan ke Cloud Function / mekanisme rate-limited agar tidak bisa di-brute-force oleh Anonymous Auth.
3. **Amankan Autentikasi Lokal & Google Apps Script (`SEC-03`, `SEC-04`):**
   - Pastikan template Apps Script v73 memeriksa `secretToken` / HMAC header di dalam `doPost(e)` sebelum `list`, `getData`, atau `backup`.
   - Nonaktifkan klaim keamanan palsu pada `doBiometricLogin()` (atau lakukan verifikasi WebAuthn signature server-side / dokumentasikan secara jujur sebagai OS convenience lock saja), serta seragamkan hashing `emergencyKey` memakai PBKDF2-SHA256 >= 100.000 iterasi dengan salt acak per pengguna.
4. **Bersihkan Modul `/games/` (`OPS-01`):**
   - Hapus `/games/operasi-garuda.html` beserta referensi ROM `mslugx.zip` & `neogeo.zip` dari repository, atau ganti total dengan mini-game HTML5 orisinal bebas CDN eksternal.

---

## PHASE B — Financial & Data Integrity Fixes (`P1`)
*Target: Menjamin keakuratan akuntansi saldo, aset, transfer, rekonsiliasi, dan konsistensi ID.*
1. **Perbaiki State Machine Transfer `saveTx()` (`FIN-01`):**
   - Saat edit `keluar`/`masuk` -> `pindah`, buat pasangan transaksi `i2` baru dan tautkan `linkedId` dua arah.
   - Saat edit `pindah` -> `keluar`/`masuk`, hapus `old.linkedId` secara atomik dan bersihkan `subTipe`.
2. **Perbaiki Perhitungan Net Worth, Aset, Budget, & Rekonsiliasi (`FIN-02`, `FIN-03`, `FIN-05`, `FIN-06`):**
   - Ubah `calcNetWorth()` (`4544`) agar memakai `hitungTotalAset()` (`qty * harga_unit`) atau konsolidasikan ke satu fungsi tunggal.
   - Izinkan rekonsiliasi saldo aktual `Rp 0` pada `_hitungSelisihRekon()` dan seragamkan input angka.
   - Perbaiki `openEditAset()` agar tidak membulatkan pecahan desimal berat/unit (`2.5g`).
   - Masukkan filter `isRealExpense(t)` di `showBudgetHint()`, perbaiki rentang minggu ke-4 `calcHealthScore()` mencakup tanggal 29–31, dan samakan awal minggu Senin tanpa indeks tanggal negatif pada `_renderBudgetGauges()`.
   - Aktifkan fungsi nyata untuk `startDay`, `currency`, dan pembacaan `ukp_bhistory_*` di `showBudget()` (atau hapus opsi UI yang tidak aktif).
3. **Normalisasi Tipe ID & Mekanisme LWW Sync (`FIN-04`, `DB-01`, `DB-02`):**
   - Gunakan format ID string konsisten di seluruh sistem (hapus unary `+` pada ID kategori/akun/goal yang merusak ID `'i...'` menjadi `NaN`).
   - Terapkan perbandingan timestamp `updatedAt` (Last-Write-Wins) pada `_applyCol`/`_doPush`, tunggu seluruh koleksi `firsts` selesai sebelum auto-push (batal push jika timeout 12s belum lengkap), dan samakan field restore `aksiCepatAktif` + pembersihan `Restore Chunks` di Apps Script.

---

## PHASE C — Frontend Bug Fixes, XSS Sanitization, & A11y (`P1`–`P2`)
1. **Sanitasi Injeksi HTML & Kalkulator (`SEC-05`):**
   - Perbarui `esc()` agar meng-escape tanda kutip tunggal `'` (`&#39;`), ganti semua penyisipan HTML mentah (`_activeTagFilter`, `onerror`, `testAiKey`, `logoUrl` dengan whitelist protokol `https:`/`data:image/`, `showNotifCenter`, `showRestoreFromGSheet` tanpa raw `JSON.stringify` di `onclick`), dan ganti `Function()` di `calcEval()` dengan parser ekspresi matematika aman (Shunting-yard / AST).
2. **Perbaiki Navigasi & Kontrol UI (`FE-01`, `FE-03`):**
   - Arahkan `AC_ALL.goal` ke `goTab('tab')`, tambah ikon `voice`, hentikan paksa `classList.add('active')` di `renderLap()`, perbaiki `toggleDark()` menjadi `.overlay`, update opsi `#qaKat` saat `qaSetType('masuk')`, hapus entity mentah `'&#x1F3E6;'`, rapikan `#txAdvFilterBar`, dan tambahkan `'T00:00:00'` pada seluruh `new Date(t.tgl)`.
3. **Peningkatan A11y (`FE-02`):**
   - Ubah `#heatmapDayModal` menjadi `.overlay` ber-ARIA (`role="dialog"`, Escape close, focus trap), perbaiki rasio kontras label `.th-neondark` minimal `4.5:1`, pulihkan `:focus-visible` ring, dan hilangkan nested interactive element pada `txRow`.

---

## PHASE D — Voice Parser, PWA Offline, & Performance Optimization (`P1`–`P2`)
1. **Perbaikan `voice-tx.js` (`BE-01`):**
   - Tolak atau tangani tanda negatif eksplisit agar `"-50rb"` tidak pernah berubah menjadi `1000`.
   - Tambahkan dukungan unit `"m"`/`"miliar"`, keluarkan `"lusa"` dari `FILLER` sebelum deteksi tanggal, pisahkan angka berurutan yang bukan satuan agar `"25rb 50rb"` tidak terjumlahkan diam-diam, dan rapikan ekstraksi sisa token multi-nominal.
2. **Self-Host Dependensi PWA (`PWA-01`):**
   - Bundel lokal (atau cache eksplisit di `sw.js`) untuk `Chart.js`, `xlsx`, `jspdf`, dan Firebase SDK agar ekspor PDF/Excel dan grafik bekerja 100% offline sejak kunjungan pertama.
3. **Optimasi Performa (`PERF-01`):**
   - Hapus/gabungkan 3 `MutationObserver` global di `document.body` menjadi event/hook eksplisit pasca-render tanpa loop `getComputedStyle` berulang.
   - Cache indeks transaksi per bulan/tahun di memori sehingga `txMonth()` tidak memindai `S.txs` secara linear >20 kali per render.

---

## PHASE E — Modularization & Engineering Tooling (`P2`–`P3`)
1. **Dekonstruksi Monolit `index.html`:** Pecah CSS (~180 KB) dan 20 blok JS (~735 KB) ke struktur Vite + TypeScript/ES Modules (`src/state`, `src/finance`, `src/sync`, `src/ui`).
2. **Kebersihan Kode (`OPS-02`, `DB-03`):** Hapus deklarasi ganda `mkGrad`, sinkronkan penomoran versi tunggal di seluruh aplikasi/README, dan migrasikan penyimpanan data transaksi besar dari `localStorage` (batas 5 MB) ke `IndexedDB` dengan fallback transaksi atomik.

---

## PHASE F — Automated QA, Security Hardening Server, & Production Release Gate
1. **Test Automation & Lockfile:** Buat `package-lock.json`, jalankan `npm audit`, tambahkan Vitest unit test (logika finansial + `voice-tx.js`), Firestore Emulator rules tests, dan Playwright E2E untuk viewport desktop/mobile.
2. **Hardening HTTP Server (`FE-04`):** Tambahkan `helmet` (CSP ketat, `X-Frame-Options: DENY`, `X-Content-Type-Options: nosniff`, `Referrer-Policy`), matikan `X-Powered-By`, aktifkan `compression` (gzip/brotli), dan lakukan Lighthouse verification gate sebelum Go-Live.
