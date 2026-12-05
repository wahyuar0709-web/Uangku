# 01 — EXECUTIVE SUMMARY
**Aplikasi:** UangKu Pro (`v95 — Firestore Sync (PWA)`)
**Repository Sumber:** `https://github.com/wahyuar0709-web/Uangku`
**Tanggal Audit:** 2026-12-05
**Metode:** Static Source Code Audit + CLI Syntax/Unit Verification + Live Local HTTP Header Verification (Strict Read-Only — Zero Code Mutation)

---

## 1. Ringkasan Eksekutif & 7 Kesimpulan Utama

1. **Arsitektur Monolitik Rentan Technical Debt Tinggi:** Hampir seluruh logika aplikasi (`~962 KB` / `15.918` baris, termasuk `179.8 KB` CSS dan `734.8 KB` JavaScript dalam 20 blok `<script>`) berada di dalam satu file `/index.html` tanpa bundler, TypeScript, linter, maupun automated test suite.
2. **Risiko Keamanan Kritis (`P0`) pada Akses Multi-Tenant, Auth Lokal, & Eksternal Endpoint:** Aturan `firestore.rules` membuka akses baca/tulis/hapus penuh seluruh data ruangan bagi siapa pun yang masuk lewat kode undangan 8 karakter (`invites/{code}`), autentikasi biometrik WebAuthn tidak memverifikasi tanda tangan kriptografis, kunci PIN/password hanya berupa toggle CSS di sisi klien, dan template Google Apps Script v73 menginstruksikan publikasi `Anyone` tanpa token autentikasi.
3. **Integritas Data Finansial Terganggu pada Beberapa Alur Inti (`P1`):** Perubahan tipe transaksi (`pindah` <-> `keluar`/`masuk`) di `saveTx()` memutus pasangan transaksi transfer sehingga saldo total bisa menghilang atau terhitung ganda; nilai aset `S.aset` selalu dihitung `Rp 0` di `calcNetWorth()` karena ketidakcocokan skema field (`nilai` vs `qty * harga_unit`); dan rekonsiliasi saldo Rp 0 diblokir oleh validasi form.
4. **Kesenjangan Sinkronisasi & Backup (`P1`):** Mekanisme sinkronisasi Firestore tidak mengeksekusi Last-Write-Wins (`updatedAt`) saat konflik walau field `updatedAt` dibuat saat migrasi, dan proses restore Google Sheets tidak simetris (`aksiCepatAktif` hilang, `Restore Chunks` tumbuh tanpa pembersihan baris yatim).
5. **Klaim Offline PWA & Modul Game Tidak Konsisten (`P0` & `P1`):** `sw.js` hanya melakukan precache aset lokal inti dan tidak meng-cache library runtime CDN (`Chart.js`, `xlsx`, `jspdf`, Firebase SDK v9.23.0). Sementara direktori `/games/` (`operasi-garuda.html`) berstatus dead code yang tidak tertaut di `index.html`, mengklaim orisinal/offline di `games.json`, padahal mengunduh ROM komersial berhak cipta (`mslugx.zip`, `neogeo.zip`) dan EmulatorJS dari CDN eksternal.
6. **Kualitas Parser Suara & UI/A11y Memerlukan Perbaikan Terarah (`P1`–`P2`):** Pengujian unit Node pada `voice-tx.js` (15 skenario) membuktikan bug parser pada angka negatif (`-50rb` -> `1000`), satuan `5m` (`0`), kata `lusa`, multi-item, serta angka berdekatan yang terjumlahkan otomatis. Di UI, terdapat 3 `MutationObserver` global di `document.body`, beberapa titik injeksi HTML (`innerHTML` / `onclick`), serta mismatch navigasi (`goal` -> tab `lap`, Quick Add kategori `masuk`).
7. **Kesiapan Produksi Belum Terpenuhi:** Tanpa perbaikan `P0` dan `P1`, aplikasi belum layak diproduksi untuk penggunaan multi-pengguna maupun penyimpanan data finansial sensitif skala luas.

---

## 2. Scorecard Audit (11 Kategori Standar)

| # | Kategori Audit | Skor | Rating | Catatan Status |
|---|---|---|---|---|
| 1 | Architecture & Code Quality | **42 / 100** | `POOR` | Monolit `index.html` 15.918 baris, duplikasi fungsi `mkGrad`, dead module `/games/` |
| 2 | Frontend UI/UX & Responsiveness | **62 / 100** | `NEEDS IMPROVEMENT` | Desain visual kaya & responsif dasar ada, namun kontras tema neon & modal custom bermasalah |
| 3 | Frontend Functionality & Interaction | **58 / 100** | `NEEDS IMPROVEMENT` | Mayoritas fitur aktif, tapi ada bug selector, Quick Add tipe `masuk`, & navigasi `goal` |
| 4 | Backend & Business Logic | **45 / 100** | `POOR` | Client-heavy; GAS v73 tanpa auth, parser `voice-tx.js` 5/15 gagal, `calcEval` raw `Function` |
| 5 | Database & Data Integrity | **48 / 100** | `POOR` | Tidak ada LWW Firestore merge, koersi tipe ID (`'i...'` vs `number`), backup tidak simetris |
| 6 | Security | **28 / 100** | `POOR` | Firestore rules terbuka per room, WebAuthn tanpa verifikasi, kunci API di client/GSheet terbuka |
| 7 | Financial / Domain Logic | **46 / 100** | `POOR` | Bug edit transfer `pindah`, `calcNetWorth` abadinya `S.aset = 0`, rekon Rp 0 gagal, dead settings |
| 8 | PWA & Offline Capability | **60 / 100** | `NEEDS IMPROVEMENT` | Manifest & ikon lengkap (180/192/512), namun library CDN gagal pada first-use offline |
| 9 | Performance | **44 / 100** | `POOR` | Payload HTML `982 KB` tak terkompresi, 3 `MutationObserver` global, O(N) scan berulang |
| 10 | Testing & Reliability | **32 / 100** | `POOR` | 0 automated test di repo; browser E2E/live Firebase tidak dijalankan (`NOT TESTED`) |
| 11 | Production Readiness | **30 / 100** | `POOR` | Tidak ada lockfile, tidak ada security headers di wrapper, versi dokumen/kode tidak sinkron |
| — | **Rata-Rata Keseluruhan** | **45.0 / 100** | **`POOR`** | **Tidak Direkomendasikan Go-Live sebelum Phase A & Phase B selesai** |

> **Aspek `NOT ASSESSED` / `NOT TESTED`:** Profiling Lighthouse/Core Web Vitals di browser headless, uji layout visual multi-viewport nyata, serta uji penetrasi/transaksi live terhadap proyek Firebase & Google Sheets eksternal tidak dijalankan karena pembatasan environment audit statis dan larangan mutasi production.

---

## 3. Distribusi Temuan Berdasarkan Severitas

| Severitas | Jumlah | Daftar ID Temuan |
|---|---:|---|
| **P0 — Critical Blocker** | **5** | `SEC-01`, `SEC-02`, `SEC-03`, `SEC-04`, `OPS-01` |
| **P1 — High** | **11** | `FIN-01`, `FIN-02`, `FIN-03`, `FIN-04`, `FIN-05`, `FIN-06`, `SEC-05`, `DB-01`, `DB-02`, `FE-01`, `PWA-01` |
| **P2 — Medium** | **6** | `BE-01`, `FE-02`, `FE-03`, `FE-04`, `PERF-01`, `DB-03` |
| **P3 — Low** | **1** | `OPS-02` |
| **Total Terverifikasi** | **23** | **Seluruh temuan didukung bukti file, baris kode, atau hasil eksekusi CLI** |

---

## 4. Prioritas Perbaikan Segera (Top Action Items)

1. **Segera (`Phase A` — Security Containment):** Cabut/rotasi API key & VAPID key di repo asli; perketat `firestore.rules` dengan RBAC (`owner` vs `member`), validasi skema, dan pembatasan invite; wajibkan token rahasia pada Google Apps Script `doPost()`; hapus ROM/link CDN EmulatorJS di `/games/`.
2. **Prioritas Tinggi (`Phase B` — Financial Integrity):** Perbaiki `saveTx()` untuk konversi tipe `pindah` <-> non-`pindah`; selaraskan `calcNetWorth()` agar menghitung `qty * harga_unit`; izinkan rekonsiliasi saldo Rp 0; normalisasi tipe ID string/number agar `===` dan `+val` tidak menghasilkan `NaN`.
3. **Prioritas Menengah (`Phase C–D`):** Implementasikan resolusi konflik LWW (`updatedAt`) pada sinkronisasi Firestore; sanitasi semua sink `innerHTML`/`onclick` termasuk tanda kutip tunggal `'` dan hilangkan `Function()` pada kalkulator; perbaiki parser `voice-tx.js` dan caching `sw.js`.
4. **Modernisasi Bertahap (`Phase E–F`):** Pecah `/index.html` menjadi modul ES/Vite, tambahkan test suite otomatis & `package-lock.json`, serta aktifkan HTTP security headers + kompresi di server produksi.
