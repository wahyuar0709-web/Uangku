# 08 — PWA & OFFLINE CAPABILITY AUDIT
**Lingkup:** Web App Manifest (`/manifest.json`), Ikon Aplikasi (`/icons/*`), Service Worker (`/sw.js`), Strategi Caching, & Ketahanan Offline Pertama Kali

---

## 1. Status Konfigurasi PWA & Aset Statis

- **Web App Manifest (`/manifest.json`, 63 baris):** Valid secara struktur, mendefinisikan `name`, `short_name`, `start_url`, `display: "standalone"`, `theme_color: "#3158D4"`, `background_color`, serta `icons` yang merujuk ke 5 berkas di `/icons/`.
- **Verifikasi Aset Ikon (CLI `file` check):** Seluruh 5 berkas PNG hadir di disk dan sesuai dimensi manifest:
  - `/icons/apple-touch-icon.png`: `180x180`
  - `/icons/icon-192.png` & `/icons/maskable-192.png`: `192x192`
  - `/icons/icon-512.png` & `/icons/maskable-512.png`: `512x512`
- **Service Worker (`/sw.js`, 83 baris):** Terdaftar melalui `index.html`, HTTP check `curl -sI /sw.js` mengembalikan `200 OK` (`application/javascript; charset=UTF-8`, `3.277 B`). Mendukung siklus `install` (`CORE` precache), `activate` (pembersihan cache lama), `fetch` (network-first/cache-fallback), dan listener push FCM background.

---

## 2. Temuan PWA & Offline Capability

### `PWA-01` (`P1` / `BUG`) — Dependensi Runtime CDN Tidak Ter-Precache & Fitur Kritis Gagal Saat Offline Pertama
- **Lokasi:** `/sw.js:4, 31-63`, `/index.html:93-137`.
- **Bukti:**
  1. Array `CORE` pada `sw.js` hanya melakukan precache aset lokal (`./`, `./index.html`, `./manifest.json`, `./voice-tx.js`, `./push-client.js`, ikon). Seluruh library eksternal yang dimuat dari CDN **tidak masuk daftar precache** dan tidak terjamin ada di cache pada kunjungan pertama sebelum offline:
     - `Chart.js` (`4.4.1`) & `chartjs-plugin-annotation` (`3.0.1`) -> grafik Dashboard/Laporan gagal dirender saat offline.
     - `Firebase SDK` (`9.23.0` compat) -> gagal dimuat dari CDN jika belum pernah ter-cache.
     - `xlsx` (`0.18.5`) & `jspdf` (`2.5.1`) dimuat secara malas (*lazy-loaded*) lewat `_loadLib()` (`index.html:121-137`) hanya saat pengguna menekan Ekspor Excel/PDF -> **pasti gagal** ketika diekspor offline kecuali pernah diekspor saat online dan ter-cache dinamis.
     - `Google Fonts` (`Nunito`, `Quicksand`) jatuh ke fallback font sistem saat offline pertama.
  2. Direktori `/games/*` juga tidak masuk daftar `CORE` precache.

### `OPS-01` (Terkait Offline pada `/games/operasi-garuda.html`)
- File `games/games.json` menuliskan klaim `"Bisa offline."`, namun `games/operasi-garuda.html` secara nyata mengeksekusi script loader EmulatorJS dan partisi ROM (`mslugx.zip.part1/.part2`, `neogeo.zip`) langsung dari `cdn.jsdelivr.net`, sehingga mustahil dijalankan offline tanpa koneksi CDN.

### Penanganan Push Offline & Sinkronisasi Antrean
- **Background Sync:** Aplikasi tidak mengimplementasikan Background Sync API (`sync` event pada `sw.js`) untuk mendorong antrean mutasi Firestore saat perangkat kembali online ketika tab sudah ditutup; sinkronisasi mengandalkan pembukaan ulang aplikasi oleh pengguna.
- **Konfigurasi Push Wrapper:** Pada deployment wrapper `/firebase-config.js`, seluruh field kosong bila `.env` tidak disetel, sehingga Push Messaging (`/push-client.js`) berada dalam status nonaktif hingga environment dikonfigurasi.

---

## 3. Penilaian Kategori PWA & Offline Capability
- **PWA & Offline Capability:** **60 / 100 (`NEEDS IMPROVEMENT`)** — Fondasi manifest, ikon maskable, dan `sw.js` sudah berjalan baik untuk shell aplikasi, namun ketergantungan pada CDN tanpa self-hosting library merusak jaminan *offline-first* pada fitur grafik, ekspor Excel/PDF, dan font.
*(Uji offline interaktif Lighthouse PWA pada browser headless berstatus `NOT TESTED`).*
