# 02 — REPOSITORY & ARCHITECTURE AUDIT
**Lingkup:** Struktur Repository, Build/Runtime Setup, Arsitektur Sistem, Dependency, & Technical Debt

---

## 1. Inventarisasi File Repository (Asli vs Wrapper Migrasi)

Penting untuk memisahkan **file asli repository GitHub (`wahyuar0709-web/Uangku`)** dari **wrapper runtime lokal** yang ditambahkan saat proses import agar aplikasi berjalan di port 3000 AI Studio.

### A. File Asli Repository GitHub
| Path | Ukuran / Baris | Peran Aktual | Status |
|---|---:|---|---|
| `/index.html` | 982.010 B / 15.918 baris | Aplikasi utama SPA monolitik (HTML + CSS + JS) | Aktif |
| `/sw.js` | 3.277 B / 83 baris | Service Worker PWA (cache statis + FCM background handler) | Aktif |
| `/manifest.json` | 1.430 B / 63 baris | Konfigurasi Web App Manifest PWA | Aktif |
| `/voice-tx.js` | 18.464 B / 330 baris | Parser input suara Bahasa Indonesia & controller modal suara | Aktif |
| `/push-client.js` | 4.500 B / 92 baris | Klien registrasi token FCM & sinkronisasi perangkat | Aktif |
| `/firebase-config.js` | 442 B / 16 baris | Konfigurasi Firebase & Worker Push *(disanitasi pada wrapper)* | Aktif |
| `/firestore.rules` | 2.006 B / 49 baris | Security Rules Cloud Firestore multi-tenant room | Aktif |
| `/firebase.json` | 48 B / 2 baris | Referensi konfigurasi `firestore.rules` | Aktif |
| `/README.md` | 2.526 B / 45 baris | Dokumentasi proyek (tertinggal di v85, merujuk file hilang `PUSH-SETUP.md`) | Outdated |
| `/games/games.json` | 267 B / 11 baris | Katalog game internal | **Dead / Tidak Tertaut** |
| `/games/operasi-garuda.html` | 4.191 B / 158 baris | Halaman EmulatorJS pemuat ROM eksternal | **Dead / Bermasalah (`OPS-01`)** |
| `/icons/*.png` (5 file) | 20 KB–81 KB | Ikon PWA (`180x180`, `192x192`, `512x512`, maskable) | Aktif & Valid |
| `/.nojekyll` | 0 B | Flag GitHub Pages | Aktif (Hosting Statis) |

### B. File Wrapper Runtime Lokal (Ditambahkan Saat Import Migrasi)
| Path | Ukuran / Baris | Peran |
|---|---:|---|
| `/server.js` | 1.584 B / 57 baris | Server Express ESM port 3000, menyajikan `/firebase-config.js` dari `process.env` dan memblokir `/server.js` |
| `/package.json` | 375 B / 16 baris | Manifes Node (`express ^4.21.2`, script `start`/`dev`/`build`) |
| `/.env.example` | 148 B / 9 baris | Template variabel lingkungan Firebase, VAPID, dan Push API URL |

---

## 2. Teknologi yang Benar-Benar Digunakan

- **Frontend:** Vanilla HTML5, CSS3 custom variables (3 layer tema), Vanilla JavaScript ES5/ES6+ inline di `/index.html` + 2 modul skrip eksternal lokal (`/voice-tx.js`, `/push-client.js`). Tidak menggunakan React, Vue, Tailwind, atau TypeScript.
- **Library Eksternal (Runtime CDN):**
  - `Chart.js` (`4.4.1`) & `chartjs-plugin-annotation` (`3.0.1`)
  - `Firebase JS SDK` (`9.23.0` compat: `app`, `auth`, `firestore`, `messaging`)
  - Lazy-loaded via `_loadLib()` (`index.html:121-137`): `xlsx` (`0.18.5`) dan `jspdf` (`2.5.1`)
  - `Google Fonts` (`Nunito`, `Quicksand`)
- **Backend & Penyimpanan:**
  - **Lokal (Primary):** `window.localStorage` (`ukp_*` dan `ukp_foto_*`).
  - **Cloud Sync:** Firebase Authentication (Anonymous / Email-Password / Google) + Cloud Firestore (`rooms/{rid}/*`, `invites/{code}`).
  - **Backup Eksternal (Opsional):** Google Apps Script Web App (`doPost`) menuju Google Spreadsheet pengguna.
  - **AI Feature (Opsional):** Pemanggilan langsung REST API Google Gemini (`generativelanguage.googleapis.com`) dari browser menggunakan API key pengguna.
  - **Push Notification (Opsional):** Firebase Cloud Messaging + Cloudflare Worker endpoint (`apiUrl`).
  - **Native Wrapper Support:** Stub `window.NativeBridge` untuk integrasi Android WebView (`base.apk` disebut di `README.md`).

---

## 3. Diagram Arsitektur Aktual

```
+-----------------------------------------------------------------------+
|                       BROWSER / ANDROID WEBVIEW                       |
|                                                                       |
|  [UI Layer: index.html DOM + CSS Themes + 3 Global MutationObservers] |
|          |                     |                        |             |
|          v                     v                        v             |
|  [App Logic & State: window.S + Global Helpers]   [voice-tx.js]       |
|   - Transaksi / Akun / Budget / Goal / Hutang     (Web Speech API)    |
|   - Kalkulator (calcEval), Laporan, Health Score                      |
|          |                                                            |
|          +-------------------+-------------------+                    |
|          |                   |                   |                    |
|          v                   v                   v                    |
|   [localStorage]     [sw.js Cache]     [push-client.js]               |
|   (ukp_*, foto_*)    (Static Core)     (FCM Token Mgmt)               |
+----------|-------------------|-------------------|--------------------+
           |                   |                   |
           v                   v                   v
  +----------------+   +---------------+   +--------------------+
  | Cloud Firestore|   | CDN Eksternal |   | Cloudflare Worker  |
  | & Firebase Auth|   | (Chart,xlsx,  |   | (Push Relay API)   |
  | rooms/{rid}/*  |   |  jspdf,FB SDK)|   +--------------------+
  +----------------+   +---------------+
           |
           +-----> [Google Apps Script Web App -> Google Sheets]
           +-----> [Gemini REST API (Client-Side Direct Fetch)]
```

**Aliran Data Utama:**
`User Input` -> `DOM Event / Inline onclick` -> `Fungsi Global di index.html` -> `Mutasi in-memory S.*` -> `saveState() -> localStorage` + `schedulePush() -> Firestore WriteBatch` -> `Render Ulang DOM (innerHTML) + Trigger 3 MutationObserver`.

---

## 4. Temuan Arsitektur & Technical Debt

### `OPS-01` (`P0` / `BUG`) — Modul `/games/` Dead Code, Salah Klaim Lisensi/Offline, & Pemuat ROM Berhak Cipta
- **Lokasi:** `/games/games.json:1-11`, `/games/operasi-garuda.html:6-14, 124-139`, `/README.md:35-44`, `/index.html` (0 referensi).
- **Bukti:**
  - Pencarian simbol `games`, `games.json`, dan `openGame` di seluruh `index.html` menghasilkan **0 kecocokan**. Fitur ini tidak tertaut dari UI mana pun.
  - `games/games.json` mendeklarasikan `"lisensi": "Orisinal (kode buatan sendiri)"` dan `"catatan": "...Bisa offline."`, sedangkan `games/operasi-garuda.html` secara nyata mengeksekusi EmulatorJS dari `cdn.jsdelivr.net/gh/EmulatorJS/EmulatorJS@latest` dan mengunduh file ROM **`mslugx.zip.part1/.part2` (Metal Slug X)** dan **`neogeo.zip` (BIOS)** dari `cdn.jsdelivr.net/gh/Ray52511/Emujsgames/...` dan `bubblfan/emu`.
  - Hal ini bertentangan langsung dengan pernyataan kebijakan di `README.md:35-44` yang melarang ROM berhak cipta dan ketergantungan CDN.

### `OPS-02` (`P3` / `BUG`) — Ketidaksinkronan Versi, Duplikasi Fungsi, & Artefak Legacy
- **Lokasi:** `/index.html:65, 3073, 3489, 3494, 6942, 8292, 11457, 11531, 15661`, `/sw.js:2`, `/README.md`.
- **Bukti:**
  - Penanda versi tersebar tidak konsisten: `v95` (`index.html:65, 3494`, `sw.js:2`), `v85` + `base.apk (v84)` (`README.md`), toast changelog `v84` (`index.html:15661`), Apps Script `v73` (`11531`), pesan error `v72` (`11457`), serta komentar `"Firebase Realtime Database"` pada kode Firestore (`3489`).
  - **Duplikasi fungsi top-level terverifikasi Node `vm.Script`:** `mkGrad` dideklarasikan dua kali di `index.html:6942` dan `index.html:8292` (deklarasi kedua menimpa yang pertama di global scope).
  - `README.md` merujuk dokumen `PUSH-SETUP.md` yang tidak ada di repository.
  - Handler `#errorScreen` (`index.html:3073`) memanggil `alert`/`prompt` yang bermasalah pada runtime iframe/PWA modern.

---

## 5. Penilaian Kategori
- **Architecture & Code Quality:** **42 / 100 (`POOR`)** — Fungsionalitas lengkap tetapi terkunci dalam arsitektur monolit non-modular tanpa build pipeline, dependency locking, atau isolasi modul.
