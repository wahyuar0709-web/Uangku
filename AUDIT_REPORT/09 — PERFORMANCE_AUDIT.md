# 09 — PERFORMANCE AUDIT
**Lingkup:** Ukuran Bundle, Rendering DOM, Event/Observer Overhead, Kompleksitas Algoritma Klien, & Transport HTTP

---

## 1. Profil Payload & Kompleksitas Kode (Terukur Statis & CLI HTTP)

- **Payload Dokumen Utama (`/index.html`):**
  - Ukuran file: **982.010 bytes (~959 KiB)** (`962.677` karakter, `15.918` baris).
  - Rincian inline: **`179.840` bytes CSS** + **`734.793` bytes JavaScript** across **20 blok `<script>`**.
  - `curl -sI http://localhost:3000/` mengonfirmasi `Content-Length: 982010` tanpa `Content-Encoding: gzip` atau `br` serta `Cache-Control: public, max-age=0`.
- **External Network Roundtrips saat Boot:** Memuat synchronous/blocking styles dari Google Fonts, Chart.js + plugin annotation, serta 4 modul Firebase SDK (`app`, `auth`, `firestore`, `messaging`) dari CDN sebelum fungsionalitas cloud siap.

---

## 2. Bottleneck Performa Terverifikasi (`PERF-01` — `P2` / `BUG`)

### A. Tiga `MutationObserver` Global Bersamaan di `document.body`
- **Lokasi:** `/index.html:15677, 15773, 15846`.
- **Dampak Teknis:** Karena arsitektur UI aplikasi merender ulang halaman melalui string `innerHTML` berskala besar, setiap pembaruan DOM memicu ketiga `MutationObserver` secara berantai:
  1. Salah satu observer menjalankan `_fitBal()` yang membaca `getComputedStyle()` dan `scrollWidth` dalam loop setelah mutasi DOM—memicu **forced synchronous layout (layout thrashing)**.
  2. Observer lain melakukan full-DOM scan (`querySelectorAll('[onclick], button, label')`) setelah setiap penyisipan node HTML baru.
  3. Di perangkat mobile kelas menengah/bawah (target utama aplikasi WebView/PWA), beban main-thread meningkat signifikan setiap kali tab berpindah atau transaksi disimpan.

### B. Pemindaian Linear Berulang `txMonth()` pada Siklus Render
- **Lokasi:** Alur `showHome()`, `renderLap()`, `calcHealthScore()`, `renderChartWaterfall()`.
- **Dampak Teknis:** Dalam satu siklus render dashboard dan laporan, fungsi filter bulan (`txMonth()`) melakukan pemindaian array penuh `S.txs` berulang kali (**>20 kali scan per siklus render**). Pada pengguna dengan riwayat 3–5 tahun (`5.000–15.000+` transaksi), kompleksitas agregasi berubah menjadi degradasi progresif UI lag saat mengetik filter atau membuka halaman ringkasan.

### C. Churn DOM & Chart pada `renderLap()` + Penggunaan `innerHTML` Masif
- Setiap perubahan filter atau tab menghancurkan dan membangun ulang instance Chart.js dan ribuan node string `innerHTML`, diselingi `setTimeout` berjenjang tanpa pembatalan timer sebelumnya jika pengguna cepat berpindah tab.

### D. Ketiadaan Kompresi HTTP & Pemecahan Chunk (`server.js` / `index.html`)
- `index.html` seberat `982 KB` dikirim mentah tanpa kompresi gzip/brotli (`FE-04`), memperlambat *First Contentful Paint (FCP)* dan *Time to Interactive (TTI)* pada jaringan seluler 3G/4G.

---

## 3. Aspek Runtime Yang Belum Diuji (`NOT TESTED`)
- Pengukuran nyata **Lighthouse Performance Score**, **LCP / INP / CLS / TBT**, memory heap leak pada sesi panjang, dan profiling FPS scrolling daftar transaksi ratusan baris di browser headless tidak dieksekusi dalam audit statis ini (`NOT ASSESSED`).

---

## 4. Penilaian Kategori Performance
- **Performance:** **44 / 100 (`POOR`)** — Beban parse monolit ~1 MB, 3 observer global yang memicu layout thrashing, dan scan linear `S.txs` >20x per render memerlukan optimasi struktural.
