# 10 — QA & TESTING REPORT
**Lingkup:** Inventarisasi Test Suite Repository, Verifikasi Sintaks & Eksekusi CLI Read-Only, Unit Test `voice-tx.js`, & Cakupan Pengujian yang Belum Dijalankan

---

## 1. Kondisi Test Automation di Repository Asli
- **Automated Unit / Integration / E2E Tests:** **0 file test** di repository asli (`wahyuar0709-web/Uangku`). Tidak ditemukan Jest, Vitest, Mocha, Playwright, Cypress, maupun skrip CI/CD (`.github/workflows`).
- **Linter / Typechecker:** Tidak ada `tsconfig.json`, `.eslintrc`, maupun `prettier`.

---

## 2. Pengujian Nyata yang Dieksekusi Selama Audit (Read-Only CLI)

### A. Validasi Sintaks JavaScript & Deteksi Duplikasi (`Node vm.Script`)
| Target | Hasil | Detail Teknis |
|---|---|---|
| `/index.html` (13 blok `<script>` inline non-kosong) | **PASS (0 syntax error)** | Seluruh blok berhasil dikompilasi oleh V8. **1 duplikasi fungsi terdeteksi:** `mkGrad` dideklarasikan dua kali di baris `6942` dan `8292`. |
| `/voice-tx.js` | **PASS** | Valid ES syntax (`330` baris). |
| `/push-client.js` | **PASS** | Valid ES syntax (`92` baris). |
| `/sw.js` | **PASS** | Valid ES syntax (`83` baris). |
| `/firebase-config.js` | **PASS** | Valid syntax (`16` baris). |
| `/server.js` | **Valid ESM** | Memakai sintaks `import` (`"type": "module"` di `package.json`), lulus pengecekan ESM (`node --check`) dan berjalan aktif di port 3000. |

### B. HTTP Endpoint & Header Verification (`curl -sI http://localhost:3000/...`)
| Endpoint | Status HTTP | Content-Length | Header & Catatan Observasi |
|---|---:|---:|---|
| `/` | `200 OK` | `982.010 B` | `X-Powered-By: Express`, `Cache-Control: public, max-age=0`; **tanpa** CSP, `X-Frame-Options`, `X-Content-Type-Options`, HSTS, atau gzip. |
| `/sw.js` | `200 OK` | `3.277 B` | `Content-Type: application/javascript; charset=UTF-8`. |
| `/firebase-config.js` | `200 OK` | `185 B` | `Cache-Control: no-store`, disuntikkan kosong dari env wrapper. |
| `/server.js` | `404 Not Found` | — | Diblokir eksplisit oleh middleware `server.js` (perilaku aman). |
| `/games/operasi-garuda.html` | `200 OK` | `4.191 B` | Dapat diakses via URL langsung walau tidak tertaut di UI (`OPS-01`). |

### C. In-Memory Unit Testing `ukpVoiceParse()` (`voice-tx.js` — 15 Test Case)
Pengujian dieksekusi langsung di Node.js terhadap parser suara Bahasa Indonesia:

| ID | Input Kalimat Uji | Output Aktual (`jumlah`, `tipe`, `desk`, `tgl`) | Status |
|---|---|---|---|
| `TC-V01` | `"makan siang 25rb"` | `25000`, `"keluar"`, `"Makan siang"`, `null` | **PASS** |
| `TC-V02` | `"beli bensin 1,5jt kemarin"` | `1500000`, `"keluar"`, `"Beli bensin"`, `"2026-12-04"` | **PASS** *(catatan TZ UTC)* |
| `TC-V03` | `"terima gaji 5m"` | `0`, `"masuk"`, `"Terima gaji 5 m"`, `null` | **FAIL (`BE-01`)** |
| `TC-V04` | `"gaji bulan ini 5 juta"` | `5000000`, `"masuk"`, `"Gaji bulan"`, `null` | **PASS** |
| `TC-V05` | `"kopi 18.500 tadi"` | `18500`, `"keluar"`, `"Kopi"`, `null` | **PASS** |
| `TC-V06` | `"parkir lusa 5rb"` | `5000`, `"keluar"`, `"Parkir"`, `null` | **FAIL (`BE-01`)** |
| `TC-V07` | `"bayar listrik 250ribu"` | `250000`, `"keluar"`, `"Bayar listrik"`, `null` | **PASS** |
| `TC-V08` | `"makan 0 rupiah"` | `0`, `"keluar"`, `"Makan 0"`, `null` | **PASS** |
| `TC-V09` | `"makan -50rb"` | **`1000`**, `"keluar"`, `"Makan -50"`, `null` | **FAIL — CRITICAL PARSE BUG (`BE-01`)** |
| `TC-V10` | `"beli makan 20rb dan minum 10rb"` | `20000`, `"keluar"`, `"Beli makan dan minum 10 rb"`, `null` | **FAIL (`BE-01`)** |
| `TC-V11` | `"hanya teks tanpa angka"` | `0`, `"keluar"`, `"Hanya teks tanpa angka"`, `null` | **PASS** |
| `TC-V12` | `""` | `0`, `"keluar"`, `""`, `null` | **PASS** |
| `TC-V13` | `"25rb 50rb"` | **`75000`**, `"keluar"`, `""`, `null` | **FAIL — AMBIGUOUS MERGE (`BE-01`)** |
| `TC-V14` | `"jajan 500"` | `500`, `"keluar"`, `"Jajan"`, `null` | **PASS** |
| `TC-V15` | `"transfer tabungan 2,25 jt"` | `2250000`, `"keluar"`, `"Transfer tabungan"`, `null` | **PASS** |

**Ringkasan Unit Test `voice-tx.js`:** **10 PASS / 5 FAIL** (Tingkat keberhasilan `66.7%`).

### D. Dependency & Manifest Asset Checks
- **PNG Icons (`file icons/*.png`):** **PASS** (5/5 valid dengan dimensi persis `180x180`, `192x192`, `512x512`).
- **`npm audit --json`:** **FAIL / BLOCKED (`ENOLOCK`)** — Tidak ada `package-lock.json` di workspace dan audit read-only melarang pembuatan lockfile baru.

---

## 3. Ruang Lingkup yang Berstatus `NOT TESTED`
- Simulasi klik UI end-to-end di browser (Playwright/Puppeteer) untuk seluruh modal dan layar multi-viewport.
- Pengujian live terhadap Firestore rules emulator/production, Firebase Auth, Push Worker, Gemini API, dan Google Apps Script Web App.
- Pengujian stress memori `localStorage` > 5 MB di browser nyata.

---

## 4. Penilaian Kategori Testing & Reliability
- **Testing & Reliability:** **32 / 100 (`POOR`)** — Nol test suite bawaan repository, tingkat kegagalan parser suara 33.3% pada uji unit, serta beberapa bug integritas logika yang lolos ke kode master.
