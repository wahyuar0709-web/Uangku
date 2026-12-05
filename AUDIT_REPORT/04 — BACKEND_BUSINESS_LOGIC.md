# 04 — BACKEND & BUSINESS LOGIC AUDIT
**Lingkup:** Arsitektur Backend/Serverless, Logika Aplikasi Klien, Voice Parser (`voice-tx.js`), Google Apps Script, Push Relay, & Integrasi AI

---

## 1. Peta Komponen Backend & Business Logic

UangKu Pro bersifat **serverless / local-first**, di mana hampir seluruh business logic berjalan di sisi klien (`/index.html` & `/voice-tx.js`), dengan 4 integrasi eksternal plus 1 wrapper server lokal:
1. **Wrapper Express (`/server.js`):** Hanya menyajikan file statis dan merender `/firebase-config.js` secara dinamis dengan header `Cache-Control: no-store`.
2. **Firebase Auth & Cloud Firestore:** Sinkronisasi state ruangan keluarga via SDK v9.23.0 compat.
3. **Google Apps Script Web App (`index.html:11530-11751`):** Endpoint `doPost(e)` bertindak sebagai backend backup/restore ke Google Sheets milik pengguna.
4. **Push Client + Cloudflare Worker (`/push-client.js`):** Mengirim token FCM dan jadwal notifikasi ke endpoint Worker eksternal (`apiUrl`).
5. **Gemini API Direct Fetch (`index.html:4244-4296, 12403-12449`):** Memanggil endpoint Gemini secara langsung dari browser untuk fitur analisis/konsultasi AI.

---

## 2. Temuan Business Logic Terverifikasi

### `BE-01` (`P2` / `BUG`) — Cacat Parser Input Suara Indonesia (`voice-tx.js`)
Pengujian unit terisolasi dijalankan menggunakan Node.js langsung terhadap fungsi `ukpVoiceParse()` (`voice-tx.js:1-190`) dengan **15 test case** (hasil lengkap di `10 — QA_TESTING_REPORT.md`):

| Case ID | Input Uji | Hasil Aktual | Diagnosis Teknis |
|---|---|---|---|
| `TC-V03` | `"terima gaji 5m"` | `{jumlah: 0, desk: "Terima gaji 5 m"}` | `SCALE` di `voice-tx.js` tidak mengenali singkatan `"m"` (`miliar`/`million`). |
| `TC-V06` | `"parkir lusa 5rb"` | `{jumlah: 5000, tgl: null}` | Kata `"lusa"` terhapus lebih dulu oleh daftar `FILLER` (`voice-tx.js:12`); hanya frasa `"kemarin lusa"` (`line 152`) yang diproses. |
| `TC-V09` | `"makan -50rb"` | **`{jumlah: 1000, desk: "Makan -50"}`** | **Bug:** Tanda minus membuat `"-50"` gagal lolos `isDigit`, sehingga token `"rb"` diproses sendirian sebagai run baru oleh `calc(["rb"])` -> `(cur || 1) * 1000 = 1000` (`line 39`)! Nominal salah total dan tanda negatif hilang. |
| `TC-V10` | `"beli makan 20rb dan minum 10rb"` | `{jumlah: 20000, desk: "Beli makan dan minum 10 rb"}` | Parser hanya mengambil satu run angka terbesar dan membiarkan sisa nominal `"10 rb"` tertinggal di deskripsi. |
| `TC-V13` | `"25rb 50rb"` | **`{jumlah: 75000, desk: ""}`** | Dua angka terpisah yang bersebelahan digabung menjadi satu run dan dijumlahkan otomatis (`25000 + 50000`), berisiko salah tafsir jika salah satunya adalah kuantitas atau nomor. |

Selain itu, `voice-tx.js` menempelkan tanggal `"kemarin"` dengan `Date` lokal sistem—harus konsisten dengan `toLocalISODate()`.

### Evaluasi Dinamis & Error Handling (`index.html`)
- **Kalkulator In-App (`calcEval`, `index.html:12702`):** Mengevaluasi string ekspresi memakai `Function('"use strict";return (' + e + ')')()` **tanpa validasi regex karakter matematika** (`^[0-9+\-*/().\s]+$`). Meskipun sumber berasal dari tombol kalkulator, input hasil paste atau modifikasi DOM langsung dapat mengeksekusi JavaScript arbitrer.
- **Google Apps Script `doPost` (`index.html:11530-11751`):**
  - Tidak ada autentikasi permintaan (`SEC-04`).
  - Fallback pada baris `11564` menulis `body.txNew` jika `snapshotJson` tidak ada, menciptakan struktur cadangan parsial yang tidak konsisten.
  - Fungsi `trimSheet(logSheet, 60)` (`11582, 11738-11741`) hanya memangkas baris pada tab log, tetapi tidak membersihkan baris chunk lama pada tab `Restore Chunks` (`DB-02`).
- **Gemini AI Integration (`index.html:4285, 12449`):** Memanggil Gemini langsung dari klien mengekspos API key pengguna di query string URL (`?key=...`), yang terekam di browser history, network log, maupun ekstensi browser (`SEC-05`).
- **Push Notification Client (`/push-client.js`):**
  - Bergantung pada `window.FIREBASE_CONFIG.apiUrl` yang kosong pada environment wrapper tanpa `.env`.
  - Tidak ada mekanisme retry eksponensial atau antrean ulang jika Worker eksternal mengembalikan status non-2xx saat sinkronisasi token.

---

## 3. Penilaian Kategori Backend & Business Logic
- **Backend & Business Logic:** **45 / 100 (`POOR`)** — Ketidakadaan backend tepercaya membuat validasi bisnis, keamanan endpoint GAS, orkestrasi sinkronisasi, dan evaluasi ekspresi rentan gagal maupun disalahgunakan.
