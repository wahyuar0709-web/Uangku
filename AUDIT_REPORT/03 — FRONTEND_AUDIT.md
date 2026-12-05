# 03 — FRONTEND AUDIT
**Lingkup:** UI/UX, Design System, Interaksi & Event Handling, Frontend Logic, Responsiveness, & Accessibility (`index.html`, `voice-tx.js`)

---

## 1. Evaluasi Design System & Konsistensi UI

- **CSS & Theming (`index.html` ~179.8 KB CSS):** Mendukung mode terang, mode gelap (`.dk` + pre-boot `.dk-pre`), dan beberapa tema warna (termasuk `.th-neondark`). Namun terdapat **3 lapisan variabel `:root`/`.dk` yang saling tumpang tindih**, menyulitkan pemeliharaan konsistensi warna.
- **Komponen & Layout:** Pola UI menggunakan bottom navigation bar mobile, sheet modal `.overlay`, dan kartu ringkasan. Karena seluruh DOM dirender ulang memakai string HTML (`innerHTML`), perubahan state kecil sering memicu re-mount penuh elemen dan hilangnya posisi fokus/scroll.
- **Responsiveness (Analisis Statis — Visual Multi-Viewport Runtime: `NOT TESTED`):** Viewport meta telah diatur (`width=device-width,initial-scale=1,viewport-fit=cover`) dan `#ovTx .btn-row` menggunakan `position:sticky; bottom:0`. Namun elemen inline tabel/chip tanpa wrapping di layar sempit (<360px) berisiko terpotong bila tidak diuji di perangkat fisik.

---

## 2. Daftar Temuan Frontend (Berdasarkan Kode Aktual)

### `FE-01` (`P1` / `BUG`) — Navigasi Salah Sasaran, Selector Rusak, & Bug Interaksi Quick Add
1. **Shortcut `goal` Mengarah ke Tab Salah (`index.html:6252`):** Di objek `AC_ALL`, entri `'goal'` memanggil `goTab('lap')` (Laporan), padahal halaman Target/Goals berada pada tab `'tab'` (`pTab`).
2. **Shortcut `voice` Tanpa Ikon (`index.html:6258` vs `6233`):** Item `'voice'` terdaftar di `AC_ALL`, namun tidak memiliki definisi di `AC_ICONS`.
3. **Paksa Aktifkan Tab Laporan di Latar Belakang (`index.html:7837`):** Fungsi `renderLap()` memanggil `pLapEl.classList.add('active')` secara paksa tanpa mengecek apakah pengguna sedang berada di tab Laporan. Pemanggilan `renderLap()` dari alur sinkronisasi atau update data dapat menimpa tampilan tab aktif saat ini.
4. **`toggleDark()` Salah Query Selector Modal (`index.html:6029`):** Fungsi memeriksa `.sheet-overlay`, padahal seluruh sheet modal di aplikasi menggunakan class `.overlay`. Akibatnya panel Pengaturan tidak diperbarui secara sinkron saat toggle mode gelap ditekan.
5. **Quick Add Mengabaikan Kategori Pemasukan (`index.html:15028, 15053-15057`):** `openQuickAdd()` hanya mengisi `#qaKat` dengan kategori bertipe `pengeluaran`. Saat pengguna menekan tombol tipe `masuk` (`qaSetType('masuk')`), daftar opsi `#qaKat` tidak pernah dirender ulang (berbeda dengan `voiceFillFromText` di `voice-tx.js:241-248`). Pengguna tidak bisa memilih kategori pemasukan di Quick Add.
6. **HTML Entity Mentah pada Ikon Akun (`index.html:9543`):** `openAddAkun()` mengisi `window._akunIco = '&#x1F3E6;'` sebagai string literal entity, berisiko tersimpan sebagai teks mentah jika diserialisasi ke teks biasa/Firestore.
7. **Inline Style Ganda pada Filter Lanjutan (`index.html:3267`):** `#txAdvFilterBar` memiliki atribut `style="display:none;...;display:flex"`, sehingga deklarasi kedua (`display:flex`) menimpa `display:none` dan membuat bar filter tampil saat kondisi awal seharusnya tersembunyi.

### `FE-02` (`P2` / `BUG`) — Cacat Aksesibilitas (A11y), Kontras Warna, & Trap Fokus Modal
1. **Modal Heatmap Tanpa Dukungan Keyboard/ARIA (`index.html:7493`):** `#heatmapDayModal` dibuat di luar class `.overlay`, sehingga tidak tercakup mekanisme Escape-close, focus trap, maupun atribut `role="dialog"` / `aria-modal="true"`.
2. **Layar Awal Dikecualikan dari Focus Trap (`index.html:15729, 15806`):** `#loginScreen`, `#onboard`, dan `#splash` tidak masuk dalam manajemen focus trap modal utama.
3. **Nested Interactive Elements:** Pada daftar transaksi (`txRow`, `index.html:6802, 6834`), kartu budget, dan kartu akun, container `<div onclick="...">` membungkus tombol aksi atau `<img onclick="openLb(...)">` tanpa pemisahan peran semantik (`<button>`), melanggar standar HTML/ARIA dan menyulitkan screen reader.
4. **Kontras Warna Gagal WCAG (`index.html` tema `.th-neondark`):** Aturan `.th-neondark .fld label{color:#555555!important}` di atas latar gelap `#111111` menghasilkan rasio kontras sekitar `~2.6:1` (jauh di bawah standar minimal `4.5:1`).
5. **Penghapusan Indikator Fokus Keyboard:** `.fld input:focus-visible{outline:none!important}` (`index.html:2779`) menghilangkan cincin fokus tanpa menyediakan indikator alternatif yang kontras untuk navigasi keyboard.

### `FE-03` (`P2` / `BUG`) — Ketidakkonsistenan Parsing Tanggal & Drift Zona Waktu
- Meski baris awal `index.html:6` menambahkan `Date.prototype.toLocalISODate` untuk mencegah pergeseran `-1 hari` di WIB (UTC+7), sejumlah tempat masih memanggil **`new Date(t.tgl)` tanpa akhiran `'T00:00:00'`** (yang diinterpretasikan JS sebagai UTC midnight dan bergeser mundur 1 hari di zona waktu negatif atau saat perbandingan lokal).
- **Lokasi terverifikasi:** `index.html:4558, 6411, 6488, 8638, 8772, 8789, 8793, 13723, 14462, 14472`.

### `FE-04` (`P2` / `BUG`) — Kekurangan Header Keamanan & Kompresi pada HTTP Wrapper (`server.js`)
- Pengujian live `curl -sI http://localhost:3000/` menunjukkan Express merespons dengan `X-Powered-By: Express`, `Content-Length: 982010`, tanpa header `Content-Security-Policy`, `X-Frame-Options`, `X-Content-Type-Options`, `Referrer-Policy`, dan tanpa kompresi `gzip`/`brotli`. *(Catatan: `server.js` berasal dari wrapper migrasi).*

---

## 3. Penilaian Kategori Frontend
- **Frontend UI/UX & Responsiveness:** **62 / 100 (`NEEDS IMPROVEMENT`)**
- **Frontend Functionality & Interaction:** **58 / 100 (`NEEDS IMPROVEMENT`)**
- *Catatan:* Pengujian visual interaktif langsung pada browser/device nyata berstatus **`NOT TESTED`**.
