# 05 — DATABASE & DATA INTEGRITY AUDIT
**Lingkup:** Penyimpanan Lokal (`localStorage`), Cloud Firestore, Skema Data, Sinkronisasi Multi-Device, Backup/Restore, & 8 Pertanyaan Wajib Integritas Data

---

## 1. Arsitektur Penyimpanan & Skema Aktual

- **Lokal (`index.html:3556-3588`):** Seluruh state disimpan ke `localStorage` dengan prefix `ukp_` (`ukp_txs`, `ukp_akun`, `ukp_kat`, `ukp_budget`, `ukp_goals`, `ukp_hutang`, `ukp_tagihan`, `ukp_aset`, `ukp_cfg`, `ukp_cloudCfg`, `ukp_bhistory_*`, serta foto struk terpisah di `ukp_foto_<id>`).
- **Cloud Firestore (`firestore.rules` & `index.html:3680-3910`):**
  - `invites/{code}`: Dokumen pemetaan kode undangan 8 karakter -> `roomId`.
  - `rooms/{rid}`: Dokumen induk ruangan.
  - `rooms/{rid}/members/{uid}`: Daftar anggota ruangan.
  - `rooms/{rid}/{col}/{docId}`: Subkoleksi dokumen transaksi dan entitas master (termasuk `settings`, `devices`, `fotos`).

---

## 2. Temuan Database & Integritas Data

### `DB-01` (`P1` / `BUG`) — Race Condition Sinkronisasi Firestore & Ketiadaan LWW (`updatedAt`)
- **Lokasi:** `index.html:3729-3843, 4444`.
- **Bukti:**
  1. `migrateData()` (`index.html:4444`) secara eksplisit menambahkan field `updatedAt` dengan komentar *"untuk LWW conflict resolution"*. Namun fungsi penerima perubahan `_applyCol` dan pendorong perubahan `_doPush` (`3729-3843`) **tidak membandingkan `updatedAt`** per dokumen sebelum menimpa data lokal atau mendorong batch ke Firestore. Edit offline bersamaan pada dua perangkat menghasilkan overwrite buta (last-network-arrival wins).
  2. `cloudListen()` memakai timeout `12000ms` (`index.html:3837`) untuk menunggu snapshot awal seluruh koleksi. Jika koneksi lambat melewati 12 detik, `_doPush('listen-ready')` (`3842`) tetap dieksekusi meskipun `_snapMap[k]` belum lengkap—berpotensi menghapus atau menimpa dokumen server yang belum sempat diterima.
  3. Listener subkoleksi `fotos` (`index.html:3836`) dikecualikan dari daftar `firsts` gatekeeper awal.

### `DB-02` (`P1` / `BUG`) — Asimetri Backup/Restore & Pertumbuhan Tak Terbatas Google Sheets
- **Lokasi:** `index.html:11457-11582, 11738-11825`.
- **Bukti:**
  1. `restoreFromGSheetSnapshot()` (`11514-11518`) tidak memulihkan field `aksiCepatAktif` dan menimpa `emergencyKey` secara berbeda dibanding saudara fungsinya `restoreFromSpreadsheet()` (`11816, 11825`).
  2. Foto struk (`ukp_foto_*`), riwayat budget (`ukp_bhistory_*`), dan histori chat AI (`aiHistori`) tidak terjamin tercakup penuh di ekspor JSON standar maupun backup spreadsheet.
  3. Template Apps Script `trimSheet(logSheet, 60)` (`11582, 11738-11741`) memangkas baris log utama tetapi **tidak pernah menghapus chunk lama di sheet `Restore Chunks`**, menyebabkan penumpukan baris permanen hingga batas 10 juta sel Google Sheets.

### `FIN-04` (`P1` / `BUG`) — Ketidakcocokan Tipe ID (`String 'i...'` vs `Number`)
- **Lokasi:** `index.html:3691, 4413, 6093, 6796, 6816, 6823-6824, 6860, 8640, 8723, 8738, 8748, 8769, 8973-8974, 9022, 9030, 9124, 9446, 14255, 14267, 14327, 15061-15062`.
- **Bukti:** `luid()` (`4413`) menghasilkan ID numerik (`Date.now()*1000 + ...`), sedangkan `_ensureIds()` (`3691`) membuat ID string berawalan `'i...'`. Di sisi UI, banyak pemanggilan memaksa konversi angka menggunakan operator unary `+` (mis. `+document.getElementById('fKat').value`, `+goalSel.value`, `+qaKat.value`) lalu membandingkan dengan `===` atau `!==`. Jika suatu dokumen berasal dari `_ensureIds()` berformat `'i...'`, `+val` berubah menjadi **`NaN`**, sehingga relasi kategori/akun/goal putus dan penghapusan gagal mencocokkan ID.

### `DB-03` (`P2` / `POTENTIAL RISK`) — Risiko Batas Kuota `localStorage` (~5 MB) & Divergence State Memori
- Jika `localStorage.setItem` melempar `QuotaExceededError` (akibat akumulasi transaksi tahunan + metadata foto/backup), blok `catch` hanya menampilkan notifikasi toast tanpa rollback atau penguncian mutasi di memori `window.S`. Pengguna merasa data sudah tersimpan, padahal setelah refresh seluruh transaksi setelah titik kegagalan hilang permanen.

---

## 3. Jawaban Wajib 8 Pertanyaan Audit Integritas Data

| # | Pertanyaan Risiko Integritas | Status | Bukti & Penjelasan dari Kode |
|---|---|---|---|
| 1 | **Apakah mungkin terjadi duplikasi data?** | **YA (BUG)** | `_doPush` & multi-device sync tanpa LWW/idempotency key (`3729-3843`), serta `saveTx()` / `confirmDelTx` tanpa lock tombol submit ganda saat async/animasi. |
| 2 | **Apakah mungkin terjadi orphan records?** | **YA (BUG)** | Mengubah transaksi `pindah` -> `keluar`/`masuk` di `saveTx()` (`8985-9071`) tidak menghapus transaksi pasangan (`old.linkedId`). Menghapus akun/kategori tidak memigrasikan `tx.akunId`/`tx.katId` historis ke entitas arsip secara konsisten, dan `Restore Chunks` GSheet menyisakan baris yatim. |
| 3 | **Apakah mungkin terjadi race condition?** | **YA (BUG)** | Timeout 12 detik pada `cloudListen()` (`3837`) memicu `_doPush('listen-ready')` (`3842`) sebelum snapshot awal selesai; dua tab browser terbuka menulis ke `localStorage` yang sama tanpa event `storage` listener sinkronisasi penuh. |
| 4 | **Apakah mungkin terjadi state corruption?** | **YA (BUG)** | `FIN-01`: konversi `keluar` -> `pindah` menyisakan transaksi 1 kaki (uang keluar tanpa uang masuk); `FIN-04`: koersi `+ 'i123'` -> `NaN` pada `katId`/`akunId`. |
| 5 | **Apakah aksi bisa tereksekusi 2x saat double submit?** | **YA (POTENTIAL RISK)** | Handler simpan form (`saveTx`, `doUpdateGoalSaldo`, `saveAset`, `simpanRekon`) tidak menerapkan guard in-flight (`isSubmitting`) atau debounce global pada tombol simpan modal. |
| 6 | **Apakah penghapusan data merusak relasi?** | **YA (BUG)** | Hapus goal (`delGoal`) atau akun tidak membersihkan referensi relasi historis secara transaksi atomik; ketidakcocokan tipe `===` (`FIN-04`) bisa menggagalkan sinkronisasi hapus atau membuat referensi gantung. |
| 7 | **Apakah transaksi gagal bisa menyebabkan partial update tanpa rollback?** | **YA (BUG)** | Mutasi dilakukan langsung ke array global `window.S.*` sebelum `saveState()` ke `localStorage` dan sebelum `WriteBatch` Firestore selesai. Jika `localStorage` penuh (`DB-03`) atau batch Firestore ditolak, state memori tetap dalam kondisi half-committed. |
| 8 | **Apakah waktu transaksi bisa berbeda akibat timezone mismatch?** | **YA (BUG)** | Sebagian kode memakai `toLocalISODate()` (`index.html:6`), namun 10+ titik memakai `new Date(t.tgl)` tanpa `'T00:00:00'` (`FE-03`), menyebabkan pergeseran tanggal pada zona UTC-negatif atau konversi UTC midnight. |

---

## 4. Penilaian Kategori Database & Integritas Data
- **Database & Data Integrity:** **48 / 100 (`POOR`)** — Keandalan data lokal-ke-cloud rentan terhadap konflik tanpa LWW, tipe ID campuran, dan orphan transfer record.
