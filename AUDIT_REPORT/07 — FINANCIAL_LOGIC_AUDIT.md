# 07 — FINANCIAL / DOMAIN LOGIC AUDIT
**Lingkup:** Akurasi Perhitungan Saldo, Transfer Antar Akun, Rekonsiliasi, Aset & Kekayaan Bersih, Goals, Budget, & Health Score

---

## 1. Temuan Logika Finansial Terverifikasi (`P1`)

### `FIN-01` (`P1` / `BUG`) — Korupsi Saldo & Pasangan Transaksi Saat Edit Transfer (`pindah`)
- **Lokasi:** `/index.html:8985-9071` (`saveTx()`).
- **Bukti:**
  1. **Mengubah `keluar`/`masuk` menjadi `pindah`:** Ketika `editId` sudah ada dan pengguna mengubah tipe transaksi menjadi `pindah`, alur masuk ke blok `if (editId)` transfer (`8988-9001`). Karena transaksi sebelumnya bukan transfer, `old.linkedId` bernilai `undefined`. Kode hanya memperbarui transaksi kaki keluar (`i1`) dan **tidak pernah membuat transaksi kaki masuk (`i2`)** ke akun tujuan. Hasilnya: saldo akun asal berkurang, namun akun tujuan tidak pernah bertambah—uang menghilang dari total saldo bersih!
  2. **Mengubah `pindah` menjadi `keluar`/`masuk`:** Kode memperbarui `S.txs[i]` di tempat tanpa menghapus transaksi pasangan (`old.linkedId`) dan tidak mereset `subTipe: 'pindah'` (`line 9066` hanya membersihkan properti `tabungan`). Transaksi pasangan tetap tertinggal sebagai uang masuk/keluar yatim, dan transaksi hasil edit memiliki `subTipe: 'pindah'` di atas tipe `keluar`/`masuk` (membuat `calcS()` mengecualikannya dari pengeluaran sementara `hitungSaldoEfektif()` tetap menghitungnya).

### `FIN-02` (`P1` / `BUG`) — Akun dengan Saldo Aktual `Rp 0` Tidak Dapat Direkonsiliasi
- **Lokasi:** `/index.html:9659-9672` (`_hitungSelisihRekon()`).
- **Bukti:** Fungsi rekonsiliasi berhenti lebih awal (`early return`) dengan kondisi `if(!raw || raw==='0'){ ... btn.disabled=true; return; }`. Jika saldo rekening bank/dompet nyata benar-benar kosong (`Rp 0`) sementara catatan sistem masih positif, tombol konfirmasi rekonsiliasi terkunci mati. Selain itu, fungsi memakai `parseFloat(raw.replace(/\./g,'').replace(',','.'))` yang tidak konsisten dengan `formatRupiahInput` (`replace(/\D/g,'')`).

### `FIN-03` (`P1` / `BUG`) — Pencatatan Saldo Goals Terbelah & Menyesatkan Rata-Rata Bulanan
- **Lokasi:** `/index.html:6857, 8640-8655, 8735-8745`.
- **Bukti:** `doUpdateGoalSaldo()` menambahkan nominal langsung ke `goal.saldo` tanpa membuat entri transaksi pada `S.txs` maupun mengurangi saldo akun `S.akun`. Pada saat yang sama, `renderTab()` (`8645`) menghitung rata-rata setoran bulanan sebagai `avgPerBulan = g.saldo / bulanSet.size` ketika `relatedTxs.length >= 2`—yang mencampuradukkan akumulasi manual dengan jumlah bulan transaksi `S.txs` sehingga estimasi waktu pencapaian target menjadi tidak akurat.

### `FIN-05` (`P1` / `BUG`) — 5 Bug Perhitungan Domain Keuangan Lainnya
1. **Total Aset (`S.aset`) Selalu Bernilai `Rp 0` dalam Kekayaan Bersih (`index.html:4544` vs `14127-14143, 14204-14258`):**
   - `saveAset()` (`14258`) menyimpan objek dengan field `{qty, harga_unit}` dan **tidak pernah menyimpan field `nilai`**.
   - `hitungTotalAset()` (`14209`) menghitung `(+a.qty || 0) * (+a.harga_unit || 0)`.
   - Namun `calcNetWorth()` (`4544`) menjumlahkan aset menggunakan `(+a.nilai || 0)`! Akibatnya `renderNetWorthBanner()` (`5346, 5355`) **selalu menghitung seluruh portofolio aset sebagai Rp 0**!
   - Selain itu, `showAsetPage()` (`14142-14143`) menampilkan label `"Total Kekayaan Bersih"` dengan angka `rps(totalAset)` alih-alih `netWorth`; `saveAset()` mengisi default `harga_unit` yang kosong dengan `|| 1` (`14250`); dan `openEditAset()` (`14278`) membungkus kuantitas dengan `Math.round(+a.qty||0)` + `formatRupiahInput` sehingga berat emas desimal (misal `2.5` gram) dibulatkan dan dirusak menjadi `3`.
2. **Budget Hint Menghitung Transfer/Tabungan sebagai Pengeluaran (`index.html:9240`):** `showBudgetHint()` memfilter `t.tipe === 'pengeluaran'` tanpa memeriksa `!isRealExpense(t)` (`subTipe !== 'pindah'` / tabungan), menggelembungkan serapan anggaran.
3. **Health Score Mengabaikan Tanggal 29–31 (`index.html:6225`):** `calcHealthScore()` membagi konsistensi pencatatan mingguan secara hardcoded menjadi `weeks = [[1,7],[8,14],[15,21],[22,28]]`. Transaksi pada tanggal 29, 30, dan 31 sama sekali tidak masuk perhitungan konsistensi.
4. **Budget Gauge Mingguan Bias Hari Minggu & Rentang Tidak Setara (`index.html:15433-15435` vs `6359`):** `_renderBudgetGauges()` menghitung awal minggu dari Minggu (`now.getDate() - now.getDay()`, yang menghasilkan angka negatif pada tanggal 1–6 awal bulan!), berbeda dengan `renderWeeklySummary()` (`6359`) yang memakai awal minggu Senin, lalu membandingkan belanja yang terpotong awal bulan tersebut terhadap target penuh 7 hari (`budgetPerHari * 7`).

### `FIN-06` (`P1` / `BUG`) — Pengaturan Keuangan "Mati" (`startDay`, `currency`, `ukp_bhistory_*`)
- **Lokasi:** `/index.html:5853-5860, 6983, 10081, 10200-10217, 10850-10873`.
- **Bukti:**
  - Halaman Pengaturan (`showSetting()`) menyediakan opsi tanggal mulai siklus gajian (`startDay`) dan mata uang (`currency`) dan menyimpannya ke `S.config`. Namun `rp()`/`rps()` (`5853-5860`), `chartDefaults()` (`6983`), serta fungsi agregasi bulan (`txMonth()`, `lapCumul()`, `renderChartWaterfall()`) mengabaikan keduanya—seluruh sistem tetap memformat `"Rp"` dan memotong periode per tanggal 1 kalender.
  - `copyBudgetToNextMonth()` (`10081`) menulis ke `localStorage` kunci `ukp_bhistory_*`, tetapi `showBudget()` (`10200-10217`) tidak pernah membaca kunci tersebut.

*(Lihat juga `FIN-04` pada Laporan `05 — DATABASE_DATA_INTEGRITY.md` terkait koersi ID string `'i...'` menjadi `NaN` yang memutus pencocokan kategori/akun saat simpan transaksi).*

---

## 2. Penilaian Kategori Financial / Domain Logic
- **Financial / Domain Logic:** **46 / 100 (`POOR`)** — Fitur akuntansi rumah tangga yang kaya terganggu oleh cacat fundamental pada edit transfer (`pindah`), nol-nya nilai aset di Net Worth, dan dead setting siklus tanggal/mata uang.
