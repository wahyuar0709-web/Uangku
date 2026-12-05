# 06 — SECURITY AUDIT
**Lingkup:** Secrets Management, Firestore Security Rules, Autentikasi & Otorisasi Klien/WebAuthn, Injeksi XSS/Dynamic Code, & Google Apps Script

*(Seluruh nilai secret mentah pada laporan ini disamarkan sesuai prinsip audit aman).*

---

## 1. Temuan Keamanan Kritis (`P0`)

### `SEC-01` (`P0` / `BUG`) — Hardcoded Credentials di Repository Asli & Storage Klien
- **Lokasi:** `/firebase-config.js` (versi repository GitHub asli), `/.env.example`, `/index.html:3907`.
- **Bukti:**
  - Repository GitHub asli mengandung hardcoded Firebase `apiKey` (`AIza...`), `projectId`, `appId`, FCM `vapidKey` (`BE5F...`), serta endpoint Cloudflare Worker `apiUrl` langsung di file publik `/firebase-config.js`. *(Wrapper Turn-1 memindahkan konfigurasi ke `process.env`, namun secret asli di riwayat repo GitHub dianggap telah terekspos dan wajib dirotasi).*
  - Fungsi `_saveRoomCfg` (`index.html:3907`) turut menyalin konfigurasi termasuk `FIREBASE_CONFIG.apiKey` ke `localStorage` key `ukp_cloudCfg`.

### `SEC-02` (`P0` / `BUG`) — Firestore Security Rules Terlalu Permisif Tanpa RBAC & Validasi Skema
- **Lokasi:** `/firestore.rules:6-8, 34-46`.
- **Bukti:**
  - `invites/{code}` mengizinkan `allow get: if signedIn();` — setiap pengguna yang login (termasuk **Firebase Anonymous Auth**) dapat mencoba/menebak kode undangan 8 karakter tanpa proteksi rate-limiting.
  - Begitu bergabung ke `rooms/{rid}/members/{uid}`, aturan memberikan `allow read, write: if isMember(rid)` untuk **seluruh subkoleksi** (`txs`, `akun`, `kat`, `budget`, `goals`, `hutang`, `tagihan`, `aset`, `settings`, `devices` yang menyimpan token FCM, dll.).
  - **Celah Kritis:** Tidak ada pemisahan peran (`owner` vs `member` vs `viewer`), anggota baru dapat menghapus seluruh ruangan atau memodifikasi token/pengaturan pemilik, serta tidak ada validasi tipe data, batas panjang string, atau batas ukuran field.

### `SEC-03` (`P0` / `BUG`) — Bypassable Client-Side Lock, WebAuthn Tanpa Verifikasi, & Plaintext Financial Storage
- **Lokasi:** `/index.html:3556-3588, 4182-4210, 5622-5651, 5688-5772, 10884`.
- **Bukti:**
  1. **Data Finansial Plaintext:** Seluruh transaksi, saldo bank, utang, aset, dan foto struk disimpan tidak terenkripsi di `localStorage` (`ukp_*`). Ekstensi browser atau skrip XSS apa pun langsung membaca seluruh data.
  2. **Lock Screen Kosmetik:** `#splash` PIN/Password dan `autoLock` hanya mengatur `style.display` DOM. Siapa pun dengan akses DevTools dapat memanggil `showMain()` atau menghapus kunci hash lokal.
  3. **WebAuthn Palsu (`doBiometricLogin`, `index.html:4196-4206`):** Membuat `challenge` acak di memori browser (`crypto.getRandomValues`) lalu langsung membuka aplikasi (`showMain()`) begitu `navigator.credentials.get()` resolve, **tanpa memverifikasi signature assertion atau public key**. Mengganti/mem-stub Promise WebAuthn langsung melewati kunci biometrik.
  4. **Hash Lemah pada Emergency Key (`index.html:5630, 10884`):** PIN/password utama memakai PBKDF2-100.000 iterasi, namun `emergencyKey` diturunkan ke SHA-256 dengan static salt (`sha256(k + 'ukp_emkey_v72')`), jauh lebih rentan terhadap brute-force offline.

### `SEC-04` (`P0` / `BUG`) — Google Apps Script Web App Terbuka Publik Tanpa Autentikasi
- **Lokasi:** `/index.html:11530-11751`.
- **Bukti:**
  - Panduan deployment internal aplikasi menginstruksikan pengguna men-deploy Apps Script dengan pengaturan **`Execute as: Me`** dan **`Who has access: Anyone`**.
  - Handler `doPost(e)` di template kode Apps Script tersebut **tidak memeriksa API secret token, HMAC signature, atau identitas pemanggil**.
  - Siapa pun yang memperoleh URL Web App dapat mengirim POST `{action: 'list'}` lalu `{action: 'getData'}` untuk mengekstrak seluruh JSON keuangan keluarga, atau `{action: 'backup'}` untuk menimpa isi Google Sheets pengguna.

---

## 2. Temuan Keamanan Tinggi & Menengah (`P1`–`P2`)

### `SEC-05` (`P1` / `BUG`) — Gemini API Key di Plaintext Client & Celah Injeksi XSS / Dynamic Execution
1. **Gemini Key Exposure (`index.html:4244, 4285, 12403, 12449`):** Kunci API Gemini pengguna disimpan plaintext di `localStorage` (`S.config`) dan dikirim sebagai parameter URL `?key=<API_KEY>`. Standar aman mewajibkan proxy server-side (`/api/*`) atau pembatasan referrer ketat.
2. **HTML / Attribute XSS Sinks:**
   - Fungsi `esc()` (`index.html:5865`) hanya melakukan escape `&`, `<`, `>`, `"` — **TIDAK melakukan escape tanda kutip tunggal `'`**. Padahal banyak atribut HTML dibangun dengan single-quoted string di dalam `onclick="..."`, seperti `quickAddTx(..., '${esc(s.desk)}', ...)` (`5374`) dan `openLb('${esc(t.fotoUrl)}')` (`6834`), sehingga deskripsi berkarakter `'` mampu keluar dari string literal JavaScript (XSS).
   - `innerHTML` langsung tanpa `esc()` atau sanitasi URL skema ditemukan pada: `_activeTagFilter` (`7219`), handler `window.onerror`/`onunhandledrejection` (`3081, 3105`), `testAiKey` (`4296`), `logoUrl` di `showHome` (`6416-6419` tanpa validasi `https:`/`data:image/`), banner `showBudget` (`10328, 10336`), `showNotifCenter` (`14468-14517`), serta `showRestoreFromGSheet` (`11457, 11476` memakai `JSON.stringify` mentah di dalam atribut `onclick="..."`).
3. **Evaluasi Ekspresi Dinamis (`calcEval`, `index.html:12702`):** Memakai `Function('"use strict";return ('+e+')')()` tanpa whitelist regex karakter matematika.
4. *(Terkait)* `FE-04` (`P2`) — Ketiadaan `Content-Security-Policy` dan header proteksi klik/MIME pada `server.js`, serta `OPS-01` (`P0`) — Pemuatan skrip CDN pihak ketiga di `/games/operasi-garuda.html` tanpa Subresource Integrity (`SRI`).

---

## 3. Penilaian Kategori Security
- **Security:** **28 / 100 (`POOR`)** — Kombinasi aturan Firestore yang longgar, GAS endpoint tanpa autentikasi, biometrik tanpa verifikasi kriptografi, serta celah XSS `esc()` & `innerHTML` menjadikan aspek keamanan sebagai prioritas perbaikan #1.
