# UangKu Pro v86 (PWA + Firestore)

Frontend dari `base.apk` (v84), dijadikan PWA. Sync: **Firebase Auth (email/password) + Firestore**.

## 1. Setup Firebase (sekali)
1. console.firebase.google.com → buat project (paket Spark/gratis).
2. **Build → Firestore Database** → Create (lokasi `asia-southeast2` Jakarta, production mode).
3. **Build → Authentication** → Sign-in method → aktifkan **Email/Password**.
4. Authentication → Settings → **Authorized domains** → tambah `<user>.github.io`.
5. Project settings → *Your apps* → Web (`</>`) → salin config ke `firebase-config.js`.
6. Firestore → **Rules** → tempel isi `firestore.rules` → Publish.
7. (Opsional) Google Cloud Console → API key → batasi HTTP referrer ke `https://<user>.github.io/*`.

## 2. Deploy
Push ke branch `main` → Settings → Pages → Source: **Deploy from a branch** → `main` / `(root)`.
Buka `https://<user>.github.io/<repo>/` → Chrome Android: ⋮ → *Install app*.

## 3. Pakai
- HP pertama: ☁️ Sinkronisasi → Daftar → **Buat Room Baru** → data lokal otomatis di-upload.
- HP lain: Daftar/Masuk → **Buat Kode Undangan** di HP pertama → masukkan di **Gabung Room**.
- Penggabungan data awal: item dengan `id` sama → versi cloud menang; item yang hanya ada di satu sisi dipertahankan.
- **Backup JSON dulu** sebelum menyambungkan HP yang sudah berisi data.

## Struktur data
`rooms/{roomId}/{txs|akun|kat|budget|tabungan|anggota|hutang|belanja|tagihan|aset|fotos}/{id}`,
`rooms/{roomId}/settings/aksiCepat`, `rooms/{roomId}/members/{uid}`, `invites/{kode}`.

## Update
Edit file, naikkan `VERSION` di `sw.js`, push.

## Batasan
- Foto >700KB dikompres otomatis (maks 1280px); foto yang dihapus dari transaksi (tanpa menghapus transaksi) tidak dihapus di cloud.
- Tidak ada: biometrik/vibrate/save-ke-Downloads native, notifikasi FCM dari native.
