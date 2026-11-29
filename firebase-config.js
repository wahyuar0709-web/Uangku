// Isi dari Firebase Console → Project settings → Your apps → Web app (SDK config).
// Config web BUKAN rahasia; keamanan data ada di firestore.rules + login.
window.FIREBASE_CONFIG = {
  apiKey: "AIzaSyCiTfXTEIsvClSMFCbk8eJcc6MUf45SdjA",
  authDomain: "uangku-6be74.firebaseapp.com",   // <project-id>.firebaseapp.com
  projectId: "uangku-6be74",
  messagingSenderId: "1053584203858",           // wajib untuk FCM (= nomor project, bagian tengah appId)
  appId: "1:1053584203858:web:51a2731d3472c728853f8b"
};

// Notifikasi push (lihat PUSH-SETUP.md). Isi setelah Worker dan VAPID key siap.
window.PUSH_CONFIG = {
  vapidKey: "BE5Fasx6FRF_8-XVN6T7LthRPIt9jb6TGf6LhA7FAOVVMSi4es5W06z1VkZ_p7kNQyTd56mm3aUQCRlsj3tVXXI",   // Firebase Console > Project settings > Cloud Messaging > Web Push certificates
  apiUrl: "https://withered-frost-0775.wahyuar0709.workers.dev/"      // URL Cloudflare Worker, mis. https://uangku-push.<akun>.workers.dev
};
