// Isi dari Firebase Console → Project settings → Your apps → Web app (SDK config),
// atau set melalui environment variables (FIREBASE_API_KEY, dll. — lihat .env.example).
window.FIREBASE_CONFIG = {
  apiKey: "AIzaSyCiTfXTEIsvClSMFCbk8eJcc6MUf45SdjA",
  authDomain: "uangku-6be74.firebaseapp.com",
  projectId: "uangku-6be74",
  messagingSenderId: "1053584203858",
  appId: "1:1053584203858:web:51a2731d3472c728853f8b"
};

// Notifikasi push — set melalui environment variables (PUSH_VAPID_KEY, PUSH_API_URL).
window.PUSH_CONFIG = {
  vapidKey: "",
  apiUrl: ""
};
