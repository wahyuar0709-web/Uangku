// Isi dari Firebase Console → Project settings → Your apps → Web app (SDK config),
// atau set melalui environment variables (FIREBASE_API_KEY, dll. — lihat .env.example).
window.FIREBASE_CONFIG = {
  apiKey: "",
  authDomain: "",
  projectId: "",
  messagingSenderId: "",
  appId: ""
};

// Notifikasi push — set melalui environment variables (PUSH_VAPID_KEY, PUSH_API_URL).
window.PUSH_CONFIG = {
  vapidKey: "",
  apiUrl: ""
};
