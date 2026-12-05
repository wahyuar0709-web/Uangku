import express from 'express';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const app = express();
const PORT = Number(process.env.PORT) || 3000;
const HOST = '0.0.0.0';

const BLOCKED_PATHS = new Set([
  '/server.js',
  '/package.json',
  '/package-lock.json',
  '/firebase.json',
  '/firestore.rules',
]);

app.use((req, res, next) => {
  if (BLOCKED_PATHS.has(req.path) || req.path.startsWith('/.')) {
    return res.status(404).end();
  }
  next();
});

app.get('/firebase-config.js', (_req, res) => {
  const firebaseConfig = {
    apiKey: process.env.FIREBASE_API_KEY || '',
    authDomain: process.env.FIREBASE_AUTH_DOMAIN || '',
    projectId: process.env.FIREBASE_PROJECT_ID || '',
    messagingSenderId: process.env.FIREBASE_MESSAGING_SENDER_ID || '',
    appId: process.env.FIREBASE_APP_ID || '',
  };
  const pushConfig = {
    vapidKey: process.env.PUSH_VAPID_KEY || '',
    apiUrl: process.env.PUSH_API_URL || '',
  };
  res
    .type('application/javascript; charset=utf-8')
    .set('Cache-Control', 'no-store')
    .send(
      `window.FIREBASE_CONFIG = ${JSON.stringify(firebaseConfig, null, 2)};\n` +
        `window.PUSH_CONFIG = ${JSON.stringify(pushConfig, null, 2)};\n`
    );
});

app.use(express.static(__dirname, { dotfiles: 'deny' }));

app.get('*', (_req, res) => {
  res.sendFile(path.join(__dirname, 'index.html'));
});

app.listen(PORT, HOST, () => {
  console.log(`[UangKu Pro] Server listening on http://${HOST}:${PORT}`);
});
