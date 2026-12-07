import express from 'express';
import type { Request, Response, NextFunction } from 'express';
import fsSync from 'node:fs';
import fs from 'node:fs/promises';
import path from 'node:path';
import vm from 'node:vm';
import { fileURLToPath } from 'node:url';
import { GoogleGenAI, Type } from '@google/genai';
import {
  initializeApp,
  getApps,
  deleteApp,
  cert,
  applicationDefault,
  type App as FirebaseAdminApp,
} from 'firebase-admin/app';
import { getAuth, type Auth as FirebaseAdminAuth } from 'firebase-admin/auth';
import { getFirestore, type Firestore as FirebaseAdminFirestore } from 'firebase-admin/firestore';
import { getMessaging, type Messaging as FirebaseAdminMessaging } from 'firebase-admin/messaging';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

export interface PushAdminContext {
  auth: Pick<FirebaseAdminAuth, 'verifyIdToken'>;
  db: Pick<FirebaseAdminFirestore, 'doc' | 'collection'>;
  messaging: Pick<FirebaseAdminMessaging, 'sendEachForMulticast'>;
}

export interface CreateAppOptions {
  getPushAdmin?: () => Promise<PushAdminContext | null>;
}

export function createApp(options?: CreateAppOptions) {
  const app = express();
  app.disable('x-powered-by');
  app.set('trust proxy', 1);

  const BLOCKED_PATHS = new Set([
    '/server.js',
    '/server.ts',
    '/package.json',
    '/package-lock.json',
    '/bun.lock',
    '/tsconfig.json',
    '/vite.config.ts',
    '/firebase.json',
    '/firestore.rules',
    '/readme.md',
    '/walkthrough.md',
    '/.env',
    '/.env.example',
  ]);

  app.use((req: Request, res: Response, next: NextFunction) => {
    const normPath = req.path.toLowerCase();
    if (
      BLOCKED_PATHS.has(normPath) ||
      normPath.startsWith('/.') ||
      normPath.startsWith('/audit_report') ||
      normPath === '/games' ||
      normPath.startsWith('/games/')
    ) {
      res.status(404).end();
      return;
    }
    res.setHeader('X-Content-Type-Options', 'nosniff');
    res.setHeader('Referrer-Policy', 'strict-origin-when-cross-origin');
    res.setHeader('Cross-Origin-Opener-Policy', 'same-origin-allow-popups');
    res.setHeader('Permissions-Policy', 'camera=(self), microphone=(self), geolocation=()');
    res.setHeader('Content-Security-Policy', "object-src 'none'; base-uri 'self'");
    next();
  });

  app.use('/api', express.json({ limit: '6mb' }));

  const scanRateMap = new Map<string, { start: number; count: number }>();
  const SCAN_WINDOW_MS = 60_000;
  const SCAN_MAX_REQ = 20;

  function checkScanRateLimit(req: Request, res: Response, next: NextFunction): void {
    const ip = String(req.ip || req.socket?.remoteAddress || 'unknown');
    const now = Date.now();
    let entry = scanRateMap.get(ip);
    if (!entry || now - entry.start >= SCAN_WINDOW_MS) {
      entry = { start: now, count: 0 };
    }
    entry.count += 1;
    scanRateMap.set(ip, entry);
    if (scanRateMap.size > 1000) {
      for (const [k, v] of scanRateMap) {
        if (now - v.start >= SCAN_WINDOW_MS) scanRateMap.delete(k);
      }
    }
    if (entry.count > SCAN_MAX_REQ) {
      res.status(429).json({
        ok: false,
        error: 'Terlalu banyak permintaan scan struk. Coba lagi dalam 1 menit.',
      });
      return;
    }
    next();
  }

  let aiClient: GoogleGenAI | null = null;
  let aiClientKey = '';

  function getAiClient(): GoogleGenAI | null {
    const apiKey = (process.env.GEMINI_API_KEY || '').trim();
    if (!apiKey) return null;
    if (!aiClient || aiClientKey !== apiKey) {
      aiClient = new GoogleGenAI({
        apiKey,
        httpOptions: {
          headers: {
            'User-Agent': 'aistudio-build',
          },
        },
      });
      aiClientKey = apiKey;
    }
    return aiClient;
  }

  const ALLOWED_IMAGE_MIMES = new Set([
    'image/jpeg',
    'image/png',
    'image/webp',
    'image/gif',
  ]);

  app.post('/api/gemini/scan-receipt', checkScanRateLimit, async (req: Request, res: Response) => {
    const ai = getAiClient();
    if (!ai) {
      res.status(503).json({
        ok: false,
        error: 'Layanan AI belum dikonfigurasi di server.',
      });
      return;
    }

    try {
      const body = req.body && typeof req.body === 'object' ? (req.body as Record<string, unknown>) : {};
      let rawB64 = typeof body.imageBase64 === 'string' ? body.imageBase64.trim() : '';
      let mimeType = typeof body.mimeType === 'string' ? body.mimeType.trim().toLowerCase() : 'image/jpeg';

      const dataUrlMatch = rawB64.match(/^data:([^;]+);base64,(.+)$/i);
      if (dataUrlMatch) {
        mimeType = dataUrlMatch[1].toLowerCase();
        rawB64 = dataUrlMatch[2];
      }

      if (!rawB64 || rawB64.length > 5_600_000 || !/^[A-Za-z0-9+/=]+$/.test(rawB64)) {
        res.status(400).json({
          ok: false,
          error: 'Data gambar struk tidak valid atau melebihi batas ukuran 4MB.',
        });
        return;
      }
      if (!ALLOWED_IMAGE_MIMES.has(mimeType)) {
        mimeType = 'image/jpeg';
      }

      const todayRaw = typeof body.today === 'string' ? body.today.trim() : '';
      const today = /^\d{4}-\d{2}-\d{2}$/.test(todayRaw)
        ? todayRaw
        : new Date().toISOString().slice(0, 10);

      const prompt =
        'Kamu adalah asisten pencatat keuangan Indonesia yang sangat akurat. ' +
        'Analisa gambar struk/nota/kuitansi belanja atau bukti transfer ini. ' +
        'Pilih deskripsi singkat nama toko/merchant dan ringkasan item (maks 60 karakter). ' +
        'Total adalah angka bulat rupiah (0 jika tidak terbaca). ' +
        `Tanggal format YYYY-MM-DD (gunakan "${today}" jika tidak terbaca). ` +
        'Kategori hint pilih salah satu: Makanan, Belanja, Transport, Tagihan, Kesehatan, Hiburan, Gaji, Lainnya. ' +
        'Tipe: "pemasukan" jika bukti transfer masuk/gaji, selainnya "pengeluaran".';

      const response = await ai.models.generateContent({
        model: 'gemini-4-hydrogen',
        contents: [
          {
            role: 'user',
            parts: [
              { inlineData: { mimeType, data: rawB64 } },
              { text: prompt },
            ],
          },
        ],
        config: {
          temperature: 0.1,
          responseMimeType: 'application/json',
          responseSchema: {
            type: Type.OBJECT,
            properties: {
              deskripsi: { type: Type.STRING },
              total: { type: Type.NUMBER },
              tanggal: { type: Type.STRING },
              kategori_hint: { type: Type.STRING },
              tipe: { type: Type.STRING },
              catatan_item: { type: Type.STRING },
            },
            required: ['deskripsi', 'total', 'tanggal', 'kategori_hint', 'tipe', 'catatan_item'],
          },
        },
      });

      const rawText = (response.text || '').trim();
      if (!rawText) {
        res.status(502).json({
          ok: false,
          error: 'AI tidak mengembalikan hasil pembacaan struk.',
        });
        return;
      }

      const cleaned = rawText
        .replace(/^```json\s*/i, '')
        .replace(/^```\s*/i, '')
        .replace(/```$/i, '')
        .trim();
      const parsed = JSON.parse(cleaned) as Record<string, unknown>;

      res.json({
        ok: true,
        data: {
          deskripsi: String(parsed.deskripsi || '').slice(0, 80),
          total: Math.max(0, Math.round(Number(parsed.total) || 0)),
          tanggal: /^\d{4}-\d{2}-\d{2}$/.test(String(parsed.tanggal || ''))
            ? String(parsed.tanggal)
            : today,
          kategori_hint: String(parsed.kategori_hint || 'Lainnya').slice(0, 40),
          tipe: parsed.tipe === 'pemasukan' ? 'pemasukan' : 'pengeluaran',
          catatan_item: String(parsed.catatan_item || '').slice(0, 300),
        },
      });
    } catch (err: unknown) {
      const e = err as { message?: string; status?: number };
      console.error('[UangKu Pro] /api/gemini/scan-receipt error:', e?.message || err);
      const status = Number(e?.status) >= 400 && Number(e?.status) < 600 ? Number(e.status) : 502;
      res.status(status).json({
        ok: false,
        error: 'Gagal memproses gambar struk melalui layanan AI.',
      });
    }
  });

  const pushRateMap = new Map<string, { start: number; count: number }>();
  const PUSH_WINDOW_MS = 60_000;
  const PUSH_MAX_REQ = 30;

  function checkPushRateLimit(req: Request, res: Response, next: NextFunction): void {
    const ip = String(req.ip || req.socket?.remoteAddress || 'unknown');
    const now = Date.now();
    let entry = pushRateMap.get(ip);
    if (!entry || now - entry.start >= PUSH_WINDOW_MS) {
      entry = { start: now, count: 0 };
    }
    entry.count += 1;
    pushRateMap.set(ip, entry);
    if (pushRateMap.size > 1000) {
      for (const [k, v] of pushRateMap) {
        if (now - v.start >= PUSH_WINDOW_MS) pushRateMap.delete(k);
      }
    }
    if (entry.count > PUSH_MAX_REQ) {
      res.status(429).json({
        ok: false,
        error: 'Terlalu banyak permintaan notifikasi. Coba lagi sebentar.',
      });
      return;
    }
    next();
  }

  let cachedAdminApp: FirebaseAdminApp | null = null;
  let cachedAdminFingerprint = '';

  function getAdminConfigFromEnv(): {
    fingerprint: string;
    projectId: string;
    clientEmail: string;
    privateKey: string;
    useApplicationDefault: boolean;
  } | null {
    const fileCfg = readLocalClientConfig();
    const rawJson = (process.env.FIREBASE_SERVICE_ACCOUNT_JSON || '').trim();
    if (rawJson) {
      try {
        const parsed = JSON.parse(rawJson) as Record<string, unknown>;
        const projectId =
          typeof parsed.project_id === 'string' && parsed.project_id.trim()
            ? parsed.project_id.trim()
            : process.env.FIREBASE_PROJECT_ID || fileCfg.fb.projectId || '';
        const clientEmail = typeof parsed.client_email === 'string' ? parsed.client_email.trim() : '';
        const privateKey =
          typeof parsed.private_key === 'string'
            ? parsed.private_key.replace(/\\n/g, '\n').trim()
            : '';
        if (projectId && clientEmail && privateKey) {
          return {
            fingerprint: `json:${projectId}:${clientEmail}:${privateKey.length}`,
            projectId,
            clientEmail,
            privateKey,
            useApplicationDefault: false,
          };
        }
      } catch {
        return null;
      }
    }

    const clientEmail = (process.env.FIREBASE_CLIENT_EMAIL || '').trim();
    const privateKey = (process.env.FIREBASE_PRIVATE_KEY || '').replace(/\\n/g, '\n').trim();
    const projectId = (process.env.FIREBASE_PROJECT_ID || fileCfg.fb.projectId || '').trim();
    if (projectId && clientEmail && privateKey) {
      return {
        fingerprint: `env:${projectId}:${clientEmail}:${privateKey.length}`,
        projectId,
        clientEmail,
        privateKey,
        useApplicationDefault: false,
      };
    }

    const gac = (process.env.GOOGLE_APPLICATION_CREDENTIALS || '').trim();
    if (gac && projectId) {
      return {
        fingerprint: `gac:${projectId}:${gac}`,
        projectId,
        clientEmail: '',
        privateKey: '',
        useApplicationDefault: true,
      };
    }

    return null;
  }

  async function defaultGetPushAdmin(): Promise<PushAdminContext | null> {
    const cfg = getAdminConfigFromEnv();
    if (!cfg) return null;
    const appName = 'uangku-push-admin';
    if (!cachedAdminApp || cachedAdminFingerprint !== cfg.fingerprint) {
      const existing = getApps().find((a) => a.name === appName);
      if (existing) {
        try {
          await deleteApp(existing);
        } catch {
          // ignore
        }
      }
      cachedAdminApp = initializeApp(
        {
          credential: cfg.useApplicationDefault
            ? applicationDefault()
            : cert({
                projectId: cfg.projectId,
                clientEmail: cfg.clientEmail,
                privateKey: cfg.privateKey,
              }),
          projectId: cfg.projectId,
        },
        appName
      );
      cachedAdminFingerprint = cfg.fingerprint;
    }
    return {
      auth: getAuth(cachedAdminApp),
      db: getFirestore(cachedAdminApp),
      messaging: getMessaging(cachedAdminApp),
    };
  }

  const resolvePushAdmin = options?.getPushAdmin || defaultGetPushAdmin;

  function isAllowedPushCorsOrigin(origin: string): boolean {
    if (!origin) return false;
    const rawExtra = (process.env.ALLOWED_ORIGINS || '').trim();
    if (rawExtra) {
      const allowed = rawExtra.split(',').map((s) => s.trim()).filter(Boolean);
      if (allowed.includes('*') || allowed.includes(origin)) return true;
    }
    try {
      const u = new URL(origin);
      if (u.protocol === 'https:' && u.hostname.endsWith('.github.io')) return true;
      if (
        (u.protocol === 'http:' || u.protocol === 'https:') &&
        (u.hostname === 'localhost' || u.hostname === '127.0.0.1')
      ) {
        return true;
      }
    } catch {
      return false;
    }
    return false;
  }

  app.use('/api/push', (req: Request, res: Response, next: NextFunction) => {
    const origin = String(req.headers.origin || '').trim();
    if (origin && isAllowedPushCorsOrigin(origin)) {
      res.setHeader('Access-Control-Allow-Origin', origin);
      res.setHeader('Vary', 'Origin');
      res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
      res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization');
      res.setHeader('Access-Control-Max-Age', '86400');
      if (req.method === 'OPTIONS') {
        res.status(204).end();
        return;
      }
    }
    next();
  });

  app.get('/api/push/status', (_req: Request, res: Response) => {
    const fileCfg = readLocalClientConfig();
    const vapidKey = (process.env.PUSH_VAPID_KEY || fileCfg.push.vapidKey || '').trim();
    const explicitApiUrl = (process.env.PUSH_API_URL || fileCfg.push.apiUrl || '').trim();
    const apiUrl = explicitApiUrl || (vapidKey ? '/api/push/notify' : '');
    const serverReady = !!options?.getPushAdmin || !!getAdminConfigFromEnv();
    res.setHeader('Cache-Control', 'no-store');
    res.json({
      ok: true,
      vapidConfigured: !!vapidKey,
      serverReady,
      vapidKey,
      apiUrl,
    });
  });

  app.post('/api/push/notify', checkPushRateLimit, async (req: Request, res: Response) => {
    const body = req.body && typeof req.body === 'object' ? (req.body as Record<string, unknown>) : {};
    const authHeader = String(req.headers.authorization || '').trim();
    const bearerToken = authHeader.toLowerCase().startsWith('bearer ')
      ? authHeader.slice(7).trim()
      : '';
    const idToken = bearerToken || (typeof body.idToken === 'string' ? body.idToken.trim() : '');
    if (!idToken) {
      res.status(401).json({ ok: false, error: 'Token autentikasi diperlukan.' });
      return;
    }

    const adminCtx = await resolvePushAdmin();
    if (!adminCtx) {
      res.status(503).json({
        ok: false,
        error: 'Push server belum dikonfigurasi (isi FIREBASE_SERVICE_ACCOUNT_JSON di server).',
      });
      return;
    }

    let uid = '';
    let decodedName = '';
    let decodedEmail = '';
    try {
      const decoded = await adminCtx.auth.verifyIdToken(idToken);
      uid = decoded.uid;
      decodedName = typeof decoded.name === 'string' ? decoded.name : '';
      decodedEmail = typeof decoded.email === 'string' ? decoded.email : '';
    } catch {
      res.status(401).json({ ok: false, error: 'Sesi login tidak valid.' });
      return;
    }

    const roomId = typeof body.roomId === 'string' ? body.roomId.trim() : '';
    if (!roomId || roomId.length > 128 || /[/\\]/.test(roomId)) {
      res.status(400).json({ ok: false, error: 'ID room tidak valid.' });
      return;
    }

    try {
      const [roomSnap, memberSnap] = await Promise.all([
        adminCtx.db.doc(`rooms/${roomId}`).get(),
        adminCtx.db.doc(`rooms/${roomId}/members/${uid}`).get(),
      ]);

      if (!roomSnap.exists) {
        res.status(404).json({ ok: false, error: 'Room tidak ditemukan.' });
        return;
      }

      const roomData = (roomSnap.data() || {}) as Record<string, unknown>;
      const isMember = roomData.ownerUid === uid || memberSnap.exists;
      if (!isMember) {
        res.status(403).json({ ok: false, error: 'Akses ditolak ke room ini.' });
        return;
      }

      const senderDevice =
        typeof body.senderDevice === 'string' ? body.senderDevice.trim().slice(0, 128) : '';
      const memberData = (memberSnap.exists ? memberSnap.data() : {}) as Record<string, unknown>;
      const fallbackLabel =
        typeof body.label === 'string'
          ? body.label.replace(/[\r\n]+/g, ' ').trim().slice(0, 40)
          : '';
      const rawActor =
        (typeof memberData.nama === 'string' && memberData.nama.trim()) ||
        decodedName ||
        (decodedEmail ? decodedEmail.split('@')[0] : '') ||
        fallbackLabel ||
        'Pasangan';
      const actor = String(rawActor).replace(/[\r\n]+/g, ' ').trim().slice(0, 40);

      const jenis = body.jenis === 'masuk' ? 'masuk' : 'keluar';
      const jumlahNum = Math.max(0, Math.round(Number(body.jumlah) || 0));
      const desk =
        typeof body.desk === 'string'
          ? body.desk.replace(/[\r\n]+/g, ' ').trim().slice(0, 80)
          : '';
      const formattedRp = 'Rp ' + new Intl.NumberFormat('id-ID').format(jumlahNum);
      const title = `${actor} mencatat ${jenis === 'masuk' ? 'pemasukan' : 'pengeluaran'}`;
      const bodyText = desk ? `${desk} · ${formattedRp}` : formattedRp;

      const devicesSnap = await adminCtx.db.collection(`rooms/${roomId}/devices`).get();
      const targetDocs: Array<{ id: string; token: string }> = [];
      const seenTokens = new Set<string>();
      for (const docSnap of devicesSnap.docs) {
        if (senderDevice && docSnap.id === senderDevice) continue;
        const tok = (docSnap.data() as Record<string, unknown>)?.token;
        if (typeof tok === 'string' && tok.length >= 10 && tok.length <= 4096 && !seenTokens.has(tok)) {
          seenTokens.add(tok);
          targetDocs.push({ id: docSnap.id, token: tok });
        }
      }

      if (!targetDocs.length) {
        res.json({ ok: true, sent: 0, skipped: 'no_other_devices' });
        return;
      }

      const tokens = targetDocs.map((d) => d.token);
      const batchResp = await adminCtx.messaging.sendEachForMulticast({
        tokens,
        notification: {
          title,
          body: bodyText,
        },
        data: {
          title,
          body: bodyText,
          senderDevice,
          roomId,
          url: '/?tab=tx',
        },
        webpush: {
          notification: {
            title,
            body: bodyText,
            icon: '/icons/icon-192.png',
            badge: '/icons/icon-192.png',
            tag: `ukp-tx-${roomId}`,
          },
          fcmOptions: {
            link: '/?tab=tx',
          },
        },
      });

      const deadCleanup: Promise<unknown>[] = [];
      batchResp.responses.forEach((r, idx) => {
        if (!r.success && r.error) {
          const code = r.error.code || '';
          if (
            code === 'messaging/registration-token-not-registered' ||
            code === 'messaging/invalid-registration-token'
          ) {
            const deadDocId = targetDocs[idx]?.id;
            if (deadDocId) {
              deadCleanup.push(
                adminCtx.db.doc(`rooms/${roomId}/devices/${deadDocId}`).delete().catch(() => {})
              );
            }
          }
        }
      });
      if (deadCleanup.length) await Promise.all(deadCleanup);

      res.json({
        ok: true,
        sent: batchResp.successCount,
        failed: batchResp.failureCount,
      });
    } catch (err: unknown) {
      const e = err as { message?: string };
      console.error('[UangKu Pro] /api/push/notify error:', e?.message || err);
      res.status(502).json({ ok: false, error: 'Gagal mengirim notifikasi push.' });
    }
  });

  app.use('/api', (_req: Request, res: Response) => {
    res.status(404).json({ ok: false, error: 'Endpoint tidak ditemukan.' });
  });

  function readLocalClientConfig(): {
    fb: Record<string, string>;
    push: Record<string, string>;
  } {
    const empty = { fb: {}, push: {} };
    try {
      const cfgPath = path.join(__dirname, 'firebase-config.js');
      if (!fsSync.existsSync(cfgPath)) return empty;
      const raw = fsSync.readFileSync(cfgPath, 'utf8');
      const sandbox: { window: Record<string, unknown> } = { window: {} };
      vm.runInNewContext(raw, sandbox, { timeout: 100 });
      const rawFb = (sandbox.window.FIREBASE_CONFIG || {}) as Record<string, unknown>;
      const rawPush = (sandbox.window.PUSH_CONFIG || {}) as Record<string, unknown>;
      const str = (obj: Record<string, unknown>, key: string) =>
        typeof obj[key] === 'string' ? obj[key].trim() : '';
      return {
        fb: {
          apiKey: str(rawFb, 'apiKey'),
          authDomain: str(rawFb, 'authDomain'),
          projectId: str(rawFb, 'projectId'),
          messagingSenderId: str(rawFb, 'messagingSenderId'),
          appId: str(rawFb, 'appId'),
        },
        push: {
          vapidKey: str(rawPush, 'vapidKey'),
          apiUrl: str(rawPush, 'apiUrl'),
        },
      };
    } catch {
      return empty;
    }
  }

  app.get('/firebase-config.js', (_req: Request, res: Response) => {
    const fileCfg = readLocalClientConfig();
    const firebaseConfig = {
      apiKey: process.env.FIREBASE_API_KEY || fileCfg.fb.apiKey || '',
      authDomain: process.env.FIREBASE_AUTH_DOMAIN || fileCfg.fb.authDomain || '',
      projectId: process.env.FIREBASE_PROJECT_ID || fileCfg.fb.projectId || '',
      messagingSenderId:
        process.env.FIREBASE_MESSAGING_SENDER_ID || fileCfg.fb.messagingSenderId || '',
      appId: process.env.FIREBASE_APP_ID || fileCfg.fb.appId || '',
    };
    const vapidKey = (process.env.PUSH_VAPID_KEY || fileCfg.push.vapidKey || '').trim();
    const explicitApiUrl = (process.env.PUSH_API_URL || fileCfg.push.apiUrl || '').trim();
    const pushConfig = {
      vapidKey,
      apiUrl: explicitApiUrl || (vapidKey ? '/api/push/notify' : ''),
    };
    res
      .type('application/javascript; charset=utf-8')
      .set('Cache-Control', 'no-store')
      .send(
        `window.FIREBASE_CONFIG = ${JSON.stringify(firebaseConfig, null, 2)};\n` +
          `window.PUSH_CONFIG = ${JSON.stringify(pushConfig, null, 2)};\n`
      );
  });

  return app;
}

async function startServer(): Promise<void> {
  const app = createApp();
  const PORT = Number(process.env.PORT) || 3000;
  const HOST = '0.0.0.0';
  const isProd = process.env.NODE_ENV === 'production';

  if (!isProd) {
    const { createServer: createViteServer } = await import('vite');
    const vite = await createViteServer({
      server: { middlewareMode: true, hmr: false, ws: false },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  } else {
    const distDir = path.join(__dirname, 'dist');
    app.use(
      express.static(distDir, {
        dotfiles: 'deny',
        setHeaders(res, filePath) {
          const base = path.basename(filePath);
          if (base === 'index.html' || base === 'sw.js' || base === 'push-sw.js' || base === 'manifest.webmanifest') {
            res.setHeader('Cache-Control', 'no-cache');
          } else if (filePath.includes(`${path.sep}assets${path.sep}`)) {
            res.setHeader('Cache-Control', 'public, max-age=31536000, immutable');
          }
        },
      })
    );
    app.get('*', async (req: Request, res: Response) => {
      if (req.path.startsWith('/assets/') || /\.[a-z0-9]{1,8}$/i.test(req.path)) {
        res.status(404).end();
        return;
      }
      const distIndex = path.join(distDir, 'index.html');
      try {
        await fs.access(distIndex);
        res.setHeader('Cache-Control', 'no-cache');
        res.sendFile(distIndex);
      } catch {
        res.status(503).type('text/plain; charset=utf-8').send('Aplikasi belum dibuild (dist/index.html tidak ditemukan).');
      }
    });
  }

  app.listen(PORT, HOST, () => {
    console.log(`[UangKu Pro] Server listening on http://${HOST}:${PORT}`);
  });
}

const isMain = process.argv[1] && path.resolve(process.argv[1]) === path.resolve(__filename);
if (isMain) {
  void startServer();
}
