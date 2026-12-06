import express from 'express';
import type { Request, Response, NextFunction } from 'express';
import fsSync from 'node:fs';
import fs from 'node:fs/promises';
import path from 'node:path';
import vm from 'node:vm';
import { fileURLToPath } from 'node:url';
import { GoogleGenAI, Type } from '@google/genai';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

export function createApp() {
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
    const pushConfig = {
      vapidKey: process.env.PUSH_VAPID_KEY || fileCfg.push.vapidKey || '',
      apiUrl: process.env.PUSH_API_URL || fileCfg.push.apiUrl || '',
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
    app.use(express.static(distDir, { dotfiles: 'deny' }));
    app.get('*', async (_req: Request, res: Response) => {
      const distIndex = path.join(distDir, 'index.html');
      try {
        await fs.access(distIndex);
        res.sendFile(distIndex);
      } catch {
        res.sendFile(path.join(__dirname, 'index.html'));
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
