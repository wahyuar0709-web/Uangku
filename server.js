import express from 'express';
import fs from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import zlib from 'node:zlib';
import { GoogleGenAI, Type } from '@google/genai';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const app = express();
const PORT = Number(process.env.PORT) || 3000;
const HOST = '0.0.0.0';

app.disable('x-powered-by');
app.set('trust proxy', 1);

const BLOCKED_PATHS = new Set([
  '/server.js',
  '/package.json',
  '/package-lock.json',
  '/bun.lock',
  '/firebase.json',
  '/firestore.rules',
  '/readme.md',
  '/walkthrough.md',
  '/.env',
  '/.env.example',
]);

app.use((req, res, next) => {
  const normPath = req.path.toLowerCase();
  if (
    BLOCKED_PATHS.has(normPath) ||
    normPath.startsWith('/.') ||
    normPath.startsWith('/audit_report') ||
    normPath === '/games' ||
    normPath.startsWith('/games/')
  ) {
    return res.status(404).end();
  }
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.setHeader('Referrer-Policy', 'strict-origin-when-cross-origin');
  res.setHeader('Cross-Origin-Opener-Policy', 'same-origin-allow-popups');
  res.setHeader('Permissions-Policy', 'camera=(self), microphone=(self), geolocation=()');
  res.setHeader('Content-Security-Policy', "object-src 'none'; base-uri 'self'");
  next();
});

app.use('/api', express.json({ limit: '6mb' }));

// Lightweight in-memory per-IP rate limiter for AI scan endpoint
const _scanRateMap = new Map();
const SCAN_WINDOW_MS = 60_000;
const SCAN_MAX_REQ = 20;
function checkScanRateLimit(req, res, next) {
  const ip = String(req.ip || req.socket?.remoteAddress || 'unknown');
  const now = Date.now();
  let entry = _scanRateMap.get(ip);
  if (!entry || now - entry.start >= SCAN_WINDOW_MS) {
    entry = { start: now, count: 0 };
  }
  entry.count += 1;
  _scanRateMap.set(ip, entry);
  if (_scanRateMap.size > 1000) {
    for (const [k, v] of _scanRateMap) {
      if (now - v.start >= SCAN_WINDOW_MS) _scanRateMap.delete(k);
    }
  }
  if (entry.count > SCAN_MAX_REQ) {
    return res.status(429).json({
      ok: false,
      error: 'Terlalu banyak permintaan scan struk. Coba lagi dalam 1 menit.',
    });
  }
  next();
}

let _aiClient = null;
let _aiClientKey = '';
function getAiClient() {
  const apiKey = (process.env.GEMINI_API_KEY || '').trim();
  if (!apiKey) return null;
  if (!_aiClient || _aiClientKey !== apiKey) {
    _aiClient = new GoogleGenAI({
      apiKey,
      httpOptions: {
        headers: {
          'User-Agent': 'aistudio-build',
        },
      },
    });
    _aiClientKey = apiKey;
  }
  return _aiClient;
}

const ALLOWED_IMAGE_MIMES = new Set([
  'image/jpeg',
  'image/png',
  'image/webp',
  'image/gif',
]);

app.post('/api/gemini/scan-receipt', checkScanRateLimit, async (req, res) => {
  const ai = getAiClient();
  if (!ai) {
    return res.status(503).json({
      ok: false,
      error: 'Layanan AI belum dikonfigurasi di server.',
    });
  }

  try {
    const body = req.body && typeof req.body === 'object' ? req.body : {};
    let rawB64 = typeof body.imageBase64 === 'string' ? body.imageBase64.trim() : '';
    let mimeType = typeof body.mimeType === 'string' ? body.mimeType.trim().toLowerCase() : 'image/jpeg';

    const dataUrlMatch = rawB64.match(/^data:([^;]+);base64,(.+)$/i);
    if (dataUrlMatch) {
      mimeType = dataUrlMatch[1].toLowerCase();
      rawB64 = dataUrlMatch[2];
    }

    if (!rawB64 || rawB64.length > 5_600_000 || !/^[A-Za-z0-9+/=]+$/.test(rawB64)) {
      return res.status(400).json({
        ok: false,
        error: 'Data gambar struk tidak valid atau melebihi batas ukuran 4MB.',
      });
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
      return res.status(502).json({
        ok: false,
        error: 'AI tidak mengembalikan hasil pembacaan struk.',
      });
    }

    const cleaned = rawText
      .replace(/^```json\s*/i, '')
      .replace(/^```\s*/i, '')
      .replace(/```$/i, '')
      .trim();
    const parsed = JSON.parse(cleaned);

    return res.json({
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
  } catch (err) {
    console.error('[UangKu Pro] /api/gemini/scan-receipt error:', err?.message || err);
    const status = Number(err?.status) >= 400 && Number(err?.status) < 600 ? Number(err.status) : 502;
    return res.status(status).json({
      ok: false,
      error: 'Gagal memproses gambar struk melalui layanan AI.',
    });
  }
});

app.use('/api', (_req, res) => {
  res.status(404).json({ ok: false, error: 'Endpoint tidak ditemukan.' });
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

let _cachedIndexGz = null;
let _cachedIndexMtime = 0;
async function sendIndexHtml(req, res) {
  const indexPath = path.join(__dirname, 'index.html');
  const acceptEnc = String(req.headers['accept-encoding'] || '');
  if (acceptEnc.includes('gzip')) {
    try {
      const st = await fs.stat(indexPath);
      if (!_cachedIndexGz || _cachedIndexMtime !== st.mtimeMs) {
        const raw = await fs.readFile(indexPath);
        _cachedIndexGz = zlib.gzipSync(raw, { level: 6 });
        _cachedIndexMtime = st.mtimeMs;
      }
      res.setHeader('Content-Type', 'text/html; charset=utf-8');
      res.setHeader('Content-Encoding', 'gzip');
      res.setHeader('Vary', 'Accept-Encoding');
      res.setHeader('Cache-Control', 'no-cache');
      return res.send(_cachedIndexGz);
    } catch {
      // fallback to sendFile below
    }
  }
  return res.sendFile(indexPath);
}

app.get(['/', '/index.html'], sendIndexHtml);

app.use(express.static(__dirname, { dotfiles: 'deny' }));

app.get('*', sendIndexHtml);

app.listen(PORT, HOST, () => {
  console.log(`[UangKu Pro] Server listening on http://${HOST}:${PORT}`);
});
