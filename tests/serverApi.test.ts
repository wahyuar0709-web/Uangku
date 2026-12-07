// @vitest-environment node
import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import http from 'node:http';
import { createApp } from '../server';

let server: http.Server;
let baseUrl = '';

beforeAll(async () => {
  const app = createApp();
  await new Promise<void>((resolve) => {
    server = app.listen(0, '127.0.0.1', () => {
      const addr = server.address();
      if (addr && typeof addr === 'object') {
        baseUrl = `http://127.0.0.1:${addr.port}`;
      }
      resolve();
    });
  });
});

afterAll(async () => {
  if (server) {
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
});

describe('Express server security & API routes', () => {
  it('sets security headers, disables x-powered-by, and serves firebase config with env override', async () => {
    const prevProjectId = process.env.FIREBASE_PROJECT_ID;
    delete process.env.FIREBASE_PROJECT_ID;
    try {
      const res = await fetch(`${baseUrl}/firebase-config.js`);
      expect(res.status).toBe(200);
      expect(res.headers.get('x-powered-by')).toBeNull();
      expect(res.headers.get('x-content-type-options')).toBe('nosniff');
      expect(res.headers.get('content-security-policy')).toContain("object-src 'none'");
      const body = await res.text();
      expect(body).toContain('window.FIREBASE_CONFIG');
      expect(body).toContain('window.PUSH_CONFIG');
      expect(body).toContain('uangku-6be74');

      process.env.FIREBASE_PROJECT_ID = 'env-override-proj';
      const resOverride = await fetch(`${baseUrl}/firebase-config.js`);
      const bodyOverride = await resOverride.text();
      expect(bodyOverride).toContain('env-override-proj');
    } finally {
      if (prevProjectId === undefined) delete process.env.FIREBASE_PROJECT_ID;
      else process.env.FIREBASE_PROJECT_ID = prevProjectId;
    }
  });

  it('blocks sensitive internal and repository paths with 404', async () => {
    const blocked = ['/server.ts', '/package.json', '/.env', '/vite.config.ts', '/audit_report/x', '/games/foo'];
    for (const p of blocked) {
      const res = await fetch(`${baseUrl}${p}`);
      expect(res.status).toBe(404);
    }
  });

  it('returns 503 when GEMINI_API_KEY is unset and 400 on invalid image when configured', async () => {
    const prevKey = process.env.GEMINI_API_KEY;
    delete process.env.GEMINI_API_KEY;
    try {
      const resUnconfigured = await fetch(`${baseUrl}/api/gemini/scan-receipt`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ imageBase64: 'not-valid' }),
      });
      expect(resUnconfigured.status).toBe(503);

      process.env.GEMINI_API_KEY = 'dummy-test-key';
      const resInvalid = await fetch(`${baseUrl}/api/gemini/scan-receipt`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ imageBase64: '!!!invalid!!!' }),
      });
      expect(resInvalid.status).toBe(400);
    } finally {
      if (prevKey === undefined) delete process.env.GEMINI_API_KEY;
      else process.env.GEMINI_API_KEY = prevKey;
    }
  });

  it('serves /@vite/client without starting an HMR WebSocket connection when hmr/ws are false', async () => {
    const { createServer: createViteServer } = await import('vite');
    const vite = await createViteServer({
      server: { middlewareMode: true, hmr: false, ws: false },
      appType: 'spa',
    });
    try {
      const transformed = await vite.transformRequest('/@vite/client');
      expect(transformed).toBeTruthy();
      const code = transformed!.code;
      expect(code).not.toContain('transport.connect(createHMRHandler(handleMessage))');
      expect(code).not.toContain('setupForwardConsoleHandler(transport, forwardConsole)');
      expect(code).not.toContain('throw new SendBeforeConnectError');
      expect(code).toContain('export { ErrorOverlay, createHotContext, injectQuery, removeStyle, updateStyle }');
    } finally {
      await vite.close();
    }
  });

  it('defaults PUSH_CONFIG.apiUrl to /api/push/notify when PUSH_VAPID_KEY is set and reports /api/push/status', async () => {
    const prevVapid = process.env.PUSH_VAPID_KEY;
    const prevUrl = process.env.PUSH_API_URL;
    const prevSvc = process.env.FIREBASE_SERVICE_ACCOUNT_JSON;
    delete process.env.PUSH_API_URL;
    delete process.env.FIREBASE_SERVICE_ACCOUNT_JSON;
    process.env.PUSH_VAPID_KEY = 'BTestVapidKey123';
    try {
      const cfgRes = await fetch(`${baseUrl}/firebase-config.js`);
      const cfgBody = await cfgRes.text();
      expect(cfgBody).toContain('"vapidKey": "BTestVapidKey123"');
      expect(cfgBody).toContain('"apiUrl": "/api/push/notify"');

      const stRes = await fetch(`${baseUrl}/api/push/status`);
      expect(stRes.status).toBe(200);
      const stJson = (await stRes.json()) as {
        vapidConfigured: boolean;
        serverReady: boolean;
        vapidKey?: string;
        apiUrl?: string;
      };
      expect(stJson.vapidConfigured).toBe(true);
      expect(stJson.serverReady).toBe(false);
      expect(stJson.vapidKey).toBe('BTestVapidKey123');
      expect(stJson.apiUrl).toBe('/api/push/notify');
    } finally {
      if (prevVapid === undefined) delete process.env.PUSH_VAPID_KEY;
      else process.env.PUSH_VAPID_KEY = prevVapid;
      if (prevUrl === undefined) delete process.env.PUSH_API_URL;
      else process.env.PUSH_API_URL = prevUrl;
      if (prevSvc === undefined) delete process.env.FIREBASE_SERVICE_ACCOUNT_JSON;
      else process.env.FIREBASE_SERVICE_ACCOUNT_JSON = prevSvc;
    }
  });

  it('enforces auth, room membership, device exclusion, and dead token cleanup on /api/push/notify', async () => {
    const deletedDocs: string[] = [];
    const sentPayloads: Array<{ tokens: string[]; title?: string; body?: string }> = [];

    const mockApp = createApp({
      getPushAdmin: async () => ({
        auth: {
          verifyIdToken: async (tok: string) => {
            if (tok === 'valid-member-tok') {
              return { uid: 'uid-istri', name: 'Istri', email: 'istri@example.com' } as never;
            }
            if (tok === 'intruder-tok') {
              return { uid: 'uid-intruder', name: 'Intruder' } as never;
            }
            throw new Error('invalid token');
          },
        },
        db: {
          doc: (docPath: string) => ({
            get: async () => {
              if (docPath === 'rooms/Rfam1') {
                return { exists: true, data: () => ({ ownerUid: 'uid-suami' }) } as never;
              }
              if (docPath === 'rooms/Rfam1/members/uid-istri') {
                return { exists: true, data: () => ({ role: 'member', nama: 'Bunda' }) } as never;
              }
              return { exists: false, data: () => undefined } as never;
            },
            delete: async () => {
              deletedDocs.push(docPath);
            },
          }),
          collection: () => ({
            get: async () => ({
              docs: [
                { id: 'dev-istri', data: () => ({ token: 'tok-self-should-skip-123456' }) },
                { id: 'dev-suami', data: () => ({ token: 'tok-suami-valid-1234567890' }) },
                { id: 'dev-old', data: () => ({ token: 'tok-expired-device-1234567' }) },
              ],
            }),
          }),
        } as never,
        messaging: {
          sendEachForMulticast: async (msg) => {
            sentPayloads.push({
              tokens: 'tokens' in msg ? msg.tokens : [],
              title: msg.notification?.title,
              body: msg.notification?.body,
            });
            return {
              successCount: 1,
              failureCount: 1,
              responses: [
                { success: true },
                { success: false, error: { code: 'messaging/registration-token-not-registered' } },
              ],
            } as never;
          },
        },
      }),
    });

    const mockServer = mockApp.listen(0, '127.0.0.1');
    await new Promise<void>((resolve) => mockServer.once('listening', () => resolve()));
    const addr = mockServer.address() as { port: number };
    const mockUrl = `http://127.0.0.1:${addr.port}`;

    try {
      // 1. Missing token -> 401
      const noAuth = await fetch(`${mockUrl}/api/push/notify`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ roomId: 'Rfam1' }),
      });
      expect(noAuth.status).toBe(401);

      // 2. Non-member -> 403
      const forbidden = await fetch(`${mockUrl}/api/push/notify`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: 'Bearer intruder-tok',
        },
        body: JSON.stringify({ roomId: 'Rfam1' }),
      });
      expect(forbidden.status).toBe(403);

      // 3. Invalid roomId path traversal -> 400
      const badRoom = await fetch(`${mockUrl}/api/push/notify`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: 'Bearer valid-member-tok',
        },
        body: JSON.stringify({ roomId: 'Rfam1/evil' }),
      });
      expect(badRoom.status).toBe(400);

      // 4. Valid member -> sends multicast excluding senderDevice and prunes dead token
      const okRes = await fetch(`${mockUrl}/api/push/notify`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: 'Bearer valid-member-tok',
        },
        body: JSON.stringify({
          roomId: 'Rfam1',
          senderDevice: 'dev-istri',
          jenis: 'keluar',
          jumlah: 75000,
          desk: 'Belanja Sayur',
        }),
      });
      expect(okRes.status).toBe(200);
      const okJson = (await okRes.json()) as { ok: boolean; sent: number; failed: number };
      expect(okJson.ok).toBe(true);
      expect(okJson.sent).toBe(1);
      expect(okJson.failed).toBe(1);
      expect(sentPayloads).toHaveLength(1);
      expect(sentPayloads[0].tokens).toEqual([
        'tok-suami-valid-1234567890',
        'tok-expired-device-1234567',
      ]);
      expect(sentPayloads[0].title).toBe('Bunda mencatat pengeluaran');
      expect(sentPayloads[0].body).toContain('Belanja Sayur');
      expect(deletedDocs).toEqual(['rooms/Rfam1/devices/dev-old']);
    } finally {
      await new Promise<void>((resolve) => mockServer.close(() => resolve()));
    }
  });

  it('allows CORS for GitHub Pages origins and blocks untrusted origins on /api/push/*', async () => {
    const preflightGh = await fetch(`${baseUrl}/api/push/notify`, {
      method: 'OPTIONS',
      headers: { Origin: 'https://keluargaku.github.io' },
    });
    expect(preflightGh.status).toBe(204);
    expect(preflightGh.headers.get('access-control-allow-origin')).toBe('https://keluargaku.github.io');
    expect(preflightGh.headers.get('vary')).toContain('Origin');

    const statusGh = await fetch(`${baseUrl}/api/push/status`, {
      headers: { Origin: 'https://keluargaku.github.io' },
    });
    expect(statusGh.status).toBe(200);
    expect(statusGh.headers.get('access-control-allow-origin')).toBe('https://keluargaku.github.io');

    const statusEvil = await fetch(`${baseUrl}/api/push/status`, {
      headers: { Origin: 'https://evil.example.com' },
    });
    expect(statusEvil.headers.get('access-control-allow-origin')).toBeNull();
  });
});


