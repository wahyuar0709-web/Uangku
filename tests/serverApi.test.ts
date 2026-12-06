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
});

