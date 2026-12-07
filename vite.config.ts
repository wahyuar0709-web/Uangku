import fs from 'node:fs';
import path from 'node:path';
import { defineConfig } from 'vitest/config';
import { VitePWA } from 'vite-plugin-pwa';

function copyFirebaseConfigPlugin() {
  return {
    name: 'copy-firebase-config',
    apply: 'build' as const,
    generateBundle(this: { emitFile: (asset: { type: 'asset'; fileName: string; source: string }) => void }) {
      const cfgPath = path.resolve(process.cwd(), 'firebase-config.js');
      if (!fs.existsSync(cfgPath)) return;
      let source = fs.readFileSync(cfgPath, 'utf8');
      const vapidKey = (process.env.PUSH_VAPID_KEY || '').trim();
      const apiUrl = (process.env.PUSH_API_URL || '').trim();
      if (vapidKey || apiUrl) {
        const pushCfg = {
          vapidKey,
          apiUrl,
        };
        source = `${source.trimEnd()}\nwindow.PUSH_CONFIG = ${JSON.stringify(pushCfg, null, 2)};\n`;
      }
      this.emitFile({
        type: 'asset',
        fileName: 'firebase-config.js',
        source,
      });
    },
  };
}

function disableDisabledHmrClientPlugin() {
  let hmrDisabled = false;
  return {
    name: 'disable-disabled-hmr-client',
    apply: 'serve' as const,
    enforce: 'post' as const,
    configResolved(resolved: { server?: { hmr?: unknown; ws?: unknown } }) {
      hmrDisabled = resolved.server?.hmr === false || resolved.server?.ws === false;
    },
    transform(code: string, id: string) {
      if (!hmrDisabled) return null;
      const cleanId = id.split('?')[0].replace(/\\/g, '/');
      if (!cleanId.endsWith('/vite/dist/client/client.mjs') && cleanId !== '/@vite/client') {
        return null;
      }
      let next = code;
      if (next.includes('console.debug("[vite] connecting...");')) {
        next = next.replace('console.debug("[vite] connecting...");', '/* HMR disabled */');
      }
      if (next.includes('transport.connect(createHMRHandler(handleMessage));')) {
        next = next.replace(
          'transport.connect(createHMRHandler(handleMessage));',
          '/* HMR disabled: transport.connect skipped */'
        );
      }
      if (next.includes('setupForwardConsoleHandler(transport, forwardConsole);')) {
        next = next.replace(
          'setupForwardConsoleHandler(transport, forwardConsole);',
          '/* HMR disabled: setupForwardConsoleHandler skipped */'
        );
      }
      if (next.includes('else throw new SendBeforeConnectError("send was called before connect");')) {
        next = next.replace(
          'else throw new SendBeforeConnectError("send was called before connect");',
          'else return;'
        );
      }
      if (next.includes('else throw new SendBeforeConnectError("invoke was called before connect");')) {
        next = next.replace(
          'else throw new SendBeforeConnectError("invoke was called before connect");',
          'else return;'
        );
      }
      if (next.includes('ws.send(JSON.stringify(data));')) {
        next = next.replace('ws.send(JSON.stringify(data));', 'ws?.send(JSON.stringify(data));');
      }
      return next === code ? null : { code: next, map: null };
    },
  };
}

const useRelativeBase =
  process.env.GITHUB_ACTIONS === 'true' || process.env.VITE_RELATIVE_BASE === 'true';

export default defineConfig({
  base: useRelativeBase ? './' : '/',
  server: {
    hmr: false,
    ws: false,
  },
  plugins: [
    copyFirebaseConfigPlugin(),
    disableDisabledHmrClientPlugin(),
    VitePWA({
      registerType: 'autoUpdate',
      includeAssets: [
        'push-sw.js',
        'icon.svg',
        'icons/apple-touch-icon.png',
        'icons/icon-192.png',
        'icons/icon-512.png',
        'icons/maskable-192.png',
        'icons/maskable-512.png',
      ],
      manifest: {
        id: './',
        name: 'UangKu Pro',
        short_name: 'UangKu Pro',
        description: 'Aplikasi Keuangan Keluarga - Catat, Analisa, Kelola Keuangan',
        lang: 'id',
        start_url: './',
        scope: './',
        display: 'standalone',
        orientation: 'portrait',
        background_color: '#3158D4',
        theme_color: '#3158D4',
        categories: ['finance', 'productivity'],
        icons: [
          {
            src: 'icons/icon-192.png',
            sizes: '192x192',
            type: 'image/png',
            purpose: 'any',
          },
          {
            src: 'icons/icon-512.png',
            sizes: '512x512',
            type: 'image/png',
            purpose: 'any',
          },
          {
            src: 'icons/maskable-192.png',
            sizes: '192x192',
            type: 'image/png',
            purpose: 'maskable',
          },
          {
            src: 'icons/maskable-512.png',
            sizes: '512x512',
            type: 'image/png',
            purpose: 'maskable',
          },
        ],
        shortcuts: [
          {
            name: 'Catat Cepat',
            short_name: 'Catat Cepat',
            description: 'Catat transaksi dengan 2 tap',
            url: './?tab=quick',
            icons: [{ src: 'icons/icon-192.png', sizes: '192x192', type: 'image/png' }],
          },
          {
            name: 'Catat Transaksi',
            short_name: 'Catat',
            description: 'Catat pengeluaran baru',
            url: './?tab=tx',
            icons: [{ src: 'icons/icon-192.png', sizes: '192x192', type: 'image/png' }],
          },
          {
            name: 'Lihat Laporan',
            short_name: 'Laporan',
            description: 'Lihat laporan keuangan',
            url: './?tab=lap',
            icons: [{ src: 'icons/icon-192.png', sizes: '192x192', type: 'image/png' }],
          },
        ],
      },
      workbox: {
        importScripts: ['push-sw.js'],
        globPatterns: ['**/*.{js,css,html,ico,png,svg,woff,woff2}'],
        globIgnores: ['**/firebase-config.js', '**/assets/aistudio/**'],
        maximumFileSizeToCacheInBytes: 5 * 1024 * 1024,
        navigateFallback: useRelativeBase ? 'index.html' : '/index.html',
        navigateFallbackDenylist: [/\/api\//, /firebase-config\.js$/, /\/assets\//, /\.[a-z0-9]{1,8}$/i],
        runtimeCaching: [
          {
            urlPattern: /\/firebase-config\.js$/i,
            handler: 'NetworkFirst',
            options: {
              cacheName: 'firebase-config-cache',
              networkTimeoutSeconds: 3,
              expiration: {
                maxEntries: 2,
                maxAgeSeconds: 60 * 60 * 24,
              },
              cacheableResponse: {
                statuses: [200],
              },
            },
          },
          {
            urlPattern: /^https:\/\/fonts\.googleapis\.com\/.*/i,
            handler: 'CacheFirst',
            options: {
              cacheName: 'google-fonts-cache',
              expiration: {
                maxEntries: 10,
                maxAgeSeconds: 60 * 60 * 24 * 365,
              },
              cacheableResponse: {
                statuses: [0, 200],
              },
            },
          },
          {
            urlPattern: /^https:\/\/fonts\.gstatic\.com\/.*/i,
            handler: 'CacheFirst',
            options: {
              cacheName: 'gstatic-fonts-cache',
              expiration: {
                maxEntries: 10,
                maxAgeSeconds: 60 * 60 * 24 * 365,
              },
              cacheableResponse: {
                statuses: [0, 200],
              },
            },
          },
        ],
      },
      devOptions: {
        enabled: false,
      },
    }),
  ],
  build: {
    outDir: 'dist',
    emptyOutDir: true,
    chunkSizeWarningLimit: 2500,
    modulePreload: {
      resolveDependencies: (_filename, deps) =>
        deps.filter((d) => !/(vendor-pdf|vendor-xlsx|vendor-firebase|html2canvas|purify)/.test(d)),
    },
    rollupOptions: {
      output: {
        manualChunks(id) {
          if (id.includes('node_modules/firebase')) return 'vendor-firebase';
          if (id.includes('node_modules/chart.js') || id.includes('node_modules/chartjs-plugin-annotation')) {
            return 'vendor-charts';
          }
          if (id.includes('node_modules/xlsx')) return 'vendor-xlsx';
          if (id.includes('node_modules/jspdf')) return 'vendor-pdf';
          return undefined;
        },
      },
    },
  },
  test: {
    environment: 'happy-dom',
    include: ['tests/**/*.test.ts'],
  },
});
