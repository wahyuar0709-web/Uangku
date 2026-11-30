// UangKu Pro — Service Worker. Naikkan VERSION setiap deploy agar cache ter-refresh.
const VERSION = 'v21';
const CACHE = 'uangku-' + VERSION;
const CORE = ['./', './index.html', './manifest.json', './firebase-config.js', './icons/icon-192.png', './icons/icon-512.png', './games/games.json', './games/operasi-garuda.html'];
// API/backend: jangan pernah di-cache
const BYPASS = /firebasedatabase\.app|firebaseio\.com|googleapis\.com|script\.google\.com|script\.googleusercontent\.com|wa\.me/;

self.addEventListener('install', e => {
  e.waitUntil(caches.open(CACHE).then(c => c.addAll(CORE)).then(() => self.skipWaiting()));
});

self.addEventListener('activate', e => {
  e.waitUntil(
    caches.keys().then(ks => Promise.all(ks.filter(k => k !== CACHE).map(k => caches.delete(k))))
      .then(() => self.clients.claim())
  );
});

self.addEventListener('fetch', e => {
  const req = e.request;
  if (req.method !== 'GET' || BYPASS.test(req.url)) return;
  // stale-while-revalidate (termasuk CDN: chart.js, xlsx, jspdf, firebase sdk)
  e.respondWith(
    caches.match(req, {ignoreSearch: req.mode === 'navigate'}).then(cached => {
      const net = fetch(req).then(r => {
        if (r && (r.status === 200 || r.type === 'opaque')) {
          const copy = r.clone();
          caches.open(CACHE).then(c => c.put(req, copy));
        }
        return r;
      }).catch(() => cached || (req.mode === 'navigate' ? caches.match('./index.html') : undefined));
      return cached || net;
    })
  );
});

self.addEventListener('push', e => {
  let d = {title: 'UangKu Pro', body: 'Ada notifikasi baru'};
  try { if (e.data) d = e.data.json(); } catch (_) {}
  e.waitUntil(self.registration.showNotification(d.title || 'UangKu Pro', {
    body: d.body || '', icon: 'icons/icon-192.png', badge: 'icons/icon-192.png',
    vibrate: [200, 100, 200], tag: 'uangku-notif', renotify: true
  }));
});

self.addEventListener('notificationclick', e => {
  e.notification.close();
  e.waitUntil(self.clients.matchAll({type: 'window'}).then(cs =>
    cs.length ? cs[0].focus() : self.clients.openWindow('./')));
});
