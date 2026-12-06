// UangKu Pro — Service Worker. Naikkan VERSION setiap deploy agar cache ter-refresh.
const VERSION = 'v100';
const CACHE = 'uangku-' + VERSION;
const CORE = ['./', './index.html', './manifest.json', './firebase-config.js', './push-client.js', './voice-tx.js', './icons/icon-192.png', './icons/icon-512.png'];
// API/backend: jangan pernah di-cache
const BYPASS = /\/api\/|firebasedatabase\.app|firebaseio\.com|googleapis\.com|script\.google\.com|script\.googleusercontent\.com|wa\.me/;

self.addEventListener('install', e => {
  e.waitUntil(caches.open(CACHE).then(c => c.addAll(CORE)).then(() => self.skipWaiting()));
});

self.addEventListener('activate', e => {
  e.waitUntil(
    caches.keys().then(ks => Promise.all(ks.filter(k => k !== CACHE).map(k => caches.delete(k))))
      .then(() => self.clients.claim())
  );
});

self.addEventListener('message', e => {
  if (e.data && e.data.type === 'SKIP_WAITING') self.skipWaiting();
});

// Halaman utama: network-first supaya selalu versi terbaru saat online.
// Offline / jaringan lambat (>4 dtk) -> pakai cache.
function isPage(req) {
  if (req.mode === 'navigate') return true;
  const u = new URL(req.url);
  return u.origin === self.location.origin && /\/(index\.html)?$/.test(u.pathname);
}

self.addEventListener('fetch', e => {
  const req = e.request;
  if (req.method !== 'GET' || BYPASS.test(req.url)) return;
  if (isPage(req)) {
    e.respondWith((async () => {
      const cache = await caches.open(CACHE);
      try {
        const ctl = new AbortController();
        const timer = setTimeout(() => ctl.abort(), 4000);
        const r = await fetch(req, {cache: 'no-cache', signal: ctl.signal});
        clearTimeout(timer);
        if (r && r.status === 200) cache.put('./index.html', r.clone());
        return r;
      } catch (_) {
        return (await caches.match('./index.html', {ignoreSearch: true})) || Response.error();
      }
    })());
    return;
  }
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
  let p = {};
  try { if (e.data) p = e.data.json(); } catch (_) {}
  const d = p.data || p.notification || p;
  e.waitUntil(self.clients.matchAll({type: 'window', includeUncontrolled: true}).then(cs => {
    if (cs.some(c => c.visibilityState === 'visible')) return; // app sedang dibuka: tidak perlu pop-up
    return self.registration.showNotification(d.title || 'UangKu Pro', {
      body: d.body || '', icon: 'icons/icon-192.png', badge: 'icons/icon-192.png',
      vibrate: [200, 100, 200], tag: 'uangku-notif', renotify: true
    });
  }));
});

self.addEventListener('notificationclick', e => {
  e.notification.close();
  e.waitUntil(self.clients.matchAll({type: 'window'}).then(cs =>
    cs.length ? cs[0].focus() : self.clients.openWindow('./')));
});
