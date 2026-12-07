// Service Worker background push handler for UangKu Pro (FCM Web Push)
/* eslint-disable no-restricted-globals */

self.addEventListener('push', (event) => {
  let payload = {};
  try {
    payload = event.data ? event.data.json() : {};
  } catch {
    try {
      payload = { notification: { title: 'UangKu Pro', body: event.data ? event.data.text() : '' } };
    } catch {
      payload = {};
    }
  }

  const notif = (payload && payload.notification) || {};
  const data = (payload && payload.data) || {};
  const fcmLink =
    (payload && payload.fcmOptions && payload.fcmOptions.link) ||
    data.url ||
    '/?tab=tx';

  const title = String(notif.title || data.title || 'Transaksi Keluarga Baru');
  const body = String(notif.body || data.body || '');
  const tag = String(notif.tag || (data.roomId ? 'ukp-tx-' + data.roomId : 'ukp-tx'));

  event.waitUntil(
    self.clients
      .matchAll({ type: 'window', includeUncontrolled: true })
      .then((clientList) => {
        let hasVisibleClient = false;
        for (const client of clientList) {
          if (client.visibilityState === 'visible' || client.focused) {
            hasVisibleClient = true;
          }
          try {
            client.postMessage({
              type: 'UKP_PUSH_MESSAGE',
              payload: { notification: { title, body }, data },
            });
          } catch {
            // ignore postMessage errors
          }
        }
        if (hasVisibleClient) {
          return undefined;
        }
        return self.registration.showNotification(title, {
          body,
          icon: notif.icon || '/icons/icon-192.png',
          badge: notif.badge || '/icons/icon-192.png',
          tag,
          renotify: true,
          data: { url: fcmLink },
        });
      })
  );
});

self.addEventListener('notificationclick', (event) => {
  event.notification.close();
  const targetUrl = (event.notification && event.notification.data && event.notification.data.url) || '/?tab=tx';

  event.waitUntil(
    self.clients
      .matchAll({ type: 'window', includeUncontrolled: true })
      .then((clientList) => {
        for (const client of clientList) {
          if ('focus' in client) {
            return client.focus();
          }
        }
        if (self.clients.openWindow) {
          return self.clients.openWindow(targetUrl);
        }
        return undefined;
      })
  );
});
