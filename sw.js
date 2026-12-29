/* marotech service worker: показывает Web Push-уведомления и открывает нужный чат по клику */
"use strict";

self.addEventListener("install", function () {
  self.skipWaiting();
});

self.addEventListener("activate", function (event) {
  event.waitUntil(self.clients.claim());
});

self.addEventListener("push", function (event) {
  var data = {};
  try {
    data = event.data ? event.data.json() : {};
  } catch (e) {
    try {
      data = { body: event.data ? event.data.text() : "" };
    } catch (e2) {
      data = {};
    }
  }
  var title = data.title || "marotech";
  var body = data.body || "Новое сообщение";
  if (body.length > 240) body = body.slice(0, 240) + "…";
  var options = {
    body: body,
    icon: "icon-192.png",
    badge: "icon-192.png",
    tag: data.tag || undefined,
    renotify: true,
    data: { url: data.url || "./" }
  };
  event.waitUntil(self.registration.showNotification(title, options));
});

self.addEventListener("notificationclick", function (event) {
  event.notification.close();
  var target = (event.notification.data && event.notification.data.url) || "./";
  event.waitUntil(
    (async function () {
      var all = await self.clients.matchAll({ type: "window", includeUncontrolled: true });
      for (var i = 0; i < all.length; i++) {
        var client = all[i];
        try {
          if ("focus" in client) {
            await client.focus();
            if ("navigate" in client) {
              try { await client.navigate(target); } catch (e) {}
            }
            return;
          }
        } catch (e) {}
      }
      if (self.clients.openWindow) await self.clients.openWindow(target);
    })()
  );
});
