'use strict';

// ميكي بيشتغل من غير نت (بند ١١/٦٩): بنخزّن هيكل الصفحة، والرسايل المحفوظة
// على الجهاز بتفضل تظهر. أي حاجة محتاجة السيرفر بتقول «مفيش نت» بدل ما تعلّق.
const CACHE = 'miki-shell-v10';
const SHELL = ['/', '/index.html', '/privacy.html', '/terms.html'];

self.addEventListener('install', (event) => {
  event.waitUntil(
    caches.open(CACHE)
      .then((cache) => Promise.all(SHELL.map((url) => cache.add(url).catch(() => null))))
      .then(() => self.skipWaiting())
  );
});

self.addEventListener('activate', (event) => {
  event.waitUntil(
    caches.keys()
      .then((keys) => Promise.all(keys.filter((key) => key !== CACHE).map((key) => caches.delete(key))))
      .then(() => self.clients.claim())
  );
});

self.addEventListener('fetch', (event) => {
  const request = event.request;
  if (request.method !== 'GET') return;
  const url = new URL(request.url);
  if (url.origin !== self.location.origin) return;

  // نداءات الـAPI: الشبكة الأول، ولو النت وقع نرجّع آخر رد محفوظ لو موجود.
  if (url.pathname.indexOf('/api/') === 0) {
    event.respondWith(
      fetch(request)
        .then((response) => {
          if (response && response.ok) {
            const copy = response.clone();
            caches.open(CACHE).then((cache) => cache.put(request, copy)).catch(() => {});
          }
          return response;
        })
        .catch(() => caches.match(request))
    );
    return;
  }

  // صفحة التطبيق: الشبكة الأول دايمًا. الكاش-الأول كان بيخلي المستخدم يشوف نسخة قديمة
  // ويقول إن الميزة مش موجودة، وهو مش غلطان.
  const isPage = request.mode === 'navigate' || url.pathname === '/' || /\.html?$/i.test(url.pathname);
  if (isPage) {
    event.respondWith(
      fetch(request)
        .then((response) => {
          if (response && response.ok) {
            caches.open(CACHE).then((cache) => cache.put(request, response.clone())).catch(() => {});
          }
          return response;
        })
        .catch(() => caches.match(request).then((hit) => hit || caches.match('/index.html')))
    );
    return;
  }

  // باقي الملفات: الكاش الأول، وبنحدّثه في الخلفية.
  event.respondWith(
    caches.match(request).then((hit) => {
      if (hit) {
        fetch(request)
          .then((response) => {
            if (response && response.ok) {
              caches.open(CACHE).then((cache) => cache.put(request, response.clone())).catch(() => {});
            }
          })
          .catch(() => {});
        return hit;
      }
      return fetch(request)
        .then((response) => {
          if (response && response.ok) {
            const copy = response.clone();
            caches.open(CACHE).then((cache) => cache.put(request, copy)).catch(() => {});
          }
          return response;
        })
        .catch(() => caches.match('/index.html'));
    })
  );
});
