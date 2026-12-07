/* MeshConsole service worker. Served at /service-worker.js with the version
 * placeholder below filled in by the server.
 *
 * Allowlist caching only: the app shell ("/") and files under /static/. Everything
 * else — every API route, JSON feed and the SSE stream — is never intercepted, so
 * live data can never be served stale from a cache. */
const VERSION = '__VERSION__';
const CACHE = `meshconsole-${VERSION}`;

self.addEventListener('install', (event) => {
    event.waitUntil(self.skipWaiting());
});

self.addEventListener('activate', (event) => {
    event.waitUntil((async () => {
        const names = await caches.keys();
        await Promise.all(names.filter((n) => n.startsWith('meshconsole-') && n !== CACHE).map((n) => caches.delete(n)));
        await self.clients.claim();
    })());
});

function cacheable(url, request) {
    if (request.method !== 'GET' || url.origin !== self.location.origin) return false;
    return url.pathname === '/' || url.pathname.startsWith('/static/') || url.pathname === '/manifest.webmanifest';
}

self.addEventListener('fetch', (event) => {
    const url = new URL(event.request.url);
    if (!cacheable(url, event.request)) return; // straight to the network, untouched

    // Network first (always the current build when online); cache is the offline fallback.
    event.respondWith((async () => {
        const cache = await caches.open(CACHE);
        try {
            const fresh = await fetch(event.request);
            if (fresh && fresh.ok && fresh.type === 'basic') cache.put(event.request, fresh.clone());
            return fresh;
        } catch (err) {
            const hit = await cache.match(event.request, { ignoreSearch: url.pathname === '/' });
            if (hit) return hit;
            throw err;
        }
    })());
});
