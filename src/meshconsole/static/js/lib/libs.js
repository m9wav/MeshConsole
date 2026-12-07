/* Lazy loaders for the vendored third-party libraries (classic scripts that
 * define a global; same origin, so they satisfy script-src 'self').  Their
 * addresses are worked out from this module's own, which keeps them in the
 * same versioned folder as everything else. */

const pending = new Map();
const vendor = (path) => new URL(`../../vendor/${path}`, import.meta.url).href;

function loadScript(src, globalName) {
    if (window[globalName]) return Promise.resolve(window[globalName]);
    if (pending.has(src)) return pending.get(src);
    const p = new Promise((resolve, reject) => {
        const s = document.createElement('script');
        s.src = src;
        s.async = true;
        s.onload = () => (window[globalName] ? resolve(window[globalName]) : reject(new Error(`${globalName} failed to initialise`)));
        s.onerror = () => { pending.delete(src); reject(new Error(`Could not load ${src}`)); };
        document.head.append(s);
    });
    pending.set(src, p);
    return p;
}

/** Leaflet 1.9.4 → resolves to the global `L`. (CSS is linked in index.html.) */
export function loadLeaflet() {
    return loadScript(vendor('leaflet/leaflet.js'), 'L');
}

/** D3 7.9.0 → resolves to the global `d3`. */
export function loadD3() {
    return loadScript(vendor('d3/d3.min.js'), 'd3');
}

export const TILE_URL = 'https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png';
export const TILE_ATTRIBUTION = '&copy; <a href="https://www.openstreetmap.org/copyright" target="_blank" rel="noopener noreferrer">OpenStreetMap</a>';

/** Add the standard OSM base layer to a Leaflet map (themed via CSS filter in dark mode). */
export function addBaseLayer(L, map) {
    return L.tileLayer(TILE_URL, { maxZoom: 19, attribution: TILE_ATTRIBUTION, subdomains: 'abc' }).addTo(map);
}
