/* PathMap: the route a MeshCore packet took to this station, drawn on a map.
 *
 * It draws only what is known. A repeater appears when the server could name it
 * (see /api/path) and it has given a position; the line is solid between two
 * repeaters that were next to each other on the path and dashed where it has to
 * bridge hops that could not be named or placed. */
import { html, icon, setHTML } from '../lib/dom.js';
import { loadLeaflet, addBaseLayer } from '../lib/libs.js';

const ok = (v) => typeof v === 'number' && Number.isFinite(v);
const placed = (h) => h && h.how !== 'unknown' && ok(h.lat) && ok(h.lon) && !(h.lat === 0 && h.lon === 0);

/** The points worth drawing: named, placed hops in travel order, then the station. */
export function pathPoints(hops, station) {
    const points = [];
    (Array.isArray(hops) ? hops : []).forEach((h, i) => {
        if (placed(h)) points.push({ at: [h.lat, h.lon], step: i, label: h.name || h.hash, n: i + 1 });
    });
    if (station && ok(station.lat) && ok(station.lon)) {
        points.push({ at: [station.lat, station.lon], step: (hops || []).length, label: station.name || 'This station', station: true });
    }
    return points;
}

/**
 * Mount the map in `host`. Returns a cleanup function, or null when there is nothing to draw.
 * @param {HTMLElement} host
 * @param {{hops: Array, station?: {lat:number, lon:number, name?:string}}} path  an /api/path answer
 */
export function mountPathMap(host, { hops, station }) {
    const points = pathPoints(hops, station);
    if (points.filter((p) => !p.station).length < 1) return null;
    let map = null;
    let dead = false;
    host.classList.add('minimap', 'pathmap');
    setHTML(host, html`<div class="minimap-placeholder" aria-busy="true"><span class="skeleton" style="width:120px"></span></div>`);

    loadLeaflet().then((L) => {
        if (dead || !host.isConnected) return;
        host.replaceChildren();
        map = L.map(host, { zoomControl: true, attributionControl: true, scrollWheelZoom: false, zoomSnap: 0.5 });
        addBaseLayer(L, map);
        const css = getComputedStyle(host);
        const colour = css.getPropertyValue('--accent').trim() || '#b45309';

        // Legs first, so the pins sit on top of them.
        for (let i = 1; i < points.length; i++) {
            const a = points[i - 1];
            const b = points[i];
            const joined = b.step - a.step === 1;      // next to each other on the path
            L.polyline([a.at, b.at], {
                color: colour, weight: joined ? 3 : 2, opacity: joined ? 0.9 : 0.6,
                dashArray: joined ? null : '5 7', interactive: false,
            }).addTo(map);
        }
        for (const p of points) {
            const pin = p.station
                ? L.divIcon({ className: '', html: '<div class="path-pin path-pin-station"></div>', iconSize: [18, 18], iconAnchor: [9, 9] })
                : L.divIcon({ className: '', html: `<div class="path-pin">${Number(p.n)}</div>`, iconSize: [20, 20], iconAnchor: [10, 10] });
            const marker = L.marker(p.at, { icon: pin, keyboard: false, zIndexOffset: p.station ? 500 : 0 }).addTo(map);
            const tip = document.createElement('span');
            tip.textContent = p.station ? p.label : `${p.n}. ${p.label}`;   // DOM node, never HTML
            marker.bindTooltip(tip, { direction: 'top', offset: [0, -10] });
        }
        if (points.length === 1) map.setView(points[0].at, 11);
        else map.fitBounds(L.latLngBounds(points.map((p) => p.at)), { padding: [28, 28], maxZoom: 12 });
        setTimeout(() => { if (map) map.invalidateSize(); }, 300);
    }).catch(() => {
        if (!dead) setHTML(host, html`<div class="minimap-placeholder">${icon('circle-alert')}<span>Map could not be loaded</span></div>`);
    });

    return () => {
        dead = true;
        if (map) { map.remove(); map = null; }
    };
}
