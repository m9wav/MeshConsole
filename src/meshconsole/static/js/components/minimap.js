/* Leaflet mini-map. It loads as soon as it is mounted (Leaflet itself is fetched
 * the first time any map is needed) and is destroyed with its container. */
import { html, icon, setHTML } from '../lib/dom.js';
import { loadLeaflet, addBaseLayer } from '../lib/libs.js';

/**
 * Mount a mini-map in `host`. Returns a cleanup function.
 * @param {HTMLElement} host
 * @param {object} opts
 * @param {number} opts.lat
 * @param {number} opts.lon
 * @param {string} [opts.label]     tooltip for the pin
 * @param {number} [opts.zoom]
 * @param {boolean} [opts.auto]     false shows a "Show on map" button instead of loading at once
 * @param {boolean} [opts.keyboard] false keeps the map out of the tab order (maps inside a list)
 * @param {number} [opts.delay]     ms to wait before loading, so rows scrolled straight past never fetch tiles
 */
export function mountMiniMap(host, { lat, lon, label = '', auto = true, zoom = 12, keyboard = true, delay = 0 }) {
    let map = null;
    let dead = false;
    let timer = 0;
    host.classList.add('minimap');

    const waiting = () => setHTML(host, html`<div class="minimap-placeholder" aria-busy="true"><span class="skeleton" style="width:120px"></span></div>`);

    const show = async () => {
        if (map || dead) return;
        waiting();
        try {
            const L = await loadLeaflet();
            if (dead || !host.isConnected) return;
            host.replaceChildren();
            map = L.map(host, { zoomControl: true, attributionControl: true, scrollWheelZoom: false, keyboard }).setView([lat, lon], zoom);
            addBaseLayer(L, map);
            const pin = L.divIcon({ className: '', html: '<div class="map-pin"></div>', iconSize: [14, 14], iconAnchor: [7, 7] });
            const marker = L.marker([lat, lon], { icon: pin, keyboard: false }).addTo(map);
            if (label) {
                const tip = document.createElement('span');
                tip.textContent = label; // DOM node, never HTML
                marker.bindTooltip(tip, { direction: 'top', offset: [0, -8] });
            }
            setTimeout(() => { if (map) map.invalidateSize(); }, 300);
        } catch (e) {
            if (!dead) setHTML(host, html`<div class="minimap-placeholder">${icon('circle-alert')}<span>Map could not be loaded</span></div>`);
        }
    };

    if (!auto) {
        setHTML(host, html`<button type="button" class="minimap-placeholder">${icon('map')}<span>Show on map</span>
            <span class="faint mono">${lat.toFixed(5)}, ${lon.toFixed(5)}</span></button>`);
        host.firstElementChild.addEventListener('click', show, { once: true });
    } else if (delay > 0) {
        waiting();
        timer = setTimeout(show, delay);
    } else {
        show();
    }

    return () => {
        dead = true;
        clearTimeout(timer);
        if (map) { map.remove(); map = null; }
    };
}
