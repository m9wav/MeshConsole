/* Lazily created Leaflet mini-map. Nothing is loaded (no tiles, no Leaflet) until
 * the user asks for it, and the map is destroyed with its container. */
import { html, icon, setHTML } from '../lib/dom.js';
import { loadLeaflet, addBaseLayer } from '../lib/libs.js';

/**
 * Mount a mini-map placeholder in `host`. Returns a cleanup function.
 * @param {HTMLElement} host
 * @param {{lat:number, lon:number, label?:string, auto?:boolean, zoom?:number}} opts
 */
export function mountMiniMap(host, { lat, lon, label = '', auto = false, zoom = 12 }) {
    let map = null;
    let dead = false;
    host.classList.add('minimap');

    const show = async () => {
        if (map || dead) return;
        setHTML(host, html`<div class="minimap-placeholder" aria-busy="true"><span class="skeleton" style="width:120px"></span></div>`);
        try {
            const L = await loadLeaflet();
            if (dead || !host.isConnected) return;
            host.replaceChildren();
            map = L.map(host, { zoomControl: true, attributionControl: true, scrollWheelZoom: false }).setView([lat, lon], zoom);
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

    if (auto) {
        show();
    } else {
        setHTML(host, html`<button type="button" class="minimap-placeholder">${icon('map')}<span>Show on map</span>
            <span class="faint mono">${lat.toFixed(5)}, ${lon.toFixed(5)}</span></button>`);
        host.firstElementChild.addEventListener('click', show, { once: true });
    }

    return () => {
        dead = true;
        if (map) { map.remove(); map = null; }
    };
}
