/* Shared helpers for the Topology modes. */

const R_KM = 6371;
const RAD = Math.PI / 180;

/** Great-circle distance in km between [lat, lon] pairs. */
export function haversineKm(a, b) {
    const dLat = (b[0] - a[0]) * RAD;
    const dLon = (b[1] - a[1]) * RAD;
    const x = Math.sin(dLat / 2) ** 2 + Math.cos(a[0] * RAD) * Math.cos(b[0] * RAD) * Math.sin(dLon / 2) ** 2;
    return R_KM * 2 * Math.atan2(Math.sqrt(x), Math.sqrt(1 - x));
}

/** A usable coordinate pair (rejects null island and out-of-range values). */
export function validCoord(lat, lon) {
    return Number.isFinite(lat) && Number.isFinite(lon) && Math.abs(lat) <= 90 && Math.abs(lon) <= 180
        && !(Math.abs(lat) < 1e-6 && Math.abs(lon) < 1e-6);
}

/** Longest believable link for an observation count: busy links (hilltop
 *  repeaters) may be long, thin long ones are usually hash-collision artefacts. */
export function maxKmForCount(count) {
    if (count >= 50) return 120;
    if (count >= 20) return 100;
    return 70;
}

export function prefersReducedMotion() {
    return typeof matchMedia === 'function' && matchMedia('(prefers-reduced-motion: reduce)').matches;
}

/** Graph ids are bare MeshCore public-key prefixes; the rest of the app uses mc:<prefix>. */
export function graphIdToNodeId(id) {
    return /^[0-9a-f]{6,64}$/i.test(String(id || '')) ? `mc:${String(id).toLowerCase()}` : null;
}

export function nodeIdToGraphId(id) {
    const m = /^mc:([0-9a-f]{6,64})$/i.exec(String(id || ''));
    return m ? m[1].toLowerCase() : null;
}

export function fmtCount(n) {
    const v = Number(n) || 0;
    if (v >= 1e6) return `${(v / 1e6).toFixed(v >= 1e7 ? 0 : 1)}M`;
    if (v >= 1e4) return `${Math.round(v / 1e3)}k`;
    if (v >= 1e3) return `${(v / 1e3).toFixed(1)}k`;
    return String(v);
}

/** Small DOM builder for map/graph tooltips and cards: text is always textContent. */
export function el(tag, cls, text) {
    const n = document.createElement(tag);
    if (cls) n.className = cls;
    if (text !== undefined && text !== null) n.textContent = String(text);
    return n;
}

/** Colour with alpha from a CSS colour token (hex, rgb() or rgba()). */
export function withAlpha(color, alpha) {
    const c = String(color || '').trim();
    let m = /^#([0-9a-f]{3})$/i.exec(c);
    if (m) {
        const [r, g, b] = m[1].split('').map((h) => parseInt(h + h, 16));
        return `rgba(${r}, ${g}, ${b}, ${alpha})`;
    }
    m = /^#([0-9a-f]{6})/i.exec(c);
    if (m) {
        const v = parseInt(m[1], 16);
        return `rgba(${(v >> 16) & 255}, ${(v >> 8) & 255}, ${v & 255}, ${alpha})`;
    }
    m = /^rgba?\(([^)]+)\)/i.exec(c);
    if (m) {
        const p = m[1].split(/[,\s/]+/).filter(Boolean).slice(0, 3);
        return `rgba(${p.join(', ')}, ${alpha})`;
    }
    return c;
}
