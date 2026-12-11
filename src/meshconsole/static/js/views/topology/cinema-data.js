/* Mesh Cinema — turns a /cinema/window response into flat, pre-parsed arrays the
 * player can walk with an index pointer (no per-frame scans or Date parsing). */

const TEXT_PORT = /TEXT|GRP_TXT/i;

/** Normalised web-mercator (0..1). */
export function mercX(lon) { return (lon + 180) / 360; }
export function mercY(lat) {
    const s = Math.sin((Math.max(-85.0511, Math.min(85.0511, lat)) * Math.PI) / 180);
    return 0.5 - Math.log((1 + s) / (1 - s)) / (4 * Math.PI);
}

const okCoord = (lat, lon) => Number.isFinite(lat) && Number.isFinite(lon)
    && Math.abs(lat) <= 90 && Math.abs(lon) <= 180 && !(lat === 0 && lon === 0);

/** First index whose value is > x (array sorted ascending). */
export function upperBound(arr, x, n = arr.length) {
    let lo = 0; let hi = n;
    while (lo < hi) {
        const mid = (lo + hi) >>> 1;
        if (arr[mid] <= x) lo = mid + 1; else hi = mid;
    }
    return lo;
}

const channelTag = (name) => `#${String(name).replace(/^#+/, '')}`;

/** What a text packet says, for the caption shown as it plays; null for none. */
export function captionFor(p, ctx, senderName) {
    if (!TEXT_PORT.test(p.port_name || '')) return null;
    // A channel message as a radio overheard it.  The server says what it is:
    // the copy of a message the station was also delivered (which has its own
    // caption), one on a channel that cannot be read here, or one that can.
    if (p.own_copy) return null;
    if (p.encrypted) {
        return { locked: true, who: 'Encrypted message', where: p.channel_id ? `channel ${p.channel_id}` : '', direct: false, text: '' };
    }
    const from = String(p.from_id || '');
    let who = ctx.isNodeId(from) ? ctx.nodes.name(from, senderName || '') || from : from || 'Unknown';
    const to = String(p.to_id || '');
    let where = '';
    let direct = false;
    if (typeof p.channel === 'string' && p.channel) {
        who = p.said_by || 'Someone';
        where = channelTag(p.channel);
    } else if (to.startsWith('channel:')) where = channelTag(to.slice(8));
    else if (!to || to === '^all' || to === 'all' || to === 'broadcast') where = '';
    else direct = true;
    let text = typeof p.text === 'string' ? p.text : (typeof p.message === 'string' ? p.message : '');
    // A channel message carries its sender's name in its text; it is shown once.
    if (where && text.startsWith(`${who}: `)) text = text.slice(who.length + 2);
    return { who, where, direct, text: text.slice(0, 160) };
}

/**
 * @param {object} data   /cinema/window payload
 * @param {object} ctx    view context
 * @param {Array}  mapNodes optional /network-map-data nodes (adds Meshtastic positions + local radios)
 */
export function prepare(data, ctx, mapNodes = []) {
    const nodes = [];
    const byName = new Map();
    const byKey12 = new Map();
    const byId = new Map();

    const addNode = (n) => {
        const idx = nodes.length;
        nodes.push(n);
        n.mx = mercX(n.lon); n.my = mercY(n.lat);
        n.firstT = Infinity; n.hits = 0;
        return idx;
    };

    for (const raw of data.nodes || []) {
        const lat = Number(raw.lat); const lon = Number(raw.lon);
        if (!okCoord(lat, lon)) continue;
        const key = String(raw.full_key || '').toLowerCase();
        const name = String(raw.name || key.slice(0, 12));
        const idx = addNode({
            id: key ? `mc:${key.slice(0, 12)}` : '', key, name, lat, lon,
            backend: raw.backend === 'meshtastic' ? 'meshtastic' : 'meshcore',
        });
        if (name && !byName.has(name)) byName.set(name, idx);
        if (key) { byKey12.set(key.slice(0, 12), idx); byId.set(nodes[idx].id, idx); }
    }

    const home = { meshtastic: null, meshcore: null };
    for (const raw of mapNodes || []) {
        const lat = Number(raw.lat); const lon = Number(raw.lon);
        const id = String(raw.id || '');
        if (!id || !okCoord(lat, lon)) continue;
        const backend = raw.backend === 'meshcore' || id.startsWith('mc:') ? 'meshcore' : 'meshtastic';
        let idx = byId.get(id);
        if (idx === undefined && backend === 'meshcore') idx = byKey12.get(id.slice(3, 15).toLowerCase());
        if (idx === undefined) {
            idx = addNode({ id, key: '', name: String(raw.name || id), lat, lon, backend });
            byId.set(id, idx);
        }
        if (raw.is_local && home[backend] === null) home[backend] = idx;
    }

    const prefixCache = new Map();
    const senderIdx = (p) => {
        const from = String(p.from_id || '');
        if (from.startsWith('mc:')) {
            const hex = from.slice(3).toLowerCase();
            if (hex.length >= 12) { const i = byKey12.get(hex.slice(0, 12)); return i === undefined ? -1 : i; }
            if (hex.length < 4) return -1;
            if (prefixCache.has(hex)) return prefixCache.get(hex);
            let found = -1;
            for (let i = 0; i < nodes.length; i++) if (nodes[i].key && nodes[i].key.startsWith(hex)) { found = i; break; }
            prefixCache.set(hex, found);
            return found;
        }
        const i = byId.get(from);
        return i === undefined ? -1 : i;
    };

    const packets = [];
    for (const p of data.packets || []) {
        const d = ctx.time.parseTs(p.ts);
        if (!d) continue;
        const backend = p.backend === 'meshtastic' ? 'meshtastic' : 'meshcore';
        const lats = []; const lons = []; const touch = [];
        const push = (lat, lon) => {
            const n = lats.length;
            if (n && lats[n - 1] === lat && lons[n - 1] === lon) return;
            lats.push(lat); lons.push(lon);
        };
        // The server places a MeshCore sender, or nobody does: it leaves out a
        // position the packet cannot have come from (a joke position, say),
        // and such a sender is neither drawn from there nor lit.
        let si = senderIdx(p);
        const fl = Number(p.from_lat); const fo = Number(p.from_lon);
        if (p.from_lat != null && okCoord(fl, fo)) push(fl, fo);
        else if (backend === 'meshcore') si = -1;
        else if (si >= 0) push(nodes[si].lat, nodes[si].lon);
        if (si >= 0) touch.push(si);
        for (const h of p.hops || []) {
            const lat = Number(h.lat); const lon = Number(h.lon);
            if (h.lat == null || !okCoord(lat, lon)) continue;
            push(lat, lon);
            // prefer the server-resolved node id (v4 API); fall back to matching by name
            let hi;
            if (typeof h.node_id === 'string' && h.node_id) {
                hi = byId.get(h.node_id);
                if (hi === undefined && h.node_id.startsWith('mc:')) hi = byKey12.get(h.node_id.slice(3, 15).toLowerCase());
            }
            if (hi === undefined && h.name) hi = byName.get(h.name);
            if (hi !== undefined) touch.push(hi);
        }
        const hm = home[backend];
        if (hm !== null && lats.length) { push(nodes[hm].lat, nodes[hm].lon); touch.push(hm); }

        const n = lats.length;
        let mx = null; let my = null; let cum = null;
        if (n) {
            mx = new Float64Array(n); my = new Float64Array(n);
            for (let i = 0; i < n; i++) { mx[i] = mercX(lons[i]); my[i] = mercY(lats[i]); }
            if (n > 1) {
                cum = new Float64Array(n);
                let total = 0;
                for (let i = 1; i < n; i++) { total += Math.hypot(mx[i] - mx[i - 1], my[i] - my[i - 1]); cum[i] = total; }
                if (total > 0) for (let i = 1; i < n; i++) cum[i] /= total;
                else for (let i = 1; i < n; i++) cum[i] = i / (n - 1);
            }
        }
        packets.push({ id: p.id ?? null, t: d.getTime(), backend, mx, my, cum, touch, caption: captionFor(p, ctx, si >= 0 ? nodes[si].name : '') });
    }
    packets.sort((a, b) => a.t - b.t);

    const times = new Float64Array(packets.length);
    let animatable = 0;
    for (let i = 0; i < packets.length; i++) {
        const p = packets[i];
        times[i] = p.t;
        if (p.mx) animatable++;
        for (const ni of p.touch) {
            const node = nodes[ni];
            node.hits++;
            if (p.t < node.firstT) node.firstT = p.t;
        }
    }

    const heardOrder = [];
    for (let i = 0; i < nodes.length; i++) if (nodes[i].firstT !== Infinity) heardOrder.push(i);
    heardOrder.sort((a, b) => nodes[a].firstT - nodes[b].firstT);
    const heardT = new Float64Array(heardOrder.length);
    for (let i = 0; i < heardOrder.length; i++) heardT[i] = nodes[heardOrder[i]].firstT;

    const s = ctx.time.parseTs(data.start); const e = ctx.time.parseTs(data.end);
    let startMs = s ? s.getTime() : (times.length ? times[0] : Date.now() - 3600e3);
    let endMs = e ? e.getTime() : (times.length ? times[times.length - 1] : Date.now());
    if (!(endMs > startMs)) endMs = startMs + 1000;

    return {
        startMs, endMs, truncated: !!data.truncated,
        nodes, packets, times, heardOrder: Int32Array.from(heardOrder), heardT, animatable,
    };
}

/**
 * Bounds worth framing: where the window's activity actually is. Uses hit-weighted
 * 8th–92nd percentiles on each axis, so one far-away relay (or a hash-collision
 * outlier) does not zoom the film out to a continent.
 * @returns {[[number, number], [number, number]] | null}  [[south, west], [north, east]]
 */
export function focusBounds(prep) {
    let pool = prep.nodes.filter((n) => n.hits > 0);
    let weight = (n) => n.hits;
    if (!pool.length) {
        if (!prep.nodes.length) return null;
        pool = prep.nodes; weight = () => 1;
    }
    const total = pool.reduce((sum, n) => sum + weight(n), 0);
    const quantile = (key, q) => {
        const sorted = pool.slice().sort((a, b) => a[key] - b[key]);
        let acc = 0;
        for (const n of sorted) { acc += weight(n); if (acc >= total * q) return n[key]; }
        return sorted[sorted.length - 1][key];
    };
    let s = quantile('lat', 0.08); let n = quantile('lat', 0.92);
    let w = quantile('lon', 0.08); let e = quantile('lon', 0.92);
    // never frame tighter than roughly a town
    const minSpan = 0.08;
    if (n - s < minSpan) { const m = (n + s) / 2; s = m - minSpan / 2; n = m + minSpan / 2; }
    if (e - w < minSpan * 1.6) { const m = (e + w) / 2; w = m - minSpan * 0.8; e = m + minSpan * 0.8; }
    return [[s, w], [n, e]];
}
