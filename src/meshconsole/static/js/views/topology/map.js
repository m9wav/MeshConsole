/* Topology → Map: the nodes with a known position on a Leaflet canvas map,
 * grid-clustered at low zoom, with volume-weighted links between repeaters and
 * live packet trails from the event stream.
 *
 * A node not heard for as long as the node list leaves it out for (30 days
 * unless the station says otherwise) is not drawn here either; this station's
 * own radios always are.
 *
 * Hash params (all optional): ll=<lat>,<lon>  z=<zoom>  net=meshtastic|meshcore
 *                             age=1h|24h|7d   links=0   sel=<node id> */
import { haversineKm, validCoord, maxKmForCount, prefersReducedMotion, graphIdToNodeId, el } from './util.js';

const CLUSTER_R = 52;           // px: nodes closer than this to a group's seed join it
const CLUSTER_OFF_ZOOM = 13;    // from here on every node is drawn on its own
const MAX_LINKS = 60;
const TRAIL_MS = 2400;
const MAX_TRAILS = 12;
const RELOAD_MS = 60000;
const AGES = { '1h': 3600e3, '24h': 86400e3, '7d': 7 * 86400e3 };

let ctx;
let root;
let tools;
let L;
let map;
let renderer;       // one canvas for links + nodes (stacked canvases would swallow each other's clicks)
let fxRenderer;     // non-interactive canvas for live trails
let linkLayer;
let nodeLayer;
let clusterLayer;
let fxLayer;
let popup;
let cleanups = [];
let els = {};
let dead = true;

let allNodes = [];              // every node drawn: a valid position, and heard within the period nodes are listed for
let byId = new Map();
let graph = { nodes: [], links: [] };
let links = [];                 // drawable links: {a, b, count, km, trunk, norm, line}
let neighbours = new Map();     // node id -> Set(node id) over drawn links
let markers = new Map();        // node id -> circleMarker currently on the map
let filters = { net: '', age: '', links: true };
let selected = null;
let pendingSel = null;          // selection requested by the hash before data arrived
let loadedAt = 0;
let loading = false;
let viewKey = '';               // last ll/z we wrote to (or read from) the hash
let colors = {};
let trails = [];
let trailRaf = 0;
let resizeObs = null;

/* ── helpers ───────────────────────────────────────────────────────────── */

function tsMs(value) {
    if (!value) return 0;
    const d = ctx.time.parseTs(value);
    const ms = d instanceof Date ? d.getTime() : Number(d);
    return Number.isFinite(ms) ? ms : 0;
}

function readColors() {
    const t = ctx.tokens();
    colors = { mt: t.mt, mc: t.mc, accent: t.accent, ring: t.surface1, text3: t.text3, ok: t.ok };
}

function passes(n) {
    if (filters.net && n.backend !== filters.net) return false;
    if (filters.age && (!n.ts || Date.now() - n.ts > AGES[filters.age])) return false;
    return true;
}

function visibleNodes() {
    return allNodes.filter(passes);
}

function showOverlay(content) {
    if (!els.overlay) return;
    els.overlay.hidden = !content;
    if (content) ctx.setHTML(els.overlay, content);
    else els.overlay.replaceChildren();
}

function loadingBlock() {
    return ctx.html`<div class="state tp-loading" role="status"><span class="skeleton" style="width:180px"></span>
        <span class="skeleton" style="width:120px"></span><p>Loading the mesh map…</p></div>`;
}

/* ── tooltips / popup content: DOM nodes only, text via textContent ────── */

function nodeTip(n) {
    const box = el('div', 'tp-tip');
    box.append(el('strong', '', n.name + (n.isLocal ? ' (this station)' : '')));
    const sub = el('span', 'tp-tip-sub', `${n.backend === 'meshcore' ? 'MeshCore' : 'Meshtastic'}${n.ts ? ' · heard ' + ctx.time.agoLong(n.lastSeen) : ''}`);
    box.append(sub);
    return box;
}

function linkTip(l) {
    const box = el('div', 'tp-tip');
    const a = byId.get(l.a);
    const b = byId.get(l.b);
    box.append(el('strong', '', `${a ? a.name : l.a} ↔ ${b ? b.name : l.b}`));
    box.append(el('span', 'tp-tip-sub', `${Number(l.count).toLocaleString()} observations · ${Math.round(l.km)} km`));
    return box;
}

function popupContent(n) {
    const box = el('div', 'tp-pop');
    const head = el('div', 'tp-pop-head');
    const badge = el('span', `badge ${n.backend === 'meshcore' ? 'badge-mc' : 'badge-mt'}`, n.backend === 'meshcore' ? 'MC' : 'MT');
    head.append(badge, el('strong', 'tp-pop-name', n.name));
    box.append(head);

    const state = ctx.nodeState(n.lastSeen);
    const meta = el('div', 'tp-pop-meta');
    const dot = el('span', `dot ${state === 'online' ? 'dot-ok' : state === 'stale' ? 'dot-warn' : ''}`);
    meta.append(dot, el('span', '', n.ts ? `Heard ${ctx.time.agoLong(n.lastSeen)}` : 'Last heard unknown'));
    if (n.isLocal) meta.append(el('span', 'badge badge-accent', 'This station'));
    box.append(meta);

    box.append(el('div', 'tp-pop-coord mono', `${n.lat.toFixed(5)}, ${n.lon.toFixed(5)}`));
    const nb = neighbours.get(n.id);
    if (nb && nb.size) box.append(el('div', 'tp-pop-links', `${nb.size} mapped link${nb.size === 1 ? '' : 's'} highlighted`));

    const actions = el('div', 'tp-pop-actions');
    const open = el('button', 'btn btn-sm btn-primary', 'Open node');
    open.type = 'button';
    open.addEventListener('click', () => ctx.openNode(n.id, n.name));
    const zoom = el('button', 'btn btn-sm', 'Zoom here');
    zoom.type = 'button';
    zoom.addEventListener('click', () => map && map.flyTo([n.lat, n.lon], Math.max(map.getZoom(), 13), { duration: prefersReducedMotion() ? 0 : 0.8 }));
    actions.append(open, zoom);
    box.append(actions);
    return box;
}

/* ── links ─────────────────────────────────────────────────────────────── */

function buildLinks() {
    links = [];
    neighbours = new Map();
    if (!filters.links) return;
    const vis = new Set(visibleNodes().map((n) => n.id));

    // Resolve graph ids (bare key prefixes) to map nodes: by id first, by unique name second.
    const nameIndex = new Map();
    for (const n of allNodes) {
        const k = n.name.toLowerCase();
        nameIndex.set(k, nameIndex.has(k) ? null : n);
    }
    const resolve = new Map();
    for (const g of graph.nodes || []) {
        const nid = graphIdToNodeId(g.id);
        let n = nid ? byId.get(nid) : null;
        if (!n && Array.isArray(g.pubkeys)) {
            for (const pk of g.pubkeys) {
                const cand = byId.get(graphIdToNodeId(pk));
                if (cand) { n = cand; break; }
            }
        }
        if (!n && g.name && !String(g.name).startsWith('h:')) n = nameIndex.get(String(g.name).toLowerCase()) || null;
        if (n) resolve.set(g.id, n);
    }

    const seen = new Set();
    const out = [];
    for (const l of graph.links || []) {
        const sid = typeof l.source === 'object' ? l.source.id : l.source;
        const tid = typeof l.target === 'object' ? l.target.id : l.target;
        const a = resolve.get(sid);
        const b = resolve.get(tid);
        if (!a || !b || a === b || !vis.has(a.id) || !vis.has(b.id)) continue;
        const key = a.id < b.id ? `${a.id}|${b.id}` : `${b.id}|${a.id}`;
        if (seen.has(key)) continue;
        const km = haversineKm([a.lat, a.lon], [b.lat, b.lon]);
        const count = Number(l.count) || 1;
        if (km > maxKmForCount(count)) continue;
        seen.add(key);
        out.push({ a: a.id, b: b.id, count, km });
    }
    out.sort((x, y) => y.count - x.count);
    links = out.slice(0, MAX_LINKS);
    if (!links.length) return;
    const maxLog = Math.log(links[0].count + 1) || 1;
    const trunkFloor = links[Math.floor(links.length * 0.2)].count;
    for (const l of links) {
        l.norm = Math.log(l.count + 1) / maxLog;
        l.trunk = l.count >= trunkFloor;
        if (!neighbours.has(l.a)) neighbours.set(l.a, new Set());
        if (!neighbours.has(l.b)) neighbours.set(l.b, new Set());
        neighbours.get(l.a).add(l.b);
        neighbours.get(l.b).add(l.a);
    }
}

function linkStyle(l) {
    const hot = selected && (l.a === selected || l.b === selected);
    const dim = selected && !hot;
    const weight = l.trunk ? 2 + l.norm * 3 : 1 + l.norm * 2;
    const opacity = l.trunk ? 0.45 + l.norm * 0.4 : 0.22 + l.norm * 0.3;
    return {
        color: l.trunk ? colors.accent : colors.mc,
        weight: hot ? weight * 1.5 : dim ? 1 : weight,
        opacity: hot ? 0.95 : dim ? 0.07 : opacity,
    };
}

function renderLinks() {
    if (!map) return;
    linkLayer.clearLayers();
    for (const l of links) {
        const a = byId.get(l.a);
        const b = byId.get(l.b);
        l.line = L.polyline([[a.lat, a.lon], [b.lat, b.lon]], {
            renderer, lineCap: 'round', smoothFactor: 2, interactive: true, bubblingMouseEvents: false, ...linkStyle(l),
        });
        l.line.bindTooltip(() => linkTip(l), { sticky: true, direction: 'top', className: 'tp-tooltip', opacity: 1 });
        linkLayer.addLayer(l.line);
    }
}

function restyleLinks() {
    for (const l of links) if (l.line) l.line.setStyle(linkStyle(l));
}

/* ── nodes + clusters ──────────────────────────────────────────────────── */

function nodeStyle(n) {
    const state = ctx.nodeState(n.lastSeen);
    const base = state === 'online' ? 0.95 : state === 'stale' ? 0.7 : 0.4;
    const isSel = selected === n.id;
    const linked = selected && neighbours.get(selected) && neighbours.get(selected).has(n.id);
    const dim = selected && !isSel && !linked;
    const fill = n.backend === 'meshcore' ? colors.mc : colors.mt;
    return {
        radius: isSel ? 9 : n.isLocal ? 8 : 6,
        fillColor: fill,
        fillOpacity: dim ? 0.14 : base,
        color: isSel || n.isLocal ? colors.accent : colors.ring,
        weight: isSel ? 3 : n.isLocal ? 2.5 : 1.5,
        opacity: dim ? 0.25 : 1,
    };
}

function makeMarker(n) {
    const m = L.circleMarker([n.lat, n.lon], { renderer, bubblingMouseEvents: false, ...nodeStyle(n) });
    m.bindTooltip(() => nodeTip(n), { direction: 'top', offset: [0, -6], className: 'tp-tooltip', opacity: 1 });
    m.on('click', () => select(n.id, { fromMap: true }));
    return m;
}

function clusterIcon(count, mix) {
    const size = count >= 100 ? 42 : count >= 20 ? 36 : count >= 5 ? 31 : 27;
    // The only interpolations are a number and one of three fixed class names.
    return L.divIcon({
        className: '',
        html: `<div class="tp-cluster tp-cluster-${mix}" style="width:${size}px;height:${size}px"><span>${count > 999 ? '999+' : count}</span></div>`,
        iconSize: [size, size],
        iconAnchor: [size / 2, size / 2],
    });
}

function renderNodes() {
    if (!map) return;
    nodeLayer.clearLayers();
    clusterLayer.clearLayers();
    markers = new Map();

    const vis = visibleNodes();
    const zoom = map.getZoom();
    const bounds = map.getBounds().pad(0.25);
    const inView = vis.filter((n) => bounds.contains([n.lat, n.lon]));
    const cluster = zoom < CLUSTER_OFF_ZOOM && inView.length > 40;

    const singles = [];
    let groups = 0;
    if (!cluster) {
        singles.push(...inView);
    } else {
        // Greedy distance clustering on projected pixels (a spatial hash keeps it O(n)):
        // the most recently heard node seeds a group and absorbs everything within CLUSTER_R.
        const pts = [];
        for (const n of inView) {
            if (n.isLocal || n.id === selected) { singles.push(n); continue; }
            const p = map.project([n.lat, n.lon], zoom);
            pts.push({ n, x: p.x, y: p.y });
        }
        pts.sort((a, b) => b.n.ts - a.n.ts);
        const grid = new Map();
        const clusters = [];
        const r2 = CLUSTER_R * CLUSTER_R;
        for (const pt of pts) {
            const cx = Math.floor(pt.x / CLUSTER_R);
            const cy = Math.floor(pt.y / CLUSTER_R);
            let home = null;
            for (let dx = -1; dx <= 1 && !home; dx++) {
                for (let dy = -1; dy <= 1 && !home; dy++) {
                    const bucket = grid.get(`${cx + dx}:${cy + dy}`);
                    if (!bucket) continue;
                    for (const c of bucket) {
                        const ddx = c.x - pt.x;
                        const ddy = c.y - pt.y;
                        if (ddx * ddx + ddy * ddy <= r2) { home = c; break; }
                    }
                }
            }
            if (home) { home.members.push(pt.n); continue; }
            const c = { x: pt.x, y: pt.y, members: [pt.n] };
            clusters.push(c);
            const key = `${cx}:${cy}`;
            if (!grid.has(key)) grid.set(key, []);
            grid.get(key).push(c);
        }
        for (const c of clusters) {
            const members = c.members;
            if (members.length === 1) { singles.push(members[0]); continue; }
            groups++;
            let lat = 0;
            let lon = 0;
            let mc = 0;
            for (const n of members) { lat += n.lat; lon += n.lon; if (n.backend === 'meshcore') mc++; }
            const mix = mc === members.length ? 'mc' : mc === 0 ? 'mt' : 'mix';
            const marker = L.marker([lat / members.length, lon / members.length], {
                icon: clusterIcon(members.length, mix), keyboard: true, riseOnHover: true, bubblingMouseEvents: false,
                title: `${members.length} nodes — activate to zoom in`,
                alt: `${members.length} nodes`,
            });
            marker.on('click', () => {
                const b = L.latLngBounds(members.map((n) => [n.lat, n.lon]));
                map.flyToBounds(b, { padding: [60, 60], maxZoom: Math.min(zoom + 3, 15), duration: prefersReducedMotion() ? 0 : 0.6 });
            });
            clusterLayer.addLayer(marker);
        }
    }

    // Oldest first so the most recently heard nodes are drawn on top.
    singles.sort((a, b) => a.ts - b.ts);
    for (const n of singles) {
        const m = makeMarker(n);
        markers.set(n.id, m);
        nodeLayer.addLayer(m);
    }
    const sel = selected && markers.get(selected);
    if (sel) sel.bringToFront();

    if (els.count) {
        const total = vis.length;
        const text = `${total.toLocaleString()} node${total === 1 ? '' : 's'}`
            + (links.length ? ` · ${links.length} link${links.length === 1 ? '' : 's'}` : '')
            + (groups ? ' · grouped' : '');
        els.count.textContent = text;
    }
}

function restyleNodes() {
    for (const [id, m] of markers) {
        const n = byId.get(id);
        if (!n) continue;
        const s = nodeStyle(n);
        m.setStyle(s);
        m.setRadius(s.radius);
    }
    const sel = selected && markers.get(selected);
    if (sel) sel.bringToFront();
}

/* ── selection ─────────────────────────────────────────────────────────── */

function select(id, { fromMap = false, fly = false, silent = false } = {}) {
    const n = id ? byId.get(id) : null;
    if (!n) { clearSelection(); return; }
    const was = selected;
    selected = n.id;
    if (!markers.has(n.id) || was !== n.id) renderNodes(); // pull it out of any cluster
    restyleLinks();
    restyleNodes();
    if (popup) { popup.off('remove'); map.closePopup(popup); }
    popup = L.popup({ className: 'tp-popup', offset: [0, -6], autoPan: fromMap, closeButton: true, maxWidth: 280, minWidth: 200 })
        .setLatLng([n.lat, n.lon])
        .setContent(popupContent(n));
    // Deferred: Leaflet closes the popup on 'preclick', and re-rendering markers in the
    // middle of that click would swallow the click on whatever was pressed.
    const mine = popup;
    popup.on('remove', () => setTimeout(() => { if (popup === mine) { popup = null; clearSelection(); } }, 0));
    popup.openOn(map);
    if (fly) map.flyTo([n.lat, n.lon], Math.max(map.getZoom(), 12), { duration: prefersReducedMotion() ? 0 : 0.9 });
    if (!silent) writeHash({ sel: n.id });
}

function clearSelection() {
    if (!selected) return;
    selected = null;
    if (popup) { popup.off('remove'); map.closePopup(popup); popup = null; }
    restyleLinks();
    renderNodes();
    writeHash({ sel: '' });
}

/* ── hash state ────────────────────────────────────────────────────────── */

function currentViewKey() {
    const c = map.getCenter();
    return `${c.lat.toFixed(4)},${c.lng.toFixed(4)}@${map.getZoom()}`;
}

function writeHash(partial) {
    if (dead || ctx.router.route.path !== 'topology') return;
    ctx.router.update(partial, { replace: true });
}

const writeView = () => {
    if (dead || !map) return;
    const key = currentViewKey();
    if (key === viewKey) return;
    viewKey = key;
    const c = map.getCenter();
    writeHash({ ll: `${c.lat.toFixed(4)},${c.lng.toFixed(4)}`, z: String(map.getZoom()) });
};

function parseView(params) {
    const m = /^(-?\d+(?:\.\d+)?),(-?\d+(?:\.\d+)?)$/.exec(params.ll || '');
    const z = parseInt(params.z, 10);
    if (!m || !Number.isFinite(z)) return null;
    const lat = Number(m[1]);
    const lon = Number(m[2]);
    if (!validCoord(lat, lon)) return null;
    return { lat, lon, z: Math.min(19, Math.max(2, z)) };
}

/* ── view helpers ──────────────────────────────────────────────────────── */

function fitAll({ animate = true } = {}) {
    const vis = visibleNodes();
    if (!vis.length || !map) return;
    let bounds;
    if (vis.length > 8) {
        // 5th–95th percentile so a handful of far-flung nodes don't zoom everything out.
        const lats = vis.map((n) => n.lat).sort((a, b) => a - b);
        const lons = vis.map((n) => n.lon).sort((a, b) => a - b);
        const q = (arr, p) => arr[Math.min(arr.length - 1, Math.floor(arr.length * p))];
        bounds = L.latLngBounds([q(lats, 0.05), q(lons, 0.05)], [q(lats, 0.95), q(lons, 0.95)]);
    } else {
        bounds = L.latLngBounds(vis.map((n) => [n.lat, n.lon]));
    }
    const opts = { padding: [48, 48], maxZoom: 11 };
    if (animate && !prefersReducedMotion()) map.flyToBounds(bounds, { ...opts, duration: 0.8 });
    else map.fitBounds(bounds, { ...opts, animate: false });
}

function goHome() {
    const local = allNodes.filter((n) => n.isLocal);
    if (!local.length) {
        ctx.toast.info('No position is known for this station yet — showing the whole mesh instead.');
        fitAll();
        return;
    }
    if (local.length === 1) map.flyTo([local[0].lat, local[0].lon], 11, { duration: prefersReducedMotion() ? 0 : 0.9 });
    else map.flyToBounds(L.latLngBounds(local.map((n) => [n.lat, n.lon])), { padding: [80, 80], maxZoom: 11, duration: prefersReducedMotion() ? 0 : 0.9 });
}

/* ── live trails ───────────────────────────────────────────────────────── */

function removeTrail(t) {
    fxLayer.removeLayer(t.halo);
    fxLayer.removeLayer(t.line);
    fxLayer.removeLayer(t.head);
}

function tickTrails() {
    trailRaf = 0;
    if (dead || !map) return;
    const now = performance.now();
    const keep = [];
    for (const t of trails) {
        const frac = (now - t.start) / TRAIL_MS;
        if (frac >= 1) { removeTrail(t); continue; }
        if (!t.still) {
            const fade = frac < 0.25 ? 1 : 1 - (frac - 0.25) / 0.75;
            t.halo.setStyle({ opacity: 0.2 * fade });
            t.line.setStyle({ opacity: 0.95 * fade });
            t.head.setStyle({ opacity: fade, fillOpacity: fade });
        }
        keep.push(t);
    }
    trails = keep;
    if (trails.length) trailRaf = requestAnimationFrame(tickTrails);
}

function addTrail(evt) {
    if (dead || !map || document.hidden) return;
    const pts = (Array.isArray(evt && evt.trail) ? evt.trail : [])
        .map((h) => [Number(h.lat), Number(h.lon)])
        .filter((p) => validCoord(p[0], p[1]));
    if (pts.length < 2) return;
    while (trails.length >= MAX_TRAILS) removeTrail(trails.shift());
    const color = colors.ok;
    const common = { renderer: fxRenderer, interactive: false, lineCap: 'round', lineJoin: 'round', color };
    const t = {
        halo: L.polyline(pts, { ...common, weight: 12, opacity: 0.2 }),
        line: L.polyline(pts, { ...common, weight: 3, opacity: 0.95 }),
        head: L.circleMarker(pts[pts.length - 1], { renderer: fxRenderer, interactive: false, radius: 6, color: colors.ring, weight: 2, fillColor: color, fillOpacity: 1 }),
        start: performance.now(),
        still: prefersReducedMotion(),   // reduced motion: show, hold, remove — no fading animation
    };
    fxLayer.addLayer(t.halo);
    fxLayer.addLayer(t.line);
    fxLayer.addLayer(t.head);
    trails.push(t);
    if (!trailRaf) trailRaf = requestAnimationFrame(tickTrails);
}

/* ── data ──────────────────────────────────────────────────────────────── */

let positioned = 0;             // nodes the server gave a position for, drawn or not

function ingest(mapData, graphData) {
    const list = Array.isArray(mapData && mapData.nodes) ? mapData.nodes : [];
    allNodes = [];
    byId = new Map();
    positioned = 0;
    for (const raw of list) {
        const lat = Number(raw.lat);
        const lon = Number(raw.lon);
        const id = raw.id === null || raw.id === undefined ? '' : String(raw.id);
        if (!id || !validCoord(lat, lon) || byId.has(id)) continue;
        positioned++;
        // When a node was last heard is the node list's answer, which counts every packet of
        // its own; the time that came with the position stands where it is the newer.
        const known = ctx.nodes.get(id);
        const heard = known && tsMs(known.lastSeen) > tsMs(raw.last_seen) ? known.lastSeen : raw.last_seen || null;
        const isLocal = !!raw.is_local;
        if (!isLocal && !ctx.nodes.isListed(heard)) continue;
        const n = {
            id, lat, lon,
            name: String(raw.name || id),
            backend: raw.backend === 'meshcore' ? 'meshcore' : 'meshtastic',
            lastSeen: heard,
            ts: tsMs(heard),
            isLocal,
        };
        allNodes.push(n);
        byId.set(id, n);
    }
    if (graphData) graph = { nodes: graphData.nodes || [], links: graphData.links || [] };
    syncAges();
}

/** "Any time" reaches as far back as nodes are drawn for, and says so; a choice no shorter than that adds nothing. */
function syncAges() {
    if (!els.age) return;
    const days = ctx.nodes.hideAfterDays;
    for (const opt of els.age.options) {
        if (!opt.value) opt.textContent = days ? `Last ${days} day${days === 1 ? '' : 's'}` : 'Heard any time';
        else opt.hidden = opt.disabled = !!days && AGES[opt.value] >= days * 86400e3 && opt.value !== filters.age;
    }
}

function redraw() {
    buildLinks();
    renderLinks();
    renderNodes();
    if (root) root.dataset.ready = String(Date.now());
}

async function load({ initial = false } = {}) {
    if (loading || dead) return;
    loading = true;
    if (initial) showOverlay(loadingBlock());
    if (els.refresh) els.refresh.setAttribute('aria-busy', 'true');
    try {
        // Nodes paint as soon as they arrive; the (slower) link query fills in afterwards.
        const linksReq = ctx.api.get('/mesh-graph', { params: { max_nodes: 200, min_count: 2 }, stream: 'topo-map-links' })
            .catch((e) => (ctx.api.isAbort(e) ? null : { nodes: [], links: [] }));
        // The node list comes too: it says when each node was last heard, and how long a silent one is drawn for.
        const [mapData] = await Promise.all([
            ctx.api.get('/network-map-data', { stream: 'topo-map' }),
            ctx.nodes.load().catch(() => []),
        ]);
        const graphData = graph;
        linksReq.then((g) => {
            if (dead || !g || !map) return;
            graph = { nodes: g.nodes || [], links: g.links || [] };
            if (allNodes.length) redraw();
        });
        if (dead) return;
        ingest(mapData, graphData);
        loadedAt = Date.now();
        if (selected && !byId.has(selected)) { selected = null; if (popup) { popup.off('remove'); map.closePopup(popup); popup = null; } }
        if (!allNodes.length) {
            redraw();
            const days = ctx.nodes.hideAfterDays;
            showOverlay(ctx.ui.emptyState(positioned && days
                ? { icon: 'map-pin', title: `No node with a position heard in the last ${days} day${days === 1 ? '' : 's'}`,
                    text: 'A node is drawn again as soon as a radio hears it.' }
                : { icon: 'map-pin', title: 'No positions yet',
                    text: 'Nodes appear here once they report a location — Meshtastic position packets or MeshCore adverts with coordinates.' }));
            return;
        }
        showOverlay(null);
        if (initial && !viewKey) fitAll({ animate: false });
        redraw();
        if (pendingSel) {
            const id = pendingSel;
            pendingSel = null;
            if (byId.has(id)) select(id, { silent: true });
        }
    } catch (e) {
        if (ctx.api.isAbort(e) || dead) return;
        if (!allNodes.length) showOverlay(ctx.ui.errorState({ title: 'Could not load the map', text: e.message }));
        else ctx.toast.warn(e.message, { title: 'Map refresh failed' });
    } finally {
        loading = false;
        if (els.refresh) els.refresh.removeAttribute('aria-busy');
    }
}

/* ── UI wiring ─────────────────────────────────────────────────────────── */

function syncToolbar() {
    if (!els.net) return;
    els.net.value = filters.net;
    els.age.value = filters.age;
    els.links.setAttribute('aria-pressed', filters.links ? 'true' : 'false');
}

function buildToolbar() {
    ctx.setHTML(tools, ctx.html`
        <label class="input-wrap tp-search">${ctx.icon('search')}
            <input class="input" type="search" placeholder="Find a node on the map…" aria-label="Find a node on the map" data-search>
        </label>
        <select class="select" aria-label="Network" data-net>
            <option value="">All networks</option>
            <option value="meshtastic">Meshtastic</option>
            <option value="meshcore">MeshCore</option>
        </select>
        <select class="select" aria-label="Last heard" data-age>
            <option value="">Heard any time</option>
            <option value="1h">Last hour</option>
            <option value="24h">Last 24 hours</option>
            <option value="7d">Last 7 days</option>
        </select>
        <button type="button" class="btn" aria-pressed="true" data-links data-tip="Show the busiest links between repeaters">${ctx.icon('route')}<span>Links</span></button>
        <span class="grow"></span>
        <span class="tp-count faint num" data-count aria-live="polite"></span>
        <button type="button" class="btn btn-icon" data-refresh aria-label="Reload map data" data-tip="Reload map data">${ctx.icon('refresh-cw')}</button>`);
    els.search = tools.querySelector('[data-search]');
    els.net = tools.querySelector('[data-net]');
    els.age = tools.querySelector('[data-age]');
    els.links = tools.querySelector('[data-links]');
    els.count = tools.querySelector('[data-count]');
    els.refresh = tools.querySelector('[data-refresh]');

    const onNet = () => writeHash({ net: els.net.value });
    const onAge = () => writeHash({ age: els.age.value });
    els.net.addEventListener('change', onNet);
    els.age.addEventListener('change', onAge);
    cleanups.push(
        () => els.net && els.net.removeEventListener('change', onNet),
        () => els.age && els.age.removeEventListener('change', onAge),
        ctx.on(tools, 'click', '[data-links]', () => writeHash({ links: filters.links ? '0' : '' })),
        ctx.on(tools, 'click', '[data-refresh]', () => load()),
        ctx.attachNodePicker(els.search, {
            onPick: (n) => {
                els.search.value = '';
                if (!byId.has(n.id)) {
                    ctx.toast.info(`${n.name} has not reported a position, so it is not on the map.`);
                    return;
                }
                const target = byId.get(n.id);
                if (!passes(target)) { filters.net = ''; filters.age = ''; writeHash({ net: '', age: '' }); syncToolbar(); redraw(); }
                select(n.id, { fly: true });
            },
        }),
    );
}

function buildStage() {
    ctx.setHTML(root, ctx.html`
        <div class="tp-map" data-map role="application" aria-label="Mesh map. Use the search box above to find a node by name."></div>
        <div class="tp-ctl" role="group" aria-label="Map controls">
            <button type="button" class="btn btn-icon" data-zoom="1" aria-label="Zoom in" data-tip="Zoom in">${ctx.icon('plus')}</button>
            <button type="button" class="btn btn-icon" data-zoom="-1" aria-label="Zoom out" data-tip="Zoom out">${ctx.icon('minus')}</button>
            <button type="button" class="btn btn-icon" data-home aria-label="Go to this station" data-tip="Go to this station">${ctx.icon('crosshair')}</button>
            <button type="button" class="btn btn-icon" data-fit aria-label="Fit the whole mesh" data-tip="Fit the whole mesh">${ctx.icon('maximize-2')}</button>
        </div>
        <div class="tp-legend" data-legend>
            <button type="button" class="tp-legend-toggle" aria-expanded="true" data-legend-toggle>${ctx.icon('layers')}<span>Legend</span></button>
            <ul class="tp-legend-list">
                <li><span class="tp-key tp-key-mt"></span>Meshtastic</li>
                <li><span class="tp-key tp-key-mc"></span>MeshCore</li>
                <li><span class="tp-key tp-key-local"></span>This station</li>
                <li><span class="tp-key tp-key-cluster">9</span>Group of nodes</li>
                <li><span class="tp-key tp-key-trunk"></span>Trunk link</li>
                <li><span class="tp-key tp-key-link"></span>Link</li>
                <li><span class="tp-key tp-key-live"></span>Live packet</li>
            </ul>
        </div>
        <div class="tp-overlay" data-overlay hidden></div>`);
    els.map = root.querySelector('[data-map]');
    els.overlay = root.querySelector('[data-overlay]');
    els.legend = root.querySelector('[data-legend]');
    const mobile = typeof matchMedia === 'function' && matchMedia('(max-width: 860px)').matches;
    setLegend(!mobile);
    cleanups.push(
        ctx.on(root, 'click', '[data-zoom]', (e, b) => map && (Number(b.dataset.zoom) > 0 ? map.zoomIn() : map.zoomOut())),
        ctx.on(root, 'click', '[data-home]', () => map && goHome()),
        ctx.on(root, 'click', '[data-fit]', () => map && fitAll()),
        ctx.on(root, 'click', '[data-legend-toggle]', () => setLegend(els.legend.dataset.open !== 'true')),
        ctx.on(root, 'click', '[data-overlay] [data-retry]', () => load({ initial: true })),
    );
}

function setLegend(open) {
    els.legend.dataset.open = open ? 'true' : 'false';
    els.legend.querySelector('[data-legend-toggle]').setAttribute('aria-expanded', open ? 'true' : 'false');
}

function applyParams(params) {
    const next = {
        net: params.net === 'meshtastic' || params.net === 'meshcore' ? params.net : '',
        age: AGES[params.age] ? params.age : '',
        links: params.links !== '0',
    };
    const changed = next.net !== filters.net || next.age !== filters.age || next.links !== filters.links;
    filters = next;
    syncToolbar();
    return changed;
}

async function start(params) {
    showOverlay(loadingBlock());
    try {
        L = await ctx.loadLeaflet();
    } catch (e) {
        if (!dead) showOverlay(ctx.ui.errorState({ title: 'The map library could not be loaded', text: e.message }));
        return;
    }
    if (dead || !els.map || !els.map.isConnected) return;

    const view = parseView(params);
    map = L.map(els.map, {
        zoomControl: false, attributionControl: true, preferCanvas: true, worldCopyJump: true,
        minZoom: 2, maxZoom: 19, zoomSnap: 0.5, wheelPxPerZoomLevel: 90,
    }).setView(view ? [view.lat, view.lon] : [53.5, -2.5], view ? view.z : 6);
    if (view) viewKey = currentViewKey();
    ctx.addBaseLayer(L, map);

    map.createPane('tpFx');
    map.getPane('tpFx').style.zIndex = 450;
    map.getPane('tpFx').style.pointerEvents = 'none';
    renderer = L.canvas({ padding: 0.3, tolerance: 8 });
    fxRenderer = L.canvas({ pane: 'tpFx', padding: 0.3 });
    linkLayer = L.layerGroup().addTo(map);
    nodeLayer = L.layerGroup().addTo(map);
    clusterLayer = L.layerGroup().addTo(map);
    fxLayer = L.layerGroup().addTo(map);

    const debouncedView = ctx.debounce(writeView, 350);
    map.on('moveend zoomend', () => { renderNodes(); debouncedView(); });
    map.on('click', () => { if (selected) setTimeout(() => { if (!dead && map) clearSelection(); }, 0); });
    cleanups.push(() => debouncedView.cancel && debouncedView.cancel());

    if (typeof ResizeObserver === 'function') {
        resizeObs = new ResizeObserver(() => { if (map) map.invalidateSize({ pan: false }); });
        resizeObs.observe(els.map);
    }
    if (params.sel) pendingSel = String(params.sel);
    await load({ initial: true });
}

/* ── sub-view interface ────────────────────────────────────────────────── */

export default {
    mount(el_, c, host) {
        ctx = c;
        root = el_;
        tools = (host && host.tools) || document.createElement('div');
        dead = false;
        cleanups = [];
        els = {};
        allNodes = [];
        byId = new Map();
        links = [];
        neighbours = new Map();
        markers = new Map();
        graph = { nodes: [], links: [] };
        filters = { net: '', age: '', links: true };
        selected = null;
        pendingSel = null;
        loadedAt = 0;
        loading = false;
        viewKey = '';
        trails = [];
        map = null;
        readColors();
        buildToolbar();
        buildStage();
        cleanups.push(ctx.bus.on('theme', () => {
            readColors();
            if (map) { renderLinks(); renderNodes(); }
        }));
        this.started = false;
    },

    onRoute(params = {}) {
        const changed = applyParams(params);
        if (!this.started) {
            this.started = true;
            start(params);
            return;
        }
        if (!map) return;
        if (changed) redraw();
        const view = parseView(params);
        if (view) {
            const key = `${view.lat.toFixed(4)},${view.lon.toFixed(4)}@${view.z}`;
            if (key !== viewKey && key !== currentViewKey()) {
                viewKey = key;
                map.setView([view.lat, view.lon], view.z, { animate: false });
            }
        }
        const sel = params.sel ? String(params.sel) : null;
        if (sel !== selected) {
            if (sel && byId.has(sel)) select(sel, { silent: true });
            else if (!sel && selected) { selected = null; if (popup) { popup.off('remove'); map.closePopup(popup); popup = null; } restyleLinks(); renderNodes(); }
        }
    },

    onRefresh() {
        if (!dead && map && !document.hidden && Date.now() - loadedAt > RELOAD_MS) load();
    },

    onPacketEvent(evt) {
        if (map && evt && evt.trail) addTrail(evt);
    },

    unmount() {
        dead = true;
        ctx.api.cancel('topo-map');
        ctx.api.cancel('topo-map-links');
        if (trailRaf) cancelAnimationFrame(trailRaf);
        trailRaf = 0;
        trails = [];
        if (resizeObs) { resizeObs.disconnect(); resizeObs = null; }
        cleanups.forEach((c) => { try { c(); } catch (e) { /* already gone */ } });
        cleanups = [];
        if (map) { map.off(); map.remove(); map = null; }
        popup = null;
        markers = new Map();
        links = [];
        allNodes = [];
        byId = new Map();
        els = {};
        if (tools) tools.replaceChildren();
        tools = null;
        root = null;
    },
};
