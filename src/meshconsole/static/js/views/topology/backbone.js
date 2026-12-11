/* Topology → Backbone: the trunks that carry the mesh's traffic, and how busy
 * each one is.
 *
 * A trunk is two repeaters seen handing packets to each other, or a repeater
 * and this station. The server counts a packet on a trunk only when both ends
 * are named (see /api/backbone), so everything drawn here is known, not
 * guessed. Live events carry the trunks each arriving packet crossed: those
 * travel the map as pulses and tick the figures up.
 *
 * Hash params (both optional): win=1h|6h|24h   n=20|40|80 */
import { validCoord, prefersReducedMotion, fmtCount, el } from './util.js';

const WINDOWS = { '1h': 1, '6h': 6, '24h': 24 };
const COUNTS = ['20', '40', '80'];
const RELOAD_MS = 60000;
const PULSE_MS = 900;           // one pulse crossing one trunk
const STAGGER_MS = 260;         // between the trunks of one packet, in travel order
const RING_MS = 650;            // the ring where a pulse lands
const MAX_FX = 90;
const LABEL_ZOOM = 6.5;         // further out than this the map names nobody
const LONG_KM = 150;            // past this a trunk is drawn as doubtful: see longNote()
const BINS = 30;                // the live strip: 30 bars of 10 seconds
const BIN_MS = 10000;
const SVG_NS = 'http://www.w3.org/2000/svg';

let ctx;
let root;
let tools;
let L;
let map;
let renderer;       // SVG: trunks and repeaters (the flow along a trunk is a CSS animation)
let fxRenderer;     // canvas, not interactive: pulses
let trunkLayer;
let flowLayer;
let nodeLayer;
let labelLayer;
let fxLayer;
let popup;
let els = {};
let cleanups = [];
let dead = true;

let opts = { win: '24h', n: '40' };
let data = null;
let station = null;
let nodes = new Map();          // id -> {id, name, lat, lon, packets, last, norm}
let trunks = [];                // busiest first
let byPair = new Map();         // "a|b" (sorted) -> trunk
let hot = null;                 // trunk under the pointer or focused in the list
let loadedAt = 0;
let loading = false;
let fitted = false;
let colors = {};
let fx = [];
let fxRaf = 0;
let resizeObs = null;
let clock = 0;
let retry = 0;
let bins = [];
let binAt = 0;
let lastMinute = [];            // when each recent hand-off arrived

/* ── helpers ───────────────────────────────────────────────────────────── */

const pairKey = (a, b) => (a < b ? `${a}|${b}` : `${b}|${a}`);
const hours = () => WINDOWS[opts.win] || 24;
const windowText = () => (hours() === 1 ? 'the last hour' : `the last ${hours()} hours`);
const whole = (n) => Number(n || 0).toLocaleString();
const canOperate = () => {
    const a = ctx.store.get('auth') || {};
    return !!a.known && (!a.required || !!a.authenticated);
};

function readColors() {
    const t = ctx.tokens();
    colors = { trunk: t.accent, flow: t.text, node: t.mc, ring: t.surface1, pulse: t.ok };
}

function showOverlay(content) {
    if (!els.overlay) return;
    els.overlay.hidden = !content;
    if (content) ctx.setHTML(els.overlay, content);
    else els.overlay.replaceChildren();
}

function rateText(packets) {
    const r = packets / hours();
    return `${r >= 10 ? Math.round(r).toLocaleString() : r.toFixed(1)} an hour`;
}

/** A small trend line. `series` is counts, oldest first. */
function spark(series, cls) {
    const svg = document.createElementNS(SVG_NS, 'svg');
    svg.setAttribute('viewBox', '0 0 100 24');
    svg.setAttribute('preserveAspectRatio', 'none');
    svg.setAttribute('class', `bb-spark ${cls || ''}`);
    svg.setAttribute('aria-hidden', 'true');
    const values = Array.isArray(series) && series.length ? series.map((v) => Number(v) || 0) : [0];
    const max = Math.max(1, ...values);
    const pts = values.map((v, i) => `${(values.length > 1 ? i / (values.length - 1) : 0.5) * 100},${(22 - (v / max) * 20).toFixed(1)}`);
    const area = document.createElementNS(SVG_NS, 'polygon');
    area.setAttribute('class', 'bb-spark-area');
    area.setAttribute('points', `0,24 ${pts.join(' ')} 100,24`);
    const line = document.createElementNS(SVG_NS, 'polyline');
    line.setAttribute('class', 'bb-spark-line');
    line.setAttribute('points', pts.join(' '));
    svg.append(area, line);
    return svg;
}

/* ── tooltips and the trunk card: DOM nodes only, text via textContent ─── */

function bothWays(t) {
    return t.ba * 3 >= t.ab;        // a quarter or more of it goes the other way
}

function trunkTitle(t) {
    return `${t.from.name} ${bothWays(t) ? '⇄' : '→'} ${t.to.name}`;
}

/** Radio links this long are rare: say what else such a trunk may be. */
function longNote(t) {
    return `${Math.round(t.km)} km is long for a radio link. This may be a link carried over the internet, a repeater that gives the wrong position, or two repeaters whose keys begin alike.`;
}

function trunkTip(t) {
    const box = el('div', 'tp-tip');
    box.append(el('strong', '', trunkTitle(t)));
    box.append(el('span', 'tp-tip-sub', `${whole(t.packets)} packets in ${windowText()} · ${Math.round(t.km)} km${t.long ? ' (long for a radio link)' : ''}`));
    return box;
}

function nodeTip(n) {
    const box = el('div', 'tp-tip');
    box.append(el('strong', '', n.name));
    const passed = n.packets ? `passed on ${whole(n.packets)} packets in ${windowText()}` : 'a repeater on a busy trunk';
    box.append(el('span', 'tp-tip-sub', n.isStation ? 'This station' : passed));
    return box;
}

function trunkCard(t) {
    const box = el('div', 'tp-pop bb-pop');
    box.append(el('strong', 'tp-pop-name', trunkTitle(t)));
    const facts = el('dl', 'bb-facts');
    const fact = (label, value) => { facts.append(el('dt', '', label), el('dd', 'num', value)); };
    fact('Packets', `${whole(t.packets)} in ${windowText()}`);
    fact('Rate', rateText(t.packets));
    if (t.ba) fact('Each way', `${whole(t.ab)} towards ${t.to.name}, ${whole(t.ba)} back`);
    fact('Distance', `${t.km >= 10 ? Math.round(t.km) : Number(t.km).toFixed(1)} km`);
    if (t.last) fact('Last packet', ctx.time.agoLong(t.last));
    box.append(facts, spark(t.series, 'bb-pop-spark'));
    if (t.long) box.append(el('p', 'bb-pop-note', longNote(t)));
    const actions = el('div', 'tp-pop-actions');
    for (const end of [t.from, t.to]) {
        if (!end.id) continue;
        const open = el('button', 'btn btn-sm', `Open ${end.name}`);
        open.type = 'button';
        open.addEventListener('click', () => ctx.openNode(end.id, end.name));
        actions.append(open);
    }
    box.append(actions);
    return box;
}

/* ── drawing ───────────────────────────────────────────────────────────── */

function trunkStyle(t) {
    const dim = hot && hot !== t;
    const weight = t.long ? Math.min(3, 2 + 8 * t.norm) : 2 + 8 * t.norm;
    return {
        color: colors.trunk,
        weight: hot === t ? weight + 2 : weight,
        opacity: dim ? 0.12 : hot === t ? 1 : t.long ? 0.45 : 0.34 + 0.5 * t.norm,
        dashArray: t.long ? '2 9' : null,
    };
}

function restyle() {
    for (const t of trunks) {
        if (t.line) t.line.setStyle(trunkStyle(t));
        if (t.flow) t.flow.setStyle({ opacity: hot && hot !== t ? 0.1 : 0.85 });
        if (t.row) t.row.classList.toggle('is-hot', hot === t);
    }
}

function setHot(t) {
    if (hot === t) return;
    hot = t;
    restyle();
}

function openTrunk(t, { fly = false } = {}) {
    if (!map || !t) return;
    const mid = [(t.from.lat + t.to.lat) / 2, (t.from.lon + t.to.lon) / 2];
    if (popup) map.closePopup(popup);
    popup = L.popup({ className: 'tp-popup', autoPan: !fly, closeButton: true, maxWidth: 300, minWidth: 220 })
        .setLatLng(mid).setContent(trunkCard(t));
    if (fly) {
        map.flyToBounds(L.latLngBounds([[t.from.lat, t.from.lon], [t.to.lat, t.to.lon]]),
            { ...fitPadding(), maxZoom: 12, duration: prefersReducedMotion() ? 0 : 0.8 });
    }
    popup.openOn(map);
}

function draw() {
    if (!map) return;
    for (const layer of [trunkLayer, flowLayer, nodeLayer, labelLayer]) layer.clearLayers();
    const still = prefersReducedMotion();

    // Thin trunks first, so the busy ones lie on top of them.
    for (const t of [...trunks].reverse()) {
        const line = [[t.from.lat, t.from.lon], [t.to.lat, t.to.lon]];
        t.line = L.polyline(line, { renderer, lineCap: 'round', bubblingMouseEvents: false, ...trunkStyle(t) });
        t.line.bindTooltip(() => trunkTip(t), { sticky: true, direction: 'top', className: 'tp-tooltip', opacity: 1 });
        t.line.on('click', () => openTrunk(t));
        t.line.on('mouseover', () => setHot(t));
        t.line.on('mouseout', () => setHot(null));
        trunkLayer.addLayer(t.line);
        t.flow = null;
        if (!still && !t.long) {
            // Dots that drift the way the traffic goes, faster on a busier trunk.
            const speed = t.norm > 0.66 ? 3 : t.norm > 0.33 ? 2 : 1;
            t.flow = L.polyline(line, {
                renderer, interactive: false, className: `bb-flow bb-flow-${speed}`, color: colors.flow,
                weight: Math.max(1.5, (2 + 8 * t.norm) * 0.3), opacity: 0.85, dashArray: '1 15', lineCap: 'round',
            });
            flowLayer.addLayer(t.flow);
        }
    }

    for (const n of nodes.values()) {
        const radius = 5 + 6 * n.norm;
        n.radius = radius;
        n.marker = L.circleMarker([n.lat, n.lon], {
            renderer, bubblingMouseEvents: false, radius, className: 'bb-node',
            fillColor: colors.node, fillOpacity: 0.95, color: colors.ring, weight: 2,
        });
        n.marker.bindTooltip(() => nodeTip(n), { direction: 'top', offset: [0, -radius], className: 'tp-tooltip', opacity: 1 });
        n.marker.on('click', () => ctx.openNode(n.id, n.name));
        nodeLayer.addLayer(n.marker);
    }

    if (station) {
        const pin = L.marker([station.lat, station.lon], {
            icon: L.divIcon({ className: '', html: '<div class="bb-station"><span></span></div>', iconSize: [28, 28], iconAnchor: [14, 14] }),
            keyboard: false, zIndexOffset: 500,
        });
        pin.bindTooltip(() => nodeTip(station), { direction: 'top', offset: [0, -12], className: 'tp-tooltip', opacity: 1 });
        if (station.id) pin.on('click', () => ctx.openNode(station.id, station.name));
        nodeLayer.addLayer(pin);
    }
    layoutLabels();
    if (root) root.dataset.ready = String(Date.now());
}

/** Name the busiest repeaters on the map, as many as fit without lying on top of each other. */
function layoutLabels() {
    if (!map || !labelLayer) return;
    labelLayer.clearLayers();
    const zoom = map.getZoom();
    if (zoom < LABEL_ZOOM) return;
    const most = zoom >= 10 ? 40 : zoom >= 8.5 ? 22 : 12;
    const ranked = [...nodes.values()].sort((a, b) => b.packets - a.packets);
    if (station) ranked.unshift(station);
    const taken = [];
    for (const n of ranked) {
        if (taken.length >= most) break;
        const at = map.latLngToContainerPoint([n.lat, n.lon]);
        const gap = (n.isStation ? 14 : n.radius) + 2;
        const box = { x1: at.x + gap, x2: at.x + gap + Math.min(180, 16 + 6.4 * n.name.length), y1: at.y - 11, y2: at.y + 11 };
        if (taken.some((b) => box.x1 < b.x2 && box.x2 > b.x1 && box.y1 < b.y2 && box.y2 > b.y1)) continue;
        taken.push(box);
        labelLayer.addLayer(L.tooltip({
            permanent: true, direction: 'right', offset: [gap, 0], interactive: false, opacity: 1,
            className: n.isStation ? 'bb-label bb-label-station' : 'bb-label',
        }).setLatLng([n.lat, n.lon]).setContent(el('span', '', n.name)));
    }
}

function fitPadding() {
    // Keep clear of the panel: beside the map on a wide screen, over its foot on a narrow one.
    const wide = root.clientWidth > 860;
    const open = els.panel && els.panel.dataset.open === 'true';
    return {
        paddingTopLeft: [wide && open ? els.panel.offsetWidth + 24 : 40, 40],
        paddingBottomRight: [56, wide || !els.panel ? 40 : els.panel.offsetHeight + 32],
    };
}

function fitAll({ animate = true } = {}) {
    if (!map) return;
    // Frame the busier part: one far-off trunk should not shrink everything else to a dot.
    const core = trunks.filter((t) => !t.long).slice(0, Math.max(12, Math.ceil(trunks.length * 0.6)));
    const ends = new Set((core.length ? core : trunks).flatMap((t) => [t.from, t.to]));
    const points = [...ends].map((n) => [n.lat, n.lon]);
    if (station) points.push([station.lat, station.lon]);
    if (!points.length) return;
    map.invalidateSize({ pan: false });         // the toolbar may have changed the map's height since it was made
    const bounds = L.latLngBounds(points);
    const o = { ...fitPadding(), maxZoom: 12 };
    if (animate && !prefersReducedMotion()) map.flyToBounds(bounds, { ...o, duration: 0.8 });
    else map.fitBounds(bounds, { ...o, animate: false });
}

/* ── the panel ─────────────────────────────────────────────────────────── */

function renderPanel() {
    if (!els.list || !data) return;
    els.window.textContent = windowText();
    els.total.textContent = whole(data.packets);
    els.totalSpark.replaceChildren(spark(data.series, 'bb-total-spark'));

    els.list.replaceChildren();
    const max = trunks.length ? Math.max(...trunks.map((t) => t.packets)) : 1;
    trunks.forEach((t, i) => {
        const row = el('button', t.long ? 'bb-row is-long' : 'bb-row');
        row.type = 'button';
        row.dataset.trunk = String(i);
        const names = el('span', 'bb-row-names');
        names.append(el('span', 'bb-row-name', t.from.name), el('span', 'bb-row-arrow', bothWays(t) ? '⇄' : '→'), el('span', 'bb-row-name', t.to.name));
        t.countEl = el('span', 'bb-row-count num', fmtCount(t.packets));
        const bar = el('span', 'bb-row-bar');
        const fill = el('span');
        fill.style.width = `${Math.max(2, Math.round((100 * t.packets) / max))}%`;
        bar.append(fill);
        row.append(el('span', 'bb-row-rank num', i + 1), names, spark(t.series, 'bb-row-spark'), t.countEl, bar);
        row.setAttribute('aria-label', `${trunkTitle(t)}: ${whole(t.packets)} packets in ${windowText()}`);
        t.row = row;
        const li = el('li');
        li.append(row);
        els.list.append(li);
    });

    const notes = [];
    if (trunks.length < data.active) notes.push(`Showing the ${trunks.length} busiest of ${whole(data.active)} trunks that carried traffic.`);
    if (data.unplaced) notes.push(`${whole(data.unplaced)} busy ${data.unplaced === 1 ? 'trunk has' : 'trunks have'} a repeater that has given no position, so ${data.unplaced === 1 ? 'it is' : 'they are'} not drawn.`);
    // How the station is set up is the operator's business alone.
    if (data.at_station && !station && canOperate()) {
        notes.push(`${whole(data.at_station)} ${data.at_station === 1 ? 'trunk ends' : 'trunks end'} at this station, which has no position. Give it one under [Station] in config.ini to draw ${data.at_station === 1 ? 'it' : 'them'}.`);
    }
    els.note.replaceChildren(...notes.map((text) => el('p', '', text)));
    els.note.hidden = !notes.length;
    if (els.count) els.count.textContent = trunks.length ? `${trunks.length} trunk${trunks.length === 1 ? '' : 's'} · ${nodes.size} repeater${nodes.size === 1 ? '' : 's'}` : '';
}

function renderLive() {
    if (!els.rate) return;
    const now = Date.now();
    lastMinute = lastMinute.filter((at) => now - at < 60000);
    els.rate.textContent = whole(lastMinute.length);
    while (now - binAt >= BIN_MS) { bins.push(0); bins.shift(); binAt += BIN_MS; }
    const max = Math.max(4, ...bins);
    els.bars.forEach((bar, i) => { bar.style.height = `${Math.max(4, Math.round((100 * bins[i]) / max))}%`; bar.classList.toggle('is-on', bins[i] > 0); });
    if (els.live) els.live.dataset.busy = lastMinute.length ? 'true' : 'false';
}

function setPanel(open) {
    els.panel.dataset.open = open ? 'true' : 'false';
    els.toggle.setAttribute('aria-expanded', open ? 'true' : 'false');
}

/* ── live traffic ──────────────────────────────────────────────────────── */

function removeFx(f) {
    for (const layer of f.layers) fxLayer.removeLayer(layer);
}

function tickFx() {
    fxRaf = 0;
    if (dead || !map) return;
    const now = performance.now();
    const keep = [];
    for (const f of fx) {
        const frac = (now - f.start) / f.ms;
        if (frac < 0) { keep.push(f); continue; }
        if (frac >= 1) {
            removeFx(f);
            if (f.kind === 'pulse') ring(f.to);
            continue;
        }
        if (f.kind === 'pulse') {
            const e = frac < 0.5 ? 2 * frac * frac : 1 - ((-2 * frac + 2) ** 2) / 2;      // ease in and out
            const at = [f.from[0] + (f.to[0] - f.from[0]) * e, f.from[1] + (f.to[1] - f.from[1]) * e];
            if (!f.shown) { f.layers.forEach((l) => fxLayer.addLayer(l)); f.shown = true; }
            f.layers.forEach((l) => l.setLatLng(at));
        } else {
            f.layers[0].setRadius(5 + 13 * frac);
            f.layers[0].setStyle({ opacity: 0.9 * (1 - frac) });
        }
        keep.push(f);
    }
    fx = keep;
    if (fx.length) fxRaf = requestAnimationFrame(tickFx);
}

function addFx(f) {
    while (fx.length >= MAX_FX) removeFx(fx.shift());
    fx.push(f);
    if (!fxRaf) fxRaf = requestAnimationFrame(tickFx);
}

function ring(at) {
    const circle = L.circleMarker(at, { renderer: fxRenderer, interactive: false, radius: 5, color: colors.pulse, weight: 2, opacity: 0.9, fill: false });
    fxLayer.addLayer(circle);
    addFx({ kind: 'ring', layers: [circle], start: performance.now(), ms: RING_MS, shown: true });
}

function pulse(t, forward, delay) {
    const a = [t.from.lat, t.from.lon];
    const b = [t.to.lat, t.to.lon];
    const common = { renderer: fxRenderer, interactive: false, stroke: false, fillColor: colors.pulse };
    addFx({
        kind: 'pulse', from: forward ? a : b, to: forward ? b : a, start: performance.now() + delay, ms: PULSE_MS, shown: false,
        layers: [L.circleMarker(a, { ...common, radius: 10, fillOpacity: 0.22 }), L.circleMarker(a, { ...common, radius: 4.5, fillOpacity: 1 })],
    });
}

function flash(t) {
    if (!t.row) return;
    t.row.classList.remove('is-live');
    void t.row.offsetWidth;                 // restart the animation
    t.row.classList.add('is-live');
}

/** A packet has just crossed these trunks: `steps` is [[from id, to id], …] in travel order. */
function arrive(steps) {
    const now = Date.now();
    const still = prefersReducedMotion();
    let drawn = 0;
    for (const step of steps) {
        if (!Array.isArray(step) || step.length !== 2) continue;
        lastMinute.push(now);
        bins[bins.length - 1] += 1;
        const t = byPair.get(pairKey(String(step[0]), String(step[1])));
        if (!t) continue;
        const forward = String(step[0]) === t.a;
        t.packets += 1;
        if (forward) t.ab += 1; else t.ba += 1;
        if (t.countEl) t.countEl.textContent = fmtCount(t.packets);
        flash(t);
        if (!document.hidden && !still) pulse(t, forward, drawn * STAGGER_MS);
        drawn += 1;
    }
    renderLive();
}

/* ── data ──────────────────────────────────────────────────────────────── */

function ingest(d) {
    data = d || {};
    nodes = new Map();
    for (const raw of data.nodes || []) {
        const lat = Number(raw.lat);
        const lon = Number(raw.lon);
        const id = String(raw.id || '');
        if (!id || !validCoord(lat, lon)) continue;
        nodes.set(id, { id, lat, lon, name: String(raw.name || id), packets: Number(raw.packets) || 0, last: raw.last || null, norm: 0 });
    }
    const s = data.station;
    station = s && validCoord(Number(s.lat), Number(s.lon))
        ? { id: s.id ? String(s.id) : '', lat: Number(s.lat), lon: Number(s.lon), name: String(s.name || 'This station'), isStation: true }
        : null;

    trunks = [];
    byPair = new Map();
    for (const raw of data.trunks || []) {
        const from = nodes.get(String(raw.a));
        const to = raw.b === 'station' ? station : nodes.get(String(raw.b));
        if (!from || !to || from === to) continue;
        const t = {
            a: String(raw.a), b: String(raw.b), from, to,
            ab: Number(raw.ab) || 0, ba: Number(raw.ba) || 0, packets: Number(raw.packets) || 0,
            km: Number(raw.km) || 0, last: raw.last || null, series: Array.isArray(raw.series) ? raw.series : [], norm: 0,
        };
        t.long = t.km > LONG_KM;
        trunks.push(t);
        byPair.set(pairKey(t.a, t.b), t);
    }
    trunks.sort((x, y) => y.packets - x.packets);
    const top = trunks.length ? trunks[0].packets || 1 : 1;
    for (const t of trunks) t.norm = Math.sqrt(t.packets / top);
    const busiest = Math.max(1, ...[...nodes.values()].map((n) => n.packets));
    for (const n of nodes.values()) n.norm = Math.sqrt(n.packets / busiest);
    hot = null;
}

async function load({ initial = false } = {}) {
    if (loading || dead) return;
    loading = true;
    const asked = `${opts.win}|${opts.n}`;
    clearTimeout(retry);
    if (initial) showOverlay(ctx.html`<div class="state tp-loading" role="status"><span class="skeleton" style="width:180px"></span>
        <span class="skeleton" style="width:120px"></span><p>Loading the backbone…</p></div>`);
    if (els.refresh) els.refresh.setAttribute('aria-busy', 'true');
    try {
        const d = await ctx.api.get('/api/backbone', { params: { hours: hours(), limit: opts.n }, stream: 'topo-backbone' });
        if (dead) return;
        ingest(d);
        loadedAt = Date.now();
        renderPanel();
        draw();
        if (!trunks.length) {
            const reading = !data.ready;
            showOverlay(ctx.ui.emptyState({
                icon: 'activity',
                title: reading ? 'Reading the last day of traffic…' : 'No trunks to draw yet',
                text: reading
                    ? 'This takes a minute after a restart. The map fills in by itself.'
                    : 'A trunk appears once packets have been seen passing between two repeaters that have both given a position.',
            }));
            if (reading) retry = setTimeout(() => load(), 8000);
            return;
        }
        showOverlay(null);
        if (!fitted) { fitted = true; fitAll({ animate: false }); }
        if (!data.ready) retry = setTimeout(() => load(), 15000);    // history is still being read
    } catch (e) {
        if (ctx.api.isAbort(e) || dead) return;
        if (!trunks.length) showOverlay(ctx.ui.errorState({ title: 'Could not load the backbone', text: e.message }));
        else ctx.toast.warn(e.message, { title: 'Backbone refresh failed' });
    } finally {
        loading = false;
        if (els.refresh) els.refresh.removeAttribute('aria-busy');
        // The period or the number of trunks was changed while this was on its way.
        if (!dead && asked !== `${opts.win}|${opts.n}`) load();
    }
}

/* ── UI wiring ─────────────────────────────────────────────────────────── */

function writeHash(partial) {
    if (dead || ctx.router.route.path !== 'topology') return;
    ctx.router.update(partial, { replace: true });
}

function buildToolbar() {
    ctx.setHTML(tools, ctx.html`
        <select class="select" aria-label="Period" data-win>
            <option value="1h">Last hour</option>
            <option value="6h">Last 6 hours</option>
            <option value="24h">Last 24 hours</option>
        </select>
        <select class="select" aria-label="How many trunks to show" data-n>
            <option value="20">Busiest 20</option>
            <option value="40">Busiest 40</option>
            <option value="80">Busiest 80</option>
        </select>
        <span class="grow"></span>
        <span class="tp-count faint num" data-count aria-live="polite"></span>
        <button type="button" class="btn btn-icon" data-refresh aria-label="Reload the backbone" data-tip="Reload the backbone">${ctx.icon('refresh-cw')}</button>`);
    els.win = tools.querySelector('[data-win]');
    els.n = tools.querySelector('[data-n]');
    els.count = tools.querySelector('[data-count]');
    els.refresh = tools.querySelector('[data-refresh]');
    const onWin = () => writeHash({ win: els.win.value === '24h' ? '' : els.win.value });
    const onN = () => writeHash({ n: els.n.value === '40' ? '' : els.n.value });
    els.win.addEventListener('change', onWin);
    els.n.addEventListener('change', onN);
    cleanups.push(
        () => els.win && els.win.removeEventListener('change', onWin),
        () => els.n && els.n.removeEventListener('change', onN),
        ctx.on(tools, 'click', '[data-refresh]', () => load()),
    );
}

function buildStage() {
    ctx.setHTML(root, ctx.html`
        <div class="tp-map bb-map" data-map role="application" aria-label="Backbone map. The list beside it names every trunk drawn."></div>
        <div class="tp-ctl" role="group" aria-label="Map controls">
            <button type="button" class="btn btn-icon" data-zoom="1" aria-label="Zoom in" data-tip="Zoom in">${ctx.icon('plus')}</button>
            <button type="button" class="btn btn-icon" data-zoom="-1" aria-label="Zoom out" data-tip="Zoom out">${ctx.icon('minus')}</button>
            <button type="button" class="btn btn-icon" data-fit aria-label="Fit the whole backbone" data-tip="Fit the whole backbone">${ctx.icon('maximize-2')}</button>
        </div>
        <section class="bb-panel" data-panel data-open="true" aria-label="Backbone traffic">
            <button type="button" class="bb-panel-toggle" aria-expanded="true" data-panel-toggle>
                ${ctx.icon('activity')}<span>Backbone</span><span class="bb-panel-window" data-window></span>${ctx.icon('chevron-down')}
            </button>
            <div class="bb-panel-body">
                <div class="bb-stats">
                    <div class="bb-stat">
                        <span class="bb-stat-label">Packets heard with a route</span>
                        <strong class="bb-stat-value num" data-total>0</strong>
                        <span data-total-spark></span>
                    </div>
                    <div class="bb-stat bb-live" data-live data-busy="false">
                        <span class="bb-stat-label"><span class="bb-live-dot"></span>Live</span>
                        <strong class="bb-stat-value num" data-rate>0</strong>
                        <span class="bb-stat-unit">hand-offs in the last minute</span>
                        <div class="bb-bars" data-bars aria-hidden="true"></div>
                    </div>
                </div>
                <ol class="bb-list" data-list aria-label="Busiest trunks"></ol>
                <div class="bb-note" data-note hidden></div>
            </div>
        </section>
        <div class="tp-overlay" data-overlay hidden></div>`);
    els.map = root.querySelector('[data-map]');
    els.overlay = root.querySelector('[data-overlay]');
    els.panel = root.querySelector('[data-panel]');
    els.toggle = root.querySelector('[data-panel-toggle]');
    els.window = root.querySelector('[data-window]');
    els.total = root.querySelector('[data-total]');
    els.totalSpark = root.querySelector('[data-total-spark]');
    els.live = root.querySelector('[data-live]');
    els.rate = root.querySelector('[data-rate]');
    els.list = root.querySelector('[data-list]');
    els.note = root.querySelector('[data-note]');
    const strip = root.querySelector('[data-bars]');
    els.bars = Array.from({ length: BINS }, () => strip.appendChild(el('span')));
    setPanel(!(typeof matchMedia === 'function' && matchMedia('(max-width: 860px)').matches));

    const trunkOf = (row) => trunks[Number(row.dataset.trunk)] || null;
    cleanups.push(
        ctx.on(root, 'click', '[data-zoom]', (e, b) => map && (Number(b.dataset.zoom) > 0 ? map.zoomIn() : map.zoomOut())),
        ctx.on(root, 'click', '[data-fit]', () => fitAll()),
        ctx.on(root, 'click', '[data-panel-toggle]', () => setPanel(els.panel.dataset.open !== 'true')),
        ctx.on(root, 'click', '.bb-row', (e, row) => openTrunk(trunkOf(row), { fly: true })),
        ctx.on(root, 'mouseover', '.bb-row', (e, row) => { if (!row.contains(e.relatedTarget)) setHot(trunkOf(row)); }),
        ctx.on(root, 'focusin', '.bb-row', (e, row) => setHot(trunkOf(row))),
        ctx.on(root, 'mouseout', '.bb-row', (e, row) => { if (!row.contains(e.relatedTarget)) setHot(null); }),
        ctx.on(root, 'focusout', '.bb-row', () => setHot(null)),
        ctx.on(root, 'click', '[data-overlay] [data-retry]', () => load({ initial: true })),
    );
}

function applyParams(params) {
    const next = { win: WINDOWS[params.win] ? params.win : '24h', n: COUNTS.includes(params.n) ? params.n : '40' };
    const changed = next.win !== opts.win || next.n !== opts.n;
    opts = next;
    if (els.win) { els.win.value = opts.win; els.n.value = opts.n; }
    return changed;
}

async function start() {
    showOverlay(ctx.html`<div class="state tp-loading" role="status"><span class="skeleton" style="width:180px"></span><p>Loading the backbone…</p></div>`);
    try {
        L = await ctx.loadLeaflet();
    } catch (e) {
        if (!dead) showOverlay(ctx.ui.errorState({ title: 'The map library could not be loaded', text: e.message }));
        return;
    }
    if (dead || !els.map || !els.map.isConnected) return;

    map = L.map(els.map, {
        zoomControl: false, attributionControl: true, worldCopyJump: true,
        minZoom: 2, maxZoom: 19, zoomSnap: 0.5, wheelPxPerZoomLevel: 90,
    }).setView([53.5, -2.5], 6);
    ctx.addBaseLayer(L, map);
    map.createPane('bbFx');
    map.getPane('bbFx').style.zIndex = 450;
    map.getPane('bbFx').style.pointerEvents = 'none';
    renderer = L.svg({ padding: 0.3 });
    fxRenderer = L.canvas({ pane: 'bbFx', padding: 0.3 });
    trunkLayer = L.layerGroup().addTo(map);
    flowLayer = L.layerGroup().addTo(map);
    nodeLayer = L.layerGroup().addTo(map);
    labelLayer = L.layerGroup().addTo(map);
    fxLayer = L.layerGroup().addTo(map);
    map.on('zoomend', layoutLabels);
    map.on('popupclose', () => { popup = null; });

    if (typeof ResizeObserver === 'function') {
        resizeObs = new ResizeObserver(() => { if (map) map.invalidateSize({ pan: false }); });
        resizeObs.observe(els.map);
    }
    binAt = Date.now();
    clock = setInterval(renderLive, 2000);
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
        opts = { win: '24h', n: '40' };
        data = null;
        station = null;
        nodes = new Map();
        trunks = [];
        byPair = new Map();
        hot = null;
        loadedAt = 0;
        loading = false;
        fitted = false;
        fx = [];
        bins = new Array(BINS).fill(0);
        lastMinute = [];
        map = null;
        popup = null;
        readColors();
        buildToolbar();
        buildStage();
        cleanups.push(
            ctx.bus.on('theme', () => { readColors(); draw(); }),
            ctx.store.subscribe('auth', () => renderPanel()),
        );
        this.started = false;
    },

    onRoute(params = {}) {
        const changed = applyParams(params);
        if (!this.started) {
            this.started = true;
            start();
            return;
        }
        if (map && changed) {
            if (popup) map.closePopup(popup);       // its figures are for the period just left
            load();
        }
    },

    onRefresh() {
        if (!dead && map && !document.hidden && Date.now() - loadedAt > RELOAD_MS) load();
    },

    onPacketEvent(evt) {
        if (map && evt && Array.isArray(evt.steps) && evt.steps.length) arrive(evt.steps);
    },

    unmount() {
        dead = true;
        ctx.api.cancel('topo-backbone');
        clearInterval(clock);
        clearTimeout(retry);
        if (fxRaf) cancelAnimationFrame(fxRaf);
        fxRaf = 0;
        fx = [];
        if (resizeObs) { resizeObs.disconnect(); resizeObs = null; }
        cleanups.forEach((c) => { try { c(); } catch (e) { /* already gone */ } });
        cleanups = [];
        if (map) { map.off(); map.remove(); map = null; }
        popup = null;
        trunks = [];
        nodes = new Map();
        byPair = new Map();
        data = null;
        els = {};
        if (tools) tools.replaceChildren();
        tools = null;
        root = null;
    },
};
