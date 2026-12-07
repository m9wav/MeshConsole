/* Topology → Graph: force-directed view of the learned MeshCore adjacency
 * graph, drawn on a canvas (smooth at a few hundred nodes, crisp on HiDPI).
 *
 * Hash params (all optional): n=<max nodes>  focus=<graph node id>  hops=1..4
 *                             dev=<device id>,<device id>
 *
 * Click/tap a node to select it (neighbours highlighted, details card with
 * "Open node"); double-click or the card's button focuses its neighbourhood. */
import { prefersReducedMotion, graphIdToNodeId, nodeIdToGraphId, fmtCount, el, withAlpha } from './util.js';

const N_MIN = 20;
const N_MAX = 300;
const N_DEFAULT = 80;
const RELOAD_MS = 60000;

let ctx;
let root;
let tools;
let d3;
let cleanups = [];
let els = {};
let dead = true;

let canvas;
let g2d;
let width = 0;
let height = 0;
let dpr = 1;
let zoom;
let transform = null;
let sim = null;
let resizeObs = null;

let data = null;                // last response
let nodes = [];
let links = [];
let byId = new Map();
let adj = new Map();            // id -> Set(neighbour id)
let maxConn = 1;
let maxLog = 1;
let minLog = 0;
let hubFloor = 1;           // connections needed for an always-on label
let positions = new Map();      // id -> {x, y} kept across reloads so the layout stays put
let params = { n: N_DEFAULT, focus: '', hops: 2, dev: [] };
let paramKey = null;
let hover = null;
let selected = null;
let pendingSelect = null;
let drag = null;
let userMoved = false;          // the user has panned/zoomed: stop auto-fitting
let fitPending = false;
let loadedAt = 0;
let loading = false;
let colors = {};
let rafDraw = 0;

/* ── helpers ───────────────────────────────────────────────────────────── */

function readColors() {
    const t = ctx.tokens();
    colors = {
        bg: t.bg, ring: t.surface1, text: t.text, text2: t.text2, text3: t.text3, border: t.borderStrong,
        accent: t.accent, mc: t.mc, mcFar: withAlpha(t.mc, 0.45), warn: t.warn, info: t.info, ok: t.ok, fontUi: t.fontUi || 'sans-serif',
    };
}

function radius(n) {
    return 5 + 15 * Math.sqrt(Math.max(0, n.connections || 0) / maxConn);
}

function linkNorm(l) {
    const span = maxLog - minLog;
    return span > 0 ? (Math.log((l.count || 1) + 1) - minLog) / span : 0.5;
}

function hopOf(n) {
    const hd = data && data.hop_distances;
    return hd && hd[n.id] !== undefined ? Number(hd[n.id]) : null;
}

function nodeColor(n) {
    if (n.is_local) return colors.accent;
    const hop = hopOf(n);
    if (hop !== null) {
        if (hop === 0) return colors.accent;
        if (hop === 1) return colors.mc;
        if (hop === 2) return colors.mcFar;
        return colors.text3;
    }
    if (n.confidence >= 0.7) return colors.mc;
    if (n.confidence > 0) return colors.warn;
    return colors.text3;
}

function labelOf(n) {
    const name = String(n.name || '');
    if (!name || name === n.id) return n.hash ? `#${n.hash}` : String(n.id).slice(0, 6);
    return name;
}

function showOverlay(content) {
    if (!els.overlay) return;
    els.overlay.hidden = !content;
    if (content) ctx.setHTML(els.overlay, content);
    else els.overlay.replaceChildren();
    const live = !content;
    [els.ctl, els.legend].forEach((x) => { if (x) x.hidden = !live; });
}

function writeHash(partial) {
    if (dead || ctx.router.route.path !== 'topology') return;
    ctx.router.update(partial, { replace: true });
}

/* ── drawing ───────────────────────────────────────────────────────────── */

function requestDraw() {
    if (rafDraw || dead) return;
    rafDraw = requestAnimationFrame(() => { rafDraw = 0; draw(); });
}

function draw() {
    if (dead || !g2d || !transform) return;
    const t = transform;
    const active = selected || hover;
    const near = active ? adj.get(active.id) : null;
    const isNear = (n) => !active || n === active || (near && near.has(n.id));

    g2d.setTransform(dpr, 0, 0, dpr, 0, 0);
    g2d.clearRect(0, 0, width, height);
    g2d.save();
    g2d.translate(t.x, t.y);
    g2d.scale(t.k, t.k);

    // links
    g2d.lineCap = 'round';
    for (const l of links) {
        const s = l.source;
        const d = l.target;
        if (typeof s !== 'object' || typeof d !== 'object') continue;
        const norm = linkNorm(l);
        const hot = active && (s === active || d === active);
        const alpha = active ? (hot ? 0.9 : 0.04) : 0.1 + norm * 0.42;
        g2d.strokeStyle = withAlpha(hot ? colors.accent : colors.text2, alpha);
        g2d.lineWidth = (hot ? 1.5 : 1) * (0.6 + norm * 2.6);
        g2d.beginPath();
        g2d.moveTo(s.x, s.y);
        g2d.lineTo(d.x, d.y);
        g2d.stroke();
    }

    // nodes
    for (const n of nodes) {
        const r = radius(n) * (n === active ? 1.25 : 1);
        const on = isNear(n);
        g2d.globalAlpha = on ? 1 : 0.16;
        g2d.beginPath();
        g2d.arc(n.x, n.y, r, 0, Math.PI * 2);
        g2d.fillStyle = colors.bg;          // opaque base so tinted fills never show links through
        g2d.fill();
        g2d.fillStyle = nodeColor(n);
        g2d.fill();
        const special = n.is_local || hopOf(n) === 0;
        g2d.lineWidth = (n === active ? 3 : special ? 2.5 : 1.5) / Math.max(0.6, Math.min(t.k, 1.5));
        g2d.strokeStyle = n === active ? colors.text : special ? colors.text : colors.ring;
        g2d.stroke();
    }
    g2d.globalAlpha = 1;
    g2d.restore();

    // labels in screen space so they stay crisp and a constant size
    g2d.font = `500 11px ${colors.fontUi}`;
    g2d.textAlign = 'center';
    g2d.textBaseline = 'bottom';
    g2d.lineJoin = 'round';
    g2d.lineWidth = 3;
    g2d.strokeStyle = withAlpha(colors.bg, 0.85);
    const showAll = t.k >= 1.5 || nodes.length <= 40;
    for (const n of nodes) {
        const hub = n.connections >= hubFloor || n.is_local || hopOf(n) === 0;
        const want = active ? isNear(n) : (hub || showAll);
        if (!want) continue;
        const x = t.x + n.x * t.k;
        const y = t.y + n.y * t.k - radius(n) * t.k * (n === active ? 1.25 : 1) - 4;
        if (x < -80 || x > width + 80 || y < -10 || y > height + 20) continue;
        const text = labelOf(n);
        const label = text.length > 28 ? `${text.slice(0, 27)}…` : text;
        if (n === active) g2d.font = `700 12px ${colors.fontUi}`;
        g2d.strokeText(label, x, y);
        g2d.fillStyle = n === active ? colors.text : colors.text2;
        g2d.fillText(label, x, y);
        if (n === active) g2d.font = `500 11px ${colors.fontUi}`;
    }
}

function resize() {
    if (!canvas || !els.wrap) return;
    const r = els.wrap.getBoundingClientRect();
    const w = Math.max(50, Math.round(r.width));
    const h = Math.max(50, Math.round(r.height));
    const first = !width;
    if (w === width && h === height && !first) return;
    // keep the same graph point in the middle of the view
    if (!first && transform) {
        const t = transform;
        const next = d3.zoomIdentity.translate(t.x + (w - width) / 2, t.y + (h - height) / 2).scale(t.k);
        width = w; height = h;
        applyTransform(next, false);
    } else {
        width = w; height = h;
    }
    dpr = Math.min(window.devicePixelRatio || 1, 2);
    canvas.width = Math.round(width * dpr);
    canvas.height = Math.round(height * dpr);
    canvas.style.width = `${width}px`;
    canvas.style.height = `${height}px`;
    draw();
}

function applyTransform(t, animate) {
    const sel = d3.select(canvas);
    if (animate && !prefersReducedMotion()) sel.transition().duration(450).call(zoom.transform, t);
    else sel.call(zoom.transform, t);
}

function fit(animate = true) {
    if (!nodes.length || !width) return;
    let x0 = Infinity, y0 = Infinity, x1 = -Infinity, y1 = -Infinity;
    for (const n of nodes) {
        const r = radius(n) + 14;
        if (n.x - r < x0) x0 = n.x - r;
        if (n.y - r < y0) y0 = n.y - r;
        if (n.x + r > x1) x1 = n.x + r;
        if (n.y + r > y1) y1 = n.y + r;
    }
    const bw = Math.max(1, x1 - x0);
    const bh = Math.max(1, y1 - y0);
    const k = Math.max(0.15, Math.min(2, 0.92 * Math.min(width / bw, height / bh)));
    const t = d3.zoomIdentity.translate(width / 2 - k * (x0 + bw / 2), height / 2 - k * (y0 + bh / 2)).scale(k);
    applyTransform(t, animate);
}

function centreOn(n, k) {
    const scale = k || Math.max(transform.k, 1.1);
    applyTransform(d3.zoomIdentity.translate(width / 2 - scale * n.x, height / 2 - scale * n.y).scale(scale), true);
}

/* ── hit testing + pointer interaction ─────────────────────────────────── */

function pointerPos(e) {
    const r = canvas.getBoundingClientRect();
    return [e.clientX - r.left, e.clientY - r.top];
}

function hit(px, py, slack = 6) {
    if (!transform) return null;
    const [x, y] = transform.invert([px, py]);
    let best = null;
    let bestD = Infinity;
    for (const n of nodes) {
        const dx = n.x - x;
        const dy = n.y - y;
        const d = Math.sqrt(dx * dx + dy * dy);
        const r = radius(n) + slack / transform.k;
        if (d <= r && d < bestD) { best = n; bestD = d; }
    }
    return best;
}

function setHover(n, e) {
    if (hover !== n) {
        hover = n;
        canvas.style.cursor = n ? 'pointer' : '';
        requestDraw();
    }
    if (!n || !e) { els.hover.hidden = true; return; }
    els.hover.replaceChildren();
    els.hover.append(el('strong', '', labelOf(n)));
    const hop = hopOf(n);
    const bits = [`${n.connections || 0} connection${n.connections === 1 ? '' : 's'}`];
    if (hop !== null) bits.push(hop === 0 ? 'focus' : `${hop} hop${hop === 1 ? '' : 's'} away`);
    else bits.push(`${Math.round((n.confidence || 0) * 100)}% confidence`);
    els.hover.append(el('span', 'tp-tip-sub', bits.join(' · ')));
    els.hover.hidden = false;
    const [px, py] = pointerPos(e);
    const w = els.hover.offsetWidth;
    els.hover.style.left = `${Math.round(Math.min(Math.max(8, px + 14), width - w - 8))}px`;
    els.hover.style.top = `${Math.round(Math.max(8, py - 44))}px`;
}

function onPointerDown(e) {
    if (e.button !== undefined && e.button !== 0) return;
    const [px, py] = pointerPos(e);
    const n = hit(px, py, e.pointerType === 'touch' ? 14 : 6);
    if (!n) return;
    drag = { node: n, id: e.pointerId, sx: px, sy: py, moved: false };
    try { canvas.setPointerCapture(e.pointerId); } catch (err) { /* not capturable */ }
}

function onPointerMove(e) {
    const [px, py] = pointerPos(e);
    if (drag && e.pointerId === drag.id) {
        if (!drag.moved && Math.hypot(px - drag.sx, py - drag.sy) > 4) {
            drag.moved = true;
            els.hover.hidden = true;
            if (sim && !prefersReducedMotion()) sim.alphaTarget(0.25).restart();
        }
        if (drag.moved) {
            const [x, y] = transform.invert([px, py]);
            drag.node.fx = x;
            drag.node.fy = y;
            if (prefersReducedMotion() || !sim) { drag.node.x = x; drag.node.y = y; }
            requestDraw();
        }
        return;
    }
    if (e.pointerType === 'mouse') setHover(hit(px, py), e);
}

function onPointerUp(e) {
    if (!drag || e.pointerId !== drag.id) return;
    const d = drag;
    drag = null;
    try { canvas.releasePointerCapture(e.pointerId); } catch (err) { /* fine */ }
    if (d.moved) {
        d.node.fx = null;
        d.node.fy = null;
        if (sim) sim.alphaTarget(0);
        positions.set(d.node.id, { x: d.node.x, y: d.node.y });
    } else {
        select(selected === d.node ? null : d.node);
    }
}

function onClick(e) {
    const [px, py] = pointerPos(e);
    if (!hit(px, py, 14) && selected) select(null);
}

function onDblClick(e) {
    const [px, py] = pointerPos(e);
    const n = hit(px, py);
    if (n) { e.preventDefault(); focusOn(n.id); }
}

function onKey(e) {
    if (!transform) return;
    const step = 60;
    const sel = d3.select(canvas);
    if (e.key === '+' || e.key === '=') zoom.scaleBy(sel, 1.3);
    else if (e.key === '-' || e.key === '_') zoom.scaleBy(sel, 1 / 1.3);
    else if (e.key === '0') fit();
    else if (e.key === 'ArrowLeft') zoom.translateBy(sel, step / transform.k, 0);
    else if (e.key === 'ArrowRight') zoom.translateBy(sel, -step / transform.k, 0);
    else if (e.key === 'ArrowUp') zoom.translateBy(sel, 0, step / transform.k);
    else if (e.key === 'ArrowDown') zoom.translateBy(sel, 0, -step / transform.k);
    else if (e.key === 'Escape' && selected) select(null);
    else return;
    userMoved = true;
    e.preventDefault();
}

/* ── selection card ────────────────────────────────────────────────────── */

function select(n) {
    selected = n || null;
    if (els.hover) els.hover.hidden = true;
    renderCard();
    requestDraw();
}

function renderCard() {
    const card = els.card;
    if (!card) return;
    card.replaceChildren();
    const n = selected;
    card.hidden = !n;
    if (!n) return;
    const nodeId = graphIdToNodeId(n.id);
    const head = el('div', 'tp-card-head');
    head.append(el('strong', 'tp-card-name', labelOf(n)));
    const close = el('button', 'btn btn-icon btn-sm btn-ghost');
    close.type = 'button';
    close.setAttribute('aria-label', 'Clear selection');
    ctx.setHTML(close, ctx.icon('x'));
    close.addEventListener('click', () => select(null));
    head.append(close);
    card.append(head);
    card.append(el('div', 'tp-card-id mono faint', nodeId || `hash ${n.hash || n.id}`));

    const facts = el('dl', 'tp-card-facts');
    const fact = (k, v) => { facts.append(el('dt', '', k), el('dd', 'num', v)); };
    fact('Connections', String(n.connections || 0));
    const hop = hopOf(n);
    if (hop !== null) fact('Distance', hop === 0 ? 'Focus node' : `${hop} hop${hop === 1 ? '' : 's'}`);
    fact('Confidence', `${Math.round((n.confidence || 0) * 100)}%`);
    if (n.candidates > 1) fact('Candidates', `${n.candidates} nodes share hash ${n.hash || ''}`.trim());
    card.append(facts);

    const actions = el('div', 'tp-card-actions');
    if (nodeId) {
        const open = el('button', 'btn btn-sm btn-primary', 'Open node');
        open.type = 'button';
        open.addEventListener('click', () => ctx.openNode(nodeId, labelOf(n)));
        actions.append(open);
    }
    if (params.focus !== n.id) {
        const focus = el('button', 'btn btn-sm', 'Neighbourhood');
        focus.type = 'button';
        focus.addEventListener('click', () => focusOn(n.id));
        actions.append(focus);
    }
    card.append(actions);
}

function focusOn(id) {
    writeHash({ focus: id, hops: String(params.hops || 2) });
}

/* ── simulation ────────────────────────────────────────────────────────── */

function stopSim() {
    if (sim) { sim.on('tick', null).on('end', null); sim.stop(); sim = null; }
}

function build(resp) {
    stopSim();
    // remember where things were so a reload or slider change does not reshuffle the picture
    for (const n of nodes) if (Number.isFinite(n.x)) positions.set(n.id, { x: n.x, y: n.y });

    data = resp;
    const seen = new Set();
    nodes = [];
    for (const raw of resp.nodes || []) {
        const id = raw.id === null || raw.id === undefined ? '' : String(raw.id);
        if (!id || seen.has(id)) continue;
        seen.add(id);
        const p = positions.get(id);
        nodes.push({
            id, hash: raw.hash ? String(raw.hash) : '', name: String(raw.name || id),
            confidence: Number(raw.confidence) || 0, candidates: Number(raw.candidates) || 0,
            connections: Number(raw.connections) || 0, pubkeys: Array.isArray(raw.pubkeys) ? raw.pubkeys.map(String) : [],
            is_local: !!raw.is_local,
            ...(p ? { x: p.x, y: p.y } : {}),
        });
    }
    byId = new Map(nodes.map((n) => [n.id, n]));
    links = [];
    adj = new Map();
    for (const l of resp.links || []) {
        const s = String(typeof l.source === 'object' ? l.source.id : l.source);
        const t = String(typeof l.target === 'object' ? l.target.id : l.target);
        if (!byId.has(s) || !byId.has(t) || s === t) continue;
        links.push({ source: s, target: t, count: Number(l.count) || 1 });
        if (!adj.has(s)) adj.set(s, new Set());
        if (!adj.has(t)) adj.set(t, new Set());
        adj.get(s).add(t);
        adj.get(t).add(s);
    }
    maxConn = Math.max(1, ...nodes.map((n) => n.connections));
    maxLog = Math.log(Math.max(2, ...links.map((l) => l.count)) + 1);
    minLog = links.length ? Math.log(Math.min(...links.map((l) => l.count)) + 1) : 0;
    const ranked = nodes.map((n) => n.connections).sort((a, b) => b - a);
    hubFloor = Math.max(2, ranked[Math.min(ranked.length - 1, 11)] || 1);
    hover = null;
    els.hover.hidden = true;
    if (selected) selected = byId.get(selected.id) || null;
    if (pendingSelect && byId.has(pendingSelect)) selected = byId.get(pendingSelect);
    pendingSelect = null;
    renderCard();

    const fresh = nodes.filter((n) => !Number.isFinite(n.x)).length;
    const charge = nodes.length > 160 ? -220 : -420;
    sim = d3.forceSimulation(nodes)
        .force('link', d3.forceLink(links).id((d) => d.id).distance((l) => 70 + 50 * (1 - linkNorm(l))).strength((l) => 0.12 + 0.5 * linkNorm(l)))
        .force('charge', d3.forceManyBody().strength(charge).distanceMax(900))
        .force('x', d3.forceX(0).strength(0.05))
        .force('y', d3.forceY(0).strength(0.05))
        .force('collide', d3.forceCollide().radius((d) => radius(d) + 5))
        .alpha(fresh ? Math.max(0.35, Math.min(1, fresh / Math.max(1, nodes.length) + 0.3)) : 0.15);

    fitPending = !userMoved;
    if (prefersReducedMotion()) {
        sim.stop();
        for (let i = 0; i < 300; i++) sim.tick();
        if (fitPending) { fitPending = false; fit(false); }
        draw();
    } else {
        // settle off-screen first so the first paint is already untangled
        sim.stop();
        const warm = fresh ? 140 : 10;
        for (let i = 0; i < warm; i++) sim.tick();
        if (fitPending) fit(false);
        let ticks = 0;
        sim.on('tick', () => {
            ticks++;
            if (fitPending && !userMoved && !drag && ticks % 12 === 0) fit(false);
            requestDraw();
        }).on('end', () => {
            if (fitPending && !userMoved) fit(true);
            fitPending = false;
        });
        sim.restart();
        draw();
    }
    root.dataset.ready = String(Date.now());
}

/* ── data ──────────────────────────────────────────────────────────────── */

function meshcoreDevices() {
    return (ctx.store.get('devices') || []).filter((d) => d.type === 'meshcore');
}

function renderMeta() {
    if (!els.count || !data) return;
    const shown = nodes.length;
    const total = Number(data.total_nodes) || shown;
    const totalLinks = Number(data.total_links) || links.length;
    els.count.textContent = params.focus
        ? `${shown} node${shown === 1 ? '' : 's'} · ${links.length} link${links.length === 1 ? '' : 's'}`
        : `${shown}${total > shown ? ` of ${fmtCount(total)}` : ''} nodes · ${links.length}${totalLinks > links.length ? ` of ${fmtCount(totalLinks)}` : ''} links`;

    const banner = els.banner;
    banner.replaceChildren();
    banner.hidden = !params.focus;
    if (params.focus) {
        const f = byId.get(String(data.focus_node_id || params.focus)) || byId.get(params.focus);
        banner.append(el('span', 'faint', 'Neighbourhood of'), el('strong', '', f ? labelOf(f) : params.focus),
            el('span', 'faint', `within ${params.hops} hop${params.hops === 1 ? '' : 's'}`));
        const back = el('button', 'btn btn-sm', 'Back to full graph');
        back.type = 'button';
        back.addEventListener('click', () => writeHash({ focus: '', hops: '' }));
        banner.append(back);
    }
    root.dataset.focus = params.focus ? 'true' : 'false';
}

async function load({ quiet = false } = {}) {
    if (dead) return;
    loading = true;
    if (!quiet && !nodes.length) {
        showOverlay(ctx.html`<div class="state tp-loading" role="status"><span class="skeleton" style="width:180px"></span>
            <span class="skeleton" style="width:120px"></span><p>Working out the mesh topology…</p></div>`);
    }
    if (els.refresh) els.refresh.setAttribute('aria-busy', 'true');
    const q = { device_ids: params.dev.join(',') };
    if (params.focus) { q.focus_node = params.focus; q.max_hops = params.hops; }
    else q.max_nodes = params.n;
    const key = paramKey;
    try {
        const resp = await ctx.api.get('/mesh-graph', { params: q, stream: 'topo-graph' });
        if (dead || key !== paramKey) return;
        loadedAt = Date.now();
        if (!resp || !Array.isArray(resp.nodes) || !resp.nodes.length) {
            stopSim();
            nodes = []; links = []; byId = new Map(); adj = new Map(); data = resp || {};
            select(null);
            renderMeta();
            els.count.textContent = '';
            showOverlay(params.focus
                ? ctx.ui.emptyState({ icon: 'waypoints', title: 'No routes known for this node', text: 'Nothing has been heard relaying through it yet, so it has no place in the graph.', action: 'Back to full graph', actionAttr: 'data-back' })
                : ctx.ui.emptyState({ icon: 'waypoints', title: 'MeshCore routes not available yet', text: 'The graph is built from the route paths of MeshCore packets. It fills in once a MeshCore radio has heard some relayed traffic.' }));
            draw();
            return;
        }
        showOverlay(null);
        resize();
        build(resp);
        renderMeta();
    } catch (e) {
        if (ctx.api.isAbort(e) || dead) return;
        if (!nodes.length) showOverlay(ctx.ui.errorState({ title: 'Could not load the graph', text: e.message }));
        else ctx.toast.warn(e.message, { title: 'Graph refresh failed' });
    } finally {
        loading = false;
        if (els.refresh) els.refresh.removeAttribute('aria-busy');
    }
}

/* ── toolbar ───────────────────────────────────────────────────────────── */

function syncToolbar() {
    if (!els.slider) return;
    els.slider.value = String(params.n);
    els.sliderVal.textContent = String(params.n);
    els.sliderWrap.hidden = !!params.focus;
    els.hopsWrap.hidden = !params.focus;
    els.hops.value = String(params.hops);
    const devs = meshcoreDevices();
    els.devBtn.hidden = devs.length < 2;
    const active = params.dev.length;
    els.devBtn.setAttribute('aria-pressed', active ? 'true' : 'false');
    els.devLabel.textContent = active ? `${active} radio${active === 1 ? '' : 's'}` : 'All radios';
}

function openDevicePopover() {
    const devs = meshcoreDevices();
    const box = el('div', 'tp-devs');
    box.append(el('div', 'popover-title', 'Build the graph from'));
    const chosen = new Set(params.dev);
    devs.forEach((d) => {
        const label = el('label', 'tp-dev');
        const cb = document.createElement('input');
        cb.type = 'checkbox';
        cb.value = String(d.device_id);
        cb.checked = !chosen.size || chosen.has(String(d.device_id));
        const name = d.name && d.name !== d.device_id ? d.name : String(d.device_id).replace(/^meshcore:/, '');
        label.append(cb, el('span', '', name));
        if (!d.connected) label.append(el('span', 'faint', 'offline'));
        box.append(label);
    });
    const actions = el('div', 'popover-actions');
    const apply = el('button', 'btn btn-sm btn-primary', 'Apply');
    apply.type = 'button';
    apply.addEventListener('click', () => {
        const picked = Array.from(box.querySelectorAll('input:checked')).map((c) => c.value);
        ctx.ui.closePopover();
        writeHash({ dev: picked.length && picked.length < devs.length ? picked.join(',') : '' });
    });
    actions.append(apply);
    box.append(actions);
    ctx.ui.openPopover(els.devBtn, box);
}

function buildToolbar() {
    ctx.setHTML(tools, ctx.html`
        <label class="input-wrap tp-search">${ctx.icon('search')}
            <input class="input" type="search" placeholder="Find a node in the graph…" aria-label="Find a node in the graph" data-search>
        </label>
        <label class="tp-range" data-slider-wrap>
            <span class="faint">Nodes</span>
            <input type="range" min="${N_MIN}" max="${N_MAX}" step="10" value="${N_DEFAULT}" data-slider aria-label="Maximum nodes shown">
            <output class="num" data-slider-val>${N_DEFAULT}</output>
        </label>
        <label class="tp-range" data-hops-wrap hidden>
            <span class="faint">Hops</span>
            <select class="select" data-hops aria-label="Neighbourhood depth in hops">
                <option value="1">1</option><option value="2">2</option><option value="3">3</option><option value="4">4</option>
            </select>
        </label>
        <button type="button" class="btn" data-devs hidden aria-haspopup="dialog" aria-expanded="false">${ctx.icon('radio-tower')}<span data-devs-label>All radios</span></button>
        <span class="grow"></span>
        <span class="tp-count faint num" data-count aria-live="polite"></span>
        <button type="button" class="btn btn-icon" data-refresh aria-label="Reload the graph" data-tip="Reload the graph">${ctx.icon('refresh-cw')}</button>`);
    els.search = tools.querySelector('[data-search]');
    els.sliderWrap = tools.querySelector('[data-slider-wrap]');
    els.slider = tools.querySelector('[data-slider]');
    els.sliderVal = tools.querySelector('[data-slider-val]');
    els.hopsWrap = tools.querySelector('[data-hops-wrap]');
    els.hops = tools.querySelector('[data-hops]');
    els.devBtn = tools.querySelector('[data-devs]');
    els.devLabel = tools.querySelector('[data-devs-label]');
    els.count = tools.querySelector('[data-count]');
    els.refresh = tools.querySelector('[data-refresh]');

    const commitSlider = ctx.debounce(() => writeHash({ n: Number(els.slider.value) === N_DEFAULT ? '' : els.slider.value }), 250);
    const onSlide = () => { els.sliderVal.textContent = els.slider.value; commitSlider(); };
    const onHops = () => writeHash({ hops: els.hops.value });
    els.slider.addEventListener('input', onSlide);
    els.hops.addEventListener('change', onHops);
    cleanups.push(
        () => commitSlider.cancel && commitSlider.cancel(),
        () => els.slider && els.slider.removeEventListener('input', onSlide),
        () => els.hops && els.hops.removeEventListener('change', onHops),
        ctx.on(tools, 'click', '[data-devs]', () => openDevicePopover()),
        ctx.on(tools, 'click', '[data-refresh]', () => load({ quiet: true })),
        ctx.store.subscribe('devices', () => syncToolbar()),
        ctx.attachNodePicker(els.search, {
            onPick: (n) => {
                els.search.value = '';
                const gid = nodeIdToGraphId(n.id);
                let found = gid ? byId.get(gid) : null;
                if (!found && gid) found = nodes.find((x) => x.pubkeys.some((pk) => pk.toLowerCase() === gid || gid.startsWith(pk.toLowerCase()) || pk.toLowerCase().startsWith(gid)));
                if (!found) {
                    const name = String(n.name || '').toLowerCase();
                    const same = nodes.filter((x) => String(x.name).toLowerCase() === name);
                    if (same.length === 1) found = same[0];
                }
                if (found) {
                    userMoved = true;
                    select(found);
                    centreOn(found);
                } else if (gid) {
                    pendingSelect = gid;
                    focusOn(gid);
                } else {
                    ctx.toast.info('The graph is built from MeshCore routes, so only MeshCore nodes appear in it.');
                }
            },
        }),
    );
}

function buildStage() {
    ctx.setHTML(root, ctx.html`
        <div class="tp-graph" data-wrap>
            <canvas data-canvas tabindex="0" role="img"
                aria-label="Mesh topology graph. Use the search box to find a node; plus and minus zoom, arrow keys pan, zero fits the graph."></canvas>
            <div class="tp-hover tp-tip" data-hover hidden></div>
        </div>
        <div class="tp-banner" data-banner hidden></div>
        <div class="tp-ctl" role="group" aria-label="Graph controls" data-ctl>
            <button type="button" class="btn btn-icon" data-zoom="1" aria-label="Zoom in" data-tip="Zoom in">${ctx.icon('plus')}</button>
            <button type="button" class="btn btn-icon" data-zoom="-1" aria-label="Zoom out" data-tip="Zoom out">${ctx.icon('minus')}</button>
            <button type="button" class="btn btn-icon" data-home aria-label="Go to this station" data-tip="Go to this station">${ctx.icon('crosshair')}</button>
            <button type="button" class="btn btn-icon" data-fit aria-label="Fit the graph" data-tip="Fit the graph">${ctx.icon('maximize-2')}</button>
        </div>
        <div class="tp-legend" data-legend>
            <button type="button" class="tp-legend-toggle" aria-expanded="true" data-legend-toggle>${ctx.icon('layers')}<span>Legend</span></button>
            <ul class="tp-legend-list" data-legend-global>
                <li><span class="tp-key tp-key-local"></span>This station</li>
                <li><span class="tp-key tp-key-mc"></span>Identified</li>
                <li><span class="tp-key tp-key-warn"></span>Ambiguous hash</li>
                <li><span class="tp-key tp-key-unknown"></span>Unknown</li>
                <li><span class="tp-key tp-key-weight"></span>Thicker = busier link</li>
            </ul>
            <ul class="tp-legend-list" data-legend-focus>
                <li><span class="tp-key tp-key-local"></span>Focus node</li>
                <li><span class="tp-key tp-key-mc"></span>1 hop</li>
                <li><span class="tp-key tp-key-info"></span>2 hops</li>
                <li><span class="tp-key tp-key-unknown"></span>3+ hops</li>
            </ul>
        </div>
        <div class="tp-card" data-card hidden role="region" aria-label="Selected node" aria-live="polite"></div>
        <div class="tp-overlay" data-overlay hidden></div>`);
    els.wrap = root.querySelector('[data-wrap]');
    canvas = root.querySelector('[data-canvas]');
    els.hover = root.querySelector('[data-hover]');
    els.banner = root.querySelector('[data-banner]');
    els.ctl = root.querySelector('[data-ctl]');
    els.legend = root.querySelector('[data-legend]');
    els.card = root.querySelector('[data-card]');
    els.overlay = root.querySelector('[data-overlay]');
    const mobile = typeof matchMedia === 'function' && matchMedia('(max-width: 860px)').matches;
    setLegend(!mobile);

    cleanups.push(
        ctx.on(root, 'click', '[data-zoom]', (e, b) => { userMoved = true; zoom && d3.select(canvas).call(zoom.scaleBy, Number(b.dataset.zoom) > 0 ? 1.35 : 1 / 1.35); }),
        ctx.on(root, 'click', '[data-fit]', () => { userMoved = false; fit(); }),
        ctx.on(root, 'click', '[data-home]', () => {
            const local = nodes.find((n) => n.is_local) || nodes.find((n) => hopOf(n) === 0);
            if (local) { userMoved = true; centreOn(local, Math.max(transform.k, 1.2)); }
            else { ctx.toast.info('This station is not part of the current graph — fitting everything instead.'); userMoved = false; fit(); }
        }),
        ctx.on(root, 'click', '[data-legend-toggle]', () => setLegend(els.legend.dataset.open !== 'true')),
        ctx.on(root, 'click', '[data-overlay] [data-retry]', () => load()),
        ctx.on(root, 'click', '[data-overlay] [data-back]', () => writeHash({ focus: '', hops: '' })),
    );
}

function setLegend(open) {
    els.legend.dataset.open = open ? 'true' : 'false';
    els.legend.querySelector('[data-legend-toggle]').setAttribute('aria-expanded', open ? 'true' : 'false');
}

function readParams(p) {
    const n = parseInt(p.n, 10);
    const hops = parseInt(p.hops, 10);
    return {
        n: Number.isFinite(n) ? Math.min(N_MAX, Math.max(N_MIN, Math.round(n / 10) * 10)) : N_DEFAULT,
        focus: /^[0-9a-z:!_-]{1,80}$/i.test(p.focus || '') ? String(p.focus) : '',
        hops: Number.isFinite(hops) ? Math.min(4, Math.max(1, hops)) : 2,
        dev: String(p.dev || '').split(',').map((s) => s.trim()).filter(Boolean).slice(0, 16),
    };
}

async function start() {
    try {
        d3 = await ctx.loadD3();
    } catch (e) {
        if (!dead) showOverlay(ctx.ui.errorState({ title: 'The graph library could not be loaded', text: e.message }));
        return false;
    }
    if (dead || !canvas || !canvas.isConnected) return false;
    g2d = canvas.getContext('2d');
    transform = d3.zoomIdentity;
    zoom = d3.zoom()
        .scaleExtent([0.15, 6])
        .filter((e) => {
            if (e.type === 'wheel') return true;
            if (e.type === 'dblclick') return false;
            if (e.button) return false;
            const src = e.touches && e.touches[0] ? e.touches[0] : e;
            if (e.touches && e.touches.length > 1) return true;
            const [px, py] = pointerPos(src);
            return !hit(px, py, e.touches ? 14 : 6);       // a press on a node drags the node, not the canvas
        })
        .on('zoom', (e) => {
            transform = e.transform;
            if (e.sourceEvent) { userMoved = true; fitPending = false; els.hover.hidden = true; }
            requestDraw();
        });
    d3.select(canvas).call(zoom).on('dblclick.zoom', null);

    canvas.addEventListener('pointerdown', onPointerDown);
    canvas.addEventListener('pointermove', onPointerMove);
    canvas.addEventListener('pointerup', onPointerUp);
    canvas.addEventListener('pointercancel', onPointerUp);
    const onLeave = () => setHover(null);
    canvas.addEventListener('pointerleave', onLeave);
    canvas.addEventListener('click', onClick);
    canvas.addEventListener('dblclick', onDblClick);
    canvas.addEventListener('keydown', onKey);
    cleanups.push(() => {
        if (!canvas) return;
        canvas.removeEventListener('pointerdown', onPointerDown);
        canvas.removeEventListener('pointermove', onPointerMove);
        canvas.removeEventListener('pointerup', onPointerUp);
        canvas.removeEventListener('pointercancel', onPointerUp);
        canvas.removeEventListener('pointerleave', onLeave);
        canvas.removeEventListener('click', onClick);
        canvas.removeEventListener('dblclick', onDblClick);
        canvas.removeEventListener('keydown', onKey);
        d3.select(canvas).on('.zoom', null);
    });
    if (typeof ResizeObserver === 'function') {
        resizeObs = new ResizeObserver(() => resize());
        resizeObs.observe(els.wrap);
    }
    resize();
    return true;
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
        data = null;
        nodes = [];
        links = [];
        byId = new Map();
        adj = new Map();
        params = { n: N_DEFAULT, focus: '', hops: 2, dev: [] };
        paramKey = null;
        hover = null;
        selected = null;
        pendingSelect = null;
        drag = null;
        userMoved = false;
        width = 0;
        height = 0;
        sim = null;
        this.ready = null;
        readColors();
        buildToolbar();
        buildStage();
        cleanups.push(ctx.bus.on('theme', () => { readColors(); draw(); }));
    },

    onRoute(p = {}) {
        const next = readParams(p);
        const key = JSON.stringify(next);
        const focusChanged = next.focus !== params.focus;
        params = next;
        syncToolbar();
        if (key === paramKey) return;
        paramKey = key;
        if (focusChanged) { userMoved = false; if (!pendingSelect) selected = null; }
        if (!this.ready) this.ready = start();
        this.ready.then((ok) => { if (ok && key === paramKey) load(); });
    },

    onRefresh() {
        if (!dead && !loading && !drag && !document.hidden && nodes.length && Date.now() - loadedAt > RELOAD_MS) load({ quiet: true });
    },

    unmount() {
        dead = true;
        ctx.api.cancel('topo-graph');
        stopSim();
        if (rafDraw) cancelAnimationFrame(rafDraw);
        rafDraw = 0;
        if (resizeObs) { resizeObs.disconnect(); resizeObs = null; }
        ctx.ui.closePopover();
        cleanups.forEach((c) => { try { c(); } catch (e) { /* already gone */ } });
        cleanups = [];
        // positions are kept on purpose: coming back to the graph shows the same layout
        for (const n of nodes) if (Number.isFinite(n.x)) positions.set(n.id, { x: n.x, y: n.y });
        if (positions.size > 2000) positions = new Map();
        nodes = [];
        links = [];
        byId = new Map();
        adj = new Map();
        data = null;
        canvas = null;
        g2d = null;
        zoom = null;
        transform = null;
        els = {};
        if (tools) tools.replaceChildren();
        tools = null;
        root = null;
    },
};
