/* Live view: dense, keyed, virtualised packet log with filters in the URL. */
import { html, setHTML, node, icon, on, debounce, cssVar } from '../lib/dom.js';
import { VirtualList } from '../lib/vlist.js';
import { packetKey, packetType, packetSummary, packetHops, signalHTML, backendBadge, nodeRef, destRef, TYPE_FILTERS } from '../lib/packets.js';
import { fmtList, fmtDateTime } from '../lib/time.js';
import { attachNodePicker } from '../components/node-picker.js';

const HEAD = 60;        // rows fetched on each live refresh
const PAGE = 100;       // rows fetched per "load more"
const MAX_ROWS = 5000;

let ctx;
let root;
let vlist;
let cleanups = [];
let rows = [];
let keys = new Set();
let pending = [];        // new packets held back while paused / scrolled away
let total = 0;
let totalCapped = false;
let filtered = false;
let paused = false;
let loading = false;
let loadingMore = false;
let exhausted = false;
let loadedOnce = false;
let filters = { type: '', node: '', net: '', uniq: '' };
let filterKey = '';
let mobileMq;

const els = {};

function rowHeight() {
    if (mobileMq && mobileMq.matches) return 60;
    return parseInt(cssVar('--row-h'), 10) || 34;
}

function netParams() {
    // net is "", "meshtastic", "meshcore" or a device id ("meshtastic:!abcd")
    const n = filters.net;
    if (!n) return {};
    if (n === 'meshtastic' || n === 'meshcore') return { backend: n };
    return { device_id: n };
}

function queryParams(offset, limit) {
    return {
        limit, offset,
        port_filter: filters.type, node_filter: filters.node,
        unique_locations: filters.uniq ? '1' : '',
        ...netParams(),
    };
}

function createRow(p) {
    const type = packetType(p.port_name);
    const hops = packetHops(p);
    const el = node(html`
        <div class="lv-row" role="row" tabindex="0" data-kind="${type.kind}">
            <span class="lv-time num" role="gridcell" data-tip="${fmtDateTime(p.timestamp)}">${fmtList(p.timestamp)}</span>
            <span class="lv-net" role="gridcell">${backendBadge(p.backend)}</span>
            <span class="lv-type" role="gridcell" title="${type.label}">${icon(type.icon)}<span>${type.label}</span></span>
            <span class="lv-main"><span class="lv-who" role="gridcell"><span class="lv-from truncate">${nodeRef(p.from_id, p.from_name)}</span>
                <span class="lv-arrow" aria-hidden="true">${icon('arrow-right')}</span><span class="lv-to truncate">${destRef(p)}</span></span>
            <span class="lv-sum truncate" role="gridcell">${packetSummary(p)}</span></span>
            <span class="lv-sig" role="gridcell">${signalHTML(p)}</span>
            <span class="lv-hops num" role="gridcell">${hops === null ? '' : html`<span data-tip="${hops} hop${hops === 1 ? '' : 's'} from the sender">${hops}<small>h</small></span>`}</span>
        </div>`);
    return el;
}

const uniqMode = () => !!filters.uniq;

function renderCount() {
    const n = rows.length;
    let text;
    if (!loadedOnce) text = '';
    else if (!n) text = 'No packets';
    else if (filtered && total >= n && !uniqMode()) text = `${n.toLocaleString()} of ${total.toLocaleString()}${totalCapped ? '+' : ''} matching`;
    else if (filtered) text = `${n.toLocaleString()}${exhausted ? '' : '+'} matching`;
    else if (total > n) text = `${n.toLocaleString()} of ${total.toLocaleString()}`;
    else text = `${n.toLocaleString()} packet${n === 1 ? '' : 's'}`;
    els.count.textContent = text;
    els.grid.setAttribute('aria-rowcount', String(n));
}

function renderPill() {
    const n = pending.length;
    els.pill.hidden = !n;
    if (n) {
        setHTML(els.pill, html`${icon('arrow-up')}<span>${n > 99 ? '99+' : n} new packet${n === 1 ? '' : 's'}</span>`);
    }
}

function renderPause() {
    els.pause.setAttribute('aria-pressed', paused ? 'true' : 'false');
    setHTML(els.pause, html`${icon(paused ? 'play' : 'pause')}<span>${paused ? 'Resume' : 'Pause'}</span>`);
    els.pause.setAttribute('data-tip', paused ? 'Show new packets as they arrive' : 'Hold new packets while you read');
}

function showState(content) {
    els.state.hidden = !content;
    els.grid.hidden = !!content;
    if (content) setHTML(els.state, content);
}

function setRows(next, flash) {
    rows = next.length > MAX_ROWS ? next.slice(0, MAX_ROWS) : next;
    keys = new Set(rows.map(packetKey));
    vlist.setItems(rows, flash);
    renderCount();
}

function flushPending() {
    if (!pending.length) return;
    const fresh = pending;
    pending = [];
    setRows(fresh.concat(rows), fresh.map(packetKey));
    renderPill();
}

function atTop() {
    return els.grid.scrollTop < rowHeight() * 1.5;
}

/** Fetch the newest page and merge it in without rebuilding the list. */
async function refreshHead({ reset = false } = {}) {
    if (loading && !reset) return;
    loading = true;
    const myKey = filterKey;
    if (reset) {
        ctx.api.cancel('live-more');
        loadingMore = false;
        exhausted = false;
        pending = [];
        renderPill();
        if (!rows.length) showState(ctx.ui.skeletonRows(16));
    }
    try {
        const data = await ctx.api.get('/packets', { params: queryParams(0, HEAD), stream: 'live-head' });
        if (myKey !== filterKey) return; // filters changed while in flight
        const got = Array.isArray(data.packets) ? data.packets : [];
        total = Number(data.total) || got.length;
        totalCapped = !!data.total_capped;
        filtered = !!data.filtered || !!(filters.type || filters.node || filters.net || filters.uniq);
        loadedOnce = true;
        if (reset || !rows.length) {
            els.grid.scrollTop = 0;
            exhausted = got.length < HEAD || !!filters.uniq;
            setRows(got);
        } else {
            const known = new Set(pending.map(packetKey));
            const fresh = got.filter((p) => { const k = packetKey(p); return !keys.has(k) && !known.has(k); });
            if (fresh.length === got.length && got.length === HEAD) {
                // More arrived than one page holds: start again from the newest page rather than leave a gap.
                pending = [];
                els.grid.scrollTop = 0;
                setRows(got, got.map(packetKey));
            } else if (fresh.length) {
                if (paused || !atTop()) {
                    pending = fresh.concat(pending);
                } else {
                    setRows(fresh.concat(rows), fresh.map(packetKey));
                }
            }
            renderCount();
            renderPill();
        }
        if (!rows.length && !pending.length) {
            showState(filtered
                ? ctx.ui.emptyState({ icon: 'filter', title: 'No packets match these filters', text: 'Try a different type, node or network — or clear the filters to see everything.', action: 'Clear filters', actionAttr: 'data-clear-filters' })
                : ctx.ui.emptyState({ icon: 'radio', title: 'Listening…', text: 'Nothing has been heard yet. Packets appear here the moment a radio receives them.' }));
        } else {
            showState(null);
            vlist.render();
        }
    } catch (e) {
        if (ctx.api.isAbort(e)) return;
        if (!rows.length) {
            showState(ctx.ui.errorState({ title: 'Could not load packets', text: e.message }));
        } else {
            ctx.toast.warn(e.message, { title: 'Live feed interrupted' });
        }
    } finally {
        loading = false;
    }
}

async function loadMore() {
    if (loadingMore || exhausted || loading || !rows.length || filters.uniq) return;
    loadingMore = true;
    els.more.hidden = false;
    const myKey = filterKey;
    try {
        const offset = rows.length + pending.length;
        const data = await ctx.api.get('/packets', { params: queryParams(offset, PAGE), stream: 'live-more' });
        if (myKey !== filterKey) return;
        const got = Array.isArray(data.packets) ? data.packets : [];
        total = Number(data.total) || total;
        const add = got.filter((p) => !keys.has(packetKey(p)));
        if (got.length < PAGE || !add.length || rows.length + add.length >= MAX_ROWS) exhausted = true;
        if (add.length) setRows(rows.concat(add));
        else renderCount();
    } catch (e) {
        if (!ctx.api.isAbort(e)) ctx.toast.warn(e.message, { title: 'Could not load older packets' });
    } finally {
        loadingMore = false;
        els.more.hidden = true;
    }
}

function renderNetOptions() {
    const devices = ctx.store.get('devices') || [];
    const mt = devices.filter((d) => d.type === 'meshtastic');
    const mc = devices.filter((d) => d.type === 'meshcore');
    const label = (d) => ctx.packets.deviceLabel(d);
    const opt = (value, text) => html`<option value="${value}" ${value === filters.net ? html`selected` : ''}>${text}</option>`;
    const known = ['', 'meshtastic', 'meshcore', ...devices.map((d) => d.device_id)];
    setHTML(els.net, html`
        ${opt('', 'All networks')}
        ${opt('meshtastic', 'Meshtastic')}
        ${opt('meshcore', 'MeshCore')}
        ${mt.length > 1 || mc.length > 1 ? html`<optgroup label="Single radio">${devices.map((d) => opt(d.device_id, `${d.type === 'meshcore' ? 'MC' : 'MT'} · ${label(d)}`))}</optgroup>` : ''}
        ${known.includes(filters.net) ? '' : opt(filters.net, filters.net)}`);
}

function renderFilterUI() {
    els.type.value = TYPE_FILTERS.some((t) => t.value === filters.type) ? filters.type : '';
    renderNetOptions();
    els.uniq.setAttribute('aria-pressed', filters.uniq ? 'true' : 'false');
    const hasNode = !!filters.node;
    els.nodeWrap.hidden = hasNode;
    els.nodeChip.hidden = !hasNode;
    if (hasNode) {
        setHTML(els.nodeChip, html`${icon('radio-tower')}<span class="truncate">${ctx.nodes.name(filters.node, filters.node)}</span>
            <button type="button" class="chip-x" data-clear-node aria-label="Remove node filter">${icon('x')}</button>`);
    }
    const any = filters.type || filters.node || filters.net || filters.uniq;
    els.clear.hidden = !any;
}

function applyRoute(params) {
    const next = { type: params.type || '', node: params.node || '', net: params.net || '', uniq: params.uniq ? '1' : '' };
    const key = JSON.stringify(next);
    const changed = key !== filterKey;
    filters = next;
    filterKey = key;
    renderFilterUI();
    if (changed) {
        rows = [];
        keys = new Set();
        vlist.setItems(rows);
        loadedOnce = false;
        renderCount();
        refreshHead({ reset: true });
    } else {
        refreshHead();
    }
}

function setFilter(partial) {
    ctx.router.go('live', { ...filters, ...partial }, { replace: true });
}

const view = {
    id: 'live',
    title: 'Live',
    icon: 'radio',
    keywords: 'packets feed stream log',
    keepAlive: true,

    mount(el, context) {
        ctx = context;
        root = el;
        mobileMq = window.matchMedia('(max-width: 860px)');
        setHTML(el, html`
            <div class="pane-head lv-head">
                <select class="select lv-f-net" aria-label="Network or radio"></select>
                <select class="select lv-f-type" aria-label="Packet type">
                    ${TYPE_FILTERS.map((t) => html`<option value="${t.value}">${t.label}</option>`)}</select>
                <span class="input-wrap lv-f-node">${icon('search')}
                    <input class="input" type="text" placeholder="Filter by node…" aria-label="Filter by node"></span>
                <span class="chip chip-active lv-node-chip" hidden></span>
                <button class="btn lv-f-uniq" type="button" aria-pressed="false" data-tip="Only the latest position for each node">${icon('map-pin')}<span>Unique locations</span></button>
                <button class="btn btn-ghost lv-clear" type="button" hidden>${icon('x')}<span>Clear</span></button>
                <span class="grow"></span>
                <span class="lv-count num faint" aria-live="polite"></span>
                <button class="btn lv-pause" type="button" aria-pressed="false"></button>
            </div>
            <div class="lv-cols" aria-hidden="true">
                <span>Time</span><span>Net</span><span>Type</span><span>From → To</span><span>Summary</span><span>Signal</span><span class="lv-hops">Hops</span>
            </div>
            <div class="lv-body">
                <button class="lv-pill" type="button" hidden></button>
                <div class="lv-grid pane-scroll" role="grid" aria-label="Packets, newest first" tabindex="-1"></div>
                <div class="lv-state pane-scroll" hidden></div>
                <div class="lv-more" hidden>${icon('refresh-cw')} Loading older packets…</div>
            </div>`);
        Object.assign(els, {
            net: el.querySelector('.lv-f-net'), type: el.querySelector('.lv-f-type'),
            nodeWrap: el.querySelector('.lv-f-node'), nodeInput: el.querySelector('.lv-f-node input'),
            nodeChip: el.querySelector('.lv-node-chip'), uniq: el.querySelector('.lv-f-uniq'),
            clear: el.querySelector('.lv-clear'), count: el.querySelector('.lv-count'), pause: el.querySelector('.lv-pause'),
            pill: el.querySelector('.lv-pill'), grid: el.querySelector('.lv-grid'), state: el.querySelector('.lv-state'),
            more: el.querySelector('.lv-more'),
        });

        vlist = new VirtualList(els.grid, { rowHeight, key: packetKey, create: createRow });
        renderPause();

        els.net.addEventListener('change', () => setFilter({ net: els.net.value }));
        els.type.addEventListener('change', () => setFilter({ type: els.type.value }));
        els.uniq.addEventListener('click', () => setFilter({ uniq: filters.uniq ? '' : '1' }));
        els.clear.addEventListener('click', () => ctx.router.go('live', {}, { replace: true }));
        els.pause.addEventListener('click', () => {
            paused = !paused;
            renderPause();
            if (!paused && atTop()) flushPending();
        });
        els.pill.addEventListener('click', () => {
            els.grid.scrollTop = 0;
            flushPending();
            if (paused) { paused = false; renderPause(); }
        });

        cleanups = [
            attachNodePicker(els.nodeInput, {
                onPick: (n) => { els.nodeInput.value = ''; setFilter({ node: n.id }); },
            }),
            on(el, 'click', '[data-clear-node]', () => setFilter({ node: '' })),
            on(el, 'click', '[data-clear-filters]', () => ctx.router.go('live', {}, { replace: true })),
            on(el, 'click', '[data-retry]', () => refreshHead({ reset: true })),
            // Row → detail drawer. Nested controls (node names, links) keep their own behaviour.
            on(els.grid, 'click', '.lv-row', (e, rowEl) => {
                if (e.target.closest('button, a, [data-node-id], [data-hop]')) return;
                if (String(window.getSelection())) return; // user is selecting text
                const p = vlist.itemFor(rowEl);
                if (p) ctx.openPacket(p);
            }),
            on(els.grid, 'keydown', '.lv-row', (e, rowEl) => {
                if (e.target !== rowEl) return;
                if (e.key === 'Enter' || e.key === ' ') {
                    e.preventDefault();
                    const p = vlist.itemFor(rowEl);
                    if (p) ctx.openPacket(p);
                } else if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
                    e.preventDefault();
                    vlist.focusIndex(rowEl._index + (e.key === 'ArrowDown' ? 1 : -1));
                }
            }),
            ctx.store.subscribe('devices', renderNetOptions),
            ctx.store.subscribe('nodesVersion', debounce(() => { vlist.invalidate(); renderFilterUI(); }, 200)),
            ctx.store.subscribe('prefs', () => vlist.invalidate()),
        ];

        const onScroll = () => {
            if (atTop() && !paused && pending.length) flushPending();
            const g = els.grid;
            if (g.scrollHeight - g.scrollTop - g.clientHeight < rowHeight() * 12) loadMore();
        };
        els.grid.addEventListener('scroll', onScroll, { passive: true });
        const onMq = () => vlist.invalidate();
        mobileMq.addEventListener('change', onMq);
        cleanups.push(() => els.grid.removeEventListener('scroll', onScroll), () => mobileMq.removeEventListener('change', onMq));
    },

    onRoute(params) {
        applyRoute(params);
    },

    onRefresh() {
        refreshHead();
    },

    unmount() {
        cleanups.forEach((c) => c());
        cleanups = [];
        ctx.api.cancel('live-head');
        ctx.api.cancel('live-more');
        if (vlist) vlist.destroy();
        vlist = null;
        rows = [];
        keys = new Set();
        pending = [];
        filterKey = '';
        loadedOnce = false;
    },
};

export default view;
