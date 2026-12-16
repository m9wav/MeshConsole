/* Live view: dense, keyed, virtualised packet log with filters in the URL.
 *
 * The server sends a row for each time a radio heard a packet. The list shows a packet
 * once, as it was first heard, with a count that opens the other times under it. */
import { html, setHTML, node, icon, on, debounce, cssVar } from '../lib/dom.js';
import { VirtualList } from '../lib/vlist.js';
import { packetKey, packetTypeOf, packetSummary, packetHops, packetParties, partyRef, typeFilterParams, hasCoords, signalHTML, backendBadge, fromRef, destRef, TYPE_FILTERS,
    groupCopies, strongestCopy, packetTime, packetPath, pathTravelled, lastHopGuess, rememberLastHops, guessReason, radioName, fmtOffset } from '../lib/packets.js';
import { fmtList, fmtDateTime } from '../lib/time.js';
import { attachNodePicker } from '../components/node-picker.js';
import { mountMiniMap } from '../components/minimap.js';

const HEAD = 60;        // rows fetched on each live refresh
const PAGE = 100;       // rows fetched per "load more"
const MAX_ROWS = 5000;

let ctx;
let root;
let vlist;
let cleanups = [];
let rows = [];           // every time a packet was heard, newest first, as the server sends them
let keys = new Set();
let groups = [];         // the same, one entry per packet: what the list shows
let expanded = new Set(); // keys of the packets whose copies are listed
let pending = [];        // new rows held back while paused / scrolled away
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
let mapsOn = false;      // "Expand maps": a map under every row that carries a position
let mobileMq;

const els = {};

function rowHeight() {
    if (mobileMq && mobileMq.matches) return 60;
    return parseInt(cssVar('--row-h'), 10) || 34;
}

/** Extra height a row gets for its map (the map itself plus the gap under it). */
function mapBlock() {
    return mobileMq && mobileMq.matches ? 172 : 192;
}

const showsMap = (p) => mapsOn && hasCoords(p);

/** Height of one line in the list of a packet's copies. */
function copyLine() {
    return mobileMq && mobileMq.matches ? 32 : 28;
}

const COPIES_GAP = 8;    // under the last copy

const isOpen = (g) => g.copies.length > 1 && expanded.has(g.key);

/** Extra height a row gets for the list of its copies. */
function copiesBlock(g) {
    return isOpen(g) ? g.copies.length * copyLine() + COPIES_GAP : 0;
}

function heightOf(g, base) {
    return base + copiesBlock(g) + (showsMap(g.p) ? mapBlock() : 0);
}

/* Maps whose row has just been discarded. A redraw of the list (fresh node names,
 * a changed preference) discards every row and makes it again in the same moment;
 * the new row takes its map back from here instead of loading it a second time.
 * A map nobody takes back is destroyed right after. */
const parked = new Map(); // packet key -> { key, host, unmap, timer }

function releaseRow(el) {
    const m = el._map;
    if (!m) return;
    el._map = null;
    parked.set(m.key, m);
    m.timer = setTimeout(() => {
        parked.delete(m.key);
        m.unmap();
    }, 0);
}

function rowMap(p) {
    const key = packetKey(p);
    const kept = parked.get(key);
    if (kept) {
        clearTimeout(kept.timer);
        parked.delete(key);
        return kept;
    }
    const host = document.createElement('div');
    host.className = 'lv-map';
    host.setAttribute('role', 'gridcell');
    host.setAttribute('aria-label', `Map of the position reported by ${p.from_name || p.from_id || 'this node'}`);
    // Only rows on screen (and a little beyond) exist, so only they load tiles;
    // the short wait skips rows that are scrolled straight past.
    const unmap = mountMiniMap(host, {
        lat: +p.latitude, lon: +p.longitude, label: p.from_name || p.from_id || '', keyboard: false, delay: 180,
    });
    return { key, host, unmap, timer: 0 };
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
        ...typeFilterParams(filters.type), node_filter: filters.node,
        unique_locations: filters.uniq ? '1' : '',
        ...netParams(),
    };
}

/* ── A packet's copies ─────────────────────────────────────────────────── */

/* Who a copy was heard from: the last repeater on its path, as the server reads the path
 * (the same reading the packet's own panel shows). Asked for once per path, when a list
 * of copies is first opened. */
const pathReads = new Map(); // "size:hex" -> hops once read; null while asked for, or when it could not be read
/* That reading names a repeater only where the links seen on other paths confirm it. Where
 * it names nobody, the line says who the rest of this log takes the repeater for (the
 * reading behind "first relayed by"), marked as a guess. */
const pathGuess = new Map(); // "size:hex" -> { name, hash, count, confidence }, or null
let lentNames = '';          // what rememberLastHops last said: the names a one-hop path may borrow

function fromHTML(key, hash, hops) {
    const hop = hops && hops.length ? hops[hops.length - 1] : null;
    if (hop && hop.how !== 'unknown' && hop.name) return html`<span class="faint">from</span> ${hop.name}`;
    const guess = pathGuess.get(key);
    if (guess) {
        return html`<span class="faint">from</span> <span class="node-guess" data-tip="Probably ${guess.name}: ${guessReason(guess)}. The links seen on other paths do not confirm it.">${guess.name}<span
            class="guess-mark" aria-hidden="true">?</span><span class="sr-only"> (probably)</span></span>`;
    }
    const shared = hop ? Number(hop.candidates) || 0 : -1;
    const tip = `The repeater this copy was heard from, named by the start of its key.${
        shared > 1 ? ` ${shared} known nodes share it.` : shared === 0 ? ' No known node has it.' : ''}`;
    return html`<span class="faint">from</span> <span class="mono" data-tip="${tip}">${hash}</span>`;
}

function readPath(key, path) {
    if (pathReads.size > 600) {
        pathReads.clear();
        pathGuess.clear();
    }
    pathReads.set(key, null);
    const last = path.hex.slice(-path.size * 2);
    ctx.api.get('/api/path', { params: { path: path.hex, size: path.size } }).then((d) => {
        const hops = d && Array.isArray(d.hops) ? d.hops : [];
        pathReads.set(key, hops);
        if (!els.grid) return;
        els.grid.querySelectorAll(`[data-via="${key}"]`).forEach((host) => setHTML(host, fromHTML(key, last, hops)));
    }).catch(() => { /* the hash stays */ });
}

/** Where one copy came from, for its line in the list. */
function viaHTML(c) {
    if (c.backend !== 'meshcore') return '';
    const path = packetPath(c);
    if (!path) return packetHops(c) === 0 ? html`<span class="faint">heard directly</span>` : '';
    // A packet on a direct route carries the repeaters still ahead of it, not where it has been.
    if (!pathTravelled(c)) return html`<span class="faint">on a direct route</span>`;
    const key = `${path.size}:${path.hex}`;
    const last = path.hex.slice(-path.size * 2);
    if (!pathReads.has(key)) readPath(key, path);
    pathGuess.set(key, lastHopGuess(c, path));   // each time: a one-hop path's name comes from the rows on hand
    return html`<span data-via="${key}">${fromHTML(key, last, pathReads.get(key))}</span>`;
}

const hopsHTML = (p) => {
    const hops = packetHops(p);
    return hops === null ? '' : html`<span data-tip="${hops} hop${hops === 1 ? '' : 's'} from the sender">${hops}<small>h</small></span>`;
};

/** How strong, on a packet's own line. Heard more than once, it is the strongest of the
 *  copies, and says so: each copy has its own strength under the row, and the first
 *  heard is often the weakest (the sender itself, before any repeater). */
function headSignal(g) {
    if (g.copies.length < 2) return signalHTML(g.p);
    const best = strongestCopy(g.copies);
    const by = radioName(best.device_id, ctx.store.get('devices') || []);
    return signalHTML(best, { note: `Strongest of ${g.copies.length} copies${by ? `, heard by ${by}` : ''}` });
}

/** What a row's own line shows that can change under it: which copy was heard first, how
 *  many there are, and which is the strongest. */
const headOf = (g) => `${packetKey(g.p)}:${g.copies.length}:${g.copies.length > 1 ? packetKey(strongestCopy(g.copies)) : ''}`;

/** A row's own line is the copy heard first. What on it is that copy's and not the
 *  packet's: when it was heard, who passed it on, how strong, over how many hops. */
function drawHead(el, g) {
    const p = g.p;
    const time = el.querySelector('.lv-time');
    time.textContent = fmtList(p.timestamp);
    time.setAttribute('data-tip', fmtDateTime(p.timestamp));
    el.querySelector('.lv-sum').textContent = packetSummary(p);
    setHTML(el.querySelector('.lv-sig'), headSignal(g));
    setHTML(el.querySelector('.lv-hops'), hopsHTML(p));
}

function copiesHTML(g) {
    const devices = ctx.store.get('devices') || [];
    const t0 = packetTime(g.p);
    return html`<div class="lv-subs" role="group" aria-label="Each time this packet was heard">${g.copies.map((c, i) => {
        const hops = packetHops(c);
        return html`<button type="button" class="lv-sub" data-copy="${i}">
            <span class="lv-sub-t num" data-tip="${i ? 'Logged this long after the first copy' : 'The first copy heard'}">${fmtOffset(packetTime(c) - t0)}</span>
            <span class="lv-sub-mark" aria-hidden="true">${icon('corner-down-right')}</span>
            <span class="lv-sub-radio">${icon('radio')}<span class="truncate">${radioName(c.device_id, devices)}</span></span>
            <span class="lv-sub-via truncate">${viaHTML(c)}</span>
            <span class="lv-sub-sig">${signalHTML(c)}</span>
            <span class="lv-sub-hops num">${hops === null ? '' : html`${hops}<small>h</small>`}</span>
        </button>`;
    })}</div>`;
}

function copiesTip(g) {
    const radios = new Set(g.copies.map((c) => c.device_id || '')).size;
    return `Heard ${g.copies.length} times${radios > 1 ? `, by ${radios} radios` : ''}`;
}

/** Bring a row up to date with its packet's copies: the count, and the list when it is open. */
function drawCopies(el, g) {
    // A copy heard before the one the row shows can come in after it (a radio on another
    // computer posts what it heard a moment later): the row's own line becomes that copy's.
    // And the strength on the line is that of the strongest copy, which a later one may be.
    const head = headOf(g);
    if (el._head !== head) {
        el._head = head;
        drawHead(el, g);
    }
    const n = g.copies.length;
    const open = isOpen(g);
    // Open lines are drawn again when a name they may borrow changes (a one-hop path's repeater).
    const state = `${n}:${open ? `1:${lentNames}` : 0}`;
    if (el._copies !== state) {
        const more = el._n > 0 && n > el._n;
        el._copies = state;
        el._n = n;
        const cell = el.querySelector('.lv-n');
        let btn = cell.firstElementChild;
        if (n > 1) {
            if (!btn) {
                btn = node(html`<button type="button" class="lv-heard num" data-copies><span></span>${icon('chevron-down')}</button>`);
                cell.append(btn);
            }
            btn.firstElementChild.textContent = `${n}×`;
            btn.setAttribute('aria-expanded', open ? 'true' : 'false');
            btn.setAttribute('aria-label', `${copiesTip(g)}. ${open ? 'Hide' : 'List'} them.`);
            btn.setAttribute('data-tip', copiesTip(g));
            if (more) {
                btn.classList.remove('is-up');
                void btn.offsetWidth;      // start the animation again
                btn.classList.add('is-up');
            }
        } else if (btn) {
            btn.remove();
        }
        el.classList.toggle('is-open', open);
        const old = el.querySelector('.lv-subs');
        if (old) old.remove();
        if (open) el.append(node(copiesHTML(g)));
    }
    // Under the row's own line: its copies, then its map.
    const subs = copiesBlock(g);
    const below = subs + (el._map ? mapBlock() : 0);
    el.style.paddingBottom = below ? `${below}px` : '';
    if (el._map) el._map.host.style.top = subs ? `calc(var(--lv-row-h) + ${subs}px)` : '';
}

function toggleCopies(rowEl, want) {
    const g = vlist.itemFor(rowEl);
    if (!g || g.copies.length < 2) return;
    const open = expanded.has(g.key);
    if (want === open) return;
    if (open) expanded.delete(g.key);
    else expanded.add(g.key);
    drawCopies(rowEl, g);
    vlist.remeasure();
}

function openCopy(g, i) {
    const many = g.copies.length > 1;
    ctx.openPacket(g.copies[i] || g.p, many ? { copies: g.copies } : undefined);
}

function createRow(g) {
    const p = g.p;
    const type = packetTypeOf(p);
    // A packet the radio overheard names its two ends itself; the stored sender is a placeholder.
    const ends = packetParties(p);
    const el = node(html`
        <div class="lv-row${ends ? ' is-overheard' : ''}" role="row" tabindex="0" data-kind="${type.kind}">
            <span class="lv-time num" role="gridcell" data-tip="${fmtDateTime(p.timestamp)}">${fmtList(p.timestamp)}</span>
            <span class="lv-net" role="gridcell">${backendBadge(p.backend)}</span>
            <span class="lv-type" role="gridcell" title="${type.label}">${icon(type.icon)}<span>${type.label}</span></span>
            <span class="lv-main"><span class="lv-who" role="gridcell"><span class="lv-from truncate">${ends ? partyRef(ends.from) : fromRef(p)}</span>
                <span class="lv-arrow" aria-hidden="true">${icon('arrow-right')}</span><span class="lv-to truncate">${ends ? partyRef(ends.to) : destRef(p)}</span></span>
            <span class="lv-sum truncate" role="gridcell">${packetSummary(p)}</span></span>
            <span class="lv-sig" role="gridcell">${headSignal(g)}</span>
            <span class="lv-hops num" role="gridcell">${hopsHTML(p)}</span>
            <span class="lv-n" role="gridcell"></span>
        </div>`);
    if (showsMap(p)) {
        // The row keeps its one-line layout in the space above; the map fills the rest.
        el.classList.add('has-map');
        el._map = rowMap(p);
        el.append(el._map.host);
    }
    el._head = headOf(g);
    drawCopies(el, g);
    return el;
}

const uniqMode = () => !!filters.uniq;

function renderCount() {
    const n = rows.length;       // receptions loaded: what the server counts
    const g = groups.length;     // the packets they are
    const num = (v) => v.toLocaleString();
    let text = '';
    let tip = '';
    if (loadedOnce && !n) {
        text = 'No packets';
    } else if (loadedOnce) {
        let heard = '';
        if (filtered && total >= n && !uniqMode()) heard = `${num(n)} of ${num(total)}${totalCapped ? '+' : ''}`;
        else if (filtered) heard = `${num(n)}${exhausted ? '' : '+'}`;
        else if (total > n) heard = `${num(n)} of ${num(total)}`;
        const matching = filtered ? ' matching' : '';
        if (g < n) {
            // Some were heard more than once: count the packets, and say on request what they are made of.
            text = `${num(g)}${exhausted ? '' : '+'} packet${g === 1 ? '' : 's'}${matching}`;
            tip = `From ${heard || num(n)} receptions${matching}. A packet heard more than once is listed once.`;
        } else {
            text = heard ? `${heard}${matching}` : `${num(n)} packet${n === 1 ? '' : 's'}`;
        }
    }
    els.count.textContent = text;
    if (tip) els.count.setAttribute('data-tip', tip);
    else els.count.removeAttribute('data-tip');
    els.grid.setAttribute('aria-rowcount', String(g));
}

/** How many packets the rows held back would add to the list. */
function pendingPackets() {
    return pending.length ? Math.max(0, groupCopies(pending.concat(rows)).length - groups.length) : 0;
}

function renderPill() {
    const n = pendingPackets();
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
    lentNames = rememberLastHops(rows);
    groups = groupCopies(rows);
    // `flash` names rows; a packet new to the list is known by the row it was first heard as.
    vlist.setItems(groups, flash);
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
    // The first page may not fill the view, and then nothing is ever scrolled to ask for more.
    if (myKey === filterKey && vlist && !els.grid.hidden && nearEnd()) loadMore();
}

/** Whether the end of the list is in or near view. */
function nearEnd() {
    const g = els.grid;
    return g.scrollHeight - g.scrollTop - g.clientHeight < rowHeight() * 12;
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
    // A page of rows can be a handful of packets: go on until the view is full.
    if (myKey === filterKey && vlist && nearEnd()) loadMore();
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
    els.maps.setAttribute('aria-pressed', mapsOn ? 'true' : 'false');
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
    const mapsChanged = !!params.maps !== mapsOn;
    filters = next;
    filterKey = key;
    mapsOn = !!params.maps;      // a display choice, not a filter: it never refetches
    renderFilterUI();
    if (mapsChanged) vlist.invalidate();
    if (changed) {
        rows = [];
        keys = new Set();
        groups = [];
        expanded = new Set();
        vlist.setItems(groups);
        loadedOnce = false;
        renderCount();
        refreshHead({ reset: true });
    } else {
        refreshHead();
    }
}

function setFilter(partial) {
    ctx.router.go('live', { ...filters, maps: mapsOn ? '1' : '', ...partial }, { replace: true });
}

function clearFilters() {
    ctx.router.go('live', mapsOn ? { maps: '1' } : {}, { replace: true });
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
                <button class="btn lv-f-maps" type="button" aria-pressed="false" aria-label="Expand maps" data-tip="Show a map under every packet that carries a position">${icon('map')}<span>Expand maps</span></button>
                <button class="btn btn-ghost lv-clear" type="button" hidden>${icon('x')}<span>Clear</span></button>
                <span class="grow"></span>
                <span class="lv-count num faint" aria-live="polite"></span>
                <button class="btn lv-pause" type="button" aria-pressed="false"></button>
            </div>
            <div class="lv-cols" aria-hidden="true">
                <span>Time</span><span>Net</span><span>Type</span><span>From → To</span><span>Summary</span><span>Signal</span><span class="lv-hops">Hops</span><span class="lv-n">Heard</span>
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
            nodeChip: el.querySelector('.lv-node-chip'), uniq: el.querySelector('.lv-f-uniq'), maps: el.querySelector('.lv-f-maps'),
            clear: el.querySelector('.lv-clear'), count: el.querySelector('.lv-count'), pause: el.querySelector('.lv-pause'),
            pill: el.querySelector('.lv-pill'), grid: el.querySelector('.lv-grid'), state: el.querySelector('.lv-state'),
            more: el.querySelector('.lv-more'),
        });

        vlist = new VirtualList(els.grid, {
            rowHeight, heightOf, key: (g) => g.key, create: createRow, update: drawCopies, release: releaseRow,
        });
        renderPause();

        els.net.addEventListener('change', () => setFilter({ net: els.net.value }));
        els.type.addEventListener('change', () => setFilter({ type: els.type.value }));
        els.uniq.addEventListener('click', () => setFilter({ uniq: filters.uniq ? '' : '1' }));
        els.maps.addEventListener('click', () => setFilter({ maps: mapsOn ? '' : '1' }));
        els.clear.addEventListener('click', clearFilters);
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
            on(el, 'click', '[data-clear-filters]', clearFilters),
            on(el, 'click', '[data-retry]', () => refreshHead({ reset: true })),
            // Row → detail drawer. Nested controls (node names, links) keep their own behaviour.
            on(els.grid, 'click', '.lv-row', (e, rowEl) => {
                const g = vlist.itemFor(rowEl);
                if (!g) return;
                if (e.target.closest('[data-copies]')) { toggleCopies(rowEl); return; }
                const copy = e.target.closest('.lv-sub');
                if (copy) { openCopy(g, Number(copy.dataset.copy)); return; }
                if (e.target.closest('button, a, [data-node-id], [data-hop], .lv-map')) return; // the map pans and zooms
                if (String(window.getSelection())) return; // user is selecting text
                openCopy(g, 0);
            }),
            on(els.grid, 'keydown', '.lv-row', (e, rowEl) => {
                if (e.target !== rowEl) return;
                if (e.key === 'Enter' || e.key === ' ') {
                    e.preventDefault();
                    const g = vlist.itemFor(rowEl);
                    if (g) openCopy(g, 0);
                } else if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
                    e.preventDefault();
                    vlist.focusIndex(rowEl._index + (e.key === 'ArrowDown' ? 1 : -1));
                } else if (e.key === 'ArrowRight' || e.key === 'ArrowLeft') {
                    // As in a tree: right lists the times it was heard, left puts them away.
                    const g = vlist.itemFor(rowEl);
                    if (g && g.copies.length > 1) {
                        e.preventDefault();
                        toggleCopies(rowEl, e.key === 'ArrowRight');
                    }
                }
            }),
            ctx.store.subscribe('devices', renderNetOptions),
            ctx.store.subscribe('nodesVersion', debounce(() => { vlist.invalidate(); renderFilterUI(); }, 200)),
            ctx.store.subscribe('prefs', () => vlist.invalidate()),
            // Signing out — or a session expiring — must not leave private
            // messages on screen. Drop what is held, clear the grid, close any
            // open drawer, and refetch: the server sends no DMs to a signed-out
            // client, so the reset repopulates with public rows only.
            ctx.store.subscribe('auth', (a) => {
                if (a && a.authenticated) return;
                pending = [];
                setRows([]);
                ctx.closeDrawer();
                refreshHead({ reset: true });
            }),
        ];

        const onScroll = () => {
            if (atTop() && !paused && pending.length) flushPending();
            if (nearEnd()) loadMore();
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
        groups = [];
        expanded = new Set();
        pathReads.clear();
        pathGuess.clear();
        pending = [];
        filterKey = '';
        mapsOn = false;
        loadedOnce = false;
    },
};

export default view;
