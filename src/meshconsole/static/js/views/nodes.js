/* Nodes view: sortable, searchable, virtualised node table.
 *
 * It lists the nodes heard within the period the server sets (30 days unless the
 * station says otherwise). The others are still known and still open from a packet
 * or message of their own; a search that only they match says so.
 *
 * A switch at the head turns the page to the nodes that have gone quiet
 * (#/nodes?show=quiet): silent for longer than is normal for them, as the server
 * works it out (/api/quiet, laid out by nodes/quiet.js). The switch carries how
 * many there are, so the list does not have to be opened to know. */
import { html, setHTML, node, icon, on, debounce, cssVar } from '../lib/dom.js';
import { VirtualList } from '../lib/vlist.js';
import { backendBadge } from '../lib/packets.js';
import { ago, fmtDateTime, parseTs } from '../lib/time.js';
import { nodeState } from '../lib/nodes.js';
import { renderQuiet } from './nodes/quiet.js';

const COLS = [
    { id: 'name', label: 'Node' },
    { id: 'id', label: 'ID' },
    { id: 'backend', label: 'Net' },
    { id: 'hw', label: 'Hardware' },
    { id: 'seen', label: 'Last heard' },
];
const STATE_TEXT = { online: 'Online', stale: 'Quiet', offline: 'Offline' };
const STATE_DOT = { online: 'dot-ok', stale: 'dot-warn', offline: '' };
const QUIET_FRESH = 120000; // the server works the answer out at most this often

let ctx;
let vlist;
let cleanups = [];
let mobileMq;
let params = { q: '', net: '', state: '', sort: 'seen', dir: 'desc', show: '' };
let view = [];
let loadError = null;
let root = null;
let quietSupported = true;
let quiet = null;         // the /api/quiet answer for the network chosen, or null
let quietNet = null;      // the network that answer (or the request for it) is for
let quietAt = 0;          // when it was last asked for
let quietError = null;
let quietAll = false;     // every quiet node listed, not only the ones heard most
let quietDrawn = null;    // what the quiet list was last drawn from, so that it is not drawn again for nothing
const els = {};

function rowHeight() {
    if (mobileMq && mobileMq.matches) return 56;
    return parseInt(cssVar('--row-h'), 10) || 34;
}

function createRow(n) {
    const state = nodeState(n.lastSeen);
    return node(html`
        <div class="nv-row" role="row" tabindex="0" data-state="${state}">
            <span class="nv-name" role="gridcell"><span class="dot ${STATE_DOT[state]}" data-tip="${STATE_TEXT[state]}"></span>
                <span class="truncate">${n.name}</span>${n.shortName && n.shortName !== n.name ? html`<span class="badge">${n.shortName}</span>` : ''}
                <span class="sr-only">${STATE_TEXT[state]}</span></span>
            <span class="nv-id mono truncate" role="gridcell">${n.id}</span>
            <span class="nv-net" role="gridcell">${backendBadge(n.backend)}</span>
            <span class="nv-hw truncate" role="gridcell">${n.hwModel ? n.hwModel.replace(/_/g, ' ') : html`<span class="faint">—</span>`}</span>
            <span class="nv-seen num" role="gridcell" data-tip="${n.lastSeen ? fmtDateTime(n.lastSeen) : 'Never heard'}">${n.lastSeen ? ago(n.lastSeen) : '—'}</span>
        </div>`);
}

/** Whether a node is in the network chosen and fits the search (q: lower case). */
function fits(n, q) {
    if (params.net && n.backend !== params.net) return false;
    return !q || n.name.toLowerCase().includes(q) || n.id.toLowerCase().includes(q) || n.shortName.toLowerCase().includes(q) || n.hwModel.toLowerCase().includes(q);
}

const days = (n) => `${n} day${n === 1 ? '' : 's'}`;

function compute() {
    const all = ctx.nodes.listed;
    const q = params.q.trim().toLowerCase();
    const counts = { online: 0, stale: 0, offline: 0 };
    let list = all.filter((n) => {
        if (!fits(n, q)) return false;
        const st = nodeState(n.lastSeen);
        counts[st]++;
        return !params.state || st === params.state;
    });
    const dir = params.dir === 'asc' ? 1 : -1;
    const ts = (n) => { const d = parseTs(n.lastSeen); return d ? d.getTime() : 0; };
    const cmp = {
        name: (a, b) => a.name.localeCompare(b.name, undefined, { sensitivity: 'base' }),
        id: (a, b) => a.id.localeCompare(b.id),
        backend: (a, b) => a.backend.localeCompare(b.backend) || a.name.localeCompare(b.name),
        hw: (a, b) => (a.hwModel || '￿').localeCompare(b.hwModel || '￿') || a.name.localeCompare(b.name),
        seen: (a, b) => ts(a) - ts(b),
    }[params.sort] || ((a, b) => ts(a) - ts(b));
    list = list.slice().sort((a, b) => dir * cmp(a, b));
    view = list;
    return counts;
}

const showingQuiet = () => params.show === 'quiet' && quietSupported;

/** The switch between the two lists, and the quiet one when it is the one shown. */
function renderMode() {
    if (!root) return;
    const on = showingQuiet();
    root.classList.toggle('nv-is-quiet', on);
    els.mode.hidden = !quietSupported;
    els.mode.querySelectorAll('button').forEach((b) => {
        const mine = (b.dataset.nvMode === 'quiet') === on;
        b.setAttribute('aria-checked', mine ? 'true' : 'false');
        b.tabIndex = mine ? 0 : -1;
    });
    const known = quiet && !quiet.reading;
    els.quietCount.hidden = !known;
    els.quietCount.textContent = known ? quiet.quiet.length.toLocaleString() : '';
    // Many gone at once, or a repeater no longer passing packets on: worth a look without being asked.
    const event = known && ((quiet.together || []).length || (quiet.passing_less || []).length);
    els.quietMark.hidden = !event;
    els.quietPane.hidden = !on;
    if (!on) { quietDrawn = null; return; }
    els.count.textContent = 'silent for longer than is normal for them';
    // The node list changes with every packet; this list only when it is asked for again.
    const from = [quiet, quietError, quietAll, params.net];
    if (quietDrawn && from.every((v, i) => v === quietDrawn[i])) return;
    quietDrawn = from;
    if (quiet) renderQuiet(els.quiet, quiet, ctx, { all: quietAll, net: params.net });
    else if (quietError) setHTML(els.quiet, ctx.ui.errorState({ title: 'Could not work out which nodes have gone quiet', text: quietError, retry: false }));
    else setHTML(els.quiet, ctx.ui.skeletonRows(8));
}

/** Asked for apart from the node list: working out every node's normal must not hold the page up. */
async function loadQuiet(force = false) {
    if (!quietSupported || !root) return;
    const net = params.net;
    const reading = quiet && quiet.reading;
    if (!force && quietNet === net && Date.now() - quietAt < (reading ? 30000 : QUIET_FRESH)) return;
    if (quietNet !== net) { quiet = null; quietAll = false; }
    quietNet = net;
    quietAt = Date.now();
    renderMode();
    try {
        const found = await ctx.api.get('/api/quiet', { params: { backend: net }, stream: 'nodes-quiet' });
        if (net !== params.net || !root) return;
        if (found && found.supported === false) quietSupported = false;
        quiet = found && found.supported !== false && Array.isArray(found.quiet) ? found : null;
        quietError = null;
    } catch (e) {
        if (ctx.api.isAbort(e) || !root) return;
        if (e.status === 404 || e.status === 405) quietSupported = false;
        if (net !== params.net) return;
        if (!quietSupported) quiet = null;
        else if (!quiet) quietError = e.message;      // otherwise keep showing the last answer
    }
    if (!quietSupported && params.show === 'quiet') { render(); return; }
    renderMode();
}

function render() {
    renderMode();
    if (showingQuiet()) return;
    if (!ctx.nodes.loaded) {
        if (loadError) {
            els.state.hidden = false;
            els.grid.hidden = true;
            setHTML(els.state, ctx.ui.errorState({ title: 'Could not load nodes', text: loadError }));
        }
        return;
    }
    const counts = compute();
    vlist.setItems(view);
    vlist.invalidate();
    const total = ctx.nodes.listed.length;
    const period = ctx.nodes.hideAfterDays;
    els.count.textContent = view.length === total
        ? `${total.toLocaleString()} node${total === 1 ? '' : 's'}${period ? ` heard in the last ${days(period)}` : ''}`
        : `${view.length.toLocaleString()} of ${total.toLocaleString()} nodes`;
    els.grid.setAttribute('aria-rowcount', String(view.length));

    // header sort state
    els.cols.querySelectorAll('[data-sort]').forEach((b) => {
        const on = b.dataset.sort === params.sort;
        if (on) b.setAttribute('aria-sort', params.dir === 'asc' ? 'ascending' : 'descending');
        else b.removeAttribute('aria-sort');
        const ic = b.querySelector('.nv-sort-ic');
        setHTML(ic, on ? icon(params.dir === 'asc' ? 'arrow-up' : 'arrow-down') : html``);
    });
    els.net.querySelectorAll('button').forEach((b) => b.setAttribute('aria-pressed', b.dataset.net === params.net ? 'true' : 'false'));
    setHTML(els.states, html`${['online', 'stale', 'offline'].map((s) => html`<button type="button" class="chip ${params.state === s ? 'chip-active' : ''}"
        data-state-filter="${s}" aria-pressed="${params.state === s ? 'true' : 'false'}"><span class="dot ${STATE_DOT[s]}"></span>${STATE_TEXT[s]} <b class="num">${counts[s]}</b></button>`)}`);
    if (els.search.value !== params.q && document.activeElement !== els.search) els.search.value = params.q;
    els.searchClear.hidden = !params.q;

    const empty = !view.length;
    els.state.hidden = !empty;
    els.grid.hidden = empty;
    if (empty) {
        // A node that has gone quiet is not listed, so a search for it finds nothing: say it is known, and why it is not here.
        const q = params.q.trim().toLowerCase();
        const anyListed = counts.online + counts.stale + counts.offline > 0;
        const quiet = period && q && !anyListed ? ctx.nodes.all.filter((n) => !ctx.nodes.isListed(n.lastSeen) && fits(n, q)).length : 0;
        const known = ctx.nodes.all.length;
        setHTML(els.state, total
            ? ctx.ui.emptyState({
                icon: 'search', title: 'No nodes match',
                text: quiet
                    ? (quiet === 1
                        ? `One node fits this search, but it has not been heard for ${days(period)}, so it is not listed.`
                        : `${quiet.toLocaleString()} nodes fit this search, but none has been heard for ${days(period)}, so they are not listed.`)
                    : 'Nothing fits this search and filter combination.',
                action: 'Clear filters', actionAttr: 'data-clear',
            })
            : period && known
                ? ctx.ui.emptyState({ icon: 'users', title: `No nodes heard in the last ${days(period)}`, text: 'A node is listed again as soon as a radio hears it.' })
                : ctx.ui.emptyState({ icon: 'users', title: 'No nodes heard yet', text: 'Nodes appear here once a radio hears their node info or advert.' }));
    }
}

async function load(force = false) {
    loadError = null;
    if (!ctx.nodes.loaded) {
        els.state.hidden = false;
        els.grid.hidden = true;
        setHTML(els.state, ctx.ui.skeletonRows(14));
    }
    try {
        await ctx.nodes.load({ force, maxAge: 20000 });
        render();
    } catch (e) {
        loadError = e.message;
        render();
    }
}

function setParams(partial, replace = true) {
    const next = { ...params, ...partial };
    ctx.router.go('nodes', {
        show: next.show, q: next.q, net: next.net, state: next.state,
        sort: next.sort === 'seen' ? '' : next.sort,
        dir: next.sort === 'seen' && next.dir === 'desc' ? '' : next.dir,
    }, { replace });
}

export default {
    id: 'nodes',
    title: 'Nodes',
    icon: 'users',
    keywords: 'devices stations repeaters directory quiet silent gone missing',

    mount(el, context) {
        ctx = context;
        root = el;
        mobileMq = window.matchMedia('(max-width: 860px)');
        setHTML(el, html`
            <div class="pane-head nv-head">
                <div class="seg nv-mode" role="radiogroup" aria-label="Which nodes to list" hidden>
                    <button type="button" role="radio" data-nv-mode="" aria-checked="true">All nodes</button>
                    <button type="button" role="radio" data-nv-mode="quiet" aria-checked="false">Gone quiet
                        <b data-quiet-count hidden></b><span class="dot dot-warn" data-quiet-mark hidden
                            data-tip="Many went quiet together, or a repeater has stopped passing packets on"></span></button>
                </div>
                <span class="input-wrap nv-search">${icon('search')}
                    <input class="input" type="search" placeholder="Search name, id or hardware…" aria-label="Search nodes">
                    <button type="button" class="input-clear" aria-label="Clear search" hidden>${icon('x')}</button></span>
                <div class="seg nv-net" role="group" aria-label="Network">
                    <button type="button" data-net="" aria-pressed="true">All</button>
                    <button type="button" data-net="meshtastic" aria-pressed="false">Meshtastic</button>
                    <button type="button" data-net="meshcore" aria-pressed="false">MeshCore</button>
                </div>
                <div class="nv-states" role="group" aria-label="Activity"></div>
                <span class="grow"></span>
                <span class="nv-count num faint" aria-live="polite"></span>
            </div>
            <div class="nv-cols" role="row">
                ${COLS.map((c) => html`<span role="columnheader"><button type="button" class="th-sort" data-sort="${c.id}">${c.label}<span class="nv-sort-ic"></span></button></span>`)}
            </div>
            <div class="nv-body">
                <div class="nv-grid pane-scroll" role="grid" aria-label="Nodes" tabindex="-1"></div>
                <div class="nv-state pane-scroll" hidden></div>
                <div class="nv-quiet pane-scroll" hidden><div class="card" data-quiet></div></div>
            </div>`);
        Object.assign(els, {
            search: el.querySelector('.nv-search input'), searchClear: el.querySelector('.nv-search .input-clear'),
            net: el.querySelector('.nv-net'), states: el.querySelector('.nv-states'), count: el.querySelector('.nv-count'),
            cols: el.querySelector('.nv-cols'), grid: el.querySelector('.nv-grid'), state: el.querySelector('.nv-state'),
            mode: el.querySelector('.nv-mode'), quietCount: el.querySelector('[data-quiet-count]'), quietMark: el.querySelector('[data-quiet-mark]'),
            quietPane: el.querySelector('.nv-quiet'), quiet: el.querySelector('[data-quiet]'),
        });
        vlist = new VirtualList(els.grid, { rowHeight, key: (n) => n.id, create: createRow });

        const onSearch = debounce(() => setParams({ q: els.search.value.trim() }), 160);
        els.search.addEventListener('input', onSearch);
        els.searchClear.addEventListener('click', () => { els.search.value = ''; setParams({ q: '' }); els.search.focus(); });
        const onMq = () => vlist.invalidate();
        mobileMq.addEventListener('change', onMq);

        const open = (rowEl) => {
            const n = vlist.itemFor(rowEl);
            if (n) ctx.openNode(n.id, n.name);
        };
        cleanups = [
            () => onSearch.cancel(),
            () => mobileMq.removeEventListener('change', onMq),
            on(el, 'click', '[data-net]', (e, b) => setParams({ net: b.dataset.net })),
            // Turning to the other list is a step Back undoes; each list keeps the network chosen.
            on(el, 'click', '[data-nv-mode]', (e, b) => { if (b.dataset.nvMode !== params.show) setParams({ show: b.dataset.nvMode }, false); }),
            on(els.mode, 'keydown', '[data-nv-mode]', (e, b) => {
                if (!['ArrowRight', 'ArrowLeft', 'ArrowDown', 'ArrowUp'].includes(e.key)) return;
                e.preventDefault();
                const next = b.dataset.nvMode === 'quiet' ? '' : 'quiet';
                setParams({ show: next }, false);
                requestAnimationFrame(() => { const t = els.mode && els.mode.querySelector(`[data-nv-mode="${next}"]`); if (t) t.focus(); });
            }),
            on(el, 'click', '[data-quiet-all]', () => { quietAll = !quietAll; renderMode(); }),
            on(el, 'click', '[data-state-filter]', (e, b) => setParams({ state: params.state === b.dataset.stateFilter ? '' : b.dataset.stateFilter })),
            on(el, 'click', '[data-sort]', (e, b) => {
                const id = b.dataset.sort;
                const dir = params.sort === id ? (params.dir === 'asc' ? 'desc' : 'asc') : (id === 'seen' ? 'desc' : 'asc');
                setParams({ sort: id, dir });
            }),
            on(el, 'click', '[data-clear]', () => ctx.router.go('nodes', {}, { replace: true })),
            on(el, 'click', '[data-retry]', () => load(true)),
            on(els.grid, 'click', '.nv-row', (e, rowEl) => { if (!String(window.getSelection())) open(rowEl); }),
            on(els.grid, 'keydown', '.nv-row', (e, rowEl) => {
                if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); open(rowEl); }
                else if (e.key === 'ArrowDown' || e.key === 'ArrowUp') { e.preventDefault(); vlist.focusIndex(rowEl._index + (e.key === 'ArrowDown' ? 1 : -1)); }
            }),
            ctx.store.subscribe('nodesVersion', () => render()),
            ctx.store.subscribe('prefs', () => vlist.invalidate()),
        ];
        const tick = setInterval(() => { if (!document.hidden) { render(); loadQuiet(); } }, 60000); // keep "last heard" honest
        cleanups.push(() => clearInterval(tick));
    },

    onRoute(p) {
        params = {
            q: p.q || '', net: p.net === 'meshtastic' || p.net === 'meshcore' ? p.net : '',
            state: STATE_TEXT[p.state] ? p.state : '',
            sort: COLS.some((c) => c.id === p.sort) ? p.sort : 'seen',
            dir: p.dir === 'asc' || p.dir === 'desc' ? p.dir : (COLS.some((c) => c.id === p.sort) && p.sort !== 'seen' ? 'asc' : 'desc'),
            show: p.show === 'quiet' ? 'quiet' : '',
        };
        if (ctx.nodes.loaded) render();
        else renderMode();
        load();
        loadQuiet();
    },

    onRefresh() {
        loadQuiet(); // no more often than the server works it out
    },

    unmount() {
        cleanups.forEach((c) => c());
        cleanups = [];
        if (vlist) vlist.destroy();
        vlist = null;
        ctx.api.cancel('nodes-quiet');
        root = null;
        quiet = null;
        quietNet = null;
        quietAt = 0;
        quietError = null;
        quietAll = false;
        quietDrawn = null;
    },
};
