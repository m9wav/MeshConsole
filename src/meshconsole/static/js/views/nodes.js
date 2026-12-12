/* Nodes view: sortable, searchable, virtualised node table.
 *
 * It lists the nodes heard within the period the server sets (30 days unless the
 * station says otherwise). The others are still known and still open from a packet
 * or message of their own; a search that only they match says so. */
import { html, setHTML, node, icon, on, debounce, cssVar } from '../lib/dom.js';
import { VirtualList } from '../lib/vlist.js';
import { backendBadge } from '../lib/packets.js';
import { ago, fmtDateTime, parseTs } from '../lib/time.js';
import { nodeState } from '../lib/nodes.js';

const COLS = [
    { id: 'name', label: 'Node' },
    { id: 'id', label: 'ID' },
    { id: 'backend', label: 'Net' },
    { id: 'hw', label: 'Hardware' },
    { id: 'seen', label: 'Last heard' },
];
const STATE_TEXT = { online: 'Online', stale: 'Quiet', offline: 'Offline' };
const STATE_DOT = { online: 'dot-ok', stale: 'dot-warn', offline: '' };

let ctx;
let vlist;
let cleanups = [];
let mobileMq;
let params = { q: '', net: '', state: '', sort: 'seen', dir: 'desc' };
let view = [];
let loadError = null;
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

function render() {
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
        q: next.q, net: next.net, state: next.state,
        sort: next.sort === 'seen' ? '' : next.sort,
        dir: next.sort === 'seen' && next.dir === 'desc' ? '' : next.dir,
    }, { replace });
}

export default {
    id: 'nodes',
    title: 'Nodes',
    icon: 'users',
    keywords: 'devices stations repeaters directory',

    mount(el, context) {
        ctx = context;
        mobileMq = window.matchMedia('(max-width: 860px)');
        setHTML(el, html`
            <div class="pane-head nv-head">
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
            </div>`);
        Object.assign(els, {
            search: el.querySelector('.nv-search input'), searchClear: el.querySelector('.nv-search .input-clear'),
            net: el.querySelector('.nv-net'), states: el.querySelector('.nv-states'), count: el.querySelector('.nv-count'),
            cols: el.querySelector('.nv-cols'), grid: el.querySelector('.nv-grid'), state: el.querySelector('.nv-state'),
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
        const tick = setInterval(() => { if (!document.hidden) render(); }, 60000); // keep "last heard" honest
        cleanups.push(() => clearInterval(tick));
    },

    onRoute(p) {
        params = {
            q: p.q || '', net: p.net === 'meshtastic' || p.net === 'meshcore' ? p.net : '',
            state: STATE_TEXT[p.state] ? p.state : '',
            sort: COLS.some((c) => c.id === p.sort) ? p.sort : 'seen',
            dir: p.dir === 'asc' || p.dir === 'desc' ? p.dir : (COLS.some((c) => c.id === p.sort) && p.sort !== 'seen' ? 'asc' : 'desc'),
        };
        if (ctx.nodes.loaded) render();
        load();
    },

    unmount() {
        cleanups.forEach((c) => c());
        cleanups = [];
        if (vlist) vlist.destroy();
        vlist = null;
    },
};
