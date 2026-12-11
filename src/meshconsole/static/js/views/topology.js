/* Topology: one space, four modes — Map, Backbone, Graph and Cinema — switched
 * by the segmented control and the hash (#/topology?mode=map|backbone|graph|cinema).
 *
 * Each mode is a sub-view module:
 *     { mount(el, ctx, host?), onRoute(params), onRefresh?(info), onPacketEvent?(evt), unmount() }
 * `el` is the mode's own container (fills the stage). Map and Graph also get
 * `host.tools`, a slot in the pane head for their toolbar, and so does
 * Backbone. Backbone and Cinema are loaded when first opened; Cinema renders
 * everything inside `el`. */
import mapMode from './topology/map.js';
import graphMode from './topology/graph.js';

const MODES = [
    { id: 'map', label: 'Map', icon: 'map', load: () => Promise.resolve(mapMode) },
    { id: 'backbone', label: 'Backbone', icon: 'activity', load: () => import('./topology/backbone.js').then((m) => m.default) },
    { id: 'graph', label: 'Graph', icon: 'waypoints', load: () => Promise.resolve(graphMode) },
    { id: 'cinema', label: 'Cinema', icon: 'film', load: () => import('./topology/cinema.js').then((m) => m.default) },
];

let ctx;
let root;
let els = {};
let cleanups = [];
let mode = null;         // id of the mounted (or mounting) mode
let sub = null;          // mounted sub-view
let token = 0;           // guards against a slow import finishing after another switch
let lastParams = {};

function safe(fn, ...args) {
    try { return fn && fn(...args); } catch (e) { console.error(e); return undefined; }
}

function teardownSub() {
    if (sub) safe(sub.unmount && sub.unmount.bind(sub));
    sub = null;
    if (els.stage) els.stage.replaceChildren();
    if (els.tools) els.tools.replaceChildren();
}

function renderSeg() {
    els.seg.querySelectorAll('button').forEach((b) => {
        const on = b.dataset.mode === mode;
        b.setAttribute('aria-checked', on ? 'true' : 'false');
        b.tabIndex = on ? 0 : -1;
    });
}

async function switchMode(next, params) {
    const def = MODES.find((m) => m.id === next) || MODES[0];
    const my = ++token;
    teardownSub();
    mode = def.id;
    renderSeg();
    root.dataset.mode = mode;

    const host = document.createElement('div');
    host.className = `tp-mode tp-mode-${mode}`;
    els.stage.append(host);

    let mod;
    try {
        mod = await def.load();
        if (!mod || typeof mod.mount !== 'function') throw new Error('This mode is not available in this build.');
    } catch (e) {
        if (my !== token) return;
        ctx.setHTML(host, ctx.ui.errorState({ title: `${def.label} could not be loaded`, text: e && e.message ? e.message : '' }));
        return;
    }
    if (my !== token) return;
    try {
        mod.mount(host, ctx, { tools: els.tools });
        sub = mod;
        safe(mod.onRoute && mod.onRoute.bind(mod), params);
    } catch (e) {
        console.error(e);
        sub = null;
        els.tools.replaceChildren();
        ctx.setHTML(host, ctx.ui.errorState({ title: `${def.label} failed to start`, text: e && e.message ? e.message : '' }));
    }
}

function go(next) {
    if (next === mode) return;
    // A mode switch is a real navigation step; each mode keeps only its own params.
    ctx.router.go('topology', next === 'map' ? {} : { mode: next });
}

export default {
    id: 'topology',
    title: 'Topology',
    icon: 'waypoints',
    keywords: 'map backbone trunks graph cinema network mesh links routes traffic',

    mount(el, c) {
        ctx = c;
        root = el;
        root.classList.add('tp');
        ctx.setHTML(el, ctx.html`
            <div class="pane-head tp-head">
                <div class="seg tp-seg" role="radiogroup" aria-label="Topology mode">
                    ${MODES.map((m) => ctx.html`<button type="button" role="radio" data-mode="${m.id}" aria-checked="false">${ctx.icon(m.icon)}<span>${m.label}</span></button>`)}
                </div>
                <div class="tp-tools" data-tools></div>
            </div>
            <div class="tp-stage" data-stage></div>`);
        els = {
            seg: el.querySelector('.tp-seg'),
            tools: el.querySelector('[data-tools]'),
            stage: el.querySelector('[data-stage]'),
        };
        cleanups = [
            ctx.on(els.seg, 'click', 'button[data-mode]', (e, b) => go(b.dataset.mode)),
            ctx.on(els.seg, 'keydown', 'button[data-mode]', (e, b) => {
                const i = MODES.findIndex((m) => m.id === b.dataset.mode);
                let j = -1;
                if (e.key === 'ArrowRight' || e.key === 'ArrowDown') j = (i + 1) % MODES.length;
                else if (e.key === 'ArrowLeft' || e.key === 'ArrowUp') j = (i - 1 + MODES.length) % MODES.length;
                else if (e.key === 'Home') j = 0;
                else if (e.key === 'End') j = MODES.length - 1;
                if (j < 0) return;
                e.preventDefault();
                go(MODES[j].id);
                requestAnimationFrame(() => {
                    const t = els.seg && els.seg.querySelector(`button[data-mode="${MODES[j].id}"]`);
                    if (t) t.focus();
                });
            }),
            ctx.on(els.stage, 'click', '.tp-mode > .state [data-retry]', () => switchMode(mode, lastParams)),
        ];
    },

    onRoute(params) {
        lastParams = params || {};
        const want = MODES.some((m) => m.id === lastParams.mode) ? lastParams.mode : 'map';
        if (want !== mode) switchMode(want, lastParams);
        else if (sub) safe(sub.onRoute && sub.onRoute.bind(sub), lastParams);
    },

    onRefresh(info) {
        if (sub) safe(sub.onRefresh && sub.onRefresh.bind(sub), info);
    },

    onPacketEvent(evt) {
        if (sub) safe(sub.onPacketEvent && sub.onPacketEvent.bind(sub), evt);
    },

    unmount() {
        token++;
        teardownSub();
        cleanups.forEach((c) => c());
        cleanups = [];
        mode = null;
        els = {};
        if (root) root.classList.remove('tp');
        root = null;
    },
};
