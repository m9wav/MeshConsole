/* Tools view: operator utilities behind one sub-navigation.
 *   #/tools?tool=traceroute[&dest=<id>] | advert | regions | export | alerts
 * Each tool is a small module with mount(el) / onRoute(params) / unmount(). */
import { createTraceroute } from './tools/traceroute.js';
import { createAdvert, createExport, createAlerts } from './tools/panels.js';
import { createRegions } from './tools/regions.js';

const TOOLS = [
    { id: 'traceroute', label: 'Traceroute', icon: 'route' },
    { id: 'advert', label: 'Flood advert', icon: 'megaphone' },
    { id: 'regions', label: 'Regions', icon: 'map-pin' },
    { id: 'export', label: 'Export', icon: 'download' },
    { id: 'alerts', label: 'Alerts', icon: 'bell' },
];

let ctx;
let el;
let cleanups = [];
let current = null;        // { id, mod }
let alertsSupported = true; // flips to false when /api/alerts is absent on this server
const els = {};

function make(id) {
    if (id === 'advert') return createAdvert(ctx);
    if (id === 'regions') return createRegions(ctx);
    if (id === 'export') return createExport(ctx);
    if (id === 'alerts') return createAlerts(ctx, { onUnsupported: () => { alertsSupported = false; syncTabs(); ctx.router.go('tools', { tool: 'traceroute' }, { replace: true }); } });
    return createTraceroute(ctx);
}

function syncTabs() {
    if (!el) return;
    els.tabs.querySelectorAll('[data-tool]').forEach((b) => {
        const on = current && b.dataset.tool === current.id;
        b.setAttribute('aria-selected', on ? 'true' : 'false');
        b.tabIndex = on ? 0 : -1;
        if (b.dataset.tool === 'alerts') b.hidden = !alertsSupported;
    });
}

function activate(id, params) {
    if (!TOOLS.some((t) => t.id === id) || (id === 'alerts' && !alertsSupported)) id = 'traceroute';
    if (!current || current.id !== id) {
        if (current) current.mod.unmount();
        els.panel.replaceChildren();
        els.panel.scrollTop = 0;
        const body = document.createElement('div');
        body.className = 'pane-pad tl-wrap';
        els.panel.append(body);
        current = { id, mod: make(id) };
        els.panel.setAttribute('aria-labelledby', `tl-tab-${id}`);
        current.mod.mount(body);
    }
    syncTabs();
    current.mod.onRoute(params || {});
}

export default {
    id: 'tools',
    title: 'Tools',
    icon: 'wrench',
    keywords: 'traceroute flood advert regions scope export alerts webhook download',

    mount(root, context) {
        ctx = context;
        el = root;
        const { html, icon } = ctx;
        ctx.setHTML(el, html`
            <div class="tabs tl-tabs" role="tablist" aria-label="Tools" data-tabs>
                ${TOOLS.map((t) => html`<button type="button" class="tab" role="tab" id="tl-tab-${t.id}" data-tool="${t.id}"
                    aria-selected="false" aria-controls="tl-panel" tabindex="-1">${icon(t.icon)} ${t.label}</button>`)}
            </div>
            <div class="pane-scroll" id="tl-panel" role="tabpanel" tabindex="-1" data-panel></div>`);
        els.tabs = el.querySelector('[data-tabs]');
        els.panel = el.querySelector('[data-panel]');
        cleanups = [
            ctx.on(el, 'click', '[data-tool]', (e, b) => ctx.router.go('tools', { tool: b.dataset.tool })),
            ctx.on(els.tabs, 'keydown', '[data-tool]', (e, b) => {
                if (e.key !== 'ArrowRight' && e.key !== 'ArrowLeft' && e.key !== 'Home' && e.key !== 'End') return;
                const tabs = Array.from(els.tabs.querySelectorAll('[data-tool]:not([hidden])'));
                let i = tabs.indexOf(b);
                i = e.key === 'Home' ? 0 : e.key === 'End' ? tabs.length - 1 : (i + (e.key === 'ArrowRight' ? 1 : -1) + tabs.length) % tabs.length;
                e.preventDefault();
                tabs[i].focus();
                ctx.router.go('tools', { tool: tabs[i].dataset.tool }, { replace: true });
            }),
        ];
    },

    onRoute(params) {
        activate(params.tool || 'traceroute', params);
    },

    unmount() {
        cleanups.forEach((c) => c());
        cleanups = [];
        if (current) current.mod.unmount();
        current = null;
        el = null;
    },
};
