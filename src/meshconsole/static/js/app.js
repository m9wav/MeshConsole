/* MeshConsole app entry: shell, routing, status strip, live stream wiring. */
import { html, setHTML, icon, hydrateIcons, on, $ } from './lib/dom.js';
import { api } from './lib/api.js';
import { store, bus, applyPrefs, setPref, resolvedTheme } from './lib/state.js';
import { router } from './lib/router.js';
import { setServerOffset, fmtDuration } from './lib/time.js';
import { sse } from './lib/sse.js';
import { auth } from './lib/auth.js';
import { nodes } from './lib/nodes.js';
import { deviceLabel } from './lib/packets.js';
import { toast, initTooltips, openModal, errorState, closePopover, openPopover } from './lib/ui.js';
import { openPalette } from './lib/palette.js';
import { createContext } from './lib/ctx.js';
import { AUTHOR, REPO_URL } from './lib/brand.js';
import { initRoutePath } from './components/route-path.js';
import { initNodeDrawer } from './components/node-drawer.js';
import { VIEWS, DEFAULT_VIEW } from './views/registry.js';

const VERSION = (document.querySelector('meta[name="app-version"]') || {}).content || '';
const viewEl = $('#view');
const badges = new Map();
const mounted = new Map(); // view id -> { el, view }
let activeId = null;

const ctx = createContext({
    setBadge(id, count) {
        badges.set(id, count > 0 ? count : 0);
        renderNav();
    },
});

/* ── Navigation chrome ─────────────────────────────────────────────────── */
function navLink(v, cls) {
    const count = badges.get(v.id) || 0;
    return html`<a class="${cls}" href="#/${v.id}" data-nav="${v.id}" ${v.id === activeId ? html`aria-current="page"` : ''}>
        ${icon(v.icon)}<span>${v.title}</span>${count ? html`<span class="nav-badge" aria-label="${count} new">${count > 99 ? '99+' : count}</span>` : ''}</a>`;
}

function renderNav() {
    const primary = VIEWS.filter((v) => v.nav === 'primary');
    const secondary = VIEWS.filter((v) => v.nav === 'secondary');
    setHTML($('#rail-nav'), html`<div class="rail-label">Monitor</div>${primary.map((v) => navLink(v, 'nav-item'))}`);
    setHTML($('#rail-foot'), html`${secondary.map((v) => navLink(v, 'nav-item'))}`);
    const moreActive = secondary.some((v) => v.id === activeId);
    setHTML($('#tabbar'), html`${primary.map((v) => navLink(v, 'tab-item'))}
        <button type="button" class="tab-item" id="tab-more" aria-haspopup="dialog" ${moreActive ? html`aria-current="page"` : ''}>${icon('ellipsis')}<span>More</span></button>`);
}

function openMore() {
    const a = store.get('auth');
    const secondary = VIEWS.filter((v) => v.nav === 'secondary');
    const dark = resolvedTheme() === 'dark';
    const m = openModal({
        title: 'More',
        body: html`<div class="more-list">
            ${secondary.map((v) => html`<a class="nav-item" href="#/${v.id}" data-modal-close>${icon(v.icon)}<span>${v.title}</span></a>`)}
            <button type="button" class="nav-item" data-more="theme">${icon(dark ? 'sun' : 'moon')}<span>${dark ? 'Light' : 'Dark'} theme</span></button>
            ${a.configured === false && a.setup_available ? html`<button type="button" class="nav-item" data-more="auth">${icon('key-round')}<span>Choose operator password</span></button>`
                : a.required && a.configured !== false ? html`<button type="button" class="nav-item" data-more="auth">${icon(a.authenticated ? 'log-out' : 'log-in')}<span>${a.authenticated ? 'Sign out' : 'Sign in'}</span></button>` : ''}
        </div>
        <div class="more-credit"><span>MeshConsole <span class="mono">v${VERSION}</span> · by ${AUTHOR}</span>
            <a class="credit-link" href="${REPO_URL}" target="_blank" rel="noopener noreferrer">${icon('github')}<span>GitHub</span></a></div>`,
    });
    on(m.el, 'click', '[data-more]', (e, btn) => {
        const act = btn.getAttribute('data-more');
        m.close();
        if (act === 'theme') setPref('theme', dark ? 'light' : 'dark');
        else if (a.authenticated) auth.logout();
        else auth.login();
    });
}

/* ── Router → views ────────────────────────────────────────────────────── */
function safeCall(view, fn, ...args) {
    if (typeof view[fn] !== 'function') return undefined;
    try {
        return view[fn](...args);
    } catch (e) {
        console.error(`[view:${view.id}] ${fn} failed`, e);
        return undefined;
    }
}

function showView(route) {
    const view = VIEWS.find((v) => v.id === route.path);
    if (!view) {
        router.go(DEFAULT_VIEW, {}, { replace: true });
        return;
    }
    if (activeId !== view.id) {
        closePopover();
        const prev = activeId && mounted.get(activeId);
        if (prev) {
            if (prev.view.keepAlive) {
                prev.el.hidden = true;
                safeCall(prev.view, 'onHide');
            } else {
                safeCall(prev.view, 'unmount');
                prev.el.remove();
                mounted.delete(activeId);
            }
        }
        activeId = view.id;
        let entry = mounted.get(view.id);
        if (!entry) {
            const el = document.createElement('section');
            el.className = `pane pane-${view.id}`;
            el.setAttribute('aria-label', view.title);
            viewEl.append(el);
            entry = { el, view };
            mounted.set(view.id, entry);
            try {
                view.mount(el, ctx);
            } catch (e) {
                console.error(`[view:${view.id}] mount failed`, e);
                setHTML(el, errorState({ title: `${view.title} could not start`, text: 'Reload the page to try again.', retry: false }));
            }
        } else {
            entry.el.hidden = false;
        }
        $('#strip-title').textContent = view.title;
        document.title = `${view.title} · MeshConsole`;
        if (badges.get(view.id)) badges.set(view.id, 0);
        renderNav();
    }
    safeCall(view, 'onRoute', route.params || {});
}

/* ── Status strip ──────────────────────────────────────────────────────── */
const STREAM_TEXT = {
    connecting: 'Connecting…', live: 'Live', reconnecting: 'Reconnecting…', polling: 'Polling every 5 s',
    paused: 'Updates paused', offline: 'You are offline',
};
const STREAM_DOT = { connecting: '', live: 'dot-ok dot-pulse', reconnecting: 'dot-warn dot-pulse', polling: 'dot-info', paused: '', offline: 'dot-bad' };

function renderStream(state) {
    const el = $('#strip-stream');
    el.dataset.state = state;
    setHTML(el, html`<span class="dot ${STREAM_DOT[state] || ''}"></span><span class="text">${STREAM_TEXT[state] || state}</span>`);
    el.setAttribute('data-tip', state === 'live' ? 'Receiving packets as they are heard' : STREAM_TEXT[state] || '');
}

function renderRate(rate) {
    const el = $('#strip-rate');
    el.hidden = rate === null || rate === undefined;
    if (!el.hidden) setHTML(el, html`<b>${rate}</b> pkt/min`);
}

/* ── The station's radios: one mark in the strip, the list behind it ───── */
const STATE_TEXT = { connected: 'connected', reconnecting: 'not connected — retrying', down: 'not connected', idle: 'not posting' };
const STATE_DOT = { connected: 'dot-ok', reconnecting: 'dot-warn dot-pulse', down: 'dot-bad', idle: '' };
const STATE_ORDER = ['down', 'reconnecting', 'idle', 'connected'];     // the worst first

function radioOf(d) {
    const mc = d.type === 'meshcore';
    const name = deviceLabel(d, { bare: true });
    // connected | reconnecting (configured, link down, supervisor retrying) | down (never seen)
    // | idle (a feeder that is not posting: a radio on another computer, nothing here to retry)
    const state = d.connected ? 'connected' : d.feeder ? 'idle' : (d.local_node_id || name) ? 'reconnecting' : 'down';
    return {
        d, name, state,
        kind: mc ? 'MC' : d.type === 'meshtastic' ? 'MT' : (d.type || '?'),
        full: (mc ? 'MeshCore' : d.type === 'meshtastic' ? 'Meshtastic' : 'Radio') + (d.feeder ? ' feeder' : ''),
    };
}

/** "All 4 connected", "5 of 7 connected, 1 not connected — retrying, 1 not posting" */
function radiosSummary(radios) {
    const n = radios.length;
    const count = (state) => radios.filter((r) => r.state === state).length;
    const up = count('connected');
    const head = up < n ? `${up} of ${n} connected` : n === 1 ? 'Connected' : `All ${n} connected`;
    const rest = STATE_ORDER.filter((st) => st !== 'connected' && count(st)).map((st) => `${count(st)} ${STATE_TEXT[st]}`);
    return [head, ...rest].join(', ');
}

let radiosDrawn = '';
let radiosPop = null;

/** However many radios the station has, the strip carries one mark for them: the one
 *  radio by its name, or how many of them are connected. The list is behind it. */
function renderDevices(devices) {
    const el = $('#strip-devices');
    if (!devices || !devices.length) {
        radiosDrawn = '';
        setHTML(el, store.get('status')
            ? html`<span class="device-pill" data-connected="false">${icon('unplug')}<span class="label">No radios connected</span></span>`
            : html``);
        return;
    }
    const radios = devices.map(radioOf);
    // Drawn again only when what it shows has changed: its list may be open under it.
    const drawn = radios.map((r) => `${r.d.device_id}|${r.name}|${r.state}`).join('\n');
    if (drawn === radiosDrawn && el.firstElementChild) return;
    radiosDrawn = drawn;
    if (radiosPop && radiosPop.isConnected) closePopover();
    const up = radios.filter((r) => r.state === 'connected').length;
    const worst = STATE_ORDER.find((st) => radios.some((r) => r.state === st));
    const one = radios.length === 1 ? radios[0] : null;
    const label = one ? (one.name || (one.state === 'connected' ? one.full : 'offline'))
        : up === radios.length ? `${up} radios` : `${up} of ${radios.length} radios`;
    const tip = one ? `${one.full}${one.name ? ` · ${one.name}` : ''} · ${STATE_TEXT[one.state]}` : `Radios: ${radiosSummary(radios)}`;
    setHTML(el, html`<button type="button" class="device-pill" id="radios-open" aria-haspopup="dialog" aria-expanded="false"
            data-backend="${one ? one.d.type : ''}" data-connected="${up === radios.length ? 'true' : 'false'}" data-state="${worst}" data-tip="${tip}">
        <span class="dot ${STATE_DOT[worst]}"></span>${one ? html`<span class="kind">${one.kind}</span>` : icon('radio')}<span class="label truncate">${label}</span>${
        one ? '' : html`<span class="count num" aria-hidden="true">${up}/${radios.length}</span>`}
        <span class="sr-only">${one ? STATE_TEXT[one.state] : ''}</span></button>`);
}

function radiosPanel(radios) {
    return html`<div class="radios-pop">
        <div class="radios-head"><span>Radios</span><span class="faint">${radiosSummary(radios)}</span></div>
        <ul class="radios-list">${radios.map((r) => html`<li class="radios-item" data-state="${r.state}" data-backend="${r.d.type}">
            <span class="dot ${STATE_DOT[r.state]}"></span><span class="kind">${r.kind}</span>
            <span class="radios-text"><span class="radios-name truncate">${r.name || r.full}</span>
            <span class="radios-sub">${r.d.feeder ? (r.d.connected ? 'Feeder, posting' : 'Feeder, not posting') : STATE_TEXT[r.state]}<span data-heard="${r.d.device_id}"></span></span></span>
        </li>`)}</ul>
        <a class="radios-more" href="#/stats?show=radios">${icon('chart-column')}<span>Radio details in Stats</span></a>
    </div>`;
}

/** The list of radios under the strip's mark. When each last heard a packet is asked for
 *  as it opens: a radio can be connected, or a feeder posting, and hear nothing. */
async function openRadios(btn) {
    const pop = openPopover(btn, radiosPanel((store.get('devices') || []).map(radioOf)));
    radiosPop = pop;
    if (!pop) return;                                       // it was open: now it is shut
    try {
        const d = await api.get('/stats/devices', { stream: 'radios-panel' });
        if (!pop.isConnected) return;
        ((d && d.devices) || []).forEach((dev) => {
            const at = [...pop.querySelectorAll('[data-heard]')].find((h) => h.dataset.heard === dev.device_id);
            if (!at || dev.seconds_since_heard === undefined) return;        // (an older server does not say)
            at.textContent = Number.isFinite(dev.seconds_since_heard)
                ? ` · heard ${fmtDuration(dev.seconds_since_heard)} ago` : ' · nothing heard in a day';
        });
    } catch (e) { /* the list stands without it */ }
}

function renderAuthButton(a) {
    const btn = $('#auth-button');
    btn.hidden = !a.known || !a.required;
    if (btn.hidden) return;
    const off = a.configured === false;
    const setup = off && a.setup_available;
    setHTML(btn, a.authenticated ? icon('log-out') : setup ? icon('key-round') : icon('lock'));
    btn.dataset.state = setup ? 'setup' : off ? 'off' : a.authenticated ? 'in' : 'out';
    const label = setup ? 'Choose an operator password' : off ? 'Operator password not set' : a.authenticated ? 'Sign out' : 'Sign in';
    btn.setAttribute('aria-label', label);
    btn.setAttribute('data-tip', setup ? 'Finish setup: choose an operator password'
        : off ? 'Operator password not set — sending is disabled'
        : a.authenticated ? 'Signed in as operator — sign out' : 'Sign in for operator actions');
}

/* ── Server status polling ─────────────────────────────────────────────── */
const deviceNames = new Map();
let healthSupported = true;

async function pollStatus() {
    try {
        const s = await api.get('/status', { stream: 'status' });
        if (Number.isFinite(s.utc_offset_minutes)) setServerOffset(s.utc_offset_minutes);
        store.set('status', { ...s, fetchedAt: Date.now() });
        const list = Array.isArray(s.backends_list) ? s.backends_list : Object.values(s.backends || {});
        store.set('devices', list.map((d) => ({ ...d, name: deviceNames.get(d.device_id) || d.name || '' })));
    } catch (e) {
        if (!api.isAbort(e)) store.set('devices', store.get('devices').map((d) => ({ ...d, connected: false })));
    }
}

async function pollDeviceNames() {
    try {
        const d = await api.get('/stats/devices', { stream: 'device-names' });
        ((d && d.devices) || []).forEach((dev) => { if (dev.name) deviceNames.set(dev.device_id, dev.name); });
        store.set('devices', store.get('devices').map((dev) => ({ ...dev, name: deviceNames.get(dev.device_id) || dev.name })));
    } catch (e) { /* names are a nicety */ }
}

async function pollHealth() {
    if (!healthSupported) return;
    try {
        const h = await api.get('/api/health', { stream: 'health' });
        if (h && h.time && Number.isFinite(h.time.utc_offset_minutes)) setServerOffset(h.time.utc_offset_minutes);
        store.set('health', h);
    } catch (e) {
        if (e.status === 404 || e.status === 405) healthSupported = false;
    }
}

/* ── Desktop notifications for new text messages ───────────────────────── */
function maybeNotify(evt) {
    if (!store.get('prefs').notify || !document.hidden) return;
    if (!('Notification' in window) || Notification.permission !== 'granted') return;
    if (!/^TEXT_(MESSAGE|MSG)|^GRP_TXT/.test(String(evt.port_name || ''))) return;
    try {
        const n = new Notification('New mesh message', {
            body: `From ${nodes.name(evt.from_id, evt.from_id)}`, tag: 'mc-message', icon: '/static/icon-192.png',
        });
        n.onclick = () => { window.focus(); router.go('chat'); n.close(); };
    } catch (e) { /* some browsers need a service worker for notifications */ }
}

/* ── Service worker (offline shell only; see static/sw.js) ─────────────── */
async function registerServiceWorker() {
    const secure = location.protocol === 'https:' || location.hostname === 'localhost' || location.hostname === '127.0.0.1';
    if (!('serviceWorker' in navigator) || !secure) return;
    const sw = navigator.serviceWorker;
    // Browsers that used MeshConsole 3.x still run its worker, which answered several
    // JSON routes cache-first. When the v4 worker takes over from it, reload once so
    // nothing drawn from those stale answers survives the upgrade.
    let legacy = false;
    try {
        if (sw.controller && 'caches' in window) {
            legacy = (await caches.keys()).some((n) => n.startsWith('meshconsole-shell-'));
        }
    } catch (e) { /* storage blocked: nothing to clean up */ }
    if (legacy) {
        sw.addEventListener('controllerchange', () => {
            try {
                if (sessionStorage.getItem('mc.sw-upgraded')) return;
                sessionStorage.setItem('mc.sw-upgraded', '1');
            } catch (e) { /* private mode: reload anyway, the legacy cache is gone by now */ }
            location.reload();
        }, { once: true });
    }
    try {
        const reg = await sw.register('/service-worker.js');
        if (legacy && reg && reg.update) await reg.update();
    } catch (e) { /* the PWA shell is optional */ }
}

/* ── Boot ──────────────────────────────────────────────────────────────── */
function boot() {
    hydrateIcons();
    initTooltips();
    applyPrefs();
    store.subscribe('prefs', applyPrefs);
    if (window.matchMedia) {
        window.matchMedia('(prefers-color-scheme: light)').addEventListener('change', () => applyPrefs());
    }

    const isMac = /Mac|iPhone|iPad/.test(navigator.platform || navigator.userAgent);
    $('#palette-kbd').textContent = isMac ? '⌘K' : 'Ctrl K';

    initNodeDrawer({ getAuth: () => store.get('auth') });
    initRoutePath({
        openNode: (id) => ctx.openNode(id),
        filterByNode: (id) => { ctx.closeDrawer(); router.go('live', { node: id }); },
    });

    // One delegated handler makes every [data-node-id] in the app open the node drawer.
    on(document, 'click', '[data-node-id]', (e, el) => {
        e.preventDefault();
        e.stopPropagation();
        ctx.openNode(el.getAttribute('data-node-id'), el.getAttribute('data-node-name') || '');
    });
    // A channel message's sender that is known by name only opens what was heard under the name.
    on(document, 'click', '[data-sender]', (e, el) => {
        e.preventDefault();
        e.stopPropagation();
        ctx.openNode(el.getAttribute('data-sender'), el.getAttribute('data-sender'));
    });

    const showPalette = () => openPalette({ views: VIEWS, openNode: (id, name) => ctx.openNode(id, name) });
    $('#palette-open').addEventListener('click', showPalette);
    document.addEventListener('keydown', (e) => {
        if ((e.ctrlKey || e.metaKey) && !e.altKey && e.key.toLowerCase() === 'k') {
            e.preventDefault();
            showPalette();
        }
    });
    $('#auth-button').addEventListener('click', () => (store.get('auth').authenticated ? auth.logout() : auth.login()));
    on(document, 'click', '#tab-more', openMore);
    on($('#strip-devices'), 'click', '#radios-open', (e, btn) => openRadios(btn));

    store.subscribe('stream', renderStream, true);
    store.subscribe('rate', renderRate, true);
    store.subscribe('devices', renderDevices, true);
    store.subscribe('auth', renderAuthButton, true);
    store.subscribe('auth', renderNav);

    // Live events → active view only (hidden keep-alive views catch up in onRoute).
    bus.on('packet', (evt) => {
        maybeNotify(evt);
        const entry = activeId && mounted.get(activeId);
        if (entry) safeCall(entry.view, 'onPacketEvent', evt);
        // Hidden keep-alive views may keep a nav badge current without rendering.
        mounted.forEach((m, id) => { if (id !== activeId) safeCall(m.view, 'onBackgroundPacket', evt); });
    });
    bus.on('refresh', (info) => {
        const entry = activeId && mounted.get(activeId);
        if (entry) safeCall(entry.view, 'onRefresh', info);
    });

    renderNav();

    // Views convert time windows with the server's UTC offset and gate operator UI on
    // the auth state, so the first view mounts only once /status and /auth/status have
    // answered (or after a short grace period if the server is slow or unreachable).
    const ready = Promise.all([auth.refresh(), pollStatus()]);
    const grace = new Promise((resolve) => setTimeout(resolve, 2500));
    Promise.race([ready, grace]).then(() => {
        router.onChange(showView);
        if (!router.route.path) router.go(DEFAULT_VIEW, {}, { replace: true });
        else showView(router.route);
    });
    ready.then(pollDeviceNames);
    ready.then(() => auth.offerSetup());   // first-run appliance: welcome dialog
    pollHealth();
    nodes.load().catch(() => {});
    setInterval(() => { if (!document.hidden) pollStatus(); }, 15000);
    setInterval(() => { if (!document.hidden) { pollDeviceNames(); pollHealth(); auth.refresh(); nodes.load().catch(() => {}); } }, 60000);
    document.addEventListener('visibilitychange', () => { if (!document.hidden) { pollStatus(); auth.refresh(); } });
    sse.start();

    registerServiceWorker();

    window.addEventListener('unhandledrejection', (e) => {
        if (api.isAbort(e.reason)) e.preventDefault();
    });
}

boot();
