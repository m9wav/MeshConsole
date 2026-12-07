/* Settings: appearance, time, notifications, session, about. */
import { html, setHTML, icon, on } from '../lib/dom.js';
import { fmtDuration, fmtDateTime } from '../lib/time.js';
import { AUTHOR, AUTHOR_URL, REPO_URL } from '../lib/brand.js';

let ctx;
let root;
let cleanups = [];

function seg(pref, options, label) {
    const current = ctx.prefs()[pref];
    return html`<div class="seg" role="radiogroup" aria-label="${label}">${options.map(([value, text, ic]) => html`
        <button type="button" role="radio" aria-checked="${String(current) === String(value) ? 'true' : 'false'}"
            data-pref="${pref}" data-value="${value}">${ic ? icon(ic) : ''}${text}</button>`)}</div>`;
}

function toggle(pref, label) {
    return html`<button type="button" class="switch" role="switch" aria-checked="${ctx.prefs()[pref] ? 'true' : 'false'}"
        data-toggle="${pref}" aria-label="${label}"></button>`;
}

function fmtBytes(b) {
    if (!Number.isFinite(b)) return '—';
    const u = ['B', 'KB', 'MB', 'GB', 'TB'];
    let i = 0;
    while (b >= 1024 && i < u.length - 1) { b /= 1024; i++; }
    return `${b.toFixed(b >= 100 || i === 0 ? 0 : 1)} ${u[i]}`;
}

function notifyState() {
    if (!('Notification' in window)) return 'unsupported';
    return Notification.permission; // default | granted | denied
}

function aboutRows() {
    const status = ctx.store.get('status');
    const health = ctx.store.get('health');
    const devices = ctx.store.get('devices') || [];
    const version = (document.querySelector('meta[name="app-version"]') || {}).content || '';
    const rows = [['Version', html`<span class="mono">v${version}</span>`]];
    const up = (health && health.uptime_seconds) ?? (status && status.server_uptime_seconds);
    if (Number.isFinite(up)) rows.push(['Server uptime', fmtDuration(up)]);
    rows.push(['Radios', devices.length
        ? html`${devices.filter((d) => d.connected).length} of ${devices.length} connected`
        : html`<span class="faint">none</span>`]);
    if (health && health.database) {
        const db = health.database;
        if (Number.isFinite(db.packets)) rows.push(['Stored packets', html`<span class="num">${db.packets.toLocaleString()}</span>`]);
        if (Number.isFinite(db.size_bytes)) rows.push(['Database size', html`<span class="num">${fmtBytes(db.size_bytes)}</span>`]);
        rows.push(['Retention', db.retention_days ? `${db.retention_days} days` : 'Keep everything']);
        if (db.oldest_packet) rows.push(['Oldest packet', fmtDateTime(db.oldest_packet, false)]);
    }
    if (health && Number.isFinite(health.sse_clients)) rows.push(['Live viewers', html`<span class="num">${health.sse_clients}</span>`]);
    return rows;
}

function render() {
    const a = ctx.store.get('auth');
    const ns = notifyState();
    const notifyHint = {
        unsupported: 'This browser does not support desktop notifications.',
        denied: 'Notifications are blocked for this site in your browser settings.',
        default: 'You will be asked for permission the first time you turn this on.',
        granted: 'Shown only while this tab is in the background.',
    }[ns];
    setHTML(root, html`
        <div class="pane-scroll"><div class="pane-pad st-wrap">
            <section class="card st-card">
                <div class="card-head">${icon('sun')} Appearance</div>
                <div class="card-body st-rows">
                    <div class="st-row"><div><div class="st-label">Theme</div><div class="field-hint">System follows your device setting.</div></div>
                        ${seg('theme', [['system', 'System', 'monitor'], ['dark', 'Dark', 'moon'], ['light', 'Light', 'sun']], 'Theme')}</div>
                    <div class="st-row"><div><div class="st-label">Density</div><div class="field-hint">Compact fits more rows on screen.</div></div>
                        ${seg('density', [['compact', 'Compact'], ['comfortable', 'Comfortable']], 'Density')}</div>
                </div>
            </section>

            <section class="card st-card">
                <div class="card-head">${icon('clock')} Time</div>
                <div class="card-body st-rows">
                    <div class="st-row"><div><div class="st-label">Clock</div><div class="field-hint">Times are shown in your local timezone.</div></div>
                        ${seg('clock', [['24', '24-hour'], ['12', '12-hour']], 'Clock format')}</div>
                    <div class="st-row"><div><div class="st-label">Relative times in lists</div><div class="field-hint">Show “42s” instead of the clock time.</div></div>
                        ${toggle('relativeTime', 'Relative times in lists')}</div>
                </div>
            </section>

            <section class="card st-card">
                <div class="card-head">${icon('bell')} Notifications</div>
                <div class="card-body st-rows">
                    <div class="st-row"><div><div class="st-label">Notify me about new text messages</div><div class="field-hint">${notifyHint}</div></div>
                        <button type="button" class="switch" role="switch" data-notify aria-label="Notify me about new text messages"
                            aria-checked="${ctx.prefs().notify && ns === 'granted' ? 'true' : 'false'}" ${ns === 'unsupported' || ns === 'denied' ? html`disabled` : ''}></button></div>
                </div>
            </section>

            <section class="card st-card">
                <div class="card-head">${icon('key-round')} Operator session</div>
                <div class="card-body st-rows">
                    <div class="st-row"><div><div class="st-label">${a.configured === false ? 'Operator password not set — sending is disabled'
                            : !a.required ? 'No password is set on this server' : a.authenticated ? 'Signed in as operator' : 'Viewing as guest'}</div>
                        <div class="field-hint">${a.configured === false && a.setup_available ? 'Choose an operator password to enable messages, traceroutes, direct messages and exports on this station.'
                            : a.configured === false ? 'Set auth_password in the [Security] section of config.ini and restart to enable messages, traceroutes, direct messages and exports.'
                            : !a.required ? 'Anyone who can open this page can send messages. Set auth_password in config.ini to protect it.'
                            : 'Sending messages, traceroutes, direct messages and exports need the operator password.'}</div></div>
                        ${a.configured === false && a.setup_available ? html`<button class="btn btn-primary" type="button" data-auth-setup>${icon('key-round')} Choose password</button>`
                            : a.required && a.configured !== false ? html`<button class="btn" type="button" data-auth>${icon(a.authenticated ? 'log-out' : 'log-in')} ${a.authenticated ? 'Sign out' : 'Sign in'}</button>` : ''}</div>
                    ${a.password_changeable && a.configured !== false ? html`
                    <div class="st-row" data-password-row><div><div class="st-label">Change operator password</div>
                        <div class="field-hint">${a.authenticated ? 'Replaces the password chosen when this station was set up. Other signed-in browsers are signed out.'
                            : 'Sign in first to change the password chosen when this station was set up.'}</div></div>
                        <button class="btn" type="button" data-auth-change ${a.authenticated ? '' : html`disabled`}>${icon('key-round')} Change password</button></div>` : ''}
                </div>
            </section>

            <section class="card st-card">
                <div class="card-head">${icon('info')} About this station</div>
                <div class="card-body"><dl class="kv">${aboutRows().map(([k, v]) => html`<dt>${k}</dt><dd>${v}</dd>`)}</dl>
                    <p class="st-links"><a href="${REPO_URL}" target="_blank" rel="noopener noreferrer">${icon('github')} MeshConsole on GitHub</a>
                        <span class="st-by">by <a href="${AUTHOR_URL}" target="_blank" rel="noopener noreferrer">${AUTHOR}</a></span></p></div>
            </section>

            <section class="card st-card">
                <div class="card-head">${icon('keyboard')} Keyboard</div>
                <div class="card-body"><dl class="kv st-keys">
                    <dt><kbd>Ctrl</kbd> / <kbd>⌘</kbd> + <kbd>K</kbd></dt><dd>Command palette: jump to a view, find a node, run an action</dd>
                    <dt><kbd>↑</kbd> <kbd>↓</kbd></dt><dd>Move between rows in Live and Nodes</dd>
                    <dt><kbd>Enter</kbd></dt><dd>Open the focused packet or node</dd>
                    <dt><kbd>Esc</kbd></dt><dd>Close the open panel, dialog or popover</dd>
                </dl></div>
            </section>
        </div></div>`);
}

export default {
    id: 'settings',
    title: 'Settings',
    icon: 'settings',
    keywords: 'preferences theme appearance notifications about',

    mount(el, context) {
        ctx = context;
        root = el;
        render();
        cleanups = [
            on(el, 'click', '[data-pref]', (e, b) => ctx.setPref(b.dataset.pref, b.dataset.value)),
            on(el, 'click', '[data-toggle]', (e, b) => ctx.setPref(b.dataset.toggle, !ctx.prefs()[b.dataset.toggle])),
            on(el, 'click', '[data-notify]', async () => {
                const want = !(ctx.prefs().notify && notifyState() === 'granted');
                if (want && notifyState() !== 'granted') {
                    let result = 'denied';
                    try { result = await Notification.requestPermission(); } catch (e) { result = 'denied'; }
                    if (result !== 'granted') {
                        ctx.setPref('notify', false);
                        ctx.toast.warn('Notifications were not allowed by the browser.');
                        render();
                        return;
                    }
                }
                ctx.setPref('notify', want);
            }),
            on(el, 'click', '[data-auth]', () => (ctx.store.get('auth').authenticated ? ctx.auth.logout() : ctx.auth.login())),
            on(el, 'click', '[data-auth-setup]', () => ctx.auth.setup()),
            on(el, 'click', '[data-auth-change]', () => ctx.auth.changePassword()),
            ctx.store.subscribe('prefs', render),
            ctx.store.subscribe('auth', render),
            ctx.store.subscribe('health', render),
            ctx.store.subscribe('devices', render),
        ];
    },

    onRoute() {},

    unmount() {
        cleanups.forEach((c) => c());
        cleanups = [];
    },
};
