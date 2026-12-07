/* Tiny observable store + event bus + persisted preferences. */

export function createStore(initial = {}) {
    const data = { ...initial };
    const subs = new Map(); // key -> Set<fn>
    return {
        get(key) { return data[key]; },
        set(key, value) {
            if (data[key] === value) return;
            data[key] = value;
            (subs.get(key) || []).forEach((fn) => { try { fn(value); } catch (e) { console.error(e); } });
        },
        /** Shallow-merge into an object-valued key and notify. */
        patch(key, partial) { this.set(key, { ...(data[key] || {}), ...partial }); },
        /** Subscribe; returns unsubscribe. Calls immediately when `now` is true. */
        subscribe(key, fn, now = false) {
            if (!subs.has(key)) subs.set(key, new Set());
            subs.get(key).add(fn);
            if (now) fn(data[key]);
            return () => subs.get(key).delete(fn);
        },
    };
}

export function createBus() {
    const subs = new Map();
    return {
        on(type, fn) {
            if (!subs.has(type)) subs.set(type, new Set());
            subs.get(type).add(fn);
            return () => subs.get(type).delete(fn);
        },
        emit(type, payload) {
            (subs.get(type) || []).forEach((fn) => { try { fn(payload); } catch (e) { console.error(e); } });
        },
    };
}

const PREF_KEY = 'mc.prefs';
const PREF_DEFAULTS = {
    theme: 'system',        // system | dark | light
    density: 'compact',     // compact | comfortable
    clock: '24',            // 24 | 12
    relativeTime: false,    // show "12s ago" instead of clock time in lists
    notify: false,          // desktop notification on new text messages (tab hidden)
};

function loadPrefs() {
    try {
        return { ...PREF_DEFAULTS, ...(JSON.parse(localStorage.getItem(PREF_KEY) || '{}') || {}) };
    } catch (e) {
        return { ...PREF_DEFAULTS };
    }
}

/** App-wide store. Keys:
 *   auth    {required, authenticated, known, configured, transmit_enabled, public_read}
 *   status  /status payload (+ fetchedAt)
 *   devices [{device_id,type,connected,name,local_node_id}]
 *   stream  'connecting' | 'live' | 'reconnecting' | 'polling' | 'paused' | 'offline'
 *   rate    packets heard in the last 60 s (number|null)
 *   prefs   persisted preferences
 *   nodesVersion  bumps when the node directory reloads
 */
export const store = createStore({
    auth: { required: true, authenticated: false, known: false, configured: true, transmit_enabled: true, public_read: true, setup_available: false, password_changeable: false },
    status: null,
    devices: [],
    stream: 'connecting',
    rate: null,
    prefs: loadPrefs(),
    nodesVersion: 0,
});

export const bus = createBus();

export function setPref(key, value) {
    const prefs = { ...store.get('prefs'), [key]: value };
    try { localStorage.setItem(PREF_KEY, JSON.stringify(prefs)); } catch (e) { /* private mode */ }
    store.set('prefs', prefs);
}

export function resolvedTheme(prefs = store.get('prefs')) {
    if (prefs.theme === 'dark' || prefs.theme === 'light') return prefs.theme;
    return window.matchMedia && window.matchMedia('(prefers-color-scheme: light)').matches ? 'light' : 'dark';
}

export function applyPrefs(prefs = store.get('prefs')) {
    const root = document.documentElement;
    const theme = resolvedTheme(prefs);
    if (root.getAttribute('data-theme') !== theme) {
        root.setAttribute('data-theme', theme);
        bus.emit('theme', theme);
    }
    root.setAttribute('data-density', prefs.density === 'comfortable' ? 'comfortable' : 'compact');
    const meta = document.querySelector('meta[name="theme-color"]');
    if (meta) meta.setAttribute('content', theme === 'light' ? '#f4f5f7' : '#0b0e13');
}
