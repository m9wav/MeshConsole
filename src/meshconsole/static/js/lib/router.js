/* Hash router: #/view?key=value — every view and filter is linkable. */

const listeners = new Set();
let current = parse(location.hash);

export function parse(hash) {
    const h = (hash || '').replace(/^#\/?/, '');
    const q = h.indexOf('?');
    const path = (q === -1 ? h : h.slice(0, q)).replace(/\/+$/, '');
    const params = {};
    if (q !== -1) {
        for (const [k, v] of new URLSearchParams(h.slice(q + 1))) params[k] = v;
    }
    return { path, params };
}

export function build(path, params = {}) {
    const qs = new URLSearchParams();
    for (const [k, v] of Object.entries(params)) {
        if (v === undefined || v === null || v === '' || v === false) continue;
        qs.set(k, v === true ? '1' : String(v));
    }
    const s = qs.toString();
    return `#/${path}${s ? '?' + s : ''}`;
}

function notify() {
    current = parse(location.hash);
    listeners.forEach((fn) => { try { fn(current); } catch (e) { console.error(e); } });
}

window.addEventListener('hashchange', notify);

export const router = {
    get route() { return current; },
    parse,
    build,
    /** Navigate. replace:true swaps the history entry (use for filter tweaks). */
    go(path, params = {}, { replace = false } = {}) {
        const target = build(path, params);
        if (target === location.hash) return;
        if (replace) {
            history.replaceState(null, '', target);
            notify();
        } else {
            location.hash = target;
        }
    },
    /** Merge params into the current route (null/'' removes a key). */
    update(partial, { replace = true } = {}) {
        this.go(current.path, { ...current.params, ...partial }, { replace });
    },
    onChange(fn) {
        listeners.add(fn);
        return () => listeners.delete(fn);
    },
};
