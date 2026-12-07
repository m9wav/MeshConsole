/* DOM + escaping discipline.
 *
 * Rule: untrusted data (anything that came from the radio, the server or the user)
 * NEVER reaches innerHTML except through `html`, which escapes every interpolation.
 * `setHTML` refuses plain strings, so an unescaped string cannot be rendered by accident.
 */
import { ICONS } from '../../vendor/lucide/icons.js';

const ESC = { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;', '`': '&#96;' };

/** Escape a value for HTML text or attribute context. */
export function esc(value) {
    if (value === null || value === undefined) return '';
    return String(value).replace(/[&<>"'`]/g, (c) => ESC[c]);
}

class SafeHTML {
    constructor(s) { this.s = s; }
    toString() { return this.s; }
}

/** Mark a string as trusted markup. Only for fragments this code built itself. */
export function raw(s) {
    return s instanceof SafeHTML ? s : new SafeHTML(String(s ?? ''));
}

function interpolate(v) {
    if (v === null || v === undefined || v === false || v === true) return '';
    if (v instanceof SafeHTML) return v.s;
    if (Array.isArray(v)) return v.map(interpolate).join('');
    return esc(v);
}

/** Tagged template: html`<b>${untrusted}</b>` — every interpolation is escaped
 *  unless it is itself the result of html`` / raw() (or an array of those). */
export function html(strings, ...values) {
    let out = strings[0];
    for (let i = 0; i < values.length; i++) out += interpolate(values[i]) + strings[i + 1];
    return new SafeHTML(out);
}

/** Replace an element's content. Accepts only html``/raw() results or DOM nodes. */
export function setHTML(node, content) {
    if (content instanceof SafeHTML) {
        node.innerHTML = content.s;
    } else if (content instanceof Node) {
        node.replaceChildren(content);
    } else if (content === null || content === undefined || content === '') {
        node.replaceChildren();
    } else {
        throw new TypeError('setHTML requires html`` output or a DOM node; use textContent for plain strings');
    }
    return node;
}

/** Build a detached element (first element of the markup). */
export function node(content) {
    const t = document.createElement('template');
    setHTML(t, content);
    return t.content.firstElementChild;
}

/** Inline SVG icon from the vendored Lucide subset. */
export function icon(name, cls = '') {
    const body = ICONS[name] || ICONS['circle-help'];
    return new SafeHTML(
        `<svg class="icon${cls ? ' ' + esc(cls) : ''}" viewBox="0 0 24 24" aria-hidden="true" focusable="false">${body}</svg>`
    );
}

/** Replace <span data-icon="name"> placeholders inside root with icons. */
export function hydrateIcons(root = document) {
    root.querySelectorAll('[data-icon]').forEach((n) => {
        const name = n.getAttribute('data-icon');
        n.removeAttribute('data-icon');
        n.outerHTML = icon(name).s;
    });
}

export const $ = (sel, root = document) => root.querySelector(sel);
export const $$ = (sel, root = document) => Array.from(root.querySelectorAll(sel));

/** Delegated listener. handler(event, matchedElement). Returns an unsubscribe fn. */
export function on(root, type, selector, handler, opts) {
    const listener = (e) => {
        const start = e.target instanceof Element ? e.target : e.target && e.target.parentElement;
        const match = start && start.closest(selector);
        if (match && root.contains(match)) handler(e, match);
    };
    root.addEventListener(type, listener, opts);
    return () => root.removeEventListener(type, listener, opts);
}

/** Validate a URL string: http(s) only. Returns a URL or null. */
export function safeUrl(str) {
    try {
        const u = new URL(String(str));
        return u.protocol === 'http:' || u.protocol === 'https:' ? u : null;
    } catch (e) {
        return null;
    }
}

/** Turn plain text into a fragment with safe links (text nodes + <a>, never innerHTML). */
export function linkify(text) {
    const frag = document.createDocumentFragment();
    const str = String(text ?? '');
    const re = /https?:\/\/[^\s<>"'`]+/g;
    let last = 0;
    let m;
    while ((m = re.exec(str))) {
        let urlText = m[0].replace(/[.,;:!?)\]]+$/, '');
        const u = safeUrl(urlText);
        if (!u) continue;
        if (m.index > last) frag.append(str.slice(last, m.index));
        const a = document.createElement('a');
        a.href = u.href;
        a.target = '_blank';
        a.rel = 'noopener noreferrer nofollow';
        a.textContent = urlText;
        frag.append(a);
        last = m.index + urlText.length;
    }
    if (last < str.length) frag.append(str.slice(last));
    return frag;
}

export function debounce(fn, wait = 200) {
    let t = 0;
    const d = (...args) => {
        clearTimeout(t);
        t = setTimeout(() => fn(...args), wait);
    };
    d.cancel = () => clearTimeout(t);
    return d;
}

/** Trailing throttle with a hard max wait: bursts collapse into one call `wait` ms
 *  after the last event, but never later than `maxWait` ms after the first. */
export function throttleMax(fn, wait = 400, maxWait = 2000) {
    let timer = 0;
    let first = 0;
    const fire = () => {
        clearTimeout(timer);
        timer = 0;
        first = 0;
        fn();
    };
    const t = () => {
        const now = Date.now();
        if (!first) first = now;
        clearTimeout(timer);
        const remaining = Math.max(0, Math.min(wait, first + maxWait - now));
        timer = setTimeout(fire, remaining);
    };
    t.cancel = () => { clearTimeout(timer); timer = 0; first = 0; };
    return t;
}

export async function copyText(text) {
    try {
        await navigator.clipboard.writeText(text);
        return true;
    } catch (e) {
        const ta = document.createElement('textarea');
        ta.value = text;
        ta.setAttribute('readonly', '');
        ta.style.position = 'fixed';
        ta.style.opacity = '0';
        document.body.append(ta);
        ta.select();
        let ok = false;
        try { ok = document.execCommand('copy'); } catch (e2) { ok = false; }
        ta.remove();
        return ok;
    }
}

/** Pretty-print JSON as highlighted, fully escaped markup. */
export function jsonHTML(value) {
    let text;
    try { text = JSON.stringify(value, null, 2); } catch (e) { text = String(value); }
    if (text === undefined) text = 'undefined';
    const out = esc(text).replace(
        /(&quot;(?:\\.|(?!&quot;).)*?&quot;)(\s*:)?|\b(true|false|null)\b|(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)/g,
        (m, str, colon, lit, num) => {
            if (str) return colon ? `<span class="j-key">${str}</span>${colon}` : `<span class="j-str">${str}</span>`;
            if (lit) return `<span class="j-lit">${lit}</span>`;
            return `<span class="j-num">${num}</span>`;
        }
    );
    return new SafeHTML(out);
}

/** Read a CSS custom property from the document root (for charts). */
export function cssVar(name) {
    return getComputedStyle(document.documentElement).getPropertyValue(name).trim();
}

/** Trap Tab focus inside a container. Returns a release function. */
export function trapFocus(container) {
    const sel = 'a[href], button:not([disabled]), input:not([disabled]), select:not([disabled]), textarea:not([disabled]), [tabindex]:not([tabindex="-1"])';
    const handler = (e) => {
        if (e.key !== 'Tab') return;
        const items = $$(sel, container).filter((n) => n.offsetParent !== null || n === document.activeElement);
        if (!items.length) { e.preventDefault(); return; }
        const first = items[0];
        const last = items[items.length - 1];
        if (e.shiftKey && (document.activeElement === first || !container.contains(document.activeElement))) {
            e.preventDefault();
            last.focus();
        } else if (!e.shiftKey && document.activeElement === last) {
            e.preventDefault();
            first.focus();
        }
    };
    container.addEventListener('keydown', handler);
    return () => container.removeEventListener('keydown', handler);
}
