/* UI primitives: toasts, modal, drawer stack, popover, tooltips, state blocks. */
import { html, raw, setHTML, node, icon, on, trapFocus, $ } from './dom.js';

/* ── Toasts (aria-live region) ─────────────────────────────────────────── */
const TOAST_ICON = { info: 'info', ok: 'check', warn: 'triangle-alert', error: 'circle-alert' };
const recentToasts = new Map(); // dedupe identical messages for a short while

function showToast(kind, message, { title = '', duration } = {}) {
    const host = $('#toasts');
    if (!host) return;
    const key = `${kind}|${title}|${message}`;
    const now = Date.now();
    if (recentToasts.has(key) && now - recentToasts.get(key) < 4000) return; // no toast spam
    recentToasts.set(key, now);
    const t = node(html`
        <div class="toast" data-kind="${kind}" role="${kind === 'error' ? 'alert' : 'status'}">
            ${icon(TOAST_ICON[kind] || 'info')}
            <div class="toast-text">${title ? html`<b>${title}</b>` : ''}${message}</div>
            <button class="btn btn-ghost btn-sm btn-icon" type="button" aria-label="Dismiss">${icon('x')}</button>
        </div>`);
    const dismiss = () => {
        if (!t.isConnected) return;
        t.classList.add('is-leaving');
        setTimeout(() => t.remove(), 180);
    };
    t.querySelector('button').addEventListener('click', dismiss);
    host.append(t);
    while (host.children.length > 4) host.firstElementChild.remove();
    setTimeout(dismiss, duration ?? (kind === 'error' ? 7000 : 4000));
}

export const toast = {
    info: (m, o) => showToast('info', m, o),
    ok: (m, o) => showToast('ok', m, o),
    warn: (m, o) => showToast('warn', m, o),
    error: (m, o) => showToast('error', m, o),
};

/* ── Modal ─────────────────────────────────────────────────────────────── */
/**
 * openModal({ title, body, footer, className, top, onClose, label }) -> { el, close }
 * body/footer: html`` output or DOM nodes. Esc and backdrop click close it.
 */
export function openModal({ title = '', body, footer, className = '', top = false, onClose, label } = {}) {
    const host = $('#modal-root');
    const previous = document.activeElement;
    const backdrop = node(html`
        <div class="modal-backdrop${top ? ' is-top' : ''}">
            <div class="modal ${className}" role="dialog" aria-modal="true" aria-label="${label || title || 'Dialog'}">
                ${title ? html`<div class="modal-head"><h2>${title}</h2>
                    <button class="btn btn-ghost btn-icon" type="button" data-modal-close aria-label="Close">${icon('x')}</button></div>` : ''}
                <div class="modal-slot"></div>
            </div>
        </div>`);
    const modal = backdrop.firstElementChild;
    const slot = modal.querySelector('.modal-slot');
    if (body) {
        const b = document.createElement('div');
        b.className = 'modal-body';
        setHTML(b, body);
        slot.replaceWith(b);
    } else {
        slot.remove();
    }
    if (footer) {
        const f = document.createElement('div');
        f.className = 'modal-foot';
        setHTML(f, footer);
        modal.append(f);
    }
    let closed = false;
    const release = trapFocus(modal);
    const close = (result) => {
        if (closed) return;
        closed = true;
        release();
        document.removeEventListener('keydown', onKey, true);
        backdrop.remove();
        if (previous && previous.isConnected && typeof previous.focus === 'function') previous.focus();
        if (onClose) onClose(result);
    };
    const onKey = (e) => {
        if (e.key === 'Escape' && host.lastElementChild === backdrop) {
            e.stopPropagation();
            close();
        }
    };
    document.addEventListener('keydown', onKey, true);
    backdrop.addEventListener('mousedown', (e) => { if (e.target === backdrop) close(); });
    on(backdrop, 'click', '[data-modal-close]', () => close());
    host.append(backdrop);
    const auto = modal.querySelector('[autofocus]') || modal.querySelector('input, select, textarea, button:not([data-modal-close])');
    if (auto) auto.focus();
    return { el: modal, close };
}

/** Promise-based confirm dialog. */
export function confirmDialog({ title, message, confirmLabel = 'Confirm', danger = false }) {
    return new Promise((resolve) => {
        let answered = false;
        const m = openModal({
            title,
            body: html`<p class="muted">${message}</p>`,
            footer: html`<button class="btn" type="button" data-modal-close>Cancel</button>
                <button class="btn ${danger ? 'btn-danger' : 'btn-primary'}" type="button" data-confirm autofocus>${confirmLabel}</button>`,
            onClose: () => { if (!answered) resolve(false); },
        });
        m.el.querySelector('[data-confirm]').addEventListener('click', () => {
            answered = true;
            resolve(true);
            m.close();
        });
    });
}

/* ── Drawer (stack: opening a node from a packet keeps a Back button) ───── */
const drawerStack = []; // [{ title, subtitle, render(bodyEl) -> cleanup?, key }]
let drawerEl = null;
let drawerBackdrop = null;
let drawerCleanup = null;
let drawerReturnFocus = null;
let drawerRelease = null;

function renderDrawerTop() {
    if (drawerCleanup) { try { drawerCleanup(); } catch (e) { console.error(e); } drawerCleanup = null; }
    const top = drawerStack[drawerStack.length - 1];
    if (!top) return;
    const head = drawerEl.querySelector('.drawer-head');
    setHTML(head, html`
        ${drawerStack.length > 1 ? html`<button class="btn btn-ghost btn-icon" type="button" data-drawer-back aria-label="Back">${icon('chevron-left')}</button>` : ''}
        <div class="drawer-title"><h2 data-drawer-title></h2><div class="sub" data-drawer-sub></div></div>
        <div class="drawer-actions" data-drawer-actions></div>
        <button class="btn btn-ghost btn-icon" type="button" data-drawer-close aria-label="Close panel">${icon('x')}</button>`);
    const api = {
        setTitle(title, sub = '') {
            head.querySelector('[data-drawer-title]').textContent = title || '';
            const s = head.querySelector('[data-drawer-sub]');
            s.textContent = sub || '';
            s.hidden = !sub;
            drawerEl.setAttribute('aria-label', title || 'Details');
        },
        actions: head.querySelector('[data-drawer-actions]'),
        close: closeDrawer,
    };
    api.setTitle(top.title, top.subtitle);
    const body = drawerEl.querySelector('.drawer-body');
    body.replaceChildren();
    body.scrollTop = 0;
    drawerCleanup = top.render(body, api) || null;
}

/**
 * openDrawer({ key, title, subtitle, render(bodyEl, api) -> cleanup?, replace })
 * replace:true resets the stack (default when the drawer is closed).
 */
export function openDrawer(entry, { push = true } = {}) {
    const host = $('#drawer-root');
    if (!drawerEl) {
        drawerReturnFocus = document.activeElement;
        drawerBackdrop = node(html`<div class="drawer-backdrop"></div>`);
        drawerEl = node(html`<aside class="drawer" role="dialog" aria-modal="true" aria-label="Details">
            <div class="drawer-head"></div><div class="drawer-body"></div></aside>`);
        host.append(drawerBackdrop, drawerEl);
        drawerBackdrop.addEventListener('click', closeDrawer);
        on(drawerEl, 'click', '[data-drawer-close]', closeDrawer);
        on(drawerEl, 'click', '[data-drawer-back]', () => {
            drawerStack.pop();
            renderDrawerTop();
        });
        drawerRelease = trapFocus(drawerEl);
        document.addEventListener('keydown', drawerKey, true);
        // next frame so the transition runs
        requestAnimationFrame(() => {
            if (!drawerEl) return;
            drawerBackdrop.classList.add('is-open');
            drawerEl.classList.add('is-open');
        });
        drawerStack.length = 0;
    }
    const top = drawerStack[drawerStack.length - 1];
    if (top && entry.key && top.key === entry.key) {
        drawerStack[drawerStack.length - 1] = entry; // refresh same item
    } else if (push) {
        const existing = entry.key ? drawerStack.findIndex((d) => d.key === entry.key) : -1;
        if (existing !== -1) drawerStack.length = existing; // going back to an earlier item
        drawerStack.push(entry);
    } else {
        drawerStack.length = 0;
        drawerStack.push(entry);
    }
    renderDrawerTop();
    const closeBtn = drawerEl.querySelector('[data-drawer-close]');
    if (closeBtn) closeBtn.focus({ preventScroll: true });
}

function drawerKey(e) {
    if (e.key !== 'Escape' || !drawerEl) return;
    if ($('#modal-root').childElementCount || $('#popover-root .popover')) return;
    e.stopPropagation();
    closeDrawer();
}

export function closeDrawer() {
    if (!drawerEl) return;
    if (drawerCleanup) { try { drawerCleanup(); } catch (e) { console.error(e); } drawerCleanup = null; }
    document.removeEventListener('keydown', drawerKey, true);
    if (drawerRelease) drawerRelease();
    const el = drawerEl;
    const bd = drawerBackdrop;
    drawerEl = null;
    drawerBackdrop = null;
    drawerStack.length = 0;
    el.classList.remove('is-open');
    bd.classList.remove('is-open');
    setTimeout(() => { el.remove(); bd.remove(); }, 280);
    if (drawerReturnFocus && drawerReturnFocus.isConnected) drawerReturnFocus.focus({ preventScroll: true });
    drawerReturnFocus = null;
}

export function drawerIsOpen() {
    return !!drawerEl;
}

/* ── Popover (anchored, click-away / Esc to close) ─────────────────────── */
let popEl = null;
let popAnchor = null;

export function closePopover() {
    if (!popEl) return;
    popEl.remove();
    popEl = null;
    document.removeEventListener('mousedown', popAway, true);
    document.removeEventListener('keydown', popKey, true);
    window.removeEventListener('resize', closePopover);
    window.removeEventListener('scroll', popScroll, true);
    if (popAnchor && popAnchor.isConnected) {
        popAnchor.setAttribute('aria-expanded', 'false');
        popAnchor.focus({ preventScroll: true });
    }
    popAnchor = null;
}

function popAway(e) {
    if (popEl && !popEl.contains(e.target) && !(popAnchor && popAnchor.contains(e.target))) closePopover();
}

function popKey(e) {
    if (e.key === 'Escape') {
        e.stopPropagation();
        closePopover();
    }
}

function popScroll(e) {
    if (popEl && !popEl.contains(e.target)) closePopover();
}

/** openPopover(anchorEl, content) — content is html`` output or a DOM node. Returns the popover element. */
export function openPopover(anchor, content) {
    const same = popAnchor === anchor;
    closePopover();
    if (same) return null; // toggle
    popEl = document.createElement('div');
    popEl.className = 'popover';
    popEl.setAttribute('role', 'dialog');
    setHTML(popEl, content);
    $('#popover-root').append(popEl);
    popAnchor = anchor;
    anchor.setAttribute('aria-expanded', 'true');
    const r = anchor.getBoundingClientRect();
    const pr = popEl.getBoundingClientRect();
    let left = Math.min(Math.max(8, r.left), window.innerWidth - pr.width - 8);
    let top = r.bottom + 6;
    if (top + pr.height > window.innerHeight - 8) top = Math.max(8, r.top - pr.height - 6);
    popEl.style.left = `${Math.round(left)}px`;
    popEl.style.top = `${Math.round(top)}px`;
    document.addEventListener('mousedown', popAway, true);
    document.addEventListener('keydown', popKey, true);
    window.addEventListener('resize', closePopover);
    window.addEventListener('scroll', popScroll, true);
    const first = popEl.querySelector('button, a[href]');
    if (first) first.focus({ preventScroll: true });
    return popEl;
}

/* ── Tooltips: any element with data-tip="text" (textContent only) ─────── */
let tipEl = null;

function hideTip() {
    if (tipEl) { tipEl.remove(); tipEl = null; }
}

function showTip(target) {
    hideTip();
    const text = target.getAttribute('data-tip');
    if (!text) return;
    tipEl = document.createElement('div');
    tipEl.className = 'tooltip';
    tipEl.setAttribute('role', 'tooltip');
    tipEl.textContent = text;
    document.body.append(tipEl);
    const r = target.getBoundingClientRect();
    const tr = tipEl.getBoundingClientRect();
    let left = r.left + r.width / 2 - tr.width / 2;
    left = Math.min(Math.max(6, left), window.innerWidth - tr.width - 6);
    let top = r.top - tr.height - 6;
    if (top < 6) top = r.bottom + 6;
    tipEl.style.left = `${Math.round(left)}px`;
    tipEl.style.top = `${Math.round(top)}px`;
}

export function initTooltips() {
    on(document, 'mouseover', '[data-tip]', (e, t) => showTip(t));
    on(document, 'mouseout', '[data-tip]', hideTip);
    on(document, 'focusin', '[data-tip]', (e, t) => { if (t.matches(':focus-visible')) showTip(t); });
    document.addEventListener('focusout', hideTip);
    document.addEventListener('scroll', hideTip, true);
    document.addEventListener('mousedown', hideTip, true);
}

/* ── State blocks ──────────────────────────────────────────────────────── */
export function emptyState({ icon: ic = 'radio', title, text = '', action = '', actionAttr = 'data-state-action' }) {
    return html`<div class="state">${icon(ic)}<h3>${title}</h3>${text ? html`<p>${text}</p>` : ''}
        ${action ? html`<button class="btn" type="button" ${raw(actionAttr)}>${action}</button>` : ''}</div>`;
}

export function errorState({ title = 'Something went wrong', text = '', retry = true }) {
    return html`<div class="state state-error" role="alert">${icon('circle-alert')}<h3>${title}</h3>
        ${text ? html`<p>${text}</p>` : ''}
        ${retry ? html`<button class="btn" type="button" data-retry>${icon('refresh-cw')} Try again</button>` : ''}</div>`;
}

export function skeletonRows(count = 12) {
    const widths = [64, 44, 80, 180, 320, 70];
    const row = html`<div class="skeleton-row">${widths.map((w) => html`<span class="skeleton" style="width:${w}px"></span>`)}</div>`;
    return html`<div class="skeleton-rows" aria-hidden="true">${Array.from({ length: count }, () => row)}</div>`;
}
