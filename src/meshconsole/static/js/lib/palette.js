/* Command palette (Ctrl/Cmd-K): jump to a view, find a node, run an action. */
import { html, icon, setHTML, on, debounce } from './dom.js';
import { openModal } from './ui.js';
import { nodes } from './nodes.js';
import { store, setPref, resolvedTheme } from './state.js';
import { router } from './router.js';
import { auth } from './auth.js';

let open = null;

function commands(views) {
    const a = store.get('auth');
    const list = views.map((v) => ({
        group: 'Go to', icon: v.icon, label: v.title, hint: `#/${v.id}`, keywords: `${v.id} ${v.keywords || ''}`,
        run: () => router.go(v.id),
    }));
    const dark = resolvedTheme() === 'dark';
    list.push(
        { group: 'Actions', icon: dark ? 'sun' : 'moon', label: `Switch to ${dark ? 'light' : 'dark'} theme`, keywords: 'theme dark light appearance', run: () => setPref('theme', dark ? 'light' : 'dark') },
        { group: 'Actions', icon: 'monitor', label: 'Use system theme', keywords: 'theme auto system', run: () => setPref('theme', 'system') },
        { group: 'Actions', icon: 'list', label: `Use ${store.get('prefs').density === 'compact' ? 'comfortable' : 'compact'} density`, keywords: 'density rows compact comfortable',
            run: () => setPref('density', store.get('prefs').density === 'compact' ? 'comfortable' : 'compact') },
        { group: 'Actions', icon: 'route', label: 'Traceroute…', keywords: 'trace route tools', run: () => router.go('tools', { tool: 'traceroute' }) },
        { group: 'Actions', icon: 'download', label: 'Export packets…', keywords: 'export csv json download tools', run: () => router.go('tools', { tool: 'export' }) },
    );
    if (a.required) {
        list.push(a.authenticated
            ? { group: 'Actions', icon: 'log-out', label: 'Sign out', keywords: 'logout auth', run: () => auth.logout() }
            : { group: 'Actions', icon: 'log-in', label: 'Sign in', keywords: 'login auth password', run: () => auth.login() });
    }
    return list;
}

function match(cmd, q) {
    if (!q) return true;
    const hay = `${cmd.label} ${cmd.keywords || ''}`.toLowerCase();
    return q.split(/\s+/).every((w) => hay.includes(w));
}

export function openPalette({ views, openNode }) {
    if (open) return;
    const modal = openModal({
        label: 'Command palette', className: 'palette', top: true,
        body: null,
        onClose: () => { open = null; },
    });
    open = modal;
    setHTML(modal.el, html`
        <div class="palette-input">${icon('search')}
            <input type="text" role="combobox" aria-expanded="true" aria-controls="palette-list" aria-autocomplete="list"
                   aria-label="Search views, nodes and actions" placeholder="Search views, nodes, actions…" autocomplete="off" spellcheck="false">
            <kbd>Esc</kbd></div>
        <div class="palette-list" id="palette-list" role="listbox" aria-label="Results"></div>
        <div class="palette-foot"><span><kbd>↑</kbd> <kbd>↓</kbd> move</span><span><kbd>Enter</kbd> open</span></div>`);
    const input = modal.el.querySelector('input');
    const listEl = modal.el.querySelector('.palette-list');
    let items = [];
    let active = 0;

    const render = () => {
        if (!items.length) {
            setHTML(listEl, html`<div class="palette-empty">Nothing matches “${input.value.trim()}”.</div>`);
            input.removeAttribute('aria-activedescendant');
            return;
        }
        let group = '';
        setHTML(listEl, html`${items.map((it, i) => {
            const head = it.group !== group ? html`<div class="palette-group" role="presentation">${it.group}</div>` : '';
            group = it.group;
            return html`${head}<button type="button" class="palette-item" role="option" id="pal-${i}" data-i="${i}" tabindex="-1"
                aria-selected="${i === active ? 'true' : 'false'}">${icon(it.icon)}<span class="truncate">${it.label}</span>${it.hint
                    ? html`<span class="hint">${it.hint}</span>` : ''}</button>`;
        })}`);
        input.setAttribute('aria-activedescendant', `pal-${active}`);
        const el = listEl.querySelector(`#pal-${active}`);
        if (el) el.scrollIntoView({ block: 'nearest' });
    };

    const compute = () => {
        const q = input.value.trim().toLowerCase();
        items = commands(views).filter((c) => match(c, q));
        if (q) {
            const found = nodes.search(q, 8).map((n) => ({
                group: 'Nodes', icon: 'radio-tower', label: n.name, hint: n.id, run: () => openNode(n.id, n.name),
            }));
            items = found.length && !items.some((c) => c.label.toLowerCase().startsWith(q)) ? found.concat(items) : items.concat(found);
        }
        active = 0;
        render();
    };

    const run = (i) => {
        const it = items[i];
        if (!it) return;
        modal.close();
        it.run();
    };

    input.addEventListener('input', debounce(compute, 60));
    input.addEventListener('keydown', (e) => {
        if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
            e.preventDefault();
            if (!items.length) return;
            active = (active + (e.key === 'ArrowDown' ? 1 : -1) + items.length) % items.length;
            render();
        } else if (e.key === 'Enter') {
            e.preventDefault();
            run(active);
        }
    });
    on(listEl, 'click', '.palette-item', (e, btn) => run(+btn.dataset.i));
    on(listEl, 'mousemove', '.palette-item', (e, btn) => {
        const i = +btn.dataset.i;
        if (i !== active) {
            const prev = listEl.querySelector('[aria-selected="true"]');
            if (prev) prev.setAttribute('aria-selected', 'false');
            btn.setAttribute('aria-selected', 'true');
            active = i;
        }
    });
    nodes.load().then(() => { if (open === modal && input.value.trim()) compute(); }).catch(() => {});
    compute();
    input.focus();
}
