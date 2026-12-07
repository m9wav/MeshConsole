/* Node picker: turns a text <input> into an accessible combobox over the node
 * directory. onPick(node) fires for a chosen entry. Returns a cleanup function. */
import { html, setHTML, on, debounce } from '../lib/dom.js';
import { nodes } from '../lib/nodes.js';
import { backendBadge } from '../lib/packets.js';
import { agoLong } from '../lib/time.js';

let uid = 0;

export function attachNodePicker(input, { onPick, limit = 8, allowFreeText = false } = {}) {
    const id = `np-${++uid}`;
    const list = document.createElement('ul');
    list.className = 'np-list';
    list.id = id;
    list.setAttribute('role', 'listbox');
    list.hidden = true;
    input.setAttribute('role', 'combobox');
    input.setAttribute('aria-autocomplete', 'list');
    input.setAttribute('aria-expanded', 'false');
    input.setAttribute('aria-controls', id);
    input.setAttribute('autocomplete', 'off');
    input.setAttribute('spellcheck', 'false');
    document.getElementById('popover-root').append(list);

    let results = [];
    let active = -1;

    const place = () => {
        const r = input.getBoundingClientRect();
        list.style.left = `${Math.round(Math.min(r.left, window.innerWidth - 328))}px`;
        list.style.top = `${Math.round(r.bottom + 4)}px`;
        list.style.minWidth = `${Math.round(Math.max(r.width, 260))}px`;
    };

    const close = () => {
        list.hidden = true;
        active = -1;
        input.setAttribute('aria-expanded', 'false');
        input.removeAttribute('aria-activedescendant');
    };

    const render = () => {
        if (!results.length) {
            setHTML(list, html`<li class="np-empty" role="presentation">No matching nodes</li>`);
        } else {
            setHTML(list, html`${results.map((n, i) => html`<li class="np-item" role="option" id="${id}-${i}" data-i="${i}"
                aria-selected="${i === active ? 'true' : 'false'}">${backendBadge(n.backend)}<span class="truncate">${n.name}</span>
                <span class="faint mono np-id">${n.id}</span><span class="faint np-age">${n.lastSeen ? agoLong(n.lastSeen) : ''}</span></li>`)}`);
        }
        place();
        list.hidden = false;
        input.setAttribute('aria-expanded', 'true');
        if (active >= 0) input.setAttribute('aria-activedescendant', `${id}-${active}`);
        else input.removeAttribute('aria-activedescendant');
    };

    const search = debounce(async () => {
        const q = input.value.trim();
        if (!q) { close(); return; }
        await nodes.load().catch(() => {});
        if (document.activeElement !== input) return;
        results = nodes.search(q, limit);
        active = results.length ? 0 : -1;
        render();
    }, 120);

    const pick = (n) => {
        close();
        if (n && onPick) onPick(n);
    };

    const onInput = () => search();
    const onKey = (e) => {
        if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
            if (list.hidden) { search(); return; }
            e.preventDefault();
            if (!results.length) return;
            active = (active + (e.key === 'ArrowDown' ? 1 : -1) + results.length) % results.length;
            render();
        } else if (e.key === 'Enter') {
            if (!list.hidden && active >= 0) {
                e.preventDefault();
                pick(results[active]);
            } else if (allowFreeText && input.value.trim()) {
                e.preventDefault();
                pick({ id: input.value.trim(), name: input.value.trim(), free: true });
            }
        } else if (e.key === 'Escape' && !list.hidden) {
            e.stopPropagation();
            close();
        }
    };
    const onBlur = () => setTimeout(close, 120);

    input.addEventListener('input', onInput);
    input.addEventListener('keydown', onKey);
    input.addEventListener('blur', onBlur);
    const off = on(list, 'mousedown', '.np-item', (e, li) => {
        e.preventDefault(); // keep focus in the input
        pick(results[+li.dataset.i]);
    });

    return () => {
        search.cancel();
        off();
        input.removeEventListener('input', onInput);
        input.removeEventListener('keydown', onKey);
        input.removeEventListener('blur', onBlur);
        list.remove();
    };
}
