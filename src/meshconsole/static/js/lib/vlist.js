/* Keyed virtual list. Only the rows in (and near) the viewport exist in the DOM;
 * a row element is created once per key and reused, so prepending new items never
 * rebuilds the list and a click can never land on a node that is being replaced. */

export class VirtualList {
    /**
     * @param {HTMLElement} scroller  the scrolling element
     * @param {object} o
     * @param {() => number} o.rowHeight   current row height in px
     * @param {(item:any) => string} o.key
     * @param {(item:any, index:number) => HTMLElement} o.create
     * @param {number} [o.overscan]
     */
    constructor(scroller, { rowHeight, key, create, overscan = 10 }) {
        this.scroller = scroller;
        this.rowHeight = rowHeight;
        this.keyOf = key;
        this.create = create;
        this.overscan = overscan;
        this.items = [];
        this.els = new Map(); // key -> element
        this.fresh = new Set(); // keys to flash on first render
        this.spacer = document.createElement('div');
        this.spacer.className = 'vlist-spacer';
        this.spacer.setAttribute('role', 'presentation');
        scroller.append(this.spacer);
        this._raf = 0;
        this._onScroll = () => this.schedule();
        scroller.addEventListener('scroll', this._onScroll, { passive: true });
        this._ro = new ResizeObserver(() => this.schedule());
        this._ro.observe(scroller);
    }

    /** Replace the item array. `flash` is an optional iterable of keys to highlight once. */
    setItems(items, flash) {
        this.items = items;
        if (flash) for (const k of flash) this.fresh.add(k);
        this.render();
    }

    /** Drop all cached row elements (e.g. after a preference or name-directory change). */
    invalidate() {
        this.els.forEach((el) => el.remove());
        this.els.clear();
        this.render();
    }

    schedule() {
        if (this._raf) return;
        this._raf = requestAnimationFrame(() => {
            this._raf = 0;
            this.render();
        });
    }

    render() {
        const h = this.rowHeight();
        const total = this.items.length;
        this.spacer.style.height = `${total * h}px`;
        const top = this.scroller.scrollTop;
        const view = this.scroller.clientHeight || 600;
        const first = Math.max(0, Math.floor(top / h) - this.overscan);
        const last = Math.min(total - 1, Math.ceil((top + view) / h) + this.overscan);
        const keep = new Set();
        let prev = null; // keeps DOM order equal to visual order (tab order, screen readers)
        for (let i = first; i <= last; i++) {
            const item = this.items[i];
            const key = this.keyOf(item);
            keep.add(key);
            let el = this.els.get(key);
            if (!el) {
                el = this.create(item, i);
                el.classList.add('vrow');
                el.dataset.key = key;
                if (this.fresh.has(key)) el.classList.add('is-new');
                this.els.set(key, el);
            }
            const want = prev ? prev.nextSibling : this.spacer.firstChild;
            if (el !== want) this.spacer.insertBefore(el, want);
            prev = el;
            const y = i * h;
            if (el._y !== y) {
                el.style.transform = `translateY(${y}px)`;
                el._y = y;
            }
            el.setAttribute('aria-rowindex', String(i + 1));
            el._index = i;
        }
        this.fresh.clear();
        for (const [key, el] of this.els) {
            if (!keep.has(key)) {
                if (el.contains(document.activeElement)) continue; // never drop the focused row
                el.remove();
                this.els.delete(key);
            }
        }
    }

    itemFor(el) {
        const row = el.closest('.vrow');
        return row ? this.items[row._index] : null;
    }

    scrollToTop() {
        this.scroller.scrollTop = 0;
        this.render();
    }

    /** Move keyboard focus to the row at index (scrolling it into view). */
    focusIndex(i) {
        if (i < 0 || i >= this.items.length) return;
        const h = this.rowHeight();
        const top = this.scroller.scrollTop;
        const view = this.scroller.clientHeight;
        if (i * h < top) this.scroller.scrollTop = i * h;
        else if ((i + 1) * h > top + view) this.scroller.scrollTop = (i + 1) * h - view;
        this.render();
        const el = this.els.get(this.keyOf(this.items[i]));
        if (el) el.focus({ preventScroll: true });
    }

    destroy() {
        cancelAnimationFrame(this._raf);
        this.scroller.removeEventListener('scroll', this._onScroll);
        this._ro.disconnect();
        this.els.clear();
        this.spacer.remove();
    }
}
