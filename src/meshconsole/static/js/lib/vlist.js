/* Keyed virtual list. Only the rows in (and near) the viewport exist in the DOM;
 * a row element is created once per key and reused, so prepending new items never
 * rebuilds the list and a click can never land on a node that is being replaced.
 *
 * Rows are one height by default. Give `heightOf` to let some rows be taller
 * (the Live view does, for rows that carry a map or list a packet's copies).
 *
 * An item that changes without changing its key keeps its element. Give `update`
 * to be told when a row is shown for another object than it was last drawn for,
 * and call `remeasure()` when a row's height has changed. */

export class VirtualList {
    /**
     * @param {HTMLElement} scroller  the scrolling element
     * @param {object} o
     * @param {() => number} o.rowHeight   current height of an ordinary row in px
     * @param {(item:any, base:number) => number} [o.heightOf]  height of one row, for lists with taller rows
     * @param {(item:any) => string} o.key
     * @param {(item:any, index:number) => HTMLElement} o.create
     * @param {(el:HTMLElement, item:any) => void} [o.update]  called for a row that is kept while its item was replaced
     * @param {(el:HTMLElement) => void} [o.release]  called when a row element is discarded
     * @param {number} [o.overscan]  rows' worth of extra height rendered above and below the viewport
     */
    constructor(scroller, { rowHeight, heightOf = null, key, create, update = null, release = null, overscan = 10 }) {
        this.scroller = scroller;
        this.rowHeight = rowHeight;
        this.heightOf = heightOf;
        this.keyOf = key;
        this.create = create;
        this.update = update;
        this.release = release;
        this.overscan = overscan;
        this.items = [];
        this.els = new Map(); // key -> element
        this.fresh = new Set(); // keys to flash on first render
        this._tops = null;    // with heightOf: top of every row, plus the total height at the end
        this._base = 0;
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

    /* ── Geometry ──────────────────────────────────────────────────────── */

    /** Total height. With `heightOf`, also (re)builds the table of row tops when needed. */
    _measure(base) {
        const n = this.items.length;
        if (!this.heightOf) {
            this._tops = null;
            this._base = base;
            return n * base;
        }
        if (!this._tops || this._base !== base || this._tops.length !== n + 1) {
            const tops = new Array(n + 1);
            let y = 0;
            for (let i = 0; i < n; i++) {
                tops[i] = y;
                y += this.heightOf(this.items[i], base);
            }
            tops[n] = y;
            this._tops = tops;
            this._base = base;
        }
        return this._tops[n];
    }

    _top(i) {
        return this._tops ? this._tops[i] : i * this._base;
    }

    /** Index of the row that covers vertical offset y (clamped to the list). */
    _indexAt(y) {
        const n = this.items.length;
        if (!n) return 0;
        if (!this._tops) return Math.max(0, Math.min(n - 1, Math.floor(y / this._base)));
        let lo = 0;
        let hi = n - 1;
        while (lo < hi) {
            const mid = (lo + hi + 1) >> 1;
            if (this._tops[mid] <= y) lo = mid;
            else hi = mid - 1;
        }
        return lo;
    }

    _discard(el) {
        if (this.release) this.release(el);
        el.remove();
    }

    /** Replace the item array. `flash` is an optional iterable of keys to highlight once. */
    setItems(items, flash) {
        this.items = items;
        this._tops = null;
        if (flash) for (const k of flash) this.fresh.add(k);
        this.render();
    }

    /**
     * Drop all cached row elements (e.g. after a preference or name-directory
     * change, or when rows change height). With rows of different heights, the
     * row at the top of the viewport stays where it is.
     */
    invalidate() {
        const anchor = this.heightOf && this.items.length && this._base ? this._indexAt(this.scroller.scrollTop) : -1;
        const within = anchor >= 0 ? this.scroller.scrollTop - this._top(anchor) : 0;
        this.els.forEach((el) => this._discard(el));
        this.els.clear();
        this._tops = null;
        if (anchor >= 0) {
            // Heights may have changed. Size the list first (or the browser would
            // clamp the new offset to the old height), then put the same row back
            // at the top of the viewport, so the rows are drawn once, in place.
            this.spacer.style.height = `${this._measure(this.rowHeight())}px`;
            const top = this._top(anchor);
            const want = top + Math.min(Math.max(within, 0), this._top(anchor + 1) - top - 1);
            if (Math.abs(this.scroller.scrollTop - want) > 1) this.scroller.scrollTop = want;
        }
        this.render();
    }

    /** Rows have changed height (one was opened or closed): lay them out again, keeping every element. */
    remeasure() {
        this._tops = null;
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
        this.spacer.style.height = `${this._measure(h)}px`;
        const top = this.scroller.scrollTop;
        const view = this.scroller.clientHeight || 600;
        const extra = this.overscan * h;
        const first = total ? this._indexAt(Math.max(0, top - extra)) : 0;
        const last = total ? this._indexAt(top + view + extra) : -1;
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
            } else if (this.update && el._item !== item) {
                this.update(el, item);
            }
            el._item = item;
            const want = prev ? prev.nextSibling : this.spacer.firstChild;
            if (el !== want) this.spacer.insertBefore(el, want);
            prev = el;
            const y = this._top(i);
            if (el._y !== y) {
                el.style.transform = `translateY(${y}px)`;
                el._y = y;
            }
            if (this._tops) {
                const tall = this._tops[i + 1] - y;
                if (el._h !== tall) {
                    el.style.height = `${tall}px`;
                    el._h = tall;
                }
            }
            el.setAttribute('aria-rowindex', String(i + 1));
            el._index = i;
        }
        this.fresh.clear();
        for (const [key, el] of this.els) {
            if (!keep.has(key)) {
                if (el.contains(document.activeElement)) continue; // never drop the focused row
                this._discard(el);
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
        this._measure(this.rowHeight());
        const top = this.scroller.scrollTop;
        const view = this.scroller.clientHeight;
        const rowTop = this._top(i);
        const rowEnd = this._tops ? this._tops[i + 1] : rowTop + this._base;
        if (rowTop < top) this.scroller.scrollTop = rowTop;
        else if (rowEnd > top + view) this.scroller.scrollTop = Math.min(rowTop, rowEnd - view);
        this.render();
        const el = this.els.get(this.keyOf(this.items[i]));
        if (el) el.focus({ preventScroll: true });
    }

    destroy() {
        cancelAnimationFrame(this._raf);
        this.scroller.removeEventListener('scroll', this._onScroll);
        this._ro.disconnect();
        if (this.release) this.els.forEach((el) => this.release(el));
        this.els.clear();
        this.spacer.remove();
    }
}
