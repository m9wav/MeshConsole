"""The virtual list's geometry, exercised in Node.js with a tiny stand-in for the DOM.

Skipped where Node.js is not installed; CI has it.
"""

import os
import shutil
import subprocess

import pytest

NODE = shutil.which('node')
VLIST = os.path.normpath(os.path.join(os.path.dirname(__file__), '..', 'src', 'meshconsole',
                                      'static', 'js', 'lib', 'vlist.js'))

HARNESS = r"""
import assert from 'node:assert/strict';
import { pathToFileURL } from 'node:url';

class El {
    constructor() { this.style = {}; this.dataset = {}; this.kids = []; this.parent = null; this.attrs = {};
        this.classList = { add() {} }; this.scrollTop = 0; this.clientHeight = 600; }
    setAttribute(k, v) { this.attrs[k] = v; }
    append(c) { this.insertBefore(c, null); }
    insertBefore(c, ref) { if (c.parent) c.parent.drop(c); const i = ref ? this.kids.indexOf(ref) : this.kids.length;
        this.kids.splice(i, 0, c); c.parent = this; }
    drop(c) { this.kids.splice(this.kids.indexOf(c), 1); c.parent = null; }
    remove() { if (this.parent) this.parent.drop(this); }
    get firstChild() { return this.kids[0] || null; }
    get nextSibling() { if (!this.parent) return null; return this.parent.kids[this.parent.kids.indexOf(this) + 1] || null; }
    contains(x) { return x === this; }
    addEventListener() {} removeEventListener() {} focus() {}
}
globalThis.document = { createElement: () => new El(), activeElement: null };
globalThis.ResizeObserver = class { observe() {} disconnect() {} };
globalThis.requestAnimationFrame = () => 0;
globalThis.cancelAnimationFrame = () => {};

const { VirtualList } = await import(pathToFileURL(process.argv[2]).href);
const BASE = 34, TALL = 192;
const items = (n, from = 0) => Array.from({ length: n }, (_, i) => ({ id: `p${from + i}`, n: from + i }));
const shown = (list) => list.spacer.kids.map((el) => el._index);
const y = (el) => Number(/translateY\((-?[\d.]+)px\)/.exec(el.style.transform)[1]);

// 1. Rows of one height: the layout is unchanged from the simple i * height.
{
    const scroller = new El(); let made = 0;
    const list = new VirtualList(scroller, { rowHeight: () => BASE, key: (p) => p.id, create: () => { made++; return new El(); } });
    list.setItems(items(1000));
    assert.equal(list.spacer.style.height, `${1000 * BASE}px`);
    assert.deepEqual([shown(list)[0], shown(list).at(-1)], [0, Math.floor((600 + 10 * BASE) / BASE)]);
    assert.ok(list.spacer.kids.every((el) => y(el) === el._index * BASE && el.style.height === undefined));
    scroller.scrollTop = 3400; list.render();
    assert.deepEqual([shown(list)[0], shown(list).at(-1)], [90, 127]);
    const before = made;
    list.setItems(items(3, -3).concat(list.items));           // three new packets on top
    assert.ok(made - before <= 3, 'existing rows are reused, not rebuilt');
    list.destroy();
}

// 2. Some rows taller: tops add up, rows are contiguous, and only what is near the viewport exists.
{
    const scroller = new El(); let tall = true; const released = [];
    const isTall = (p) => tall && p.n % 5 === 0;
    const list = new VirtualList(scroller, {
        rowHeight: () => BASE, heightOf: (p, base) => base + (isTall(p) ? TALL : 0), key: (p) => p.id,
        create: (p) => { const el = new El(); el.item = p; return el; }, release: (el) => released.push(el.item.id),
    });
    const all = items(1000);
    list.setItems(all);
    assert.equal(list.spacer.style.height, `${1000 * BASE + 200 * TALL}px`);
    const check = () => {
        const rows = list.spacer.kids;
        let expect = y(rows[0]);
        for (const el of rows) {
            assert.equal(y(el), expect, 'rows sit one under the other');
            const h = BASE + (isTall(el.item) ? TALL : 0);
            assert.equal(el.style.height, `${h}px`);
            expect += h;
        }
        const top = scroller.scrollTop, extra = 10 * BASE;
        assert.ok(y(rows[0]) <= Math.max(0, top - extra) && expect >= Math.min(top + 600 + extra, 1000 * BASE + (tall ? 200 * TALL : 0)),
            'the viewport and its margin are covered');
        assert.ok(rows.length <= 45, `only nearby rows exist (${rows.length})`);
        assert.deepEqual(shown(list), shown(list).map((_, i) => shown(list)[0] + i));
    };
    check();
    for (const top of [777, 5000, 36000, 72399 - 600, 0]) { scroller.scrollTop = top; list.render(); check(); }

    // rows that scroll away are handed to release exactly once
    scroller.scrollTop = 0; list.render(); released.length = 0;
    const first = list.spacer.kids.map((el) => el.item.id);
    scroller.scrollTop = 40000; list.render();
    assert.deepEqual([...released].sort(), [...first].sort());

    // 3. collapsing and expanding keeps the row at the top of the viewport where it is
    const topRow = () => list.spacer.kids.find((el) => y(el) <= scroller.scrollTop && y(el) + parseFloat(el.style.height) > scroller.scrollTop).item.id;
    const anchor = topRow(); released.length = 0;
    const live = list.spacer.kids.length;
    tall = false; list.invalidate();
    assert.equal(released.length, live, 'every row is released on a redraw');
    assert.equal(list.spacer.style.height, `${1000 * BASE}px`);
    assert.equal(topRow(), anchor); check();
    tall = true; list.invalidate();
    assert.equal(topRow(), anchor); check();

    // 4. keyboard focus lands on a row that is fully in view, even a tall one
    scroller.scrollTop = 0; list.render();
    list.focusIndex(40);                                                // a tall row (40 % 5 == 0) below the fold
    const el = list.spacer.kids.find((e) => e._index === 40);
    assert.ok(y(el) >= scroller.scrollTop && y(el) + BASE + TALL <= scroller.scrollTop + 600);

    released.length = 0; const left = list.spacer.kids.length;
    list.destroy();
    assert.equal(released.length, left, 'destroy releases what is left');
}

// 5. an empty list, and one shorter than the viewport
{
    const scroller = new El();
    const list = new VirtualList(scroller, { rowHeight: () => BASE, heightOf: (p, b) => b + TALL, key: (p) => p.id, create: () => new El() });
    list.setItems([]); assert.equal(list.spacer.kids.length, 0); assert.equal(list.spacer.style.height, '0px');
    list.invalidate();
    list.setItems(items(2)); assert.deepEqual(shown(list), [0, 1]);
    list.destroy();
}

// 6. an item that changes but keeps its key keeps its element: the view is told, and
//    asks for a new layout when the row has changed height (a packet's copies, listed)
{
    const scroller = new El(); let made = 0; const told = [];
    const open = new Set();
    const list = new VirtualList(scroller, { rowHeight: () => BASE, heightOf: (g, b) => b + (open.has(g.id) ? 3 * 28 : 0),
        key: (g) => g.id, create: () => { made++; return new El(); }, update: (el, g) => told.push([el, g]) });
    const first = items(40).map((g) => ({ ...g, copies: 1 }));
    list.setItems(first);
    const built = made;
    const el3 = list.spacer.kids[3];
    assert.equal(told.length, 0, 'a row just made is not also updated');
    list.render();
    assert.equal(told.length, 0, 'nor is one shown again for the same item');

    const next = first.map((g) => ({ ...g, copies: g.n === 3 ? 2 : 1 }));     // every item is a new object
    list.setItems(next);
    assert.equal(made, built, 'no row is rebuilt');
    assert.equal(list.spacer.kids[3], el3);
    assert.ok(told.length >= 20 && told.every(([el, g]) => el._index === g.n), 'each row on screen is told its new item');
    assert.equal(told.find(([el]) => el === el3)[1].copies, 2);
    assert.equal(list.itemFor({ closest: () => el3 }), next[3]);

    open.add('p3');                                         // the fourth row lists its copies
    list.remeasure();
    assert.equal(made, built);
    assert.equal(el3.style.height, `${BASE + 84}px`);
    assert.equal(y(list.spacer.kids[4]), 4 * BASE + 84, 'the rows below move down');
    assert.equal(list.spacer.style.height, `${40 * BASE + 84}px`);
    open.delete('p3');
    list.remeasure();
    assert.equal(y(list.spacer.kids[4]), 4 * BASE);
    list.destroy();
}
console.log('ok');
"""


@pytest.mark.skipif(NODE is None, reason='Node.js is not installed')
def test_virtual_list_geometry(tmp_path):
    harness = tmp_path / 'vlist-harness.mjs'
    harness.write_text(HARNESS, encoding='utf-8')
    run = subprocess.run([NODE, str(harness), VLIST], capture_output=True, text=True, timeout=120)
    assert run.returncode == 0, run.stdout + run.stderr
    assert run.stdout.strip().endswith('ok')
