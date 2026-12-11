"""What a node's panel counts as the node being heard, exercised in Node.js.

Skipped where Node.js is not installed; CI has it.
"""

import os
import shutil
import subprocess

import pytest

NODE = shutil.which('node')
JS = os.path.normpath(os.path.join(os.path.dirname(__file__), '..', 'src', 'meshconsole', 'static', 'js'))
NODES = os.path.join(JS, 'lib', 'nodes.js')
DRAWER = os.path.join(JS, 'components', 'node-drawer.js')

HARNESS = r"""
import assert from 'node:assert/strict';
import { pathToFileURL } from 'node:url';

const el = () => ({ style: {}, dataset: {}, setAttribute() {}, appendChild() {}, append() {}, classList: { add() {}, remove() {}, toggle() {} },
    addEventListener() {}, querySelector: () => null, querySelectorAll: () => [] });
globalThis.document = { createElement: el, documentElement: el(), body: el(), addEventListener() {}, querySelector: () => null,
    querySelectorAll: () => [], createDocumentFragment: el, createTextNode: () => ({}) };
globalThis.window = globalThis;
globalThis.localStorage = { getItem: () => null, setItem() {}, removeItem() {} };
globalThis.matchMedia = () => ({ matches: false, addEventListener() {} });
globalThis.location = { hash: '', origin: 'http://x', href: 'http://x/' };

const m = await import(pathToFileURL(process.argv[2]).href);
const node = (extra = {}) => ({ id: 'mc:1111aaaa2222', name: 'Hill Top', name_only: false,
    last_seen: '2026-08-14T22:25:00', packets_24h: 0, said_last: '2026-12-11T14:27:11', said_24h: 3, ...extra });

// 1. one node alone goes by the name: a message under it is the node being heard
{
    const h = m.heardAs(node(), 1);
    assert.equal(h.lastHeard, '2026-12-11T14:27:11'); assert.equal(h.bySaid, true); assert.equal(h.packets24h, 3);
    // The list of nodes may not have arrived yet: nothing known to share the name.
    assert.equal(m.heardAs(node(), 0).bySaid, true);
    // Heard for the first time by what it said.
    assert.equal(m.heardAs(node({ last_seen: null }), 1).lastHeard, '2026-12-11T14:27:11');
}

// 2. its own packets are newer: they stand, and the messages still count
{
    const h = m.heardAs(node({ last_seen: '2026-12-11T15:00:00', packets_24h: 4 }), 1);
    assert.equal(h.lastHeard, '2026-12-11T15:00:00'); assert.equal(h.bySaid, false); assert.equal(h.packets24h, 7);
}

// 3. several nodes go by the name: nothing says which of them spoke
{
    const h = m.heardAs(node(), 2);
    assert.equal(h.lastHeard, '2026-08-14T22:25:00'); assert.equal(h.bySaid, false); assert.equal(h.packets24h, 0);
}

// 4. nothing said, a sender known by name only, a Meshtastic node, no count to add to
assert.deepEqual(m.heardAs(node({ said_last: null, said_24h: 0 }), 1), { lastHeard: '2026-08-14T22:25:00', bySaid: false, packets24h: 0 });
assert.equal(m.heardAs({ id: 'Hill Top', name_only: true, last_seen: '2026-12-11T10:00:00', packets_24h: 2, said_last: '2026-12-11T14:00:00', said_24h: 9 }, 0).packets24h, 2);
assert.equal(m.heardAs({ id: '!11112222', last_seen: '2026-12-11T10:00:00', packets_24h: 5 }, 1).lastHeard, '2026-12-11T10:00:00');
assert.equal(m.heardAs(node({ packets_24h: null }), 1).packets24h, null);
assert.equal(m.heardAs(node({ last_seen: undefined, said_last: undefined }), 1).lastHeard, null);

// 5. the state shown follows it: three months silent by key, a message twenty minutes ago
{
    const ago = (minutes) => new Date(Date.now() - minutes * 60000);
    const h = m.heardAs(node({ last_seen: ago(90 * 24 * 60), said_last: ago(20) }), 1);
    assert.equal(m.nodeState(node().last_seen), 'offline');
    assert.equal(m.nodeState(h.lastHeard), 'online');
}
console.log('ok');
"""


@pytest.mark.skipif(NODE is None, reason='Node.js is not installed')
def test_what_counts_as_a_node_being_heard(tmp_path):
    harness = tmp_path / 'harness.mjs'
    harness.write_text(HARNESS)
    done = subprocess.run([NODE, str(harness), NODES], capture_output=True, text=True, timeout=60)
    assert done.returncode == 0, done.stderr or done.stdout
    assert done.stdout.strip().endswith('ok')


def test_the_panel_uses_it_for_the_state_the_tiles_and_the_note():
    with open(DRAWER, encoding='utf-8') as f:
        js = f.read()
    assert 'const heard = heardAs(d, namesakes);' in js
    assert 'nodeState(heard.lastHeard)' in js and 'nodeState(d.last_seen)' not in js
    assert 'heard.packets24h.toLocaleString()' in js
    assert 'Last heard by a channel message under this name.' in js


def test_a_sender_opens_its_node_as_the_list_of_nodes_stands_at_the_click():
    with open(DRAWER, encoding='utf-8') as f:
        js = f.read()
    opener = js[js.index('export function openNode('):js.index('openDrawer({', js.index('export function openNode('))]
    # Looked up at the click: a link drawn before the nodes arrived still finds the node.
    assert 'const sole = nodes.idForName(id);' in opener
    assert "openNode(sole || id, sole ? id : name, ctx, { push, asked: true });" in opener
    # A page just opened waits a moment for the list, and opens by name if it does not come.
    assert 'if (nodes.loaded) open();' in opener and 'Promise.race([nodes.load(),' in opener and '.then(open, open)' in opener
    # The name's own panel no longer says a node was never heard when one goes by the name.
    assert "'A channel message gives a name and no key. One known node goes by this name.'" in js
