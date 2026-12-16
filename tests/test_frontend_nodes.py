"""What a node's panel counts as the node being heard, and which nodes a list
shows, exercised in Node.js.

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


PRESENCE = r"""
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
// Fix each timestamp once, so comparing p.at to it can never drift by a millisecond.
const ago = (minutes) => new Date(Date.now() - minutes * 60000).toISOString();
const HOUR = 60, DAY = 24 * 60;

// 1. heard from directly and recently: online, and not merely "probably"
{
    const p = m.nodePresence(ago(10), null);
    assert.equal(p.level, 'online'); assert.equal(p.probable, false);
}

// 2. the exact bug: silent by its own packets for days, but relaying minutes ago
{
    const relayed = ago(10);
    const p = m.nodePresence(ago(4 * DAY), relayed);
    assert.equal(p.level, 'online'); assert.equal(p.probable, true); assert.equal(p.at, relayed);
}

// 3. relaying within the day: probably online (stale), still said plainly
{
    const p = m.nodePresence(ago(4 * DAY), ago(3 * HOUR));
    assert.equal(p.level, 'stale'); assert.equal(p.probable, true);
}

// 4. neither heard nor relayed within the day: offline, nothing to be hopeful about
{
    const p = m.nodePresence(ago(4 * DAY), ago(2 * DAY));
    assert.equal(p.level, 'offline'); assert.equal(p.probable, false);
}

// 5. its own packets are the fresher evidence: online by them, not "probably"
{
    const direct = ago(5);
    const p = m.nodePresence(direct, ago(3 * HOUR));
    assert.equal(p.level, 'online'); assert.equal(p.probable, false); assert.equal(p.at, direct);
}

// 6. never heard from itself, only ever seen relaying: probably online on that alone
{
    const p = m.nodePresence(null, ago(15));
    assert.equal(p.level, 'online'); assert.equal(p.probable, true);
}

// 7. nothing at all: offline
{
    const p = m.nodePresence(null, null);
    assert.equal(p.level, 'offline'); assert.equal(p.probable, false);
}
console.log('ok');
"""


@pytest.mark.skipif(NODE is None, reason='Node.js is not installed')
def test_a_node_relaying_reads_as_probably_online(tmp_path):
    harness = tmp_path / 'presence.mjs'
    harness.write_text(PRESENCE)
    done = subprocess.run([NODE, str(harness), NODES], capture_output=True, text=True, timeout=60)
    assert done.returncode == 0, done.stderr or done.stdout
    assert done.stdout.strip().endswith('ok')


def test_the_panel_uses_it_for_the_state_the_tiles_and_the_note():
    with open(DRAWER, encoding='utf-8') as f:
        js = f.read()
    assert 'const heard = heardAs(d, namesakes);' in js
    # The state follows what was heard (direct or relayed), never the raw last_seen.
    assert 'nodePresence(heard.lastHeard, d.last_relayed)' in js and 'nodeState(d.last_seen)' not in js
    assert 'heard.packets24h.toLocaleString()' in js
    assert 'Last heard by a channel message under this name.' in js
    # A repeater seen relaying reads as "probably online", friendly and explained.
    assert 'Probably online' in js and 'badge-maybe' in js
    assert "Seen relaying other stations' traffic" in js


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


LISTED = r"""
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

const days = (n) => new Date(Date.now() - n * 86400000).toISOString();    // with its zone, so any machine reads it alike
const heard = [
    { id: 'mc:1111aaaa2222', longName: 'Hill Top', lastSeen: days(0.01), backend: 'meshcore' },
    { id: 'mc:3333bbbb4444', longName: 'Quay Node', lastSeen: days(29), backend: 'meshcore' },
    { id: 'mc:5555cccc6666', longName: 'Hill Top', lastSeen: days(31), backend: 'meshcore' },   // an older key under the same name
    { id: '!0a0b0c0d', longName: 'Old Mill', shortName: 'MILL', lastSeen: days(200), backend: 'meshtastic' },
    { id: '!99990000', longName: 'Never Timed', lastSeen: '', backend: 'meshtastic' },
];
let answer = { nodes: heard, hide_after_days: 30 };
globalThis.fetch = async () => ({ ok: true, status: 200, headers: { get: () => 'application/json' }, json: async () => answer });

const { nodes } = await import(pathToFileURL(process.argv[2]).href);
const ids = (list) => list.map((n) => n.id).sort();

// 1. a list shows the nodes heard within the period the server gives
await nodes.load({ force: true });
assert.equal(nodes.hideAfterDays, 30);
assert.deepEqual(ids(nodes.listed), ['mc:1111aaaa2222', 'mc:3333bbbb4444']);
assert.equal(nodes.isListed(days(29.9)), true);
assert.equal(nodes.isListed(days(30.1)), false);
assert.equal(nodes.isListed(null), false);            // never heard, as far as anything says

// 2. the others are still known: a name, a node to open, and a part in who a name belongs to
assert.equal(nodes.all.length, 5);
assert.equal(nodes.name('!0a0b0c0d'), 'Old Mill');
assert.equal(nodes.get('!0a0b0c0d').backend, 'meshtastic');
assert.equal(nodes.idForName('Old Mill'), '!0a0b0c0d');
assert.equal(nodes.idForName('Hill Top'), null);       // two keys go by it, as before: one being silent settles nothing
assert.equal(nodes.named('Hill Top').length, 2);

// 3. a search finds only what a list shows
assert.deepEqual(ids(nodes.search('hill')), ['mc:1111aaaa2222']);
assert.deepEqual(nodes.search('mill'), []);
assert.deepEqual(nodes.search('!0a0b'), []);
assert.deepEqual(ids(nodes.search('quay')), ['mc:3333bbbb4444']);

// 4. the station may list every node, or say nothing (a server from before this)
answer = { nodes: heard, hide_after_days: 0 };
await nodes.load({ force: true });
assert.equal(nodes.hideAfterDays, 0);
assert.equal(nodes.listed.length, 5);
assert.equal(nodes.isListed(null), true);
assert.deepEqual(ids(nodes.search('mill')), ['!0a0b0c0d']);
answer = { nodes: heard };
await nodes.load({ force: true });
assert.equal(nodes.listed.length, 5);
answer = { nodes: heard, hide_after_days: 'soon' };
await nodes.load({ force: true });
assert.equal(nodes.hideAfterDays, 0);

// 5. a shorter period, and a node heard again is listed again
answer = { nodes: heard, hide_after_days: 7 };
await nodes.load({ force: true });
assert.deepEqual(ids(nodes.listed), ['mc:1111aaaa2222']);
answer = { nodes: heard.map((n) => (n.id === '!0a0b0c0d' ? { ...n, lastSeen: days(0) } : n)), hide_after_days: 7 };
await nodes.load({ force: true });
assert.deepEqual(ids(nodes.listed), ['!0a0b0c0d', 'mc:1111aaaa2222']);
console.log('ok');
"""


@pytest.mark.skipif(NODE is None, reason='Node.js is not installed')
def test_a_list_shows_the_nodes_heard_lately_and_forgets_none(tmp_path):
    harness = tmp_path / 'listed.mjs'
    harness.write_text(LISTED)
    done = subprocess.run([NODE, str(harness), NODES], capture_output=True, text=True, timeout=60)
    assert done.returncode == 0, done.stderr or done.stdout
    assert done.stdout.strip().endswith('ok')
