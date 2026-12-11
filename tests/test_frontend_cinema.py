"""What Mesh Cinema draws and captions from a window of packets, exercised in Node.js.

Skipped where Node.js is not installed; CI has it.
"""

import os
import shutil
import subprocess

import pytest

NODE = shutil.which('node')
STATIC = os.path.normpath(os.path.join(os.path.dirname(__file__), '..', 'src', 'meshconsole', 'static'))
DATA = os.path.join(STATIC, 'js', 'views', 'topology', 'cinema-data.js')

HARNESS = r"""
import assert from 'node:assert/strict';
import { pathToFileURL } from 'node:url';

const m = await import(pathToFileURL(process.argv[2]).href);
const ctx = {
    isNodeId: (s) => /^(mc:[0-9a-f]{6,}|![0-9a-f]{8})$/.test(s),
    nodes: { name: (id, fallback) => fallback || '' },
    time: { parseTs: (s) => (s ? new Date(s) : null) },
};
const grp = (extra) => ({ port_name: 'GRP_TXT', from_id: 'mc:mesh', to_id: 'broadcast', backend: 'meshcore', ...extra });

// 1. a channel message that cannot be read says so, and never "mc:mesh"
{
    const c = m.captionFor(grp({ encrypted: true, channel_id: '74' }), ctx, '');
    assert.deepEqual(c, { locked: true, who: 'Encrypted message', where: 'channel 74', direct: false, text: '' });
    assert.equal(m.captionFor(grp({ encrypted: true, channel_id: '' }), ctx, '').where, '');
}

// 2. one that can be read is captioned like any other channel message
{
    const heard = m.captionFor(grp({ channel: '#moorland', said_by: 'Hill Walker', text: 'Hill Walker: on the tor' }), ctx, '');
    assert.deepEqual(heard, { who: 'Hill Walker', where: '#moorland', direct: false, text: 'on the tor' });
    const delivered = m.captionFor({ port_name: 'TEXT_MESSAGE', from_id: 'Hill Walker', to_id: 'channel:moorland',
        text: 'Hill Walker: on the tor' }, ctx, '');
    assert.deepEqual(delivered, heard);                       // the same words, so the film shows them once
    assert.equal(m.captionFor(grp({ channel: 'Public', said_by: '', text: 'no name here' }), ctx, '').who, 'Someone');
    assert.equal(m.captionFor(grp({ channel: 'Public', said_by: '', text: 'no name here' }), ctx, '').where, '#Public');
}

// 3. the overheard copy of a delivered message has no caption of its own; nor has a packet that is not text
assert.equal(m.captionFor(grp({ own_copy: true }), ctx, ''), null);
assert.equal(m.captionFor({ port_name: 'NODEINFO', from_id: 'mc:aa1100000000' }, ctx, ''), null);

// 4. other text keeps its caption
{
    const c = m.captionFor({ port_name: 'TEXT_MESSAGE_APP', from_id: '!11112222', to_id: '^all', text: 'hello all' }, ctx, 'Alice');
    assert.deepEqual(c, { who: 'Alice', where: '', direct: false, text: 'hello all' });
    assert.equal(m.captionFor({ port_name: 'TEXT_MESSAGE_APP', from_id: '!11112222', to_id: '!33334444', text: 'psst' }, ctx, 'Alice').direct, true);
}

// 5. a MeshCore sender the server did not place is neither drawn from its own position nor lit
{
    const nodes = [
        { full_key: 'aa11' + '0'.repeat(60), name: 'Tor Relay', lat: 50.5, lon: -4.0, backend: 'meshcore' },
        { full_key: 'ff44' + '0'.repeat(60), name: 'Far Flung', lat: 61.3, lon: -0.5, backend: 'meshcore' },
        { full_key: 'ee55' + '0'.repeat(60), name: 'Not On Earth', lat: 959.7, lon: -3.5, backend: 'meshcore' },
    ];
    const hop = { hash: 'aa11', name: 'Tor Relay', node_id: 'mc:aa1100000000', lat: 50.5, lon: -4.0 };
    const lost = { hash: 'bb', name: null, node_id: null, lat: null, lon: null };
    const packets = [
        { id: 1, ts: '2026-12-11T10:00:00', port_name: 'NODEINFO', backend: 'meshcore', from_id: 'mc:ff4400000000',
          from_lat: null, from_lon: null, hops: [hop, lost] },
        { id: 2, ts: '2026-12-11T10:00:05', port_name: 'NODEINFO', backend: 'meshcore', from_id: 'mc:ff4400000000',
          from_lat: 61.3, from_lon: -0.5, hops: [lost, hop] },
    ];
    const prep = m.prepare({ start: '2026-12-11T10:00:00', end: '2026-12-11T10:01:00', nodes, packets }, ctx, []);
    assert.equal(prep.nodes.length, 2);                              // the one that is nowhere is not a node of the film
    const [turnedDown, placed] = prep.packets;
    assert.deepEqual(turnedDown.touch.map((i) => prep.nodes[i].name), ['Tor Relay']);
    assert.equal(turnedDown.mx.length, 1);                           // only the hop
    assert.deepEqual(placed.touch.map((i) => prep.nodes[i].name), ['Far Flung', 'Tor Relay']);
    assert.equal(placed.mx.length, 2);
    // A Meshtastic sender has no path to judge it by: its position comes from the map's nodes, as before.
    const mt = m.prepare({ start: '2026-12-11T10:00:00', end: '2026-12-11T10:01:00', nodes: [], packets: [
        { id: 3, ts: '2026-12-11T10:00:00', port_name: 'POSITION_APP', backend: 'meshtastic', from_id: '!11112222', hops: [] }] },
        ctx, [{ id: '!11112222', name: 'Alice', lat: 50.7, lon: -3.5, backend: 'meshtastic' }]);
    assert.deepEqual(mt.packets[0].touch.map((i) => mt.nodes[i].name), ['Alice']);
}
console.log('ok');
"""


@pytest.mark.skipif(NODE is None, reason='Node.js is not installed')
def test_cinema_data(tmp_path):
    harness = tmp_path / 'harness.mjs'
    harness.write_text(HARNESS)
    run = subprocess.run([NODE, str(harness), DATA], capture_output=True, text=True, timeout=120)
    assert run.returncode == 0, run.stderr[-3000:]
    assert run.stdout.strip() == 'ok'


class TestCaptions:
    def _player(self):
        with open(os.path.join(STATIC, 'js', 'views', 'topology', 'cinema.js'), encoding='utf-8') as f:
            return f.read()

    def test_an_encrypted_message_wears_a_lock_and_no_empty_words(self):
        js = self._player()
        assert "ctx.icon(c.locked ? 'lock' : 'message-square')" in js
        assert "const body = c.locked ? '' : c.text" in js and "c.locked ? 'is-locked' : ''" in js

    def test_the_same_words_twice_in_a_row_are_one_caption(self):
        js = self._player()
        assert 'if (same === this.lastSaid && Math.abs(packet.t - this.lastSaidT) < CAPTION_SAME_MS) return;' in js
        assert "this.lastSaid = ''; this.lastSaidT = 0;" in js

    def test_the_lock_is_in_the_icon_set(self):
        with open(os.path.join(STATIC, 'vendor', 'lucide', 'icons.js'), encoding='utf-8') as f:
            assert '"lock":' in f.read()
