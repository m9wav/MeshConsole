"""How the Live log names packets and their two ends, exercised in Node.js.

Skipped where Node.js is not installed; CI has it.
"""

import os
import shutil
import subprocess

import pytest

NODE = shutil.which('node')
PACKETS = os.path.normpath(os.path.join(os.path.dirname(__file__), '..', 'src', 'meshconsole',
                                        'static', 'js', 'lib', 'packets.js'))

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
const text = (frag) => String(frag && frag.html !== undefined ? frag.html : (frag && frag.toString()) || '');
const OURS = 'mc:293f0e7dc6da';
const mc = (kind, port, extra = {}) => ({ backend: 'meshcore', port_name: port, from_id: OURS, to_id: 'broadcast',
    raw_packet: { payload_typename: kind, path_len: 3 }, ...extra });
const sure = { hash: '2f', name: 'Ridge Repeater', node_id: 'mc:2f0000000001', candidates: 1, confidence: 1, candidate_names: ['Ridge Repeater'] };
const likely = { hash: 'a7', name: 'Valley Room', node_id: 'mc:a70000000002', candidates: 4, confidence: 0.8, candidate_names: ['Tor Relay', 'Valley Room'] };
const weak = { hash: '11', name: 'Maybe One', node_id: 'mc:110000000003', candidates: 9, confidence: 0.2, candidate_names: ['Maybe One', 'Maybe Two'] };
const nobody = { hash: 'ee', name: null, candidates: 0, confidence: 0 };
const caller = { key: 'e6a7bc1eb0f6', node_id: 'mc:e6a7bc1eb0f6', exact: true, candidates: 1, confidence: 1, name: null };

// 1. what a row is called
assert.equal(m.packetTypeOf(mc('REQ', 'ROUTING')).label, 'Request');
assert.equal(m.packetTypeOf(mc('RESPONSE', 'ROUTING')).label, 'Response');
assert.equal(m.packetTypeOf(mc('ANON_REQ', 'ANON_REQ')).label, 'Info request');
assert.equal(m.packetTypeOf(mc('ACK', 'ROUTING')).label, 'Routing');
assert.equal(m.packetTypeOf(mc('REQ', 'ROUTING')).kind, 'routing');
assert.equal(m.packetTypeOf({ backend: 'meshtastic', port_name: 'ROUTING_APP', raw_packet: { payload_typename: 'REQ' } }).label, 'Routing');
assert.equal(m.packetTypeOf({ backend: 'meshtastic', port_name: 'POSITION_APP' }).label, 'Position');
assert.equal(m.packetTypeOf(null).label, m.packetType(undefined).label);

// 2. the two ends of an overheard packet
{
    const ends = m.packetParties(mc('REQ', 'ROUTING', { sender: likely, target_node: sure }));
    // One byte never proves who it is: even the only known node with that ID is a guess.
    assert.equal(ends.to.kind, 'guess'); assert.equal(ends.to.name, 'Ridge Repeater'); assert.equal(ends.to.count, 1);
    assert.ok(text(m.partyRef(ends.to)).includes('guess-mark'));
    assert.ok(text(m.partyRef(ends.to)).includes('the only known node whose ID starts 2f'));
    assert.equal(ends.from.kind, 'guess');
    assert.equal(ends.from.name, 'Valley Room'); assert.equal(ends.from.count, 4); assert.equal(ends.from.hash, 'a7');
}
{
    const ends = m.packetParties(mc('RESPONSE', 'ROUTING', { sender: weak, target_node: nobody }));
    assert.equal(ends.from.kind, 'unknown'); assert.equal(ends.from.hash, '11'); assert.equal(ends.from.count, 9);
    assert.equal(ends.to.kind, 'unknown'); assert.equal(ends.to.count, 0);
    assert.equal(m.partyText(ends.from), '');                       // a weak match is never written as a name
}
{
    const ends = m.packetParties(mc('ANON_REQ', 'ANON_REQ', { sender: caller, target_node: likely }));
    assert.deepEqual(ends.from, { kind: 'key', id: 'mc:e6a7bc1eb0f6', key: 'e6a7bc1eb0f6' });
    assert.equal(m.partyText(ends.from), 'e6a7bc1e…');
    const named = m.packetParties(mc('ANON_REQ', 'ANON_REQ', { sender: { ...caller, name: 'Hill Walker' }, target_node: likely }));
    assert.deepEqual(named.from, { kind: 'node', id: 'mc:e6a7bc1eb0f6', name: 'Hill Walker' });
}
{
    const ends = m.packetParties(mc('GRP_DATA', 'GRP_DATA', { from_id: 'mc:mesh', channel_hash: 'f0' }));
    assert.equal(ends.from.kind, 'unknown'); assert.deepEqual(ends.to, { kind: 'channel', hash: 'f0', name: '' });
    // A recognised channel carries its name, and partyText/summary use it.
    const named2 = m.packetParties(mc('GRP_TXT', 'GRP_TXT', { channel_hash: '6c', channel_name: '#Devon', channel_text: 'net at 8' }));
    assert.deepEqual(named2.to, { kind: 'channel', hash: '6c', name: '#Devon' });
    assert.equal(m.partyText(named2.to), '#Devon');
    assert.equal(m.packetSummary(mc('GRP_TXT', 'GRP_TXT', { channel_hash: '6c', channel_name: '#Devon', channel_text: 'net at 8' })), 'net at 8');
    assert.match(m.packetSummary(mc('GRP_TXT', 'GRP_TXT', { channel_hash: 'f0' })), /Chat on a channel this station is not on/);
}
// Rows stored before 4.1 sit under the listening station's own ID.
{
    const group = m.packetParties(mc('GRP_DATA', 'GRP_DATA', { channel_hash: 'f0', overheard: true }));
    assert.equal(group.from.kind, 'unknown'); assert.deepEqual(group.to, { kind: 'channel', hash: 'f0', name: '' });
    const control = m.packetParties(mc('CONTROL', 'CONTROL', { overheard: true }));
    assert.equal(control.from.kind, 'unknown'); assert.equal(control.to.kind, 'unknown');
}
// The station that overheard a packet is never shown as its sender.
for (const p of [mc('REQ', 'ROUTING', { sender: likely, target_node: sure }), mc('ANON_REQ', 'ANON_REQ', { sender: caller, target_node: weak }),
    mc('RESPONSE', 'ROUTING', { sender: weak, target_node: nobody }), mc('GRP_DATA', 'GRP_DATA', { from_id: 'mc:mesh', channel_hash: 'f0' }),
    mc('GRP_DATA', 'GRP_DATA', { channel_hash: 'f0', overheard: true }), mc('CONTROL', 'CONTROL', { overheard: true }),
    mc('TRACE', 'TRACEROUTE', { overheard: true })]) {
    const ends = m.packetParties(p);
    assert.notEqual(ends.from.id, OURS);
    assert.ok(!text(m.partyRef(ends.from)).includes('293f0e7dc6da'));
}
// Packets whose own from/to are the truth are left to them.
assert.equal(m.packetParties({ backend: 'meshtastic', port_name: 'POSITION_APP', sender: likely }), null);
assert.equal(m.packetParties(mc('ADVERT', 'NODEINFO', { from_id: 'mc:bbbbbbbbbbbb' })), null);
assert.equal(m.packetParties({ backend: 'meshcore', port_name: 'TEXT_MESSAGE', from_id: 'Dad', to_id: 'channel' }), null);
assert.equal(m.packetParties(null), null);

// 3. a guess is marked as one, and hostile names stay text
{
    const out = text(m.partyRef({ kind: 'guess', id: 'mc:a70000000002', name: '<img src=x onerror=alert(1)>', hash: 'a7', count: 4, confidence: 0.8, names: [] }));
    assert.ok(out.includes('node-guess') && out.includes('guess-mark'));
    assert.ok(!out.includes('<img')); assert.ok(out.includes('&lt;img'));
    assert.ok(text(m.partyRef({ kind: 'unknown', hash: 'ee', count: 0, names: [] })).includes('unknown'));
    assert.ok(text(m.partyRef({ kind: 'key', id: 'mc:e6a7bc1eb0f6', key: 'e6a7bc1eb0f6' })).includes('e6a7bc1e…'));
    assert.ok(text(m.partyRef(null)).includes('unknown'));
}

// 4. one-line summaries
{
    const req = mc('REQ', 'ROUTING', { sender: likely, target_node: sure, route_hops: [{ name: 'First Hop', candidates: 1 }, { name: 'Second' }] });
    assert.equal(m.packetSummary(req), 'Request to a node, overheard · first relayed by First Hop');
    assert.equal(m.packetSummary(req, { names: true }), 'Request from Valley Room to Ridge Repeater, overheard');
    const anon = mc('ANON_REQ', 'ANON_REQ', { sender: caller, target_node: likely, route_hops: [{ name: 'Unsure', candidates: 7, confidence: 0.2 }] });
    assert.equal(m.packetSummary(anon), 'Login or info request, overheard');            // an unsure first hop is not named
    assert.equal(m.packetSummary(anon, { names: true }), 'Login or info request from e6a7bc1e… to Valley Room, overheard');
    const direct = mc('RESPONSE', 'ROUTING', { sender: weak, target_node: nobody, raw_packet: { payload_typename: 'RESPONSE', path_len: 0 } });
    assert.equal(m.packetSummary(direct), 'Reply to a request, overheard · heard directly');
    assert.ok(m.packetSummary(mc('GRP_DATA', 'GRP_DATA', { from_id: 'mc:mesh', channel_hash: 'f0' })).startsWith('Data for a channel this station is not on'));
    const advert = mc('ADVERT', 'NODEINFO', { from_id: 'mc:bbbbbbbbbbbb', latitude: 50.35481, longitude: -4.78091,
        raw_packet: { payload_typename: 'ADVERT', adv_type: 2, adv_name: 'Carclaze', adv_lat: 50.35481, adv_lon: -4.78091 } });
    assert.ok(/^Repeater at 50\.35481, -4\.78091/.test(m.packetSummary(advert)), m.packetSummary(advert));
}

// 5. the type filter
{
    const values = m.TYPE_FILTERS.map((t) => t.value);
    assert.equal(new Set(values).size, values.length);
    assert.equal(values[0], '');
    assert.deepEqual(m.typeFilterParams(''), { port_filter: '' });
    assert.deepEqual(m.typeFilterParams('POSITION_APP'), { positions: '1' });           // both networks, not one port
    assert.deepEqual(m.typeFilterParams('TELEMETRY_APP'), { port_filter: 'TELEMETRY_APP,TELEMETRY' });
    // Text is text whichever way it was heard: stored messages and channel chat read off the air.
    assert.deepEqual(m.typeFilterParams('TEXT_MESSAGE_APP,TEXT_MESSAGE'), { port_filter: 'TEXT_MESSAGE_APP,TEXT_MESSAGE,GRP_TXT' });
    assert.deepEqual(m.typeFilterParams('ANON_REQ'), { port_filter: 'ANON_REQ' });
    const quiet = m.typeFilterParams('quiet');
    assert.deepEqual(Object.keys(quiet), ['port_exclude']);
    for (const port of ['ROUTING', 'ANON_REQ', 'GRP_DATA', 'TRACEROUTE']) assert.ok(quiet.port_exclude.split(',').includes(port));
    for (const port of ['TEXT_MESSAGE', 'TEXT_MESSAGE_APP', 'POSITION_APP', 'NODEINFO', 'NODEINFO_APP', 'TELEMETRY_APP']) {
        assert.ok(!quiet.port_exclude.split(',').includes(port));
    }
    assert.deepEqual(m.typeFilterParams('something-else'), { port_filter: 'something-else' });
}

// One packet, heard more than once: the rows the server sends, newest first, become one
// entry per packet.
{
    const at = (s) => `2026-12-14T19:27:${String(Math.floor(s)).padStart(2, '0')}.${String(Math.round((s % 1) * 1000)).padStart(3, '0')}000`;
    let id = 100;
    const row = (same, s, extra = {}) => ({ id: id++, timestamp: at(s), packet_key: same, backend: 'meshcore', port_name: 'GRP_TXT', ...extra });
    // as heard, oldest first: A, B, A again by another radio, C (nothing to go by), A a third time, B again
    const heard = [row('A', 1.0), row('B', 1.2), row('A', 2.5, { device_id: 'meshcore:two' }), row('', 3.0), row('A', 4.1), row('B', 5.0)];
    const rows = heard.slice().reverse();               // newest first, as the list holds them
    const groups = m.groupCopies(rows);
    assert.deepEqual(groups.map((g) => [g.p.packet_key, g.copies.length]), [['', 1], ['B', 2], ['A', 3]]);
    // newest first by when a packet was first heard; the packet is shown as it was first heard
    assert.equal(groups[2].p, heard[0]);
    assert.deepEqual(groups[2].copies, [heard[0], heard[2], heard[4]]);      // in the order heard
    assert.equal(groups[2].key, m.packetKey(heard[0]));
    assert.equal(groups.reduce((n, g) => n + g.copies.length, 0), rows.length);   // every row is somewhere, once

    // Another copy arrives: the packet keeps its key and its place, and has one more.
    const later = [row('A', 6.0), ...rows];
    const again = m.groupCopies(later);
    assert.deepEqual(again.map((g) => g.key), groups.map((g) => g.key));
    assert.equal(again[2].copies.length, 4);
    // A packet not seen before goes on top.
    assert.equal(m.groupCopies([row('D', 7.0), ...later])[0].p.packet_key, 'D');

    // The same bytes much later were sent again: that is another packet.
    const resent = m.groupCopies([row('A', 50.0), ...rows]);
    assert.deepEqual(resent.map((g) => [g.p.packet_key, g.copies.length]), [['A', 1], ['', 1], ['B', 2], ['A', 3]]);
    // ... and counted from the first copy, not from the one before.
    const drawn = [row('E', 0), row('E', 20), row('E', 40)].reverse();
    assert.deepEqual(m.groupCopies(drawn).map((g) => g.copies.length), [1, 2]);
    assert.deepEqual(m.groupCopies(drawn, 60000).map((g) => g.copies.length), [3]);

    // A radio on another computer posts what it heard a moment later: its copy carries an
    // earlier time than rows already in the list. The copies are in the order heard all the
    // same, the packet is shown as it was first heard, and it keeps its key (so its place).
    const own = [row('F', 10.4), row('F', 10.41, { device_id: 'meshcore:two' })];     // as logged, oldest first
    const before = m.groupCopies(own.slice().reverse());
    const late = row('F', 9.7, { device_id: 'feeder:far' });                         // heard first, logged last
    const after = m.groupCopies([late, ...own.slice().reverse()]);
    assert.equal(after.length, 1);
    assert.deepEqual(after[0].copies, [late, own[0], own[1]]);
    assert.equal(after[0].p, late);
    assert.equal(after[0].key, before[0].key);
    assert.deepEqual(after[0].copies.map((c) => m.fmtOffset(m.packetTime(c) - m.packetTime(after[0].p))), ['+0ms', '+700ms', '+710ms']);
    // ... and one logged between two others goes between them
    const mid = row('F', 10.405, { device_id: 'feeder:far' });
    assert.deepEqual(m.groupCopies([mid, ...own.slice().reverse()])[0].copies, [own[0], mid, own[1]]);

    // Of the copies of a packet, the one heard strongest: by RSSI, then by SNR.
    {
        const copy = (rssi, snr) => ({ id: id++, backend: 'meshcore', raw_packet: { ...(rssi === null ? {} : { rssi }), ...(snr === null ? {} : { snr }) } });
        const weak = copy(-105, 9), strong = copy(-56, 11.5), clean = copy(-71, 13.5);
        assert.equal(m.strongestCopy([weak, strong, clean]), strong);
        assert.equal(m.strongestCopy([clean, weak]), clean);
        const level = copy(-70, 13), better = copy(-70, 13.5);
        assert.equal(m.strongestCopy([level, better]), better);          // as strong: the cleaner
        assert.equal(m.strongestCopy([level, copy(-70, 13)]), level);    // nothing between them: the first
        const bare = copy(null, null), snrOnly = copy(null, 4);
        assert.equal(m.strongestCopy([bare, snrOnly, weak]), weak);      // one that gives no strength comes after
        assert.equal(m.strongestCopy([bare, snrOnly]), snrOnly);
        assert.equal(m.strongestCopy([bare]), bare);
        assert.equal(m.strongestCopy([]), null);
        // whose figures they are is said where that is needed
        assert.ok(String(m.signalHTML(strong, { note: 'Strongest of 3 copies, heard by Bench' })).includes('data-tip="Strongest of 3 copies, heard by Bench: RSSI -56 dBm · SNR 11.5 dB"'));
        assert.ok(String(m.signalHTML(strong)).includes('data-tip="RSSI -56 dBm · SNR 11.5 dB"'));
    }

    // Rows with nothing to go by, or no time, are never put together.
    assert.equal(m.groupCopies([row('', 1), row('', 1), row(undefined, 1)]).length, 3);
    assert.equal(m.groupCopies([{ id: 1, packet_key: 'Z' }, { id: 2, packet_key: 'Z' }]).length, 2);
    assert.deepEqual(m.groupCopies([]), []);

    // to the millisecond, and always in milliseconds
    assert.equal(m.fmtOffset(0), '+0ms');
    assert.equal(m.fmtOffset(400), '+400ms');
    assert.equal(m.fmtOffset(1149), '+1149ms');
    assert.equal(m.fmtOffset(12.6), '+13ms');
    assert.equal(m.fmtOffset(30000), '+30000ms');
    assert.equal(m.fmtOffset(-40), '+0ms');
    assert.equal(m.fmtOffset(NaN), '');
    // the times the rows carry are finer than a millisecond: the difference keeps the milliseconds
    assert.equal(m.fmtOffset(m.packetTime({ timestamp: '2026-12-14T19:27:05.759566' }) - m.packetTime({ timestamp: '2026-12-14T19:27:05.359566' })), '+400ms');
}

// The path a packet carries, and whether it is where the packet has been.
{
    const flood = { backend: 'meshcore', raw_packet: { path: '8157a044', path_hash_size: 1, route_typename: 'FLOOD' } };
    assert.deepEqual(m.packetPath(flood), { hex: '8157a044', size: 1, hops: 4 });
    assert.equal(m.pathTravelled(flood), true);
    assert.equal(m.pathTravelled({ backend: 'meshcore', raw_packet: { path: '44', route_typename: 'DIRECT' } }), false);
    assert.equal(m.pathTravelled({ backend: 'meshcore', raw_packet: { path: '44', route_typename: 'TC_DIRECT' } }), false);
    assert.equal(m.pathTravelled({ backend: 'meshcore', raw_packet: { path: '44' } }), true);
    assert.deepEqual(m.packetPath({ backend: 'meshcore', raw_packet: { path: 'aabbccdd', path_hash_mode: 1 } }), { hex: 'aabbccdd', size: 2, hops: 2 });
    assert.equal(m.packetPath({ backend: 'meshcore', raw_packet: { path: 'aabbcc', path_hash_size: 2 } }), null);
    assert.equal(m.packetPath({ backend: 'meshcore', raw_packet: {} }), null);
    assert.equal(m.packetPath({ backend: 'meshtastic', raw_packet: { path: 'aa' } }), null);
}

// When the list's reading of a hop is sure enough to name it: one rule, used for
// "first relayed by" and for who a copy was heard from.
{
    const hop = (extra) => ({ hash: 'a0', name: 'West Down', candidates: 2, confidence: 0.9, ...extra });
    assert.deepEqual(m.likelyHop(hop()), { name: 'West Down', hash: 'a0', count: 2, confidence: 0.9, id: '' });
    assert.equal(m.likelyHop(hop({ node_id: 'mc:a01900000001' })).id, 'mc:a01900000001');
    assert.equal(m.likelyHop(hop({ confidence: 0.49 })), null);
    assert.equal(m.likelyHop(hop({ confidence: 0.5 })).name, 'West Down');
    assert.equal(m.likelyHop(hop({ candidates: 1, confidence: 0 })).count, 1);        // the only known node with the ID
    assert.equal(m.likelyHop(hop({ name: '' })), null);
    assert.equal(m.likelyHop(null), null);
    const heard = (hops) => m.packetSummary(mc('REQ', 'ROUTING', { route_hops: hops, sender: sure, target_node: sure }));
    assert.ok(heard([hop(), hop({ name: 'Other' })]).endsWith('first relayed by West Down'));
    assert.ok(!heard([hop({ confidence: 0.2 }), hop()]).includes('first relayed'));
}

// The last repeater on a path, where the path reading names nobody: the list's own reading
// of that hop, for a line in Live and for the packet's panel alike.
{
    const hop = (hash, extra = {}) => ({ hash, name: 'West Down', node_id: 'mc:a01900000001', candidates: 2, confidence: 0.9, ...extra });
    const heard = (path, hops, raw = {}) => ({ backend: 'meshcore', route_hops: hops,
        raw_packet: { path, path_hash_size: 1, route_typename: 'ROUTE_TYPE_FLOOD', ...raw } });
    const p = heard('5f57a0', [hop('5f', { name: 'Lodge' }), hop('57', { name: 'Exmoor' }), hop('a0')]);
    assert.deepEqual(m.lastHopGuess(p), { name: 'West Down', hash: 'a0', count: 2, confidence: 0.9, id: 'mc:a01900000001' });
    assert.equal(m.guessReason(m.lastHopGuess(p)), '2 known nodes share the ID a0 (90% sure)');
    assert.equal(m.guessReason({ ...m.lastHopGuess(p), count: 1 }), 'the only known node whose ID starts a0');
    // not where the list is unsure, reads another hop, has fewer hops than the path, or the route is direct
    assert.equal(m.lastHopGuess(heard('5f57a0', [hop('5f'), hop('57'), hop('a0', { confidence: 0.3 })])), null);
    assert.equal(m.lastHopGuess(heard('5f57a0', [hop('5f'), hop('57'), hop('c6')])), null);
    assert.equal(m.lastHopGuess(heard('5f57a0', [hop('57'), hop('a0')])), null);
    assert.equal(m.lastHopGuess(heard('5f57a0', p.route_hops, { route_typename: 'ROUTE_TYPE_DIRECT' })), null);
    assert.equal(m.lastHopGuess(heard('a0', [])), null);                                  // a one-hop path has no reading
    assert.equal(m.lastHopGuess({ backend: 'meshtastic', raw_packet: {} }), null);

    // A one-hop path is lent the name the longer paths on hand give the same last hop:
    // when at least three do, all agree, and none is unsure.
    const one = heard('a0', []);
    const longer = (n, last = hop('a0')) => Array.from({ length: n }, (_, i) => heard(`5f${i.toString(16).padStart(2, '0')}a0`,
        [hop('5f', { name: 'Lodge' }), hop('57', { name: 'Exmoor' }), last]));
    assert.equal(m.lastHopNames(longer(2)).size, 0);                                      // two are too few
    const names = m.lastHopNames(longer(3));
    assert.deepEqual([...names.keys()], ['1:a0']);
    assert.deepEqual(names.get('1:a0'), { name: 'West Down', hash: 'a0', count: 2, confidence: 0.9, id: 'mc:a01900000001', lent: 3 });
    const other = heard('5f57a0', [hop('5f'), hop('57'), hop('a0', { name: 'Heltec RBA', node_id: 'mc:a00900000002' })]);
    assert.equal(m.lastHopNames([...longer(5), other]).size, 0);                          // read two ways: not lent
    assert.equal(m.lastHopNames([...longer(5), unsureRow()]).size, 0);                    // one unsure reading: not lent
    assert.equal(m.lastHopNames([...longer(5), heard('5f57a0', p.route_hops, { route_typename: 'ROUTE_TYPE_DIRECT' })]).size, 1);
    assert.equal(m.lastHopNames([...longer(5), one, heard('a0', [])]).get('1:a0').lent, 5); // one-hop paths teach nothing
    assert.equal(m.lastHopNames(longer(4).map((r) => ({ ...r, raw_packet: { ...r.raw_packet, path_hash_size: 2, path: 'aaaa5f57a019' } }))).size, 0);
    function unsureRow() { return heard('5f57a0', [hop('5f'), hop('57'), hop('a0', { confidence: 0.3 })]); }

    const sig = m.rememberLastHops(longer(4));
    assert.equal(sig, '1:a0=mc:a01900000001');
    assert.equal(m.rememberLastHops(longer(9)), sig);                                     // more rows, same name: nothing to redraw
    const lent = m.lastHopGuess(one);
    assert.equal(lent.name, 'West Down');
    assert.equal(lent.lent, 9);
    assert.equal(m.guessReason(lent), '9 longer paths in this list end at the ID a0, each read as this repeater');
    assert.equal(m.lastHopGuess(heard('c6', [])), null);                                  // another ID: nothing known
    assert.equal(m.lastHopGuess(heard('a0', [], { route_typename: 'ROUTE_TYPE_DIRECT' })), null);
    assert.equal(m.lastHopGuess(heard('5f57a0', [])), null);                              // only a path of one hop borrows
    assert.equal(m.lastHopGuess(p).lent, undefined);                                      // a row with its own reading keeps it
    // the panel of that packet: the one chip, named as a guess
    const lone = m.withLastHopGuess([{ hash: 'a0', how: 'unknown', name: null, candidates: 3 }], one, m.packetPath(one));
    assert.equal(lone[0].guess.name, 'West Down');
    assert.ok(m.pathNote(lone).startsWith('The repeater is probably West Down.'));
    assert.equal(m.rememberLastHops([]), '');
    assert.equal(m.lastHopGuess(one), null);                                              // nothing on hand, nothing lent

    // The panel: the server's reading, with that name on the last hop only where it names nobody.
    const path = m.packetPath(p);
    const read = (how) => [{ hash: '5f', how: 'linked', name: 'Lodge' }, { hash: '57', how: 'unknown', name: null },
        { hash: 'a0', how, name: how === 'unknown' ? null : 'West Down', candidates: 3 }];
    const shown = m.withLastHopGuess(read('unknown'), p, path);
    assert.equal(shown[2].how, 'unknown');                                               // still not a confirmed name
    assert.equal(shown[2].guess.name, 'West Down');
    assert.equal(shown[1].guess, undefined);                                             // only the last hop
    const confirmed = read('linked');
    assert.equal(m.withLastHopGuess(confirmed, p, path), confirmed);                     // a confirmed name stands
    const unsure = heard('5f57a0', [hop('5f'), hop('57'), hop('a0', { confidence: 0.3 })]);
    assert.equal(m.withLastHopGuess(read('unknown'), unsure, path)[2].guess, undefined);
    assert.deepEqual(m.withLastHopGuess([], p, path), []);

    // What the panel says above the map.
    const usual = 'A path names each repeater by the start of its key, so a name is shown only where a link seen on other paths confirms it.';
    assert.equal(m.pathNote(read('unknown')), `1 of 3 repeaters identified. ${usual}`);
    assert.equal(m.pathNote(shown), '1 of 3 repeaters identified; the last is probably West Down. A path names each repeater by the start of '
        + 'its key, so the other names are shown only where a link seen on other paths confirms them.');
    assert.equal(m.pathNote(read('linked')), `2 of 3 repeaters identified. ${usual}`);
    assert.equal(m.pathNote([{ hash: 'a0', how: 'unknown', guess: shown[2].guess }]), 'The repeater is probably West Down. A path names each '
        + 'repeater by the start of its key, so a name is confirmed only where a link seen on other paths bears it out.');
    assert.ok(m.pathNote([{ hash: '57', how: 'unknown' }, shown[2]]).startsWith('None of the 2 repeaters is confirmed; the last is probably West Down.'));
    assert.equal(m.pathNote([{ hash: 'a019', how: 'certain' }]), 'The repeater is identified.');

    // The chip: named, dashed, with the question mark; an unconfirmed hop without a guess stays bare.
    const rp = await import(new URL('../components/route-path.js', pathToFileURL(process.argv[2])).href);
    assert.equal(rp.hopConfidence(shown[2]), 'mid');
    assert.equal(rp.hopConfidence(shown[1]), 'none');
    assert.equal(rp.hopConfidence(shown[0]), 'high');
    const chips = text(rp.routePathHTML(shown));
    assert.ok(chips.includes('West Down') && chips.includes('guess-mark') && chips.includes('probably West Down'), chips);
    assert.equal(chips.split('guess-mark').length, 2);                                   // one mark, on the last chip
}

// What the station calls the radio that heard a packet.
{
    const devices = [{ device_id: 'meshcore:mc:c8833960d9b3', type: 'meshcore', name: 'Nightjar MC' },
        { device_id: 'meshtastic:!fa9dc488', type: 'meshtastic', name: '' }];
    assert.equal(m.radioName('meshcore:mc:c8833960d9b3', devices), 'Nightjar MC');
    assert.equal(m.radioName('meshtastic:!fa9dc488', devices), '!fa9dc488');
    assert.equal(m.radioName('meshcore:mc:000000000000', devices), 'mc:000000000000');
    assert.equal(m.radioName('', devices), '');
}
console.log('ok');
"""


@pytest.mark.skipif(NODE is None, reason='Node.js is not installed')
def test_packet_helpers(tmp_path):
    harness = tmp_path / 'packets-harness.mjs'
    harness.write_text(HARNESS, encoding='utf-8')
    run = subprocess.run([NODE, str(harness), PACKETS], capture_output=True, text=True, timeout=120)
    assert run.returncode == 0, run.stdout + run.stderr
    assert run.stdout.strip().endswith('ok')
