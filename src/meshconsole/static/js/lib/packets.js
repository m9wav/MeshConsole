/* Packet helpers shared by the Live log, node drawer and other views. Pure functions
 * returning plain values or html`` fragments (always escaped). */
import { html, icon } from './dom.js';
import { nodes, isNodeId } from './nodes.js';
import { parseTs } from './time.js';

const TYPES = {
    TEXT_MESSAGE_APP: ['Text', 'message-square', 'text'],
    TEXT_MESSAGE: ['Text', 'message-square', 'text'],
    TEXT_MSG: ['Text', 'message-square', 'text'],
    GRP_TXT: ['Text', 'message-square', 'text'],
    POSITION_APP: ['Position', 'map-pin', 'position'],
    POSITION: ['Position', 'map-pin', 'position'],
    NODEINFO_APP: ['Node info', 'info', 'nodeinfo'],
    NODEINFO: ['Advert', 'radio-tower', 'nodeinfo'],
    TELEMETRY_APP: ['Telemetry', 'gauge', 'telemetry'],
    TELEMETRY: ['Telemetry', 'gauge', 'telemetry'],
    TRACEROUTE_APP: ['Traceroute', 'route', 'trace'],
    TRACEROUTE: ['Path', 'route', 'trace'],
    ROUTING_APP: ['Routing', 'git-fork', 'routing'],
    ROUTING: ['Routing', 'git-fork', 'routing'],
    ANON_REQ: ['Info request', 'circle-help', 'routing'],
    GRP_DATA: ['Group data', 'layers', 'other'],
    CONTROL: ['Control', 'settings', 'other'],
    STATUS: ['Status', 'activity', 'other'],
    NEIGHBORINFO_APP: ['Neighbours', 'waypoints', 'other'],
    ADMIN_APP: ['Admin', 'key-round', 'other'],
};

/** { label, icon, kind } for a port name. kind ∈ text|position|nodeinfo|telemetry|trace|routing|other */
export function packetType(port) {
    const t = TYPES[port];
    if (t) return { label: t[0], icon: t[1], kind: t[2] };
    const label = String(port || 'Unknown').replace(/_APP$/, '').replace(/_/g, ' ').toLowerCase();
    return { label: label.charAt(0).toUpperCase() + label.slice(1), icon: 'radio', kind: 'other' };
}

/* What a MeshCore radio overhears is filed under a handful of port names; the
 * payload type inside says what the packet really is. */
const MESHCORE_KINDS = {
    REQ: ['Request', 'corner-down-right'],
    RESPONSE: ['Response', 'check'],
    ANON_REQ: ['Info request', 'circle-help'],
};

/** packetType() for a whole packet: the same, made specific where the packet says more. */
export function packetTypeOf(p) {
    const type = packetType(p && p.port_name);
    if (p && p.backend === 'meshcore' && type.kind === 'routing') {
        const k = MESHCORE_KINDS[rawOf(p).payload_typename];
        if (k) return { label: k[0], icon: k[1], kind: type.kind };
    }
    return type;
}

/** Port names grouped for the "type" filter. `value` is what goes in the address and, unless
 *  `ports` says otherwise, what the server's port_filter expects.
 *  `positions` asks the server for every packet that carries a position instead: Meshtastic
 *  position packets and the MeshCore adverts that give coordinates. `exclude` leaves types
 *  out: the requests, replies and path packets a MeshCore radio overhears in passing can be
 *  most of the log. */
export const TYPE_FILTERS = [
    { value: '', label: 'All types' },
    { value: 'quiet', label: 'All but requests & routing', exclude: 'ROUTING,ROUTING_APP,ANON_REQ,GRP_DATA,TRACEROUTE,CONTROL' },
    { value: 'TEXT_MESSAGE_APP,TEXT_MESSAGE', label: 'Text messages', ports: 'TEXT_MESSAGE_APP,TEXT_MESSAGE,GRP_TXT' },
    { value: 'POSITION_APP', label: 'Positions', positions: true },
    { value: 'NODEINFO_APP,NODEINFO', label: 'Node info / adverts' },
    { value: 'TELEMETRY_APP', label: 'Telemetry', ports: 'TELEMETRY_APP,TELEMETRY' },
    { value: 'TRACEROUTE_APP,TRACEROUTE', label: 'Traceroute / paths' },
    { value: 'ROUTING_APP,ROUTING', label: 'Requests / routing' },
    { value: 'ANON_REQ', label: 'Info requests' },
    { value: 'GRP_DATA', label: 'Group data' },
];

/** Query parameters for a type-filter value. */
export function typeFilterParams(value) {
    const f = TYPE_FILTERS.find((t) => t.value === value);
    if (f && f.positions) return { positions: '1' };
    if (f && f.exclude) return { port_exclude: f.exclude };
    return { port_filter: (f && f.ports) || value || '' };
}

/** Stable identity for keyed list diffing: the server's packet id when it sends one. */
export function packetKey(p) {
    if (p && (typeof p.id === 'number' || (typeof p.id === 'string' && p.id !== ''))) return `#${p.id}`;
    return `${p.timestamp}|${p.from_id}|${p.to_id}|${p.port_name}|${p.device_id || ''}`;
}

export function rawOf(p) {
    return p && typeof p.raw_packet === 'object' && p.raw_packet ? p.raw_packet : {};
}

/* ── One packet, heard more than once ─────────────────────────────────────
 * The station stores a row each time a radio hears a packet, so a packet two
 * radios hear, or one that comes in again from each repeater that passes it
 * on, is several rows. The server gives every row of one packet the same
 * `packet_key`. */

/** Copies of a packet arrive within seconds of the first. The same bytes heard later
 *  than this were sent again, and are another packet. */
export const COPY_WINDOW_MS = 30000;

/** When a row was received, in milliseconds (NaN when it does not say). */
export function packetTime(p) {
    const d = p ? parseTs(p.timestamp) : null;
    return d ? d.getTime() : NaN;
}

/**
 * The rows of a packet list (newest first), one entry per packet: newest first by when a
 * packet was first heard, so one already in the list stays where it is as more copies
 * of it arrive.
 * @returns {{key:string, p:object, copies:object[]}[]}  `p` is the copy heard first;
 *   `copies` are all of them in the order heard, by the time each carries: a radio on
 *   another computer posts what it heard a moment after the station's own radios have
 *   logged theirs, so its rows can come in behind later ones. `key` is the packetKey of
 *   the row the packet first came in as, and stays that as more copies arrive.
 */
export function groupCopies(rows, windowMs = COPY_WINDOW_MS) {
    const open = new Map(); // packet_key -> the packet its next copy would join
    const groups = [];
    for (let i = rows.length - 1; i >= 0; i--) {
        const p = rows[i];
        const same = p && typeof p.packet_key === 'string' ? p.packet_key : '';
        const t = packetTime(p);
        const g = same ? open.get(same) : null;
        if (g && Math.abs(t - g.t0) <= windowMs) {
            g.copies.push(p);
            continue;
        }
        const fresh = { key: packetKey(p), p, copies: [p], t0: t };
        groups.push(fresh);
        if (same && Number.isFinite(t)) open.set(same, fresh);
    }
    for (const g of groups) {
        if (g.copies.length < 2) continue;
        g.copies.sort((a, b) => packetTime(a) - packetTime(b));   // (stable: rows of one instant stay as they came)
        g.p = g.copies[0];
    }
    return groups.reverse();
}

/** How long after a packet was first heard a copy of it came in, to the millisecond:
 *  "+400ms". Always in milliseconds, so a column of them reads down by its digits. */
export function fmtOffset(ms) {
    return Number.isFinite(ms) ? `+${Math.round(Math.max(0, ms))}ms` : '';
}

/** Whether a MeshCore packet's path is where it has been. A flooded packet collects the
 *  repeaters it passes; one on a direct route carries those still ahead of it. */
export function pathTravelled(p) {
    return !String(rawOf(p).route_typename || '').toUpperCase().endsWith('DIRECT');
}

/** The path a MeshCore packet carries: { hex, size, hops }, or null. */
export function packetPath(p) {
    if (!p || p.backend !== 'meshcore') return null;
    const r = rawOf(p);
    const hex = typeof r.path === 'string' ? r.path : '';
    // The radio's receive log gives bytes per hop; a delivered message gives a mode, one less.
    const size = [1, 2, 3].includes(Number(r.path_hash_size)) ? Number(r.path_hash_size)
        : [1, 2].includes(Number(r.path_hash_mode)) ? Number(r.path_hash_mode) + 1 : 1;
    if (!hex || hex.length % (size * 2)) return null;
    return { hex, size, hops: hex.length / (size * 2) };
}

const num = (v) => (typeof v === 'number' && Number.isFinite(v) ? v : (typeof v === 'string' && v.trim() !== '' && Number.isFinite(+v) ? +v : null));

/** { rssi, snr, level 0-4 } — level from SNR when present, else RSSI. */
export function packetSignal(p) {
    const r = rawOf(p);
    const rssi = num(p.rssi) ?? num(r.rssi) ?? num(r.rxRssi) ?? num(r.RSSI);
    const snr = num(p.snr) ?? num(r.snr) ?? num(r.rxSnr) ?? num(r.SNR);
    let level = 0;
    if (snr !== null) level = snr >= 5 ? 4 : snr >= 0 ? 3 : snr >= -7 ? 2 : 1;
    else if (rssi !== null && rssi !== 0) level = rssi > -100 ? 4 : rssi > -110 ? 3 : rssi > -118 ? 2 : 1;
    return { rssi: rssi === 0 ? null : rssi, snr, level };
}

/** Of the copies of one packet, the one heard strongest: by RSSI, then by SNR. A copy
 *  that gives neither comes after every one that does. */
export function strongestCopy(copies) {
    let best = null;
    let most = null;
    for (const c of copies || []) {
        const s = packetSignal(c);
        const has = [s.rssi === null ? -Infinity : s.rssi, s.snr === null ? -Infinity : s.snr];
        if (!best || has[0] > most[0] || (has[0] === most[0] && has[1] > most[1])) {
            best = c;
            most = has;
        }
    }
    return best;
}

/** Hops travelled, when it can be known. */
export function packetHops(p) {
    const r = rawOf(p);
    if (p.backend === 'meshcore' || String(p.from_id || '').startsWith('mc:')) {
        if (Array.isArray(p.route_hops) && p.route_hops.length) return p.route_hops.length;
        const n = num(r.path_len);
        return n !== null && n >= 0 && n < 64 ? n : null;
    }
    const start = num(r.hopStart);
    const limit = num(r.hopLimit);
    if (start !== null && limit !== null && start >= limit) return start - limit;
    return null;
}

export function hasCoords(p) {
    const la = num(p.latitude);
    const lo = num(p.longitude);
    return la !== null && lo !== null && !(la === 0 && lo === 0) && Math.abs(la) <= 90 && Math.abs(lo) <= 180;
}

export function fmtCoord(v) {
    const n = num(v);
    return n === null ? '—' : n.toFixed(5);
}

/** Clickable node reference. Renders a <button data-node-id> for real node ids,
 *  a plain span for labels that do not identify one node (channel sender names…). */
export function nodeRef(id, name, { cls = '' } = {}) {
    const label = nodes.name(id, name) || id || 'Unknown';
    if (isNodeId(id)) {
        return html`<button type="button" class="node-ref ${cls}" data-node-id="${id}" data-node-name="${label}">${label}</button>`;
    }
    return html`<span class="${cls}">${label}</span>`;
}

/* A MeshCore channel message says who sent it in its text only ("Name: hello"), so its
 * sender is a name, not a node id. */
const NOT_A_NAME = new Set(['', 'unknown', 'channel', 'self']);

/** Whether a channel message's sender label is somebody's name. */
export function isSenderName(name) {
    return typeof name === 'string' && !isNodeId(name) && !NOT_A_NAME.has(name.trim().toLowerCase());
}

/** The sender of a channel message, by name. Opens that node when exactly one known node
 *  goes by the name, and otherwise what has been heard under the name. */
export function senderRef(name, { cls = '' } = {}) {
    const label = String(name ?? '');
    if (!isSenderName(label)) return html`<span class="${cls}">${label || 'Unknown'}</span>`;
    const id = nodes.idForName(label);
    return id
        ? html`<button type="button" class="node-ref ${cls}" data-node-id="${id}" data-node-name="${label}">${label}</button>`
        : html`<button type="button" class="node-ref ${cls}" data-sender="${label}">${label}</button>`;
}

/** Sender cell of a packet whose own from and to are the truth. */
export function fromRef(p, { cls = '' } = {}) {
    // A MeshCore channel message is stored under its sender's name.
    if (p.backend === 'meshcore' && !isNodeId(p.from_id) && String(p.to_id ?? '').startsWith('channel:')) {
        return senderRef(p.from_name || p.from_id, { cls });
    }
    return nodeRef(p.from_id, p.from_name, { cls });
}

/** What a text packet says, or '' when it could not be read. */
export function packetText(p) {
    if (p.backend === 'meshcore' && p.channel_hash) return p.channel_text || '';
    return p.message || rawOf(p).text || '';
}

/** Destination cell: broadcast, channel or node. */
export function destRef(p) {
    const to = String(p.to_id ?? '');
    if (to === '^all' || to === 'broadcast' || to === '!ffffffff') return html`<span class="faint">all</span>`;
    if (to.startsWith('channel:')) return html`<span class="lv-chan">${icon('hash')}${to.slice(8) || 'channel'}</span>`;
    return nodeRef(to, p.to_name);
}

/* ── Who an overheard packet is from and for ──────────────────────────────
 * A MeshCore radio hears packets that are passing by. They are encrypted, but
 * each says a little about its two ends: one byte of each node's key, or for an
 * info request the caller's whole key. The server turns that into `sender` and
 * `target_node`; these helpers turn those into something to show. */

const SURE = 0.5;       // below this a one-byte match is not worth naming

function party(info) {
    if (!info || typeof info !== 'object') return null;
    if (info.exact) {
        return info.name
            ? { kind: 'node', id: info.node_id, name: info.name }
            : { kind: 'key', id: info.node_id, key: String(info.key || '') };
    }
    const names = Array.isArray(info.candidate_names) ? info.candidate_names : [];
    const count = num(info.candidates) || 0;
    const name = info.name || names[0] || '';
    // One byte never proves who it is: the only known node with that ID is still a guess,
    // because a node this station has not heard of may share it.
    if (name && (count === 1 || (num(info.confidence) || 0) >= SURE)) {
        return { kind: 'guess', id: info.node_id || '', name, hash: String(info.hash || ''), count, confidence: num(info.confidence) || 0, names };
    }
    return { kind: 'unknown', hash: String(info.hash || ''), count, names };
}

/**
 * { from, to } for a packet a MeshCore radio overheard, or null when the packet's own
 * from/to are the truth (everything on Meshtastic, adverts, messages to this station).
 * Each end is { kind: 'node'|'key'|'guess'|'unknown'|'channel'|'sender', … }. A channel
 * message that could be read names its sender in its text: that end is { kind: 'sender', name }.
 */
export function packetParties(p) {
    if (!p || p.backend !== 'meshcore') return null;
    const nobody = () => ({ kind: 'unknown', hash: '', count: 0, names: [] });
    if (p.channel_hash) {
        return {
            from: isSenderName(p.channel_sender) ? { kind: 'sender', name: p.channel_sender } : nobody(),
            to: { kind: 'channel', hash: String(p.channel_hash), name: p.channel_name || '' },
        };
    }
    const from = party(p.sender);
    const to = party(p.target_node);
    // `overheard` covers packets that name neither end, whatever sender they were stored
    // under: before 4.1 that was the listening station itself.
    if (!from && !to && !p.overheard) return null;
    return { from: from || nobody(), to: to || nobody() };
}

function guessTip(x) {
    if (x.count <= 1) return `Probably ${x.name}: the only known node whose ID starts ${x.hash}. The packet names its ends by one byte only.`;
    return `Probably ${x.name}. The packet names its ends by one byte only; ${x.count} known nodes share the ID ${x.hash} (${Math.round(x.confidence * 100)}% sure).`;
}

function unknownTip(x) {
    if (!x.hash) return 'The packet does not say who sent it.';
    const some = x.names.slice(0, 4).join(', ');
    return x.count
        ? `One of ${x.count} nodes whose ID starts ${x.hash}${some ? `: ${some}${x.count > 4 ? '…' : ''}` : ''}.`
        : `A node whose ID starts ${x.hash}; none is known here yet.`;
}

/** One end of an overheard packet, as a fragment. */
export function partyRef(x, { cls = '' } = {}) {
    if (!x) return html`<span class="faint">unknown</span>`;
    if (x.kind === 'node') return x.id ? nodeRef(x.id, x.name, { cls }) : html`<span class="${cls}">${x.name}</span>`;
    if (x.kind === 'sender') return senderRef(x.name, { cls });
    if (x.kind === 'key') {
        const short = `${x.key.slice(0, 8)}…`;
        return html`<button type="button" class="node-ref node-key mono ${cls}" data-node-id="${x.id}" data-node-name="${x.id}"
            data-tip="A node known only by its key (${x.key}). It has not been heard announcing a name.">${short}</button>`;
    }
    if (x.kind === 'guess') {
        const mark = html`<span class="guess-mark" aria-hidden="true">?</span><span class="sr-only"> (probably)</span>`;
        return x.id
            ? html`<button type="button" class="node-ref node-guess ${cls}" data-node-id="${x.id}" data-node-name="${x.name}" data-tip="${guessTip(x)}">${x.name}${mark}</button>`
            : html`<span class="node-guess ${cls}" data-tip="${guessTip(x)}">${x.name}${mark}</span>`;
    }
    if (x.kind === 'channel') {
        if (x.name) return html`<span class="lv-chan" data-tip="Channel ${x.name} (ID ${x.hash})">${icon('hash')}${x.name.replace(/^#/, '')}</span>`;
        return html`<span class="lv-chan faint" data-tip="A channel this station is not on (channel ID ${x.hash}).">${icon('hash')}${x.hash}</span>`;
    }
    return html`<span class="node-unknown faint" data-tip="${unknownTip(x)}">${x.hash ? html`<span class="mono">${x.hash}</span> ` : ''}unknown</span>`;
}

/** Plain name of one end, for sentences. '' when there is nothing worth saying. */
export function partyText(x) {
    if (!x) return '';
    if (x.kind === 'node' || x.kind === 'guess' || x.kind === 'sender') return x.name;
    if (x.kind === 'key') return `${x.key.slice(0, 8)}…`;
    if (x.kind === 'channel') return x.name || (x.hash ? `#${x.hash}` : '');
    return '';
}

const ADVERT_KINDS = { 1: 'Companion', 2: 'Repeater', 3: 'Room server', 4: 'Sensor' };

const fx = (v, d = 1) => (num(v) === null ? null : num(v).toFixed(d));

/** One hop of a packet's `route_hops`, when that reading is fairly sure which repeater it
 *  is: { name, hash, count, confidence, id }, else null. The one rule for naming a hop from it. */
export function likelyHop(hop) {
    if (!hop || !hop.name) return null;
    const count = num(hop.candidates) || 0;
    const confidence = num(hop.confidence) || 0;
    if (count !== 1 && confidence < SURE) return null;
    return { name: String(hop.name), hash: String(hop.hash || ''), count, confidence, id: String(hop.node_id || '') };
}

/** A row's own reading of the last repeater on its path: a guess, null where the reading is
 *  unsure, undefined where the row has no reading of that path at all. */
function ownLastHop(p, path) {
    const hops = Array.isArray(p.route_hops) ? p.route_hops : [];
    if (hops.length !== path.hops) return undefined;
    const guess = likelyHop(hops[hops.length - 1]);
    const last = path.hex.slice(-path.size * 2);
    return guess && guess.hash.toLowerCase() === last.toLowerCase() ? guess : null;
}

/* A path of one hop has no reading of its own: the list weighs a hop by the hops beside it,
 * and it has none. Its repeater is still the one this station hears at the end of longer
 * paths, so it is lent the name those give its ID: when at least LEND_FROM rows on hand read
 * that ID as the last hop, all as the same repeater and none of them unsure. */
const LEND_FROM = 3;
let lastHopsKnown = new Map(); // "size:hash" -> the guess, with `lent`: how many rows agree
const sameRepeater = (a, b) => (a.id && b.id ? a.id === b.id : a.name === b.name);

/** The name each last-hop ID is given by the rows that read it at the end of a longer path:
 *  Map "size:hash" -> guess with `lent`. An ID read two ways, unsurely or too rarely is left out. */
export function lastHopNames(rows) {
    const read = new Map(); // "size:hash" -> { guess, n }, or null once it cannot be lent
    for (const p of Array.isArray(rows) ? rows : []) {
        const path = packetPath(p);
        if (!path || path.hops < 2 || !pathTravelled(p)) continue;
        const guess = ownLastHop(p, path);
        if (guess === undefined) continue;
        const key = `${path.size}:${path.hex.slice(-path.size * 2).toLowerCase()}`;
        const had = read.get(key);
        if (had === null) continue;
        if (!guess || (had && !sameRepeater(had.guess, guess))) read.set(key, null);
        else if (had) had.n += 1;
        else read.set(key, { guess, n: 1 });
    }
    const names = new Map();
    for (const [key, r] of read) if (r && r.n >= LEND_FROM) names.set(key, { ...r.guess, lent: r.n });
    return names;
}

/** Take the rows on hand as what is known about last hops (see lastHopNames). The Live log
 *  does this with every list it shows; with nothing taken, nothing is lent. Returns a string
 *  that changes when a name that would be lent does, so lines drawn before it can be redrawn. */
export function rememberLastHops(rows) {
    lastHopsKnown = lastHopNames(rows);
    return [...lastHopsKnown].map(([key, g]) => `${key}=${g.id || g.name}`).sort().join(' ');
}

/** Who the packet list takes the last repeater on a packet's path for: the one this station
 *  heard it from. It stands in, marked as a guess, where the path reading (/api/path) names
 *  nobody for that hop. null on a direct route, or where the list is unsure or says nothing. */
export function lastHopGuess(p, path = packetPath(p)) {
    if (!p || !path || !pathTravelled(p)) return null;
    const own = ownLastHop(p, path);
    if (own !== undefined) return own;
    return path.hops === 1 ? lastHopsKnown.get(`${path.size}:${path.hex.toLowerCase()}`) || null : null;
}

/** Why a guessed repeater is only a guess, for a tooltip. */
export function guessReason(guess) {
    if (guess.lent) return `${guess.lent} longer paths in this list end at the ID ${guess.hash}, each read as this repeater`;
    const sure = `${Math.round(guess.confidence * 100)}% sure`;
    return guess.count > 1 ? `${guess.count} known nodes share the ID ${guess.hash} (${sure})`
        : `the only known node whose ID starts ${guess.hash}`;
}

/** What a packet's panel says above the map of its path: `hops` as withLastHopGuess gives them. */
export function pathNote(hops) {
    const n = hops.length;
    const named = hops.filter((h) => h.how !== 'unknown').length;
    const guess = n ? hops[n - 1].guess : null;
    if (guess) {
        // The last repeater is the packet list's reading, not a confirmed one.
        const count = n === 1 ? `The repeater is probably ${guess.name}.`
            : named ? `${named} of ${n} repeaters identified; the last is probably ${guess.name}.`
            : `None of the ${n} repeaters is confirmed; the last is probably ${guess.name}.`;
        return `${count} A path names each repeater by the start of its key, so ${n === 1 ? 'a name is confirmed' : 'the other names are shown'} only where a link seen on other paths ${n === 1 ? 'bears it out' : 'confirms them'}.`;
    }
    const count = named === n ? (n === 1 ? 'The repeater is identified.' : `All ${n} repeaters identified.`)
        : named ? `${named} of ${n} repeaters identified.`
        : n === 1 ? 'The repeater could not be identified.' : `None of the ${n} repeaters could be identified.`;
    if (hops.every((h) => h.how === 'certain')) return count;
    return `${count} A path names each repeater by the start of its key, so a name is shown only where a link seen on other paths confirms it.`;
}

/** The path as the server reads it, with the last repeater given the packet list's name for
 *  it where the server names nobody: the same fallback as a copy's line in Live. The hop
 *  stays `how: 'unknown'` and gains `guess`; the map still draws only confirmed repeaters. */
export function withLastHopGuess(hops, p, path) {
    const last = hops.length - 1;
    if (last < 0 || hops.length !== path.hops || hops[last].how !== 'unknown') return hops;
    const guess = lastHopGuess(p, path);
    if (!guess) return hops;
    return [...hops.slice(0, last), { ...hops[last], guess }];
}

/** " · first relayed by X" for an overheard packet: the repeater nearest its sender. */
function heardNear(p) {
    const hops = Array.isArray(p.route_hops) ? p.route_hops : [];
    if (!hops.length) return num(rawOf(p).path_len) === 0 ? ' · heard directly' : '';
    const first = likelyHop(hops[0]);
    return first ? ` · first relayed by ${first.name}` : '';
}

/** One-line plain-text summary for a list row. `names` adds who an overheard packet is
 *  from and for, for lists that have no sender and destination columns of their own. */
export function packetSummary(p, { names = false } = {}) {
    const r = rawOf(p);
    const kind = packetType(p.port_name).kind;
    if (kind === 'text') {
        const text = packetText(p);
        if (text) return text;
        if (p.backend === 'meshcore' && p.channel_hash) {
            return p.channel_name
                ? `Message on ${p.channel_name}, overheard — could not read`
                : `Chat on a channel this station is not on, overheard${heardNear(p)}`;
        }
        return '(no text)';
    }
    if (kind === 'position') {
        if (!hasCoords(p)) return 'Position (no fix)';
        const alt = num(p.altitude);
        return `${fmtCoord(p.latitude)}, ${fmtCoord(p.longitude)}${alt !== null ? ` · ${alt} m` : ''}`;
    }
    if (kind === 'nodeinfo') {
        if (p.backend === 'meshcore') {
            // The sender column carries the name; say what it is and where.
            const what = ADVERT_KINDS[num(r.adv_type)] || 'Advert';
            return hasCoords(p) ? `${what} at ${fmtCoord(p.latitude)}, ${fmtCoord(p.longitude)}` : `${what}, no position given`;
        }
        const u = (r.decoded && r.decoded.user) || {};
        return [u.longName || p.from_name, u.shortName ? `(${u.shortName})` : '', u.hwModel ? `· ${u.hwModel}` : ''].filter(Boolean).join(' ');
    }
    if (kind === 'telemetry') {
        const parts = [];
        if (num(p.battery_level) !== null) parts.push(`battery ${num(p.battery_level) > 100 ? 'USB' : num(p.battery_level) + '%'}`);
        if (num(p.voltage) !== null) parts.push(`${fx(p.voltage, 2)} V`);
        if (num(p.channel_util) !== null) parts.push(`ch ${fx(p.channel_util)}%`);
        if (num(p.air_util_tx) !== null) parts.push(`air ${fx(p.air_util_tx)}%`);
        const env = (r.decoded && r.decoded.telemetry && r.decoded.telemetry.environmentMetrics) || null;
        if (env) {
            if (num(env.temperature) !== null) parts.push(`${fx(env.temperature)} °C`);
            if (num(env.relativeHumidity) !== null) parts.push(`${fx(env.relativeHumidity, 0)}% RH`);
        }
        return parts.join(' · ') || (typeof p.payload === 'string' && p.backend === 'meshcore' ? p.payload : 'Telemetry');
    }
    if (kind === 'trace') {
        if (p.backend === 'meshcore') {
            if (r.out_path || r.in_path) return `Traceroute result${r.pubkey_pre ? ' to ' + r.pubkey_pre : ''}`;
            const hops = Array.isArray(p.route_hops) ? p.route_hops : [];
            const label = r.payload_typename === 'TRACE' ? 'Trace' : 'Path discovery';
            if (hops.length >= 2) return `${label} from near ${hops[0].name || hops[0].hash} · ${hops.length} hops`;
            return `${label}${num(p.hop_limit) !== null ? ` · ${p.hop_limit} hops` : ''}`;
        }
        const route = (r.decoded && r.decoded.traceroute && r.decoded.traceroute.route) || [];
        return route.length ? `Route via ${route.length} hop${route.length === 1 ? '' : 's'}` : 'Traceroute';
    }
    if (kind === 'routing') {
        const t = r.payload_typename || '';
        if (p.backend === 'meshcore' && (t === 'REQ' || t === 'RESPONSE' || t === 'ANON_REQ')) {
            // Who and to whom are in the sender and destination columns.
            const what = t === 'REQ' ? 'Request to a node' : t === 'RESPONSE' ? 'Reply to a request' : 'Login or info request';
            if (names) {
                const ends = packetParties(p);
                const a = ends ? partyText(ends.from) : '';
                const b = ends ? partyText(ends.to) : '';
                const short = t === 'REQ' ? 'Request' : t === 'RESPONSE' ? 'Reply' : 'Login or info request';
                if (a || b) return `${short}${a ? ` from ${a}` : ''}${b ? ` to ${b}` : ''}, overheard`;
            }
            return `${what}, overheard${heardNear(p)}`;
        }
        if (p.backend !== 'meshcore') {
            const err = r.decoded && r.decoded.routing && r.decoded.routing.errorReason;
            return err && err !== 'NONE' ? `Routing error: ${err}` : 'Delivery acknowledgement';
        }
        return typeof p.payload === 'string' && p.payload ? p.payload : 'Routing';
    }
    if (p.backend === 'meshcore' && p.channel_hash && p.port_name === 'GRP_DATA') {
        return p.channel_name
            ? `Data on ${p.channel_name}, overheard${heardNear(p)}`
            : `Data for a channel this station is not on, overheard${heardNear(p)}`;
    }
    const pl = typeof p.payload === 'string' ? p.payload : '';
    return pl && pl.length <= 80 && pl !== p.port_name ? pl : packetType(p.port_name).label;
}

/** Signal bars fragment. */
export function signalHTML(p, { numbers = true, note = '' } = {}) {
    const s = packetSignal(p);
    if (!s.level && s.rssi === null && s.snr === null) return html`<span class="sig faint">—</span>`;
    const figures = [s.rssi !== null ? `RSSI ${s.rssi} dBm` : '', s.snr !== null ? `SNR ${s.snr} dB` : ''].filter(Boolean).join(' · ');
    const tip = note ? `${note}: ${figures}` : figures;      // (whose figures they are, where that needs saying)
    return html`<span class="sig" data-level="${s.level}" data-tip="${tip}">
        <span class="sig-bars" aria-hidden="true"><i></i><i></i><i></i><i></i></span>${numbers
            ? html`<span>${s.rssi !== null ? s.rssi : ''}${s.rssi !== null && s.snr !== null ? '/' : ''}${s.snr !== null ? s.snr : ''}</span>` : ''}
        <span class="sr-only">${tip}</span></span>`;
}

export function backendBadge(backend) {
    if (backend === 'meshcore') return html`<span class="badge badge-mc" data-tip="MeshCore">MC</span>`;
    if (backend === 'meshtastic') return html`<span class="badge badge-mt" data-tip="Meshtastic">MT</span>`;
    return html`<span class="badge">${backend || '?'}</span>`;
}

/** Readable form of a radio/device id: drops the backend prefix, and returns '' for the
 *  bare numeric id the server invents for a radio that has not identified itself yet. */
export function readableDeviceId(id) {
    const v = String(id || '').replace(/^(meshtastic|meshcore):/, '');
    return v && !/^\d{6,}$/.test(v) ? v : '';
}

/** Human label for a radio {device_id, type, name}: its node name, else a readable
 *  configured id, else the backend ("Meshtastic radio"). Never a raw object id. */
/** What the station calls the radio that heard a packet. `devices` is the list of its radios. */
export function radioName(deviceId, devices) {
    const id = String(deviceId || '');
    if (!id) return '';
    const d = (devices || []).find((x) => x && x.device_id === id);
    return d ? deviceLabel(d) : readableDeviceId(id) || 'Radio';
}

export function deviceLabel(d, { bare = false } = {}) {
    if (!d) return '';
    const name = d.name || d.device_name || '';
    if (name && name !== d.device_id && readableDeviceId(name)) return readableDeviceId(name);
    const id = readableDeviceId(d.device_id);
    if (id || bare) return id;
    return d.type === 'meshcore' ? 'MeshCore radio' : d.type === 'meshtastic' ? 'Meshtastic radio' : 'Radio';
}
