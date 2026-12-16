/* Node directory: one shared, periodically refreshed copy of /nodes with O(1)
 * lookups by id and by name. Everything that shows a node name goes through here.
 *
 * It holds every node the station has heard, because a name or a sender is
 * matched against all of them. What a page lists is narrower: a node not heard
 * for the number of days the server gives (hide_after_days) is left out of
 * lists and searches. Nothing is forgotten: such a node still has its name,
 * still opens from a packet or message of its own, and is listed again once heard. */
import { api } from './api.js';
import { store } from './state.js';
import { ageSeconds, parseTs } from './time.js';

let list = [];
let listed = [];          // the nodes a list shows: those heard within hideAfterDays
let hideAfterDays = 0;    // 0: every node is listed
const byId = new Map();
const byName = new Map(); // lower-cased name -> [node]
let loadedAt = 0;
let inflight = null;

/** Whether something last heard then is recent enough to be listed. */
function isListed(lastSeen) {
    return !hideAfterDays || ageSeconds(lastSeen) < hideAfterDays * 86400;
}

function index(nodes) {
    list = nodes;
    listed = hideAfterDays ? nodes.filter((n) => isListed(n.lastSeen)) : nodes;
    byId.clear();
    byName.clear();
    for (const n of nodes) {
        byId.set(n.id, n);
        const key = (n.name || '').toLowerCase();
        if (key) {
            if (!byName.has(key)) byName.set(key, []);
            byName.get(key).push(n);
        }
    }
}

const str = (v) => (v === null || v === undefined ? '' : String(v));

function normalise(n) {
    const id = str(n.id);
    return {
        id,
        name: str(n.longName) || str(n.name) || str(n.shortName) || id,
        shortName: str(n.shortName),
        hwModel: str(n.hwModel),
        lastSeen: n.lastSeen || n.last_seen || null,
        backend: str(n.backend) || (id.startsWith('mc:') ? 'meshcore' : 'meshtastic'),
        snr: n.snr ?? null,
        battery: n.battery ?? n.batteryLevel ?? n.battery_level ?? null,
        role: str(n.role),
    };
}

/** A name with everything but its letters and digits taken out: "Gaz IW 🌴" and "gaz-iw" are alike. */
const plain = (s) => str(s).normalize('NFKD').toLowerCase().replace(/[^\p{L}\p{N}]+/gu, '');
const newestFirst = (a, b) => ageSeconds(a.lastSeen) - ageSeconds(b.lastSeen);

/** A string that identifies one concrete node (as opposed to a channel sender label). */
export function isNodeId(id) {
    return typeof id === 'string' && (/^![0-9a-f]{8}$/i.test(id) || /^mc:[0-9a-f]{6,64}$/i.test(id));
}

/** online < 30 min, stale < 24 h, otherwise offline. */
export function nodeState(lastSeen) {
    const age = ageSeconds(lastSeen);
    if (age < 30 * 60) return 'online';
    if (age < 24 * 3600) return 'stale';
    return 'offline';
}

/** A node's presence for its panel, taking relaying into account.
 *
 * `lastHeard` is when the node itself was heard (its own packets or, for a
 * channel sender, a message under its name — see `heardAs`). `relayed` is when
 * it was last seen passing other stations' packets on, or null. A repeater can
 * go days without announcing itself while quietly relaying all the while, so
 * when relaying is the fresher evidence we trust it and call the node *probably*
 * online — the same sighting the nodes list already counts, just said plainly
 * here instead of reading as "offline".
 *
 * Returns `{ level, probable, at }`: `level` is online/stale/offline from the
 * freshest evidence (same thresholds as `nodeState`); `probable` is true when
 * that evidence is a relay sighting rather than a direct one; `at` is the
 * timestamp the level was judged from. */
export function nodePresence(lastHeard, relayed) {
    const directAge = ageSeconds(lastHeard);
    const relayAge = ageSeconds(relayed);
    const byRelay = relayAge < directAge;          // relaying is the fresher evidence
    const age = byRelay ? relayAge : directAge;
    let level = 'offline';
    if (age < 30 * 60) level = 'online';
    else if (age < 24 * 3600) level = 'stale';
    return { level, probable: byRelay && level !== 'offline', at: byRelay ? relayed : lastHeard };
}

/** What a node's panel counts as the node being heard, from /api/node's answer.
 *
 * A MeshCore channel message names its sender but carries no key.  Where one
 * node alone goes by the name (namesakes: how many known nodes do), a message
 * under it is the node being heard: most people's radios announce themselves
 * rarely, and would read as offline while they chat.  Where several nodes
 * share the name nothing says which of them spoke, and nothing is added.
 * The nodes list is given the same treatment by the server. */
export function heardAs(d, namesakes) {
    const count = (v) => (typeof v === 'number' && Number.isFinite(v) ? v : null);
    const alone = isNodeId(d.id) && !d.name_only && namesakes <= 1;
    const key = parseTs(d.last_seen);
    const said = alone ? parseTs(d.said_last) : null;
    const bySaid = !!said && !(key && key >= said);
    return {
        lastHeard: bySaid ? d.said_last : (d.last_seen || null),
        bySaid,
        packets24h: count(d.packets_24h) === null ? null : d.packets_24h + (alone ? (count(d.said_24h) || 0) : 0),
    };
}

export const nodes = {
    /** Load (or reuse a copy younger than maxAge ms). Never rejects: returns the last good list. */
    async load({ maxAge = 60000, force = false } = {}) {
        if (!force && loadedAt && Date.now() - loadedAt < maxAge) return list;
        if (inflight) return inflight;
        inflight = api.get('/nodes')
            .then((data) => {
                const days = Number(data && data.hide_after_days);
                hideAfterDays = Number.isFinite(days) && days > 0 ? days : 0;
                index(((data && data.nodes) || []).map(normalise));
                loadedAt = Date.now();
                store.set('nodesVersion', (store.get('nodesVersion') || 0) + 1);
                return list;
            })
            .finally(() => { inflight = null; });
        return inflight;
    },
    /** Every node known, however long ago it was heard: for names and for matching, not for lists. */
    get all() { return list; },
    /** The nodes a list shows: those heard within hideAfterDays. */
    get listed() { return listed; },
    /** Nodes not heard for this many days are left out of lists; 0 when every node is listed. */
    get hideAfterDays() { return hideAfterDays; },
    isListed,
    get loaded() { return loadedAt > 0; },
    get(id) { return byId.get(id) || null; },
    /** Display name for an id; falls back to the supplied name, then the id. */
    name(id, fallback = '') {
        const n = byId.get(id);
        if (n && n.name && n.name !== id) return n.name;
        return fallback && fallback !== id ? fallback : (id || '');
    },
    /** Resolve a display name to a node id, only when it is unambiguous. */
    idForName(name) {
        const hits = byName.get(String(name || '').toLowerCase());
        return hits && hits.length === 1 ? hits[0].id : null;
    },
    /** Every known node that goes by exactly this name, most recently heard first. */
    named(name) {
        return (byName.get(str(name).toLowerCase()) || []).slice().sort(newestFirst);
    },
    /** Known nodes whose name differs from this one only in spacing, symbols or emoji. */
    similar(name, limit = 5) {
        const want = plain(name);
        if (want.length < 3) return [];
        const exact = str(name).toLowerCase();
        return list.filter((n) => n.name.toLowerCase() !== exact && plain(n.name) === want).sort(newestFirst).slice(0, limit);
    },
    /** Case-insensitive search over the name, short name and id of the nodes that are listed. */
    search(query, limit = 8) {
        const q = String(query || '').trim().toLowerCase();
        if (!q) return [];
        const starts = [];
        const contains = [];
        for (const n of listed) {
            const name = n.name.toLowerCase();
            const id = n.id.toLowerCase();
            const sn = n.shortName.toLowerCase();
            if (name.startsWith(q) || sn.startsWith(q) || id.startsWith(q) || id.replace(/^(!|mc:)/, '').startsWith(q)) starts.push(n);
            else if (name.includes(q) || id.includes(q)) contains.push(n);
            if (starts.length >= limit) break;
        }
        return starts.concat(contains).slice(0, limit);
    },
};
