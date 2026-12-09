/* Node directory: one shared, periodically refreshed copy of /nodes with O(1)
 * lookups by id and by name. Everything that shows a node name goes through here. */
import { api } from './api.js';
import { store } from './state.js';
import { ageSeconds } from './time.js';

let list = [];
const byId = new Map();
const byName = new Map(); // lower-cased name -> [node]
let loadedAt = 0;
let inflight = null;

function index(nodes) {
    list = nodes;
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

export const nodes = {
    /** Load (or reuse a copy younger than maxAge ms). Never rejects: returns the last good list. */
    async load({ maxAge = 60000, force = false } = {}) {
        if (!force && loadedAt && Date.now() - loadedAt < maxAge) return list;
        if (inflight) return inflight;
        inflight = api.get('/nodes')
            .then((data) => {
                index(((data && data.nodes) || []).map(normalise));
                loadedAt = Date.now();
                store.set('nodesVersion', (store.get('nodesVersion') || 0) + 1);
                return list;
            })
            .finally(() => { inflight = null; });
        return inflight;
    },
    get all() { return list; },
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
    /** Case-insensitive search over name, short name and id. */
    search(query, limit = 8) {
        const q = String(query || '').trim().toLowerCase();
        if (!q) return [];
        const starts = [];
        const contains = [];
        for (const n of list) {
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
