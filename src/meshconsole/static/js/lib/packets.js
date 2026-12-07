/* Packet helpers shared by the Live log, node drawer and other views. Pure functions
 * returning plain values or html`` fragments (always escaped). */
import { html, icon } from './dom.js';
import { nodes, isNodeId } from './nodes.js';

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

/** Port names grouped for the "type" filter (value is what the server's port_filter expects). */
export const TYPE_FILTERS = [
    { value: '', label: 'All types' },
    { value: 'TEXT_MESSAGE_APP,TEXT_MESSAGE', label: 'Text messages' },
    { value: 'POSITION_APP', label: 'Position' },
    { value: 'NODEINFO_APP,NODEINFO', label: 'Node info / adverts' },
    { value: 'TELEMETRY_APP', label: 'Telemetry' },
    { value: 'TRACEROUTE_APP,TRACEROUTE', label: 'Traceroute / paths' },
    { value: 'ROUTING_APP,ROUTING', label: 'Routing' },
    { value: 'ANON_REQ', label: 'Info requests' },
    { value: 'GRP_DATA', label: 'Group data' },
];

/** Stable identity for keyed list diffing: the server's packet id when it sends one. */
export function packetKey(p) {
    if (p && (typeof p.id === 'number' || (typeof p.id === 'string' && p.id !== ''))) return `#${p.id}`;
    return `${p.timestamp}|${p.from_id}|${p.to_id}|${p.port_name}|${p.device_id || ''}`;
}

export function rawOf(p) {
    return p && typeof p.raw_packet === 'object' && p.raw_packet ? p.raw_packet : {};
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

/** Destination cell: broadcast, channel or node. */
export function destRef(p) {
    const to = String(p.to_id ?? '');
    if (to === '^all' || to === 'broadcast' || to === '!ffffffff') return html`<span class="faint">all</span>`;
    if (to.startsWith('channel:')) return html`<span class="lv-chan">${icon('hash')}${to.slice(8) || 'channel'}</span>`;
    return nodeRef(to, p.to_name);
}

function targetText(t) {
    if (!t) return '';
    if (typeof t === 'string') return t;
    if (t.candidates === 1 && t.name) return t.name;
    if (Array.isArray(t.candidate_names) && t.candidate_names.length) {
        return (t.confidence || 0) >= 0.5 ? t.candidate_names[0] : t.candidate_names.slice(0, 2).join(' / ');
    }
    return t.name || t.hash || '';
}

const fx = (v, d = 1) => (num(v) === null ? null : num(v).toFixed(d));

/** One-line plain-text summary for a list row. */
export function packetSummary(p) {
    const r = rawOf(p);
    const kind = packetType(p.port_name).kind;
    if (kind === 'text') return p.message || r.text || '(no text)';
    if (kind === 'position') {
        if (!hasCoords(p)) return 'Position (no fix)';
        const alt = num(p.altitude);
        return `${fmtCoord(p.latitude)}, ${fmtCoord(p.longitude)}${alt !== null ? ` · ${alt} m` : ''}`;
    }
    if (kind === 'nodeinfo') {
        if (p.backend === 'meshcore') {
            const name = p.from_name || String(p.payload || '').replace(/^ADVERT:\s*/, '');
            return `${name}${hasCoords(p) ? ` · ${fmtCoord(p.latitude)}, ${fmtCoord(p.longitude)}` : ''}`;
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
        const target = targetText(p.target_node);
        const sender = typeof p.sender_node === 'string' && !/^[0-9a-f]{12}$/.test(p.sender_node) ? p.sender_node : '';
        const tail = `${target ? ' for ' + target : ''}${sender ? ' from ' + sender : ''}`;
        if (t === 'REQ') return `Route request${tail}`;
        if (t === 'RESPONSE') return `Route response${tail}`;
        if (t === 'ANON_REQ') return `Info request${target ? ' about ' + target : ''}${sender ? ' from ' + sender : ''}`;
        if (p.backend !== 'meshcore') {
            const err = r.decoded && r.decoded.routing && r.decoded.routing.errorReason;
            return err && err !== 'NONE' ? `Routing error: ${err}` : 'Delivery acknowledgement';
        }
        return typeof p.payload === 'string' && p.payload ? p.payload : 'Routing';
    }
    const pl = typeof p.payload === 'string' ? p.payload : '';
    return pl && pl.length <= 80 && pl !== p.port_name ? pl : packetType(p.port_name).label;
}

/** Signal bars fragment. */
export function signalHTML(p, { numbers = true } = {}) {
    const s = packetSignal(p);
    if (!s.level && s.rssi === null && s.snr === null) return html`<span class="sig faint">—</span>`;
    const tip = [s.rssi !== null ? `RSSI ${s.rssi} dBm` : '', s.snr !== null ? `SNR ${s.snr} dB` : ''].filter(Boolean).join(' · ');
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
export function deviceLabel(d, { bare = false } = {}) {
    if (!d) return '';
    const name = d.name || d.device_name || '';
    if (name && name !== d.device_id && readableDeviceId(name)) return readableDeviceId(name);
    const id = readableDeviceId(d.device_id);
    if (id || bare) return id;
    return d.type === 'meshcore' ? 'MeshCore radio' : d.type === 'meshtastic' ? 'Meshtastic radio' : 'Radio';
}
