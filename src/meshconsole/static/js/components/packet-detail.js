/* Packet detail drawer: decoded fields for every packet type, the route path,
 * a lazy mini-map and the raw JSON. */
import { html, icon, setHTML, node, linkify, jsonHTML, copyText, on } from '../lib/dom.js';
import { api } from '../lib/api.js';
import { openDrawer, toast } from '../lib/ui.js';
import { fmtDateTime, agoLong, fmtDuration, parseTs } from '../lib/time.js';
import { packetType, packetTypeOf, packetSignal, packetHops, packetSummary, packetText, packetParties, partyRef, rawOf, hasCoords, fmtCoord, nodeRef, fromRef, destRef, backendBadge, signalHTML, packetKey, packetPath, pathTravelled, packetTime, radioName, fmtOffset, readableDeviceId } from '../lib/packets.js';
import { routePathHTML } from './route-path.js';
import { mountMiniMap } from './minimap.js';
import { mountPathMap } from './path-map.js';
import { isNodeId } from '../lib/nodes.js';
import { router } from '../lib/router.js';

const n = (v) => (typeof v === 'number' && Number.isFinite(v) ? v : null);
const row = (label, value) => (value === null || value === undefined || value === '' ? '' : html`<dt>${label}</dt><dd>${value}</dd>`);

function tile(label, value, unit = '', sub = '') {
    return html`<div class="tile"><span class="tile-label">${label}</span>
        <span class="tile-value">${value}${unit ? html`<small>${unit}</small>` : ''}</span>${sub ? html`<span class="tile-sub">${sub}</span>` : ''}</div>`;
}

/** The id line under one end of an overheard packet. */
function endId(x) {
    if (x.kind === 'node' || x.kind === 'key') return x.id || '';
    if (x.kind === 'guess' || x.kind === 'unknown') return x.hash ? `ID ${x.hash}…` : '';
    if (x.kind === 'channel') return `channel ID ${x.hash}`;
    return '';
}

function candidateList(target) {
    if (!target || typeof target !== 'object') return '';
    const names = Array.isArray(target.candidate_names) ? target.candidate_names : [];
    if (target.candidates === 1 && target.name) return html`${target.name}`;
    if (names.length) {
        const conf = Math.round((target.confidence || 0) * 100);
        return html`${names.slice(0, 4).join(' / ')}${names.length > 4 ? ` +${names.length - 4}` : ''} <span class="faint num">(${conf}% sure)</span>`;
    }
    return html`<span class="mono">${target.hash || ''}</span>`;
}

/** One end of an overheard packet, spelled out: how it was identified and how surely. */
function partyDetail(info) {
    if (info.exact) {
        return html`${info.name || html`<span class="faint">no name heard yet</span>`}
            <span class="faint">· named by its key</span> <span class="mono faint">${info.key}</span>`;
    }
    const names = Array.isArray(info.candidate_names) ? info.candidate_names : [];
    const count = n(info.candidates) || 0;
    const best = info.name || names[0] || '';
    const id = info.hash ? html`<span class="mono">${info.hash}</span>` : 'that';
    if (count === 1 && best) return html`${best} <span class="faint">· the only known node with ID ${id}</span>`;
    if (!count || !best) return html`<span class="faint">No known node has ID ${id}</span>`;
    const sure = Math.round((n(info.confidence) || 0) * 100);
    const others = names.filter((x) => x !== best).slice(0, 3);
    return html`${best} <span class="faint num">(${sure}% sure)</span>
        <span class="faint">· one of ${count} nodes with ID ${id}${others.length ? html`, with ${others.join(', ')}${count - 1 > others.length ? '…' : ''}` : ''}</span>`;
}

function overheardNote(p) {
    const t = rawOf(p).payload_typename;
    const what = t === 'ANON_REQ'
        ? 'A login or information request that one node sent to another. It carries the caller\'s key, so the caller is certain; the node it is for is named by one byte, so that end is a best match.'
        : `A ${t === 'RESPONSE' ? 'reply' : 'request'} that one node sent to another. Its content is encrypted and each end is named by one byte, so both names are best matches.`;
    return `${what} This station heard it in passing.`;
}

/** Why a text packet has nothing to show. */
function unreadNote(p) {
    if (p.backend === 'meshcore' && p.channel_hash) {
        return p.channel_name
            ? `This message on ${p.channel_name} could not be read.`
            : `This message is encrypted for a channel that has not been identified (channel ID ${p.channel_hash}), so it cannot be read here.`;
    }
    return 'This packet carried no text.';
}

function typeSection(p, mounts) {
    const r = rawOf(p);
    const kind = packetType(p.port_name).kind;

    if (kind === 'text') {
        // The same words the list shows for this packet.
        const text = packetText(p);
        if (!text) return html`<p class="muted">${unreadNote(p)}</p>`;
        mounts.push((root) => {
            const b = root.querySelector('[data-msg]');
            if (b) b.replaceChildren(linkify(text));
        });
        return html`<div class="pd-bubble" data-msg></div>`;
    }

    if (kind === 'position' || (kind === 'nodeinfo' && p.backend === 'meshcore')) {
        const pos = (r.decoded && r.decoded.position) || {};
        const coords = hasCoords(p);
        if (coords) mounts.push((root) => mountMiniMap(root.querySelector('[data-minimap]'), { lat: +p.latitude, lon: +p.longitude, label: p.from_name || p.from_id }));
        const fix = p.position_time ? fmtDateTime(p.position_time) : '';
        return html`
            <dl class="kv">
                ${kind === 'nodeinfo' ? html`${row('Name', p.from_name || 'Unknown')}${row('Public key', html`<span class="mono">${String(p.from_id || '').replace(/^mc:/, '')}</span>`)}` : ''}
                ${coords ? html`${row('Latitude', html`<span class="num">${fmtCoord(p.latitude)}</span>`)}${row('Longitude', html`<span class="num">${fmtCoord(p.longitude)}</span>`)}`
                    : row('Location', html`<span class="faint">No position in this packet</span>`)}
                ${row('Altitude', n(p.altitude) !== null ? html`<span class="num">${p.altitude} m</span>` : '')}
                ${row('Satellites', n(pos.satsInView) !== null ? html`<span class="num">${pos.satsInView}</span>` : '')}
                ${row('Ground speed', n(pos.groundSpeed) ? html`<span class="num">${pos.groundSpeed} m/s</span>` : '')}
                ${row('Precision', n(pos.precisionBits) !== null ? html`<span class="num">${pos.precisionBits} bits</span>` : '')}
                ${row('Fix time', fix)}
                ${kind === 'nodeinfo' && p.payload ? row('Info', String(p.payload)) : ''}
            </dl>
            ${coords ? html`<div data-minimap></div>` : ''}`;
    }

    if (kind === 'nodeinfo') {
        const u = (r.decoded && r.decoded.user) || {};
        return html`<dl class="kv">
            ${row('Long name', u.longName || p.from_name || 'Unknown')}
            ${row('Short name', u.shortName || '')}
            ${row('Hardware', u.hwModel || '')}
            ${row('Role', u.role || '')}
            ${row('Node id', html`<span class="mono">${u.id || p.from_id}</span>`)}
            ${row('Licensed', u.isLicensed ? 'Yes (amateur radio)' : '')}
            ${row('Public key', u.publicKey ? html`<span class="mono">${u.publicKey}</span>` : '')}
        </dl>`;
    }

    if (kind === 'telemetry') {
        const t = (r.decoded && r.decoded.telemetry) || {};
        const env = t.environmentMetrics || {};
        const pwr = t.powerMetrics || {};
        const tiles = [];
        if (n(p.battery_level) !== null) tiles.push(tile('Battery', p.battery_level > 100 ? 'USB' : p.battery_level, p.battery_level > 100 ? '' : '%'));
        if (n(p.voltage) !== null) tiles.push(tile('Voltage', p.voltage.toFixed(2), 'V'));
        if (n(p.channel_util) !== null) tiles.push(tile('Channel util', p.channel_util.toFixed(1), '%'));
        if (n(p.air_util_tx) !== null) tiles.push(tile('Air util TX', p.air_util_tx.toFixed(2), '%'));
        if (n(p.uptime_hours) !== null) tiles.push(tile('Uptime', fmtDuration((p.uptime_hours || 0) * 3600 + (p.uptime_minutes || 0) * 60)));
        if (n(env.temperature) !== null) tiles.push(tile('Temperature', env.temperature.toFixed(1), '°C'));
        if (n(env.relativeHumidity) !== null) tiles.push(tile('Humidity', env.relativeHumidity.toFixed(0), '%'));
        if (n(env.barometricPressure) !== null) tiles.push(tile('Pressure', env.barometricPressure.toFixed(0), 'hPa'));
        if (n(pwr.ch1Voltage) !== null) tiles.push(tile('Ch1', pwr.ch1Voltage.toFixed(2), 'V'));
        if (!tiles.length) return html`<p class="muted">${typeof p.payload === 'string' && p.backend === 'meshcore' && p.payload ? p.payload : 'No decoded metrics in this telemetry packet.'}</p>`;
        return html`<div class="pd-tiles">${tiles}</div>`;
    }

    if (kind === 'trace') {
        if (p.backend === 'meshcore') {
            if (r.out_path || r.in_path) {
                return html`<dl class="kv">
                    ${row('Destination', r.pubkey_pre ? html`<span class="mono">${r.pubkey_pre}</span>` : '')}
                    ${row('Outbound', r.out_path ? html`<span class="mono">${r.out_path}</span> <span class="faint">(${r.out_path_len ?? String(r.out_path).length / 2} hops)</span>` : '')}
                    ${row('Inbound', r.in_path ? html`<span class="mono">${r.in_path}</span> <span class="faint">(${r.in_path_len ?? String(r.in_path).length / 2} hops)</span>` : '')}
                </dl>`;
            }
            return html`<p class="muted">${packetSummary(p)}. The path it took to reach this station is below.</p>`;
        }
        const tr = (r.decoded && r.decoded.traceroute) || {};
        const hop = (v) => {
            const id = '!' + (Number(v) >>> 0).toString(16).padStart(8, '0');
            return nodeRef(id, '');
        };
        const list = (arr) => (Array.isArray(arr) && arr.length ? arr.map((h, i) => html`${i ? html` <span class="route-sep">${icon('chevron-right')}</span> ` : ''}${hop(h)}`) : html`<span class="faint">direct</span>`);
        return html`<dl class="kv">
            ${row('Towards', list(tr.route))}
            ${tr.routeBack ? row('Back', list(tr.routeBack)) : ''}
        </dl>`;
    }

    if (kind === 'routing') {
        const routing = (r.decoded && r.decoded.routing) || {};
        const overheard = p.backend === 'meshcore' && (p.sender || p.target_node);
        return html`${overheard ? html`<p class="muted">${overheardNote(p)}</p>` : ''}<dl class="kv">
            ${row('Kind', packetTypeOf(p).label)}
            ${overheard && p.sender ? row('From', partyDetail(p.sender)) : ''}
            ${overheard && p.target_node ? row('To', partyDetail(p.target_node)) : ''}
            ${routing.errorReason ? row('Result', routing.errorReason === 'NONE' ? 'Delivered' : String(routing.errorReason)) : ''}
            ${r.route_typename ? row('Route type', String(r.route_typename)) : ''}
        </dl>`;
    }

    const payload = typeof p.payload === 'string' ? p.payload : '';
    return payload ? html`<p class="pd-payload mono">${payload}</p>` : html`<p class="muted">No decoded content for this packet type.</p>`;
}

/** What the path section says above the map. */
function pathNote(hops) {
    const n = hops.length;
    const named = hops.filter((h) => h.how !== 'unknown').length;
    const count = named === n ? (n === 1 ? 'The repeater is identified.' : `All ${n} repeaters identified.`)
        : named ? `${named} of ${n} repeaters identified.`
        : n === 1 ? 'The repeater could not be identified.' : `None of the ${n} repeaters could be identified.`;
    if (hops.every((h) => h.how === 'certain')) return count;
    return `${count} A path names each repeater by the start of its key, so a name is shown only where a link seen on other paths confirms it.`;
}

/** Where one copy of a packet came from, in a few words. */
function copyVia(c) {
    if (c.backend !== 'meshcore') return '';
    const hops = packetHops(c);
    if (hops === 0) return 'heard directly';
    if (packetPath(c) && !pathTravelled(c)) return 'on a direct route';
    return hops === null ? '' : `${hops} hop${hops === 1 ? '' : 's'}`;
}

/** Every time the packet was heard, for a packet heard more than once. */
function copiesSection(p, copies, ctx) {
    const devices = (ctx.store && ctx.store.get('devices')) || [];
    const t0 = packetTime(copies[0]);
    const mine = packetKey(p);
    return html`<section class="drawer-section">
        <h3 class="section-title">${icon('layers')} Heard ${copies.length} times</h3>
        <div class="pd-copies">${copies.map((c, i) => {
            const current = packetKey(c) === mine;
            return html`<button type="button" class="pd-copy${current ? ' is-current' : ''}" data-pd-copy="${i}" ${current ? html`aria-current="true"` : ''}>
                <span class="pd-copy-t num">${fmtOffset(packetTime(c) - t0)}</span>
                <span class="pd-copy-radio truncate">${radioName(c.device_id, devices)}</span>
                <span class="truncate">${copyVia(c)}</span>
                ${signalHTML(c)}
            </button>`;
        })}</div>
        <p class="muted">One packet, each time a radio of this station received it. What this panel shows is for the one marked.</p>
    </section>`;
}

/** Fill the path section from the server's reading of the path. Returns a cleanup function. */
function mountPath(host, p, path) {
    let cleanup = null;
    let alive = true;
    api.get('/api/path', { params: { path: path.hex, size: path.size }, stream: 'packet-path' }).then((d) => {
        if (!alive) return;
        const hops = (d && d.hops) || [];
        if (!hops.length) throw new Error('No path');
        setHTML(host, html`<p class="pd-path-note muted">${pathNote(hops)}</p>
            <div data-path-map></div>
            ${routePathHTML(hops)}`);
        const mapHost = host.querySelector('[data-path-map]');
        cleanup = mountPathMap(mapHost, d);
        if (!cleanup) mapHost.remove();
    }).catch((e) => {
        if (!alive || api.isAbort(e)) return;
        // The path as the packet list reads it is better than nothing.
        setHTML(host, Array.isArray(p.route_hops) && p.route_hops.length
            ? routePathHTML(p.route_hops, { legend: true })
            : html`<p class="muted">The path could not be read.</p>`);
    });
    return () => {
        alive = false;
        api.cancel('packet-path');
        if (cleanup) cleanup();
    };
}

function render(body, p, ctx, copies) {
    const mounts = [];
    const many = Array.isArray(copies) && copies.length > 1 ? copies : null;
    const r = rawOf(p);
    const sig = packetSignal(p);
    const hops = packetHops(p);
    const type = packetTypeOf(p);
    const hasRoute = Array.isArray(p.route_hops) && p.route_hops.length > 0;
    const path = packetPath(p);
    if (path) mounts.push((root) => mountPath(root.querySelector('[data-path]'), p, path));
    const ends = packetParties(p);
    // For an overheard packet the node worth opening or filtering by is its real sender,
    // when the packet names one exactly.
    const exact = ends && (ends.from.kind === 'node' || ends.from.kind === 'key') && ends.from.id ? ends.from : null;
    const senderId = ends ? (exact ? exact.id : '') : p.from_id;
    const senderName = ends ? (exact && exact.name) || '' : p.from_name;
    const senderIsNode = isNodeId(senderId);
    // By the name the station gives its radio, which is not always the name the radio has on the mesh.
    const heardBy = ends && p.device_id ? radioName(p.device_id, (ctx.store && ctx.store.get('devices')) || []) : '';

    setHTML(body, html`
        <section class="drawer-section">
            <div class="pd-flow">
                <div class="pd-end"><span class="section-title">From</span>${ends ? html`<span class="pd-name">${partyRef(ends.from)}</span>` : fromRef(p, { cls: 'pd-name' })}
                    <span class="mono faint truncate">${ends ? endId(ends.from) : senderIsNode ? p.from_id : ''}</span></div>
                <span class="pd-arrow" aria-hidden="true">${icon('arrow-right')}</span>
                <div class="pd-end"><span class="section-title">To</span><span class="pd-name">${ends ? partyRef(ends.to) : destRef(p)}</span>
                    <span class="mono faint truncate">${ends ? endId(ends.to) : p.to_id}</span></div>
            </div>
            <dl class="kv">
                ${row('Received', html`${fmtDateTime(p.timestamp)} <span class="faint">(${agoLong(p.timestamp)})</span>`)}
                ${heardBy ? row('Heard by', heardBy) : ''}
                ${row('Network', html`${backendBadge(p.backend)} <span class="mono faint">${readableDeviceId(p.device_id)}</span>`)}
                ${row('Port', html`<span class="mono">${p.port_name}</span>`)}
                ${row('Signal', sig.level ? signalHTML(p, { numbers: false }) : '')}
                ${row('RSSI', sig.rssi !== null ? html`<span class="num">${sig.rssi} dBm</span>` : '')}
                ${row('SNR', sig.snr !== null ? html`<span class="num">${sig.snr} dB</span>` : '')}
                ${row('Hops', hops !== null ? html`<span class="num">${hops}</span>${n(r.hopStart) !== null ? html` <span class="faint">of ${r.hopStart} allowed</span>` : ''}` : '')}
                ${p.scoped ? row('Region', p.region ? html`<span class="mono">${p.region}</span> <span class="faint">only repeaters with this region pass it on</span>`
                    : html`<span class="faint">Sent to one region; this station does not know its name</span>`) : ''}
            </dl>
        </section>

        <section class="drawer-section">
            <h3 class="section-title">${icon(type.icon)} ${type.label}</h3>
            ${typeSection(p, mounts)}
        </section>

        ${many ? copiesSection(p, many, ctx) : ''}

        ${path ? html`<section class="drawer-section">
            <h3 class="section-title">${icon('route')} Path to this station · ${path.hops} hop${path.hops === 1 ? '' : 's'}</h3>
            <div class="pd-path" data-path><div class="nd-loading" aria-busy="true"><span class="skeleton" style="width:70%"></span>
                <span class="skeleton" style="width:100%;height:120px"></span></div></div>
        </section>` : hasRoute ? html`<section class="drawer-section">
            <h3 class="section-title">${icon('route')} Path to this station · ${p.route_hops.length} hops</h3>
            ${routePathHTML(p.route_hops, { legend: true })}
        </section>` : p.backend === 'meshcore' && hops !== null ? html`<section class="drawer-section">
            <h3 class="section-title">${icon('route')} Path to this station</h3>
            <p class="muted">${hops === 0 ? 'Heard directly: no repeater passed this on.'
                : `Passed on ${hops} time${hops === 1 ? '' : 's'} on the way here. The radio did not report which repeaters those were.`}</p>
        </section>` : ''}

        <section class="drawer-section">
            <div class="pd-actions">
                ${senderIsNode ? html`<button class="btn btn-sm" type="button" data-pd="filter">${icon('filter')} Packets from this node</button>
                    <button class="btn btn-sm" type="button" data-pd="node">${icon('radio-tower')} Open node</button>` : ''}
                ${hasCoords(p) ? html`<a class="btn btn-sm" href="https://www.openstreetmap.org/?mlat=${encodeURIComponent(p.latitude)}&mlon=${encodeURIComponent(p.longitude)}#map=14/${encodeURIComponent(p.latitude)}/${encodeURIComponent(p.longitude)}"
                    target="_blank" rel="noopener noreferrer">${icon('external-link')} OpenStreetMap</a>` : ''}
            </div>
        </section>

        <details class="disclosure drawer-section" data-raw>
            <summary><span class="icon-wrap">${icon('chevron-right', 'chev')}</span><h3 class="section-title grow">Raw packet</h3>
                <button class="btn btn-sm" type="button" data-pd="copy">${icon('copy')} Copy JSON</button></summary>
            <pre class="code" tabindex="0" data-json></pre>
        </details>`);

    const cleanups = mounts.map((m) => m(body)).filter((c) => typeof c === 'function');

    // Raw JSON is rendered only when opened (packets can be large).
    const details = body.querySelector('[data-raw]');
    details.addEventListener('toggle', () => {
        const pre = details.querySelector('[data-json]');
        if (details.open && !pre.firstChild) setHTML(pre, jsonHTML(p));
    });
    const off = on(body, 'click', '[data-pd]', async (e, btn) => {
        const act = btn.getAttribute('data-pd');
        if (act === 'copy') {
            e.preventDefault();
            const ok = await copyText(JSON.stringify(p, null, 2));
            ok ? toast.ok('Packet JSON copied.') : toast.error('Copy failed.');
        } else if (act === 'filter') {
            ctx.closeDrawer();
            router.go('live', { node: senderId });
        } else if (act === 'node') {
            ctx.openNode(senderId, senderName);
        }
    });
    // Another time the same packet was heard: the panel changes to that one.
    const offCopy = on(body, 'click', '[data-pd-copy]', (e, btn) => {
        const other = many && many[Number(btn.getAttribute('data-pd-copy'))];
        if (other && packetKey(other) !== packetKey(p)) openPacket(other, ctx, { copies: many });
    });
    return () => {
        off();
        offCopy();
        cleanups.forEach((c) => c());
    };
}

/** Open the packet detail drawer. ctx: { openNode, closeDrawer }. `copies` are every time
 *  the packet was heard, when that is more than once: the panel lists them. */
export function openPacket(p, ctx, { push = false, copies = null } = {}) {
    const type = packetTypeOf(p);
    const d = parseTs(p.timestamp);
    openDrawer({
        key: `pkt:${packetKey(p)}`,
        title: `${type.label} packet`,
        subtitle: d ? fmtDateTime(d) : '',
        render: (body) => render(body, p, ctx, copies),
    }, { push });
}
