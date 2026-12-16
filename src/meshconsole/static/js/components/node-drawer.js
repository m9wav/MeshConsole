/* Node drawer: opened from anywhere a node name appears ([data-node-id]).
 * Uses /api/node/<id> (+ /telemetry) when the server has them and otherwise
 * derives the same picture from /nodes and /packets?node_filter=.
 *
 * A MeshCore channel message names its sender in its text only, so a sender that
 * has not been heard announcing itself is known by name alone ([data-sender]).
 * It gets the same drawer, with what was heard under the name. */
import { html, icon, setHTML, node, copyText, on } from '../lib/dom.js';
import { api } from '../lib/api.js';
import { openDrawer, closeDrawer, toast, errorState } from '../lib/ui.js';
import { nodes, nodeState, nodePresence, isNodeId, heardAs } from '../lib/nodes.js';
import { parseTs, fmtDateTime, fmtSmart, agoLong, fmtDuration } from '../lib/time.js';
import { packetType, packetTypeOf, packetSummary, packetSignal, hasCoords, backendBadge, nodeRef, rawOf, isSenderName } from '../lib/packets.js';
import { mountMiniMap } from './minimap.js';
import { sparkCard } from './sparkline.js';
import { router } from '../lib/router.js';
import { auth } from '../lib/auth.js';

const num = (v) => (typeof v === 'number' && Number.isFinite(v) ? v : null);
const STATE_LABEL = { online: 'Online', stale: 'Quiet', offline: 'Offline' };
const STATE_BADGE = { online: 'badge-ok', stale: 'badge-warn', offline: '' };

async function fetchNode(id) {
    const enc = encodeURIComponent(id);
    try {
        const d = await api.get(`/api/node/${enc}`, { stream: 'node-detail' });
        return { ...d, source: 'api' };
    } catch (e) {
        if (api.isAbort(e)) throw e;
        if (e.status !== 404 && e.status !== 405) throw e;
    }
    // Fallback for servers without the node API.
    const [, pk] = await Promise.all([
        nodes.load().catch(() => []),
        api.get('/packets', { params: { node_filter: id, limit: 60 }, stream: 'node-detail' }),
    ]);
    const dir = nodes.get(id);
    const packets = ((pk && pk.packets) || []);
    const from = packets.filter((p) => p.from_id === id);
    if (!dir && !packets.length) {
        // A name is still a name with nothing stored under it: say so, and offer the nodes it may be.
        if (!isNodeId(id)) return { id, name: id, backend: 'meshcore', name_only: true, recent_packets: [], port_counts: {}, neighbors: [] };
        throw new api.ApiError('Nothing has been heard from this node yet.', 404, null);
    }
    const pos = from.find(hasCoords);
    const tel = from.find((p) => packetType(p.port_name).kind === 'telemetry');
    const info = from.find((p) => packetType(p.port_name).kind === 'nodeinfo');
    const user = (info && rawOf(info).decoded && rawOf(info).decoded.user) || {};
    const sig = from.length ? packetSignal(from[0]) : { rssi: null, snr: null };
    const dayAgo = Date.now() - 86400000;
    const ports = {};
    from.forEach((p) => { ports[p.port_name] = (ports[p.port_name] || 0) + 1; });
    return {
        source: 'derived',
        id,
        name: (dir && dir.name) || (from[0] && from[0].from_name) || id,
        short_name: (dir && dir.shortName) || user.shortName || '',
        backend: (dir && dir.backend) || (from[0] && from[0].backend) || (id.startsWith('mc:') ? 'meshcore' : 'meshtastic'),
        hw_model: (dir && dir.hwModel) || user.hwModel || '',
        role: user.role || '',
        first_seen: null,
        last_seen: (dir && dir.lastSeen) || (from[0] && from[0].timestamp) || null,
        last_relayed: null,            // the directory's lastSeen already folds relaying in
        position: pos ? { lat: +pos.latitude, lon: +pos.longitude, alt: num(pos.altitude), ts: pos.timestamp } : null,
        telemetry: tel ? {
            battery: num(tel.battery_level), voltage: num(tel.voltage), channel_util: num(tel.channel_util),
            air_util_tx: num(tel.air_util_tx), snr: sig.snr, rssi: sig.rssi, ts: tel.timestamp,
            uptime: num(tel.uptime_hours) !== null ? tel.uptime_hours * 3600 + (tel.uptime_minutes || 0) * 60 : null,
        } : (sig.snr !== null || sig.rssi !== null ? { snr: sig.snr, rssi: sig.rssi, ts: from[0].timestamp } : null),
        name_only: !isNodeId(id),
        packets_24h: null,
        packets_sample: from.filter((p) => { const d = parseTs(p.timestamp); return d && d.getTime() >= dayAgo; }).length,
        port_counts: ports,
        neighbors: [],
        recent_packets: packets.slice(0, 25),
        _derivedPoints: from.map((p) => {
            const s = packetSignal(p);
            const t = packetType(p.port_name).kind === 'telemetry';
            return {
                ts: p.timestamp, snr: s.snr, rssi: s.rssi,
                battery: t ? num(p.battery_level) : null, voltage: t ? num(p.voltage) : null,
                channel_util: t ? num(p.channel_util) : null, air_util_tx: t ? num(p.air_util_tx) : null,
            };
        }).reverse(),
    };
}

async function fetchTelemetry(id, detail) {
    if (detail.source === 'derived') return detail._derivedPoints || [];
    try {
        const d = await api.get(`/api/node/${encodeURIComponent(id)}/telemetry`, { params: { hours: 24 }, stream: 'node-telemetry' });
        return (d && d.points) || [];
    } catch (e) {
        return [];
    }
}

function series(points, key) {
    return points.map((p) => ({ t: parseTs(p.ts), v: num(p[key]) })).filter((p) => p.t && p.v !== null);
}

function tile(label, value, unit = '', sub = '') {
    return html`<div class="tile"><span class="tile-label">${label}</span>
        <span class="tile-value">${value}${unit ? html`<small>${unit}</small>` : ''}</span>${sub ? html`<span class="tile-sub">${sub}</span>` : ''}</div>`;
}

/** The channel a message was sent on, as its sender's list shows it. */
function heardOn(p) {
    const to = String(p.to_id ?? '');
    const name = p.channel_name || (to.startsWith('channel:') ? to.slice(8) : '');
    return name ? `#${name.replace(/^#/, '')}` : '';
}

function renderDetail(body, d, ctx, drawer) {
    const t = d.telemetry || {};
    const authed = store_auth().authenticated || !store_auth().required;
    // Known by the name on its channel messages only: no key, so nothing to message or trace.
    const byName = !!d.name_only || !isNodeId(d.id);
    const sameName = byName ? nodes.named(d.id) : [];
    const alike = byName ? nodes.similar(d.id) : [];
    drawer.setTitle(d.name || d.id, byName ? 'Known by name only' : d.short_name ? `${d.short_name} · ${d.id}` : d.id);

    const namesakes = byName ? 0 : nodes.named(d.name).length;
    const heard = heardAs(d, namesakes);
    // A repeater heard from days ago may still be relaying others' traffic right
    // now; when that is the fresher sighting we say "probably online" rather than
    // let a working node read as offline (the nodes list counts the same thing).
    const presence = nodePresence(heard.lastHeard, d.last_relayed);
    const state = presence.level;
    const probable = presence.probable;
    const statusLabel = probable ? 'Probably online' : STATE_LABEL[state];
    // Classes for the plain (not-probable) badge; the probable one styles itself.
    const statusBadge = STATE_BADGE[state];
    const statusDot = state === 'online' ? 'dot-ok' : state === 'stale' ? 'dot-warn' : '';

    const tiles = [];
    tiles.push(tile('Last heard', heard.lastHeard ? agoLong(heard.lastHeard) : '—', '', heard.lastHeard ? fmtDateTime(heard.lastHeard, false) : ''));
    if (heard.packets24h !== null) tiles.push(tile(byName ? 'Messages 24 h' : 'Packets 24 h', heard.packets24h.toLocaleString()));
    if (num(t.battery) !== null) tiles.push(tile('Battery', t.battery > 100 ? 'USB' : t.battery, t.battery > 100 ? '' : '%', num(t.voltage) !== null ? `${t.voltage.toFixed(2)} V` : ''));
    else if (num(t.voltage) !== null) tiles.push(tile('Voltage', t.voltage.toFixed(2), 'V'));
    if (num(t.snr) !== null) tiles.push(tile('SNR', t.snr, 'dB', num(t.rssi) !== null ? `${t.rssi} dBm` : ''));
    if (num(t.channel_util) !== null) tiles.push(tile('Channel util', t.channel_util.toFixed(1), '%'));
    if (num(t.uptime) !== null) tiles.push(tile('Uptime', fmtDuration(t.uptime)));

    const ports = Object.entries(d.port_counts || {}).sort((a, b) => b[1] - a[1]).slice(0, 8);
    const recent = Array.isArray(d.recent_packets) ? d.recent_packets.slice(0, 25) : [];
    const neighbors = Array.isArray(d.neighbors) ? d.neighbors.slice(0, 12) : [];
    // What was said on channels under this node's name: found by the name, which is all a channel message gives.
    const said = !byName && Array.isArray(d.channel_messages) ? d.channel_messages.slice(0, 20) : [];

    setHTML(body, html`
        <section class="drawer-section">
            <div class="nd-id">
                ${probable
                    ? html`<span class="badge badge-maybe" data-tip="Not heard from directly lately, but it's been relaying other stations' traffic — so it's very likely still up."><span class="dot dot-maybe"></span>${icon('waypoints')} ${statusLabel}</span>`
                    : html`<span class="badge ${statusBadge}"><span class="dot ${statusDot}"></span>${statusLabel}</span>`}
                ${backendBadge(d.backend)}
                ${d.hw_model ? html`<span class="badge badge-type">${d.hw_model}</span>` : ''}
                ${d.role ? html`<span class="badge">${d.role}</span>` : ''}
                ${byName ? '' : html`<button class="btn btn-ghost btn-sm nd-copy" type="button" data-nd="copy" data-tip="Copy node id">${icon('copy')}<span class="mono truncate">${d.id}</span></button>`}
            </div>
            ${byName ? html`<p class="muted nd-note">${sameName.length > 1
                ? `${sameName.length} known nodes go by this name, and a channel message does not say which of them sent it.`
                : sameName.length === 1
                    ? 'A channel message gives a name and no key. One known node goes by this name.'
                    : 'Known only by the name on its channel messages. It has not been heard announcing itself, so there is no key, position or hardware to show.'}</p>`
            : html`<div class="nd-actions">
                <button class="btn btn-sm" type="button" data-nd="filter">${icon('filter')} Show in Live</button>
                <button class="btn btn-sm" type="button" data-nd="dm">${icon(authed ? 'send' : 'lock')} Message</button>
                <button class="btn btn-sm" type="button" data-nd="trace">${icon(authed ? 'route' : 'lock')} Traceroute</button>
            </div>`}
        </section>

        ${sameName.length || alike.length ? html`<section class="drawer-section">
            <h3 class="section-title">${icon('radio-tower')} ${sameName.length ? 'Nodes with this name' : 'Nodes with a similar name'}</h3>
            <ul class="nd-neigh">${(sameName.length ? sameName : alike).map((x) => html`<li>${nodeRef(x.id, x.name)}<span class="faint num">${x.lastSeen ? agoLong(x.lastSeen) : ''}</span></li>`)}</ul>
        </section>` : ''}

        <section class="drawer-section"><div class="pd-tiles">${tiles}</div>
            ${d.first_seen ? html`<p class="faint nd-first">First heard ${fmtDateTime(d.first_seen, false)}</p>` : ''}
            ${heard.bySaid ? html`<p class="faint nd-first">Last heard by a channel message under this name.${d.last_seen ? ` Its own key was last heard ${fmtDateTime(d.last_seen, false)}.` : ''}</p>` : ''}
            ${probable ? html`<p class="faint nd-first nd-relay">${icon('waypoints')} Seen relaying other stations' traffic ${agoLong(d.last_relayed)} — so it is very likely still up.${heard.lastHeard ? ` It last announced itself ${agoLong(heard.lastHeard)}.` : ' It has not been heard announcing itself directly.'}</p>` : ''}</section>

        ${d.position ? html`<section class="drawer-section">
            <h3 class="section-title">${icon('map-pin')} Position
                <span class="faint nd-pos num">${(+d.position.lat).toFixed(5)}, ${(+d.position.lon).toFixed(5)}${num(d.position.alt) !== null ? ` · ${d.position.alt} m` : ''}${d.position.ts ? ` · ${agoLong(d.position.ts)}` : ''}</span></h3>
            <div data-minimap></div></section>` : ''}

        <section class="drawer-section" data-telemetry hidden>
            <h3 class="section-title">${icon('activity')} Last 24 hours</h3>
            <div class="nd-sparks" data-sparks></div>
        </section>

        ${neighbors.length ? html`<section class="drawer-section">
            <h3 class="section-title">${icon('waypoints')} Neighbours</h3>
            <ul class="nd-neigh">${neighbors.map((nb) => html`<li>${nodeRef(nb.id, nb.name)}<span class="faint num">${nb.count ?? ''}${nb.count ? '×' : ''}</span></li>`)}</ul>
        </section>` : ''}

        ${ports.length && !byName ? html`<section class="drawer-section">
            <h3 class="section-title">${icon('layers')} Traffic by type${d.source === 'derived' ? ' (recent sample)' : ''}</h3>
            <div class="nd-ports">${ports.map(([port, count]) => html`<span class="chip">${packetType(port).label}<b class="num">${count}</b></span>`)}</div>
        </section>` : ''}

        ${said.length ? html`<section class="drawer-section">
            <h3 class="section-title">${icon('messages-square')} Channel messages under this name</h3>
            ${namesakes > 1 ? html`<p class="muted nd-note">${namesakes} known nodes go by this name, and a channel message does not say which of them sent it.</p>` : ''}
            <ul class="nd-recent">${said.map((p, i) => html`<li><button type="button" class="nd-pkt" data-nd-said="${i}">
                <span class="num faint">${fmtSmart(p.timestamp)}</span>
                <span class="nd-dir" data-tip="Sent under this name">${icon('arrow-up')}</span>
                <span class="badge badge-type">${heardOn(p) || 'Channel'}</span>
                <span class="truncate">${packetSummary(p, { names: true })}</span></button></li>`)}</ul>
        </section>` : ''}

        <section class="drawer-section">
            <h3 class="section-title">${icon('list')} ${byName ? 'Recent messages' : 'Recent packets'}</h3>
            ${recent.length ? html`<ul class="nd-recent">${recent.map((p, i) => {
                const ty = packetTypeOf(p);
                // A message read off the air is stored under the radio that heard it.
                const out = byName || p.from_id === d.id;
                return html`<li><button type="button" class="nd-pkt" data-nd-pkt="${i}">
                    <span class="num faint">${fmtSmart(p.timestamp)}</span>
                    <span class="nd-dir ${out ? '' : 'in'}" data-tip="${out ? (byName ? 'Sent under this name' : 'Sent by this node') : 'Addressed to this node'}">${icon(out ? 'arrow-up' : 'arrow-down')}</span>
                    <span class="badge badge-type">${(byName && heardOn(p)) || ty.label}</span>
                    <span class="truncate">${packetSummary(p, { names: true })}</span></button></li>`;
            })}</ul>` : html`<p class="muted">${byName ? 'Nothing heard under this name in the last two days.' : 'No packets stored for this node.'}</p>`}
        </section>`);

    const cleanups = [];
    if (d.position) {
        cleanups.push(mountMiniMap(body.querySelector('[data-minimap]'), { lat: +d.position.lat, lon: +d.position.lon, label: d.name || d.id }));
    }

    let alive = true;
    fetchTelemetry(d.id, d).then((points) => {
        if (!alive) return;
        const defs = [
            ['battery', 'Battery', '%', 0], ['voltage', 'Voltage', ' V', 2], ['channel_util', 'Channel util', '%', 1],
            ['air_util_tx', 'Air util TX', '%', 2], ['snr', 'SNR', ' dB', 1], ['rssi', 'RSSI', ' dBm', 0],
            ['temperature', 'Temperature', ' °C', 1], ['humidity', 'Humidity', '%', 0], ['pressure', 'Pressure', ' hPa', 0],
        ];
        const cards = defs.map(([key, label, unit, digits]) => ({ label, unit, digits, points: series(points, key) }))
            .filter((c) => c.points.length >= 2);
        if (!cards.length) return;
        const sec = body.querySelector('[data-telemetry]');
        const host = body.querySelector('[data-sparks]');
        if (!sec || !host) return;
        cards.forEach((c) => host.append(sparkCard(c)));
        sec.hidden = false;
    });

    const off = on(body, 'click', '[data-nd], [data-nd-pkt], [data-nd-said]', async (e, btn) => {
        if (btn.hasAttribute('data-nd-said')) {
            const p = said[+btn.getAttribute('data-nd-said')];
            if (p) ctx.openPacket(p, { push: true });
            return;
        }
        if (btn.hasAttribute('data-nd-pkt')) {
            const p = recent[+btn.getAttribute('data-nd-pkt')];
            if (p) ctx.openPacket(p, { push: true });
            return;
        }
        const act = btn.getAttribute('data-nd');
        if (act === 'copy') {
            (await copyText(d.id)) ? toast.ok('Node id copied.') : toast.error('Copy failed.');
        } else if (act === 'filter') {
            closeDrawer();
            router.go('live', { node: d.id });
        } else if (act === 'dm') {
            if (await auth.requireAuth('Sign in to send direct messages.')) {
                closeDrawer();
                router.go('chat', { dm: d.id });
            }
        } else if (act === 'trace') {
            if (await auth.requireAuth('Sign in to run a traceroute.')) {
                closeDrawer();
                router.go('tools', { tool: 'traceroute', dest: d.id });
            }
        }
    });

    return () => {
        alive = false;
        off();
        cleanups.forEach((c) => c());
    };
}

let store_auth = () => ({ required: false, authenticated: true });

/** Wire the store accessor (avoids an import cycle with app.js). */
export function initNodeDrawer({ getAuth }) {
    store_auth = getAuth;
}

/** Open the node drawer. ctx: { openPacket } */
/** How long a click on a sender waits for the list of nodes before opening by name. */
const NODES_WAIT_MS = 1200;

export function openNode(id, name, ctx, { push = true, asked = false } = {}) {
    if (!id) return;
    const byName = !isNodeId(id);
    if (byName && !isSenderName(id)) {
        toast.info('This message does not say who sent it.');
        return;
    }
    if (byName && !asked) {
        // A channel message gives a name and no key.  Where one known node alone goes by the
        // name, that node's panel is the sender's.  Asked now and not when the link was drawn:
        // a page just opened draws its messages before the list of nodes has arrived.
        const open = () => {
            const sole = nodes.idForName(id);
            openNode(sole || id, sole ? id : name, ctx, { push, asked: true });
        };
        if (nodes.loaded) open();
        else Promise.race([nodes.load(), new Promise((done) => { setTimeout(done, NODES_WAIT_MS); })]).then(open, open);
        return;
    }
    openDrawer({
        key: `node:${id}`,
        title: nodes.name(id, name) || id,
        subtitle: byName ? 'Known by name only' : id,
        render(body, drawer) {
            let cleanup = null;
            let alive = true;
            const load = () => {
                setHTML(body, html`<div class="nd-loading" aria-busy="true">
                    <span class="skeleton" style="width:60%"></span><span class="skeleton" style="width:40%"></span>
                    <span class="skeleton" style="width:100%;height:64px"></span><span class="skeleton" style="width:100%;height:160px"></span></div>`);
                fetchNode(id).then((d) => {
                    if (!alive) return;
                    cleanup = renderDetail(body, d, ctx, drawer);
                }).catch((e) => {
                    if (!alive || api.isAbort(e)) return;
                    setHTML(body, errorState({
                        title: e.status === 404 ? 'No data for this node' : 'Could not load this node',
                        text: e.message, retry: e.status !== 404,
                    }));
                    const retry = body.querySelector('[data-retry]');
                    if (retry) retry.addEventListener('click', load);
                });
            };
            load();
            return () => {
                alive = false;
                api.cancel('node-detail');
                api.cancel('node-telemetry');
                if (cleanup) cleanup();
            };
        },
    }, { push });
}
