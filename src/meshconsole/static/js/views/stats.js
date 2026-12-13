/* Stats view: network health dashboard.
 *
 *   /stats[?backend=]   totals, per-type counts, 24 hourly buckets, last-hour health
 *   /stats/devices      per-radio telemetry
 *   /api/quiet          nodes gone quiet (hidden when the endpoint is absent; see stats/quiet.js)
 *   /api/health         server + database panel (hidden when the endpoint is absent)
 *
 * All charts are drawn with D3 from ctx.tokens() and redrawn on theme change and
 * resize. Values are always readable without hovering. */
import { drawActivity } from './stats/activity.js';
import { drawSpark, typeRows, splitBar } from './stats/charts.js';
import { renderQuiet } from './stats/quiet.js';

const NETS = [
    { id: '', label: 'All' },
    { id: 'meshtastic', label: 'Meshtastic' },
    { id: 'meshcore', label: 'MeshCore' },
];
const MIN_RELOAD_MS = 15000; // the server caches /stats for 15 s

let ctx;
let el;
let cleanups = [];
let net = '';
let data = null;          // { stats, split:{meshtastic,meshcore}, devices, health }
let loadedAt = 0;
let loading = false;
let healthSupported = true;
let quietSupported = true;
let quiet = null;         // the /api/quiet answer for the network shown, or null
let quietAll = false;     // every quiet node listed, not only the ones heard most
let d3 = null;
let resizeObs = null;
let activityCleanup = null;
const els = {};

const fmtInt = (n) => (Number.isFinite(+n) ? Math.round(+n).toLocaleString() : '—');
const num = (v) => (typeof v === 'number' && Number.isFinite(v) ? v : null);

function fmtBytes(b) {
    if (!Number.isFinite(b) || b < 0) return '—';
    const u = ['B', 'KB', 'MB', 'GB', 'TB'];
    let i = 0;
    let v = b;
    while (v >= 1024 && i < u.length - 1) { v /= 1024; i++; }
    return `${v >= 100 || i === 0 ? v.toFixed(0) : v.toFixed(1)} ${u[i]}`;
}

/** Turn the server's 24 "HH:00" labels into Dates (last bucket = the server's current hour). */
function hourDates(hours) {
    const n = hours.length;
    const naiveNow = ctx.time.toServerNaive(new Date()); // server-local "YYYY-MM-DDTHH:MM:SS"
    let last = ctx.time.parseTs(`${naiveNow.slice(0, 13)}:00:00`) || new Date();
    // A cached response can be one bucket behind the clock: trust the label.
    const lastLabel = String(hours[n - 1] || '').slice(0, 2);
    if (lastLabel && lastLabel !== naiveNow.slice(11, 13)) last = new Date(last.getTime() - 3600000);
    return hours.map((_, i) => new Date(last.getTime() - (n - 1 - i) * 3600000));
}

function series(stats) {
    const h = (stats && stats.hourlyData) || {};
    const hours = Array.isArray(h.hours) ? h.hours : [];
    const dates = hourDates(hours);
    return hours.map((_, i) => ({
        t: dates[i],
        packets: +((h.packets || [])[i]) || 0,
        messages: +((h.messages || [])[i]) || 0,
        partial: i === hours.length - 1,
    }));
}

/* ── Rendering ─────────────────────────────────────────────────────────── */
function kpiTile({ label, value, unit = '', sub = '', spark = '' }) {
    const { html } = ctx;
    return html`<div class="tile sx-kpi">
        <span class="tile-label">${label}</span>
        <span class="tile-value">${value}${unit ? html`<small>${unit}</small>` : ''}</span>
        <span class="tile-sub">${sub}</span>
        ${spark ? html`<svg class="sx-spark" data-spark="${spark}" viewBox="0 0 120 28" preserveAspectRatio="none" aria-hidden="true"></svg>` : ''}
    </div>`;
}

/** How many nodes the node list shows, in all or on one network: null until the list has arrived.
 *  The same nodes as the Nodes page, so the two agree: those heard within the period it lists them for. */
function listedNodes(backend = '') {
    if (!ctx.nodes.loaded) return null;
    const list = ctx.nodes.listed;
    return backend ? list.reduce((n, x) => n + (x.backend === backend ? 1 : 0), 0) : list.length;
}

const listedKey = () => `${listedNodes()}:${listedNodes('meshtastic')}:${ctx.nodes.hideAfterDays}`;
let drawnKey = '';

function renderKpis() {
    const { html, setHTML } = ctx;
    const s = data.stats;
    const known = listedNodes(net);
    const period = ctx.nodes.hideAfterDays;
    drawnKey = listedKey();
    const h = s.networkHealth || {};
    const pts = series(s);
    const complete = pts.filter((p) => !p.partial);
    const avg = complete.length ? complete.reduce((a, p) => a + p.packets, 0) / complete.length : 0;
    const day = pts.reduce((a, p) => a + p.packets, 0);
    const msgs24 = pts.reduce((a, p) => a + p.messages, 0);
    const busiest = h.busiest_node
        ? ctx.packets.nodeRef(h.busiest_node, h.busiest_node_name)
        : html`<span class="faint">—</span>`;
    setHTML(els.kpis, html`
        ${kpiTile({ label: 'Active nodes', value: fmtInt(h.nodes_last_hour), sub: known === null ? 'heard in the last hour'
            : html`heard in the last hour · ${fmtInt(known)} ${period ? `in the last ${period} day${period === 1 ? '' : 's'}` : 'known'}` })}
        ${kpiTile({ label: 'Packet rate', value: num(h.packet_rate) === null ? '—' : h.packet_rate.toFixed(1), unit: '/min',
            sub: html`${fmtInt(h.packets_last_hour)} last hour · 24 h avg ${fmtInt(avg)}/h`, spark: 'packets' })}
        ${kpiTile({ label: 'Packets logged', value: fmtInt(s.totalPackets), sub: html`${fmtInt(day)} in the last 24 h` })}
        ${kpiTile({ label: 'Messages today', value: fmtInt(s.messagesToday), sub: html`${fmtInt(msgs24)} in the last 24 h`, spark: 'messages' })}
        <div class="tile sx-kpi">
            <span class="tile-label">Busiest node · last hour</span>
            <span class="tile-value sx-busiest">${busiest}</span>
            <span class="tile-sub">${h.busiest_node ? html`${fmtInt(h.busiest_count)} packets` : 'No traffic in the last hour'}</span>
        </div>`);
}

function splitRows() {
    const mt = data.split.meshtastic;
    const mc = data.split.meshcore;
    if (!mt || !mc) return null;
    return [
        { id: 'meshtastic', label: 'Meshtastic', cls: 'mt', packets: +mt.totalPackets || 0, nodes: listedNodes('meshtastic'),
            rate: num((mt.networkHealth || {}).packet_rate) },
        { id: 'meshcore', label: 'MeshCore', cls: 'mc', packets: +mc.totalPackets || 0, nodes: listedNodes('meshcore'),
            rate: num((mc.networkHealth || {}).packet_rate) },
    ];
}

function renderSplit() {
    const { html, setHTML } = ctx;
    const rows = splitRows();
    if (!rows) {
        setHTML(els.split, html`<p class="faint sx-note">Per-network totals are unavailable right now.</p>`);
        return;
    }
    const total = rows[0].packets + rows[1].packets;
    const period = ctx.nodes.hideAfterDays;
    const meta = (r) => [
        r.nodes === null ? '' : `${fmtInt(r.nodes)} node${r.nodes === 1 ? '' : 's'}${period ? ` in ${period} day${period === 1 ? '' : 's'}` : ''}`,
        r.rate === null ? '' : `${r.rate.toFixed(1)} pkt/min now`,
    ].filter(Boolean).join(' · ');
    setHTML(els.split, html`
        <div class="sx-splitbar" data-splitbar role="img"
            aria-label="Packets by network: Meshtastic ${fmtInt(rows[0].packets)}, MeshCore ${fmtInt(rows[1].packets)}"></div>
        <div class="sx-split-rows">
            ${rows.map((r) => html`<div class="sx-split-row">
                <span class="sx-swatch sx-swatch-${r.cls}" aria-hidden="true"></span>
                <span class="sx-split-name">${r.label}</span>
                <span class="sx-split-pct num">${total ? ((r.packets / total) * 100).toFixed(1) : '0.0'}%</span>
                <span class="sx-split-val num">${fmtInt(r.packets)}<small> packets</small></span>
                <span class="sx-split-meta num">${meta(r)}</span>
            </div>`)}
        </div>`);
}

function metric(label, value, unit = '') {
    const { html } = ctx;
    const empty = value === null || value === undefined || value === '';
    return html`<div class="sx-metric"><dt>${label}</dt><dd class="num">${empty ? html`<span class="faint">—</span>` : html`${value}${unit ? html`<small>${unit}</small>` : ''}`}</dd></div>`;
}

function deviceCard(dev) {
    const { html, icon } = ctx;
    const mc = dev.type === 'meshcore';
    const s = dev.stats || {};
    let metrics;
    if (mc) {
        const radio = s.radio || {};
        const pk = s.packets || {};
        const core = s.core || {};
        const mv = num(core.battery_mv);
        metrics = html`
            ${metric('RSSI', num(radio.last_rssi), ' dBm')}
            ${metric('SNR', num(radio.last_snr), ' dB')}
            ${metric('Noise floor', num(radio.noise_floor), ' dBm')}
            ${metric('Voltage', mv ? (mv / 1000).toFixed(2) : null, ' V')}
            ${metric('Uptime', num(core.uptime_secs) ? ctx.time.fmtDuration(core.uptime_secs) : null)}
            ${metric('Received', num(pk.recv) === null ? null : fmtInt(pk.recv))}
            ${metric('Sent', num(pk.sent) === null ? null : fmtInt(pk.sent))}
            ${metric('Logged 24 h', fmtInt(dev.packet_count_24h || 0))}`;
    } else {
        const volts = num(s.voltage);
        const usb = (num(s.battery_level) !== null && s.battery_level > 100) || (!!dev.connected && !(volts > 0));
        const batt = num(s.battery_level) !== null && s.battery_level <= 100 ? Math.round(s.battery_level) : null;
        metrics = html`
            ${metric('Channel util', num(s.channel_util) === null ? null : s.channel_util.toFixed(1), ' %')}
            ${metric('Air util TX', num(s.air_util_tx) === null ? null : s.air_util_tx.toFixed(1), ' %')}
            ${usb ? metric('Power', 'USB') : metric('Voltage', volts > 0 ? volts.toFixed(2) : null, ' V')}
            ${metric('Battery', usb ? null : batt, ' %')}
            ${metric('Uptime', num(s.uptime_seconds) ? ctx.time.fmtDuration(s.uptime_seconds) : null)}
            ${metric('Logged 24 h', fmtInt(dev.packet_count_24h || 0))}`;
    }
    const name = dev.name && dev.name !== dev.device_id ? dev.name : '';
    return html`<article class="card sx-device" data-net="${mc ? 'mc' : 'mt'}" data-connected="${dev.connected ? '1' : '0'}">
        <header class="sx-device-head">
            <span class="sx-device-ic" aria-hidden="true">${icon(dev.connected ? 'radio' : 'unplug')}</span>
            <div class="sx-device-title">
                <h3 class="truncate">${name || (mc ? 'MeshCore radio' : 'Meshtastic radio')}</h3>
                <span class="mono faint truncate">${ctx.packets.readableDeviceId(dev.device_id) || (dev.connected ? '' : 'not identified yet')}</span>
            </div>
            ${ctx.packets.backendBadge(dev.type)}
            <span class="badge ${dev.connected ? 'badge-ok' : 'badge-bad'}">${dev.connected ? 'Connected' : 'Offline'}</span>
        </header>
        <dl class="sx-metrics">${metrics}</dl>
        ${dev.local_node_id ? html`<footer class="sx-device-foot">Local node ${ctx.packets.nodeRef(dev.local_node_id, name)}</footer>` : ''}
    </article>`;
}

function renderDevices() {
    const { html, setHTML } = ctx;
    const devs = data.devices;
    if (devs === null) {
        setHTML(els.devices, html`<p class="faint sx-note">Radio telemetry is unavailable right now.</p>`);
        return;
    }
    if (!devs.length) {
        setHTML(els.devices, ctx.ui.emptyState({ icon: 'unplug', title: 'No radios configured',
            text: 'Plug in a Meshtastic or MeshCore radio — it appears here once MeshConsole connects to it.' }));
        return;
    }
    setHTML(els.devices, html`<div class="sx-device-grid">${devs.map(deviceCard)}</div>`);
}

function renderHealth() {
    const { html, setHTML } = ctx;
    const h = data.health;
    els.healthSection.hidden = !h;
    if (!h) return;
    const db = h.database || {};
    const status = { ok: ['badge-ok', 'All radios connected'], degraded: ['badge-warn', 'A radio is offline'], no_devices: ['badge-info', 'No radios'] }[h.status]
        || ['badge-info', String(h.status || 'Unknown')];
    const retention = num(db.retention_days);
    setHTML(els.health, html`<dl class="sx-health">
        <div><dt>Status</dt><dd><span class="badge ${status[0]}">${status[1]}</span></dd></div>
        <div><dt>Version</dt><dd class="num">${h.version || '—'}</dd></div>
        <div><dt>Server uptime</dt><dd class="num">${ctx.time.fmtDuration(+h.uptime_seconds)}</dd></div>
        <div><dt>Live viewers</dt><dd class="num">${fmtInt(h.sse_clients)}</dd></div>
        <div><dt>Database size</dt><dd class="num">${fmtBytes(+db.size_bytes)}</dd></div>
        <div><dt>Packets stored</dt><dd class="num">${fmtInt(db.packets)}</dd></div>
        <div><dt>Messages stored</dt><dd class="num">${fmtInt(db.messages)}</dd></div>
        <div><dt>Retention</dt><dd>${retention ? html`<span class="num">${retention}</span> days of packets` : 'Keep everything'}</dd></div>
        <div><dt>Oldest packet</dt><dd>${db.oldest_packet ? html`<span data-tip="${ctx.time.fmtSmart(db.oldest_packet)}">${ctx.time.agoLong(db.oldest_packet)}</span>` : '—'}</dd></div>
    </dl>`);
}

function renderQuietSection() {
    if (!el) return;
    els.quietSection.hidden = !quiet;
    if (quiet) renderQuiet(els.quiet, quiet, ctx, { all: quietAll, net });
}

/** Read apart from the rest: working out every node's normal must not hold the page up. */
async function loadQuiet() {
    if (!quietSupported || !el) return;
    const reqNet = net;
    try {
        const found = await ctx.api.get('/api/quiet', { params: { backend: reqNet }, stream: 'stats-quiet' });
        if (reqNet !== net || !el) return;
        if (found && found.supported === false) quietSupported = false;
        quiet = found && found.supported !== false && Array.isArray(found.quiet) ? found : null;
    } catch (e) {
        if (ctx.api.isAbort(e) || !el) return;
        if (e.status === 404 || e.status === 405) quietSupported = false;
        if (reqNet !== net) return;
        if (!quietSupported) quiet = null;      // otherwise keep showing the last answer
    }
    renderQuietSection();
}

function drawCharts() {
    if (!data || !el) return;
    const pts = series(data.stats);
    typeRows(els.types, data.stats.portUsage || {}, ctx);
    if (!d3) {
        ctx.setHTML(els.activity, ctx.html`<p class="faint sx-note">Charts could not be loaded; the figures above are still current.</p>`);
        return;
    }
    if (activityCleanup) { activityCleanup(); activityCleanup = null; }
    activityCleanup = drawActivity(d3, els.activity, pts, ctx);
    el.querySelectorAll('[data-spark]').forEach((svg) => {
        drawSpark(d3, svg, pts.filter((p) => !p.partial).map((p) => ({ t: p.t, v: p[svg.dataset.spark] })));
    });
    const rows = splitRows();
    const sb = els.split.querySelector('[data-splitbar]');
    if (sb && rows) splitBar(d3, sb, rows);
}

function renderStamp() {
    if (!els.stamp) return;
    if (!loadedAt) { els.stamp.textContent = ''; return; }
    const s = Math.round((Date.now() - loadedAt) / 1000);
    els.stamp.textContent = s < 5 ? 'Updated just now' : `Updated ${s < 60 ? `${s}s` : `${Math.floor(s / 60)}m`} ago`;
}

function syncNets() {
    els.nets.querySelectorAll('button').forEach((b) => b.setAttribute('aria-pressed', b.dataset.net === net ? 'true' : 'false'));
}

function renderAll() {
    els.state.hidden = true;
    els.body.hidden = false;
    renderKpis();
    renderSplit();
    renderDevices();
    renderQuietSection();
    renderHealth();
    drawCharts();
    renderStamp();
    syncNets();
    els.scope.textContent = net ? `${(NETS.find((n) => n.id === net) || NETS[0]).label} only` : 'all networks';
}

/* ── Data ──────────────────────────────────────────────────────────────── */
async function load({ force = false } = {}) {
    if (loading && !force) return;
    if (!force && data && Date.now() - loadedAt < MIN_RELOAD_MS) return;
    loading = true;
    els.refresh.disabled = true;
    if (!data) {
        els.body.hidden = true;
        els.state.hidden = false;
        ctx.setHTML(els.state, ctx.html`<div class="pane-pad sx-wrap" aria-hidden="true">
            <div class="sx-kpis">${[0, 1, 2, 3, 4].map(() => ctx.html`<div class="tile sx-kpi"><span class="skeleton" style="width:70px"></span><span class="skeleton" style="width:110px;height:22px;margin-top:8px"></span><span class="skeleton" style="width:140px;margin-top:8px"></span></div>`)}</div>
            <div class="card sx-skel-chart"></div></div><span class="sr-only" role="status">Loading statistics…</span>`);
    }
    const reqNet = net;
    const soft = (p) => p.catch((e) => { if (ctx.api.isAbort(e)) throw e; return null; });
    try {
        const [stats, mt, mc, devs, health, lib] = await Promise.all([
            ctx.api.get('/stats', { params: { backend: reqNet }, stream: 'stats' }),
            soft(ctx.api.get('/stats', { params: { backend: 'meshtastic' }, stream: 'stats-mt' })),
            soft(ctx.api.get('/stats', { params: { backend: 'meshcore' }, stream: 'stats-mc' })),
            soft(ctx.api.get('/stats/devices', { stream: 'stats-devices' })),
            healthSupported
                ? ctx.api.get('/api/health', { stream: 'stats-health' }).catch((e) => {
                    if (ctx.api.isAbort(e)) throw e;
                    if (e.status === 404 || e.status === 405) healthSupported = false;
                    return null;
                })
                : Promise.resolve(null),
            d3 ? Promise.resolve(d3) : ctx.loadD3().catch(() => null),
        ]);
        if (reqNet !== net || !el) return;
        if (!stats || stats.error) throw new Error((stats && stats.error) || 'The server returned no statistics.');
        d3 = lib;
        data = {
            stats,
            split: { meshtastic: mt && !mt.error ? mt : null, meshcore: mc && !mc.error ? mc : null },
            devices: devs && Array.isArray(devs.devices) ? devs.devices : null,
            health: health && typeof health === 'object' && health.database ? health : null,
        };
        loadedAt = Date.now();
        renderAll();
        loadQuiet();
    } catch (e) {
        if (ctx.api.isAbort(e) || !el) return;
        if (data) {
            ctx.toast.warn('Could not refresh statistics — showing the last result.');
        } else {
            els.body.hidden = true;
            els.state.hidden = false;
            ctx.setHTML(els.state, ctx.ui.errorState({ title: 'Could not load statistics', text: e.message }));
        }
    } finally {
        if (reqNet === net) loading = false;
        if (els.refresh) els.refresh.disabled = false;
    }
}

export default {
    id: 'stats',
    title: 'Stats',
    icon: 'chart-column',
    keywords: 'statistics charts health telemetry radios database',

    mount(root, context) {
        ctx = context;
        el = root;
        const { html, icon } = ctx;
        ctx.setHTML(el, html`
            <div class="pane-head sx-head">
                <div class="seg" role="group" aria-label="Network" data-nets>
                    ${NETS.map((n) => html`<button type="button" data-net="${n.id}" aria-pressed="${n.id === '' ? 'true' : 'false'}">${n.label}</button>`)}
                </div>
                <span class="grow"></span>
                <span class="sx-stamp faint num" data-stamp></span>
                <button type="button" class="btn btn-sm" data-refresh>${icon('refresh-cw')} Refresh</button>
            </div>
            <div class="pane-scroll">
                <div class="sx-state" data-state hidden></div>
                <div class="pane-pad sx-wrap" data-body hidden>
                    <section aria-label="Key figures"><div class="sx-kpis" data-kpis></div></section>

                    <section class="card sx-card" aria-labelledby="sx-act-h">
                        <header class="sx-card-head">
                            <h2 id="sx-act-h">Packets per hour</h2>
                            <span class="faint">last 24 hours · <span data-scope></span> · your local time</span>
                        </header>
                        <div class="sx-activity" data-activity></div>
                    </section>

                    <div class="sx-two">
                        <section class="card sx-card" aria-labelledby="sx-type-h">
                            <header class="sx-card-head"><h2 id="sx-type-h">Traffic by type</h2><span class="faint">all logged packets</span></header>
                            <div class="sx-types" data-types></div>
                        </section>
                        <section class="card sx-card" aria-labelledby="sx-split-h">
                            <header class="sx-card-head"><h2 id="sx-split-h">Networks</h2><span class="faint">all logged packets</span></header>
                            <div class="sx-split" data-split></div>
                        </section>
                    </div>

                    <section aria-labelledby="sx-dev-h">
                        <h2 class="section-title sx-section" id="sx-dev-h">${icon('radio')} Radios</h2>
                        <div data-devices></div>
                    </section>

                    <section class="sx-q" aria-labelledby="sx-quiet-h" data-quiet-section hidden>
                        <h2 class="section-title sx-section" id="sx-quiet-h">${icon('moon')} Gone quiet
                            <span class="sx-q-sub">nodes silent for longer than is normal for them</span></h2>
                        <div class="card sx-card" data-quiet></div>
                    </section>

                    <section aria-labelledby="sx-health-h" data-health-section hidden>
                        <h2 class="section-title sx-section" id="sx-health-h">${icon('database')} Server &amp; database</h2>
                        <div class="card sx-card" data-health></div>
                    </section>
                </div>
            </div>`);
        const q = (s) => el.querySelector(s);
        Object.assign(els, {
            nets: q('[data-nets]'), stamp: q('[data-stamp]'), refresh: q('[data-refresh]'), state: q('[data-state]'),
            body: q('[data-body]'), kpis: q('[data-kpis]'), activity: q('[data-activity]'), scope: q('[data-scope]'),
            types: q('[data-types]'), split: q('[data-split]'), devices: q('[data-devices]'),
            healthSection: q('[data-health-section]'), health: q('[data-health]'),
            quietSection: q('[data-quiet-section]'), quiet: q('[data-quiet]'),
        });

        const redraw = ctx.debounce(() => drawCharts(), 120);
        let lastW = 0;
        resizeObs = new ResizeObserver((entries) => {
            const w = Math.round(entries[0].contentRect.width);
            if (w && w !== lastW) { lastW = w; redraw(); }
        });
        resizeObs.observe(els.activity);
        const stampTimer = setInterval(renderStamp, 5000);
        const pollTimer = setInterval(() => { if (!document.hidden) load(); }, 30000);
        cleanups = [
            ctx.on(el, 'click', '[data-net]', (e, b) => ctx.router.go('stats', { net: b.dataset.net }, { replace: true })),
            ctx.on(el, 'click', '[data-refresh]', () => load({ force: true })),
            ctx.on(el, 'click', '[data-retry]', () => load({ force: true })),
            ctx.on(el, 'click', '[data-quiet-all]', () => { quietAll = !quietAll; renderQuietSection(); }),
            ctx.bus.on('theme', () => drawCharts()),
            // The node counts are the node list's, which arrives by itself and is read again every minute.
            ctx.store.subscribe('nodesVersion', () => {
                if (data && !els.body.hidden && listedKey() !== drawnKey) { renderKpis(); renderSplit(); drawCharts(); }
            }),
            () => redraw.cancel && redraw.cancel(),
            () => clearInterval(stampTimer),
            () => clearInterval(pollTimer),
        ];
    },

    onRoute(p) {
        const next = p.net === 'meshtastic' || p.net === 'meshcore' ? p.net : '';
        if (next !== net) {
            net = next;
            quiet = null;
            quietAll = false;
            syncNets();
            load({ force: true });
        } else {
            load();
        }
    },

    onRefresh() {
        load(); // gated to one reload per 15 s
    },

    unmount() {
        cleanups.forEach((c) => { try { if (typeof c === 'function') c(); } catch (e) { /* already gone */ } });
        cleanups = [];
        if (resizeObs) resizeObs.disconnect();
        resizeObs = null;
        if (activityCleanup) activityCleanup();
        activityCleanup = null;
        ['stats', 'stats-mt', 'stats-mc', 'stats-devices', 'stats-health', 'stats-quiet'].forEach((s) => ctx.api.cancel(s));
        data = null;
        quiet = null;
        quietAll = false;
        loadedAt = 0;
        loading = false;
        net = '';
        el = null;
        Object.keys(els).forEach((k) => delete els[k]);
    },
};
