/* Tools → Flood advert, Export, Alerts. */

/* ── Flood advert ──────────────────────────────────────────────────────── */
export function createAdvert(ctx) {
    const { html, icon, setHTML } = ctx;
    let host; let off = []; let devices = null; let last = null; let busy = false;

    function render(error) {
        if (!host) return;
        if (error) { setHTML(host, ctx.ui.errorState({ title: 'Could not load MeshCore radios', text: error })); return; }
        if (devices === null) { setHTML(host, html`<div class="tl-narrow">${ctx.ui.skeletonRows(3)}</div>`); return; }
        if (!devices.length) {
            setHTML(host, ctx.ui.emptyState({ icon: 'megaphone', title: 'No MeshCore radio connected',
                text: 'A flood advert announces a MeshCore radio to the whole mesh. Connect a MeshCore companion radio to use it; Meshtastic radios announce themselves automatically.' }));
            return;
        }
        setHTML(host, html`<div class="tl-narrow">
            <form class="card tl-form" data-advert-form>
                <div class="tl-form-head">${icon('megaphone')}<h3>Flood advert</h3>${ctx.packets.backendBadge('meshcore')}</div>
                <div class="tl-form-body">
                    <p class="muted">Broadcasts this radio's name, public key and position, and asks every repeater in range to pass it on.
                        Use it after setting up a radio or when distant nodes do not list you — not routinely: it uses airtime across the whole mesh.</p>
                    <div class="field">
                        <label for="adv-device">Radio</label>
                        <select class="select" id="adv-device">${devices.map((d) => html`<option value="${d.device_id}">${d.device_name || d.device_id}</option>`)}</select>
                    </div>
                    <div class="tl-actions"><button type="submit" class="btn btn-primary" data-send ${busy ? 'disabled' : ''}>${icon('megaphone')} ${busy ? 'Sending…' : 'Send flood advert'}</button></div>
                    ${last ? html`<div class="tl-outcome ${last.ok ? 'tl-outcome-ok' : 'tl-outcome-bad'}" role="status">${icon(last.ok ? 'check' : 'triangle-alert')}
                        <span>${last.ok ? html`Advert sent from <b>${last.name}</b> at <span class="num">${ctx.time.fmtClock(last.at)}</span>. Nodes that hear it appear in Live as adverts.`
                            : html`Not sent: ${last.error}`}</span></div>` : ''}
                </div>
            </form></div>`);
    }

    async function load() {
        try {
            const d = await ctx.api.get('/meshcore/devices', { stream: 'advert-devices' });
            devices = Array.isArray(d && d.devices) ? d.devices : [];
            render();
        } catch (e) {
            if (!ctx.api.isAbort(e)) render(e.message);
        }
    }

    async function send() {
        if (busy) return;
        const sel = host.querySelector('#adv-device');
        const dev = devices.find((d) => d.device_id === sel.value) || devices[0];
        if (!(await ctx.requireAuth('Sign in to send a flood advert.'))) return;
        const yes = await ctx.ui.confirm({ title: 'Transmit a flood advert?',
            message: `“${dev.device_name || dev.device_id}” will transmit now and every repeater that hears it will retransmit it across the mesh.`,
            confirmLabel: 'Transmit' });
        if (!yes || !host) return;
        busy = true; render();
        try {
            const r = await ctx.api.post('/meshcore/flood-advert', { device_id: dev.device_id }, { stream: 'advert-send' });
            if (r && r.success) {
                last = { ok: true, name: r.device_name || dev.device_name || dev.device_id, at: r.flood_time || new Date() };
                ctx.toast.ok('Flood advert sent.');
            } else {
                last = { ok: false, error: String((r && r.error) || 'The radio refused the request.') };
            }
        } catch (e) {
            if (ctx.api.isAbort(e)) return;
            last = { ok: false, error: e.status === 429 ? 'Transmissions are rate limited — wait a moment and try again.' : e.message };
        } finally {
            busy = false;
            if (host) { const keep = sel.value; render(); const s = host.querySelector('#adv-device'); if (s) s.value = keep; }
        }
    }

    return {
        mount(el) {
            host = el;
            off = [ctx.on(el, 'submit', '[data-advert-form]', (e) => { e.preventDefault(); send(); }), ctx.on(el, 'click', '[data-retry]', () => { devices = null; render(); load(); })];
            render(); load();
        },
        onRoute() {},
        unmount() { off.forEach((f) => f()); off = []; host = null; ctx.api.cancel('advert-devices'); },
    };
}

/* ── Export ────────────────────────────────────────────────────────────── */
export function createExport(ctx) {
    const { html, icon, setHTML } = ctx;
    let host; let off = []; let busy = ''; let last = null; let ctrl = null;

    function render() {
        if (!host) return;
        const btn = (fmt, label, sub) => html`<button type="button" class="tl-export-btn" data-export="${fmt}" ${busy ? 'disabled' : ''}>
            ${icon('download')}<span><b>${busy === fmt ? 'Preparing…' : label}</b><small>${sub}</small></span></button>`;
        setHTML(host, html`<div class="tl-narrow"><div class="card tl-form">
            <div class="tl-form-head">${icon('download')}<h3>Export packets</h3></div>
            <div class="tl-form-body">
                <p class="muted">Downloads every packet logged in the last 48 hours: time, sender, destination, type, payload and the decoded raw packet.
                    The file can include private messages, so exporting needs you to be signed in.</p>
                <div class="tl-export">
                    ${btn('json', 'Download JSON', 'Full detail, for scripts and analysis')}
                    ${btn('csv', 'Download CSV', 'One row per packet, for spreadsheets')}
                </div>
                ${last ? html`<div class="tl-outcome ${last.ok ? 'tl-outcome-ok' : 'tl-outcome-bad'}" role="status">${icon(last.ok ? 'check' : 'triangle-alert')}
                    <span>${last.ok ? html`Saved <b class="mono">${last.name}</b> (<span class="num">${last.size}</span>).` : html`Export failed: ${last.error}`}</span></div>` : ''}
                <p class="field-hint">For the whole database, copy the SQLite file from the server, or run <span class="tl-code">meshconsole export</span> there.</p>
            </div></div></div>`);
    }

    const fmtSize = (b) => (b >= 1048576 ? `${(b / 1048576).toFixed(1)} MB` : `${Math.max(1, Math.round(b / 1024))} KB`);

    async function run(fmt) {
        if (busy) return;
        if (!(await ctx.requireAuth('Sign in to export packet data.'))) return;
        if (!host) return;
        busy = fmt; last = null; render();
        ctrl = new AbortController();
        try {
            const res = await fetch(`/export?format=${encodeURIComponent(fmt)}`, {
                credentials: 'same-origin', cache: 'no-store', signal: ctrl.signal,
                headers: { Accept: fmt === 'csv' ? 'text/csv' : 'application/json' },
            });
            if (!res.ok) {
                let msg = `The server returned an error (${res.status}).`;
                try { const j = await res.json(); if (j && j.error) msg = String(j.error); } catch (e) { /* not JSON */ }
                if (res.status === 401) { ctx.bus.emit('auth:required', { path: '/export' }); msg = 'Your session expired. Sign in and try again.'; }
                if (res.status === 429) msg = 'Too many exports in a short time. Wait a moment and try again.';
                throw new Error(msg);
            }
            const blob = await res.blob();
            const stamp = ctx.time.toLocalInput(new Date()).replace(/[-:]/g, '').replace('T', '-');
            const name = `meshconsole-packets-${stamp}.${fmt}`;
            const url = URL.createObjectURL(blob);
            const a = document.createElement('a');
            a.href = url; a.download = name; a.hidden = true;
            document.body.append(a);
            a.click();
            a.remove();
            setTimeout(() => URL.revokeObjectURL(url), 4000);
            last = { ok: true, name, size: fmtSize(blob.size) };
        } catch (e) {
            if (e.name === 'AbortError') return;
            last = { ok: false, error: e instanceof TypeError ? 'Cannot reach the MeshConsole server.' : e.message };
        } finally {
            busy = ''; ctrl = null; render();
        }
    }

    return {
        mount(el) { host = el; off = [ctx.on(el, 'click', '[data-export]', (e, b) => run(b.dataset.export))]; render(); },
        onRoute() {},
        unmount() { off.forEach((f) => f()); off = []; host = null; if (ctrl) ctrl.abort(); busy = ''; },
    };
}

/* ── Alerts ────────────────────────────────────────────────────────────── */
const SEVERITY = {
    critical: ['badge-bad', 'Critical', 'triangle-alert'], error: ['badge-bad', 'Error', 'triangle-alert'],
    warning: ['badge-warn', 'Warning', 'triangle-alert'], warn: ['badge-warn', 'Warning', 'triangle-alert'],
    info: ['badge-info', 'Info', 'info'], ok: ['badge-ok', 'Resolved', 'check'], resolved: ['badge-ok', 'Resolved', 'check'],
};

function ruleLines(ctx, rules) {
    const { html } = ctx;
    const r = rules && typeof rules === 'object' ? rules : {};
    const list = (v) => (Array.isArray(v) ? v : String(v || '').split(',')).map((s) => String(s).trim()).filter(Boolean);
    const out = [];
    const known = new Set(['node_offline_minutes', 'watch_nodes', 'battery_below', 'device_disconnect', 'keywords', 'cooldown_minutes', 'enabled', 'webhook_url', 'webhook_configured']);
    const watch = list(r.watch_nodes);
    if (+r.node_offline_minutes > 0 && watch.length) {
        out.push(html`A watched node goes quiet for <b class="num">${+r.node_offline_minutes}</b> minutes: ${watch.map((id, i) => html`${i ? ', ' : ''}${ctx.packets.nodeRef(id, '')}`)}`);
    } else if (+r.node_offline_minutes > 0) {
        out.push(html`<span class="faint">Node-offline alerts are set to <span class="num">${+r.node_offline_minutes}</span> minutes, but no nodes are being watched (<span class="tl-code">watch_nodes</span> is empty).</span>`);
    }
    if (+r.battery_below > 0) out.push(html`A node reports battery below <b class="num">${+r.battery_below}%</b>`);
    if (r.device_disconnect === true || String(r.device_disconnect).toLowerCase() === 'true') out.push(html`One of this station's radios disconnects or comes back`);
    const kw = list(r.keywords);
    if (kw.length) out.push(html`A channel message contains ${kw.map((k, i) => html`${i ? ', ' : ''}<span class="tl-code">${k}</span>`)}`);
    for (const [k, v] of Object.entries(r)) {
        if (known.has(k) || v === null || v === '' || v === false || typeof v === 'object') continue;
        out.push(html`<span class="tl-code">${k}</span> = <span class="num">${String(v)}</span>`);
    }
    return { lines: out, cooldown: +r.cooldown_minutes > 0 ? +r.cooldown_minutes : 0 };
}

export function createAlerts(ctx, { onUnsupported }) {
    const { html, icon, setHTML } = ctx;
    let host; let off = []; let timer = 0;

    function gate() {
        setHTML(host, html`<div class="state">${icon('lock')}<h3>Sign in to see alerts</h3>
            <p>Alert rules and recent events are only shown to operators.</p>
            <button type="button" class="btn btn-primary" data-signin>${icon('log-in')} Sign in</button></div>`);
    }

    function render(d) {
        const { lines, cooldown } = ruleLines(ctx, d.rules);
        const events = Array.isArray(d.events) ? d.events.slice().sort((a, b) => (ctx.time.parseTs(b.ts) || 0) - (ctx.time.parseTs(a.ts) || 0)) : [];
        const active = !!d.enabled;
        setHTML(host, html`<div class="tl-alerts">
            <section class="card">
                <div class="tl-form-head">${icon('bell')}<h3>Alert rules</h3>
                    <span class="badge ${active ? 'badge-ok' : ''}">${active ? 'Enabled' : 'Disabled'}</span>
                    <span class="badge ${d.webhook_configured ? 'badge-ok' : 'badge-warn'}">${d.webhook_configured ? 'Webhook set' : 'No webhook'}</span></div>
                <div class="tl-form-body">
                    ${!active ? html`<p class="muted">Alerts are switched off. Events are not recorded or delivered.</p>` : ''}
                    ${lines.length ? html`<p class="tl-rule-intro">${active ? 'You are alerted when:' : 'When enabled, alerts fire when:'}</p>
                        <ul class="tl-rules">${lines.map((l) => html`<li>${l}</li>`)}</ul>` : html`<p class="muted">No alert rules are set.</p>`}
                    ${cooldown ? html`<p class="field-hint">Repeats of the same alert are held back for <span class="num">${cooldown}</span> minutes.</p>` : ''}
                    ${active && !d.webhook_configured ? html`<p class="field-hint">No webhook is configured, so alerts are only listed here.</p>` : ''}
                    <p class="field-hint">Rules live in the <span class="tl-code">[Alerts]</span> section of <span class="tl-code">config.ini</span> on the server; restart MeshConsole after changing them.</p>
                </div>
            </section>
            <section class="card tl-events" aria-labelledby="tl-ev-h">
                <div class="tl-form-head">${icon('activity')}<h3 id="tl-ev-h">Recent events</h3><span class="grow"></span>
                    <span class="faint num">${events.length ? `${events.length} kept in memory` : ''}</span>
                    <button type="button" class="btn btn-sm btn-ghost btn-icon" data-reload aria-label="Reload alerts">${icon('refresh-cw')}</button></div>
                ${events.length ? html`<ol class="tl-event-list">${events.map((ev) => {
                    const s = SEVERITY[String(ev.severity || 'info').toLowerCase()] || SEVERITY.info;
                    return html`<li class="tl-event" data-sev="${s[1].toLowerCase()}">
                        <span class="tl-event-ic" aria-hidden="true">${icon(s[2])}</span>
                        <div class="tl-event-body">
                            <div class="tl-event-top"><span class="badge ${s[0]}">${s[1]}</span><b class="tl-event-title">${ev.title || ev.kind || 'Alert'}</b>
                                <span class="grow"></span><time class="faint num" data-tip="${ctx.time.fmtSmart(ev.ts)}">${ctx.time.agoLong(ev.ts)}</time></div>
                            ${ev.detail ? html`<p class="muted">${ev.detail}</p>` : ''}
                            <div class="tl-event-meta faint">${ev.kind ? html`<span class="tl-code">${ev.kind}</span>` : ''}${ev.node_id ? html` ${ctx.packets.nodeRef(ev.node_id, '')}` : ''}</div>
                        </div></li>`;
                })}</ol>` : ctx.ui.emptyState({ icon: 'bell-off', title: 'No alerts yet',
                    text: active ? 'Nothing has tripped a rule since MeshConsole started.' : 'Enable alerts in config.ini to start recording events.' })}
            </section></div>`);
    }

    async function load(quiet) {
        if (!host) return;
        if (!ctx.isAuthed()) { gate(); return; }
        if (!quiet) setHTML(host, ctx.ui.skeletonRows(6));
        try {
            const d = await ctx.api.get('/api/alerts', { stream: 'alerts' });
            if (host) render(d || {});
        } catch (e) {
            if (ctx.api.isAbort(e) || !host) return;
            if (e.status === 404 || e.status === 405) { onUnsupported(); return; }
            if (e.status === 401) { gate(); return; }
            if (!quiet) setHTML(host, ctx.ui.errorState({ title: 'Could not load alerts', text: e.message }));
        }
    }

    return {
        mount(el) {
            host = el;
            off = [
                ctx.on(el, 'click', '[data-signin]', async () => { if (await ctx.requireAuth('Sign in to see alerts.')) load(); }),
                ctx.on(el, 'click', '[data-retry]', () => load()),
                ctx.on(el, 'click', '[data-reload]', () => load(true)),
                ctx.store.subscribe('auth', () => load(true)),
            ];
            timer = setInterval(() => { if (!document.hidden && ctx.isAuthed()) load(true); }, 30000);
            load();
        },
        onRoute() {},
        unmount() { off.forEach((f) => f()); off = []; clearInterval(timer); host = null; ctx.api.cancel('alerts'); },
    };
}
