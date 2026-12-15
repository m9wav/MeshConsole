/* Tools → Traceroute. Asks a radio to trace the path to a node and draws the
 * route there and back with the signal quality of every link. */

const history = []; // this browser session's runs, newest first (survives leaving the view)
const MAX_HISTORY = 12;

const numOr = (v) => (typeof v === 'number' && Number.isFinite(v) ? v : (typeof v === 'string' && v.trim() !== '' && Number.isFinite(+v) ? +v : null));

function snrQuality(snr) {
    if (snr === null) return null;
    if (snr >= 5) return { cls: 'ok', word: 'Strong' };
    if (snr >= -5) return { cls: 'mid', word: 'Fair' };
    return { cls: 'weak', word: 'Weak' };
}

/** Normalise both backends' result shapes to { out:[stop], back:[stop]|null, direct, hops }.
 *  A stop is { id, name, snr } where snr belongs to the link that ARRIVES at that stop. */
export function normalise(res, origin, dest) {
    const o = { id: origin.id || '', name: origin.name || 'This station', snr: null, role: 'origin' };
    const d = { id: dest.id, name: dest.name || dest.id, snr: null, role: 'dest' };
    if (res.backend === 'meshcore' || Array.isArray(res.route)) {
        const route = Array.isArray(res.route) ? res.route : [];
        const direct = /direct connection/i.test(String(res.message || ''));
        const mids = route
            .map((r) => ({ id: String(r.node || ''), name: '', snr: numOr(r.snr), role: 'hop' }))
            .filter((r) => r.id && r.id !== d.id && r.id !== o.id);
        const last = route.length ? numOr(route[route.length - 1].snr) : null;
        return { out: [o, ...mids, { ...d, snr: mids.length ? null : last }], back: null, direct: direct || !mids.length, hops: mids.length, note: res.message || '' };
    }
    const hop = (h) => ({ id: String(h.id || ''), name: h.name && h.name !== 'Unknown' ? h.name : '', snr: numOr(h.snr), role: 'hop' });
    const tw = Array.isArray(res.hops_towards) ? res.hops_towards.map(hop) : [];
    const bk = Array.isArray(res.hops_back) ? res.hops_back.map(hop) : [];
    if (res.is_direct) {
        return {
            out: [o, { ...d, snr: numOr(res.snr_towards_direct) }],
            back: [{ ...d, snr: null }, { ...o, snr: numOr(res.snr_back_direct) }],
            direct: true, hops: 0, note: '',
        };
    }
    return {
        out: [o, ...tw, d],
        back: bk.length ? [{ ...d, snr: null }, ...bk, { ...o, snr: null }] : null,
        direct: false, hops: numOr(res.total_hops) ?? tw.length, note: '',
    };
}

function pathHTML(ctx, stops, label) {
    const { html, icon } = ctx;
    return html`<div class="tr-path">
        <h4 class="section-title">${label}</h4>
        <ol class="tr-stops">${stops.map((s, i) => {
            const q = snrQuality(s.snr);
            return html`${i ? html`<li class="tr-link" data-q="${q ? q.cls : 'none'}">
                <span class="tr-link-line" aria-hidden="true"></span>
                ${q ? html`<span class="tr-snr num"><b>${s.snr > 0 ? '+' : ''}${s.snr}</b> dB <span class="tr-snr-word">${q.word}</span></span>`
                    : html`<span class="tr-snr faint">no signal report</span>`}
            </li>` : ''}
            <li class="tr-stop" data-role="${s.role}">
                <span class="tr-dot" aria-hidden="true">${s.role === 'origin' ? icon('radio') : s.role === 'dest' ? icon('crosshair') : html`<span class="num">${i}</span>`}</span>
                <span class="tr-stop-body">
                    <span class="tr-stop-name">${s.id ? ctx.packets.nodeRef(s.id, s.name) : s.name}</span>
                    <span class="tr-stop-sub faint">${s.role === 'origin' ? 'Origin' : s.role === 'dest' ? 'Destination' : `Hop ${i}`}${s.id ? html` · <span class="mono">${s.id}</span>` : ''}</span>
                </span>
            </li>`;
        })}</ol>
    </div>`;
}

function resultHTML(ctx, entry) {
    const { html, icon } = ctx;
    const when = html`<span class="faint num">${ctx.time.fmtClock(entry.at)}</span>`;
    const target = html`${ctx.packets.nodeRef(entry.dest.id, entry.dest.name)}`;
    if (!entry.ok) {
        const kind = entry.kind || 'failed';
        const titles = { timeout: 'No reply', busy: 'A traceroute is already running', limited: 'Slow down', offline: 'Radio not available', cancelled: 'Stopped waiting', failed: 'Traceroute failed' };
        const hints = {
            timeout: 'The destination did not answer in time. It may be out of range, powered down, or too many hops away — try a higher hop limit or a different source radio.',
            busy: 'Another traceroute is in progress on this station. Wait for it to finish, then try again.',
            limited: 'Transmissions are rate limited to protect airtime. Wait a little before the next traceroute.',
            offline: 'The radio that would send this request is not connected right now.',
            cancelled: 'You stopped waiting. The request may still be on air; a late reply is not shown.',
            failed: '',
        };
        return html`<div class="card tr-result tr-result-bad" role="status">
            <div class="tr-result-head">${icon(kind === 'cancelled' ? 'x' : 'triangle-alert')}<h3>${titles[kind]}</h3><span class="grow"></span>${when}</div>
            <div class="tr-result-body"><p>To ${target}${entry.elapsed ? html` · waited <span class="num">${Math.round(entry.elapsed)}</span> s` : ''}</p>
                ${entry.error ? html`<p class="muted">${entry.error}</p>` : ''}${hints[kind] ? html`<p class="muted">${hints[kind]}</p>` : ''}</div>
        </div>`;
    }
    const n = entry.norm;
    return html`<div class="card tr-result" role="status">
        <div class="tr-result-head">${icon('check')}<h3>${n.direct ? 'Direct link' : `${n.hops} hop${n.hops === 1 ? '' : 's'}`}</h3>
            <span class="faint">to</span> ${target}<span class="grow"></span>
            <span class="tr-when"><span class="faint num">${entry.elapsed ? `${entry.elapsed.toFixed(1)} s · ` : ''}</span>${when}</span></div>
        <div class="tr-result-body tr-paths">
            ${pathHTML(ctx, n.out, 'Outbound')}
            ${n.back ? pathHTML(ctx, n.back, 'Return') : html`<div class="tr-path"><h4 class="section-title">Return</h4>
                <p class="muted tr-noreturn">${entry.dest.id.startsWith('mc:') ? 'MeshCore reports the outbound path only.' : 'No return route was reported.'}</p></div>`}
        </div>
        ${n.note ? html`<p class="tr-note muted">${n.note}</p>` : ''}
    </div>`;
}

export function createTraceroute(ctx) {
    const { html, icon, setHTML } = ctx;
    let host;
    let off = [];
    let dest = null;       // { id, name }
    let running = null;    // { started, timer }
    let shown = null;      // history entry on display
    const els = {};

    function devices() {
        // A feeder only listens: a trace cannot start from one.
        return (ctx.store.get('devices') || []).filter((d) => d && d.device_id && !d.feeder);
    }

    function renderSource() {
        const devs = devices();
        els.sourceField.hidden = devs.length < 2;
        const cur = els.source.value;
        setHTML(els.source, html`<option value="">Automatic</option>${devs.map((d) => html`<option value="${d.device_id}" ${d.connected ? '' : 'disabled'}>${ctx.packets.deviceLabel(d)}${d.connected ? '' : ' (offline)'} · ${d.type === 'meshcore' ? 'MeshCore' : 'Meshtastic'}</option>`)}`);
        if (devs.some((d) => d.device_id === cur && d.connected)) els.source.value = cur;
    }

    function setDest(d) {
        dest = d && d.id ? { id: String(d.id), name: d.name || ctx.nodes.name(d.id, '') || String(d.id) } : null;
        els.destChip.hidden = !dest;
        if (dest) {
            setHTML(els.destChip, html`${icon('crosshair')}<span class="truncate">${dest.name}</span><span class="mono faint">${dest.id}</span>
                <button type="button" class="btn btn-ghost btn-icon btn-sm" data-clear-dest aria-label="Clear destination">${icon('x')}</button>`);
            els.input.value = '';
            els.error.textContent = '';
        }
        els.input.placeholder = dest ? 'Change destination…' : 'Search by name or id…';
    }

    function renderHistory() {
        els.historySection.hidden = !history.length;
        setHTML(els.history, html`${history.map((h, i) => html`<li><button type="button" class="tr-hist" data-hist="${i}" aria-current="${h === shown ? 'true' : 'false'}">
            <span class="dot ${h.ok ? 'dot-ok' : 'dot-bad'}"></span>
            <span class="num faint">${ctx.time.fmtClock(h.at)}</span>
            <span class="truncate tr-hist-name">${h.dest.name}</span>
            <span class="faint tr-hist-sum">${h.ok ? (h.norm.direct ? 'direct' : `${h.norm.hops} hop${h.norm.hops === 1 ? '' : 's'}`) : ({ timeout: 'no reply', busy: 'busy', limited: 'rate limited', offline: 'radio offline', cancelled: 'stopped' }[h.kind] || 'failed')}</span>
        </button></li>`)}`);
    }

    function show(entry) {
        shown = entry;
        setHTML(els.result, entry ? resultHTML(ctx, entry) : ctx.ui.emptyState({ icon: 'route', title: 'Trace a route',
            text: 'Pick a node to see which stations relay your packets to it, and how strong each link is.' }));
        renderHistory();
    }

    function record(entry) {
        history.unshift(entry);
        if (history.length > MAX_HISTORY) history.length = MAX_HISTORY;
        if (!host) return; // the user left the view; the run is kept in the session history
        show(entry);
        // stacked layout (narrow screens): bring the outcome into view
        if (els.result.getBoundingClientRect().top > window.innerHeight * 0.6) {
            els.result.scrollIntoView({ block: 'start', behavior: 'smooth' });
        }
    }

    function setRunning(on) {
        els.run.hidden = on;
        els.cancel.hidden = !on;
        els.input.disabled = on;
        els.hops.disabled = on;
        els.source.disabled = on;
        if (!on && running) { clearInterval(running.timer); running = null; }
    }

    async function run() {
        if (running) return;
        if (!dest) {
            const typed = els.input.value.trim();
            if (ctx.isNodeId && ctx.isNodeId(typed)) setDest({ id: typed });
            else { els.error.textContent = 'Choose a destination node first.'; els.input.focus(); return; }
        }
        els.error.textContent = '';
        if (!(await ctx.requireAuth('Sign in to run a traceroute.'))) return;
        if (!host) return;
        const hopLimit = Math.max(1, Math.min(10, parseInt(els.hops.value, 10) || 7));
        els.hops.value = String(hopLimit);
        const target = { ...dest };
        const sourceId = els.source.value;
        const srcDev = devices().find((d) => d.device_id === sourceId)
            || devices().find((d) => d.connected && (target.id.startsWith('mc:') ? d.type === 'meshcore' : d.type !== 'meshcore'));
        const origin = srcDev ? { id: srcDev.local_node_id || '', name: srcDev.name || '' } : { id: '', name: '' };

        const started = performance.now();
        const secs = () => (performance.now() - started) / 1000;
        const paint = () => {
            if (!host) return;
            setHTML(els.result, html`<div class="card tr-result tr-waiting" role="status" aria-live="polite">
                <div class="tr-result-head">${icon('route')}<h3>Tracing route to ${target.name}…</h3><span class="grow"></span>
                    <span class="num tr-elapsed">${Math.floor(secs())} s</span></div>
                <div class="tr-result-body"><div class="tr-progress" aria-hidden="true"><span></span></div>
                    <p class="muted">The request is on air. Replies can take up to 30 seconds on a busy or distant mesh.</p></div>
            </div>`);
        };
        running = { timer: setInterval(() => { const e = host && host.querySelector('.tr-elapsed'); if (e) e.textContent = `${Math.floor(secs())} s`; }, 500) };
        setRunning(true);
        shown = null;
        renderHistory();
        paint();

        const base = { at: new Date(), dest: target };
        try {
            const body = { destination: target.id, hopLimit };
            if (sourceId) body.device_id = sourceId;
            const res = await ctx.api.post('/traceroute', body, { stream: 'traceroute', timeout: 60000 });
            if (res && res.success) {
                record({ ...base, ok: true, elapsed: secs(), norm: normalise(res, origin, target) });
            } else {
                record({ ...base, ok: false, elapsed: secs(), kind: res && res.timeout ? 'timeout' : 'failed',
                    error: res && res.timeout ? '' : String((res && res.error) || 'No route found to the destination.') });
            }
        } catch (e) {
            if (ctx.api.isAbort(e)) {
                record({ ...base, ok: false, elapsed: secs(), kind: 'cancelled' });
            } else if (e.status === 401) {
                if (host) show(null);
                ctx.toast.warn('Your session expired. Sign in and run the traceroute again.');
            } else {
                const kind = e.status === 409 ? 'busy' : e.status === 429 ? 'limited' : (e.status === 502 || e.status === 503) ? 'offline'
                    : (e.status === 504 || e.status === 408 || (e.data && e.data.timeout)) ? 'timeout' : 'failed';
                record({ ...base, ok: false, elapsed: secs(), kind, error: kind === 'timeout' ? '' : e.message });
            }
        } finally {
            if (host) setRunning(false);
            else if (running) { clearInterval(running.timer); running = null; }
        }
    }

    return {
        mount(el) {
            host = el;
            setHTML(el, html`<div class="tl-cols">
                <form class="card tl-form" data-tr-form novalidate>
                    <div class="tl-form-head">${icon('route')}<h3>Traceroute</h3></div>
                    <div class="tl-form-body">
                        <div class="field">
                            <label for="tr-dest">Destination</label>
                            <div class="tr-dest-chip" data-dest-chip hidden></div>
                            <span class="input-wrap">${icon('search')}<input class="input" id="tr-dest" type="text" placeholder="Search by name or id…" aria-describedby="tr-dest-err"></span>
                            <span class="field-error" id="tr-dest-err" data-error role="alert"></span>
                        </div>
                        <div class="tl-row">
                            <div class="field tr-hops-field">
                                <label for="tr-hops">Hop limit</label>
                                <input class="input num" id="tr-hops" type="number" min="1" max="10" step="1" value="7" inputmode="numeric">
                            </div>
                            <div class="field tl-grow" data-source-field hidden>
                                <label for="tr-source">Send from</label>
                                <select class="select" id="tr-source"></select>
                            </div>
                        </div>
                        <p class="field-hint">Sends one traceroute request on air from this station's radio.</p>
                        <div class="tl-actions">
                            <button type="submit" class="btn btn-primary" data-run>${icon('send')} Run traceroute</button>
                            <button type="button" class="btn" data-cancel hidden>${icon('x')} Stop waiting</button>
                        </div>
                    </div>
                    <div class="tl-history" data-history-section hidden>
                        <h4 class="section-title">${icon('clock')} This session</h4>
                        <ul class="tr-hist-list" data-history></ul>
                    </div>
                </form>
                <div class="tl-main" data-result></div>
            </div>`);
            const q = (s) => el.querySelector(s);
            Object.assign(els, {
                input: q('#tr-dest'), destChip: q('[data-dest-chip]'), error: q('[data-error]'), hops: q('#tr-hops'),
                sourceField: q('[data-source-field]'), source: q('#tr-source'), run: q('[data-run]'), cancel: q('[data-cancel]'),
                result: q('[data-result]'), historySection: q('[data-history-section]'), history: q('[data-history]'),
            });
            off = [
                ctx.attachNodePicker(els.input, { onPick: (n) => { setDest(n); els.run.focus(); }, allowFreeText: true }),
                ctx.on(el, 'submit', '[data-tr-form]', (e) => { e.preventDefault(); run(); }),
                ctx.on(el, 'click', '[data-cancel]', () => ctx.api.cancel('traceroute')),
                ctx.on(el, 'click', '[data-clear-dest]', () => { setDest(null); els.input.focus(); }),
                ctx.on(el, 'click', '[data-hist]', (e, b) => { if (!running) show(history[+b.dataset.hist] || null); }),
                ctx.store.subscribe('devices', renderSource, true),
            ];
            show(history[0] || null);
        },
        onRoute(p) {
            if (p.dest && (!dest || dest.id !== p.dest) && !running) {
                setDest({ id: p.dest, name: ctx.nodes.name(p.dest, '') });
                ctx.nodes.load().then(() => { if (host && dest && dest.id === p.dest) setDest({ id: p.dest }); }).catch(() => {});
                show(null);
            }
        },
        unmount() {
            off.forEach((f) => { try { f(); } catch (e) { /* gone */ } });
            off = [];
            host = null;
            ctx.api.cancel('traceroute');
            if (running) { clearInterval(running.timer); running = null; }
        },
    };
}
