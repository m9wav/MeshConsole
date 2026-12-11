/* Tools → Regions.
 *
 * A MeshCore sender can keep a message inside a region; a repeater passes it on
 * only when that region is set on it.  This panel has a station radio ask the
 * repeaters it reaches directly which regions they pass on, and shows what they
 * said next to what was actually heard. */

const POLL_MS = 2000;

/** What one repeater said, in words: { chips, note }. */
export function repeaterSays(r) {
    const regions = Array.isArray(r.regions) ? r.regions : [];
    if (!r.answered_at) {
        return { chips: [], note: r.note ? `${r.note.charAt(0).toUpperCase()}${r.note.slice(1)}` : 'No answer yet' };
    }
    const notes = [];
    if (!regions.length) notes.push('No region set');
    if (!r.unscoped) notes.push('Does not pass on messages sent to no region');
    if (!r.answered) notes.push('Did not answer the last time it was asked');
    return { chips: regions, note: notes.join('. ') };
}

/** The line under the regions: what was heard in the last day. */
export function heardLine(heard) {
    const h = heard || {};
    const hours = h.hours || 24;
    const n = +h.scoped || 0;
    if (!n) return `Nothing sent to a region was heard in the last ${hours} hours.`;
    const unnamed = +h.unnamed || 0;
    const lead = `${n} packet${n === 1 ? '' : 's'} sent to a region ${n === 1 ? 'was' : 'were'} heard in the last ${hours} hours`;
    if (!unnamed) return `${lead}.`;
    return `${lead}, ${unnamed === n ? (n === 1 ? 'to' : 'all to') : `${unnamed} of them to`} a region this station does not know the name of.`;
}

export function createRegions(ctx) {
    const { html, icon, setHTML } = ctx;
    let host; let off = []; let devices = null; let data = null; let failed = ''; let starting = false; let refused = ''; let timer = 0;

    const running = () => starting || !!(data && data.job && data.job.running);

    function progress() {
        if (!running()) return '';
        const job = (data && data.job) || {};
        const from = job.device_name ? html` from <b>${job.device_name}</b>` : '';
        return html`<div class="tl-outcome tl-outcome-info" role="status">${icon('radio-tower')}
            <span>${job.step === 'asking' && job.of
                ? html`Asking repeater <span class="num">${Math.min((+job.done || 0) + 1, job.of)}</span> of <span class="num">${job.of}</span>${from}…`
                : html`Calling for repeaters in reach${from}…`}</span></div>`;
    }

    function outcome() {
        if (running()) return '';
        if (refused) return html`<div class="tl-outcome tl-outcome-bad" role="status">${icon('triangle-alert')}<span>Not asked: ${refused}</span></div>`;
        const errors = (data && data.job && Array.isArray(data.job.errors)) ? data.job.errors : [];
        return errors.map((e) => html`<div class="tl-outcome tl-outcome-bad" role="status">${icon('triangle-alert')}
            <span>${e.device_name ? html`<b>${e.device_name}</b>: ` : ''}${e.error}</span></div>`);
    }

    function repeatersCard() {
        const list = (data && Array.isArray(data.repeaters)) ? data.repeaters : [];
        const asks = (data && Array.isArray(data.asks)) ? data.asks : [];
        const asked = asks.filter((a) => a.asked_at);
        let body;
        if (list.length) {
            body = html`<ul class="tl-rows">${list.map((r) => {
                const says = repeaterSays(r);
                return html`<li class="tl-row">
                    <div class="tl-row-who">${ctx.packets.nodeRef(r.id, r.name || r.id)}${typeof r.snr === 'number'
                        ? html`<span class="faint num" data-tip="How well this station heard it">${r.snr} dB</span>` : ''}</div>
                    <div>${says.chips.map((n) => html`<span class="tl-region">${n}</span>`)}${says.note ? html`<span class="tl-row-note">${says.note}</span>` : ''}</div>
                    <time class="faint num" data-tip="${ctx.time.fmtSmart(r.asked_at)}">${ctx.time.agoLong(r.asked_at)}</time>
                </li>`;
            })}</ul>`;
        } else if (asked.length) {
            body = html`<p class="tl-foot">No repeater answered the call. A repeater answers only when it hears this station's radio directly.</p>`;
        } else {
            body = html`<p class="tl-foot">Nothing has been asked yet.</p>`;
        }
        return html`<section class="card" aria-labelledby="tl-rg-rp">
            <div class="tl-form-head">${icon('radio-tower')}<h3 id="tl-rg-rp">Repeaters in direct reach</h3></div>${body}</section>`;
    }

    function regionsCard() {
        const list = (data && Array.isArray(data.regions)) ? data.regions : [];
        return html`<section class="card" aria-labelledby="tl-rg-names">
            <div class="tl-form-head">${icon('map-pin')}<h3 id="tl-rg-names">Regions</h3></div>
            ${list.length ? html`<ul class="tl-rows">${list.map((r) => html`<li class="tl-row">
                <div><span class="tl-region">${r.name}</span></div>
                <div>${r.repeaters ? html`<span class="num">${r.repeaters}</span> repeater${r.repeaters === 1 ? '' : 's'} in reach pass${r.repeaters === 1 ? 'es' : ''} it on`
                    : html`<span class="faint">No repeater in reach passes it on</span>`}${r.private
                    ? html`<span class="tl-row-note">A private region: its messages cannot be told apart by name</span>` : ''}</div>
                <span class="${r.heard ? 'num' : 'faint num'}" data-tip="Packets sent to it, heard in the last 24 hours">${r.heard || 0} heard</span>
            </li>`)}</ul>` : ''}
            <p class="tl-foot">${heardLine(data && data.heard)}</p>
            ${ctx.isAuthed() ? html`<p class="tl-foot field-hint">To have the station ask on its own, set <span class="tl-code">ask_every_hours</span> under <span class="tl-code">[Regions]</span>
                in <span class="tl-code">config.ini</span>; region names listed there under <span class="tl-code">names</span> are recognised as well.</p>` : ''}
        </section>`;
    }

    function render() {
        if (!host) return;
        if (failed && !data) { setHTML(host, ctx.ui.errorState({ title: 'Could not load regions', text: failed })); return; }
        if (data === null || devices === null) { setHTML(host, html`<div class="tl-narrow">${ctx.ui.skeletonRows(4)}</div>`); return; }
        const keep = host.querySelector('#rg-device');
        const chosen = keep ? keep.value : '';
        setHTML(host, html`<div class="tl-regions">
            <form class="card tl-form" data-regions-form>
                <div class="tl-form-head">${icon('map-pin')}<h3>Regions</h3>${ctx.packets.backendBadge('meshcore')}</div>
                <div class="tl-form-body">
                    <p class="muted">A MeshCore sender can keep a message inside a region. A repeater passes such a message on only when that region is set on it,
                        so a station hears it only through repeaters that have it. Asking makes one short call that no repeater passes on,
                        then has each repeater that answers say which regions it passes on.</p>
                    ${devices.length > 1 ? html`<div class="field">
                        <label for="rg-device">Radio</label>
                        <select class="select" id="rg-device"><option value="">Each MeshCore radio in turn</option>${devices.map((d) => html`<option value="${d.device_id}">${d.device_name || d.device_id}</option>`)}</select>
                    </div>` : ''}
                    ${devices.length ? html`<div class="tl-actions"><button type="submit" class="btn btn-primary" ${running() ? 'disabled' : ''}>${icon('radio-tower')} ${running() ? 'Asking…' : 'Ask nearby repeaters'}</button></div>`
                        : html`<p class="faint">No MeshCore radio is connected, so nothing can be asked now.</p>`}
                    ${progress()}${outcome()}
                </div>
            </form>
            ${repeatersCard()}
            ${regionsCard()}
        </div>`);
        const sel = host.querySelector('#rg-device');
        if (sel && chosen) sel.value = chosen;
    }

    function follow() {
        clearTimeout(timer);
        if (host && running()) timer = setTimeout(() => load(true), POLL_MS);
    }

    async function load(quiet) {
        if (!host) return;
        try {
            const [d, r] = await Promise.all([
                devices === null || !quiet ? ctx.api.get('/meshcore/devices', { stream: 'regions-devices' }) : null,
                ctx.api.get('/api/regions', { stream: 'regions' }),
            ]);
            if (!host) return;
            if (d) devices = Array.isArray(d.devices) ? d.devices : [];
            if (devices === null) devices = [];
            data = r || {};
            failed = '';
            starting = false;
        } catch (e) {
            if (ctx.api.isAbort(e) || !host) return;
            failed = e.message;
            starting = false;
        }
        render();
        follow();
    }

    async function ask() {
        if (running() || !host) return;
        const sel = host.querySelector('#rg-device');
        const device = sel ? sel.value : '';
        if (!(await ctx.requireAuth('Sign in to ask nearby repeaters.'))) return;
        if (!host) return;
        starting = true; refused = ''; render();
        try {
            await ctx.api.post('/meshcore/discover-regions', device ? { device_id: device } : {}, { stream: 'regions-ask' });
        } catch (e) {
            if (ctx.api.isAbort(e)) return;
            starting = false;
            refused = e.status === 429 ? 'transmissions are rate limited. Wait a moment and try again.'
                : e.status === 409 ? 'nearby repeaters are already being asked.' : e.message;
        }
        load(true);
    }

    return {
        mount(el) {
            host = el;
            off = [
                ctx.on(el, 'submit', '[data-regions-form]', (e) => { e.preventDefault(); ask(); }),
                ctx.on(el, 'click', '[data-retry]', () => { data = null; devices = null; failed = ''; render(); load(); }),
                ctx.store.subscribe('auth', () => render()),
            ];
            render(); load();
        },
        onRoute() {},
        unmount() {
            off.forEach((f) => f()); off = []; clearTimeout(timer); host = null;
            ctx.api.cancel('regions'); ctx.api.cancel('regions-devices'); ctx.api.cancel('regions-ask');
        },
    };
}
