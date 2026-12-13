/* Tools → Regions.
 *
 * A MeshCore sender can keep a message inside a region; a repeater passes it on
 * only when that region is set on it.  The station asks the repeaters it reaches
 * directly which regions they pass on, and this panel shows what they said next
 * to what was actually heard: the regions, busiest first, the channels heard in
 * each, and the messages themselves. */

const POLL_MS = 2000;          // while a round of asking is under way
const REFRESH_MS = 60000;      // otherwise
const SHOWN = 30;              // messages listed before "Show all"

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

/** A number of hours in words: "24 hours", "7 days". */
export function spanWords(hours) {
    const h = +hours || 24;
    return h >= 48 && h % 24 === 0 ? `${h / 24} days` : `${h} hour${h === 1 ? '' : 's'}`;
}

/** The line under the regions: how much was heard. */
export function heardLine(heard) {
    const h = heard || {};
    const span = spanWords(h.hours);
    const n = +h.scoped || 0;
    if (!n) return `Nothing sent to a region was heard in the last ${span}.`;
    const unnamed = +h.unnamed || 0;
    const lead = `${n} packet${n === 1 ? '' : 's'} sent to a region ${n === 1 ? 'was' : 'were'} heard in the last ${span}`;
    if (!unnamed) return `${lead}.`;
    return `${lead}, ${unnamed === n ? (n === 1 ? 'to' : 'all to') : `${unnamed} of them to`} a region this station does not know the name of.`;
}

/** What a message says, without the sender's name it begins with. */
export function messageText(m) {
    const text = String((m && m.message) ?? '');
    const who = String((m && m.from_id) ?? '');
    return who && text.startsWith(`${who}: `) ? text.slice(who.length + 2) : text;
}

/** How many of the messages were sent to each region, busiest first: [[name, count], …]
 *  ('' stands for a region the station cannot name). */
export function regionCounts(messages) {
    const counts = new Map();
    (messages || []).forEach((m) => { const k = m.region || ''; counts.set(k, (counts.get(k) || 0) + 1); });
    return [...counts].sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]));
}

export function createRegions(ctx) {
    const { html, icon, setHTML } = ctx;
    let host; let off = []; let devices = null; let data = null; let failed = ''; let starting = false; let refused = ''; let timer = 0;
    let only = null;       // the region whose messages are listed; null for all
    let more = false;      // whether every message is listed
    let drawn = '';

    const running = () => starting || !!(data && data.job && data.job.running);
    const chatHref = (channel) => `#/chat?channel=${encodeURIComponent(channel)}&backend=meshcore`;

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
            body = html`<ul class="rg-rows">${list.map((r) => {
                const says = repeaterSays(r);
                return html`<li class="rg-row">
                    <div class="rg-who">${ctx.packets.nodeRef(r.id, r.name || r.id)}${typeof r.snr === 'number'
                        ? html`<span class="faint num" data-tip="How well this station heard it">${r.snr} dB</span>` : ''}</div>
                    <div>${says.chips.map((n) => html`<span class="tl-region">${n}</span>`)}${says.note ? html`<span class="rg-note">${says.note}</span>` : ''}</div>
                    <time class="faint num" data-tip="${ctx.time.fmtSmart(r.asked_at)}">${ctx.time.agoLong(r.asked_at)}</time>
                </li>`;
            })}</ul>`;
        } else if (asked.length) {
            // A round that failed says why; that is not "nobody answered".
            const failed = asked.filter((a) => a.note);
            body = failed.length
                ? html`${failed.map((a) => html`<p class="tl-foot">${a.device_name ? html`<b>${a.device_name}</b>: ` : ''}${a.note}.</p>`)}`
                : html`<p class="tl-foot">No repeater answered the call. A repeater answers only when it hears this station's radio directly.</p>`;
        } else {
            body = html`<p class="tl-foot">Nothing has been asked yet.</p>`;
        }
        return html`<section class="card" aria-labelledby="tl-rg-rp">
            <div class="tl-form-head">${icon('radio-tower')}<h3 id="tl-rg-rp">Repeaters in direct reach</h3></div>${body}</section>`;
    }

    /** The channels heard in a region, each a way into its chat. */
    function channels(r) {
        const list = Array.isArray(r.channels) ? r.channels : [];
        const unread = +r.unread || 0;
        if (!list.length && !unread) return '';
        return html`<div class="rg-chans">${list.map((c) => html`<a class="rg-chan" href="${chatHref(c.name)}"
                data-tip="${c.count} message${c.count === 1 ? '' : 's'} sent to this region on ${c.name}">${c.name}<span class="num">${c.count}</span></a>`)}${unread
            ? html`<span class="rg-note" data-tip="Packets of another kind, or messages on channels this station cannot read">${list.length ? 'and ' : ''}<span class="num">${unread}</span> it could not read</span>` : ''}</div>`;
    }

    function heardCell(r, span) {
        const n = +r.heard || 0;
        return html`<div class="rg-heard"><span class="${n ? 'num' : 'faint num'}" data-tip="Packets sent to it, heard in the last ${span}">${n} heard</span>${r.last_heard
            ? html`<time class="faint num" data-tip="${ctx.time.fmtSmart(r.last_heard)}">${ctx.time.agoLong(r.last_heard)}</time>` : ''}</div>`;
    }

    function regionsCard() {
        const list = (data && Array.isArray(data.regions)) ? data.regions : [];
        const span = spanWords(data && data.heard && data.heard.hours);
        const unnamed = (data && data.unnamed && +data.unnamed.heard) ? data.unnamed : null;
        return html`<section class="card" aria-labelledby="tl-rg-names">
            <div class="tl-form-head">${icon('map-pin')}<h3 id="tl-rg-names">Regions</h3></div>
            ${list.length || unnamed ? html`<ul class="rg-rows">${list.map((r) => html`<li class="rg-row">
                <div><span class="tl-region">${r.name}</span></div>
                <div>${r.repeaters ? html`<span class="num">${r.repeaters}</span> repeater${r.repeaters === 1 ? '' : 's'} in reach pass${r.repeaters === 1 ? 'es' : ''} it on`
                    : html`<span class="faint">No repeater in reach passes it on</span>`}${r.private
                    ? html`<span class="rg-note">A private region: its messages cannot be told apart by name</span>` : ''}${channels(r)}</div>
                ${heardCell(r, span)}
            </li>`)}${unnamed ? html`<li class="rg-row">
                <div><span class="tl-region rg-unnamed">not named</span></div>
                <div><span class="faint">Sent to a region this station does not know the name of</span>${channels(unnamed)}</div>
                ${heardCell(unnamed, span)}
            </li>` : ''}</ul>` : ''}
            <p class="tl-foot">${heardLine(data && data.heard)}</p>
            ${ctx.isAuthed() ? html`<p class="tl-foot field-hint">The station asks by itself once a day. <span class="tl-code">ask_every_hours</span> under <span class="tl-code">[Regions]</span>
                in <span class="tl-code">config.ini</span> changes how often, and <span class="tl-code">0</span> stops it; region names listed there under <span class="tl-code">names</span> are recognised as well.</p>` : ''}
        </section>`;
    }

    function messagesCard() {
        const all = (data && Array.isArray(data.messages)) ? data.messages : [];
        if (!all.length) return '';
        const counts = regionCounts(all);
        if (only !== null && !counts.some(([name]) => name === only)) only = null;
        const list = only === null ? all : all.filter((m) => (m.region || '') === only);
        const shown = more ? list : list.slice(0, SHOWN);
        return html`<section class="card" aria-labelledby="tl-rg-msgs">
            <div class="tl-form-head">${icon('messages-square')}<h3 id="tl-rg-msgs">Sent to a region</h3></div>
            ${counts.length > 1 ? html`<div class="rg-filter" role="group" aria-label="Show messages sent to">
                <button type="button" class="rg-pick" data-region-pick="*" aria-pressed="${only === null ? 'true' : 'false'}">All<span class="num">${all.length}</span></button>
                ${counts.map(([name, n]) => html`<button type="button" class="rg-pick" data-region-pick="${name}"
                    aria-pressed="${only === name ? 'true' : 'false'}">${name || 'not named'}<span class="num">${n}</span></button>`)}
            </div>` : ''}
            <ul class="rg-msgs">${shown.map((m) => {
                const hops = typeof m.hops === 'number' ? (m.hops === 0 ? 'direct' : `${m.hops} hop${m.hops === 1 ? '' : 's'}`) : '';
                return html`<li class="rg-msg">
                    <div class="rg-msg-head">${ctx.packets.senderRef(m.from_id, { cls: 'rg-msg-who' })}
                        <span class="${m.region ? 'tl-region' : 'tl-region rg-unnamed'}">${m.region || 'not named'}</span>
                        <a class="rg-chan" href="${chatHref(m.channel)}">${m.channel}</a>
                        ${m.packet_id ? html`<button type="button" class="rg-msg-how faint num" data-msg-packet="${m.packet_id}"
                            data-tip="How this message got here">${icon('route')}${hops}</button>` : ''}
                        <time class="faint num" data-tip="${ctx.time.fmtSmart(m.timestamp)}">${ctx.time.fmtList(m.timestamp)}</time></div>
                    <div class="rg-msg-text">${messageText(m)}</div>
                </li>`;
            })}</ul>
            ${list.length > shown.length ? html`<p class="tl-foot"><button type="button" class="btn btn-ghost btn-sm" data-region-more>Show all ${list.length}</button></p>` : ''}
        </section>`;
    }

    function render() {
        if (!host) return;
        if (failed && !data) { setHTML(host, ctx.ui.errorState({ title: 'Could not load regions', text: failed })); return; }
        if (data === null || devices === null) { setHTML(host, html`<div class="tl-narrow">${ctx.ui.skeletonRows(4)}</div>`); return; }
        const keep = host.querySelector('#rg-device');
        const chosen = keep ? keep.value : '';
        setHTML(host, html`<div class="tl-regions">
            ${regionsCard()}
            ${messagesCard()}
            ${repeatersCard()}
            <form class="card tl-form" data-regions-form>
                <div class="tl-form-head">${icon('radio-tower')}<h3>Ask now</h3>${ctx.packets.backendBadge('meshcore')}</div>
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
        </div>`);
        const sel = host.querySelector('#rg-device');
        if (sel && chosen) sel.value = chosen;
    }

    function follow() {
        clearTimeout(timer);
        if (host) timer = setTimeout(() => load(true), running() ? POLL_MS : REFRESH_MS);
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
        // Drawn again only when something changed, so a quiet page stays still.
        const now = JSON.stringify([data, devices, failed, refused]);
        if (now !== drawn) { drawn = now; render(); }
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
        drawn = '';
        load(true);
    }

    /** Open the packet a message came in: its panel shows the way it took. */
    async function openMessage(id) {
        try {
            const d = await ctx.api.get(`/api/packet/${encodeURIComponent(id)}`, { stream: 'regions-packet' });
            if (d && d.packet) ctx.openPacket(d.packet);
        } catch (e) {
            if (!ctx.api.isAbort(e)) ctx.toast.warn(e.message, { title: 'Could not open this message' });
        }
    }

    return {
        mount(el) {
            host = el;
            off = [
                ctx.on(el, 'submit', '[data-regions-form]', (e) => { e.preventDefault(); ask(); }),
                ctx.on(el, 'click', '[data-retry]', () => { data = null; devices = null; failed = ''; drawn = ''; render(); load(); }),
                ctx.on(el, 'click', '[data-region-pick]', (e, btn) => {
                    const pick = btn.getAttribute('data-region-pick');
                    only = pick === '*' ? null : pick;
                    more = false;
                    render();
                }),
                ctx.on(el, 'click', '[data-region-more]', () => { more = true; render(); }),
                ctx.on(el, 'click', '[data-msg-packet]', (e, btn) => openMessage(btn.getAttribute('data-msg-packet'))),
                ctx.store.subscribe('auth', () => render()),
            ];
            render(); load();
        },
        onRoute() {},
        unmount() {
            off.forEach((f) => f()); off = []; clearTimeout(timer); host = null; drawn = '';
            ctx.api.cancel('regions'); ctx.api.cancel('regions-devices'); ctx.api.cancel('regions-ask'); ctx.api.cancel('regions-packet');
        },
    };
}
