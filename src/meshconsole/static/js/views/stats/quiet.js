/* Stats: the "Gone quiet" panel.
 *
 *   /api/quiet[?backend=]   nodes silent for longer than is normal for them, the ones the
 *                           station heard most first; the ones lately heard again; and the
 *                           repeaters still heard that pass far fewer packets on than they did
 *
 * What makes a node quiet is decided by the server (meshconsole.quiet); this only lays it out.
 * Lengths of time are in hours the station was listening. */

const SHOWN = 10; // rows before "Show all"

/** 36 -> "36 h", 312 -> "13 d", 317 -> "13 d 5 h" */
export function fmtHours(hours) {
    const h = Math.round(+hours);
    if (!Number.isFinite(h) || h < 0) return '—';
    if (h < 48) return `${h} h`;
    return h % 24 ? `${Math.floor(h / 24)} d ${h % 24} h` : `${h / 24} d`;
}

/** How a node was usually heard, from its month before the silence. */
export function usually(node) {
    const perDay = +node.hours_a_day || 0;
    const often = perDay >= 1 ? `${perDay >= 10 ? Math.round(perDay) : perDay} h a day` : `${node.days_heard} days in 30`;
    const own = +node.own_hours || 0;
    const relay = +node.relay_hours || 0;
    let how = 'its own packets';
    if (relay && own * 4 <= relay) how = 'passing packets on';
    else if (relay) how = 'its own packets and passing others on';
    return { often, how };
}

/** What a repeater passed on before: 24 -> "in every hour of a day", 19 -> "in at least 19 hours of a day" */
export function passedBefore(hours) {
    const h = Math.round(+hours) || 0;
    return h >= 24 ? 'in every hour of a day' : `in at least ${h} hours of a day`;
}

function when(ctx, stamp) {
    return ctx.html`<span data-tip="${ctx.time.fmtSmart(stamp)}">${ctx.time.agoLong(stamp)}</span>`;
}

function span(ctx, from, to) {
    const a = ctx.time.parseTs(from);
    const b = ctx.time.parseTs(to);
    if (!a || !b) return '';
    const sameDay = a.toDateString() === b.toDateString();
    const day = (d) => d.toLocaleDateString(undefined, { day: 'numeric', month: 'short' });
    return sameDay
        ? `between ${ctx.time.fmtClock(a, false)} and ${ctx.time.fmtClock(b, false)} on ${day(a)}`
        : `between ${ctx.time.fmtClock(a, false)} on ${day(a)} and ${ctx.time.fmtClock(b, false)} on ${day(b)}`;
}

function who(ctx, node, showNet) {
    return ctx.html`<span class="sx-q-who">${ctx.packets.nodeRef(node.id, node.name || '')}${showNet ? ctx.packets.backendBadge(node.network) : ''}</span>`;
}

/** Render the panel into `el`. `quiet` is the /api/quiet answer; `opts.all` shows every row. */
export function renderQuiet(el, quiet, ctx, opts = {}) {
    const { html, setHTML, icon } = ctx;
    const showNet = !opts.net;
    if (quiet.reading) {
        setHTML(el, html`<p class="faint sx-note">Stored traffic is being read to learn what is normal for each node.
            That takes a few minutes the first time; nothing is called quiet until it is done.</p>`);
        return;
    }
    const rows = Array.isArray(quiet.quiet) ? quiet.quiet : [];
    const back = Array.isArray(quiet.back) ? quiet.back : [];
    const days = +quiet.days || 30;
    if (!quiet.judged) {
        setHTML(el, html`<p class="faint sx-note">No node has a pattern to be held to yet. A node needs to have been heard
            on at least 7 days of a month before a silence can be called unusual for it.</p>`);
        return;
    }
    const shown = opts.all ? rows : rows.slice(0, SHOWN);
    const together = (Array.isArray(quiet.together) ? quiet.together : []).map((t) => html`
        <p class="sx-q-together">${icon('triangle-alert')}<span><b>${t.count} of these were last heard ${span(ctx, t.from, t.to)}.</b>
            That many going quiet together usually has one cause: a repeater this station hears them through has stopped
            passing packets on, or the station's own radio is hearing less than it did.</span></p>`);
    const list = rows.length
        ? html`<div class="sx-q-scroll"><table class="table sx-q-table">
            <thead><tr><th>Node</th><th class="sx-q-num">Silent for</th><th class="sx-q-num">Longest silence before</th><th>Usually heard</th><th>Last heard</th></tr></thead>
            <tbody>${shown.map((n) => {
                const u = usually(n);
                const away = +n.unheard_hours - +n.silent_hours;
                return html`<tr>
                    <td>${who(ctx, n, showNet)}</td>
                    <td class="sx-q-num num"><b>${fmtHours(n.silent_hours)}</b>${away >= 2
                        ? html` <span class="faint" data-tip="The station itself was not listening for ${fmtHours(away)} of the time since, which is not counted.">*</span>` : ''}</td>
                    <td class="sx-q-num num">${fmtHours(n.longest_hours)}</td>
                    <td><span class="num">${u.often}</span> <span class="faint">${u.how}</span></td>
                    <td>${when(ctx, n.last_heard)}</td>
                </tr>`;
            })}</tbody></table></div>
            ${rows.length > SHOWN ? html`<p class="sx-q-more"><button type="button" class="btn-link" data-quiet-all>${opts.all
                ? `Show the ${SHOWN} heard most` : `Show all ${rows.length}`}</button></p>` : ''}`
        : html`<p class="faint sx-note">Nothing has gone quiet. Every node with a pattern has been heard within its usual gaps.</p>`;
    const less = Array.isArray(quiet.passing_less) ? quiet.passing_less : [];
    const fewer = less.length
        ? html`<div class="sx-q-less">
            <h3>Still heard, but passing far fewer packets on</h3>
            <ul>${less.map((n) => html`<li>${who(ctx, n, showNet)} <span class="faint">passed packets on in
                <b class="num">${+n.passed_hours || 0}</b> of the last 24 hours; before, ${passedBefore(n.passed_before)}${+n.days > 1
                    ? html`. <span class="num">${+n.days}</span> days now` : ''}. Its own packets still arrive, the last ${when(ctx, n.last_own)}.</span></li>`)}</ul>
        </div>` : '';
    const returned = back.length
        ? html`<div class="sx-q-back">
            <h3>Heard again <span class="faint">in the last two days, after a silence beyond their normal</span></h3>
            <ul>${back.map((n) => html`<li>${who(ctx, n, showNet)} <span class="faint">back ${when(ctx, n.back_at)}, after
                <span class="num">${fmtHours(n.away_hours)}</span> of silence</span></li>`)}</ul>
        </div>` : '';
    setHTML(el, html`
        ${together}
        ${fewer}
        ${list}
        ${returned}
        <p class="faint sx-q-foot">${rows.length} of the ${quiet.judged} nodes with a pattern. A node is listed when it has been silent for more
            than twice its longest silence of the month before, and for 12 hours at least. Hearing a node means a packet of its
            own or a packet it passed on, so a repeater that is relaying is not quiet however rarely it announces itself.
            A node silent for more than ${days} days has gone and is left out, as on the rest of the site.${less.length
                ? ` A repeater is listed as passing fewer packets on when it did so in at least 18 hours of a day through the month before and now does in under a third as many, while packets of its own still arrive.` : ''}</p>`);
}
