/* Packets-per-hour chart: bars for packets, a narrower inner bar for text
 * messages (width, not just colour, tells them apart). Pointer and keyboard
 * (←/→, Home/End) move a cursor; the readout shows exact values. Returns a
 * cleanup function. */

const M = { top: 30, right: 12, bottom: 34, left: 44 };

export function drawActivity(d3, host, pts, ctx) {
    const { time, html, setHTML } = ctx;
    const width = Math.max(280, Math.round(host.clientWidth || 600));
    const narrow = width < 520;
    const height = narrow ? 210 : 250;
    const iw = width - M.left - M.right;
    const ih = height - M.top - M.bottom;

    if (!pts.length) {
        setHTML(host, html`<p class="faint sx-note">No hourly data yet.</p>`);
        return () => {};
    }
    const total = pts.reduce((a, p) => a + p.packets, 0);
    const totalMsg = pts.reduce((a, p) => a + p.messages, 0);
    const peak = pts.reduce((a, p) => (p.packets > a.packets ? p : a), pts[0]);
    const hourLabel = (d) => time.fmtClock(d, false);
    const dayLabel = (d) => {
        const n = new Date();
        if (d.toDateString() === n.toDateString()) return 'Today';
        if (d.toDateString() === new Date(n.getTime() - 86400000).toDateString()) return 'Yesterday';
        return d.toLocaleDateString(undefined, { day: 'numeric', month: 'short' });
    };
    const span = (p) => `${hourLabel(p.t)}–${hourLabel(new Date(p.t.getTime() + 3600000))}`;

    setHTML(host, html`
        <div class="sx-legend">
            <span class="sx-legend-item"><span class="sx-key sx-key-packets" aria-hidden="true"></span>Packets <b class="num">${total.toLocaleString()}</b></span>
            <span class="sx-legend-item"><span class="sx-key sx-key-messages" aria-hidden="true"></span>of which text messages <b class="num">${totalMsg.toLocaleString()}</b></span>
            <span class="sx-legend-item sx-legend-peak">Peak <b class="num">${peak.packets.toLocaleString()}</b> at ${hourLabel(peak.t)}</span>
        </div>
        <div class="sx-chart-wrap">
            <svg class="sx-chart" width="${width}" height="${height}" viewBox="0 0 ${width} ${height}" tabindex="0" role="application"
                aria-label="Packets per hour over the last 24 hours. Use left and right arrow keys to read each hour."></svg>
            <div class="sx-readout num" data-readout aria-live="polite"></div>
        </div>
        <table class="sr-only">
            <caption>Packets and text messages per hour, last 24 hours</caption>
            <thead><tr><th scope="col">Hour</th><th scope="col">Packets</th><th scope="col">Messages</th></tr></thead>
            <tbody>${pts.map((p) => html`<tr><th scope="row">${time.fmtSmart(p.t)}</th><td>${p.packets}</td><td>${p.messages}</td></tr>`)}</tbody>
        </table>`);

    const svgEl = host.querySelector('svg');
    const readout = host.querySelector('[data-readout]');
    const svg = d3.select(svgEl);
    const g = svg.append('g').attr('transform', `translate(${M.left},${M.top})`);

    const x = d3.scaleBand().domain(pts.map((_, i) => i)).range([0, iw]).paddingInner(0.22).paddingOuter(0.1);
    const yMax = Math.max(4, d3.max(pts, (p) => p.packets) || 0);
    const y = d3.scaleLinear().domain([0, yMax]).nice(4).range([ih, 0]);

    // y grid + labels
    const ticks = y.ticks(4);
    g.append('g').attr('class', 'sx-grid').selectAll('line').data(ticks).join('line')
        .attr('x1', 0).attr('x2', iw).attr('y1', (d) => Math.round(y(d)) + 0.5).attr('y2', (d) => Math.round(y(d)) + 0.5);
    g.append('g').attr('class', 'sx-axis').selectAll('text').data(ticks).join('text')
        .attr('x', -8).attr('y', (d) => y(d)).attr('dy', '0.32em').attr('text-anchor', 'end')
        .text((d) => d3.format('~s')(d));
    g.append('text').attr('class', 'sx-axis-title').attr('x', -M.left + 2).attr('y', -16).text('packets / hour');

    // x labels: every 3 h (6 h when narrow), aligned to clock hours
    const step = narrow ? 6 : 3;
    const xt = pts.map((p, i) => ({ p, i })).filter(({ p }) => p.t.getHours() % step === 0);
    const xAxis = g.append('g').attr('class', 'sx-axis').attr('transform', `translate(0,${ih})`);
    xAxis.selectAll('text.h').data(xt).join('text').attr('class', 'h')
        .attr('x', ({ i }) => x(i) + x.bandwidth() / 2).attr('y', 16).attr('text-anchor', 'middle')
        .text(({ p }) => hourLabel(p.t));
    xAxis.selectAll('text.d').data(xt.filter(({ p }) => p.t.getHours() === 0)).join('text').attr('class', 'd')
        .attr('x', ({ i }) => x(i) + x.bandwidth() / 2).attr('y', 29).attr('text-anchor', 'middle')
        .text(({ p }) => p.t.toLocaleDateString(undefined, { day: 'numeric', month: 'short' }));
    xAxis.selectAll('line').data(xt).join('line').attr('class', 'sx-tick')
        .attr('x1', ({ i }) => x(i) + x.bandwidth() / 2).attr('x2', ({ i }) => x(i) + x.bandwidth() / 2).attr('y1', 0).attr('y2', 4);
    g.append('line').attr('class', 'sx-baseline').attr('x1', 0).attr('x2', iw).attr('y1', ih + 0.5).attr('y2', ih + 0.5);

    // bars
    const bw = x.bandwidth();
    const r = Math.min(3, bw / 3);
    const bar = (v) => Math.max(v > 0 ? 1.5 : 0, ih - y(v));
    g.append('g').selectAll('rect').data(pts).join('rect')
        .attr('class', (p) => `sx-bar${p.partial ? ' sx-bar-partial' : ''}`)
        .attr('x', (_, i) => x(i)).attr('width', bw).attr('rx', r)
        .attr('y', (p) => ih - bar(p.packets)).attr('height', (p) => bar(p.packets));
    const mw = Math.max(2, bw * 0.42);
    g.append('g').selectAll('rect').data(pts).join('rect')
        .attr('class', 'sx-bar-msg')
        .attr('x', (_, i) => x(i) + (bw - mw) / 2).attr('width', mw).attr('rx', Math.min(2, mw / 3))
        .attr('y', (p) => ih - bar(p.messages)).attr('height', (p) => bar(p.messages));

    // direct label on the peak so the scale is readable without hovering
    const pi = pts.indexOf(peak);
    if (peak.packets > 0) {
        g.append('text').attr('class', 'sx-peak').attr('text-anchor', pi < 2 ? 'start' : pi > pts.length - 3 ? 'end' : 'middle')
            .attr('x', x(pi) + bw / 2).attr('y', y(peak.packets) - 5).text(peak.packets.toLocaleString());
    }
    // "now" marker on the in-progress hour
    const li = pts.length - 1;
    if (pts[li].partial) {
        xAxis.append('text').attr('class', 'sx-now').attr('text-anchor', 'end').attr('x', iw).attr('y', 29).text('now ▲');
    }

    // cursor
    const cursor = g.append('rect').attr('class', 'sx-cursor').attr('y', 0).attr('height', ih).attr('width', x.step()).attr('visibility', 'hidden');
    let active = -1;
    const show = (i) => {
        if (i < 0 || i >= pts.length) { hide(); return; }
        active = i;
        const p = pts[i];
        cursor.attr('visibility', 'visible').attr('x', x(i) - (x.step() - bw) / 2);
        readout.textContent = `${dayLabel(p.t)} ${span(p)} · ${p.packets.toLocaleString()} packets · ${p.messages.toLocaleString()} messages${p.partial ? ' (hour in progress)' : ''}`;
        readout.dataset.on = '1';
    };
    function hide() {
        active = -1;
        cursor.attr('visibility', 'hidden');
        const last = pts.filter((p) => !p.partial).slice(-1)[0];
        readout.textContent = last ? `Last full hour ${span(last)} · ${last.packets.toLocaleString()} packets · ${last.messages.toLocaleString()} messages` : '';
        readout.dataset.on = '0';
    }
    const indexAt = (evt) => {
        const [mx] = d3.pointer(evt, g.node());
        return Math.max(0, Math.min(pts.length - 1, Math.floor((mx / iw) * pts.length)));
    };
    const onMove = (evt) => show(indexAt(evt));
    const onLeave = () => { if (document.activeElement !== svgEl) hide(); };
    const onKey = (evt) => {
        let i = active;
        if (evt.key === 'ArrowRight') i = active < 0 ? pts.length - 1 : Math.min(pts.length - 1, active + 1);
        else if (evt.key === 'ArrowLeft') i = active < 0 ? pts.length - 1 : Math.max(0, active - 1);
        else if (evt.key === 'Home') i = 0;
        else if (evt.key === 'End') i = pts.length - 1;
        else if (evt.key === 'Escape') { hide(); return; }
        else return;
        evt.preventDefault();
        show(i);
    };
    const onFocus = () => { if (active < 0) show(pts.length - 1); };
    const onBlur = () => hide();
    svgEl.addEventListener('pointermove', onMove);
    svgEl.addEventListener('pointerdown', onMove);
    svgEl.addEventListener('pointerleave', onLeave);
    svgEl.addEventListener('keydown', onKey);
    svgEl.addEventListener('focus', onFocus);
    svgEl.addEventListener('blur', onBlur);
    hide();

    return () => {
        svgEl.removeEventListener('pointermove', onMove);
        svgEl.removeEventListener('pointerdown', onMove);
        svgEl.removeEventListener('pointerleave', onLeave);
        svgEl.removeEventListener('keydown', onKey);
        svgEl.removeEventListener('focus', onFocus);
        svgEl.removeEventListener('blur', onBlur);
    };
}
