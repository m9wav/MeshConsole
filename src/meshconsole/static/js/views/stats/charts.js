/* Small chart helpers for the Stats view. Colours come from CSS classes that
 * use the design tokens, so a theme change needs no re-read of values. */

/** Tile sparkline into an existing <svg viewBox="0 0 120 28">. points: [{t, v}] */
export function drawSpark(d3, svgEl, points) {
    const pts = points.filter((p) => p.t instanceof Date && Number.isFinite(p.v));
    const svg = d3.select(svgEl);
    svg.selectAll('*').remove();
    if (pts.length < 2) return;
    const x = d3.scaleTime().domain(d3.extent(pts, (d) => d.t)).range([1, 119]);
    const hi = d3.max(pts, (d) => d.v) || 1;
    const y = d3.scaleLinear().domain([0, hi]).range([26, 3]);
    const line = d3.line().x((d) => x(d.t)).y((d) => y(d.v)).curve(d3.curveMonotoneX);
    const area = d3.area().x((d) => x(d.t)).y0(28).y1((d) => y(d.v)).curve(d3.curveMonotoneX);
    svg.append('path').attr('class', 'sx-spark-area').attr('d', area(pts));
    svg.append('path').attr('class', 'sx-spark-line').attr('d', line(pts));
    const last = pts[pts.length - 1];
    svg.append('circle').attr('class', 'sx-spark-dot').attr('cx', x(last.t)).attr('cy', y(last.v)).attr('r', 2);
}

/** Ranked horizontal bars: one row per packet type with label, bar, count and share. */
export function typeRows(host, portUsage, ctx) {
    const { html, setHTML, icon } = ctx;
    // The two backends name the same kind of traffic differently (TEXT_MESSAGE / TEXT_MESSAGE_APP):
    // merge by display label so the ranking reads by meaning.
    const merged = new Map();
    for (const [port, count] of Object.entries(portUsage)) {
        const n = +count || 0;
        if (!n) continue;
        const t = ctx.packets.packetType(port);
        const cur = merged.get(t.label) || { label: t.label, icon: t.icon, count: 0, ports: [] };
        cur.count += n;
        cur.ports.push(port);
        merged.set(t.label, cur);
    }
    const rows = Array.from(merged.values()).sort((a, b) => b.count - a.count);
    if (!rows.length) {
        setHTML(host, html`<p class="faint sx-note">No packets logged yet.</p>`);
        return;
    }
    const total = rows.reduce((a, r) => a + r.count, 0);
    const max = rows[0].count;
    setHTML(host, html`<ol class="sx-type-list">${rows.map((r) => html`<li class="sx-type" data-tip="${r.ports.join(' + ')}">
        <span class="sx-type-name">${icon(r.icon)}<span class="truncate">${r.label}</span></span>
        <span class="sx-type-track" aria-hidden="true"><span class="sx-type-fill" style="width:${Math.max(0.6, (r.count / max) * 100).toFixed(2)}%"></span></span>
        <span class="sx-type-count num">${r.count.toLocaleString()}</span>
        <span class="sx-type-pct num">${((r.count / total) * 100).toFixed(1)}%</span>
    </li>`)}</ol>`);
}

/** One stacked bar: Meshtastic vs MeshCore share. rows: [{cls:'mt'|'mc', packets}] */
export function splitBar(d3, host, rows) {
    const total = rows.reduce((a, r) => a + r.packets, 0);
    const sel = d3.select(host);
    sel.selectAll('*').remove();
    if (!total) { sel.append('span').attr('class', 'sx-seg sx-seg-empty'); return; }
    sel.selectAll('span').data(rows.filter((r) => r.packets > 0)).join('span')
        .attr('class', (r) => `sx-seg sx-seg-${r.cls}`)
        .style('flex-grow', (r) => r.packets)
        .append('span').attr('class', 'sx-seg-label num')
        .text((r) => `${r.cls === 'mt' ? 'MT' : 'MC'} ${((r.packets / total) * 100).toFixed(0)}%`);
}
