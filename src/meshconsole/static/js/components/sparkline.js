/* D3 sparkline card. `points` is [{t: Date, v: number}] (nulls skipped). */
import { html, node } from '../lib/dom.js';
import { loadD3 } from '../lib/libs.js';

export function sparkCard({ label, unit = '', points, digits = 1 }) {
    const clean = (points || []).filter((p) => p && p.t instanceof Date && Number.isFinite(p.v));
    const last = clean.length ? clean[clean.length - 1].v : null;
    const card = node(html`<div class="spark">
        <div class="spark-head"><span class="spark-label">${label}</span>
            <span class="spark-value num">${last === null ? '—' : last.toFixed(digits)}${last === null ? '' : unit}</span></div>
        <svg viewBox="0 0 200 36" preserveAspectRatio="none" role="img" aria-label="${label} trend, ${clean.length} samples"></svg>
    </div>`);
    if (clean.length >= 2) {
        loadD3().then((d3) => {
            const svg = d3.select(card.querySelector('svg'));
            const x = d3.scaleTime().domain(d3.extent(clean, (d) => d.t)).range([1, 199]);
            let [lo, hi] = d3.extent(clean, (d) => d.v);
            if (lo === hi) { lo -= 1; hi += 1; }
            const y = d3.scaleLinear().domain([lo, hi]).range([33, 3]);
            const line = d3.line().x((d) => x(d.t)).y((d) => y(d.v)).curve(d3.curveMonotoneX);
            const area = d3.area().x((d) => x(d.t)).y0(36).y1((d) => y(d.v)).curve(d3.curveMonotoneX);
            svg.append('path').attr('class', 'spark-area').attr('d', area(clean));
            svg.append('path').attr('class', 'spark-line').attr('d', line(clean));
        }).catch(() => { /* chart is decorative; the value is already shown */ });
    }
    return card;
}
