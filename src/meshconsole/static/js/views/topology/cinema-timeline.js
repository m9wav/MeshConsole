/* Mesh Cinema timeline: activity histogram (stacked by network) with a draggable
 * playhead. Colours come from CSS classes, so theme switches need no redraw. */

export class Timeline {
    constructor(host, ctx, d3, { onSeek, onScrubStart, onScrubEnd }) {
        this.host = host; this.ctx = ctx; this.d3 = d3;
        this.onSeek = onSeek; this.onScrubStart = onScrubStart; this.onScrubEnd = onScrubEnd;
        this.prep = null; this.cursor = 0; this.w = 0; this.dragging = false;
        this.clipId = `cin-clip-${Math.random().toString(36).slice(2, 8)}`;

        host.classList.add('cin-timeline');
        host.setAttribute('role', 'slider');
        host.setAttribute('tabindex', '0');
        host.setAttribute('aria-label', 'Replay position');
        host.setAttribute('aria-disabled', 'true');

        const svg = d3.select(host).append('svg').attr('class', 'cin-tl-svg').attr('aria-hidden', 'true');
        this.svg = svg;
        svg.append('clipPath').attr('id', this.clipId).append('rect').attr('class', 'cin-tl-clip').attr('x', 0).attr('y', 0);
        this.gBase = svg.append('g').attr('class', 'cin-tl-bars is-ahead');
        this.gPlayed = svg.append('g').attr('class', 'cin-tl-bars is-played').attr('clip-path', `url(#${this.clipId})`);
        this.gAxis = svg.append('g').attr('class', 'cin-tl-axis');
        this.cut = svg.append('line').attr('class', 'cin-tl-cut');
        this.head = svg.append('g').attr('class', 'cin-tl-head');
        this.head.append('line').attr('y1', 0);
        this.head.append('circle').attr('r', 5).attr('cy', 0);

        this.down = (e) => {
            if (!this.prep || e.button > 0) return;
            this.dragging = true;
            host.setPointerCapture(e.pointerId);
            host.classList.add('is-dragging');
            if (this.onScrubStart) this.onScrubStart();
            this.seekTo(e);
            e.preventDefault();
            host.focus({ preventScroll: true });
        };
        this.move = (e) => { if (this.dragging) this.seekTo(e); };
        this.up = (e) => {
            if (!this.dragging) return;
            this.dragging = false;
            host.classList.remove('is-dragging');
            try { host.releasePointerCapture(e.pointerId); } catch (err) { /* already released */ }
            if (this.onScrubEnd) this.onScrubEnd();
        };
        host.addEventListener('pointerdown', this.down);
        host.addEventListener('pointermove', this.move);
        host.addEventListener('pointerup', this.up);
        host.addEventListener('pointercancel', this.up);

        this.ro = new ResizeObserver(() => this.render());
        this.ro.observe(host);
    }

    seekTo(e) {
        const r = this.host.getBoundingClientRect();
        const f = Math.max(0, Math.min(1, (e.clientX - r.left) / Math.max(1, r.width)));
        this.onSeek(this.prep.startMs + f * (this.prep.endMs - this.prep.startMs));
    }

    setData(prep) {
        this.prep = prep;
        this.host.setAttribute('aria-disabled', prep ? 'false' : 'true');
        this.render();
    }

    render() {
        const w = this.host.clientWidth; const h = this.host.clientHeight;
        if (!w || !h) return;
        this.w = w; this.h = h;
        const axisH = 16; const barH = h - axisH - 4; const top = 4;
        this.barTop = top; this.barH = barH;
        this.svg.attr('viewBox', `0 0 ${w} ${h}`).attr('width', w).attr('height', h);
        this.svg.select('.cin-tl-clip').attr('height', h);
        this.head.select('line').attr('y1', top - 2).attr('y2', top + barH);
        this.head.select('circle').attr('cy', top - 1);
        this.gBase.selectAll('*').remove(); this.gPlayed.selectAll('*').remove(); this.gAxis.selectAll('*').remove();
        this.cut.attr('display', 'none');
        if (!this.prep) return;
        const { startMs, endMs, packets, times } = this.prep;
        const span = endMs - startMs;

        const bins = Math.max(24, Math.min(220, Math.floor(w / 5)));
        const mt = new Uint32Array(bins); const mc = new Uint32Array(bins);
        for (let i = 0; i < packets.length; i++) {
            const b = Math.min(bins - 1, Math.max(0, Math.floor(((times[i] - startMs) / span) * bins)));
            if (packets[i].backend === 'meshtastic') mt[b]++; else mc[b]++;
        }
        let max = 1;
        for (let b = 0; b < bins; b++) max = Math.max(max, mt[b] + mc[b]);
        const bw = w / bins; const gap = bw > 3 ? 1 : 0;
        const rows = [];
        for (let b = 0; b < bins; b++) {
            const hc = (mc[b] / max) * barH; const ht = (mt[b] / max) * barH;
            if (mc[b]) rows.push({ x: b * bw, y: top + barH - hc, h: Math.max(1.5, hc), c: 'mc' });
            if (mt[b]) rows.push({ x: b * bw, y: top + barH - hc - Math.max(1.5, ht), h: Math.max(1.5, ht), c: 'mt' });
        }
        for (const g of [this.gBase, this.gPlayed]) {
            g.selectAll('rect').data(rows).join('rect')
                .attr('class', (d) => `cin-tl-bar is-${d.c}`)
                .attr('x', (d) => d.x + gap / 2).attr('width', Math.max(1, bw - gap))
                .attr('y', (d) => d.y).attr('height', (d) => d.h).attr('rx', bw > 4 ? 1 : 0);
        }
        this.gAxis.append('line').attr('class', 'cin-tl-base').attr('x1', 0).attr('x2', w)
            .attr('y1', top + barH + 0.5).attr('y2', top + barH + 0.5);

        const scale = this.d3.scaleTime().domain([new Date(startMs), new Date(endMs)]).range([0, w]);
        const ticks = scale.ticks(Math.max(2, Math.floor(w / 96)));
        const multiDay = span >= 12 * 3600e3;
        const label = (d) => {
            const clock = this.ctx.time.fmtClock(d, span < 20 * 60e3);
            if (!multiDay) return clock;
            return d.getHours() === 0 && d.getMinutes() === 0
                ? d.toLocaleDateString(undefined, { day: 'numeric', month: 'short' }) : clock;
        };
        const tick = this.gAxis.selectAll('g').data(ticks).join('g').attr('transform', (d) => `translate(${scale(d)},0)`);
        tick.append('line').attr('class', 'cin-tl-tick').attr('y1', top + barH).attr('y2', top + barH + 4);
        tick.append('text').attr('class', 'cin-tl-label').attr('y', h - 2)
            .attr('text-anchor', (d) => (scale(d) < 24 ? 'start' : scale(d) > w - 24 ? 'end' : 'middle'))
            .text(label);

        // where a truncated window's data stops
        if (this.prep.truncated && times.length) {
            const x = ((times[times.length - 1] - startMs) / span) * w;
            this.cut.attr('display', null).attr('x1', x).attr('x2', x).attr('y1', top).attr('y2', top + barH);
        }
        this.setCursor(this.cursor || startMs, true);
    }

    setCursor(ms, force = false) {
        this.cursor = ms;
        if (!this.prep || !this.w) return;
        const { startMs, endMs } = this.prep;
        const f = Math.max(0, Math.min(1, (ms - startMs) / (endMs - startMs)));
        const x = Math.round(f * this.w * 2) / 2;
        if (!force && x === this.lastX) return;
        this.lastX = x;
        this.head.attr('transform', `translate(${x},0)`);
        this.svg.select('.cin-tl-clip').attr('width', x);
        const pct = Math.round(f * 100);
        if (pct !== this.lastPct || force) {
            this.lastPct = pct;
            this.host.setAttribute('aria-valuemin', '0');
            this.host.setAttribute('aria-valuemax', '100');
            this.host.setAttribute('aria-valuenow', String(pct));
            this.host.setAttribute('aria-valuetext', this.ctx.time.fmtDateTime(new Date(ms)));
        }
    }

    destroy() {
        this.ro.disconnect();
        this.host.removeEventListener('pointerdown', this.down);
        this.host.removeEventListener('pointermove', this.move);
        this.host.removeEventListener('pointerup', this.up);
        this.host.removeEventListener('pointercancel', this.up);
        this.host.replaceChildren();
    }
}
