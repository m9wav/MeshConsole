/* Mesh Cinema stage: a Leaflet base map with two canvases on top.
 *   nodes canvas — every known node as a dim dot (redrawn only when the map moves)
 *   fx canvas    — heard nodes, packet arcs and ripples (redrawn per animation frame)
 * Geometry is kept in normalised web-mercator, so a frame is plain arithmetic:
 * one latLngToContainerPoint() call gives the transform for everything. */

const MAX_ARCS = 96;
const MAX_RIPPLES = 160;
const FADE_MS = 1100;
const RIPPLE_MS = 900;
const GLOW_MS = 1400;

export class Stage {
    constructor(host, ctx, L, { onNeedFrame, onUserMove }) {
        this.ctx = ctx; this.L = L; this.host = host;
        this.onNeedFrame = onNeedFrame || (() => {});
        this.prep = null;
        this.arcs = []; this.ripples = [];
        this.heard = 0;
        this.touchAt = new Float64Array(0);
        this.reduced = false;
        this.dead = false;
        this.nodesDirty = true;
        this.hover = -1;

        const mapEl = document.createElement('div'); mapEl.className = 'cin-map';
        this.nodeCanvas = document.createElement('canvas'); this.nodeCanvas.className = 'cin-layer cin-layer-nodes';
        this.fxCanvas = document.createElement('canvas'); this.fxCanvas.className = 'cin-layer cin-layer-fx';
        this.tip = document.createElement('div'); this.tip.className = 'cin-tip'; this.tip.hidden = true;
        for (const c of [this.nodeCanvas, this.fxCanvas]) c.setAttribute('aria-hidden', 'true');
        host.append(mapEl, this.nodeCanvas, this.fxCanvas, this.tip);

        this.map = L.map(mapEl, {
            zoomControl: true, attributionControl: true, preferCanvas: true, keyboard: false,
            zoomSnap: 0.5, worldCopyJump: false, minZoom: 3,
        }).setView([52.6, -2.2], 6);
        ctx.addBaseLayer(L, this.map);

        this.readTokens();
        this.map.on('move zoom viewreset resize', () => { this.nodesDirty = true; this.onNeedFrame(); });
        this.map.on('zoomstart', () => host.classList.add('is-zooming'));
        this.map.on('zoomend', () => { host.classList.remove('is-zooming'); this.nodesDirty = true; this.onNeedFrame(); });
        this.map.on('dragstart zoomstart', (e) => { if (onUserMove && e.type === 'dragstart') onUserMove(); });
        this.map.on('mousemove', (e) => this.pick(e.containerPoint, false));
        this.map.on('mouseout', () => this.setHover(-1));
        this.map.on('click', (e) => {
            const i = this.nearest(e.containerPoint, 14);
            if (i >= 0 && this.prep.nodes[i].id) ctx.openNode(this.prep.nodes[i].id, this.prep.nodes[i].name);
        });

        this.ro = new ResizeObserver(() => this.resize());
        this.ro.observe(host);
        this.resize();
    }

    readTokens() {
        const t = this.ctx.tokens();
        this.col = {
            meshtastic: t.mt || '#2dd4bf', meshcore: t.mc || '#8ea2ff',
            dim: t.text3 || '#8a96a8', core: t.theme === 'light' ? '#ffffff' : '#f8fafc',
            ring: t.theme === 'light' ? 'rgba(255,255,255,0.9)' : 'rgba(8,10,14,0.85)',
            light: t.theme === 'light',
        };
        this.nodesDirty = true;
    }

    resize() {
        if (this.dead) return;
        const w = this.host.clientWidth; const h = this.host.clientHeight;
        if (!w || !h) return;
        const dpr = Math.min(window.devicePixelRatio || 1, 2);
        this.w = w; this.h = h; this.dpr = dpr;
        for (const c of [this.nodeCanvas, this.fxCanvas]) {
            c.width = Math.round(w * dpr); c.height = Math.round(h * dpr);
        }
        this.map.invalidateSize({ pan: false });
        this.nodesDirty = true;
        this.onNeedFrame();
    }

    setData(prep) {
        this.prep = prep;
        this.touchAt = new Float64Array(prep.nodes.length);
        this.arcs = []; this.ripples = [];
        this.heard = 0;
        this.nodesDirty = true;
        this.setHover(-1);
        this.onNeedFrame();
    }

    setHeard(count) { this.heard = count; }
    clearFx() { this.arcs = []; this.ripples = []; if (this.touchAt.length) this.touchAt.fill(0); }
    get active() { return this.arcs.length > 0 || this.ripples.length > 0 || this.glowUntil > performance.now(); }

    fit(bounds) {
        if (!bounds) return;
        const pad = this.w < 600 ? [24, 24] : [90, 90];
        this.map.fitBounds(bounds, { padding: pad, maxZoom: 11, animate: false });
        this.nodesDirty = true;
        this.onNeedFrame();
    }

    /** Fire a packet. `age` (ms) lets a scrub show it part-way through its life. */
    spawn(p, now, age = 0, visual = true) {
        for (const ni of p.touch) this.touchAt[ni] = now - age;
        this.glowUntil = now + GLOW_MS;
        if (!visual || !p.mx) return;
        const n = p.mx.length;
        if (n > 1) {
            // busy scenes get quicker strokes so the picture stays readable
            const busy = this.arcs.length > 48 ? 0.6 : 1;
            const travel = this.reduced ? 0 : Math.min(2400, 520 + 200 * (n - 1)) * busy;
            if (age < travel + FADE_MS) {
                if (this.arcs.length >= MAX_ARCS) this.arcs.shift();
                this.arcs.push({ p, start: now - age, travel, hold: this.reduced ? 900 : 0 });
            }
        }
        if (!this.reduced && age < RIPPLE_MS) {
            if (this.ripples.length >= MAX_RIPPLES) this.ripples.shift();
            this.ripples.push({ mx: p.mx[0], my: p.my[0], start: now - age, backend: p.backend });
        }
    }

    transform() {
        const p0 = this.map.latLngToContainerPoint([0, 0]);
        const scale = 256 * Math.pow(2, this.map.getZoom());
        this.tx = p0.x - 0.5 * scale; this.ty = p0.y - 0.5 * scale; this.ts = scale;
    }

    drawNodes() {
        const g = this.nodeCanvas.getContext('2d');
        g.setTransform(this.dpr, 0, 0, this.dpr, 0, 0);
        g.clearRect(0, 0, this.w, this.h);
        this.nodesDirty = false;
        if (!this.prep) return;
        const z = this.map.getZoom();
        const r = z >= 10 ? 2.6 : z >= 8 ? 2 : 1.5;
        g.fillStyle = this.col.dim;
        g.globalAlpha = this.col.light ? 0.5 : 0.42;
        g.beginPath();
        const { nodes } = this.prep; const { tx, ty, ts, w, h } = this;
        for (let i = 0; i < nodes.length; i++) {
            const x = tx + nodes[i].mx * ts; const y = ty + nodes[i].my * ts;
            if (x < -4 || y < -4 || x > w + 4 || y > h + 4) continue;
            g.moveTo(x + r, y); g.arc(x, y, r, 0, 6.2832);
        }
        g.fill();
        g.globalAlpha = 1;
    }

    /** Draw one frame. Returns true while something is still animating. */
    draw(now) {
        if (this.dead || !this.w) return false;
        this.transform();
        if (this.nodesDirty) this.drawNodes();
        const g = this.fxCanvas.getContext('2d');
        g.setTransform(this.dpr, 0, 0, this.dpr, 0, 0);
        g.clearRect(0, 0, this.w, this.h);
        if (!this.prep) return false;
        const { tx, ty, ts, w, h, col } = this;
        const { nodes, heardOrder } = this.prep;

        // heard nodes (prefix of the first-heard ordering) + recent-activity glow
        let glowing = false;
        const hot = this.hot || (this.hot = []);
        hot.length = 0;
        for (let pass = 0; pass < 2; pass++) {
            const backend = pass ? 'meshcore' : 'meshtastic';
            g.fillStyle = col[backend];
            g.globalAlpha = 0.95;
            g.beginPath();
            for (let k = 0; k < this.heard; k++) {
                const i = heardOrder[k]; const n = nodes[i];
                if (n.backend !== backend) continue;
                const x = tx + n.mx * ts; const y = ty + n.my * ts;
                if (x < -30 || y < -30 || x > w + 30 || y > h + 30) continue;
                g.moveTo(x + 3.2, y); g.arc(x, y, 3.2, 0, 6.2832);
                const at = this.touchAt[i];
                if (at && now - at < GLOW_MS) hot.push(x, y, 1 - (now - at) / GLOW_MS);
            }
            g.fill();
            for (let q = 0; q < hot.length; q += 3) {
                g.globalAlpha = 0.3 * hot[q + 2];
                g.beginPath(); g.arc(hot[q], hot[q + 1], 4.5 + 9 * hot[q + 2], 0, 6.2832); g.fill();
            }
            if (hot.length) glowing = true;
            hot.length = 0;
        }
        g.globalAlpha = 1;

        // ripples
        let keep = 0;
        g.lineWidth = 1.5;
        for (let k = 0; k < this.ripples.length; k++) {
            const rp = this.ripples[k]; const e = (now - rp.start) / RIPPLE_MS;
            if (e >= 1) continue;
            this.ripples[keep++] = rp;
            const x = tx + rp.mx * ts; const y = ty + rp.my * ts;
            if (x < -40 || y < -40 || x > w + 40 || y > h + 40) continue;
            g.globalAlpha = 0.75 * (1 - e) * (1 - e);
            g.strokeStyle = col[rp.backend];
            g.beginPath(); g.arc(x, y, 4 + 22 * e, 0, 6.2832); g.stroke();
        }
        this.ripples.length = keep;

        // arcs
        keep = 0;
        g.lineCap = 'round'; g.lineJoin = 'round';
        // the more strokes on screen, the lighter each one is drawn
        const crowd = 0.34 + 0.66 * Math.min(1, 22 / Math.max(1, this.arcs.length));
        const halo = this.arcs.length <= 40;
        for (let k = 0; k < this.arcs.length; k++) {
            const fx = this.arcs[k]; const age = now - fx.start;
            const life = fx.travel + fx.hold + FADE_MS;
            if (age >= life) continue;
            this.arcs[keep++] = fx;
            const prog = fx.travel ? Math.min(1, age / fx.travel) : 1;
            const alpha = age <= fx.travel + fx.hold ? 1 : 1 - (age - fx.travel - fx.hold) / FADE_MS;
            const { mx, my, cum } = fx.p; const n = mx.length;
            let x0 = tx + mx[0] * ts; let y0 = ty + my[0] * ts;
            let hx = x0; let hy = y0;
            g.beginPath(); g.moveTo(x0, y0);
            for (let s = 1; s < n; s++) {
                const x1 = tx + mx[s] * ts; const y1 = ty + my[s] * ts;
                const dx = x1 - x0; const dy = y1 - y0;
                const cx = (x0 + x1) / 2 - dy * 0.16; const cy = (y0 + y1) / 2 + dx * 0.16;
                if (prog >= cum[s]) {
                    g.quadraticCurveTo(cx, cy, x1, y1); hx = x1; hy = y1;
                } else {
                    const span = cum[s] - cum[s - 1];
                    const t = span > 0 ? (prog - cum[s - 1]) / span : 1;
                    const ax = x0 + (cx - x0) * t; const ay = y0 + (cy - y0) * t;
                    const bx = cx + (x1 - cx) * t; const by = cy + (y1 - cy) * t;
                    hx = ax + (bx - ax) * t; hy = ay + (by - ay) * t;
                    g.quadraticCurveTo(ax, ay, hx, hy);
                    break;
                }
                x0 = x1; y0 = y1;
            }
            const c = col[fx.p.backend];
            g.strokeStyle = c;
            if (halo) { g.globalAlpha = 0.11 * alpha; g.lineWidth = 6; g.stroke(); }
            g.globalAlpha = 0.9 * alpha * crowd; g.lineWidth = 1.6; g.stroke();
            if (prog < 1) {
                g.globalAlpha = 1;
                g.fillStyle = c; g.beginPath(); g.arc(hx, hy, 4.2, 0, 6.2832); g.fill();
                g.fillStyle = col.core; g.beginPath(); g.arc(hx, hy, 1.9, 0, 6.2832); g.fill();
            }
        }
        this.arcs.length = keep;
        g.globalAlpha = 1;

        // hovered node ring
        if (this.hover >= 0) {
            const n = nodes[this.hover];
            const x = tx + n.mx * ts; const y = ty + n.my * ts;
            g.strokeStyle = col[n.backend]; g.lineWidth = 2;
            g.beginPath(); g.arc(x, y, 7, 0, 6.2832); g.stroke();
        }
        if (!glowing) this.glowUntil = 0;
        return this.arcs.length > 0 || this.ripples.length > 0 || glowing;
    }

    nearest(pt, radius) {
        if (!this.prep || !pt) return -1;
        this.transform();
        const { nodes } = this.prep; const { tx, ty, ts } = this;
        let best = -1; let bestD = radius * radius;
        for (let i = 0; i < nodes.length; i++) {
            const dx = tx + nodes[i].mx * ts - pt.x; const dy = ty + nodes[i].my * ts - pt.y;
            let d = dx * dx + dy * dy;
            if (nodes[i].firstT !== Infinity) d *= 0.6; // prefer nodes that take part in this window
            if (d < bestD) { bestD = d; best = i; }
        }
        return best;
    }

    pick(pt) {
        if (this.pickRaf) { this.pickPt = pt; return; }
        this.pickPt = pt;
        this.pickRaf = requestAnimationFrame(() => {
            this.pickRaf = 0;
            if (this.dead) return;
            this.setHover(this.nearest(this.pickPt, 9), this.pickPt);
        });
    }

    setHover(i, pt) {
        if (i === this.hover && i < 0) return;
        const changed = i !== this.hover;
        this.hover = i;
        if (i < 0) {
            this.tip.hidden = true;
            this.host.classList.remove('is-pointing');
        } else {
            const n = this.prep.nodes[i];
            if (changed) this.tip.textContent = n.name; // textContent: names are untrusted radio data
            this.tip.hidden = false;
            const x = this.tx + n.mx * this.ts; const y = this.ty + n.my * this.ts;
            this.tip.style.transform = `translate(${Math.round(Math.min(Math.max(x, 60), this.w - 60))}px, ${Math.round(y - 14)}px) translate(-50%, -100%)`;
            this.host.classList.toggle('is-pointing', !!n.id);
        }
        if (changed) this.onNeedFrame();
    }

    destroy() {
        this.dead = true;
        if (this.pickRaf) cancelAnimationFrame(this.pickRaf);
        this.ro.disconnect();
        this.map.off();
        this.map.remove();
        this.host.replaceChildren();
    }
}
