/* Mesh Cinema — time-lapse replay of a window of mesh traffic.
 *
 * Sub-view of Topology (#/topology?mode=cinema). Contract:
 *   export default { mount(el, ctx), onRoute(params), onRefresh?, onPacketEvent?, onHide?, unmount() }
 *
 * Hash state (all optional):  range=15m|1h|6h|24h  or  from=<UTC ISO>&to=<UTC ISO>,
 *                             net=meshtastic|meshcore, speed=<n>, loop=1
 *
 * Timestamps: the server stores naive server-local strings. Windows are sent
 * with ctx.time.toServerNaive() and parsed with ctx.time.parseTs(), so the
 * replay is correct in any viewer timezone.
 */
import { prepare, focusBounds, upperBound } from './cinema-data.js';
import { Stage } from './cinema-stage.js';
import { Timeline } from './cinema-timeline.js';

const RANGES = { '15m': 15 * 60e3, '1h': 3600e3, '6h': 6 * 3600e3, '24h': 24 * 3600e3 };
const RANGE_LABEL = { '15m': '15 min', '1h': '1 hour', '6h': '6 hours', '24h': '24 hours' };
const SPEEDS = [10, 30, 60, 120, 300, 600, 1800, 3600];
const MAX_PACKETS = 10000;
const MAX_SPAN_MS = 7 * 24 * 3600e3;
const MAX_SPAWN_PER_FRAME = 8;
const CAPTION_GAP_MS = 380;
const CAPTION_LIFE_MS = 3600;
const CAPTION_SAME_MS = 30000;   // film time within which the same words are one message

const utcParam = (d) => `${d.toISOString().slice(0, 16)}Z`;
const parseUtcParam = (s) => {
    if (!s || !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(:\d{2})?Z$/.test(s)) return null;
    const d = new Date(s);
    return isNaN(d) ? null : d;
};

class Cinema {
    constructor(el, ctx) {
        this.el = el; this.ctx = ctx;
        this.dead = false; this.offs = []; this.timers = new Set();
        this.prep = null; this.stage = null; this.timeline = null;
        this.spec = null; this.specKey = ''; this.loadSeq = 0;
        this.cursor = 0; this.idx = 0; this.heard = 0;
        this.playing = false; this.speed = 60; this.speedPinned = false; this.loop = false;
        this.raf = 0; this.lastWall = 0; this.lastDraw = 0; this.lastSecond = -1; this.lastCaption = 0;
        this.lastSaid = ''; this.lastSaidT = 0;
        this.fitted = false; this.userMoved = false; this.mapNodesP = null;
        this.mq = window.matchMedia ? window.matchMedia('(prefers-reduced-motion: reduce)') : null;
        this.reduced = !!(this.mq && this.mq.matches);
        this.tick = this.tick.bind(this);
        this.render();
        this.ready = this.boot();
    }

    // ── DOM ──────────────────────────────────────────────────────────────
    render() {
        const { ctx } = this; const { html, icon } = ctx;
        ctx.setHTML(this.el, html`<div class="cin" data-cin>
            <div class="cin-bar">
                <div class="seg cin-presets" role="radiogroup" aria-label="Time window">
                    ${Object.keys(RANGES).map((r) => html`<button type="button" role="radio" aria-checked="false" data-range="${r}">${RANGE_LABEL[r]}</button>`)}
                    <button type="button" role="radio" aria-checked="false" data-range="custom">Custom</button>
                </div>
                <form class="cin-custom" data-custom hidden novalidate>
                    <label class="cin-field"><span>From</span><input class="input" type="datetime-local" name="from" required></label>
                    <label class="cin-field"><span>To</span><input class="input" type="datetime-local" name="to" required></label>
                    <button class="btn btn-primary" type="submit">${icon('play')} Load</button>
                </form>
                <span class="cin-grow"></span>
                <select class="select cin-net" data-net aria-label="Network">
                    <option value="">All networks</option>
                    <option value="meshtastic">Meshtastic</option>
                    <option value="meshcore">MeshCore</option>
                </select>
                <button class="btn btn-icon" type="button" data-act="reload" aria-label="Reload this window" data-tip="Reload this window">${icon('refresh-cw')}</button>
            </div>
            <div class="cin-stage" data-stage tabindex="0" role="application"
                 aria-label="Mesh Cinema replay. Space plays or pauses, left and right arrows step through packets, plus and minus change speed.">
                <div class="cin-canvas" data-canvas></div>
                <div class="cin-vignette" aria-hidden="true"></div>
                <div class="cin-hud" aria-hidden="true">
                    <div class="cin-clock" data-clock>--:--:--</div>
                    <div class="cin-date"><span data-date>&nbsp;</span><span class="cin-rate" data-rate></span></div>
                </div>
                <div class="cin-legend" aria-hidden="true">
                    <span class="cin-key is-mt">Meshtastic</span><span class="cin-key is-mc">MeshCore</span>
                </div>
                <div class="cin-captions" data-captions></div>
                <div class="cin-overlay" data-overlay hidden></div>
            </div>
            <div class="cin-dock">
                <div class="cin-transport">
                    <button class="btn btn-icon" type="button" data-act="prev" aria-label="Previous packet" data-tip="Previous packet (←)" disabled>${icon('chevron-left')}</button>
                    <button class="btn btn-primary btn-icon cin-play" type="button" data-act="toggle" aria-label="Play" disabled>${icon('play')}</button>
                    <button class="btn btn-icon" type="button" data-act="next" aria-label="Next packet" data-tip="Next packet (→)" disabled>${icon('chevron-right')}</button>
                    <select class="select cin-speed" data-speed aria-label="Playback speed">
                        ${SPEEDS.map((s) => html`<option value="${s}">${s}×</option>`)}
                    </select>
                    <button class="btn btn-icon" type="button" data-act="loop" aria-pressed="false" aria-label="Loop" data-tip="Loop">${icon('refresh-cw')}</button>
                    <button class="btn btn-icon" type="button" data-act="fit" aria-label="Fit map to activity" data-tip="Fit map to activity">${icon('crosshair')}</button>
                    <span class="cin-grow"></span>
                    <div class="cin-stats" role="status" aria-live="off">
                        <span class="cin-stat"><b data-played>0</b><span class="cin-stat-of"> / <span data-total>0</span></span> <span class="cin-stat-l">packets</span></span>
                        <span class="cin-stat"><b data-heard>0</b> <span class="cin-stat-l">nodes heard</span></span>
                        <span class="badge badge-warn" data-trunc hidden data-tip="This window holds more traffic than can be replayed at once. Narrow it to see everything.">Truncated</span>
                    </div>
                </div>
                <div data-timeline></div>
            </div>
        </div>`);
        const q = (s) => this.el.querySelector(s);
        this.$ = {
            root: q('[data-cin]'), stage: q('[data-stage]'), canvas: q('[data-canvas]'), overlay: q('[data-overlay]'),
            clock: q('[data-clock]'), date: q('[data-date]'), rate: q('[data-rate]'), captions: q('[data-captions]'),
            custom: q('[data-custom]'), net: q('[data-net]'), speed: q('[data-speed]'), play: q('[data-act="toggle"]'),
            prev: q('[data-act="prev"]'), next: q('[data-act="next"]'), loop: q('[data-act="loop"]'),
            played: q('[data-played]'), total: q('[data-total]'), heard: q('[data-heard]'), trunc: q('[data-trunc]'),
            timeline: q('[data-timeline]'),
        };
        this.$.speed.value = String(this.speed);

        const { on } = ctx; const root = this.$.root;
        this.offs.push(
            on(root, 'click', '[data-range]', (e, b) => this.pickRange(b.getAttribute('data-range'))),
            on(root, 'click', '[data-act]', (e, b) => this.act(b.getAttribute('data-act'))),
            on(root, 'click', '[data-retry]', () => this.load(this.spec, { force: true })),
            on(root, 'click', '[data-widen]', () => this.pickRange('24h')),
            on(root, 'submit', '[data-custom]', (e) => { e.preventDefault(); this.submitCustom(); }),
            on(root, 'change', '[data-net]', () => this.load({ ...this.spec, net: this.$.net.value }, { force: true })),
            on(root, 'change', '[data-speed]', () => this.setSpeed(Number(this.$.speed.value), true)),
        );
        const key = (e) => this.onKey(e);
        root.addEventListener('keydown', key);
        this.offs.push(() => root.removeEventListener('keydown', key));

        const vis = () => { if (document.hidden) this.pause(); };
        document.addEventListener('visibilitychange', vis);
        this.offs.push(() => document.removeEventListener('visibilitychange', vis));
        if (this.mq) {
            const mqFn = () => { this.reduced = this.mq.matches; if (this.stage) this.stage.reduced = this.reduced; };
            this.mq.addEventListener('change', mqFn);
            this.offs.push(() => this.mq.removeEventListener('change', mqFn));
        }
        this.offs.push(ctx.bus.on('theme', () => { if (this.stage) { this.stage.readTokens(); this.schedule(); } }));
        this.offs.push(ctx.store.subscribe('prefs', () => { this.lastSecond = -1; if (this.timeline) this.timeline.render(); this.schedule(); }));
    }

    async boot() {
        const { ctx } = this;
        this.showOverlay('loading', 'Preparing the projector…');
        try {
            const [L, d3] = await Promise.all([ctx.loadLeaflet(), ctx.loadD3()]);
            if (this.dead) return false;
            this.stage = new Stage(this.$.canvas, ctx, L, {
                onNeedFrame: () => this.schedule(),
                onUserMove: () => { this.userMoved = true; },
            });
            this.stage.reduced = this.reduced;
            this.timeline = new Timeline(this.$.timeline, ctx, d3, {
                onSeek: (ms) => this.seek(ms),
                onScrubStart: () => { this.resumeAfterScrub = this.playing; this.pause(); },
                onScrubEnd: () => { if (this.resumeAfterScrub) this.play(); },
            });
            return true;
        } catch (e) {
            if (!this.dead) this.showOverlay('error', 'The map library could not be loaded. Check the connection and try again.');
            return false;
        }
    }

    // ── Window selection ─────────────────────────────────────────────────
    specFromParams(params = {}) {
        const net = params.net === 'meshtastic' || params.net === 'meshcore' ? params.net : '';
        const from = parseUtcParam(params.from); const to = parseUtcParam(params.to);
        if (from && to && to > from) return { from, to, net };
        return { range: RANGES[params.range] ? params.range : '1h', net };
    }

    keyOf(spec) {
        return spec.range ? `r:${spec.range}|${spec.net || ''}` : `c:${spec.from.getTime()}-${spec.to.getTime()}|${spec.net || ''}`;
    }

    onRoute(params = {}) {
        const speed = Number(params.speed);
        if (SPEEDS.includes(speed)) { this.speedPinned = true; this.setSpeed(speed, false); }
        this.setLoop(params.loop === '1' || params.loop === 'true', false);
        const spec = this.specFromParams(params);
        if (this.keyOf(spec) !== this.specKey) this.load(spec);
    }

    pickRange(range) {
        if (range === 'custom') {
            // tapping "Custom" again folds the fields away (keeps small screens for the map)
            if (!this.$.custom.hidden && this.spec && !this.spec.range) { this.showCustom(false, 'custom'); return; }
            this.showCustom(true, 'custom');
            const f = this.$.custom.elements;
            if (!f.from.value || !f.to.value) {
                const end = this.prep ? new Date(this.prep.endMs) : new Date();
                const start = this.prep ? new Date(this.prep.startMs) : new Date(Date.now() - 3600e3);
                f.from.value = this.ctx.time.toLocalInput(start);
                f.to.value = this.ctx.time.toLocalInput(end);
            }
            if (!this.narrow()) f.from.focus();
            return;
        }
        if (!RANGES[range]) return;
        this.speedPinned = false;
        this.load({ range, net: this.$.net.value }, { force: true });
    }

    narrow() { return !!(window.matchMedia && window.matchMedia('(max-width: 860px)').matches); }

    /** Show/hide the custom-range fields and mark the active preset. */
    showCustom(show, checked) {
        this.$.custom.hidden = !show;
        const active = checked || (this.spec && (this.spec.range || 'custom')) || '';
        this.el.querySelectorAll('[data-range]').forEach((b) => {
            const r = b.getAttribute('data-range');
            b.setAttribute('aria-checked', String(r === active));
            if (r === 'custom') b.setAttribute('aria-expanded', String(show));
        });
    }

    submitCustom() {
        const f = this.$.custom.elements;
        // datetime-local values are wall-clock strings in the viewer's zone; new Date() parses them as local.
        const from = f.from.value ? new Date(f.from.value) : null;
        const to = f.to.value ? new Date(f.to.value) : null;
        if (!from || !to || isNaN(from) || isNaN(to)) { this.ctx.toast.warn('Pick both a start and an end time.'); return; }
        if (to <= from) { this.ctx.toast.warn('The end of the window must be after its start.'); return; }
        if (to - from > MAX_SPAN_MS) { this.ctx.toast.warn('Windows are limited to 7 days. Narrow the range.'); return; }
        this.speedPinned = false;
        this.load({ from, to, net: this.$.net.value }, { force: true });
    }

    /** The server's UTC offset arrives with the first /status poll. Windows must not be
     *  converted to server time before it is known (wrong by the viewer's offset otherwise). */
    clockReady() {
        const { store } = this.ctx;
        if (store.get('status') || store.get('health')) return Promise.resolve();
        return new Promise((resolve) => {
            let offA = () => {}; let offB = () => {};
            const done = () => { offA(); offB(); clearTimeout(t); this.timers.delete(t); resolve(); };
            const t = setTimeout(done, 3000);
            this.timers.add(t);
            offA = store.subscribe('status', (v) => { if (v) done(); });
            offB = store.subscribe('health', (v) => { if (v) done(); });
        });
    }

    mapNodes() {
        if (!this.mapNodesP) {
            this.mapNodesP = this.ctx.api.get('/network-map-data', { stream: 'cinema-map' })
                .then((d) => (d && Array.isArray(d.nodes) ? d.nodes : []))
                .catch(() => { this.mapNodesP = null; return []; });
        }
        return this.mapNodesP;
    }

    async load(spec, { force = false } = {}) {
        if (!spec) return;
        const { ctx } = this;
        const key = this.keyOf(spec);
        if (!force && key === this.specKey) return;
        const seq = ++this.loadSeq;
        this.spec = spec; this.specKey = key;
        this.$.net.value = spec.net || '';
        this.showCustom(!spec.range && !(this.narrow() && this.prep));
        if (!spec.range) {
            this.$.custom.elements.from.value = ctx.time.toLocalInput(spec.from);
            this.$.custom.elements.to.value = ctx.time.toLocalInput(spec.to);
        }
        this.writeHash();
        this.pause();
        this.setTransportEnabled(false);

        let to = spec.range ? new Date() : spec.to;
        let from = spec.range ? new Date(to.getTime() - RANGES[spec.range]) : spec.from;
        const label = spec.range ? `the last ${RANGE_LABEL[spec.range]}` : `${ctx.time.fmtDateTime(from, false)} → ${ctx.time.fmtDateTime(to, false)}`;
        const began = performance.now();
        this.showOverlay('loading', `Loading ${label}…`);
        const ticker = setInterval(() => {
            const s = Math.round((performance.now() - began) / 1000);
            if (s >= 2) this.setOverlayNote(`Still fetching — ${s}s. Long windows can hold thousands of packets.`);
        }, 1000);
        this.timers.add(ticker);

        try {
            if (!(await this.ready)) return;
            await this.clockReady();
            if (this.dead || seq !== this.loadSeq) return;
            if (spec.range) { to = new Date(); from = new Date(to.getTime() - RANGES[spec.range]); }
            const params = { start: ctx.time.toServerNaive(from), end: ctx.time.toServerNaive(to), max_packets: MAX_PACKETS };
            if (spec.net) params.backend = spec.net;
            this.lastRequest = params;
            const [data, mapNodes] = await Promise.all([
                ctx.api.get('/cinema/window', { params, stream: 'cinema' }),
                this.mapNodes(),
                ctx.nodes.load().catch(() => []),
            ]);
            if (this.dead || seq !== this.loadSeq) return;
            const count = (data.packets || []).length;
            if (count > 1500) {
                this.setOverlayNote(`Preparing ${count.toLocaleString()} packets…`);
                await new Promise((r) => setTimeout(r, 0)); // let the note paint before the heavy pass
                if (this.dead || seq !== this.loadSeq) return;
            }
            // the response echoes the window; fall back to what we asked for
            if (!data.start) data.start = params.start;
            if (!data.end) data.end = params.end;
            this.adopt(prepare(data, ctx, mapNodes));
        } catch (e) {
            if (this.dead || seq !== this.loadSeq || ctx.api.isAbort(e)) return;
            this.specKey = ''; // allow the same window to be retried
            this.showOverlay('error', e && e.message ? e.message : 'The window could not be loaded.');
        } finally {
            clearInterval(ticker); this.timers.delete(ticker);
        }
    }

    adopt(prep) {
        this.prep = prep;
        this.stage.setData(prep);
        this.timeline.setData(prep);
        this.$.total.textContent = prep.packets.length.toLocaleString();
        this.$.trunc.hidden = !prep.truncated;
        this.clearCaptions();
        if (!this.speedPinned) this.setSpeed(this.autoSpeed(prep.endMs - prep.startMs), false);
        this.seek(prep.startMs, { glow: false });
        if (!this.fitted || !this.userMoved) { this.stage.fit(focusBounds(prep)); this.fitted = true; }
        if (!prep.packets.length) {
            this.setTransportEnabled(false);
            this.showOverlay('empty');
            return;
        }
        this.hideOverlay();
        this.setTransportEnabled(true);
        if (this.narrow() && !this.spec.range) this.showCustom(false); // give the map the room back
        if (!this.reduced && !document.hidden) this.play();
    }

    autoSpeed(spanMs) {
        const want = spanMs / 70e3; // aim for roughly a 70-second film
        let best = SPEEDS[0];
        for (const s of SPEEDS) if (Math.abs(Math.log(s / want)) < Math.abs(Math.log(best / want))) best = s;
        return best;
    }

    writeHash() {
        const { router } = this.ctx; const s = this.spec;
        if (!s || !router.route || !String(router.route.path).startsWith('topology')) return;
        router.update({
            range: s.range || null,
            from: s.range ? null : utcParam(s.from),
            to: s.range ? null : utcParam(s.to),
            net: s.net || null,
            speed: this.speedPinned ? this.speed : null,
            loop: this.loop ? 1 : null,
        }, { replace: true });
    }

    // ── Overlay states ───────────────────────────────────────────────────
    showOverlay(kind, text = '') {
        const { ctx } = this; const { html } = ctx; const o = this.$.overlay;
        o.hidden = false;
        o.className = `cin-overlay is-${kind}`;
        if (kind === 'loading') {
            ctx.setHTML(o, html`<div class="cin-loading" role="status"><span class="cin-reel" aria-hidden="true"></span>
                <strong>${text}</strong><span class="faint" data-note></span></div>`);
        } else if (kind === 'empty') {
            ctx.setHTML(o, html`<div class="state">${ctx.icon('film')}<h3>No activity in this window</h3>
                <p>Nothing was heard between ${ctx.time.fmtDateTime(new Date(this.prep.startMs), false)} and
                ${ctx.time.fmtDateTime(new Date(this.prep.endMs), false)}.</p>
                ${this.spec && this.spec.range === '24h' ? '' : html`<button class="btn" type="button" data-widen>Try the last 24 hours</button>`}</div>`);
        } else {
            ctx.setHTML(o, ctx.ui.errorState({ title: 'Could not load this window', text }));
        }
    }

    setOverlayNote(text) {
        const n = this.$.overlay.querySelector('[data-note]');
        if (n) n.textContent = text;
    }

    hideOverlay() { this.$.overlay.hidden = true; this.$.overlay.replaceChildren(); }

    setTransportEnabled(on) {
        for (const b of [this.$.play, this.$.prev, this.$.next]) b.disabled = !on;
    }

    // ── Transport ────────────────────────────────────────────────────────
    act(name) {
        if (name === 'toggle') this.toggle();
        else if (name === 'prev') this.step(-1);
        else if (name === 'next') this.step(1);
        else if (name === 'loop') this.setLoop(!this.loop, true);
        else if (name === 'fit') { if (this.prep && this.stage) { this.stage.fit(focusBounds(this.prep)); this.userMoved = false; } }
        else if (name === 'reload') this.load(this.spec, { force: true });
    }

    get canPlay() { return !!(this.prep && this.prep.packets.length); }

    toggle() { if (this.playing) this.pause(); else this.play(); }

    play() {
        if (!this.canPlay || this.playing) return;
        if (this.cursor >= this.prep.endMs) this.seek(this.prep.startMs, { glow: false });
        this.playing = true;
        this.lastWall = 0;
        this.syncPlayButton();
        this.schedule();
    }

    pause() {
        if (!this.playing) return;
        this.playing = false;
        this.syncPlayButton();
    }

    syncPlayButton() {
        const b = this.$.play;
        b.setAttribute('aria-label', this.playing ? 'Pause' : 'Play');
        this.ctx.setHTML(b, this.ctx.icon(this.playing ? 'pause' : 'play'));
        this.$.root.classList.toggle('is-playing', this.playing);
    }

    setSpeed(speed, user) {
        if (!SPEEDS.includes(speed)) return;
        this.speed = speed;
        this.$.speed.value = String(speed);
        this.$.rate.textContent = `${speed}×`;
        if (user) { this.speedPinned = true; this.writeHash(); }
    }

    bumpSpeed(dir) {
        const i = SPEEDS.indexOf(this.speed) + dir;
        if (i >= 0 && i < SPEEDS.length) this.setSpeed(SPEEDS[i], true);
    }

    setLoop(on, user) {
        this.loop = !!on;
        this.$.loop.setAttribute('aria-pressed', String(this.loop));
        if (user) this.writeHash();
    }

    /** Move the playhead. Index pointers are re-derived by binary search. */
    seek(ms, { glow = true } = {}) {
        const p = this.prep;
        if (!p) return;
        this.cursor = Math.max(p.startMs, Math.min(p.endMs, ms));
        this.idx = upperBound(p.times, this.cursor);
        this.heard = upperBound(p.heardT, this.cursor);
        this.stage.clearFx();
        this.stage.setHeard(this.heard);
        this.clearCaptions();
        if (glow && this.idx > 0) {
            // re-light the packets that would still be on screen at this instant
            const now = performance.now();
            const horizon = this.cursor - 2600 * this.speed;
            for (let i = Math.max(0, this.idx - 10); i < this.idx; i++) {
                if (p.times[i] >= horizon) this.stage.spawn(p.packets[i], now, (this.cursor - p.times[i]) / this.speed);
            }
        }
        this.lastWall = 0;
        this.refreshReadout(true);
        this.schedule();
    }

    step(dir) {
        const p = this.prep;
        if (!this.canPlay) return;
        this.pause();
        const k = dir > 0 ? this.idx : this.idx - 2;
        if (k < 0) { this.seek(p.startMs, { glow: false }); return; }
        if (k >= p.packets.length) { this.seek(p.endMs); return; }
        this.seek(p.times[k], { glow: false });
        this.idx = k + 1; // packets sharing this timestamp are stepped through one at a time
        this.refreshReadout(true);
        this.stage.spawn(p.packets[k], performance.now(), 0);
        this.caption(p.packets[k], performance.now(), true);
        this.schedule();
    }

    onKey(e) {
        if (e.defaultPrevented || e.ctrlKey || e.metaKey || e.altKey) return;
        const t = e.target;
        if (t.closest && t.closest('input, select, textarea, [contenteditable="true"]')) return;
        const p = this.prep;
        const k = e.key;
        if (k === ' ' || k === 'Spacebar') {
            if (t.closest('button, a')) return; // let the focused control do its own thing
            this.toggle();
        } else if (k === 'ArrowRight' || k === 'ArrowLeft') {
            const dir = k === 'ArrowRight' ? 1 : -1;
            if (e.shiftKey && p) this.seek(this.cursor + dir * 0.05 * (p.endMs - p.startMs));
            else this.step(dir);
        } else if (k === '+' || k === '=') this.bumpSpeed(1);
        else if (k === '-' || k === '_') this.bumpSpeed(-1);
        else if (k === 'Home' && p) this.seek(p.startMs, { glow: false });
        else if (k === 'End' && p) this.seek(p.endMs);
        else if ((k === 'PageUp' || k === 'PageDown') && p) this.seek(this.cursor + (k === 'PageUp' ? 0.1 : -0.1) * (p.endMs - p.startMs));
        else if (k === 'l' || k === 'L') this.setLoop(!this.loop, true);
        else if (k === 'f' || k === 'F') this.act('fit');
        else return;
        e.preventDefault();
    }

    // ── Frame loop ───────────────────────────────────────────────────────
    schedule() {
        if (!this.raf && !this.dead) this.raf = requestAnimationFrame(this.tick);
    }

    tick(now) {
        this.raf = 0;
        if (this.dead || !this.stage) return;
        const p = this.prep;
        if (this.playing && p) {
            const dt = this.lastWall ? Math.min(250, now - this.lastWall) : 0;
            this.lastWall = now;
            this.cursor += dt * this.speed;
            let ended = false;
            if (this.cursor >= p.endMs) { this.cursor = p.endMs; ended = true; }
            // fire everything the playhead crossed — a pointer walk, never a scan
            const times = p.times; const n = times.length;
            const from = this.idx;
            while (this.idx < n && times[this.idx] <= this.cursor) this.idx++;
            const fired = this.idx - from;
            if (fired) {
                const firstVisual = this.idx - Math.min(fired, MAX_SPAWN_PER_FRAME);
                for (let i = from; i < this.idx; i++) {
                    this.stage.spawn(p.packets[i], now, 0, i >= firstVisual);
                    if (p.packets[i].caption && i >= firstVisual) this.caption(p.packets[i], now, false);
                }
            }
            const hn = p.heardT.length;
            while (this.heard < hn && p.heardT[this.heard] <= this.cursor) this.heard++;
            this.stage.setHeard(this.heard);
            if (ended) {
                if (this.loop && n) {
                    this.seek(p.startMs, { glow: false });
                } else {
                    this.pause();
                }
            }
        }
        let active = false;
        if (!this.reduced || !this.playing || now - this.lastDraw > 180) {
            const t0 = performance.now();
            active = this.stage.draw(now);
            this.lastDraw = now;
            if (this.perf) this.perf.push(performance.now() - t0);
        } else {
            active = true;
        }
        this.refreshReadout(false);
        if (this.playing || active) this.schedule();
    }

    refreshReadout(force) {
        const p = this.prep;
        if (!p) return;
        this.timeline.setCursor(this.cursor);
        const sec = Math.floor(this.cursor / 1000);
        if (force || sec !== this.lastSecond) {
            this.lastSecond = sec;
            const d = new Date(this.cursor);
            this.$.clock.textContent = this.ctx.time.fmtClock(d);
            const day = d.toLocaleDateString(undefined, { weekday: 'short', day: 'numeric', month: 'short' });
            if (day !== this.lastDay) { this.lastDay = day; this.$.date.textContent = day; }
        }
        if (force || this.idx !== this.shownIdx) { this.shownIdx = this.idx; this.$.played.textContent = this.idx.toLocaleString(); }
        if (force || this.heard !== this.shownHeard) { this.shownHeard = this.heard; this.$.heard.textContent = this.heard.toLocaleString(); }
    }

    // ── Captions ─────────────────────────────────────────────────────────
    caption(packet, now, force) {
        const c = packet.caption;
        if (!c) return;
        // A message is often in the window twice: as the radio overheard it
        // and as it was delivered, or heard again as a repeater passed it on.
        const same = `${c.who}\n${c.where.toLowerCase()}\n${c.text}`;
        if (same === this.lastSaid && Math.abs(packet.t - this.lastSaidT) < CAPTION_SAME_MS) return;
        if (!force && now - this.lastCaption < CAPTION_GAP_MS) return;
        this.lastCaption = now;
        this.lastSaid = same; this.lastSaidT = packet.t;
        const { ctx } = this; const { html } = ctx;
        const body = c.locked ? '' : c.text
            ? html`<span class="cin-cap-text">${c.text}</span>`
            : html`<span class="cin-cap-text is-quiet">${c.direct ? 'direct message' : 'message'}</span>`;
        const el = ctx.node(html`<div class="cin-cap ${packet.backend === 'meshtastic' ? 'is-mt' : 'is-mc'} ${c.locked ? 'is-locked' : ''}">
            ${ctx.icon(c.locked ? 'lock' : 'message-square')}<span class="cin-cap-who">${c.who}</span>
            ${c.where ? html`<span class="cin-cap-where">${c.where}</span>` : ''}${body}</div>`);
        const box = this.$.captions;
        box.append(el);
        while (box.children.length > 3) box.firstElementChild.remove();
        const t = setTimeout(() => { this.timers.delete(t); el.remove(); }, CAPTION_LIFE_MS);
        this.timers.add(t);
    }

    clearCaptions() { this.$.captions.replaceChildren(); }

    // ── Teardown ─────────────────────────────────────────────────────────
    destroy() {
        this.dead = true;
        this.playing = false;
        if (this.raf) cancelAnimationFrame(this.raf);
        this.raf = 0;
        this.timers.forEach((t) => { clearTimeout(t); clearInterval(t); });
        this.timers.clear();
        this.offs.forEach((f) => { try { f(); } catch (e) { /* already gone */ } });
        this.offs = [];
        this.ctx.api.cancel('cinema');
        this.ctx.api.cancel('cinema-map');
        if (this.timeline) this.timeline.destroy();
        if (this.stage) this.stage.destroy();
        this.timeline = null; this.stage = null; this.prep = null;
        this.el.replaceChildren();
    }
}

let instance = null;

export default {
    id: 'cinema',
    title: 'Cinema',
    icon: 'film',

    mount(el, ctx) {
        if (instance) instance.destroy();
        instance = new Cinema(el, ctx);
    },
    onRoute(params) { if (instance) instance.onRoute(params || {}); },
    onHide() { if (instance) instance.pause(); },
    unmount() {
        if (instance) instance.destroy();
        instance = null;
    },
    /** Test/diagnostic hook: the live instance (not part of the view contract). */
    get _instance() { return instance; },
};
