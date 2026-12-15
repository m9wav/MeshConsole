/* RoutePath: the one component for rendering a MeshCore path / traceroute as hop
 * chips. Each hop is a keyboard-focusable button; activating it opens a popover
 * with candidates, observations and actions. Used by packet rows, traceroute
 * results and (later) Cinema.
 *
 *   routePathHTML(hops, opts) -> html fragment (register hops for the popover)
 *   initRoutePath({ openNode, filterByNode }) -> wires the single delegated handler
 */
import { html, icon, on } from '../lib/dom.js';
import { nodes } from '../lib/nodes.js';
import { openPopover, closePopover, toast } from '../lib/ui.js';

const registry = new Map(); // hop token -> hop object (bounded)
let seq = 0;

function remember(hop) {
    const token = `h${++seq}`;
    registry.set(token, hop);
    if (registry.size > 4000) {
        const drop = registry.size - 3000;
        let i = 0;
        for (const k of registry.keys()) { if (i++ >= drop) break; registry.delete(k); }
    }
    return token;
}

/** high: one candidate or confidence ≥ 0.7 · mid: ≥ 0.4 · low: guesses · none: unknown hash */
export function hopConfidence(hop) {
    // A hop matched by link (/api/path) is either named or it is not; the one thing in
    // between is a last hop given the packet list's name for it (`guess`).
    if (hop.how) return hop.how === 'unknown' ? (hop.guess ? 'mid' : 'none') : 'high';
    const c = Number(hop.candidates) || 0;
    const conf = Number(hop.confidence) || 0;
    if (!hop.name && !c) return 'none';
    if (c === 1 || conf >= 0.7) return 'high';
    if (conf >= 0.4) return 'mid';
    return c > 0 ? 'low' : 'none';
}

/** Resolve a hop to one node id: server-provided node_id first, else an unambiguous name. */
export function hopNodeId(hop) {
    if (hop.node_id) return String(hop.node_id);
    if (hopConfidence(hop) === 'high' && hop.name) return nodes.idForName(hop.name);
    return null;
}

/**
 * @param {Array} hops  route_hops from a packet ({hash,name,candidates,candidate_names,confidence,observations,node_id?})
 * @param {{max?:number, legend?:boolean, compact?:boolean}} [opts]
 */
export function routePathHTML(hops, { max = 0, legend = false } = {}) {
    if (!Array.isArray(hops) || !hops.length) return html`<span class="faint">No path recorded</span>`;
    const shown = max && hops.length > max ? hops.slice(0, max) : hops;
    const chips = shown.map((hop, i) => {
        const conf = hopConfidence(hop);
        const guess = hop.how === 'unknown' && hop.guess ? hop.guess : null;
        const label = guess ? guess.name
            : hop.how === 'unknown' ? '' : hop.name || (Array.isArray(hop.candidate_names) && hop.candidate_names[0]) || '';
        const token = remember(hop);
        return html`${i ? html`<span class="route-sep" aria-hidden="true">${icon('chevron-right')}</span>` : ''}<button
            type="button" class="hop" data-hop="${token}" data-conf="${conf}" aria-haspopup="dialog" aria-expanded="false"
            aria-label="Hop ${i + 1}: ${guess ? 'probably ' : ''}${label || 'unknown'} (${hop.hash || '?'}), ${conf} confidence">
            <span class="hop-hash">${hop.hash || '??'}</span>${label && conf !== 'none'
                ? html`<span class="hop-name${guess ? ' node-guess' : ''}">${conf === 'low' ? '? ' : ''}${label}</span>` : ''}${guess
                ? html`<span class="guess-mark" aria-hidden="true">?</span>` : ''}</button>`;
    });
    const more = shown.length < hops.length ? html`<span class="faint">+${hops.length - shown.length} more</span>` : '';
    return html`<div class="route" role="list" aria-label="Route path, ${hops.length} hops">${chips}${more}</div>${legend ? html`
        <div class="route-legend" aria-hidden="true"><span><i class="l-high"></i>resolved</span><span><i class="l-mid"></i>likely</span><span><i class="l-low"></i>ambiguous / unknown</span></div>` : ''}`;
}

const HOW = {
    certain: ['Named by the packet', 'badge-ok'],
    linked: ['Matched by a known link', 'badge-ok'],
    unknown: ['Not identified', ''],
    guess: ['Probable, not confirmed', 'badge-warn'],
};

/** Popover for a hop the server matched by link: how it was named, or why it was not. */
function matchedContent(hop) {
    const guess = hop.how === 'unknown' && hop.guess ? hop.guess : null;
    const id = hopNodeId(hop) || (guess && guess.id) || null;
    const share = Number(hop.candidates) || 0;
    const names = Array.isArray(hop.candidate_names) ? hop.candidate_names : [];
    const [label, badge] = (guess ? HOW.guess : HOW[hop.how]) || HOW.unknown;
    const unsure = share ? `The packet gives only the start of this repeater's key. ${share} known node${share === 1 ? ' has' : 's have'} a key that starts this way, and no known link says which one it was.`
        : 'No known node has a key that starts this way.';
    const why = hop.how === 'certain' ? 'The packet gives enough of this repeater\'s key to name it.'
        : hop.how === 'linked' ? 'The packet gives only the first byte of this repeater\'s key. A link seen on a path that named its repeaters in full joins it to the hop beside it.'
        : guess && guess.lent ? `${unsure} It is the repeater this station heard the packet from, and the ${guess.lent} longer paths in the packet list that end at this ID are each read as ${guess.name}.`
        : guess ? `${unsure} The packet list reads it as ${guess.name}${guess.confidence ? `, ${Math.round(guess.confidence * 100)}% sure` : ''}: the repeater this station heard the packet from.`
        : unsure;
    return html`
        <div class="popover-title">${hop.name || (guess && guess.name) || 'Unknown repeater'}</div>
        <dl class="kv">
            <dt>Hash</dt><dd class="mono">${hop.hash || '—'}</dd>
            <dt>Match</dt><dd><span class="badge ${badge}">${label}</span></dd>
        </dl>
        <p class="hop-why">${why}</p>
        ${hop.how === 'unknown' && names.length ? html`<div class="hop-cands"><div class="section-title">Repeaters it could be</div>
            <ul>${names.slice(0, 8).map((n) => html`<li class="truncate">${n}</li>`)}</ul></div>` : ''}
        ${id ? html`<div class="popover-actions">
            <button class="btn btn-sm" type="button" data-hop-act="filter" data-id="${id}">${icon('filter')} Filter by this node</button>
            <button class="btn btn-sm" type="button" data-hop-act="open" data-id="${id}">${icon('radio-tower')} Open node</button>
        </div>` : ''}`;
}

function popoverContent(hop) {
    if (hop.how) return matchedContent(hop);
    const conf = hopConfidence(hop);
    const id = hopNodeId(hop);
    const all = Array.isArray(hop.candidate_names) ? hop.candidate_names : [];
    const names = all.filter((n) => n !== hop.name);
    const confText = { high: 'Resolved', mid: 'Likely', low: 'Ambiguous', none: 'Unknown' }[conf];
    const badge = { high: 'badge-ok', mid: 'badge-warn', low: '', none: '' }[conf];
    return html`
        <div class="popover-title">${hop.name || all[0] || 'Unknown repeater'}</div>
        <dl class="kv">
            <dt>Hash</dt><dd class="mono">${hop.hash || '—'}</dd>
            <dt>Match</dt><dd><span class="badge ${badge}">${confText}</span>${Number.isFinite(+hop.confidence) && hop.candidates
                ? html` <span class="faint num">${Math.round(hop.confidence * 100)}%</span>` : ''}</dd>
            <dt>Candidates</dt><dd class="num">${hop.candidates ?? 0}</dd>
            ${hop.observations ? html`<dt>Observed</dt><dd class="num">${hop.observations}×</dd>` : ''}
        </dl>
        ${names.length ? html`<div class="hop-cands"><div class="section-title">Could also be</div>
            <ul>${names.slice(0, 8).map((n) => html`<li class="truncate">${n}</li>`)}${names.length > 8
                ? html`<li class="faint">+${names.length - 8} more</li>` : ''}</ul></div>` : ''}
        <div class="popover-actions">
            <button class="btn btn-sm" type="button" data-hop-act="filter" data-id="${id || ''}">${icon('filter')} Filter by this node</button>
            <button class="btn btn-sm" type="button" data-hop-act="open" data-id="${id || ''}">${icon('radio-tower')} Open node</button>
        </div>`;
}

let wired = false;

export function initRoutePath({ openNode, filterByNode }) {
    if (wired) return;
    wired = true;
    on(document, 'click', '[data-hop]', (e, btn) => {
        e.stopPropagation();
        const hop = registry.get(btn.getAttribute('data-hop'));
        if (!hop) return;
        openPopover(btn, popoverContent(hop));
    });
    on(document, 'click', '[data-hop-act]', (e, btn) => {
        const id = btn.getAttribute('data-id');
        const act = btn.getAttribute('data-hop-act');
        closePopover();
        if (!id) {
            toast.warn('Several nodes share this short hash, so this hop cannot be pinned to a single node.', { title: "Can't resolve this hop" });
            return;
        }
        if (act === 'filter') filterByNode(id);
        else openNode(id);
    });
}
