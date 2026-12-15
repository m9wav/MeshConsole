/* Chat view: channels and direct messages in one conversation space.
 *
 * Left column  — conversation list (channels, then DMs; DMs need a signed-in operator).
 * Right column — thread: keyed, append-only rendering (never rebuilt on refresh, so
 *                scroll position and text selection survive), search, composer.
 *
 * Deep links: #/chat?channel=<name>&backend=<meshtastic|meshcore>
 *             #/chat?dm=<nodeId>          #/chat?new=1
 */

const READ_KEY = 'mc.chat.read';          // { convKey: { ts, count } }
const BYTE_LIMIT = { meshtastic: 228, meshcore: 200 };   // the server's per-backend caps (UTF-8 bytes)
const RANGES = [[48, '48 hours'], [168, '7 days'], [720, '30 days']];
const PEOPLE_DAYS = 7;                    // "recently active" on a channel
const PEOPLE_FIND_FROM = 8;     // a list longer than this gets a box to search it
const GROUP_GAP_MS = 5 * 60 * 1000;
const NEAR_BOTTOM = 48;
const encoder = new TextEncoder();

let ctx;
let root;
let cleanups = [];
let els = {};

let channels = [];
let channelsState = 'loading';            // loading | ok | error
let channelsError = '';
let convs = [];
let convsState = 'idle';                  // idle | loading | ok | locked | error
let listQuery = '';
let showUnconfigured = false;
let listened = [];                        // channels the radios hear but are not on, shaped like the rest
let unnamed = [];                         // group traffic on channels whose names are not known

let active = null;                        // { kind:'channel', name, backend } | { kind:'dm', id } | { kind:'new' }
let activeKey = '';
let thread = null;                        // per-open-thread state, see setActive()
const drafts = new Map();                 // convKey -> unsent composer text
const outbox = new Map();                 // convKey -> [{ id, text, state, error, deviceId, at }]
let outboxSeq = 0;
let lastListLoad = 0;
let bgTimer = 0;                         // pending badge refresh while the view is hidden
let lastThreadLoad = 0;
let hidden = false;
let mobileMq;

/* ── helpers ───────────────────────────────────────────────────────────── */

const byteLen = (s) => encoder.encode(s).length;
const chanKey = (name, backend) => `c|${backend || ''}|${name}`;
const dmKey = (id) => `d|${id}`;
const dmBackend = (id) => (String(id).startsWith('mc:') ? 'meshcore' : 'meshtastic');
const isMobile = () => !!(mobileMq && mobileMq.matches);
/** Operator rights, once the server has told us whether sign-in is required. */
const canOperate = () => {
    const a = ctx.store.get('auth') || {};
    return !!a.known && (!a.required || !!a.authenticated);
};

function hashStr(s) {
    let h = 5381;
    for (let i = 0; i < s.length; i++) h = ((h << 5) + h + s.charCodeAt(i)) | 0;
    return h >>> 0;
}

function loadRead() {
    try { return JSON.parse(localStorage.getItem(READ_KEY) || '{}') || {}; } catch (e) { return {}; }
}
function saveRead(map) {
    try { localStorage.setItem(READ_KEY, JSON.stringify(map)); } catch (e) { /* private mode */ }
}

function tsMs(value) {
    const d = ctx.time.parseTs(value);
    return d ? d.getTime() : 0;
}

function dayLabel(d) {
    const now = new Date();
    const start = (x) => new Date(x.getFullYear(), x.getMonth(), x.getDate()).getTime();
    const diff = Math.round((start(now) - start(d)) / 86400000);
    if (diff === 0) return 'Today';
    if (diff === 1) return 'Yesterday';
    return d.toLocaleDateString(undefined, { weekday: 'short', day: 'numeric', month: 'short', year: d.getFullYear() === now.getFullYear() ? undefined : 'numeric' });
}

function listTime(value) {
    const d = ctx.time.parseTs(value);
    if (!d) return '';
    const now = new Date();
    if (d.toDateString() === now.toDateString()) return ctx.time.fmtClock(d, false);
    if (now - d < 6 * 86400000) return d.toLocaleDateString(undefined, { weekday: 'short' });
    return d.toLocaleDateString(undefined, { day: 'numeric', month: 'short' });
}

/** MeshCore channel posts arrive as "Sender: text"; show just the text. */
function stripSender(msg, sender) {
    const m = String(msg ?? '');
    if (!sender) return m;
    const prefix = `${sender}: `;
    return m.startsWith(prefix) ? m.slice(prefix.length) : m;
}

/** A packet that carries chat: a stored message, or group text on a channel the radios listen to. */
const isChat = (evt) => !!evt && /TEXT|^GRP_TXT$/i.test(String(evt.port_name || ''));

const isDefaultName = (name) => /^Channel \d+$/i.test(name) || /^ch\d+$/i.test(name);

function initials(name) {
    const clean = String(name || '').replace(/^(!|mc:)/, '').replace(/[^\p{L}\p{N}]/gu, '');
    return (clean.slice(0, 2) || '?').toUpperCase();
}

/** A channel's name as it is shown. The '#' is drawn beside it, not spelt out. */
const chanLabel = (name) => String(name ?? '').replace(/^#/, '');

/** Every channel there is to read: the station's own and the ones its radios only listen to. */
const allChannels = () => channels.concat(listened);

function findChannel(name, backend) {
    const all = allChannels();
    return all.find((c) => c.name === name && (c.backend || '') === (backend || ''))
        || (backend ? null : all.find((c) => c.name === name)) || null;
}

/** A channel the radios hear but are not on, shaped like one of the station's own so that
 *  the list, the thread and the unread count treat the two alike. Only sending differs. */
function listenedAsChannel(c) {
    const last = (c.recent || [])[0];
    const sender = (last && last.sender) || '';
    return {
        name: c.name, backend: 'meshcore', index: -1, devices: [], hash: c.hash || '',
        message_count: c.messages || 0, last_timestamp: c.last || '',
        last_message: last ? last.text : '', last_sender_name: sender, last_sender_id: sender,
        _listened: true, _heardBy: c.devices || [],
    };
}

/** Channels worth a row, most recently active first. */
function listedChannels(match = () => true) {
    return allChannels().filter((c) => match(c) && ((c.message_count || 0) > 0 || !isDefaultName(c.name)))
        .sort((a, b) => String(b.last_timestamp || '').localeCompare(String(a.last_timestamp || '')));
}

/** Connected radios that can send (a feeder only listens). */
function connectedDevices(backend) {
    return (ctx.store.get('devices') || []).filter((d) => d.type === backend && d.connected && !d.feeder);
}

/** Radios that can carry the active conversation: [{ id, name }]. */
function sendDevices() {
    if (!active) return [];
    if (active.kind === 'channel') {
        const ch = findChannel(active.name, active.backend);
        return ch ? (ch.devices || []).map((d) => (typeof d === 'object' ? { id: d.id, name: d.name || d.id } : { id: d, name: d })) : [];
    }
    if (active.kind === 'dm') return connectedDevices(dmBackend(active.id)).map((d) => ({ id: d.device_id, name: ctx.packets.deviceLabel(d) }));
    return [];
}

function byteLimit() {
    if (!active) return BYTE_LIMIT.meshtastic;
    const backend = active.kind === 'channel' ? active.backend : dmBackend(active.id);
    return BYTE_LIMIT[backend] || BYTE_LIMIT.meshtastic;
}

/* ── transmit availability (server refuses all sends until a real password is set) ── */

let transmitOff = '';                     // non-empty: why sending is disabled

/** What a signed-out visitor has to do before reading/sending `what`. */
function lockedHint(what) {
    const mode = ctx.access();
    if (mode === 'setup') return `Choose an operator password to read and send ${what}.`;
    if (mode === 'off') return `They stay hidden until an operator password is set on this server.`;
    return `Sign in as the operator to read and send ${what}.`;
}

function checkTransmit() {
    const a = ctx.store.get('auth') || {};
    const off = !(a.known && a.transmit_enabled === false) ? ''
        : a.setup_available ? 'Choose an operator password to start sending from this station.'
        : 'Sending is switched off on this server until an operator password is set ([Security] auth_password in config.ini).';
    if (off !== transmitOff) { transmitOff = off; if (root) renderComposer(); }
}

/* ── unread bookkeeping ────────────────────────────────────────────────── */

function unreadFor(key, lastTs, count) {
    const read = loadRead()[key];
    if (!read) return 0;                                  // never seen: seedRead() sets the baseline
    if (!lastTs || tsMs(lastTs) <= (read.ts || 0)) return 0;
    if (typeof count !== 'number' || Number.isNaN(count)) return 1;
    return Math.max(1, count - (read.count || 0));
}

/** First sight of a conversation counts as read, so a new browser is not all badges. */
function seedRead() {
    const map = loadRead();
    let changed = false;
    for (const c of allChannels()) {
        const k = chanKey(c.name, c.backend);
        if (!map[k]) { map[k] = { ts: tsMs(c.last_timestamp), count: c.message_count || 0 }; changed = true; }
    }
    for (const c of convs) {
        const k = dmKey(c.node_id);
        if (!map[k]) { map[k] = { ts: tsMs(c.timestamp) }; changed = true; }
    }
    if (changed) saveRead(map);
}

function markRead() {
    if (!active || !thread || hidden || document.hidden || thread.query) return;
    const map = loadRead();
    const last = thread.messages.length ? tsMs(thread.messages[thread.messages.length - 1].timestamp) : 0;
    const before = (map[activeKey] || {}).ts || 0;
    if (active.kind === 'channel') {
        const ch = findChannel(active.name, active.backend);
        map[activeKey] = { ts: Math.max(last, ch ? tsMs(ch.last_timestamp) : 0, before), count: ch ? ch.message_count || 0 : 0 };
    } else if (active.kind === 'dm') {
        const c = convs.find((x) => x.node_id === active.id);
        map[activeKey] = { ts: Math.max(last, c ? tsMs(c.timestamp) : 0, before) };
    } else {
        return;
    }
    saveRead(map);
    updateBadges();
}

function updateBadges() {
    let total = 0;
    for (const c of allChannels()) total += unreadFor(chanKey(c.name, c.backend), c.last_timestamp, c.message_count);
    for (const c of convs) total += unreadFor(dmKey(c.node_id), c.timestamp);
    ctx.setBadge('chat', total);
    if (!els.list) return;
    els.list.querySelectorAll('[data-conv]').forEach((row) => {
        const key = row.getAttribute('data-conv');
        const n = row.getAttribute('data-unread-src') === 'c'
            ? unreadFor(key, row.getAttribute('data-last'), Number(row.getAttribute('data-count')))
            : unreadFor(key, row.getAttribute('data-last'));
        const badge = row.querySelector('.cm-unread');
        if (badge) { badge.hidden = !n; badge.textContent = n > 99 ? '99+' : String(n); }
        row.classList.toggle('has-unread', n > 0);
    });
}

/* ── conversation list ─────────────────────────────────────────────────── */

function channelRow(c) {
    const { html } = ctx;
    const key = chanKey(c.name, c.backend);
    const sender = c.last_sender_name || c.last_sender_id || '';
    const text = stripSender(c.last_message, sender);
    const unread = unreadFor(key, c.last_timestamp, c.message_count);
    const isActive = key === activeKey;
    const preview = c.last_message ? html`${sender ? html`<b>${sender}</b> ` : ''}${text}` : html`<i>No messages yet</i>`;
    // The one thing that sets a listened-to channel apart, and only for whoever runs the station.
    const cue = c._listened && canOperate()
        ? html`<span class="cm-listen" data-tip="Listening only: none of the radios is on this channel.">${ctx.icon('eye')}</span>` : '';
    return html`
        <button type="button" class="cm-item${isActive ? ' is-active' : ''}${unread ? ' has-unread' : ''}" role="listitem"
            data-conv="${key}" data-kind="channel" data-name="${c.name}" data-backend="${c.backend || ''}"
            data-unread-src="c" data-last="${c.last_timestamp || ''}" data-count="${c.message_count || 0}"
            ${isActive ? ctx.raw('aria-current="true"') : ''}>
            <span class="cm-avatar cm-avatar-${c.backend === 'meshcore' ? 'mc' : 'mt'}" aria-hidden="true">${ctx.icon('hash')}</span>
            <span class="cm-item-main">
                <span class="cm-item-top"><span class="cm-item-name truncate">${chanLabel(c.name)}</span>${ctx.packets.backendBadge(c.backend)}${cue}
                    <span class="cm-item-time num">${listTime(c.last_timestamp)}</span></span>
                <span class="cm-item-bottom"><span class="cm-item-preview truncate">${preview}</span>
                    <span class="cm-unread num" ${unread ? '' : ctx.raw('hidden')}>${unread > 99 ? '99+' : unread}</span></span>
            </span>
        </button>`;
}

function dmRow(c) {
    const key = dmKey(c.node_id);
    const name = ctx.nodes.name(c.node_id, c.node_name) || c.node_id;
    const backend = c.backend || dmBackend(c.node_id);
    const unread = unreadFor(key, c.timestamp);
    const isActive = key === activeKey;
    return ctx.html`
        <button type="button" class="cm-item${isActive ? ' is-active' : ''}${unread ? ' has-unread' : ''}" role="listitem"
            data-conv="${key}" data-kind="dm" data-id="${c.node_id}" data-unread-src="d" data-last="${c.timestamp || ''}"
            ${isActive ? ctx.raw('aria-current="true"') : ''}>
            <span class="cm-avatar cm-avatar-${backend === 'meshcore' ? 'mc' : 'mt'}" aria-hidden="true">${initials(name)}</span>
            <span class="cm-item-main">
                <span class="cm-item-top"><span class="cm-item-name truncate">${name}</span>${ctx.packets.backendBadge(backend)}
                    <span class="cm-item-time num">${listTime(c.timestamp)}</span></span>
                <span class="cm-item-bottom"><span class="cm-item-preview truncate">${c.last_message || ''}</span>
                    <span class="cm-unread num" ${unread ? '' : ctx.raw('hidden')}>${unread > 99 ? '99+' : unread}</span></span>
            </span>
        </button>`;
}

function listSkeleton(n) {
    return ctx.html`<div class="cm-list-skel" aria-hidden="true">${Array.from({ length: n }, () => ctx.html`
        <div class="cm-skel-item"><span class="skeleton cm-skel-av"></span><span class="cm-skel-lines">
            <span class="skeleton" style="width:55%"></span><span class="skeleton" style="width:85%"></span></span></div>`)}</div>`;
}

function renderList() {
    if (!els.list) return;
    const q = listQuery.trim().toLowerCase();
    const { html } = ctx;

    let chHtml;
    if (channelsState === 'loading' && !channels.length) {
        chHtml = listSkeleton(4);
    } else if (channelsState === 'error' && !channels.length) {
        chHtml = html`<div class="cm-list-note" role="alert">${ctx.icon('circle-alert')}<span>${channelsError || 'Channels could not be loaded.'}</span>
            <button class="btn btn-sm" type="button" data-retry-list>${ctx.icon('refresh-cw')} Try again</button></div>`;
    } else {
        const matches = (c) => !q || c.name.toLowerCase().includes(q);
        // One list for every channel, the station's own and the ones it only listens to alike.
        const main = listedChannels(matches);
        const spare = channels.filter((c) => matches(c) && !(c.message_count || 0) && isDefaultName(c.name));
        const unk = unnamed;
        const unkPackets = unk.reduce((n, c) => n + (c.packets || 0), 0);
        const spareBtn = spare.length && canOperate() ? html`
                <button type="button" class="cm-more" data-toggle-spare aria-expanded="${showUnconfigured ? 'true' : 'false'}">
                    ${ctx.icon(showUnconfigured ? 'chevron-down' : 'chevron-right')} ${spare.length} unconfigured channel${spare.length === 1 ? '' : 's'}</button>
                ${showUnconfigured ? spare.map(channelRow) : ''}` : '';
        const unkFoot = unk.length ? html`<p class="cm-ov-unknown" data-tip="Group traffic on channels whose names are not known here, so the text cannot be read.">${ctx.icon('radio')} ${unk.length} more channel${unk.length === 1 ? '' : 's'} active nearby (${unkPackets} packet${unkPackets === 1 ? '' : 's'})</p>` : '';
        if (!main.length && !(spare.length && canOperate()) && !unk.length) {
            chHtml = html`<p class="cm-list-empty">${q ? 'No channel matches that filter.' : 'No channels yet. They appear as soon as a radio hears one.'}</p>`;
        } else {
            chHtml = html`${main.map(channelRow)}${spareBtn}${unkFoot}`;
        }
    }

    let dmHtml;
    if (convsState === 'locked') {
        dmHtml = html`<div class="cm-locked">${ctx.icon('lock')}
            <p>Direct messages are private. ${lockedHint('them')}</p>
            ${ctx.accessButton('btn btn-sm')}</div>`;
    } else if ((convsState === 'loading' || convsState === 'idle') && !convs.length) {
        dmHtml = listSkeleton(2);
    } else if (convsState === 'error' && !convs.length) {
        dmHtml = html`<div class="cm-list-note" role="alert">${ctx.icon('circle-alert')}<span>Direct messages could not be loaded.</span>
            <button class="btn btn-sm" type="button" data-retry-list>${ctx.icon('refresh-cw')} Try again</button></div>`;
    } else {
        const match = convs.filter((c) => !q || (ctx.nodes.name(c.node_id, c.node_name) || '').toLowerCase().includes(q) || c.node_id.toLowerCase().includes(q));
        dmHtml = match.length ? html`${match.map(dmRow)}`
            : html`<p class="cm-list-empty">${q ? 'No conversation matches that filter.' : 'No direct messages yet. Use the + button to start one.'}</p>`;
    }

    ctx.setHTML(els.list, html`
        <div class="cm-section" role="list" aria-label="Channels">
            <h3 class="cm-section-title">Channels</h3>${chHtml}</div>
        <div class="cm-section" role="list" aria-label="Direct messages">
            <h3 class="cm-section-title">Direct messages</h3>${dmHtml}</div>`);
    updateBadges();
}

async function loadList({ quiet = false } = {}) {
    lastListLoad = Date.now();
    if (!quiet && !channels.length) { channelsState = 'loading'; renderList(); }
    const authed = canOperate();
    if (!authed) { convs = []; convsState = 'locked'; } else if (convsState === 'locked' || convsState === 'idle') { convsState = 'loading'; }

    const jobs = [
        ctx.api.get('/channels', { stream: 'chat-channels' }).then((d) => {
            channels = (d && d.channels) || [];
            channelsState = 'ok';
        }).catch((e) => {
            if (ctx.api.isAbort(e)) return;
            channelsState = 'error';
            channelsError = e.message;
        }),
        ctx.api.get('/overheard-channels', { stream: 'chat-overheard' }).then((d) => {
            listened = ((d && d.recognised) || []).map(listenedAsChannel);
            unnamed = (d && d.unknown) || [];
        }).catch(() => { /* keep what was listed; the next refresh tries again */ }),
    ];
    if (authed) {
        jobs.push(ctx.api.get('/conversations', { stream: 'chat-convs' }).then((d) => {
            convs = (d && d.conversations) || [];
            convsState = 'ok';
        }).catch((e) => {
            if (ctx.api.isAbort(e)) return;
            if (e.status === 401 || e.status === 403) { convs = []; convsState = 'locked'; } else convsState = 'error';
        }));
    }
    await Promise.all(jobs);
    if (!root) return;
    seedRead();
    renderList();
    renderThreadHead();
    if (!els.input || !els.input.value) renderComposer();
    autoOpen();
}

/** Desktop: land on the most recent channel instead of an empty pane. */
function autoOpen() {
    if (active || isMobile() || hidden) return;
    const r = ctx.router.route || {};
    if (r.path && r.path !== 'chat') return;
    const p = r.params || {};
    if (p.channel || p.dm || p.new) return;
    const c = listedChannels()[0] || channels[0];
    if (!c) return;
    ctx.router.go('chat', { channel: c.name, backend: c.backend || '' }, { replace: true });
}

/* ── thread ────────────────────────────────────────────────────────────── */

function msgKey(m) {
    return `${m.timestamp}|${m.from_id}|${hashStr(String(m.message ?? ''))}`;
}

function senderInfo(m) {
    const name = m.from_name || m.from_id || 'Unknown';
    let id = m.from_id;
    if (!ctx.isNodeId(id)) id = ctx.nodes.idForName(name) || id;   // MeshCore channel senders are bare names
    return { id, name };
}

function highlight(container, query) {
    if (!query) return;
    const q = query.toLowerCase();
    const walker = document.createTreeWalker(container, NodeFilter.SHOW_TEXT);
    const hits = [];
    while (walker.nextNode()) {
        if (walker.currentNode.nodeValue.toLowerCase().includes(q)) hits.push(walker.currentNode);
    }
    for (const n of hits) {
        const text = n.nodeValue;
        const lower = text.toLowerCase();
        const frag = document.createDocumentFragment();
        let i = 0;
        let at;
        while ((at = lower.indexOf(q, i)) !== -1) {
            if (at > i) frag.append(text.slice(i, at));
            const mark = document.createElement('mark');
            mark.textContent = text.slice(at, at + q.length);
            frag.append(mark);
            i = at + q.length;
        }
        if (i < text.length) frag.append(text.slice(i));
        n.replaceWith(frag);
    }
}

function metaBits(m) {
    const bits = [];
    const hops = m.hops ?? m.hop_count ?? m.path_len;
    const known = typeof hops === 'number' && hops >= 0;
    if (m.packet_id) {
        // The packet this message came in: its panel shows the way it took to get here.
        const label = known ? (hops === 0 ? 'direct' : `${hops} hop${hops === 1 ? '' : 's'}`) : '';
        bits.push(ctx.html`<button type="button" class="cm-hops" data-msg-packet="${m.packet_id}"
            data-tip="How this message got here" aria-label="How this message got here${label ? `: ${label}` : ''}">${ctx.icon('route')}${label}</button>`);
    } else if (known) bits.push(ctx.html`<span data-tip="Hops from the sender">${hops}h</span>`);
    // Sent to one region only: repeaters outside it did not pass this on.
    if (m.region) bits.push(ctx.html`<a class="cm-region" href="#/tools?tool=regions" data-tip="Sent to region ${m.region} only">${m.region}</a>`);
    else if (m.scoped) bits.push(ctx.html`<a class="cm-region" href="#/tools?tool=regions" data-tip="Sent to one region only. This station does not know that region's name.">scoped</a>`);
    if (typeof m.snr === 'number') bits.push(ctx.html`<span data-tip="Signal-to-noise ratio">${m.snr} dB</span>`);
    else if (typeof m.rssi === 'number') bits.push(ctx.html`<span data-tip="Received signal strength">${m.rssi} dBm</span>`);
    return bits;
}

/** Build one message element. `prev` decides whether it joins the previous group. */
function buildMsg(m, prev) {
    const d = ctx.time.parseTs(m.timestamp);
    const who = senderInfo(m);
    const isChannel = active && active.kind === 'channel';
    const grouped = !!prev && !!prev.is_self === !!m.is_self && prev.from_id === m.from_id
        && d && Math.abs(d.getTime() - tsMs(prev.timestamp)) < GROUP_GAP_MS;
    const showSender = !m.is_self && isChannel;
    const el = ctx.node(ctx.html`
        <div class="cm-msg${m.is_self ? ' is-self' : ''}${grouped ? ' is-grouped' : ''}" data-key="${msgKey(m)}">
            ${showSender ? ctx.html`<div class="cm-msg-sender" style="--h:${hashStr(who.name) % 360}">${ctx.isNodeId(who.id) ? ctx.packets.nodeRef(who.id, who.name) : ctx.packets.senderRef(who.name)}</div>` : ''}
            <div class="cm-bubble"><span class="cm-body"></span>
                <span class="cm-meta num">${metaBits(m)}<time datetime="${d ? d.toISOString() : ''}" data-tip="${ctx.time.fmtDateTime(m.timestamp)}">${ctx.time.fmtClock(m.timestamp, false)}</time></span></div>
        </div>`);
    const body = el.querySelector('.cm-body');
    body.append(ctx.linkify(isChannel ? stripSender(m.message, m.from_name || m.from_id) : String(m.message ?? '')));
    if (thread && thread.query) highlight(body, thread.query);
    return el;
}

function separator(cls, text, day) {
    const el = document.createElement('div');
    el.className = cls;
    el.setAttribute('role', 'separator');
    if (day) el.dataset.day = day;
    const span = document.createElement('span');
    span.textContent = text;
    el.append(span);
    return el;
}

function atBottom() {
    const s = els.scroll;
    return !s || s.scrollHeight - s.scrollTop - s.clientHeight < NEAR_BOTTOM;
}

function scrollToBottom() {
    if (els.scroll) els.scroll.scrollTop = els.scroll.scrollHeight;
    if (thread) thread.newCount = 0;
    renderPill();
}

function renderPill() {
    if (!els.pill) return;
    const n = (thread && thread.newCount) || 0;
    els.pill.hidden = !n;
    if (n) els.pill.querySelector('span').textContent = `${n} new message${n === 1 ? '' : 's'}`;
}

function threadState(content) {
    if (thread) { thread.rendered.clear(); thread.lastMsg = null; thread.lastDay = ''; }
    ctx.setHTML(els.msgs, content);
}

/** Reconcile the DOM with `list` (oldest first) without touching unchanged messages. */
function renderMessages(list, { fresh = false } = {}) {
    if (!thread) return;
    const hadMessages = thread.messages.length > 0;
    thread.messages = list;
    if (!list.length) {
        if ((outbox.get(activeKey) || []).length) {
            threadState(null);
        } else {
            threadState(thread.query
                ? ctx.ui.emptyState({ icon: 'search', title: 'No matching messages', text: `Nothing in this conversation contains “${thread.query}”.` })
                : ctx.ui.emptyState({ icon: 'message-square', title: 'No messages yet',
                    text: active.kind === 'channel' ? 'Nothing has been heard on this channel in the selected period.' : 'Messages you exchange with this node appear here.' }));
        }
        renderOutbox();
        renderThreadHead();
        return;
    }

    const keys = list.map(msgKey);
    const keySet = new Set(keys);
    const rendered = thread.rendered;
    // Extend what is on screen only if the surviving messages keep their order and
    // every unseen message comes after the last one already rendered.
    let incremental = !fresh && rendered.size > 0;
    if (incremental) {
        let seenNew = false;
        let overlap = false;
        for (const k of keys) {
            if (rendered.has(k)) { overlap = true; if (seenNew) { incremental = false; break; } } else seenNew = true;
        }
        if (!overlap) incremental = false;
    }

    const stick = fresh || !hadMessages || atBottom();
    let added = 0;

    if (!incremental) {
        rendered.clear();
        const frag = document.createDocumentFragment();
        const readTs = thread.query ? 0 : thread.readTs;
        let dividerDone = !readTs;
        let lastDay = '';
        let prev = null;
        list.forEach((m, i) => {
            const d = ctx.time.parseTs(m.timestamp) || new Date(0);
            if (d.toDateString() !== lastDay) { lastDay = d.toDateString(); frag.append(separator('cm-day', dayLabel(d), lastDay)); prev = null; }
            if (!dividerDone && !m.is_self && d.getTime() > readTs) {
                dividerDone = true;
                if (i > 0) { frag.append(separator('cm-newline', 'New')); prev = null; }
            }
            const el = buildMsg(m, prev);
            rendered.set(keys[i], el);
            frag.append(el);
            prev = m;
        });
        thread.lastMsg = prev;
        thread.lastDay = lastDay;
        els.msgs.replaceChildren(frag);
    } else {
        for (const [k, el] of [...rendered]) {            // messages that slid out of the window
            if (!keySet.has(k)) { el.remove(); rendered.delete(k); }
        }
        let first = els.msgs.firstElementChild;           // separators left without messages
        while (first && first.nextElementSibling && !first.classList.contains('cm-msg') && !first.nextElementSibling.classList.contains('cm-msg')) {
            first.remove();
            first = els.msgs.firstElementChild;
        }
        const firstMsg = els.msgs.querySelector('.cm-msg');
        if (firstMsg) firstMsg.classList.remove('is-grouped');
        const anchor = els.msgs.querySelector('.cm-out');   // bubbles still being sent stay last
        list.forEach((m, i) => {
            if (rendered.has(keys[i])) return;
            const d = ctx.time.parseTs(m.timestamp) || new Date(0);
            let prev = thread.lastMsg;
            if (d.toDateString() !== thread.lastDay) {
                thread.lastDay = d.toDateString();
                els.msgs.insertBefore(separator('cm-day', dayLabel(d), thread.lastDay), anchor);
                prev = null;
            }
            const el = buildMsg(m, prev);
            el.classList.add('is-new');
            rendered.set(keys[i], el);
            els.msgs.insertBefore(el, anchor);
            thread.lastMsg = m;
            if (!m.is_self) added++;
        });
    }

    settleOutbox(list);
    renderOutbox();
    renderThreadHead();

    if (stick) {
        scrollToBottom();
        markRead();
    } else if (added) {
        thread.newCount = (thread.newCount || 0) + added;
        renderPill();
    }
}

async function loadThread({ fresh = false, quiet = false } = {}) {
    if (!active || !thread || active.kind === 'new') return;
    const mine = thread;
    lastThreadLoad = Date.now();
    if (fresh && !quiet) {
        threadState(ctx.html`<div class="cm-thread-skel" aria-hidden="true">${[46, 62, 38, 70, 52, 30].map((w, i) => ctx.html`
            <div class="cm-skel-msg${i % 4 === 3 ? ' is-self' : ''}"><span class="skeleton" style="width:${w}%"></span></div>`)}</div>`);
    }
    try {
        let list;
        if (active.kind === 'channel') {
            const d = await ctx.api.get(`/channel-messages/${encodeURIComponent(active.name)}`, {
                params: { backend: active.backend, search: thread.query, hours: thread.hours, limit: 1000 }, stream: 'chat-thread',
            });
            list = (d && d.messages) || [];
        } else {
            const d = await ctx.api.get(`/conversations/${encodeURIComponent(active.id)}`, { params: { limit: 300 }, stream: 'chat-thread' });
            list = (d && d.messages) || [];
            if (d && d.node_name && d.node_name !== active.id) thread.title = d.node_name;
            if (thread.query) {
                const q = thread.query.toLowerCase();
                list = list.filter((m) => String(m.message || '').toLowerCase().includes(q));
            }
        }
        if (thread !== mine) return;
        thread.loaded = true;
        thread.error = '';
        renderMessages(list, { fresh });
        if (active.kind === 'channel') loadPeople();
    } catch (e) {
        if (ctx.api.isAbort(e) || thread !== mine) return;
        if (active.kind === 'dm' && (e.status === 401 || e.status === 403)) {
            convsState = 'locked';
            convs = [];
            renderList();
            renderLockedThread();
            return;
        }
        thread.error = e.message;
        // Keep what is on screen on a background refresh; the next tick retries.
        if (!thread.loaded || fresh) threadState(ctx.ui.errorState({ title: 'Messages could not be loaded', text: e.message }));
    }
}

function renderLockedThread() {
    if (!thread) return;
    thread.locked = true;
    threadState(ctx.html`<div class="state">${ctx.icon('lock')}<h3>Direct messages are private</h3>
        <p>${lockedHint('direct messages')}</p>
        ${ctx.accessButton('btn btn-primary')}</div>`);
    renderComposer();
}

function threadTitle() {
    if (!active) return '';
    if (active.kind === 'channel') return chanLabel(active.name);
    if (active.kind === 'new') return 'New message';
    return (thread && thread.title) || ctx.nodes.name(active.id, (convs.find((c) => c.node_id === active.id) || {}).node_name) || active.id;
}

function subText(n) {
    if (!thread || !thread.loaded) return active.kind === 'dm' ? active.id : 'Loading…';
    if (thread.query) return `${n.toLocaleString()} match${n === 1 ? '' : 'es'}`;
    const count = `${n.toLocaleString()} message${n === 1 ? '' : 's'}`;
    return active.kind === 'dm' ? `${active.id} · ${count}` : count;
}

function renderThreadHead() {
    if (!els.head) return;
    const { html } = ctx;
    if (!active) { ctx.setHTML(els.head, null); els.head.hidden = true; return; }
    els.head.hidden = false;
    const back = html`<button class="btn btn-ghost btn-icon cm-back" type="button" data-back aria-label="Back to conversations">${ctx.icon('chevron-left')}</button>`;
    if (active.kind === 'new') {
        els.head.dataset.sig = 'new';
        ctx.setHTML(els.head, html`${back}<span class="cm-avatar" aria-hidden="true">${ctx.icon('plus')}</span>
            <div class="cm-head-text"><h2 class="truncate">New message</h2><span class="cm-head-sub truncate">Pick a node to start a direct conversation</span></div>`);
        return;
    }
    const n = thread ? thread.messages.length : 0;
    const searching = !!(thread && thread.searchOpen);
    const ch = active.kind === 'channel' ? findChannel(active.name, active.backend) : null;
    const name = threadTitle();
    // Only the counter changes on most refreshes: leave the controls (and focus) alone.
    const sig = `${activeKey}|${searching}|${name}|${!!ch}|${thread ? thread.hours : ''}`;
    if (els.head.dataset.sig === sig) {
        const sub = els.head.querySelector('.cm-head-sub');
        if (sub) sub.textContent = subText(n);
        return;
    }
    els.head.dataset.sig = sig;
    const backend = active.kind === 'channel' ? active.backend : dmBackend(active.id);
    const search = searching ? html`<span class="input-wrap cm-thread-search">${ctx.icon('search')}
        <input class="input" type="search" data-thread-search placeholder="Search messages…" aria-label="Search this conversation" value="${thread.query}"></span>` : '';
    const searchBtn = html`<button class="btn btn-ghost btn-icon" type="button" data-search-toggle aria-pressed="${searching ? 'true' : 'false'}"
        aria-label="${searching ? 'Close search' : 'Search messages'}" data-tip="${searching ? 'Close search' : 'Search messages'}">${ctx.icon(searching ? 'x' : 'search')}</button>`;
    ctx.setHTML(els.head, html`${back}
        <span class="cm-avatar cm-avatar-${backend === 'meshcore' ? 'mc' : 'mt'}" aria-hidden="true">${active.kind === 'channel' ? ctx.icon('hash') : initials(name)}</span>
        <div class="cm-head-text"><h2><span class="truncate">${name}</span>${ctx.packets.backendBadge(backend)}</h2>
            <span class="cm-head-sub truncate">${subText(n)}</span></div>
        <div class="cm-head-actions">${search}
            ${active.kind === 'channel' ? html`<select class="select cm-range" data-range aria-label="History period">
                ${RANGES.map(([h, label]) => html`<option value="${h}" ${thread && thread.hours === h ? ctx.raw('selected') : ''}>${label}</option>`)}</select>` : ''}
            ${active.kind === 'channel' ? html`<button class="btn btn-ghost cm-people" type="button" data-people
                aria-label="People active in the last ${PEOPLE_DAYS} days" data-tip="Active in the last ${PEOPLE_DAYS} days">${ctx.icon('users')}<span
                class="num" data-people-count>${thread && thread.people ? thread.people.length : ''}</span></button>` : ''}
            ${searchBtn}
            ${active.kind === 'channel'
                ? html`<button class="btn btn-ghost btn-icon" type="button" data-channel-info aria-label="Channel details" data-tip="Channel details" ${ch ? '' : ctx.raw('disabled')}>${ctx.icon('info')}</button>`
                : ctx.isNodeId(active.id) ? html`<button class="btn btn-ghost btn-icon" type="button" data-node-id="${active.id}" data-node-name="${name}" aria-label="Node details" data-tip="Node details">${ctx.icon('info')}</button>` : ''}
        </div>`);
}

/* ── people on a channel ───────────────────────────────────────────────── */

/** Who has spoken on the open channel lately. Kept on the thread; read again once a minute at most. */
async function loadPeople({ force = false } = {}) {
    if (!thread || !active || active.kind !== 'channel') return [];
    const mine = thread;
    if (!force && mine.people && Date.now() - mine.peopleAt < 60000) return mine.people;
    try {
        const d = await ctx.api.get(`/channel-people/${encodeURIComponent(active.name)}`, {
            params: { backend: active.backend, days: PEOPLE_DAYS }, stream: 'chat-people',
        });
        mine.people = (d && d.people) || [];
        mine.peopleAt = Date.now();
        if (thread === mine && els.head) {
            const count = els.head.querySelector('[data-people-count]');
            if (count) count.textContent = String(mine.people.length);
        }
    } catch (e) {
        if (!ctx.api.isAbort(e) && !mine.people) mine.people = null;
    }
    return mine.people || [];
}

function personRow(p) {
    const state = ctx.nodeState(p.last);
    const who = ctx.isNodeId(p.id) ? ctx.packets.nodeRef(p.id, p.name) : ctx.packets.senderRef(p.name || p.id);
    return ctx.html`<li>
        <span class="dot ${state === 'online' ? 'dot-ok' : state === 'stale' ? 'dot-warn' : ''}" aria-hidden="true"></span>
        <span class="cm-person truncate">${who}${p.is_self ? ctx.html` <span class="faint">this station</span>` : ''}</span>
        <span class="faint num">${p.messages.toLocaleString()} message${p.messages === 1 ? '' : 's'}</span>
        <span class="faint num cm-person-last" data-tip="${ctx.time.fmtDateTime(p.last)}">${ctx.time.agoLong(p.last)}</span></li>`;
}

/** The people panel: everyone heard on this channel in the last few days, most recent first. */
function openPeople() {
    if (!active || active.kind !== 'channel') return;
    ctx.ui.openDrawer({
        key: `people:${activeKey}`,
        title: `# ${chanLabel(active.name)}`,
        subtitle: `Active in the last ${PEOPLE_DAYS} days`,
        render(body) {
            let alive = true;
            let query = '';
            const draw = (people) => {
                if (!alive) return;
                if (!people.length) {
                    ctx.setHTML(body, ctx.ui.emptyState({ icon: 'users', title: 'Nobody yet', text: `Nobody has been heard on this channel in the last ${PEOPLE_DAYS} days.` }));
                    return;
                }
                const typing = !!body.querySelector('[data-people-find]:focus');
                ctx.setHTML(body, ctx.html`<section class="drawer-section">
                    ${people.length > PEOPLE_FIND_FROM ? ctx.html`<label class="input-wrap cm-people-find">${ctx.icon('search')}
                        <input class="input" type="search" placeholder="Find someone…" aria-label="Find someone on this channel" data-people-find></label>` : ''}
                    <ul class="cm-people-list">${people.map(personRow)}</ul>
                    <p class="muted" data-people-none hidden>Nobody here goes by that.</p></section>`);
                const find = body.querySelector('[data-people-find]');
                if (!find) return;
                const rows = [...body.querySelectorAll('.cm-people-list > li')];
                const none = body.querySelector('[data-people-none]');
                const apply = () => {
                    query = find.value;
                    const want = query.trim().toLowerCase();
                    let shown = 0;
                    rows.forEach((li, i) => {
                        const hit = !want || String(people[i].name || people[i].id).toLowerCase().includes(want);
                        li.hidden = !hit;
                        if (hit) shown += 1;
                    });
                    none.hidden = shown > 0;
                };
                find.value = query;
                find.addEventListener('input', apply);
                apply();
                if (typing) find.focus();
            };
            if (thread && thread.people) draw(thread.people);
            else ctx.setHTML(body, ctx.html`<div class="nd-loading" aria-busy="true"><span class="skeleton" style="width:60%"></span>
                <span class="skeleton" style="width:80%"></span><span class="skeleton" style="width:50%"></span></div>`);
            loadPeople({ force: true }).then(draw);
            return () => { alive = false; };
        },
    }, { push: false });
}

/** Open the packet a message came in: its panel shows the path it took. */
async function openMessagePacket(id) {
    try {
        const d = await ctx.api.get(`/api/packet/${encodeURIComponent(id)}`, { stream: 'chat-packet' });
        if (d && d.packet) ctx.openPacket(d.packet);
    } catch (e) {
        if (!ctx.api.isAbort(e)) ctx.toast.warn(e.message, { title: 'Could not open this message' });
    }
}

/* ── outbox (messages this browser is sending) ─────────────────────────── */

function settleOutbox(list) {
    const items = outbox.get(activeKey);
    if (!items || !items.length) return;
    const mine = list.filter((m) => m.is_self).map((m) => ({
        text: active.kind === 'channel' ? stripSender(m.message, m.from_name || m.from_id) : String(m.message || ''), at: tsMs(m.timestamp),
    }));
    const left = items.filter((o) => !(o.state === 'sent' && mine.some((s) => s.text === o.text && s.at >= o.at - 120000)));
    if (left.length) outbox.set(activeKey, left); else outbox.delete(activeKey);
}

function renderOutbox() {
    if (!els.msgs) return;
    els.msgs.querySelectorAll('.cm-out').forEach((n) => n.remove());
    const items = outbox.get(activeKey) || [];
    if (!items.length) return;
    const empty = els.msgs.querySelector(':scope > .state');
    if (empty) empty.remove();
    for (const o of items) {
        const el = ctx.node(ctx.html`
            <div class="cm-msg is-self cm-out" data-out="${o.id}" data-state="${o.state}">
                <div class="cm-bubble"><span class="cm-body"></span>
                    <span class="cm-meta">${o.state === 'pending' ? ctx.html`<span class="cm-spin" aria-hidden="true"></span>Sending…`
                        : o.state === 'sent' ? ctx.html`${ctx.icon('check')}Sent ${ctx.time.fmtClock(o.at, false)}`
                        : ctx.html`${ctx.icon('circle-alert')}Not sent`}</span></div>
                ${o.state === 'failed' ? ctx.html`<div class="cm-out-fail" role="alert"><span>${o.error || 'The message could not be sent.'}</span>
                    <span class="cm-out-actions"><button class="btn btn-sm" type="button" data-out-retry="${o.id}">${ctx.icon('refresh-cw')} Retry</button>
                    <button class="btn btn-sm btn-ghost" type="button" data-out-discard="${o.id}">Discard</button></span></div>` : ''}
            </div>`);
        el.querySelector('.cm-body').append(ctx.linkify(o.text));
        els.msgs.append(el);
    }
}

function failureText(e) {
    if (e.status === 401) return 'Your session has expired. Sign in and retry.';
    if (e.status === 429) {
        const wait = e.data && Number(e.data.retry_after);
        const base = e.message || 'Sending too fast for the airtime limit.';
        return wait > 0 && !/\d/.test(base) ? `${base} Try again in ${Math.ceil(wait)} s.` : base;
    }
    return e.message || 'The radio did not accept the message.';
}

/** A 403 that says transmit is disabled server-wide: stop offering the composer. */
function noteTransmitRefusal(e) {
    if (e && e.status === 403 && e.data && e.data.transmit_enabled === false) {
        transmitOff = e.message || 'Sending is switched off on this server.';
        if (root) renderComposer();
    }
}

async function deliver(o, key, target) {
    o.state = 'pending';
    o.error = '';
    if (key === activeKey) renderOutbox();
    try {
        if (target.kind === 'channel') {
            const ch = findChannel(target.name, target.backend);
            if (!ch || ch.index < 0) throw Object.assign(new Error('No connected radio carries this channel right now.'), { status: 503 });
            const dev = o.deviceId || (ch.devices && ch.devices[0] && (ch.devices[0].id || ch.devices[0])) || ch.device_id || undefined;
            await ctx.api.post('/send-channel', { channel: ch.index, message: o.text, device_id: dev });
        } else {
            await ctx.api.post(`/conversations/${encodeURIComponent(target.id)}/send`, { message: o.text, device_id: o.deviceId || undefined });
        }
        o.state = 'sent';
        o.at = Date.now();
    } catch (e) {
        o.state = 'failed';
        o.error = failureText(e);
        noteTransmitRefusal(e);
    }
    if (!root || key !== activeKey) return;
    const stick = atBottom();
    renderOutbox();
    if (stick) scrollToBottom();
    if (o.state === 'sent') { loadThread({ quiet: true }); loadList({ quiet: true }); }
}

async function send() {
    if (!active || active.kind === 'new' || !els.input) return;
    const text = els.input.value.replace(/\s+$/, '');
    if (!text.trim()) return;
    if (byteLen(text) > byteLimit()) { ctx.toast.warn('That message is too long for one radio packet.'); return; }
    const target = { ...active };
    const key = activeKey;
    const deviceId = els.device ? els.device.value : '';
    if (!(await ctx.requireAuth('Sign in to send messages over the radio.'))) return;
    if (key !== activeKey) return;
    if (els.input) { els.input.value = ''; autoGrow(); updateCounter(); }
    drafts.delete(key);
    const o = { id: ++outboxSeq, text, state: 'pending', error: '', deviceId, at: Date.now() };
    if (!outbox.has(key)) outbox.set(key, []);
    outbox.get(key).push(o);
    renderOutbox();
    scrollToBottom();
    if (els.input) els.input.focus();
    deliver(o, key, target);
}

/* ── composer ──────────────────────────────────────────────────────────── */

function autoGrow() {
    const t = els.input;
    if (!t) return;
    t.style.height = 'auto';
    t.style.height = `${Math.min(t.scrollHeight + 2, 132)}px`;
}

function updateCounter() {
    if (!els.input || !els.counter) return;
    const used = byteLen(els.input.value);
    const limit = byteLimit();
    els.counter.textContent = `${used}/${limit}`;
    els.counter.dataset.level = used > limit ? 'over' : used > limit * 0.9 ? 'near' : '';
    els.counter.setAttribute('aria-label', `${used} of ${limit} bytes used`);
    if (els.sendBtn) els.sendBtn.disabled = !els.input.value.trim() || used > limit;
}

function renderComposer() {
    if (!els.composer) return;
    const { html } = ctx;
    if (els.input && activeKey && els.input.value) drafts.set(activeKey, els.input.value);
    els.input = els.device = els.counter = els.sendBtn = null;
    if (!active || active.kind === 'new' || (thread && thread.locked)) { els.composer.hidden = true; ctx.setHTML(els.composer, null); return; }
    els.composer.hidden = false;

    if (transmitOff) {
        ctx.setHTML(els.composer, html`<div class="cm-compose-note">${ctx.icon('lock')}<span>${transmitOff}</span>
            ${ctx.access() === 'setup' ? ctx.accessButton('btn btn-sm') : ''}</div>`);
        return;
    }
    // Signed out, every channel reads the same. What a radio would need is for the operator.
    if (!canOperate()) {
        ctx.setHTML(els.composer, html`<div class="cm-compose-note">${ctx.icon('lock')}<span>Sign in as the operator to send ${active.kind === 'channel' ? 'on this channel' : 'in this conversation'}.</span>
            <button class="btn btn-sm" type="button" data-sign-in>${ctx.icon('log-in')} Sign in</button></div>`);
        return;
    }
    const devices = sendDevices();
    if (thread) thread.devSig = devices.map((d) => d.id).join(',');
    if (active.kind === 'channel') {
        const ch = findChannel(active.name, active.backend);
        if (ch && ch._listened) {
            ctx.setHTML(els.composer, html`<div class="cm-compose-note">${ctx.icon('eye')}<span>Listening only. Add <b>${active.name}</b> to a radio to send here.</span></div>`);
            return;
        }
        if (channelsState === 'ok' && (!ch || ch.index < 0 || !devices.length)) {
            ctx.setHTML(els.composer, html`<div class="cm-compose-note">${ctx.icon('unplug')}<span>Read-only: no connected radio carries this channel right now.</span></div>`);
            return;
        }
    }
    const prevDevice = (thread && thread.deviceId) || '';
    ctx.setHTML(els.composer, html`
        <form class="cm-compose" data-compose autocomplete="off">
            ${devices.length > 1 ? html`<select class="select cm-device" data-device aria-label="Send from radio" data-tip="Radio to send from">
                    ${active.kind === 'dm' ? html`<option value="">Auto</option>` : ''}
                    ${devices.map((d) => html`<option value="${d.id}" ${d.id === prevDevice ? ctx.raw('selected') : ''}>${d.name}</option>`)}</select>` : ''}
            <div class="cm-compose-field">
                <textarea class="input cm-input" rows="1" data-input enterkeyhint="send" aria-label="Message"
                    placeholder="${active.kind === 'channel' ? `Message #${chanLabel(active.name)}` : `Message ${threadTitle()}`}"></textarea>
                <span class="cm-counter num" data-counter></span>
            </div>
            <button class="btn btn-primary cm-send" type="submit" data-send aria-label="Send message" data-tip="Send (Enter)">${ctx.icon('send')}<span>Send</span></button>
        </form>`);
    els.input = els.composer.querySelector('[data-input]');
    els.device = els.composer.querySelector('[data-device]');
    els.counter = els.composer.querySelector('[data-counter]');
    els.sendBtn = els.composer.querySelector('[data-send]');
    els.input.value = drafts.get(activeKey) ?? '';
    autoGrow();
    updateCounter();
}

/* ── opening conversations ─────────────────────────────────────────────── */

function keyOf(conv) {
    if (!conv) return '';
    return conv.kind === 'channel' ? chanKey(conv.name, conv.backend) : conv.kind === 'dm' ? dmKey(conv.id) : 'new';
}

function setActive(next) {
    const key = keyOf(next);
    if (key === activeKey) return false;
    if (els.input && activeKey) {
        if (els.input.value) drafts.set(activeKey, els.input.value); else drafts.delete(activeKey);
        els.input.value = '';
    }
    if (thread && thread.pickerOff) thread.pickerOff();
    ctx.api.cancel('chat-thread');
    active = next;
    activeKey = key;
    root.classList.toggle('is-thread', !!active);
    if (!active) { thread = null; return true; }
    const read = loadRead()[key];
    thread = {
        messages: [], rendered: new Map(), lastMsg: null, lastDay: '', loaded: false, error: '', locked: false,
        query: '', searchOpen: false, hours: 48, newCount: 0, title: '', deviceId: '', devSig: '',
        readTs: read ? read.ts || 0 : 0, pickerOff: null,
    };
    return true;
}

function showPlaceholder() {
    els.head.hidden = true;
    els.head.dataset.sig = '';
    els.composer.hidden = true;
    els.pill.hidden = true;
    ctx.setHTML(els.msgs, ctx.ui.emptyState({ icon: 'messages-square', title: 'Pick a conversation',
        text: 'Choose a channel or a direct message to read and reply.' }));
}

function openNew() {
    if (!setActive({ kind: 'new' })) return;
    renderList();
    renderThreadHead();
    renderComposer();
    els.pill.hidden = true;
    if (!canOperate()) { renderLockedThread(); return; }
    ctx.setHTML(els.msgs, ctx.html`<div class="cm-new">
        <label class="field"><span class="field-label">To</span>
            <span class="input-wrap">${ctx.icon('search')}<input class="input" type="text" data-new-to placeholder="Search nodes by name or id…"></span>
            <span class="field-hint">A direct message goes to one node. Pick it from the directory, or paste a node id such as <code class="code">!a1b2c3d4</code> and press Enter.</span></label>
        </div>`);
    const input = els.msgs.querySelector('[data-new-to]');
    ctx.nodes.load();
    const pick = (n) => { if (n && n.id) ctx.router.go('chat', { dm: n.id }); };
    thread.pickerOff = ctx.attachNodePicker(input, { onPick: pick });
    input.addEventListener('keydown', (e) => {
        if (e.key !== 'Enter' || e.defaultPrevented) return;
        const v = input.value.trim();
        if (ctx.isNodeId(v)) { e.preventDefault(); pick({ id: v }); }
    });
    if (!isMobile()) input.focus();
}

function openThread(next) {
    if (!setActive(next)) return;
    renderList();
    renderThreadHead();
    renderComposer();
    els.pill.hidden = true;
    if (next.kind === 'dm' && !canOperate()) { renderLockedThread(); return; }
    loadThread({ fresh: true });
    if (els.input && !isMobile()) els.input.focus();
}

/* ── channel details / management ──────────────────────────────────────── */

function openChannelInfo() {
    if (!active || active.kind !== 'channel') return;
    const ch = findChannel(active.name, active.backend);   // name AND backend: same-named channels stay distinct
    if (!ch) return;
    const { html } = ctx;
    // The radios on the channel or, for one the station only listens to, the radios that hear it.
    const known = ctx.store.get('devices') || [];
    const devices = (ch._listened ? ch._heardBy || [] : ch.devices || []).map((d) => (typeof d === 'object' ? d
        : { id: d, name: (known.find((k) => k.id === d) || {}).name || d, backend: ch.backend }));
    const manageable = ch._listened ? [] : devices.filter((d) => (d.backend || ch.backend) === 'meshcore');
    const canManage = canOperate() && ch.index >= 0 && manageable.length > 0;
    const note = canManage ? ''
        : !canOperate() && ch.index >= 0 && manageable.length ? 'Sign in as the operator to rename this channel.'
        : !canOperate() ? ''   // the rest is about running the station: signed-in only
        : ch._listened ? 'None of the radios is on this channel, so it can be read here but not sent on. Add it to a radio to join in.'
        : ch.backend === 'meshtastic' ? 'Meshtastic channels are configured on the radio itself.'
        : !devices.length ? 'No radio is connected for this channel, so only its history is available.' : '';
    const m = ctx.ui.openModal({
        title: `# ${chanLabel(ch.name)}`,
        body: html`
            <dl class="kv cm-info">
                <dt>Network</dt><dd>${ctx.packets.backendBadge(ch.backend)} ${ch.backend === 'meshcore' ? 'MeshCore' : ch.backend === 'meshtastic' ? 'Meshtastic' : ch.backend || 'Unknown'}</dd>
                <dt>Channel slot</dt><dd class="num">${ch.index >= 0 ? ch.index : '—'}</dd>
                ${ch.hash ? html`<dt>Channel ID</dt><dd class="mono">${ch.hash}</dd>` : ''}
                <dt>Radios</dt><dd>${devices.length ? devices.map((d) => d.name || d.id).join(', ') : html`<span class="muted">none connected</span>`}</dd>
                <dt>Messages (48 h)</dt><dd class="num">${(ch.message_count || 0).toLocaleString()}</dd>
                <dt>Last activity</dt><dd>${ch.last_timestamp ? ctx.time.fmtDateTime(ch.last_timestamp, false) : '—'}</dd>
            </dl>
            ${canManage ? html`
                <form class="cm-manage" data-manage>
                    <h3 class="section-title">Rename this channel</h3>
                    <label class="field"><span class="field-label">Radio</span>
                        <select class="select" name="device">${manageable.map((d) => html`<option value="${d.id}">${d.name || d.id}</option>`)}</select></label>
                    <label class="field"><span class="field-label">Channel name</span>
                        <input class="input" name="name" type="text" maxlength="31" required value="${ch.name}" placeholder="e.g. Public">
                        <span class="field-hint">Sent to the radio exactly as typed. A hashtag channel's key is derived from its name, so renaming it changes who can read it.</span></label>
                    <p class="field-error" data-manage-error role="alert" hidden></p>
                </form>` : note ? html`<p class="muted cm-info-note">${note}</p>` : ''}`,
        footer: canManage
            ? html`<button class="btn" type="button" data-modal-close>Cancel</button><button class="btn btn-primary" type="button" data-manage-save>${ctx.icon('check')} Save name</button>`
            : html`<button class="btn" type="button" data-modal-close>Close</button>`,
    });
    if (!canManage) return;
    const form = m.el.querySelector('[data-manage]');
    const btn = m.el.querySelector('[data-manage-save]');
    const err = m.el.querySelector('[data-manage-error]');
    const save = async () => {
        const name = form.elements.name.value.trim();
        const deviceId = form.elements.device.value;
        if (!name) { err.textContent = 'Enter a channel name.'; err.hidden = false; return; }
        if (!(await ctx.requireAuth('Sign in to change channel settings.'))) return;
        btn.disabled = true;
        err.hidden = true;
        try {
            await ctx.api.post('/set-channel', { channel: ch.index, name, device_id: deviceId });
            const display = name.startsWith('#') ? name.slice(1) : name;
            m.close();
            ctx.toast.ok(`Channel renamed to ${display}.`);
            const map = loadRead();                      // carry the read marker to the new name
            if (map[chanKey(ch.name, ch.backend)]) { map[chanKey(display, ch.backend)] = map[chanKey(ch.name, ch.backend)]; saveRead(map); }
            await loadList({ quiet: true });
            ctx.router.go('chat', { channel: display, backend: ch.backend || '' }, { replace: true });
        } catch (e) {
            err.textContent = failureText(e);
            err.hidden = false;
            btn.disabled = false;
            noteTransmitRefusal(e);
        }
    };
    btn.addEventListener('click', save);
    form.addEventListener('submit', (e) => { e.preventDefault(); save(); });
}

/* ── on-screen keyboard: where the layout viewport does not shrink (iOS),
      lift the composer above the keyboard ourselves ────────────────────── */

function onViewport() {
    const vv = window.visualViewport;
    if (!vv || !root) return;
    const covered = Math.max(0, window.innerHeight - vv.height - vv.offsetTop);
    const up = covered > 120 && isMobile();
    root.style.setProperty('--cm-kb', up ? `${Math.round(covered)}px` : '0px');
    root.classList.toggle('is-kb', up);
    if (up && thread) scrollToBottom();
}

/* ── view ──────────────────────────────────────────────────────────────── */

export default {
    id: 'chat',
    title: 'Chat',
    icon: 'messages-square',
    keywords: 'channels messages dm direct conversation',
    keepAlive: true,       // keeps drafts, scroll position and the unread badge alive

    mount(el, c) {
        ctx = c;
        root = el;
        hidden = false;
        mobileMq = window.matchMedia('(max-width: 720px)');
        el.classList.add('cm');
        const { html } = ctx;
        ctx.setHTML(el, html`
            <aside class="cm-side" aria-label="Conversations">
                <div class="cm-side-head">
                    <span class="input-wrap cm-filter">${ctx.icon('search')}
                        <input class="input" type="search" data-list-filter placeholder="Filter conversations…" aria-label="Filter conversations"></span>
                    <button class="btn btn-icon" type="button" data-new aria-label="New direct message" data-tip="New direct message">${ctx.icon('plus')}</button>
                </div>
                <div class="cm-list" data-list></div>
            </aside>
            <section class="cm-thread" aria-label="Conversation">
                <header class="cm-head" data-head hidden></header>
                <div class="cm-scroll" data-scroll>
                    <div class="cm-msgs" data-msgs role="log" aria-live="polite" aria-relevant="additions"></div>
                </div>
                <button class="cm-pill" type="button" data-pill hidden>${ctx.icon('arrow-down')}<span></span></button>
                <footer class="cm-foot" data-composer hidden></footer>
            </section>`);
        els = {
            list: el.querySelector('[data-list]'), head: el.querySelector('[data-head]'), scroll: el.querySelector('[data-scroll]'),
            msgs: el.querySelector('[data-msgs]'), pill: el.querySelector('[data-pill]'), composer: el.querySelector('[data-composer]'),
        };
        showPlaceholder();

        const go = (params) => ctx.router.go('chat', params);
        const scroller = els.scroll;
        const onScroll = () => {
            if (thread && thread.newCount && atBottom()) { thread.newCount = 0; renderPill(); markRead(); }
        };
        scroller.addEventListener('scroll', onScroll, { passive: true });
        const searchNow = ctx.debounce(() => { if (thread) loadThread({ fresh: true, quiet: thread.loaded }); }, 320);
        const onVis = () => { if (!document.hidden && !hidden && thread && atBottom()) markRead(); };
        document.addEventListener('visibilitychange', onVis);
        const onMq = () => { if (!isMobile()) autoOpen(); onViewport(); };
        mobileMq.addEventListener('change', onMq);
        if (window.visualViewport) window.visualViewport.addEventListener('resize', onViewport);

        cleanups = [
            () => scroller.removeEventListener('scroll', onScroll),
            () => document.removeEventListener('visibilitychange', onVis),
            () => mobileMq.removeEventListener('change', onMq),
            () => window.visualViewport && window.visualViewport.removeEventListener('resize', onViewport),
            () => searchNow.cancel(),
            ctx.on(el, 'click', '[data-conv]', (e, row) => {
                if (row.dataset.kind === 'channel') go({ channel: row.dataset.name, backend: row.dataset.backend });
                else go({ dm: row.dataset.id });
            }),
            ctx.on(el, 'click', '[data-new]', async () => {
                if (await ctx.requireAuth('Sign in to send direct messages.')) go({ new: 1 });
            }),
            ctx.on(el, 'click', '[data-back]', () => go({})),
            ctx.on(el, 'click', '[data-sign-in]', () => { ctx.requireAuth('Sign in to read and send messages.'); }),
            ctx.on(el, 'click', '[data-retry-list]', () => loadList()),
            ctx.on(el, 'click', '[data-retry]', () => loadThread({ fresh: true })),
            ctx.on(el, 'click', '[data-toggle-spare]', () => { showUnconfigured = !showUnconfigured; renderList(); }),
            ctx.on(el, 'click', '[data-pill]', () => { scrollToBottom(); markRead(); }),
            ctx.on(el, 'click', '[data-channel-info]', openChannelInfo),
            ctx.on(el, 'click', '[data-people]', openPeople),
            ctx.on(el, 'click', '[data-msg-packet]', (e, b) => openMessagePacket(b.getAttribute('data-msg-packet'))),
            ctx.on(el, 'click', '[data-search-toggle]', () => {
                if (!thread) return;
                thread.searchOpen = !thread.searchOpen;
                const had = thread.query;
                if (!thread.searchOpen) thread.query = '';
                renderThreadHead();
                if (thread.searchOpen) els.head.querySelector('[data-thread-search]').focus();
                else if (had) loadThread({ fresh: true, quiet: true });
            }),
            ctx.on(el, 'input', '[data-thread-search]', (e, input) => {
                if (!thread) return;
                thread.query = input.value.trim();
                searchNow();
            }),
            ctx.on(el, 'keydown', '[data-thread-search]', (e) => {
                if (e.key !== 'Escape') return;
                e.stopPropagation();
                const t = el.querySelector('[data-search-toggle]');
                if (t) { t.click(); t.focus(); }
            }),
            ctx.on(el, 'change', '[data-range]', (e, sel) => {
                if (!thread) return;
                thread.hours = Number(sel.value) || 48;
                loadThread({ fresh: true });
            }),
            ctx.on(el, 'input', '[data-list-filter]', (e, input) => { listQuery = input.value; renderList(); }),
            ctx.on(el, 'submit', '[data-compose]', (e) => { e.preventDefault(); send(); }),
            ctx.on(el, 'input', '[data-input]', () => { autoGrow(); updateCounter(); }),
            ctx.on(el, 'keydown', '[data-input]', (e) => {
                if (e.key === 'Enter' && !e.shiftKey && !e.isComposing) { e.preventDefault(); send(); }
            }),
            ctx.on(el, 'change', '[data-device]', (e, sel) => { if (thread) thread.deviceId = sel.value; updateCounter(); }),
            ctx.on(el, 'click', '[data-out-retry]', async (e, b) => {
                const key = activeKey;
                const o = (outbox.get(key) || []).find((x) => String(x.id) === b.dataset.outRetry);
                if (!o || !active) return;
                const target = { ...active };
                if (await ctx.requireAuth('Sign in to send messages over the radio.')) deliver(o, key, target);
            }),
            ctx.on(el, 'click', '[data-out-discard]', (e, b) => {
                const items = (outbox.get(activeKey) || []).filter((x) => String(x.id) !== b.dataset.outDiscard);
                if (items.length) outbox.set(activeKey, items); else outbox.delete(activeKey);
                renderOutbox();
                if (thread && thread.loaded && !thread.messages.length && !items.length) renderMessages([], { fresh: true });
            }),
            ctx.store.subscribe('auth', () => {
                if (!root) return;
                if (thread && thread.locked && canOperate()) {
                    const again = active;                // signed in while looking at a locked pane: open it for real
                    setActive(null);
                    if (again.kind === 'new') openNew(); else openThread(again);
                } else if (active && active.kind !== 'channel' && !canOperate()) {
                    renderLockedThread();
                } else {
                    renderComposer();
                }
                checkTransmit();
                loadList({ quiet: true });
            }),
            ctx.store.subscribe('devices', () => {
                if (!root || !active || !thread || !canOperate()) return;
                const sig = sendDevices().map((d) => d.id).join(',');
                if (thread.devSig === sig) return;       // only rebuild when the set of radios changed
                if (els.input && els.input.value) { thread.devSig = sig; updateCounter(); } else renderComposer();
            }),
            ctx.store.subscribe('nodesVersion', () => { if (root && convs.length) renderList(); }),
            // Hidden (keep-alive): keep the nav badge honest without rendering the thread.
            ctx.bus.on('packet', (evt) => {
                if (!hidden || !isChat(evt)) return;
                if (Date.now() - lastListLoad > 4000) {
                    lastListLoad = Date.now();
                    setTimeout(() => { if (hidden && root) loadList({ quiet: true }); }, 1500);
                }
            }),
        ];
        ctx.nodes.load();
        checkTransmit();
        loadList();
    },

    onRoute(params = {}) {
        hidden = false;
        if (params.channel) {
            const name = String(params.channel);
            openThread({ kind: 'channel', name, backend: String(params.backend || (findChannel(name, '') || {}).backend || '') });
        } else if (params.dm) {
            openThread({ kind: 'dm', id: String(params.dm) });
        } else if (params.new) {
            openNew();
        } else {
            if (setActive(null)) renderList();
            showPlaceholder();
            autoOpen();
        }
        const now = Date.now();
        if (now - lastListLoad > 5000) loadList({ quiet: true });
        if (thread && thread.loaded && !thread.locked && now - lastThreadLoad > 3000) loadThread({ quiet: true });
        if (thread && thread.loaded && atBottom()) markRead();
        onViewport();
    },

    onRefresh() {
        const now = Date.now();
        if (now - lastListLoad > 5000) loadList({ quiet: true });
        if (thread && thread.loaded && !thread.locked && active.kind !== 'new' && now - lastThreadLoad > 4000) loadThread({ quiet: true });
    },

    onPacketEvent(evt) {
        if (!isChat(evt)) return;
        // Chat just arrived: refresh sooner than the regular tick. Group packets come far more
        // often than stored messages (most are on channels nobody here can read), so those
        // only hurry the thread that could be showing them, and the list at a gentler pace.
        const group = evt.port_name === 'GRP_TXT';
        setTimeout(() => {
            if (!root || hidden) return;
            const ch = active && active.kind === 'channel' ? findChannel(active.name, active.backend) : null;
            const mine = group ? !!(ch && ch._listened) && Date.now() - lastThreadLoad > 1500 : true;
            if (mine && thread && thread.loaded && !thread.locked && active.kind !== 'new') loadThread({ quiet: true });
            if (!group || Date.now() - lastListLoad > 5000) loadList({ quiet: true });
        }, 700);
    },

    /** A text packet arrived while another view is showing: keep the nav badge current. */
    onBackgroundPacket(evt) {
        if (!root || !hidden || bgTimer || !isChat(evt)) return;
        bgTimer = setTimeout(() => {
            bgTimer = 0;
            if (root && hidden) loadList({ quiet: true });
        }, Math.max(800, 5000 - (Date.now() - lastListLoad)));
    },

    onHide() {
        hidden = true;
        if (els.input && activeKey) {
            if (els.input.value) drafts.set(activeKey, els.input.value); else drafts.delete(activeKey);
        }
    },

    unmount() {
        if (thread && thread.pickerOff) thread.pickerOff();
        cleanups.forEach((c) => { try { c(); } catch (e) { /* already gone */ } });
        cleanups = [];
        clearTimeout(bgTimer);
        bgTimer = 0;
        ['chat-channels', 'chat-overheard', 'chat-convs', 'chat-thread', 'chat-auth', 'chat-people', 'chat-packet'].forEach((s) => ctx.api.cancel(s));
        root = null;
        els = {};
        active = null;
        activeKey = '';
        thread = null;
    },
};
