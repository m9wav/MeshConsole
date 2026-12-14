# View modules

Each top-level destination is one ES module in `static/js/views/<id>.js` with its
styles in `static/css/views/<id>.css` (already linked from `index.html`). Views are
listed in `registry.js`; `chat`, `topology`, `stats` and `tools` are registered
already, so filling in a view means editing only its own `.js` and `.css` file.

## Contract

```js
export default {
    id: 'stats',              // route: #/stats
    title: 'Stats',           // nav label + page title
    icon: 'chart-column',     // name from vendor/lucide/icons.js
    keywords: 'charts health',// extra words for the command palette (optional)
    keepAlive: false,         // true: stay mounted (hidden) when the user leaves (optional)

    mount(el, ctx) {},        // build the DOM inside `el` (a <section class="pane">). Called once per mount.
    onRoute(params) {},       // called after mount and on every hash-param change while active — load data here
    onRefresh(info) {},       // optional: throttled "new data may exist" tick (live stream or 5 s polling)
    onPacketEvent(evt) {},    // optional: every live packet {event, port_name, backend, from_id, trail}
    onHide() {},              // optional, keepAlive views only
    onBackgroundPacket(evt) {},// optional, keepAlive views only: live packets while hidden (e.g. keep a nav badge current)
    unmount() {},             // remove listeners/timers/maps; `el` is discarded afterwards
};
```

Only the active view receives `onRefresh` / `onPacketEvent`. A view without
`keepAlive` is unmounted when the user navigates away, so `unmount()` must stop
timers, abort requests (`ctx.api.cancel(stream)`), destroy Leaflet maps and D3
simulations.

Sub-navigation lives in the hash: `ctx.router.go('tools', { tool: 'traceroute' })`
calls `onRoute({ tool: 'traceroute' })`. Use `{ replace: true }` for filter tweaks.

## Rules (the server sends a strict CSP)

- No inline scripts, no `on*=` attributes, no `javascript:` URLs. Bind events with
  `ctx.on(root, 'click', '[data-x]', handler)` (delegation; returns an unsubscribe fn).
- Never assign untrusted data to `innerHTML`. Build markup with `ctx.html` — every
  `${value}` is escaped — and apply it with `ctx.setHTML(el, …)`, which rejects plain
  strings. Nest fragments freely; use `ctx.raw()` only for markup you built yourself.
  Plain text → `textContent`. Links from text → `ctx.linkify(text)` (http/https only).
  Leaflet tooltips/popups → pass a DOM node whose `textContent` you set.
- Colours, spacing and type come from `css/tokens.css`. For canvas/SVG charts read
  `ctx.tokens()` and redraw on `ctx.bus.on('theme', …)`.
- Every pane needs loading (`ctx.ui.skeletonRows()`), empty (`ctx.ui.emptyState()`)
  and error-with-retry (`ctx.ui.errorState()`, button carries `data-retry`) states.

## `ctx`

| Member | Purpose |
|---|---|
| `api.get(path, {params, stream})`, `api.post(path, body)`, `api.download(path, name, {params})`, `api.blob(path)`, `api.cancel(stream)`, `api.isAbort(e)` | Fetch wrapper. Rejects with `ApiError {message, status, data}`. A new request on the same `stream` aborts the previous one. POSTs carry `X-Requested-With: MeshConsole`. |
| `store.get/set/subscribe(key, fn, now)` | Keys: `auth`, `status`, `devices`, `stream`, `rate`, `prefs`, `health`, `nodesVersion`. `subscribe` returns an unsubscribe fn. |
| `bus.on(type, fn)` | `packet`, `refresh`, `theme`. |
| `router.go(path, params, {replace})`, `router.update(partial)`, `router.route` | Hash routing. |
| `time.*` | `parseTs`, `fmtClock`, `fmtDateTime`, `fmtSmart`, `fmtList`, `ago`, `agoLong`, `fmtDuration`, `toLocalInput`, `toServerNaive`. Always parse server timestamps with `parseTs`. |
| `nodes` | Directory: `load()`, `all`, `get(id)`, `name(id, fallback)`, `idForName(name)`, `search(q, limit)`. `all` is every node known, for names and matching. A list shows `listed`: the nodes heard (or, for a repeater, seen relaying: the server folds that into `lastSeen`) within `hideAfterDays` (0: all of them); `isListed(lastSeen)` answers for one time, and `search` looks through `listed`. |
| `html`, `raw`, `esc`, `setHTML`, `node`, `icon(name)`, `on`, `linkify`, `debounce`, `throttleMax`, `copyText`, `jsonHTML`, `safeUrl`, `cssVar` | DOM + escaping helpers. |
| `toast.info/ok/warn/error(message, {title})` | aria-live toasts (deduplicated). |
| `ui.openModal`, `ui.confirm`, `ui.openDrawer`, `ui.closeDrawer`, `ui.openPopover`, `ui.closePopover`, `ui.emptyState`, `ui.errorState`, `ui.skeletonRows` | Overlays and state blocks. |
| `openNode(id, name)` | Open the node drawer. Any element with `data-node-id` does this automatically — render names with `ctx.packets.nodeRef(id, name)`. A MeshCore channel message names its sender in its text only: render that name with `ctx.packets.senderRef(name)`, which opens the node when one known node goes by the name and otherwise what was heard under the name (`data-sender`). |
| `openPacket(packet, {copies})` | Open the packet detail drawer. `copies` are every time the packet was heard, when that is more than once (`ctx.packets.groupCopies(rows)` makes them from a list's rows, by the `packet_key` the server gives each row): the drawer lists them and changes to the one chosen. |
| `requireAuth(reason)` → `Promise<boolean>`, `isAuthed()`, `canTransmit()` | Gate operator actions; shows the sign-in dialog when needed. `isAuthed()` is false until `/auth/status` has answered; `canTransmit()` is false when the server has no operator password. Store key `auth` = `{known, required, authenticated, configured, transmit_enabled, public_read, setup_available, password_changeable}`. |
| `access()` → `'ok' \| 'signin' \| 'setup' \| 'off'`, `accessButton(cls?, attr?)` | What a locked state should offer: `signin` shows the sign-in dialog, `setup` is first-run (this browser may choose the operator password — `auth.setup()`), `off` means no password exists and it cannot be set from here. `accessButton()` returns the matching button ("Sign in" / "Choose password") or nothing; wire its `data-sign-in` attribute to `requireAuth()`. `auth.changePassword()` opens the change dialog (only when the store's `auth.password_changeable` is true). |
| `packets.deviceLabel(d)`, `packets.readableDeviceId(id)` | Label for a radio `{device_id, type, name}`: its name, else a readable configured id, else "Meshtastic radio" / "MeshCore radio". Never print `device_id` raw: an unidentified radio's id is a bare number. |
| `packets.*` | `packetType`, `packetTypeOf`, `packetSummary`, `packetSignal`, `packetHops`, `packetKey`, `packetText`, `packetParties`, `partyRef`, `partyText`, `signalHTML`, `backendBadge`, `nodeRef`, `senderRef`, `fromRef`, `destRef`, `hasCoords`, `TYPE_FILTERS`, `typeFilterParams`. |
| `RoutePath.html(hops, {max, legend})` | Hop chips with confidence styling and the hop popover (delegated globally). |
| `VirtualList` (optional `heightOf` / `release` for rows of different heights), `mountMiniMap(host, {lat, lon, label, auto, keyboard, delay})` (loads at once unless `auto: false`), `sparkCard({label, unit, points})`, `attachNodePicker(input, {onPick})` | Shared components. |
| `loadLeaflet()`, `loadD3()`, `addBaseLayer(L, map)`, `tokens()` | Vendored libraries (lazy) and resolved theme tokens. |
| `prefs()`, `setPref(key, value)`, `setBadge(viewId, count)` | Preferences and nav badges. |

## Example

```js
let off = [];
export default {
    id: 'stats', title: 'Stats', icon: 'chart-column',
    mount(el, ctx) {
        this.ctx = ctx; this.el = el;
        ctx.setHTML(el, ctx.html`<div class="pane-head"><h2>Network health</h2></div>
            <div class="pane-scroll"><div class="pane-pad" data-body></div></div>`);
        off = [ctx.on(el, 'click', '[data-retry]', () => this.load())];
    },
    onRoute() { this.load(); },
    onRefresh() { this.load(); },
    async load() {
        const { ctx } = this; const body = this.el.querySelector('[data-body]');
        try {
            const s = await ctx.api.get('/stats', { stream: 'stats' });
            ctx.setHTML(body, ctx.html`<div class="tile"><span class="tile-label">Busiest node</span>
                <span class="tile-value">${ctx.packets.nodeRef(s.networkHealth.busiest_node, s.networkHealth.busiest_node_name)}</span></div>`);
        } catch (e) {
            if (!ctx.api.isAbort(e)) ctx.setHTML(body, ctx.ui.errorState({ text: e.message }));
        }
    },
    unmount() { off.forEach((f) => f()); off = []; this.ctx.api.cancel('stats'); },
};
```
