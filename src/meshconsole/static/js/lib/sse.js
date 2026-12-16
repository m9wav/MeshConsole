/* Live stream manager.
 *
 * - One EventSource on /stream. The server closes it every ~60 s by design; the
 *   browser reconnects by itself, so a short gap is not reported as an outage.
 * - Raw packet events go to bus 'packet'. A throttled 'refresh' tick (400 ms after
 *   the last event, never later than 2 s after the first) tells views to refetch.
 * - If the stream stays down for 5 s we say "Reconnecting" and start ONE polling
 *   timer (cleared before it is ever re-created) that emits 'refresh' every 5 s.
 * - Hidden tab: everything stops. Visible again: reconnect + one catch-up refresh.
 */
import { store, bus } from './state.js';
import { throttleMax } from './dom.js';

const POLL_MS = 5000;
const GRACE_MS = 5000;
const RETRY_MS = 15000;   // how long before we reopen a stream that was refused on reconnect

let es = null;
let pollTimer = 0;
let graceTimer = 0;
let enabled = true;      // user "pause" toggle
let everOpened = false;
const recent = [];       // timestamps of packet events in the last 60 s

const tick = throttleMax(() => bus.emit('refresh', { source: 'stream' }), 400, 2000);

function setState(s) {
    store.set('stream', s);
}

function stopPolling() {
    clearInterval(pollTimer);
    pollTimer = 0;
}

function startPolling() {
    stopPolling();
    pollTimer = setInterval(() => bus.emit('refresh', { source: 'poll' }), POLL_MS);
}

function updateRate() {
    const cutoff = Date.now() - 60000;
    while (recent.length && recent[0] < cutoff) recent.shift();
    store.set('rate', everOpened ? recent.length : null);
}

function close() {
    if (es) {
        es.onopen = es.onmessage = es.onerror = null;
        es.close();
        es = null;
    }
    clearTimeout(graceTimer);
    graceTimer = 0;
}

function open() {
    close();
    if (!enabled || document.hidden) return;
    if (!('EventSource' in window)) {
        setState('polling');
        startPolling();
        return;
    }
    if (!everOpened) setState('connecting');
    es = new EventSource('/stream');
    es.onopen = () => {
        const wasDown = store.get('stream') !== 'live';
        clearTimeout(graceTimer);
        graceTimer = 0;
        stopPolling();
        setState('live');
        if (wasDown && everOpened) bus.emit('refresh', { source: 'reconnect' }); // close the gap
        everOpened = true;
    };
    es.onmessage = (e) => {
        let evt = null;
        try { evt = JSON.parse(e.data); } catch (err) { return; }
        recent.push(Date.now());
        updateRate();
        bus.emit('packet', evt);
        tick();
    };
    es.onerror = () => {
        // EventSource retries a dropped connection on its own. But a *refused*
        // reconnect — a non-200 answer, e.g. the server's 503 at the per-address
        // cap or a 502 while it restarts — closes the EventSource for good, and
        // nothing below would reopen it: the page would poll every 5 s for ever.
        if (graceTimer) return;
        if (pollTimer) {
            // Already escalated to polling. If the stream is closed for good,
            // reopen it ourselves after a wait; a stream merely retrying is left be.
            if (es && es.readyState === EventSource.CLOSED) {
                graceTimer = setTimeout(() => {
                    graceTimer = 0;
                    if (enabled && !document.hidden) open();
                }, RETRY_MS);
            }
            return;
        }
        graceTimer = setTimeout(() => {
            graceTimer = 0;
            if (!enabled || document.hidden) return;
            setState(navigator.onLine === false ? 'offline' : 'reconnecting');
            startPolling();
            if (es && es.readyState === EventSource.CLOSED) open();
        }, GRACE_MS);
    };
}

export const sse = {
    start() {
        document.addEventListener('visibilitychange', () => {
            if (document.hidden) {
                close();
                stopPolling();
                tick.cancel();
            } else if (enabled) {
                open();
                bus.emit('refresh', { source: 'visible' });
            }
        });
        window.addEventListener('online', () => { if (enabled && !document.hidden) open(); });
        window.addEventListener('offline', () => { if (enabled) setState('offline'); });
        setInterval(updateRate, 5000);
        // The server decides at connect time whether this client may hear about direct
        // messages, so signing in or out needs a fresh connection.
        let authed = !!store.get('auth').authenticated;
        store.subscribe('auth', (a) => {
            const now = !!(a && a.authenticated);
            if (now === authed) return;
            authed = now;
            if (enabled && !document.hidden && es) open();
        });
        open();
    },
    /** Pause / resume live updates (user toggle). */
    setEnabled(on) {
        enabled = !!on;
        if (enabled) {
            open();
            bus.emit('refresh', { source: 'resume' });
        } else {
            close();
            stopPolling();
            tick.cancel();
            setState('paused');
        }
    },
    get enabled() { return enabled; },
};
