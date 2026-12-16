"""Live-stream and request-timeout behaviour of the front end, exercised in Node.js.

Skipped where Node.js is not installed; CI has it.
"""

import os
import shutil
import subprocess

import pytest

NODE = shutil.which('node')
JS = os.path.normpath(os.path.join(os.path.dirname(__file__), '..', 'src', 'meshconsole', 'static', 'js'))
SSE = os.path.join(JS, 'lib', 'sse.js')
STATE = os.path.join(JS, 'lib', 'state.js')
API = os.path.join(JS, 'lib', 'api.js')
LIVE = os.path.join(JS, 'views', 'live.js')


# A refused reconnect (a non-200 answer: the server's 503 at capacity, or a 502
# while it restarts) closes the EventSource for good.  The stream manager must
# reopen it itself, not poll every 5 s for ever.
SSE_HARNESS = r"""
import assert from 'node:assert/strict';
import { pathToFileURL } from 'node:url';

const noop = () => {};
globalThis.window = globalThis;
globalThis.localStorage = { getItem: () => null, setItem() {}, removeItem() {} };
// navigator is a read-only global in Node; sse.js only reads navigator.onLine,
// which is undefined here (so: treated as online — exactly the path we test).
globalThis.document = { hidden: false, addEventListener: noop, removeEventListener: noop };
globalThis.window.addEventListener = noop;

// virtual clock: run due timers in order when we advance it
let now = 0, seq = 0;
const timers = new Map();
globalThis.setTimeout = (fn, ms = 0) => { const id = ++seq; timers.set(id, { fn, due: now + ms, every: 0 }); return id; };
globalThis.setInterval = (fn, ms = 0) => { const id = ++seq; timers.set(id, { fn, due: now + ms, every: ms || 1 }); return id; };
globalThis.clearTimeout = (id) => { timers.delete(id); };
globalThis.clearInterval = (id) => { timers.delete(id); };
function advance(ms) {
    const end = now + ms;
    for (;;) {
        let pick = null;
        for (const [id, t] of timers) if (t.due <= end && (pick === null || t.due < timers.get(pick).due)) pick = id;
        if (pick === null) break;
        const t = timers.get(pick);
        now = t.due;
        if (t.every) t.due = now + t.every; else timers.delete(pick);
        t.fn();
    }
    now = end;
}

class FakeES {
    constructor(url) { this.url = url; this.readyState = 0; this.onopen = null; this.onmessage = null; this.onerror = null; FakeES.opened += 1; FakeES.current = this; }
    close() { this.readyState = 2; }
}
FakeES.CONNECTING = 0; FakeES.OPEN = 1; FakeES.CLOSED = 2;
FakeES.opened = 0; FakeES.current = null;
globalThis.EventSource = FakeES;

const { sse } = await import(pathToFileURL(process.argv[2]).href);
const { store } = await import(pathToFileURL(process.argv[3]).href);
store.set('auth', { authenticated: false });
const streamState = () => store.get('stream');
const openCurrent = () => { FakeES.current.readyState = FakeES.OPEN; FakeES.current.onopen(); };
const refuseCurrent = () => { FakeES.current.readyState = FakeES.CLOSED; FakeES.current.onerror(); };

sse.start();
assert.equal(FakeES.opened, 1);
openCurrent();                                   // a wall display that was live
assert.equal(streamState(), 'live');

// 1. the stream drops; after the grace it escalates to polling and reopens once
refuseCurrent();
advance(5000);                                   // GRACE_MS
assert.equal(streamState(), 'reconnecting');
assert.equal(FakeES.opened, 2);

// 2. the reopened stream is refused too — the old bug gave up here and polled for ever
refuseCurrent();
assert.equal(FakeES.opened, 2);                  // not reopened immediately
advance(15000);                                  // RETRY_MS
assert.equal(FakeES.opened, 3);                  // retried instead of giving up
assert.equal(streamState(), 'reconnecting');

// 3. the server recovers: the stream opens and polling stops for good
openCurrent();
assert.equal(streamState(), 'live');
const opened = FakeES.opened;
advance(60000);
assert.equal(streamState(), 'live');             // no thrashing back to reconnecting
assert.equal(FakeES.opened, opened);
console.log('ok');
"""


# api.js used to clear its timeout when the headers arrived, so a body that
# stalled afterwards hung the read for ever and froze the view's refresh loop.
API_HARNESS = r"""
import assert from 'node:assert/strict';
import { pathToFileURL } from 'node:url';

globalThis.window = globalThis;
globalThis.localStorage = { getItem: () => null, setItem() {}, removeItem() {} };

// Headers arrive at once; the body never settles until the request is aborted.
globalThis.fetch = async (url, init) => ({
    ok: true, status: 200,
    headers: { get: (h) => (String(h).toLowerCase() === 'content-type' ? 'application/json' : null) },
    json: () => new Promise((_, reject) => {
        init.signal.addEventListener('abort', () => {
            const e = new Error('aborted'); e.name = 'AbortError'; reject(e);
        }, { once: true });
    }),
});

const { api, ApiError } = await import(pathToFileURL(process.argv[2]).href);
const t0 = Date.now();
let caught = null;
try { await api.get('/x', { timeout: 100 }); } catch (e) { caught = e; }
const dt = Date.now() - t0;
assert.ok(caught instanceof ApiError, 'a stalled body should raise an ApiError, got: ' + caught);
assert.match(caught.message, /took too long/);
assert.ok(dt >= 90 && dt < 3000, 'the body timeout should fire (~100ms), not hang; settled in ' + dt + 'ms');
console.log('ok');
"""


@pytest.mark.skipif(NODE is None, reason='Node.js is not installed')
def test_a_refused_reconnect_is_retried_not_polled_for_ever(tmp_path):
    harness = tmp_path / 'sse.mjs'
    harness.write_text(SSE_HARNESS)
    done = subprocess.run([NODE, str(harness), SSE, STATE], capture_output=True, text=True, timeout=60)
    assert done.returncode == 0, done.stderr or done.stdout
    assert done.stdout.strip().endswith('ok')


@pytest.mark.skipif(NODE is None, reason='Node.js is not installed')
def test_a_stalled_response_body_times_out(tmp_path):
    harness = tmp_path / 'api.mjs'
    harness.write_text(API_HARNESS)
    done = subprocess.run([NODE, str(harness), API], capture_output=True, text=True, timeout=60)
    assert done.returncode == 0, done.stderr or done.stdout
    assert done.stdout.strip().endswith('ok')


def test_live_clears_private_messages_on_sign_out():
    # H2: the Live view must react to sign-out, not leave DM rows on screen.
    with open(LIVE, encoding='utf-8') as f:
        js = f.read()
    assert "ctx.store.subscribe('auth'" in js
    # on a signed-out auth change it drops held rows, clears the grid and refetches
    block = js[js.index("ctx.store.subscribe('auth'"):]
    block = block[:block.index('),')]
    assert 'a.authenticated' in block
    assert 'pending = []' in block
    assert 'setRows([])' in block
    assert "refreshHead({ reset: true })" in block
