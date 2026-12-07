/* Fetch wrapper: status checks, JSON errors, per-stream request sequencing,
 * CSRF header on every state-changing request. */
import { bus } from './state.js';

export class ApiError extends Error {
    constructor(message, status, data) {
        super(message);
        this.name = 'ApiError';
        this.status = status;
        this.data = data;
    }
}

const streams = new Map(); // stream name -> AbortController

export function isAbort(err) {
    return !!err && (err.name === 'AbortError' || err.code === 20);
}

function buildUrl(path, params) {
    if (!params) return path;
    const qs = new URLSearchParams();
    for (const [k, v] of Object.entries(params)) {
        if (v === undefined || v === null || v === '' || v === false) continue;
        qs.set(k, v === true ? '1' : String(v));
    }
    const s = qs.toString();
    return s ? `${path}?${s}` : path;
}

/**
 * @param {string} method
 * @param {string} path
 * @param {{params?:object, body?:any, stream?:string, signal?:AbortSignal, timeout?:number}} [opts]
 *   stream: name of a logical request stream; starting a new request on the same
 *           stream aborts the previous one, so a slow stale response can never
 *           overwrite a newer one.
 */
async function request(method, path, opts = {}) {
    const { params, body, stream, timeout = 30000 } = opts;
    const ctrl = new AbortController();
    if (stream) {
        const prev = streams.get(stream);
        if (prev) prev.abort();
        streams.set(stream, ctrl);
    }
    if (opts.signal) {
        if (opts.signal.aborted) ctrl.abort();
        else opts.signal.addEventListener('abort', () => ctrl.abort(), { once: true });
    }
    let timedOut = false;
    const timer = timeout ? setTimeout(() => { timedOut = true; ctrl.abort(); }, timeout) : 0;

    const headers = { Accept: 'application/json' };
    const init = { method, headers, signal: ctrl.signal, credentials: 'same-origin', cache: 'no-store' };
    if (method !== 'GET' && method !== 'HEAD') {
        headers['X-Requested-With'] = 'MeshConsole';
        headers['Content-Type'] = 'application/json';
        init.body = JSON.stringify(body ?? {});
    }

    let res;
    try {
        res = await fetch(buildUrl(path, params), init);
    } catch (err) {
        if (timedOut) throw new ApiError('The server took too long to respond.', 0, null);
        if (isAbort(err)) throw err;
        throw new ApiError('Cannot reach the MeshConsole server.', 0, null);
    } finally {
        clearTimeout(timer);
        if (stream && streams.get(stream) === ctrl) streams.delete(stream);
    }

    let data = null;
    const type = res.headers.get('content-type') || '';
    if (type.includes('application/json')) {
        try { data = await res.json(); } catch (e) { data = null; }
    } else if (opts.text) {
        data = await res.text();
    }

    if (!res.ok) {
        let message = (data && (data.error || data.message)) || '';
        if (res.status === 401) {
            message = message || 'Sign in to do that.';
            bus.emit('auth:required', { path });
        } else if (res.status === 403) {
            message = message || 'That request was refused.';
        } else if (res.status === 404) {
            message = message || 'Not found.';
        } else if (res.status === 429) {
            message = message || 'Too many attempts. Wait a moment and try again.';
        } else if (!message) {
            message = `The server returned an error (${res.status}).`;
        }
        throw new ApiError(String(message), res.status, data);
    }
    return data;
}

export const api = {
    get: (path, opts) => request('GET', path, opts),
    post: (path, body, opts) => request('POST', path, { ...(opts || {}), body }),
    /** Abort whatever is in flight on a named stream. */
    cancel(stream) {
        const c = streams.get(stream);
        if (c) c.abort();
    },
    isAbort,
    ApiError,
};
