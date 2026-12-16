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

    const headers = { Accept: opts.accept || 'application/json' };
    const init = { method, headers, signal: ctrl.signal, credentials: 'same-origin', cache: 'no-store' };
    if (method !== 'GET' && method !== 'HEAD') {
        headers['X-Requested-With'] = 'MeshConsole';
        headers['Content-Type'] = 'application/json';
        init.body = JSON.stringify(body ?? {});
    }

    const cleanup = () => {
        clearTimeout(timer);
        if (stream && streams.get(stream) === ctrl) streams.delete(stream);
    };

    let res;
    try {
        res = await fetch(buildUrl(path, params), init);
    } catch (err) {
        cleanup();
        if (timedOut) throw new ApiError('The server took too long to respond.', 0, null);
        if (isAbort(err)) throw err;
        throw new ApiError('Cannot reach the MeshConsole server.', 0, null);
    }

    // Keep the timeout (and the stream registration) running until the body has
    // been read. A connection that stalls *after* the headers arrive would
    // otherwise hang the read for ever, freezing the view's refresh loop.
    let data = null;
    try {
        const type = res.headers.get('content-type') || '';
        if (opts.blob && res.ok) {
            return { blob: await res.blob(), type, filename: filenameFrom(res.headers.get('content-disposition')) };
        }
        if (type.includes('application/json')) {
            try { data = await res.json(); } catch (e) { if (timedOut || isAbort(e)) throw e; data = null; }
        } else if (opts.text) {
            data = await res.text();
        }
    } catch (err) {
        if (timedOut) throw new ApiError('The server took too long to respond.', 0, null);
        throw err;                                  // an external abort still propagates as an abort
    } finally {
        cleanup();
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

function filenameFrom(disposition) {
    const m = /filename\*?=(?:UTF-8'')?"?([^";]+)"?/i.exec(disposition || '');
    if (!m) return '';
    try { return decodeURIComponent(m[1]); } catch (e) { return m[1]; }
}

/** Hand a Blob to the browser as a file download. */
function saveBlob(blob, name) {
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = name;
    a.hidden = true;
    document.body.append(a);
    a.click();
    a.remove();
    setTimeout(() => URL.revokeObjectURL(url), 4000);
}

export const api = {
    get: (path, opts) => request('GET', path, opts),
    /** GET a non-JSON body. Resolves {blob, type, filename}; errors are ApiError as usual. */
    blob: (path, opts) => request('GET', path, { timeout: 120000, ...(opts || {}), blob: true }),
    /** GET a file and save it. Resolves {name, size}. */
    async download(path, name, opts) {
        const r = await request('GET', path, { timeout: 120000, ...(opts || {}), blob: true });
        const file = name || r.filename || 'download';
        saveBlob(r.blob, file);
        return { name: file, size: r.blob.size };
    },
    saveBlob,
    post: (path, body, opts) => request('POST', path, { ...(opts || {}), body }),
    /** Abort whatever is in flight on a named stream. */
    cancel(stream) {
        const c = streams.get(stream);
        if (c) c.abort();
    },
    isAbort,
    ApiError,
};
