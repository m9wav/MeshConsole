/* One place for timestamp handling.
 *
 * The server stores naive ISO strings in *its* local time ("2026-12-07T10:55:31.977825").
 * When the server tells us its UTC offset (/status utc_offset_minutes, or /api/health
 * time.utc_offset_minutes) we convert exactly; until then we fall back to treating the
 * string as the viewer's local time (correct whenever both share a timezone).
 * Everything is rendered in the viewer's local time.
 */
import { store } from './state.js';

let serverOffsetMin = null; // minutes east of UTC, null = unknown

export function setServerOffset(minutes) {
    serverOffsetMin = Number.isFinite(minutes) ? minutes : null;
}

const NAIVE = /^(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2})(?::(\d{2})(?:\.(\d+))?)?$/;

/** Parse a server timestamp (naive local ISO, ISO with zone, or epoch seconds/ms). */
export function parseTs(value) {
    if (value === null || value === undefined || value === '') return null;
    if (value instanceof Date) return isNaN(value) ? null : value;
    if (typeof value === 'number') {
        const d = new Date(value < 1e11 ? value * 1000 : value);
        return isNaN(d) ? null : d;
    }
    const s = String(value).trim();
    const m = NAIVE.exec(s);
    if (m) {
        const ms = m[7] ? Math.round(Number('0.' + m[7]) * 1000) : 0;
        const parts = [+m[1], +m[2] - 1, +m[3], +m[4], +m[5], +(m[6] || 0), ms];
        if (serverOffsetMin === null) return new Date(...parts);
        return new Date(Date.UTC(...parts) - serverOffsetMin * 60000);
    }
    const d = new Date(s);
    return isNaN(d) ? null : d;
}

const pad = (n) => String(n).padStart(2, '0');

function hour12() {
    return (store.get('prefs') || {}).clock === '12';
}

/** HH:MM:SS (or h:MM:SS AM) in the viewer's local time. */
export function fmtClock(value, withSeconds = true) {
    const d = parseTs(value);
    if (!d) return '—';
    if (hour12()) {
        const h = d.getHours() % 12 || 12;
        return `${h}:${pad(d.getMinutes())}${withSeconds ? ':' + pad(d.getSeconds()) : ''} ${d.getHours() < 12 ? 'AM' : 'PM'}`;
    }
    return `${pad(d.getHours())}:${pad(d.getMinutes())}${withSeconds ? ':' + pad(d.getSeconds()) : ''}`;
}

const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];

/** "7 Dec 10:55:31" — year added when it is not the current year. */
export function fmtDateTime(value, withSeconds = true) {
    const d = parseTs(value);
    if (!d) return '—';
    const year = d.getFullYear() === new Date().getFullYear() ? '' : ` ${d.getFullYear()}`;
    return `${d.getDate()} ${MONTHS[d.getMonth()]}${year} ${fmtClock(d, withSeconds)}`;
}

/** Clock time for today, "7 Dec 10:55" otherwise. For dense lists. */
export function fmtSmart(value) {
    const d = parseTs(value);
    if (!d) return '—';
    const now = new Date();
    const sameDay = d.getDate() === now.getDate() && d.getMonth() === now.getMonth() && d.getFullYear() === now.getFullYear();
    return sameDay ? fmtClock(d) : `${d.getDate()} ${MONTHS[d.getMonth()]} ${fmtClock(d, false)}`;
}

/** "now", "12s", "5m", "3h", "2d", "4w", "7mo", "2y" */
export function ago(value) {
    const d = parseTs(value);
    if (!d) return '—';
    const s = Math.round((Date.now() - d.getTime()) / 1000);
    if (s < 5) return 'now';
    if (s < 60) return `${s}s`;
    const m = Math.floor(s / 60);
    if (m < 60) return `${m}m`;
    const h = Math.floor(m / 60);
    if (h < 48) return `${h}h`;
    const days = Math.floor(h / 24);
    if (days < 14) return `${days}d`;
    if (days < 60) return `${Math.floor(days / 7)}w`;
    if (days < 730) return `${Math.floor(days / 30)}mo`;
    return `${Math.floor(days / 365)}y`;
}

export function agoLong(value) {
    const a = ago(value);
    return a === 'now' || a === '—' ? a : `${a} ago`;
}

/** List time honouring the "relative time" preference. */
export function fmtList(value) {
    return (store.get('prefs') || {}).relativeTime ? ago(value) : fmtSmart(value);
}

/** Seconds since a timestamp (Infinity when unknown). */
export function ageSeconds(value) {
    const d = parseTs(value);
    return d ? (Date.now() - d.getTime()) / 1000 : Infinity;
}

/** "3d 4h", "2h 05m", "45s" */
export function fmtDuration(seconds) {
    if (!Number.isFinite(seconds) || seconds < 0) return '—';
    const s = Math.floor(seconds);
    const d = Math.floor(s / 86400);
    const h = Math.floor((s % 86400) / 3600);
    const m = Math.floor((s % 3600) / 60);
    if (d) return `${d}d ${h}h`;
    if (h) return `${h}h ${pad(m)}m`;
    if (m) return `${m}m ${pad(s % 60)}s`;
    return `${s}s`;
}

/** Date -> value for <input type="datetime-local"> in the viewer's local time. */
export function toLocalInput(date) {
    const d = parseTs(date) || new Date();
    return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}T${pad(d.getHours())}:${pad(d.getMinutes())}`;
}

/** Viewer-local Date -> naive ISO string in *server* local time (for start/end query params). */
export function toServerNaive(date) {
    const d = parseTs(date);
    if (!d) return '';
    const shifted = serverOffsetMin === null
        ? new Date(d.getTime() - d.getTimezoneOffset() * 60000)
        : new Date(d.getTime() + serverOffsetMin * 60000);
    return shifted.toISOString().slice(0, 19);
}

export const time = {
    parseTs, fmtClock, fmtDateTime, fmtSmart, fmtList, ago, agoLong, ageSeconds, fmtDuration,
    toLocalInput, toServerNaive, setServerOffset,
};
