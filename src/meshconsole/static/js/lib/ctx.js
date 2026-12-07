/* The context object handed to every view's mount(el, ctx). This is the whole
 * surface a view may rely on — see views/README.md. */
import * as dom from './dom.js';
import { api } from './api.js';
import { store, bus, setPref, resolvedTheme } from './state.js';
import { router } from './router.js';
import { time } from './time.js';
import { auth } from './auth.js';
import { nodes, nodeState, isNodeId } from './nodes.js';
import * as packets from './packets.js';
import * as ui from './ui.js';
import { loadLeaflet, loadD3, addBaseLayer } from './libs.js';
import { VirtualList } from './vlist.js';
import { routePathHTML, hopConfidence, hopNodeId } from '../components/route-path.js';
import { mountMiniMap } from '../components/minimap.js';
import { sparkCard } from '../components/sparkline.js';
import { attachNodePicker } from '../components/node-picker.js';
import { openPacket as openPacketDrawer } from '../components/packet-detail.js';
import { openNode as openNodeDrawer } from '../components/node-drawer.js';

const TOKEN_VARS = {
    bg: '--bg', surface1: '--surface-1', surface2: '--surface-2', surface3: '--surface-3', inset: '--surface-inset',
    border: '--border', borderStrong: '--border-strong', text: '--text', text2: '--text-2', text3: '--text-3',
    accent: '--accent', accentSoft: '--accent-soft', mt: '--mt', mtSoft: '--mt-soft', mc: '--mc', mcSoft: '--mc-soft',
    ok: '--ok', warn: '--warn', bad: '--bad', info: '--info', grid: '--grid-line',
    fontUi: '--font-ui', fontMono: '--font-mono',
};

/** Resolved theme tokens for charts/canvas (re-read after the 'theme' bus event). */
function tokens() {
    const cs = getComputedStyle(document.documentElement);
    const out = { theme: resolvedTheme() };
    for (const [k, v] of Object.entries(TOKEN_VARS)) out[k] = cs.getPropertyValue(v).trim();
    return out;
}

export function createContext({ setBadge }) {
    const ctx = {
        // data + navigation
        api, store, bus, router, time, nodes, auth,
        // escaping / DOM helpers
        html: dom.html, raw: dom.raw, esc: dom.esc, setHTML: dom.setHTML, node: dom.node, icon: dom.icon,
        on: dom.on, linkify: dom.linkify, debounce: dom.debounce, throttleMax: dom.throttleMax,
        copyText: dom.copyText, jsonHTML: dom.jsonHTML, safeUrl: dom.safeUrl, cssVar: dom.cssVar,
        // feedback + overlays
        toast: ui.toast,
        ui: {
            openModal: ui.openModal, confirm: ui.confirmDialog, openDrawer: ui.openDrawer, closeDrawer: ui.closeDrawer,
            openPopover: ui.openPopover, closePopover: ui.closePopover,
            emptyState: ui.emptyState, errorState: ui.errorState, skeletonRows: ui.skeletonRows,
        },
        // domain helpers + shared components
        packets, nodeState, isNodeId,
        RoutePath: { html: routePathHTML, confidence: hopConfidence, nodeId: hopNodeId },
        VirtualList, mountMiniMap, sparkCard, attachNodePicker,
        // libraries
        loadLeaflet, loadD3, addBaseLayer, tokens,
        // preferences
        prefs: () => store.get('prefs'), setPref,
        // app actions
        openNode: (id, name) => openNodeDrawer(id, name, ctx),
        openPacket: (p, opts) => openPacketDrawer(p, ctx, opts),
        closeDrawer: ui.closeDrawer,
        requireAuth: (reason) => auth.requireAuth(reason),
        isAuthed: () => { const a = store.get('auth'); return !a.required || a.authenticated; },
        setBadge,
    };
    return ctx;
}
