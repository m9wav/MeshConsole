/* View registry. Order = navigation order. `nav` decides where a view is listed:
 * 'primary' (rail + mobile tab bar), 'secondary' (rail foot + "More" on mobile). */
import live from './live.js';
import chat from './chat.js';
import nodes from './nodes.js';
import topology from './topology.js';
import stats from './stats.js';
import tools from './tools.js';
import settings from './settings.js';

export const VIEWS = [
    { ...live, nav: 'primary' },
    { ...chat, nav: 'primary' },
    { ...nodes, nav: 'primary' },
    { ...topology, nav: 'primary' },
    { ...stats, nav: 'primary' },
    { ...tools, nav: 'secondary' },
    { ...settings, nav: 'secondary' },
];

export const DEFAULT_VIEW = 'live';
