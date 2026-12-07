/* Topology view — placeholder. Replace the body of mount() with the real view;
 * keep the exported shape (see views/README.md). Styles go in css/views/topology.css. */

let cleanups = [];

export default {
    id: 'topology',
    title: 'Topology',
    icon: 'waypoints',
    keywords: 'map graph cinema network',

    mount(el, ctx) {
        ctx.setHTML(el, ctx.html`<div class="pane-scroll">${ctx.ui.emptyState({
            icon: 'waypoints',
            title: 'Topology is on its way',
            text: 'The mesh map, the topology graph and Mesh Cinema, as three modes of one view.',
        })}</div>`);
    },

    onRoute(params) {},

    unmount() {
        cleanups.forEach((c) => c());
        cleanups = [];
    },
};
