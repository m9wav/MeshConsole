/* Stats view — placeholder. Replace the body of mount() with the real view;
 * keep the exported shape (see views/README.md). Styles go in css/views/stats.css. */

let cleanups = [];

export default {
    id: 'stats',
    title: 'Stats',
    icon: 'chart-column',
    keywords: 'statistics charts health telemetry',

    mount(el, ctx) {
        ctx.setHTML(el, ctx.html`<div class="pane-scroll">${ctx.ui.emptyState({
            icon: 'chart-column',
            title: 'Stats is on its way',
            text: 'Network health, traffic charts and per-radio telemetry.',
        })}</div>`);
    },

    onRoute(params) {},

    unmount() {
        cleanups.forEach((c) => c());
        cleanups = [];
    },
};
