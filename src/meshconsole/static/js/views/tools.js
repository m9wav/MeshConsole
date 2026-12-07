/* Tools view — placeholder. Replace the body of mount() with the real view;
 * keep the exported shape (see views/README.md). Styles go in css/views/tools.css. */

let cleanups = [];

export default {
    id: 'tools',
    title: 'Tools',
    icon: 'wrench',
    keywords: 'traceroute flood advert export alerts',

    mount(el, ctx) {
        ctx.setHTML(el, ctx.html`<div class="pane-scroll">${ctx.ui.emptyState({
            icon: 'wrench',
            title: 'Tools is on its way',
            text: 'Traceroute, flood advert, export and alerts.',
        })}</div>`);
    },

    onRoute(params) {},

    unmount() {
        cleanups.forEach((c) => c());
        cleanups = [];
    },
};
