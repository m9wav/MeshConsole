/* Chat view — placeholder. Replace the body of mount() with the real view;
 * keep the exported shape (see views/README.md). Styles go in css/views/chat.css. */

let cleanups = [];

export default {
    id: 'chat',
    title: 'Chat',
    icon: 'messages-square',
    keywords: 'channels messages dm direct',

    mount(el, ctx) {
        ctx.setHTML(el, ctx.html`<div class="pane-scroll">${ctx.ui.emptyState({
            icon: 'messages-square',
            title: 'Chat is on its way',
            text: 'Channels and direct messages, merged into one conversation space.',
        })}</div>`);
    },

    onRoute(params) {},

    unmount() {
        cleanups.forEach((c) => c());
        cleanups = [];
    },
};
