/* Authentication: status, sign-in modal (a real <form>), sign-out, requireAuth(). */
import { api } from './api.js';
import { store, bus } from './state.js';
import { html, icon } from './dom.js';
import { openModal, toast } from './ui.js';

let loginPromise = null;

async function refresh() {
    try {
        const s = await api.get('/auth/status', { stream: 'auth-status' });
        store.set('auth', { required: !!s.auth_required, authenticated: !!s.authenticated, known: true });
    } catch (e) {
        if (!api.isAbort(e)) store.patch('auth', { known: true });
    }
    return store.get('auth');
}

/** Show the sign-in dialog. Resolves true once signed in, false if dismissed. */
function login(reason = '') {
    if (loginPromise) return loginPromise;
    loginPromise = new Promise((resolve) => {
        let done = false;
        const modal = openModal({
            title: 'Sign in',
            body: html`
                <form class="auth-form" id="auth-form" novalidate>
                    <p class="muted">${reason || 'Sending messages, traceroutes, direct messages and exports need the operator password.'}</p>
                    <input type="text" name="username" value="operator" autocomplete="username" hidden>
                    <div class="field">
                        <label for="auth-password">Password</label>
                        <input class="input" id="auth-password" name="password" type="password" autocomplete="current-password"
                               required autofocus aria-describedby="auth-error">
                        <div class="field-error" id="auth-error" role="alert"></div>
                    </div>
                </form>`,
            footer: html`<button class="btn" type="button" data-modal-close>Cancel</button>
                <button class="btn btn-primary" type="submit" form="auth-form" id="auth-submit">${icon('log-in')} Sign in</button>`,
            onClose: () => {
                loginPromise = null;
                if (!done) resolve(false);
            },
        });
        const form = modal.el.querySelector('#auth-form');
        const input = modal.el.querySelector('#auth-password');
        const error = modal.el.querySelector('#auth-error');
        const submit = modal.el.querySelector('#auth-submit');
        form.addEventListener('submit', async (e) => {
            e.preventDefault();
            const password = input.value;
            if (!password) {
                error.textContent = 'Enter the password.';
                input.focus();
                return;
            }
            submit.disabled = true;
            error.textContent = '';
            try {
                await api.post('/auth/login', { password });
                done = true;
                store.set('auth', { required: true, authenticated: true, known: true });
                resolve(true);
                modal.close();
                toast.ok('Signed in.');
            } catch (err) {
                if (err.status === 401) error.textContent = 'That password is not right.';
                else if (err.status === 429) error.textContent = 'Too many attempts. Wait a minute before trying again.';
                else if (err.status === 400) error.textContent = 'Sign-in is not configured on this server.';
                else error.textContent = err.message || 'Sign-in failed.';
                input.select();
                input.focus();
            } finally {
                submit.disabled = false;
            }
        });
    });
    return loginPromise;
}

async function logout() {
    try {
        await api.post('/auth/logout', {});
    } catch (e) { /* session is cleared client-side regardless */ }
    store.patch('auth', { authenticated: false });
    toast.info('Signed out.');
}

/** Resolve true if the user is (or becomes) authorised for operator actions. */
async function requireAuth(reason) {
    let a = store.get('auth');
    if (!a.known) a = await refresh();
    if (!a.required || a.authenticated) return true;
    return login(reason);
}

// A 401 from any request means the session expired: reflect it in the UI.
bus.on('auth:required', () => {
    const a = store.get('auth');
    if (a.authenticated) store.patch('auth', { authenticated: false, required: true });
});

export const auth = { refresh, login, logout, requireAuth };
