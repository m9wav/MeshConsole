/* Authentication: status, sign-in modal (a real <form>), sign-out, requireAuth(). */
import { api } from './api.js';
import { store, bus } from './state.js';
import { html, icon } from './dom.js';
import { openModal, toast } from './ui.js';

let loginPromise = null;

async function refresh() {
    try {
        const s = await api.get('/auth/status', { stream: 'auth-status' });
        store.set('auth', {
            required: !!s.auth_required,
            authenticated: !!s.authenticated,
            // Older servers do not send these: assume a configured, transmitting, public instance.
            configured: s.auth_configured !== false,
            transmit_enabled: s.transmit_enabled !== false,
            public_read: s.public_read !== false,
            // First-run setup: no password exists yet and this browser may choose it.
            setup_available: !!s.setup_available,
            // The password was chosen in the browser, so it can be changed in Settings.
            password_changeable: !!s.password_changeable,
            known: true,
        });
    } catch (e) {
        if (!api.isAbort(e)) store.patch('auth', { known: true });
    }
    return store.get('auth');
}

const PW_MIN = 8;
const PW_MAX = 128;

function waitText(err) {
    const wait = Number(err.data && err.data.retry_after);
    return wait > 0
        ? `Too many attempts. Try again in ${wait >= 90 ? `${Math.ceil(wait / 60)} minutes` : `${Math.ceil(wait)} seconds`}.`
        : 'Too many attempts. Wait a few minutes before trying again.';
}

/** Client-side check of a new password and its confirmation; '' when fine. */
function newPasswordProblem(pw, again) {
    if (!pw) return ['new', 'Choose a password.'];
    if (pw.length < PW_MIN) return ['new', `Use at least ${PW_MIN} characters.`];
    if (pw.length > PW_MAX) return ['new', `Use at most ${PW_MAX} characters.`];
    if (pw !== again) return ['again', 'The two passwords do not match.'];
    return null;
}

let setupPromise = null;

/** First-run setup: choose the operator password. Resolves true once it is set. */
function setup() {
    if (setupPromise) return setupPromise;
    setupPromise = new Promise((resolve) => {
        let done = false;
        const modal = openModal({
            title: 'Welcome to MeshConsole',
            className: 'modal-setup',
            body: html`
                <form class="auth-form" id="setup-form" novalidate>
                    <p>Choose an operator password to finish setting up this station.</p>
                    <p class="muted">It protects sending messages, running traceroutes and reading direct messages.
                       Viewing the live mesh stays open to everyone on your network.</p>
                    <input type="text" name="username" value="operator" autocomplete="username" hidden>
                    <div class="field">
                        <label for="setup-password">Operator password</label>
                        <input class="input" id="setup-password" name="new-password" type="password" autocomplete="new-password"
                               minlength="${PW_MIN}" maxlength="${PW_MAX}" required autofocus aria-describedby="setup-hint setup-error-new">
                        <div class="field-hint" id="setup-hint">At least ${PW_MIN} characters.</div>
                        <div class="field-error" id="setup-error-new" role="alert"></div>
                    </div>
                    <div class="field">
                        <label for="setup-again">Repeat it</label>
                        <input class="input" id="setup-again" name="confirm-password" type="password" autocomplete="new-password"
                               maxlength="${PW_MAX}" required aria-describedby="setup-error-again">
                        <div class="field-error" id="setup-error-again" role="alert"></div>
                    </div>
                </form>`,
            footer: html`<button class="btn" type="button" data-modal-close>Not now</button>
                <button class="btn btn-primary" type="submit" form="setup-form" id="setup-submit">${icon('key-round')} Set password</button>`,
            onClose: () => {
                setupPromise = null;
                try { sessionStorage.setItem('mc.setup-seen', '1'); } catch (e) { /* private mode */ }
                if (!done) {
                    resolve(false);
                    toast.info('MeshConsole is read-only for now. Use the lock button to choose a password later.');
                }
            },
        });
        const q = (sel) => modal.el.querySelector(sel);
        const pw = q('#setup-password');
        const again = q('#setup-again');
        const errs = { new: q('#setup-error-new'), again: q('#setup-error-again') };
        const submit = q('#setup-submit');
        const fail = (field, text) => {
            errs.new.textContent = field === 'new' ? text : '';
            errs.again.textContent = field === 'again' ? text : '';
            (field === 'again' ? again : pw).focus();
        };
        q('#setup-form').addEventListener('submit', async (e) => {
            e.preventDefault();
            const problem = newPasswordProblem(pw.value, again.value);
            if (problem) return fail(problem[0], problem[1]);
            submit.disabled = true;
            fail('', '');
            try {
                await api.post('/auth/setup', { password: pw.value });
                done = true;
                store.patch('auth', {
                    required: true, authenticated: true, configured: true, transmit_enabled: true,
                    setup_available: false, password_changeable: true, known: true,
                });
                resolve(true);
                modal.close();
                toast.ok('Operator password set. You are signed in.');
            } catch (err) {
                if (err.status === 409) {
                    // Someone else got there first: fall back to the ordinary sign-in.
                    done = true;
                    modal.close();
                    toast.warn('An operator password has already been set on this station.');
                    await refresh();
                    resolve(false);
                } else if (err.status === 429) fail('new', waitText(err));
                else if (err.status === 403) {
                    fail('new', (err.data && err.data.error) || 'Setup is not available from this device.');
                    refresh();
                } else fail('new', (err.data && err.data.error) || err.message || 'The password could not be saved.');
            } finally {
                submit.disabled = false;
            }
        });
    });
    return setupPromise;
}

/** Show the welcome dialog once per browser session when first-run setup is on offer. */
function offerSetup() {
    const a = store.get('auth');
    if (!a.known || !a.setup_available) return;
    try { if (sessionStorage.getItem('mc.setup-seen')) return; } catch (e) { /* private mode: show it */ }
    setup();
}

/** Change the browser-set operator password. Resolves true once changed. */
function changePassword() {
    return new Promise((resolve) => {
        let done = false;
        const modal = openModal({
            title: 'Change operator password',
            body: html`
                <form class="auth-form" id="pwchange-form" novalidate>
                    <p class="muted">Every other signed-in browser is signed out when the password changes.</p>
                    <input type="text" name="username" value="operator" autocomplete="username" hidden>
                    <div class="field">
                        <label for="pwchange-current">Current password</label>
                        <input class="input" id="pwchange-current" name="password" type="password" autocomplete="current-password"
                               required autofocus aria-describedby="pwchange-error-current">
                        <div class="field-error" id="pwchange-error-current" role="alert"></div>
                    </div>
                    <div class="field">
                        <label for="pwchange-new">New password</label>
                        <input class="input" id="pwchange-new" name="new-password" type="password" autocomplete="new-password"
                               minlength="${PW_MIN}" maxlength="${PW_MAX}" required aria-describedby="pwchange-hint pwchange-error-new">
                        <div class="field-hint" id="pwchange-hint">At least ${PW_MIN} characters.</div>
                        <div class="field-error" id="pwchange-error-new" role="alert"></div>
                    </div>
                    <div class="field">
                        <label for="pwchange-again">Repeat the new password</label>
                        <input class="input" id="pwchange-again" name="confirm-password" type="password" autocomplete="new-password"
                               maxlength="${PW_MAX}" required aria-describedby="pwchange-error-again">
                        <div class="field-error" id="pwchange-error-again" role="alert"></div>
                    </div>
                </form>`,
            footer: html`<button class="btn" type="button" data-modal-close>Cancel</button>
                <button class="btn btn-primary" type="submit" form="pwchange-form" id="pwchange-submit">${icon('key-round')} Change password</button>`,
            onClose: () => { if (!done) resolve(false); },
        });
        const q = (sel) => modal.el.querySelector(sel);
        const inputs = { current: q('#pwchange-current'), new: q('#pwchange-new'), again: q('#pwchange-again') };
        const errs = { current: q('#pwchange-error-current'), new: q('#pwchange-error-new'), again: q('#pwchange-error-again') };
        const submit = q('#pwchange-submit');
        const fail = (field, text) => {
            Object.keys(errs).forEach((k) => { errs[k].textContent = k === field ? text : ''; });
            if (inputs[field]) { inputs[field].focus(); inputs[field].select(); }
        };
        q('#pwchange-form').addEventListener('submit', async (e) => {
            e.preventDefault();
            if (!inputs.current.value) return fail('current', 'Enter the current password.');
            const problem = newPasswordProblem(inputs.new.value, inputs.again.value);
            if (problem) return fail(problem[0], problem[1]);
            submit.disabled = true;
            fail('', '');
            try {
                await api.post('/auth/change-password', { current: inputs.current.value, new: inputs.new.value });
                done = true;
                resolve(true);
                modal.close();
                toast.ok('Operator password changed. Other browsers were signed out.');
            } catch (err) {
                const field = err.data && err.data.field;
                if (err.status === 401 && field === 'current') fail('current', 'That is not the current password.');
                else if (err.status === 401) { done = true; modal.close(); resolve(false); toast.warn('Your session ended. Sign in and try again.'); }
                else if (err.status === 429) fail('current', waitText(err));
                else fail(field === 'current' ? 'current' : 'new', (err.data && err.data.error) || err.message || 'The password could not be changed.');
            } finally {
                submit.disabled = false;
            }
        });
    });
}

/** Show the sign-in dialog. Resolves true once signed in, false if dismissed. */
function login(reason = '') {
    if (loginPromise) return loginPromise;
    if (store.get('auth').known && store.get('auth').setup_available) return setup();
    if (store.get('auth').known && store.get('auth').configured === false) {
        // No operator password on the server: a sign-in form could never succeed.
        openModal({
            title: 'Operator password not set',
            body: html`<div class="auth-form">
                <p>Sending messages, traceroutes, direct messages and exports are <strong>disabled</strong> on this
                   MeshConsole because no operator password has been configured.</p>
                <p class="muted">Set <span class="code code-inline">auth_password</span> in the
                   <span class="code code-inline">[Security]</span> section of <span class="code code-inline">config.ini</span>
                   and restart the service. The live feed stays readable without it.</p>
            </div>`,
            footer: html`<button class="btn btn-primary" type="button" data-modal-close>OK</button>`,
        });
        return Promise.resolve(false);
    }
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
                store.patch('auth', { required: true, authenticated: true, known: true });
                resolve(true);
                modal.close();
                toast.ok('Signed in.');
            } catch (err) {
                if (err.status === 401) error.textContent = 'That password is not right.';
                else if (err.status === 429) error.textContent = waitText(err);
                else if (err.status === 403) {
                    store.patch('auth', { configured: false, transmit_enabled: false, setup_available: !!(err.data && err.data.setup_available) });
                    error.textContent = 'No operator password is set on this server, so sign-in is disabled.';
                } else if (err.status === 400) error.textContent = 'Sign-in is not configured on this server.';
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

export const auth = { refresh, login, logout, requireAuth, setup, offerSetup, changePassword };
