/* Runs before first paint (blocking, external so it satisfies script-src 'self').
   Applies the saved theme / density so there is no flash of the wrong theme. */
(function () {
    var root = document.documentElement;
    var prefs = {};
    try { prefs = JSON.parse(localStorage.getItem('mc.prefs') || '{}') || {}; } catch (e) { prefs = {}; }
    var theme = prefs.theme;
    if (theme !== 'dark' && theme !== 'light') {
        theme = (window.matchMedia && window.matchMedia('(prefers-color-scheme: light)').matches) ? 'light' : 'dark';
    }
    root.setAttribute('data-theme', theme);
    root.setAttribute('data-density', prefs.density === 'comfortable' ? 'comfortable' : 'compact');
    var meta = document.querySelector('meta[name="theme-color"]');
    if (meta) meta.setAttribute('content', theme === 'light' ? '#f4f5f7' : '#0b0e13');
})();
