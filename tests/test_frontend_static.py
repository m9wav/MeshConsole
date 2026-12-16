"""
Static guards for the no-build frontend.

The web UI ships as plain files (native ES modules, no bundler), so nothing
checks at build time that a referenced file exists or that the strict
Content-Security-Policy can hold.  These tests do, without a browser:

* ``templates/index.html`` carries no inline event handlers and no inline
  script bodies (``script-src 'self'`` would block them anyway, silently);
* HTML only ever reaches the DOM through ``static/js/lib/dom.js``;
* every file ``index.html`` references, every relative ES-module import, every
  ``/static/...`` path in a script and every ``url()`` / ``@import`` in a
  stylesheet resolves to a file that is really there;
* ``static/sw.js`` still has the version placeholder the server stamps;
* every module parses (one stray bracket stops the whole interface from
  starting, and nothing else here would notice).
"""

import json
import os
import re
import shutil
import subprocess
from html.parser import HTMLParser

import pytest

PKG = os.path.normpath(os.path.join(os.path.dirname(__file__), '..', 'src', 'meshconsole'))
STATIC = os.path.join(PKG, 'static')
JS = os.path.join(STATIC, 'js')
CSS = os.path.join(STATIC, 'css')
INDEX = os.path.join(PKG, 'templates', 'index.html')
DOM_JS = os.path.join(JS, 'lib', 'dom.js')


def _read(path):
    with open(path, 'r', encoding='utf-8') as f:
        return f.read()


def _files(root, ext):
    found = []
    for folder, _dirs, names in os.walk(root):
        found.extend(os.path.join(folder, n) for n in names if n.endswith(ext))
    return sorted(found)


def _rel(path):
    return os.path.relpath(path, PKG)


def _strip_js_comments(source):
    """Drop block comments and whole-line ``//`` comments (enough to keep
    documentation examples from being read as code)."""
    source = re.sub(r'/\*.*?\*/', '', source, flags=re.S)
    return re.sub(r'^\s*//.*$', '', source, flags=re.M)


# The app icons are drawn by a route in web.py rather than shipped as files.
_GENERATED = re.compile(r'/static/icon-(?:192|512)\.png')


# index.html writes its scripts, styles and fonts as ``{{ assets }}/...``; the
# server fills that in with ``/static/v-<token>``, which serves the same files.
_ASSETS = '{{ assets }}/'


def _is_static_ref(value):
    return value.startswith(('/static/', _ASSETS))


def _static_file_exists(url):
    """Does a ``/static/...`` URL resolve to a shipped file (or a generated icon)?"""
    path = url.split('?', 1)[0].split('#', 1)[0]
    if path.startswith(_ASSETS):
        path = '/static/' + path[len(_ASSETS):]
    if _GENERATED.fullmatch(path):
        return "'/static/icon-<int:size>.png'" in _read(os.path.join(PKG, 'web.py'))
    return os.path.isfile(os.path.join(STATIC, *path[len('/static/'):].split('/')))


JS_FILES = _files(JS, '.js')
NODE = shutil.which('node')         # present in CI; tests that need it are skipped without it
CSS_FILES = _files(CSS, '.css')


# ── index.html ────────────────────────────────────────────────────

class _Page(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.handlers = []          # (tag, attribute) for every on*= attribute
        self.scripts = []           # [attrs dict, body text] per <script>
        self.refs = []              # (tag, attribute, value) for href / src
        self.js_urls = []
        self._in_script = False

    def handle_starttag(self, tag, attrs):
        for name, value in attrs:
            if re.fullmatch(r'on[a-z]+', name or ''):
                self.handlers.append((tag, name))
            if name in ('href', 'src') and value:
                self.refs.append((tag, name, value))
                if value.strip().lower().startswith('javascript:'):
                    self.js_urls.append((tag, value))
        if tag == 'script':
            self.scripts.append([dict(attrs), ''])
            self._in_script = True

    def handle_endtag(self, tag):
        if tag == 'script':
            self._in_script = False

    def handle_data(self, data):
        if self._in_script and self.scripts:
            self.scripts[-1][1] += data


@pytest.fixture(scope='module')
def page():
    parser = _Page()
    parser.feed(_read(INDEX))
    return parser


class TestIndexTemplate:
    def test_no_inline_event_handlers(self, page):
        assert page.handlers == [], f"inline event handlers in index.html: {page.handlers}"
        # belt and braces: the raw text has no on<event>= attribute either
        assert re.findall(r'\son[a-z]+\s*=', _read(INDEX)) == []

    def test_no_inline_script_bodies(self, page):
        assert page.scripts, "index.html loads no scripts at all"
        for attrs, body in page.scripts:
            assert attrs.get('src'), f"<script> without src: {body[:60]!r}"
            assert body.strip() == '', f"inline script body next to {attrs.get('src')}: {body[:60]!r}"

    def test_no_javascript_urls(self, page):
        assert page.js_urls == []

    def test_every_referenced_file_exists(self, page):
        static_refs = [value for _tag, _name, value in page.refs if _is_static_ref(value)]
        assert len(static_refs) >= 10, "expected the stylesheet and script references"
        missing = [value for value in static_refs if not _static_file_exists(value)]
        assert missing == [], f"index.html references files that do not exist: {missing}"

    def test_references_are_local(self, page):
        """The CSP allows only same-origin scripts and styles."""
        for tag, _name, value in page.refs:
            if tag in ('script', 'link'):
                assert value.startswith(('/', _ASSETS)), f"<{tag}> loads from another origin: {value}"
                assert not value.startswith('//'), f"<{tag}> loads from another origin: {value}"

    def test_scripts_styles_and_fonts_use_the_versioned_address(self, page):
        """Everything the page loads is cached for good, so its address must
        name the version: a release must never be served another's files."""
        checked = 0
        for tag, _name, value in page.refs:
            if value.split('?')[0].endswith(('.js', '.css', '.woff2')):
                assert value.startswith(_ASSETS), f"{value} is not under the versioned address"
                assert '?' not in value, f"{value}: the version belongs in the path, not a query"
                checked += 1
        assert checked >= 10

    def test_vendored_libraries_are_loaded_from_the_versioned_folder(self):
        source = _read(os.path.join(JS, 'lib', 'libs.js'))
        assert "new URL(`../../vendor/${path}`, import.meta.url)" in source
        names = re.findall(r'''vendor\('([^']+)'\)''', source)
        assert len(names) >= 2
        for name in names:
            assert os.path.isfile(os.path.join(STATIC, 'vendor', *name.split('/'))), name

    def test_modules_reach_each_other_relatively(self):
        """A root-relative import would leave the versioned address and be
        revalidated on every page view."""
        offenders = []
        for path in JS_FILES + CSS_FILES:
            if os.sep + 'vendor' + os.sep in path or path.endswith('sw.js'):
                continue
            for value in re.findall(r'''(?:from|import)\s*\(?\s*['"](/[^'"]+)['"]''', _read(path)):
                offenders.append((os.path.relpath(path, STATIC), value))
            for value in re.findall(r'''url\(\s*['"]?(/[^'")]+)''', _read(path)):
                offenders.append((os.path.relpath(path, STATIC), value))
        assert offenders == []


# ── JavaScript modules ────────────────────────────────────────────

_IMPORT_FORMS = (
    re.compile(r'''\bimport\s+(?:[\w*${}\s,]+?\s+from\s+)?(['"])([^'"\n]+)\1'''),     # import x from '…' / import '…'
    re.compile(r'''\bexport\s+(?:\*|\{[^}]*\})\s+from\s+(['"])([^'"\n]+)\1'''),        # export … from '…'
    re.compile(r'''\bimport\s*\(\s*(['"])([^'"\n]+)\1\s*\)'''),                         # import('…')
)


def _imports(path):
    source = _strip_js_comments(_read(path))
    return sorted({m.group(2) for form in _IMPORT_FORMS for m in form.finditer(source)})


class TestModules:
    def test_there_are_modules_to_check(self):
        names = {_rel(p) for p in JS_FILES}
        assert os.path.join('static', 'js', 'app.js') in names
        assert os.path.join('static', 'js', 'lib', 'dom.js') in names, \
            "static/js/lib is missing (is it caught by an ignore rule?)"
        assert sum(len(_imports(p)) for p in JS_FILES) > 40

    @pytest.mark.parametrize('path', JS_FILES, ids=_rel)
    def test_relative_imports_resolve(self, path):
        for spec in _imports(path):
            assert spec.startswith(('./', '../')), \
                f"{_rel(path)} imports {spec!r}: without a bundler only relative paths can resolve"
            target = os.path.normpath(os.path.join(os.path.dirname(path), spec.split('?', 1)[0]))
            assert os.path.isfile(target), f"{_rel(path)} imports {spec!r}, which does not exist"
            assert target.startswith(STATIC + os.sep), f"{_rel(path)} imports from outside static/: {spec!r}"

    @pytest.mark.parametrize('path', JS_FILES, ids=_rel)
    def test_static_paths_in_scripts_exist(self, path):
        for value in re.findall(r'''['"`](/static/[^'"`?#\s$]+)''', _read(path)):
            assert _static_file_exists(value), f"{_rel(path)} refers to {value}, which does not exist"

    @pytest.mark.parametrize('path', [p for p in JS_FILES if p != DOM_JS], ids=_rel)
    def test_html_reaches_the_dom_only_through_dom_js(self, path):
        source = _strip_js_comments(_read(path))
        for sink in (r'\.innerHTML\s*\+?=(?!=)', r'\.outerHTML\s*\+?=(?!=)',
                     r'\binsertAdjacentHTML\s*\(', r'\bdocument\.write(?:ln)?\s*\('):
            hit = re.search(sink, source)
            assert hit is None, (f"{_rel(path)} writes HTML directly ({hit.group(0)!r}); "
                                 f"use html`` + setHTML from lib/dom.js so everything is escaped")

    @pytest.mark.skipif(NODE is None, reason='Node.js is not installed')
    @pytest.mark.parametrize('path', JS_FILES, ids=_rel)
    def test_module_parses(self, path):
        """A syntax error in any one module leaves the page blank."""
        with open(path, 'rb') as source:
            done = subprocess.run([NODE, '--input-type=module', '--check'], stdin=source,
                                  capture_output=True, text=True, timeout=60)
        assert done.returncode == 0, f"{_rel(path)} does not parse:\n{done.stderr[:600]}"

    def test_dom_js_is_where_inner_html_lives(self):
        assert re.search(r'\.innerHTML\s*=', _read(DOM_JS))

    @pytest.mark.parametrize('path', JS_FILES, ids=_rel)
    def test_no_dynamic_code(self, path):
        """``script-src 'self'`` has no 'unsafe-eval'."""
        source = _strip_js_comments(_read(path))
        assert re.search(r'\beval\s*\(|\bnew\s+Function\s*\(', source) is None


# ── Stylesheets ───────────────────────────────────────────────────

class TestStylesheets:
    @pytest.mark.parametrize('path', CSS_FILES, ids=_rel)
    def test_urls_and_imports_resolve(self, path):
        source = re.sub(r'/\*.*?\*/', '', _read(path), flags=re.S)
        targets = re.findall(r'''url\(\s*['"]?([^'")\s]+)['"]?\s*\)''', source)
        targets += re.findall(r'''@import\s+['"]([^'"]+)['"]''', source)
        for target in targets:
            if target.startswith(('data:', '#')):
                continue
            assert not re.match(r'(?:[a-z]+:)?//', target), f"{_rel(path)} loads {target} from another origin"
            clean = target.split('?', 1)[0].split('#', 1)[0]
            resolved = (os.path.join(STATIC, *clean[len('/static/'):].split('/')) if clean.startswith('/static/')
                        else os.path.normpath(os.path.join(os.path.dirname(path), clean)))
            assert os.path.isfile(resolved), f"{_rel(path)} refers to {target}, which does not exist"


# ── Service worker ────────────────────────────────────────────────

class TestServiceWorker:
    def test_version_placeholder_is_present(self):
        source = _read(os.path.join(STATIC, 'sw.js'))
        assert '__VERSION__' in source, "static/sw.js lost the placeholder the server replaces with the version"

    def test_caches_only_the_shell(self):
        """The worker must never answer API, JSON or stream requests itself."""
        source = _strip_js_comments(_read(os.path.join(STATIC, 'sw.js')))
        assert 'self.location.origin' in source           # cross-origin (map tiles) is left alone
        assert "'/static/'" in source
        assert '/static/v-${VERSION}/' in source          # versioned files are answered from the cache
        for live in ('/packets', '/stream', '/api/', '/nodes', '/auth/'):
            assert live not in source, f"sw.js mentions the live route {live}"


# ── Icons ─────────────────────────────────────────────────────────

def _icon_set():
    return set(re.findall(r'^ "([a-z0-9-]+)":', _read(os.path.join(STATIC, 'vendor', 'lucide', 'icons.js')), re.M))


class TestIcons:
    """An icon name that is not in the vendored subset silently draws a question mark."""

    def test_the_subset_is_there(self):
        names = _icon_set()
        assert len(names) > 60 and {'radio', 'map', 'github'} <= names

    @pytest.mark.parametrize('path', JS_FILES, ids=_rel)
    def test_named_icons_exist(self, path):
        source = _strip_js_comments(_read(path))
        used = set(re.findall(r"""\bicon\(\s*'([a-z0-9-]+)'""", source))
        used |= set(re.findall(r"""\bicon:\s*'([a-z0-9-]+)'""", source))
        for a, b in re.findall(r"""\bicon\([^()?]*\?\s*'([a-z0-9-]+)'\s*:\s*'([a-z0-9-]+)'""", source):
            used |= {a, b}
        assert used - _icon_set() == set(), f"{_rel(path)} uses icons that are not vendored"

    def test_template_icons_exist(self):
        used = set(re.findall(r'data-icon="([a-z0-9-]+)"', _read(INDEX)))
        assert used and used - _icon_set() == set()


# ── Brand ─────────────────────────────────────────────────────────

class TestBrand:
    def test_mark_is_drawn_once_and_reused(self):
        source = _read(INDEX)
        assert source.count('<symbol id="brand-mark"') == 1
        assert source.count('<use href="#brand-mark"/>') == 2          # the rail and the phone's top bar
        symbol = source[source.index('<symbol id="brand-mark"'):source.index('</symbol>')]
        assert symbol.count('<circle') == 4                            # four nodes, as in the logo
        assert 'style=' not in symbol

    def test_credit_names_the_author_and_links_the_source(self, page):
        source = _read(INDEX)
        assert '<span class="brand-by">by M9WAV</span>' in source
        assert 'v{{ version }}' in source
        links = [(tag, value) for tag, _name, value in page.refs if value.startswith('https://')]
        assert links == [('a', 'https://github.com/m9wav/MeshConsole')]
        anchor = re.search(r'<a class="rail-link"[^>]*>', source, re.S).group(0)
        assert 'target="_blank"' in anchor and 'rel="noopener noreferrer"' in anchor

    def test_script_drawn_credits_use_the_same_names(self):
        brand = _read(os.path.join(JS, 'lib', 'brand.js'))
        assert "AUTHOR = 'M9WAV'" in brand and "REPO_URL = 'https://github.com/m9wav/MeshConsole'" in brand
        for name in ('app.js', os.path.join('views', 'settings.js')):
            source = _read(os.path.join(JS, name))
            assert 'REPO_URL' in source and 'github.com' not in source, name

    def test_icon_route_draws_the_same_mark(self):
        """The app icon is drawn in Python from the numbers in the template's symbol."""
        symbol = _read(INDEX)
        symbol = symbol[symbol.index('<symbol id="brand-mark"'):symbol.index('</symbol>')]
        circles = re.findall(r'<circle cx="([\d.]+)" cy="([\d.]+)" r="([\d.]+)"', symbol)
        python = _read(os.path.join(PKG, 'web.py'))
        nodes = python[python.index('    nodes = ['):python.index('    links = [')]
        drawn = re.findall(r'\(([\d.]+), ([\d.]+), ([\d.]+)\)', nodes)
        assert [tuple(map(float, c)) for c in circles] == [tuple(map(float, d)) for d in drawn]


# ── Maps ──────────────────────────────────────────────────────────

class TestMaps:
    def test_a_map_loads_as_soon_as_it_is_shown(self):
        """Opening a node or a position packet shows its map without a second click."""
        source = _strip_js_comments(_read(os.path.join(JS, 'components', 'minimap.js')))
        assert 'auto = true' in source
        for name in ('node-drawer.js', 'packet-detail.js'):
            call = re.search(r'mountMiniMap\([^;]*', _read(os.path.join(JS, 'components', name))).group(0)
            assert 'auto' not in call, f"{name} turns the automatic map off"

    def test_live_can_expand_maps_inline(self):
        source = _strip_js_comments(_read(os.path.join(JS, 'views', 'live.js')))
        assert 'lv-f-maps' in source and 'Expand maps' in source
        assert 'heightOf' in source and 'release: releaseRow' in source   # taller rows, and maps are torn down
        assert "maps: mapsOn ? '1' : ''" in source                         # the choice lives in the address
        assert ".lv-map'" in source or '.lv-map' in source



    # OpenStreetMap answers a browser that breaks its tile usage policy with a
    # "403 Access blocked" picture in place of every tile.  The policy
    # (https://operations.osmfoundation.org/policies/tiles/) asks for one exact
    # address and for a Referer on tile requests; the page-wide
    # ``Referrer-Policy: same-origin`` sends none, so the tiles ask for their own.

    # Values of ``referrerpolicy`` that send a Referer to another site.
    _SENDS_A_REFERER = {'no-referrer-when-downgrade', 'origin', 'origin-when-cross-origin',
                        'strict-origin', 'strict-origin-when-cross-origin'}

    def _libs(self):
        return _strip_js_comments(_read(os.path.join(JS, 'lib', 'libs.js')))

    def test_tiles_come_from_the_address_the_policy_names(self):
        url = re.search(r"TILE_URL = '([^']+)'", self._libs()).group(1)
        assert url == 'https://tile.openstreetmap.org/{z}/{x}/{y}.png'

    def test_tile_host_is_allowed_by_the_content_security_policy(self):
        from meshconsole.web import CONTENT_SECURITY_POLICY
        url = re.search(r"TILE_URL = '([^']+)'", self._libs()).group(1)
        host = re.match(r'(https://[^/]+)/', url).group(1)
        img_src = next(d.split() for d in CONTENT_SECURITY_POLICY.split(';') if d.strip().startswith('img-src'))
        assert host in img_src, f"{host} is not in img-src, so the browser would refuse every tile"

    def test_tiles_send_a_referer(self):
        source = self._libs()
        policy = re.search(r"TILE_REFERRER_POLICY = '([^']+)'", source).group(1)
        assert policy in self._SENDS_A_REFERER
        layer = re.search(r'L\.tileLayer\((.*?)\)\.addTo', source, flags=re.S).group(1)
        assert 'referrerPolicy: TILE_REFERRER_POLICY' in layer
        assert 'attribution: TILE_ATTRIBUTION' in layer
        assert 'subdomains' not in layer            # the a/b/c hosts are not the policy's address

    @pytest.mark.skipif(NODE is None, reason='Node.js is not installed')
    def test_the_tile_layer_is_made_with_those_settings(self):
        """Run the real function against a stand-in for Leaflet and read what it asked for."""
        script = (
            "import { pathToFileURL } from 'node:url';"
            "const m = await import(pathToFileURL(process.argv[1]).href);"
            "const seen = {};"
            "const L = { tileLayer: (url, options) => { seen.url = url; seen.options = options;"
            " return { addTo: (map) => { seen.map = map; return 'layer'; } }; } };"
            "seen.returned = m.addBaseLayer(L, 'the map');"
            "console.log(JSON.stringify(seen));"
        )
        done = subprocess.run([NODE, '--input-type=module', '-e', script, os.path.join(JS, 'lib', 'libs.js')],
                              capture_output=True, text=True, timeout=60)
        assert done.returncode == 0, done.stderr[:600]
        seen = json.loads(done.stdout)
        assert seen['url'] == 'https://tile.openstreetmap.org/{z}/{x}/{y}.png'
        assert seen['options']['referrerPolicy'] in self._SENDS_A_REFERER
        assert 'openstreetmap.org/copyright' in seen['options']['attribution']
        assert 'subdomains' not in seen['options']
        assert seen['map'] == 'the map' and seen['returned'] == 'layer'

    def test_the_map_library_honours_the_referrer_option(self):
        """Leaflet sets it on each tile image from 1.9; an older copy would ignore it."""
        leaflet = _read(os.path.join(STATIC, 'vendor', 'leaflet', 'leaflet.js'))
        assert re.search(r'\.referrerPolicy\s*=\s*this\.options\.referrerPolicy', leaflet)

    def test_every_map_uses_the_one_tile_layer(self):
        """A tile layer made anywhere else would go out without the Referer."""
        makers = [_rel(path) for path in JS_FILES if 'tileLayer(' in _strip_js_comments(_read(path))]
        assert makers == [os.path.join('static', 'js', 'lib', 'libs.js')]


class TestChatNotes:
    """Notes about running the station are for its operator, not for visitors."""

    CHAT = os.path.join(JS, 'views', 'chat.js')

    def _composer(self):
        source = _read(self.CHAT)
        start = source.index('function renderComposer()')
        return source[start:source.index('\nfunction ', start + 1)]

    def test_join_advice_needs_a_signed_in_operator(self):
        composer = self._composer()
        signed_out = composer.index('Sign in as the operator to send')
        assert signed_out < composer.index('Listening only.')

    def test_signed_out_every_channel_gets_the_same_composer(self):
        """Nothing about the channel is looked at before the sign-in prompt."""
        composer = self._composer()
        before = composer[:composer.index('Sign in as the operator to send')]
        assert 'findChannel' not in before and '_listened' not in before

    def test_radio_advice_needs_a_signed_in_operator(self):
        composer = self._composer()
        signed_out = composer.index('Sign in as the operator to send')
        assert signed_out < composer.index('no connected radio carries this channel')

    def test_channel_details_keep_station_notes_for_the_operator(self):
        source = _read(self.CHAT)
        start = source.index('function openChannelInfo()')
        body = source[start:source.index('const m = ctx.ui.openModal', start)]
        gate = body.index(": !canOperate() ? ''")
        assert gate < body.index('configured on the radio itself')
        assert gate < body.index('only its history is available')


class TestListenedChannelsLookTheSame:
    """A channel the radios only listen to is shown like one of the station's own."""

    CHAT = os.path.join(JS, 'views', 'chat.js')

    def _function(self, name):
        source = _read(self.CHAT)
        start = source.index(f'function {name}(')
        return source[start:source.index('\nfunction ', start + 1)]

    def test_no_styling_of_its_own(self):
        assert 'overheard' not in _read(os.path.join(CSS, 'views', 'chat.css')).lower()
        assert 'is-overheard' not in _read(self.CHAT)

    def test_a_message_is_drawn_without_asking_which_kind_of_channel(self):
        body = self._function('buildMsg')
        assert 'overheard' not in body and '_listened' not in body
        assert 'nodeRef(who.id, who.name)' in body            # the sender is a node to click, as anywhere
        assert 'senderRef(who.name)' in body                  # ...and so is one known by name only

    def test_the_only_mark_on_a_row_is_for_the_operator(self):
        row = self._function('channelRow')
        assert row.count('_listened') == 1
        assert 'c._listened && canOperate()' in row

    def test_one_list_holds_both_kinds(self):
        assert 'channels.concat(listened)' in _read(self.CHAT)
        listing = self._function('renderList')
        assert 'listedChannels(' in listing and listing.count('.map(channelRow)') == 2      # the list, and the spare slots



class TestChannelSendersOpen:
    """Whoever sent a channel message can be clicked, in Chat and in the packet list,
    and a packet's panel shows the words its row does."""

    PACKETS = os.path.join(JS, 'lib', 'packets.js')
    DETAIL = os.path.join(JS, 'components', 'packet-detail.js')
    DRAWER = os.path.join(JS, 'components', 'node-drawer.js')

    def test_one_reading_of_a_text_packet_for_the_row_and_the_panel(self):
        packets, detail = _read(self.PACKETS), _read(self.DETAIL)
        assert 'export function packetText(p)' in packets
        assert 'p.channel_text' in packets[packets.index('export function packetText(p)'):][:300]
        assert 'const text = packetText(p);' in packets[packets.index('export function packetSummary('):]
        assert 'const text = packetText(p);' in detail
        assert '(no text)' not in detail                     # says why instead, when there is nothing to read

    def test_a_sender_known_by_name_is_a_button(self):
        packets = _read(self.PACKETS)
        ref = packets[packets.index('export function senderRef('):packets.index('export function fromRef(')]
        assert 'data-node-id="${id}"' in ref and 'data-sender="${label}"' in ref
        assert "kind: 'sender'" in packets[packets.index('export function packetParties('):]
        assert "'[data-sender]'" in _read(os.path.join(JS, 'app.js'))

    def test_the_packet_list_uses_it(self):
        assert 'fromRef(p)' in _read(os.path.join(JS, 'views', 'live.js'))
        assert "fromRef(p, { cls: 'pd-name' })" in _read(self.DETAIL)

    def test_a_name_opens_the_same_panel_as_a_node(self):
        drawer = _read(self.DRAWER)
        opener = drawer[drawer.index('export function openNode('):]
        assert 'isSenderName(id)' in opener and 'channel nickname' not in drawer
        assert 'nodes.named(d.id)' in drawer and 'nodes.similar(d.id)' in drawer
        # No key to address: nothing to message or trace.
        gate = drawer.index("${byName ? html`<p class=\"muted nd-note\">")
        assert gate < drawer.index('data-nd="dm"')



class TestMessagePathAndPeople:
    """A chat message opens the way it took to get here, and a channel lists who has been on it."""

    CHAT = os.path.join(JS, 'views', 'chat.js')
    DETAIL = os.path.join(JS, 'components', 'packet-detail.js')
    PATHMAP = os.path.join(JS, 'components', 'path-map.js')
    ROUTE = os.path.join(JS, 'components', 'route-path.js')

    def test_the_hop_count_on_a_message_opens_its_packet(self):
        chat = _read(self.CHAT)
        bits = chat[chat.index('function metaBits('):chat.index('function buildMsg(')]
        assert 'data-msg-packet="${m.packet_id}"' in bits
        assert "'[data-msg-packet]'" in chat and '/api/packet/' in chat and 'ctx.openPacket(d.packet)' in chat

    def test_the_packet_panel_reads_the_path_from_the_server_and_draws_it(self):
        detail = _read(self.DETAIL)
        assert "api.get('/api/path'" in detail and 'mountPathMap(mapHost, d)' in detail
        assert 'routePathHTML(hops)' in detail              # chips and map say the same thing
        # A delivered message gives a mode where the receive log gives a size.  The
        # reading is shared with the Live log, which names who each copy came from.
        assert 'const path = packetPath(p);' in detail
        packets = _read(os.path.join(JS, 'lib', 'packets.js'))
        reading = packets[packets.index('export function packetPath('):]
        reading = reading[:reading.index('\n}\n')]
        assert 'path_hash_size' in reading and 'path_hash_mode' in reading

    def test_a_packet_with_hops_but_no_path_says_so(self):
        detail = _read(self.DETAIL)
        assert 'The radio did not report which repeaters those were.' in detail
        assert 'Heard directly: no repeater passed this on.' in detail

    def test_the_map_draws_only_named_and_placed_hops(self):
        source = _read(self.PATHMAP)
        assert "h.how !== 'unknown'" in source
        assert 'b.step - a.step === 1' in source            # dashed where it bridges hops it cannot show
        assert 'tip.textContent' in source                   # names go in as text, never as markup

    def test_an_unnamed_hop_shows_no_guess(self):
        route = _read(self.ROUTE)
        # The repeaters the reader says a hop could be are never put on its chip.
        # The one name an unconfirmed hop can carry is handed to it (`guess`):
        # the packet list's reading of the last hop, drawn as a guess.
        assert "if (hop.how) return hop.how === 'unknown' ? (hop.guess ? 'mid' : 'none') : 'high';" in route
        assert "const guess = hop.how === 'unknown' && hop.guess ? hop.guess : null;" in route
        assert "hop.how === 'unknown' ? ''" in route

    def test_a_long_list_of_people_can_be_searched(self):
        chat = _read(self.CHAT)
        panel = chat[chat.index('function openPeople('):chat.index('async function openMessagePacket(')]
        assert 'people.length > PEOPLE_FIND_FROM' in panel and 'data-people-find' in panel
        assert 'li.hidden = !hit' in panel
        assert '.cm-people-list li[hidden] { display: none; }' in _read(os.path.join(CSS, 'views', 'chat.css'))

    def test_a_channel_lists_who_has_been_on_it(self):
        chat = _read(self.CHAT)
        assert 'const PEOPLE_DAYS = 7;' in chat and '/channel-people/' in chat
        row = chat[chat.index('function personRow('):chat.index('function openPeople(')]
        # A person is a node: shown the same way whichever kind of sender it is.
        assert 'ctx.packets.nodeRef(p.id, p.name)' in row and 'ctx.packets.senderRef(' in row
        assert 'name only' not in row.lower()




class TestOnePacketOnce:
    """The Live log lists a packet once, however many times it was heard, and
    the other times open under it."""

    LIVE = os.path.join(JS, 'views', 'live.js')
    DETAIL = os.path.join(JS, 'components', 'packet-detail.js')
    CSS = os.path.join(STATIC, 'css', 'views', 'live.css')

    def test_the_list_is_made_of_packets_and_paged_by_rows(self):
        live = _read(self.LIVE)
        assert 'groups = groupCopies(rows);' in live and 'vlist.setItems(groups, flash);' in live
        # the server pages by rows: what has been loaded is counted in rows, not packets
        assert 'const offset = rows.length + pending.length;' in live
        assert "key: (g) => g.key, create: createRow, update: drawCopies" in live

    def test_a_row_becomes_the_copy_heard_first_when_that_copy_comes_in_late(self):
        # A radio on another computer posts what it heard a moment later: the copy heard first
        # can come in after the row is drawn. The row is kept (its key, its place, open or
        # shut) and its own line is drawn again from that copy.
        live = _read(self.LIVE)
        draw = live[live.index('function drawCopies('):live.index('function toggleCopies(')]
        assert 'const head = headOf(g);' in draw
        assert 'if (el._head !== head) {' in draw and 'drawHead(el, g);' in draw
        head = live[live.index('function drawHead('):live.index('function copiesHTML(')]
        for cell in ('.lv-time', '.lv-sum', '.lv-sig', '.lv-hops'):
            assert f"el.querySelector('{cell}')" in head
        made = live[live.index('function createRow('):live.index('const uniqMode')]
        assert made.index('el._head = headOf(g);') < made.index('drawCopies(el, g);')
        # what the line shows changes with the copy heard first, and with every further copy
        assert "const headOf = (g) => `${packetKey(g.p)}:${g.copies.length}:${g.copies.length > 1 ? packetKey(strongestCopy(g.copies)) : ''}`;" in live
        # the delays under a packet count from the copy heard first
        subs = live[live.index('function copiesHTML('):live.index('function copiesTip(')]
        assert 'const t0 = packetTime(g.p);' in subs

    def test_a_packet_heard_more_than_once_shows_its_strongest_copy(self):
        # How strong is one copy's. On the packet's own line it is that of the strongest
        # copy, said to be so; each copy under the row has its own.
        live = _read(self.LIVE)
        head = live[live.index('function headSignal('):live.index('const headOf')]
        assert 'if (g.copies.length < 2) return signalHTML(g.p);' in head
        assert 'const best = strongestCopy(g.copies);' in head
        assert "signalHTML(best, { note: `Strongest of ${g.copies.length} copies${by ? `, heard by ${by}` : ''}` })" in head
        made = live[live.index('function createRow('):live.index('const uniqMode')]
        assert '<span class="lv-sig" role="gridcell">${headSignal(g)}</span>' in made
        drawn = live[live.index('function drawHead('):live.index('function copiesHTML(')]
        assert "setHTML(el.querySelector('.lv-sig'), headSignal(g));" in drawn
        subs = live[live.index('function copiesHTML('):live.index('function copiesTip(')]
        assert '<span class="lv-sub-sig">${signalHTML(c)}</span>' in subs

    def test_a_short_first_page_is_topped_up(self):
        live = _read(self.LIVE)
        head = live[live.index('async function refreshHead('):live.index('function nearEnd(')]
        more = live[live.index('async function loadMore('):live.index('function renderNetOptions(')]
        assert 'nearEnd()) loadMore();' in head and 'nearEnd()) loadMore();' in more

    def test_the_count_opens_the_copies_and_each_opens_its_own_panel(self):
        live = _read(self.LIVE)
        assert "e.target.closest('[data-copies]')" in live and 'toggleCopies(rowEl)' in live
        assert "openCopy(g, Number(copy.dataset.copy))" in live
        assert 'ctx.openPacket(g.copies[i] || g.p, many ? { copies: g.copies } : undefined)' in live
        assert "e.key === 'ArrowRight' || e.key === 'ArrowLeft'" in live
        # a copy on a direct route does not say who it was heard from
        via = live[live.index('function viaHTML('):live.index('function copiesHTML(')]
        assert 'pathTravelled(c)' in via and "'/api/path'" in live

    def test_a_repeater_the_links_do_not_confirm_is_named_as_the_rest_of_the_log_names_it(self):
        live = _read(self.LIVE)
        name = live[live.index('function fromHTML('):live.index('function readPath(')]
        # the confirmed name first; else the list's own reading, marked as a guess; else the ID
        confirmed, guess, bare = (name.index("hop.how !== 'unknown'"), name.index('pathGuess.get(key)'),
                                  name.index('class="mono"'))
        assert confirmed < guess < bare
        assert 'class="guess-mark"' in name and 'node-guess' in name
        via = live[live.index('function viaHTML('):live.index('function copiesHTML(')]
        assert 'lastHopGuess(c, path)' in via

    def test_the_packet_panel_names_the_last_repeater_the_same_way(self):
        # One rule for both places: a line in Live and the panel's path list.
        packets = _read(os.path.join(JS, 'lib', 'packets.js'))
        rule = packets[packets.index('function ownLastHop('):packets.index('export function guessReason(')]
        assert 'pathTravelled(p)' in rule and 'hops.length !== path.hops' in rule and 'likelyHop(hops[hops.length - 1])' in rule
        # a path of one hop borrows the name the longer paths in the list give its repeater
        assert 'const LEND_FROM = 3;' in rule and 'path.hops === 1 ? lastHopsKnown.get(' in rule
        live = _read(os.path.join(JS, 'views', 'live.js'))
        rows = live[live.index('function setRows('):live.index('function flushPending(')]
        assert rows.index('lentNames = rememberLastHops(rows);') < rows.index('groups = groupCopies(rows);')
        assert '`1:${lentNames}`' in live                       # open lines are drawn again when a lent name changes
        detail = _read(os.path.join(JS, 'components', 'packet-detail.js'))
        mount = detail[detail.index('function mountPath('):detail.index('function render(')]
        assert 'const hops = withLastHopGuess(read, p, path);' in mount
        assert 'pathNote(hops)' in mount and 'routePathHTML(hops)' in mount
        # the map is given the server's answer as it came: it draws only confirmed repeaters
        assert 'mountPathMap(mapHost, d)' in mount
        chips = _read(os.path.join(JS, 'components', 'route-path.js'))
        assert "hop.guess ? 'mid' : 'none'" in chips and 'class="guess-mark"' in chips
        assert "guess: ['Probable, not confirmed', 'badge-warn']" in chips

    def test_new_packets_are_counted_not_new_rows(self):
        live = _read(self.LIVE)
        pill = live[live.index('function renderPill('):live.index('function renderPause(')]
        assert 'const n = pendingPackets();' in pill

    def test_the_panel_lists_every_time_it_was_heard(self):
        detail = _read(self.DETAIL)
        assert 'copiesSection(p, many, ctx)' in detail and "'[data-pd-copy]'" in detail
        assert 'openPacket(other, ctx, { copies: many })' in detail

    def test_the_copies_lie_on_the_rows_own_columns(self):
        css = _read(self.CSS)
        assert css.count('grid-template-columns: var(--lv-cols);') == 2          # the row, and a copy under it
        for rule in ('.lv-heard {', '.lv-subs {', '.lv-sub {', '.pd-copy {'):
            assert rule in css, rule

    def test_the_panels_list_is_a_table(self):
        # Its lines share their columns, so a longer signal or name in one
        # line does not move the columns of that line alone.
        css = _read(self.CSS)
        table = css[css.index('.pd-copies {'):css.index('.pd-copy:hover')]
        assert 'grid-template-columns: auto minmax(0, 1fr) auto auto;' in table
        assert 'grid-column: 1 / -1;' in table and 'grid-template-columns: subgrid;' in table
        assert '@supports not (grid-template-columns: subgrid)' in table


class TestBackboneMap:
    """Topology's Backbone mode: the busiest trunks, and traffic crossing them live."""

    MODE = os.path.join(JS, 'views', 'topology', 'backbone.js')

    def test_it_is_a_mode_of_topology_loaded_when_opened(self):
        topology = _read(os.path.join(JS, 'views', 'topology.js'))
        assert "{ id: 'backbone', label: 'Backbone'" in topology and "import('./topology/backbone.js')" in topology

    def test_it_draws_what_the_server_counted_and_nothing_else(self):
        mode = _read(self.MODE)
        assert "ctx.api.get('/api/backbone'" in mode
        assert 'decode_route' not in mode and 'route_hops' not in mode and 'evt.trail' not in mode

    def test_a_repeater_opens_with_a_click_and_so_does_each_end_of_a_trunk(self):
        mode = _read(self.MODE)
        assert "n.marker.on('click', () => ctx.openNode(n.id, n.name));" in mode
        assert "open.addEventListener('click', () => ctx.openNode(end.id, end.name));" in mode

    def test_live_packets_cross_the_trunks_they_were_counted_on(self):
        mode = _read(self.MODE)
        assert 'if (map && evt && Array.isArray(evt.steps) && evt.steps.length) arrive(evt.steps);' in mode
        assert 'byPair.get(pairKey(String(step[0]), String(step[1])))' in mode

    def test_nothing_moves_for_someone_who_asked_for_no_motion(self):
        mode = _read(self.MODE)
        assert 'if (!document.hidden && !still) pulse(' in mode and 'if (!still && !t.long) {' in mode
        css = _read(os.path.join(CSS, 'views', 'topology.css'))
        reduced = css[css.rindex('@media (prefers-reduced-motion: reduce)'):]
        assert '.bb-flow' in reduced and 'animation: none' in reduced

    def test_a_trunk_too_long_for_radio_is_drawn_as_doubtful_and_says_why(self):
        mode = _read(self.MODE)
        assert 't.long = t.km > LONG_KM;' in mode and "dashArray: t.long ? '2 9' : null" in mode
        assert "if (t.long) box.append(el('p', 'bb-pop-note', longNote(t)));" in mode
        assert 'a link carried over the internet' in mode and 'whose keys begin alike' in mode

    def test_the_view_opens_on_the_busy_part_and_names_do_not_overlap(self):
        mode = _read(self.MODE)
        fit = mode[mode.index('function fitAll('):mode.index('/* ── the panel')]
        assert 'trunks.filter((t) => !t.long)' in fit
        labels = mode[mode.index('function layoutLabels('):mode.index('function fitPadding(')]
        assert 'taken.some(' in labels and "map.on('zoomend', layoutLabels);" in mode

    def test_how_the_station_is_set_up_is_told_to_the_operator_only(self):
        mode = _read(self.MODE)
        hint = mode[mode.index('[Station] in config.ini') - 400:mode.index('[Station] in config.ini')]
        assert 'canOperate()' in hint

    def test_names_reach_the_page_as_text(self):
        mode = _read(self.MODE)
        assert 'innerHTML' not in mode
        # The one HTML string handed to Leaflet has nothing interpolated into it.
        assert "html: '<div class=\"bb-station\"><span></span></div>'" in mode


class TestNodePanelMessages:
    def test_a_node_lists_the_channel_messages_under_its_name(self):
        drawer = _read(os.path.join(JS, 'components', 'node-drawer.js'))
        assert 'Channel messages under this name' in drawer and 'd.channel_messages' in drawer
        assert 'a channel message does not say which of them sent it' in drawer
        assert "[data-nd], [data-nd-pkt], [data-nd-said]" in drawer

