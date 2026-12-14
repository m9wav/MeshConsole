"""
Every function a frontend module calls is one it has.

The web UI is plain ES modules with no build step, so nothing checks that a
name still exists when the code that defined it is taken out.  A module that
calls a function it no longer has still parses; it fails only when that line
runs, and a view that fails while starting shows "could not start" and
nothing else.  (4.18.0 took the Gone quiet panel off the Stats page and two
functions the page still used went with it: Stats did not open again until
4.19.1.)

The check reads each module without running it: comments, strings, template
text and regular expressions are blanked out, then every plain call
``name(...)`` must be to a name the module declares somewhere (a function, a
class, a variable, an import, a parameter, a method) or to one the browser
provides.  Declared *somewhere in the module* is weaker than declared *in
scope*, on purpose: it needs no parser, it cannot cry wolf over scoping it
does not understand, and it is exactly what catches a deleted function.
"""

import os
import re

import pytest

PKG = os.path.normpath(os.path.join(os.path.dirname(__file__), '..', 'src', 'meshconsole'))
JS = os.path.join(PKG, 'static', 'js')


def _files(root, ext):
    found = []
    for folder, _dirs, names in os.walk(root):
        found.extend(os.path.join(folder, n) for n in names if n.endswith(ext))
    return sorted(found)


def _rel(path):
    return os.path.relpath(path, PKG)


JS_FILES = _files(JS, '.js')

_IDENT = r'[A-Za-z_$][\w$]*'

_KEYWORDS = frozenset('''
    if for while switch catch function return typeof await new super import do else try finally throw delete void in
    of instanceof yield async class const let var case default break continue with export from static get set true
    false null undefined this
'''.split())

# What a browser (or the language) provides and the modules call as plain functions.
_PROVIDED = frozenset('''
    setTimeout setInterval clearTimeout clearInterval requestAnimationFrame cancelAnimationFrame fetch
    getComputedStyle matchMedia structuredClone queueMicrotask encodeURIComponent decodeURIComponent encodeURI
    decodeURI parseInt parseFloat isNaN isFinite Number String Boolean Array Object Date Map Set WeakMap WeakSet
    Promise Error TypeError RangeError RegExp Symbol BigInt URL URLSearchParams Blob File FileReader FormData
    Headers Request Response AbortController EventSource WebSocket Notification CustomEvent Event ResizeObserver
    IntersectionObserver MutationObserver Image Audio Uint8Array Uint16Array Uint32Array Int32Array Float32Array
    Float64Array ArrayBuffer DataView TextEncoder TextDecoder DOMParser XMLSerializer Path2D Worker alert confirm
    prompt atob btoa
'''.split())

# A `/` after one of these starts a regular expression; after anything else it divides.
_BEFORE_A_REGEX = frozenset('return typeof case in of delete void throw do else yield await'.split())


def _regex_can_start(out):
    before = ''.join(out[-40:]).rstrip()
    if not before or before[-1] in '(,=:[!&|?{};+-*%<>~^':
        return True
    word = re.search(r'(%s)$' % _IDENT, before)
    return bool(word) and word.group(1) in _BEFORE_A_REGEX


def _code_only(source):
    """The source with comments, strings, template text and regular
    expressions blanked out.  Same length, same line breaks; the code inside
    a template's ``${ }`` stays."""
    out = []
    n = len(source)
    i = depth = 0
    templates = []      # for each template being read: the brace depth its `${` opened at

    def put(text):
        out.append(re.sub(r'[^\n]', ' ', text))

    def template_text(start):
        """Blank template text from ``start`` (a backtick, or the ``}`` that
        ends an expression) up to the next ``${`` or the closing backtick."""
        j = start + 1
        while j < n:
            c = source[j]
            if c == '\\':
                j += 2
                continue
            if c == '`':
                put(source[start:j + 1])
                return j + 1, False
            if c == '$' and source[j + 1:j + 2] == '{':
                put(source[start:j + 2])
                return j + 2, True
            j += 1
        put(source[start:])
        return n, False

    while i < n:
        c = source[i]
        two = source[i:i + 2]
        if two == '//':
            j = source.find('\n', i)
            j = n if j < 0 else j
            put(source[i:j])
            i = j
        elif two == '/*':
            j = source.find('*/', i + 2)
            j = n if j < 0 else j + 2
            put(source[i:j])
            i = j
        elif c == '/' and _regex_can_start(out):
            j, in_class = i + 1, False
            while j < n and source[j] != '\n':
                ch = source[j]
                if ch == '\\':
                    j += 2
                    continue
                if ch == '[':
                    in_class = True
                elif ch == ']':
                    in_class = False
                elif ch == '/' and not in_class:
                    break
                j += 1
            j += 1
            while j < n and source[j].isalpha():
                j += 1
            put(source[i:j])
            i = j
        elif c in '"\'':
            j = i + 1
            while j < n and source[j] != c:
                j += 2 if source[j] == '\\' else 1
            put(source[i:j + 1])
            i = j + 1
        elif c == '`':
            i, opened = template_text(i)
            if opened:
                templates.append(depth)
                depth += 1
        elif c == '{':
            depth += 1
            out.append(c)
            i += 1
        elif c == '}':
            depth -= 1
            if templates and templates[-1] == depth:
                templates.pop()
                i, opened = template_text(i)
                if opened:
                    templates.append(depth)
                    depth += 1
            else:
                out.append(c)
                i += 1
        else:
            out.append(c)
            i += 1
    return ''.join(out)


def _closing(code, i):
    """Index just past the bracket that closes the one at ``i``."""
    depth = 0
    for j in range(i, len(code)):
        if code[j] in '([{':
            depth += 1
        elif code[j] in ')]}':
            depth -= 1
            if depth == 0:
                return j + 1
    return len(code)


def _opening(code, i):
    """Index of the bracket that opens the one closed at ``i``."""
    depth = 0
    for j in range(i, -1, -1):
        if code[j] in ')]}':
            depth += 1
        elif code[j] in '([{':
            depth -= 1
            if depth == 0:
                return j
    return 0


def _names(text):
    return set(re.findall(_IDENT, text)) - _KEYWORDS


def _declared(code):
    """Every name the module declares, wherever in it."""
    found = set(re.findall(r'\b(?:function\s*\*?|class)\s+(%s)' % _IDENT, code))

    # const / let / var: what is left of each `=`, every name of a destructuring pattern included
    for m in re.finditer(r'\b(?:const|let|var)\s+', code):
        j, depth, start, in_value = m.end(), 0, m.end(), False
        while j < len(code):
            ch = code[j]
            if ch in '([{':
                depth += 1
            elif ch in ')]}':
                if depth == 0:
                    break
                depth -= 1
            elif depth == 0:
                if ch == ';' or (not in_value and (code.startswith(' of ', j) or code.startswith(' in ', j))):
                    break
                if ch == '=' and not in_value and code[j:j + 2] not in ('=>', '=='):
                    found |= _names(code[start:j])
                    in_value = True
                elif ch == ',' and in_value:
                    in_value, start = False, j + 1
            j += 1
        if not in_value:
            found |= _names(code[start:j])

    for m in re.finditer(r'\bimport\s+([^;]*?)\s+from\b', code, flags=re.S):
        found |= _names(m.group(1))

    # parameters: function f(...), (...) =>, x =>, catch (e)
    for m in re.finditer(r'\bfunction\b\s*\*?\s*(?:%s)?\s*\(' % _IDENT, code):
        found |= _names(code[m.end() - 1:_closing(code, m.end() - 1)])
    for m in re.finditer(r'=>', code):
        before = code[:m.start()].rstrip()
        if before.endswith(')'):
            found |= _names(code[_opening(code, len(before) - 1):len(before)])
        else:
            one = re.search(r'(%s)$' % _IDENT, before)
            if one:
                found.add(one.group(1))
    for m in re.finditer(r'\bcatch\s*\(', code):
        found |= _names(code[m.end() - 1:_closing(code, m.end() - 1)])
    return found


def undefined_calls(source):
    """``{name: line}`` for every plain call to a name the module neither
    declares nor gets from the browser."""
    code = _code_only(source)
    declared = _declared(code)
    called = {}
    for m in re.finditer(r'(?<![.\w$])(%s)\s*\(' % _IDENT, code):
        name = m.group(1)
        if name in _KEYWORDS:
            continue
        end = _closing(code, m.end() - 1)
        if re.match(r'\s*\{', code[end:]):
            # `name(...) {` is a method being defined, with its parameters
            declared.add(name)
            declared |= _names(code[m.end() - 1:end])
            continue
        called.setdefault(name, code.count('\n', 0, m.start()) + 1)
    return {name: line for name, line in called.items() if name not in declared and name not in _PROVIDED}


# ── the check itself ──────────────────────────────────────────────

class TestTheCheck:
    """It has to notice a missing function, and only that."""

    def test_a_function_taken_out_but_still_called_is_found(self):
        source = '''
            let timer;
            function renderAll() {
                renderKpis();
                drawCharts();
            }
            function renderKpis() {}
            export default {
                mount(el) { timer = setInterval(renderStamp, 5000); renderStamp(); },
            };
        '''
        assert undefined_calls(source) == {'drawCharts': 5, 'renderStamp': 9}

    def test_blanking_keeps_every_line_where_it_was(self):
        source = 'const a = `x ${b(`y ${c}`)} z`;\n// d()\nconst e = /f(g)/.test("h(i)");\nmissing();\n'
        assert len(_code_only(source)) == len(source)
        assert undefined_calls(source) == {'b': 1, 'missing': 4}

    @pytest.mark.parametrize('source', [
        "import { a, b as c } from './x.js'; a(); c();",
        "import d, * as ns from './x.js'; d(); ns.e();",
        "function f() {} f();",
        "function* g() {} g();",
        "class H {} new H();",
        "const i = () => 1, j = function () {}; i(); j();",
        "const { k, l: m, ...rest } = o(); k(); m(); function o() {}",
        "const [p, q = r()] = []; p(); q(); function r() {}",
        "for (const fn of list()) fn(); function list() { return []; }",
        "function s(cb, { done }) { cb(); done(); }",
        "const t = (cb) => cb(); const u = cb => cb();",
        "const v = async (first, ...more) => { first(); more.map((w) => w()); };",
        "try { x(); } catch (fail) { fail(); } function x() {}",
        "const view = { mount(el, ctx) { this.draw(); }, draw() {} }; view.mount();",
        "class Y { constructor(z) { z(); } static make() { return new Y(parseInt); } }",
        "const text = 'gone()' + \"gone()\" + `gone() ${String(1)} gone()`; // gone()\n/* gone() */",
        "const re = /^TEXT_(MESSAGE|MSG)|gone\\(/; const half = total / count(2) / 2; function count() {}",
        "const sel = 'button:not([disabled]), [tabindex]:not([tabindex=\"-1\"])';",
        "const s = `${a ? `in ${String(b)}` : ''}`; const a = 1, b = 2;",
        "setTimeout(() => {}, 0); requestAnimationFrame(() => {}); fetch('/x'); new Map(); Number('1');",
        "if (a) { b(); } while (c()) {} switch (d()) { default: } function b() {} function c() {} function d() {}",
    ])
    def test_nothing_is_found_where_nothing_is_missing(self, source):
        assert undefined_calls(source) == {}


# ── the modules ───────────────────────────────────────────────────

class TestModules:
    def test_there_are_modules_to_check(self):
        names = {_rel(p) for p in JS_FILES}
        assert os.path.join('static', 'js', 'app.js') in names
        assert os.path.join('static', 'js', 'views', 'stats.js') in names
        assert len(JS_FILES) > 20

    @pytest.mark.parametrize('path', JS_FILES, ids=_rel)
    def test_every_function_called_is_one_the_module_has(self, path):
        with open(path, 'r', encoding='utf-8') as f:
            missing = undefined_calls(f.read())
        assert not missing, (
            f"{_rel(path)} calls " + ', '.join(f"{name}() on line {line}" for name, line in sorted(missing.items()))
            + ": defined nowhere in the module. If the browser provides it, add it to _PROVIDED.")

    def test_stats_can_draw_its_charts_and_its_updated_stamp(self):
        """The two that went missing in 4.18.0."""
        with open(os.path.join(JS, 'views', 'stats.js'), 'r', encoding='utf-8') as f:
            source = f.read()
        for name in ('drawCharts', 'renderStamp'):
            assert re.search(r'\bfunction %s\s*\(' % name, source), f"views/stats.js has no {name}()"
