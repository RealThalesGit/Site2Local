"""Injected runtime: requests that used to leave the proxy, and Origin/Referer.

Found with headless Firefox against a fake origin: fetch(new URL(...)),
XHR open(URL object), EventSource, navigator.sendBeacon, new Audio(url) and
location.href navigations went straight to the real host. Location's
href/assign/replace are own non-configurable properties in Firefox and
Chrome, so the prototype patches never ran; navigations are now caught with
the Navigation API. The Origin/Referer sweep also turned
http://localhost:8080/x into http://https://site/x and mangled the Referer
of a loopback target.

The JavaScript part needs Node.js. Run from the project root:
    python -B Scripts/test_injector_leaks.py
"""
import json
import os
import re
import shutil
import subprocess
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _testenv  # noqa: E402

_testenv.import_copy("s2l-injleaks-")
from Site2Local import Runtime as S  # noqa: E402

BROWSER_MOCK = r'''
const vm = require('node:vm');
const seen = [];
const rec = (kind) => (u) => seen.push([kind, String(u)]);
const listeners = {};
const ctx = {
  URL, Request: class { constructor(u) { this.url = String(u); } },
  setTimeout: () => 0, JSON, Object, Array, String, RegExp, Math, parseInt,
  location: { hostname: 'localhost', port: '8080', host: 'localhost:8080',
              href: 'http://localhost:8080/', protocol: 'http:',
              assign: rec('location.assign'), replace: rec('location.replace') },
  document: { documentElement: null, readyState: 'complete',
              querySelectorAll: () => [], addEventListener() {} },
  fetch: rec('fetch'),
  XMLHttpRequest: (() => { function X() {} X.prototype.open = function (m, u) { rec('xhr')(u); }; return X; })(),
  EventSource: function (u) { rec('eventsource')(u); },
  navigator: { sendBeacon: rec('beacon') },
  Audio: function (u) { rec('audio')(u); },
  navigation: { addEventListener: (t, f) => { listeners[t] = f; } },
};
ctx.window = ctx; ctx.self = ctx;
vm.createContext(ctx);
vm.runInContext(INJECTOR, ctx);
vm.runInContext(`
  fetch(new URL('https://cdn.example.net/a.js'));
  fetch('https://example.com/b.json');
  var x = new XMLHttpRequest(); x.open('GET', new URL('https://example.com/c'));
  new EventSource('https://example.com/stream');
  navigator.sendBeacon(new URL('https://example.com/beacon'), 'x');
  new Audio('https://cdn.example.net/s.mp3');
`, ctx);
const nav = (url, extra) => {
  const e = Object.assign({ cancelable: true, navigationType: 'push', formData: null,
    hashChange: false, downloadRequest: null, destination: { url },
    prevented: false, preventDefault() { this.prevented = true; } }, extra || {});
  listeners.navigate(e); return e.prevented;
};
const r = {
  seen,
  nav_real: nav('https://example.com/next'),
  nav_proxy: nav('http://localhost:8080/next'),
  nav_form: nav('https://example.com/post', { formData: {} }),
  nav_traverse: nav('https://example.com/back', { navigationType: 'traverse' }),
  nav_third_party: nav('https://accounts.google.com/o/oauth2/auth'),
  nav_cdn: nav('https://media.example.org/v/1'),
};
nav('https://example.com/replaced', { navigationType: 'replace' });
console.log(JSON.stringify(r));
'''


@unittest.skipUnless(shutil.which("node"), "Node.js required for JavaScript regression")
class InjectorLeakTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with patch.dict(S._cdn_host_port, {"media.example.org": 8087}):
            script = S._build_s2l_injector().decode()
        body = re.search(r'<script id="__s2l__">(.*)</script>', script, re.S).group(1)
        result = subprocess.run(
            [shutil.which("node"), "-e", "const INJECTOR=" + json.dumps(body) + ";" + BROWSER_MOCK],
            capture_output=True, text=True, timeout=30)
        if result.returncode:
            raise AssertionError(result.stderr)
        cls.r = json.loads(result.stdout.strip().splitlines()[-1])
        cls.seen = dict()
        for kind, url in cls.r["seen"]:
            cls.seen.setdefault(kind, []).append(url)

    def test_api_calls_go_through_the_proxy(self):
        proxied = "http://localhost:8080"
        expect = {
            "fetch": [proxied + "/__s2l_ext__/cdn.example.net/a.js", proxied + "/b.json"],
            "xhr": [proxied + "/c"],
            "eventsource": [proxied + "/stream"],
            "beacon": [proxied + "/beacon"],
            "audio": [proxied + "/__s2l_ext__/cdn.example.net/s.mp3"],
        }
        for kind, urls in expect.items():
            with self.subTest(kind=kind):
                self.assertEqual(self.seen.get(kind), urls)

    def test_navigations_to_the_real_host_are_redirected(self):
        self.assertTrue(self.r["nav_real"])
        self.assertFalse(self.r["nav_proxy"])       # already on the proxy
        self.assertFalse(self.r["nav_form"])        # form posts keep their body
        self.assertFalse(self.r["nav_traverse"])    # back/forward untouched
        self.assertFalse(self.r["nav_third_party"]) # OAuth/payment sites go direct
        self.assertTrue(self.r["nav_cdn"])          # registered CDN host → its port
        self.assertEqual(self.seen.get("location.assign"),
                         ["http://localhost:8080/next", "http://localhost:8087/v/1"])
        self.assertEqual(self.seen.get("location.replace"), ["http://localhost:8080/replaced"])


class RewriteOriginTests(unittest.TestCase):
    def run_sweep(self, headers, origin_base, port=8080, cdn=None):
        fwd = dict(headers)
        with patch.object(S, "PORT", port), patch.dict(S._cdn_host_port, cdn or {}):
            S.rewrite_origin(fwd, origin_base)
        return fwd

    def test_websocket_urls_keep_a_valid_scheme(self):
        fwd = self.run_sweep({"X-WS": "ws://localhost:8080/socket"}, "https://example.com")
        self.assertEqual(fwd["X-WS"], "wss://" + S.MAIN_HOST + "/socket")

    def test_port_80_does_not_eat_other_ports(self):
        fwd = self.run_sweep({"X-A": "http://localhost:8087/a", "X-B": "http://localhost/b"},
                             "https://example.com", port=80)
        self.assertEqual(fwd, {"X-A": "http://localhost:8087/a", "X-B": "https://example.com/b"})

    def test_cdn_ports_map_to_their_cdn_origin(self):
        fwd = self.run_sweep({"X-Frame": "http://localhost:8087/embed", "X-Host": "localhost:8087"},
                             "https://example.com", cdn={"media.example.org": 8087})
        self.assertEqual(fwd, {"X-Frame": "https://media.example.org/embed",
                               "X-Host": "media.example.org"})

    def test_proxy_urls_become_the_real_origin(self):
        fwd = self.run_sweep({"Referer": "http://localhost:8080/a?b=1",
                              "Origin": "http://localhost:8080",
                              "X-Page": "http://localhost:8080/x",
                              "X-Host": "localhost:8080"}, "https://example.com")
        self.assertEqual(fwd, {"Referer": "https://example.com/a?b=1",
                               "Origin": "https://example.com",
                               "X-Page": "https://example.com/x",
                               "X-Host": S.MAIN_HOST})

    def test_loopback_target_referer_survives(self):
        fwd = self.run_sweep({"Referer": "http://localhost:8080/probe"}, "http://127.0.0.1:3000")
        self.assertEqual(fwd["Referer"], "http://127.0.0.1:3000/probe")

    def test_other_hosts_and_ports_are_untouched(self):
        value = "see https://cdn.example.net:8080/a and http://localhost:80/b"
        self.assertEqual(self.run_sweep({"X-Other": value}, "https://example.com")["X-Other"], value)


if __name__ == "__main__":
    unittest.main(verbosity=2)
