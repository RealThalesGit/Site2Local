"""Regressions for SITE parsing, loopback targets and duplicate headers.

Run from the project root:
    python -B Scripts/test_site_url.py
"""
import os
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _testenv  # noqa: E402

_testenv.import_copy("s2l-siteurl-")
from flask import Flask  # noqa: E402
from Site2Local import Runtime as S  # noqa: E402
from Site2Local.Core.URL import Rewrite  # noqa: E402


class _FakeResponse:
    status_code = 200

    def __init__(self, url):
        self.url = url


class _FakeSession:
    def __init__(self):
        self.calls = []

    def get(self, url, **_kw):
        self.calls.append(url)
        return _FakeResponse(url + "/")

    def close(self):
        pass


class SiteUrlTests(unittest.TestCase):
    def _probe(self, raw):
        fake = _FakeSession()
        with patch.object(S, "_make_session", return_value=fake), \
             patch.object(S, "detect_platform", return_value="Unknown"), \
             patch.object(S, "resolve_ip", return_value="?"), \
             patch.object(S, "OFFLINE", False):
            return Rewrite.build_base_url(raw), fake.calls

    def test_bare_host_probes_https_first(self):
        url, calls = self._probe("example.com")
        self.assertEqual(calls, ["https://example.com"])
        self.assertEqual(url, "https://example.com/")

    def test_explicit_scheme_is_not_double_prefixed(self):
        url, calls = self._probe("http://127.0.0.1:8000")
        self.assertEqual(calls, ["http://127.0.0.1:8000"])
        self.assertEqual(url, "http://127.0.0.1:8000/")

    def test_offline_keeps_explicit_scheme(self):
        with patch.object(S, "OFFLINE", True):
            self.assertEqual(Rewrite.build_base_url("http://example.com"),
                             "http://example.com")
            self.assertEqual(Rewrite.build_base_url("example.com"),
                             "https://example.com")


class LoopbackTargetTests(unittest.TestCase):
    def test_loopback_target_links_are_crawled(self):
        queued = []
        html = (b'<html><body><a href="/next.html">n</a>'
                b'<a href="http://localhost:8080/self">s</a></body></html>')
        with patch.object(S, "MAIN_HOST", "127.0.0.1:9000"), \
             patch.object(S, "enqueue", queued.append):
            S._discover_links(html, "http://127.0.0.1:9000/", "text/html")
        self.assertIn("http://127.0.0.1:9000/next.html", queued)
        self.assertFalse(any("localhost:8080" in u for u in queued))


class DuplicateHeaderTests(unittest.TestCase):
    def test_upstream_server_and_date_are_dropped(self):
        app = Flask("dup")
        with app.test_request_context("/"):
            out = S.filter_resp({"Content-Type": "text/plain",
                                 "Server": "upstream/1.0",
                                 "Date": "Mon, 01 Jan 2024 00:00:00 GMT"})
        keys = {k.lower() for k in out}
        self.assertNotIn("server", keys)
        self.assertNotIn("date", keys)


if __name__ == "__main__":
    unittest.main(verbosity=2)
