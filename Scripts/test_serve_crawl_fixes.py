"""Serve/crawl regressions found with a fake origin (crawl, then OFFLINE).

* percent-encoded paths: the crawler saved /a%20b.html as a_20b.html while
  the proxy route (path decoded by Werkzeug) looked for a_b.html → 404
  offline and a second copy online;
* extensionless CSS/JSON/JS stored as <path>/index.html was purged as
  "Stale RSC" on every online hit and served as text/html offline;
* a followed redirect cached the body only under the old URL;
* protocol-relative //MAIN_HOST links were not rewritten (PROXY_CDN=False);
* discovery workers could take the initial crawl's exit sentinels.

Run from the project root:
    python -B Scripts/test_serve_crawl_fixes.py
"""
import os
import sys
import tempfile
import threading
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _testenv  # noqa: E402

_testenv.import_copy("s2l-servecrawl-")
from Site2Local import Runtime as S  # noqa: E402

CSS = b"body{color:red;margin:0;padding:0}\n.nav{display:flex;gap:4px}"


class InTempDir(unittest.TestCase):
    def setUp(self):
        self._cwd = os.getcwd()
        self._dir = tempfile.TemporaryDirectory(prefix="s2l-servecrawl-run-")
        os.chdir(self._dir.name)

    def tearDown(self):
        os.chdir(self._cwd)
        self._dir.cleanup()

    def write(self, url, data):
        lp = S.local_path(url)
        os.makedirs(os.path.dirname(lp), exist_ok=True)
        with open(lp, "wb") as f:
            f.write(data)
        return lp


class PercentEncodingTests(unittest.TestCase):
    def test_encoded_and_decoded_paths_share_one_file(self):
        for enc, dec in (("/a%20b.html", "/a b.html"),
                         ("/p%C3%A1gina", "/página"),
                         ("/x/%E2%9C%93.js?v=1", "/x/✓.js?v=1")):
            with self.subTest(path=enc):
                self.assertEqual(S.local_path("https://example.com" + enc),
                                 S.local_path("https://example.com" + dec))


class ExtensionlessTypeTests(InTempDir):
    def test_resolver_types_non_html_index_files(self):
        cases = {
            CSS: "text/css",
            b'{"user": {"id": 1, "name": "x"}}': "application/json",
            b"<div class='frag'><script>var a=function(){return 1};</script></div>": "text/html",
            b"<!doctype html><html><head></head></html>": "text/html",
        }
        for i, (data, want) in enumerate(cases.items()):
            with self.subTest(want=want, i=i):
                lp = self.write(f"https://example.com/r{i}", data)
                self.assertTrue(lp.endswith("index.html"))
                self.assertTrue(S._resolve_mime_with_sniff(lp, data).startswith(want))

    def test_online_serve_keeps_and_types_extensionless_css(self):
        lp = self.write("https://example.com/style", CSS)
        with patch.object(S, "OFFLINE", False):
            data, ct = S._serve_cached(lp)
        self.assertTrue(ct.startswith("text/css"), ct)
        self.assertTrue(os.path.isfile(lp), "extensionless CSS was purged")
        self.assertIn(b"display:flex", data)

    def test_broken_html_is_still_purged_online(self):
        lp = self.write("https://example.com/broken", b"<p>no document shell")
        with patch.object(S, "OFFLINE", False):
            self.assertIsNone(S._serve_cached(lp))
        self.assertFalse(os.path.isfile(lp))


class RedirectCrawlTests(InTempDir):
    def test_redirect_target_is_saved_too(self):
        body = b"<!doctype html><html><head><title>t</title></head><body></body></html>"
        resp = SimpleNamespace(status_code=200, content=body, url="https://example.com/target",
                               headers={"Content-Type": "text/html"})
        session = SimpleNamespace(get=lambda *a, **k: resp)
        saved = []
        with patch.object(S, "_get_proxy_session", lambda: session), \
                patch.object(S, "save_queue", SimpleNamespace(put=saved.append)), \
                patch.object(S, "_discover_links", lambda *a, **k: None):
            S.visited.discard("https://example.com/redir")
            S.visited.discard("https://example.com/target")
            S._crawl("https://example.com/redir")
        self.assertEqual([item[0] for item in saved],
                         ["https://example.com/redir", "https://example.com/target"])

    def test_slash_redirect_is_not_saved_twice(self):
        resp = SimpleNamespace(status_code=200, content=b"<!doctype html><html></html>",
                               url="https://example.com/blog/", headers={"Content-Type": "text/html"})
        saved = []
        with patch.object(S, "_get_proxy_session", lambda: SimpleNamespace(get=lambda *a, **k: resp)), \
                patch.object(S, "save_queue", SimpleNamespace(put=saved.append)), \
                patch.object(S, "_discover_links", lambda *a, **k: None):
            S.visited.discard("https://example.com/blog")
            S.visited.discard("https://example.com/blog/")
            S._crawl("https://example.com/blog")
        self.assertEqual(len(saved), 1)


class CrawlLifecycleTests(unittest.TestCase):
    def test_discovery_workers_never_take_crawl_sentinels(self):
        """Crawl workers that pick their sentinel late must not let the
        discovery pool take it (pool stayed one short, crawl worker lived)."""
        real_worker = S._crawl_worker

        def late_worker():
            time.sleep(0.3)
            real_worker()

        with patch.object(S, "WORKERS", 4), patch.object(S, "_crawl", lambda u: None), \
                patch.object(S, "_crawl_worker", late_worker):
            S._discovery_started.clear()
            S.crawl_parallel()
            time.sleep(0.5)
        names = [t.name for t in threading.enumerate()]
        self.assertEqual(sum(n.startswith("discovery-") for n in names), S._DISCOVERY_WORKERS)
        self.assertEqual([n for n in names if n.startswith("crawl-")], [])


class ProtocolRelativeTests(unittest.TestCase):
    def test_main_host_protocol_relative_links_are_rewritten(self):
        html = (b'<a href="//example.com/p.html">a</a><img src="https://example.com/i.png">'
                b'<a href="//example.com.evil.net/x">b</a>')
        out = S.rewrite_abs_urls(html)
        self.assertNotIn(b'"//example.com/p.html"', out)
        self.assertNotIn(b'"https://example.com/i.png"', out)
        self.assertIn(b'"//example.com.evil.net/x"', out)


if __name__ == "__main__":
    unittest.main(verbosity=2)
