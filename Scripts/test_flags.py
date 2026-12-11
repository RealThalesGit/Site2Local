"""Configuration audit and local behavioral tests.

Run from the project root:
    python -B Scripts/test_flags.py

The report lists all public Config.py settings. A setting is marked as covered
only when a behavioral test is explicitly associated with it. The test does not
require external services, wordlists or changes to the user's mirror.
Local HTTP tests listen only on 127.0.0.1.
"""
import ast
import importlib.util
import http.server
import queue
import threading
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
if not (ROOT / "Config.py").exists():
    ROOT = Path(os.environ["S2L_TEST_ROOT"])

# These are settings with explicit assertions below or in named regression
# tests. Unlisted settings remain visible in the report as not yet covered.
COVERED = {
    "SAVE_ERRORS": "test_local_http_save_errors",
    "DEVICE": "device selection",
    "DUMP_ALL": "domain selection",
    "DUMP_TARGETS": "domain selection",
    "CDN_BLOCK": "domain selection",
    "DONT_REWRITE": "rewrite exclusions",
    "CAPTURE": "HTTP capture queue",
    "CAPTURE_SKIP_STATIC": "HTTP capture queue",
    "CAPTURE_WS": "WebSocket capture queue",
    "OFFLINE": "offline cached/missing requests",
    "BLOCK_PATHS": "blocked request",
    "WEB_CDNVIEWER": "viewer enabled/disabled",
    "WEB_CDNVIEWER_IP_WHITELIST": "viewer direct peer allowlist",
    "SCAN_PATHS": "wordlist resolution and scanner output",
    "WORDLISTS_DIR": "wordlist resolution and scanner output",
    "SCANS_PER_SECOND": "scanner without rate limit",
    "ATOMIC_SERVE": "test_cached_mime",
    "ATOMIC_SERVE_MAX_BYTES": "test_cached_mime",
    "CROSS_ORIGIN_ISOLATION": "test_isolation_headers",
    "STREAM_CACHE_MAX_BYTES": "test_stream_cache",
    "CACHE_CDN": "test_stream_cache",
    "PROXY_CDN": "test_cdn_cached_hooks and test_cached_mime",
}
REGRESSION_MODULES = (
    "test_cached_http", "test_cached_mime", "test_cdn_cached_hooks",
    "test_hook_editor", "test_injector_origin", "test_isolation_headers",
    "test_launcher", "test_link_extraction", "test_save_integrity",
    "test_stream_cache", "test_upstream_retry",
)


def public_settings():
    tree = ast.parse((ROOT / "Config.py").read_text(encoding="utf-8-sig"))
    settings = []
    for node in tree.body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id.isupper() and not target.id.startswith("_"):
                    settings.append(target.id)
    return settings


class FlagBehaviorTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.work = tempfile.TemporaryDirectory(prefix="s2l-flags-")
        project = Path(cls.work.name) / "Site2Local"
        shutil.copytree(ROOT, project, ignore=shutil.ignore_patterns(
            ".git", ".agents", ".codex", ".aws", "Archive", "Scripts",
            "SecLists", "Wordlists", "wordlists", "venv", ".venv",
            "Userspace", "site_src", "site_data", "__pycache__", "*.pyc"))
        config = project / "Config.py"
        contents = config.read_text(encoding="utf-8")
        contents = contents.replace("OFFLINE = False", "OFFLINE = True")
        config.write_text(contents, encoding="utf-8")
        spec = importlib.util.spec_from_file_location(
            "S2LFlagsTest", project / "__init__.py",
            submodule_search_locations=[str(project)])
        package = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = package
        spec.loader.exec_module(package)
        cls.state = package.runtime
        cls.config = package.Config
        cls.client = cls.state.app.test_client()
        cls.directory = Path(cls.work.name)
        cls.original_src = cls.state.SRC_FOLDER
        cls.original_data = cls.state.DATA_FOLDER
        cls.state.SRC_FOLDER = str(cls.directory / "site_src")
        cls.state.DATA_FOLDER = str(cls.directory / "site_data")
        Path(cls.state.DATA_FOLDER).mkdir()

    @classmethod
    def tearDownClass(cls):
        cls.state.SRC_FOLDER = cls.original_src
        cls.state.DATA_FOLDER = cls.original_data
        cls.work.cleanup()

    def test_offline_serves_cached_resource_and_missing_returns_404(self):
        state = self.state
        with patch.object(state, "OFFLINE", True):
            with state.app.test_request_context("/file.txt"):
                target = state._upstream_url("file.txt")
            path = Path(state.local_path(target))
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(b"cached-content")
            response = self.client.get("/file.txt")
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.data, b"cached-content")
            self.assertEqual(self.client.get("/not-cached.txt").status_code, 404)

    def test_block_paths(self):
        with patch.object(self.state, "BLOCK_PATHS", ("/blocked",)):
            self.assertEqual(self.client.get("/blocked").status_code, 403)

    def test_viewer_flag_and_direct_peer_allowlist(self):
        state = self.state
        with patch.object(state, "WEB_CDNVIEWER", False):
            self.assertEqual(self.client.get("/__s2l_viewer__").status_code, 404)
        with patch.object(state, "WEB_CDNVIEWER", True):
            with patch.object(state, "WEB_CDNVIEWER_IP_WHITELIST", ["192.0.2.1"]):
                self.assertEqual(self.client.get("/__s2l_viewer__").status_code, 403)
                self.assertEqual(self.client.get("/__s2l_viewer__", environ_base={"REMOTE_ADDR": "192.0.2.1"}).status_code, 200)
            with patch.object(state, "WEB_CDNVIEWER_IP_WHITELIST", []):
                self.assertEqual(self.client.get("/__s2l_viewer__").status_code, 200)

    def test_all_settings_load_into_runtime(self):
        size_settings = {
            "SCAN_LIMIT", "WS_MAX_MSG_BYTES", "MAX_BODY_BYTES",
            "MAX_DECOMPRESSED_BYTES", "STREAM_CACHE_MAX_BYTES", "ATOMIC_SERVE_MAX_BYTES",
        }
        for name in public_settings():
            with self.subTest(setting=name):
                self.assertTrue(hasattr(self.state, name), f"{name} missing from Runtime")
                expected = getattr(self.config, name)
                if name in size_settings:
                    expected = self.config.parse_size(expected)
                self.assertEqual(getattr(self.state, name), expected)

    def test_device_selection(self):
        state = self.state
        with patch.object(state, "DEVICE", "mobile"):
            with state.app.test_request_context(headers={"User-Agent": "desktop"}):
                self.assertEqual(state._effective_device(), "mobile")
        with patch.object(state, "DEVICE", "auto"):
            with state.app.test_request_context(headers={"User-Agent": "Mozilla iPhone"}):
                self.assertEqual(state._effective_device(), "iphone")

    def test_domain_selection_and_rewrite_exclusions(self):
        state = self.state
        with patch.object(state, "DUMP_ALL", False), patch.object(state, "CDN_BLOCK", ()), patch.object(state, "DUMP_TARGETS", {}):
            self.assertTrue(state.is_allowed_domain(state.MAIN_HOST))
            self.assertFalse(state.is_allowed_domain("cdn.example.net"))
        with patch.object(state, "DUMP_ALL", True), patch.object(state, "CDN_BLOCK", ("blocked",)), patch.object(state, "DUMP_TARGETS", {"cdn.example.net": True}):
            self.assertTrue(state.is_allowed_domain("cdn.example.net"))
            self.assertFalse(state.is_allowed_domain("other.example.net"))
            self.assertFalse(state.is_external_domain("blocked.example.net"))
        with patch.object(state, "DONT_REWRITE", ("example.net",)):
            self.assertTrue(state._is_dont_rewrite_host("sub.example.net"))
            self.assertFalse(state._is_dont_rewrite_host("another.net"))

    def test_capture_flags(self):
        from queue import Queue
        from types import SimpleNamespace
        state = self.state
        ctx = SimpleNamespace(method="GET", url="https://example.com/image.png",
                              query="", req_headers={}, req_body=b"",
                              resp_status=200, resp_headers={}, resp_body=b"data",
                              resp_ct="image/png")
        with patch.object(state, "_capture_queue", Queue()) as output:
            with patch.object(state, "CAPTURE", False):
                state._maybe_capture(ctx)
                self.assertTrue(output.empty())
            with patch.object(state, "CAPTURE", True), patch.object(state, "CAPTURE_SKIP_STATIC", True):
                state._maybe_capture(ctx)
                self.assertTrue(output.empty())
            with patch.object(state, "CAPTURE", True), patch.object(state, "CAPTURE_SKIP_STATIC", False):
                state._maybe_capture(ctx)
                self.assertEqual(output.get_nowait().resp_body, b"data")
        with patch.object(state, "_ws_capture_queue", Queue()) as output:
            with patch.object(state, "CAPTURE_WS", False):
                state._maybe_capture_ws("in", 1, b"hello", "wss://example.com", 1)
                self.assertTrue(output.empty())
            with patch.object(state, "CAPTURE_WS", True):
                state._maybe_capture_ws("in", 1, b"hello", "wss://example.com", 1)
                self.assertEqual(output.get_nowait().payload, b"hello")

    def start_origin(self):
        try:
            server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), LocalOrigin)
        except PermissionError as exc:
            self.skipTest(f"Local socket unavailable: {exc}")
        server.daemon_threads = True
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()

        def stop():
            server.shutdown()
            thread.join(timeout=5)
            server.server_close()

        self.addCleanup(stop)
        return f"127.0.0.1:{server.server_port}"

    def test_local_http_save_errors(self):
        host = self.start_origin()
        state = self.state
        with patch.object(state, "SITE_URL", f"http://{host}"), \
             patch.object(state, "MAIN_HOST", host), \
             patch.object(state, "OFFLINE", False), \
             patch.object(state, "CRAWL", False), \
             patch.object(state, "save_queue", queue.Queue()) as saved:
            with patch.object(state, "SAVE_ERRORS", False):
                response = self.client.get("/error")
                self.assertEqual(response.status_code, 404)
                self.assertTrue(saved.empty())
            with patch.object(state, "SAVE_ERRORS", True):
                response = self.client.get("/error")
                self.assertEqual(response.status_code, 404)
                item = saved.get_nowait()
                self.assertEqual(item[1], b"local missing")

    def test_local_scanner_with_head_fallback(self):
        host = self.start_origin()
        state = self.state
        lists = self.directory / "local-wordlists"
        lists.mkdir(exist_ok=True)
        (lists / "paths.txt").write_text("found\nfallback\nmissing\n", encoding="utf-8")
        with patch.object(state, "SITE_URL", f"http://{host}"), \
             patch.object(state, "MAIN_HOST", host), \
             patch.object(state, "WORDLISTS_DIR", str(lists)), \
             patch.object(state, "SCAN_PATHS", "paths.txt"), \
             patch.object(state, "SCANS_PER_SECOND", 0), \
             patch.object(state, "_TQDM_OK", False):
            state._run_path_scanner()
        output = json.loads((Path(state.DATA_FOLDER) / "hidden_paths.json").read_text())
        self.assertEqual({item["path"] for item in output["results"]}, {"found", "fallback"})

    def test_wordlist_modes_and_scanner_results(self):
        state = self.state
        lists = self.directory / "wordlists"
        nested = lists / "nested"
        nested.mkdir(parents=True)
        (lists / "main.txt").write_text("# comment\n/found\nmissing\nfound\n", encoding="utf-8")
        (nested / "more.txt").write_text("other\n", encoding="utf-8")
        with patch.object(state, "WORDLISTS_DIR", str(lists)):
            with patch.object(state, "SCAN_PATHS", False):
                self.assertEqual(state._resolve_wordlists(), [])
            with patch.object(state, "SCAN_PATHS", "all-in-dir"):
                self.assertEqual(state._resolve_wordlists(), [("main.txt", ["found", "missing"])])
            with patch.object(state, "SCAN_PATHS", "all"):
                resolved = state._resolve_wordlists()
                self.assertEqual({name for name, paths in resolved}, {"main.txt", "nested/more.txt"})
            with patch.object(state, "SCAN_PATHS", "main.txt"), \
                 patch.object(state, "SCANS_PER_SECOND", 0), \
                 patch.object(state, "_TQDM_OK", False), \
                 patch.object(state, "_make_session", return_value=FakeScanSession()):
                state._run_path_scanner()
            output = json.loads((Path(state.DATA_FOLDER) / "hidden_paths.json").read_text())
            self.assertEqual(output["mode"], "main.txt")
            self.assertEqual([item["path"] for item in output["results"]], ["found"])
            self.assertEqual(output["scans_per_second"], 0)



class LocalOrigin(http.server.BaseHTTPRequestHandler):
    def do_HEAD(self):
        self.respond(head=True)

    def do_GET(self):
        self.respond(head=False)

    def respond(self, head):
        if self.path == "/fallback" and head:
            status, data = 405, b""
        elif self.path in ("/found", "/fallback"):
            status, data = 200, b"local found"
        else:
            status, data = 404, b"local missing"
        self.send_response(status)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if not head:
            self.wfile.write(data)

    def log_message(self, format, *args):
        pass


class FakeScanSession:
    def head(self, url, **kwargs):
        from types import SimpleNamespace
        status = 200 if url.endswith("/found") else 404
        return SimpleNamespace(status_code=status, headers={"Content-Type": "text/plain"})


def main():
    settings = public_settings()
    unknown = sorted(set(COVERED) - set(settings))
    if unknown:
        print("Coverage mapping refers to missing settings:", ", ".join(unknown))
        return 1

    sys.path.insert(0, str(ROOT / "Scripts"))
    loader = unittest.defaultTestLoader
    suite = unittest.TestSuite([loader.loadTestsFromTestCase(FlagBehaviorTests)])
    for name in REGRESSION_MODULES:
        suite.addTests(loader.loadTestsFromName(name))
    result = unittest.TextTestRunner(verbosity=1).run(suite)

    # A skipped regression module cannot provide evidence for its mapped flags.
    skipped_modules = {test.__class__.__module__ for test, reason in result.skipped}
    skipped_tests = {test._testMethodName for test, reason in result.skipped}
    failed_modules = {test.__class__.__module__ for test, details in result.failures + result.errors}
    unavailable = skipped_modules | failed_modules
    print("\nConfiguration coverage")
    covered = 0
    for setting in settings:
        evidence = COVERED.get(setting)
        if evidence and (not result.wasSuccessful() or any(module in evidence for module in unavailable)
                         or any(name in evidence for name in skipped_tests)):
            evidence = None
        if evidence:
            covered += 1
            print(f"  EXERCISED {setting}: {evidence}")
        else:
            print(f"  PENDING {setting}")
    print(f"\n{covered}/{len(settings)} settings have linked behavioral checks")
    print(f"{result.testsRun} test cases, {len(result.failures)} failures, "
          f"{len(result.errors)} errors, {len(result.skipped)} skipped")
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    raise SystemExit(main())
