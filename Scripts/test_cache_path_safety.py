"""Cache and capture paths must stay inside their folders (path traversal).

Before the fix, GET /..%2f..%2f..%2fsecret.txt returned a file outside the
mirror, and the save worker could write upstream bodies outside site_src/.

Run from the project root:
    python -B Scripts/test_cache_path_safety.py
"""
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _testenv  # noqa: E402

_testenv.import_copy("s2l-pathsafety-")
from Site2Local import Runtime as S  # noqa: E402
from Site2Local.Capture.HTTP.Record import _capture_path  # noqa: E402
from Site2Local.Capture.WebSocket.Record import _ws_capture_dir  # noqa: E402

ATTACKS = [
    "/../../../secret.txt",
    "/%2e%2e/%2e%2e/%2e%2e/secret.txt",
    "/..%2f..%2f..%2fsecret.txt",
    "/a/%2e%2e/%2e%2e/%2e%2e/%2e%2e/secret.txt",
    "/../../../secret.txt?v=1",
    "/__s2l_ext__/..%2f..%2fsecret.txt",
    "/__s2l_ext__/example.com/..%2f..%2f..%2fsecret.txt",
    "/__s2l_ext__/%2e%2e/%2e%2e/secret.txt",
]


def inside(path, root):
    root = os.path.abspath(root)
    return os.path.commonpath([root, os.path.abspath(path)]) == root


class CachePathTests(unittest.TestCase):
    def test_dot_segments_never_leave_the_mirror(self):
        for url in ("https://example.com/../../../x.js",
                    "https://example.com/a/../../../../x",
                    "https://example.com/../../x.js?v=1",
                    "https://example.com/../../x?id=1",
                    "https://../x.js", "https://./x.js",
                    "https://example.com/.../x.js"):
            with self.subTest(url=url):
                self.assertTrue(inside(S.local_path(url), S.SRC_FOLDER))

    def test_ordinary_names_are_unchanged(self):
        root = os.path.join(S.SRC_FOLDER, "example.com")
        cases = {
            "https://example.com/": "index.html",
            "https://example.com/a/b.js": os.path.join("a", "b.js"),
            "https://www.example.com/a/": os.path.join("a", "index.html"),
            "https://example.com/.well-known/x.json": os.path.join(".well-known", "x.json"),
            "https://example.com/app.js?v=1": os.path.join("__query__", "app_v_1.js"),
        }
        for url, rel in cases.items():
            with self.subTest(url=url):
                self.assertEqual(S.local_path(url), os.path.join(root, rel))

    def test_captures_stay_in_data_folder(self):
        data = os.path.abspath(S.DATA_FOLDER)
        for url in ("https://example.com/../../../../x", "https://../a/b/c"):
            with self.subTest(url=url):
                self.assertTrue(inside(_capture_path("GET", url, ""), data))
        self.assertTrue(inside(_ws_capture_dir("wss://../../x", 1), data))


class LiveRouteTests(unittest.TestCase):
    """The exact requests that used to disclose a file outside the mirror."""

    def setUp(self):
        self._cwd = os.getcwd()
        self._dir = tempfile.TemporaryDirectory(prefix="s2l-pathsafety-run-")
        os.chdir(self._dir.name)
        # An existing mirror is what made the OS resolve the ".." hops.
        os.makedirs(os.path.join(S.SRC_FOLDER, "example.com"))
        os.makedirs(os.path.join(S.SRC_FOLDER, "_s2l_dots_2"))
        with open("secret.txt", "w") as f:
            f.write("SECRET-TOKEN")

    def tearDown(self):
        os.chdir(self._cwd)
        self._dir.cleanup()

    def test_traversal_requests_do_not_disclose_files(self):
        client = S.app.test_client()
        for path in ATTACKS:
            with self.subTest(path=path):
                response = client.get(path, headers={"Host": "localhost:8080"})
                self.assertNotIn(b"SECRET-TOKEN", response.data)


if __name__ == "__main__":
    unittest.main(verbosity=2)
