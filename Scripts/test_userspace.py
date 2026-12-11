"""Run output lives under Userspace/ (Userspace/site_data, Userspace/site_src).

Run from the project root:
    python -B Scripts/test_userspace.py
"""
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _testenv  # noqa: E402

_testenv.import_copy("s2l-userspace-")
from Site2Local import Runtime as S  # noqa: E402


class UserspaceTests(unittest.TestCase):
    def setUp(self):
        self._cwd = os.getcwd()
        self._dir = tempfile.TemporaryDirectory(prefix="s2l-userspace-run-")
        os.chdir(self._dir.name)

    def tearDown(self):
        os.chdir(self._cwd)
        self._dir.cleanup()

    def test_paths_live_under_userspace(self):
        for path in (S.SRC_FOLDER, S.DATA_FOLDER, S.local_path("https://example.com/a.js")):
            self.assertEqual(path.split(os.sep)[0], "Userspace", path)
        self.assertIsNotNone(S._make_hook_store("MyHooks"))
        self.assertTrue(os.path.isdir(os.path.join("Userspace", "site_data", "MyHooks")))

    def test_main_creates_userspace_then_its_folders(self):
        created = []
        real = os.makedirs

        depth = [0]

        def spy(path, *args, **kwargs):
            if depth[0] == 0:          # makedirs recurses for parents
                created.append(path)
            depth[0] += 1
            try:
                return real(path, *args, **kwargs)
            finally:
                depth[0] -= 1

        class Stop(Exception):
            pass

        def stop(*_a, **_k):
            raise Stop

        # Stop main() right after the folders, before any worker starts.
        S.os.makedirs = spy
        S.threading.Thread = stop
        try:
            with self.assertRaises(Stop):
                S.main()
        finally:
            S.os.makedirs = real
            import threading
            S.threading.Thread = threading.Thread
        self.assertEqual(created[:3], ["Userspace", S.DATA_FOLDER, S.SRC_FOLDER])
        self.assertEqual(sorted(os.listdir("Userspace")), ["site_data", "site_src"])
        self.assertEqual(sorted(os.listdir(".")), ["Userspace"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
