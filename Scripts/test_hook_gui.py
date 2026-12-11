"""Hook inspector (HOOK_GUI) logic and offscreen widget behavior.

Run from the project root:
    python -B Scripts/test_hook_gui.py

The Logic tests need no Qt. The widget tests need PyQt6 and run on Qt's
offscreen platform (no display); they are skipped when PyQt6 is missing.
"""
import os
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _testenv  # noqa: E402

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
_testenv.import_copy("s2l-hookgui-")
from Site2Local import Runtime as S  # noqa: E402
from Site2Local.Hooks.GUI import Logic  # noqa: E402

try:
    from PyQt6.QtWidgets import QMessageBox
    from Site2Local.Hooks.GUI import App
    HAVE_QT = True
except ImportError:
    HAVE_QT = False


def http_entry(i=0, path="/api/items", status=200, method="GET", body=b'{"a":1}'):
    return {"ts": "12:00:00", "method": method, "origin": "", "path": path,
            "query": "v=1", "status": status, "web_type": "XHR",
            "ct": "application/json", "size": len(body), "body": body,
            "req_headers": {"Accept": "*/*", "Host": "x"}, "hooked": False}


def ws_entry(payload=b'{"op":"hi"}', direction="in", opcode=1):
    return {"ts": "12:00:00", "direction": direction, "opcode": opcode,
            "op_name": "text" if opcode == 1 else "binary", "origin": "example.com",
            "path": "/ws/chat", "ws_url": "wss://example.com/ws/chat",
            "size": len(payload), "payload": payload}


class LogicTests(unittest.TestCase):
    def test_row_size(self):
        self.assertEqual(Logic.fmt_row_size(0), "—")
        self.assertEqual(Logic.fmt_row_size(512), "512B")
        self.assertEqual(Logic.fmt_row_size(2048), "2KB")
        self.assertEqual(Logic.fmt_row_size(3 * 1024 * 1024), "3.0MB")

    def test_hexdump_round_trip_and_legacy_offsets(self):
        data = bytes(range(40))
        dump = Logic.bytes_to_hexdump(data)
        self.assertEqual(len(dump.splitlines()), 3)
        self.assertEqual(Logic.hexdump_to_bytes(dump), data)
        self.assertEqual(Logic.hexdump_to_bytes("00000000  48 65\n00000010  6c"), b"Hel")
        self.assertIsNone(Logic.hexdump_to_bytes("4"))
        self.assertIsNone(Logic.hexdump_to_bytes("zz"))

    def test_auto_encoding(self):
        self.assertEqual(Logic.auto_encoding("héllo".encode()), "utf-8")
        self.assertEqual(Logic.auto_encoding("hello".encode("utf-16-le")), "utf-16-le")
        self.assertEqual(Logic.auto_encoding(b"\xef\xbb\xbfx"), "utf-8-sig")
        self.assertEqual(Logic.auto_encoding(b"\xe9t\xe9"), "cp1252")
        with self.assertRaises(ValueError):
            Logic.resolve_encoding("no-such-codec", b"")

    def test_hook_name_suggestion(self):
        self.assertEqual(Logic.suggest_hook_name("/api/v1/users"), "users")
        self.assertEqual(Logic.suggest_hook_name("/a/" + "f" * 40), "a")
        self.assertEqual(Logic.suggest_hook_name("/"), "")

    def test_status_wildcard_round_trip(self):
        self.assertEqual(Logic.parse_status("*"), 0)
        self.assertEqual(Logic.parse_status("404"), 404)
        self.assertIsNone(Logic.parse_status("abc"))
        self.assertEqual(Logic.status_text(0), "*")
        self.assertEqual(Logic.status_text(418), "418")

    def test_curl_skips_hop_headers_and_quotes(self):
        entry = http_entry(method="POST", body=b"it's")
        curl = Logic.build_curl(entry, 8080, {"GET", "HEAD"})
        self.assertIn("-X POST", curl)
        self.assertNotIn("Host:", curl)
        # body is the RESPONSE body: it must never become request data.
        self.assertNotIn("-d", curl)
        self.assertIn("'http://localhost:8080/api/items?v=1'", curl)

    def test_gui_cap_and_preview_report_full_size(self):
        cap = S._EDITOR_MAX_BYTES
        small = b"x" * 10
        self.assertIs(S._gui_cap(small), small)          # no copy when it fits
        capped = S._gui_cap(b"y" * (cap + 5000))
        self.assertEqual(len(capped), cap)
        text, truncated = S._editor_preview(capped, "text/plain", full_size=cap + 5000)
        self.assertTrue(truncated)
        self.assertIn(S._fmt_size(cap + 5000), text)
        self.assertEqual(S._editor_preview(small, "text/plain", full_size=10), ("x" * 10, False))

    def test_import_export_round_trip(self):
        hook = {"name": "h", "method": "GET", "status": 0, "pattern": "^/$",
                "origin_url": "*", "body_bytes": b"<p>x</p>", "enabled": False}
        exported = Logic.hooks_for_export([hook])
        self.assertEqual(exported[0]["body"], "<p>x</p>")
        self.assertEqual(Logic.hook_from_import(exported[0]), hook)

    def test_ws_filter(self):
        entry = ws_entry()
        args = dict(query="", search_payload=False,
                    direction_filter="All directions", opcode_filter="All opcodes")
        self.assertTrue(Logic.ws_row_matches(entry, "", **args))
        self.assertFalse(Logic.ws_row_matches(entry, "", **{**args, "direction_filter": "Outgoing"}))
        self.assertFalse(Logic.ws_row_matches(entry, "", **{**args, "opcode_filter": "Binary"}))
        self.assertFalse(Logic.ws_row_matches(entry, "hi", **{**args, "query": "hi"}))
        self.assertTrue(Logic.ws_row_matches(
            entry, '{"op":"hi"}', **{**args, "query": "hi", "search_payload": True}))

    def test_traffic_colors(self):
        self.assertEqual(Logic.traffic_color_role(http_entry(status=500)), "red")
        self.assertEqual(Logic.traffic_color_role({**http_entry(), "hooked": True}), "purple")
        self.assertEqual(Logic.traffic_color_role({**http_entry(), "ct": "text/css"}), "green")


@unittest.skipUnless(HAVE_QT, "PyQt6 not installed")
class WindowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._cwd = os.getcwd()
        cls._dir = tempfile.TemporaryDirectory(prefix="s2l-hookgui-data-")
        os.chdir(cls._dir.name)  # hook stores write under ./Userspace/site_data
        cls.win = App.create_window()

    @classmethod
    def tearDownClass(cls):
        cls.win.close()
        os.chdir(cls._cwd)
        cls._dir.cleanup()

    def setUp(self):
        self.http = self.win.traffic
        self.ws = self.win.websocket
        self.http.clear()
        self.ws.clear()
        S._gui_hooks.clear()
        S._gui_ws_hooks.clear()
        for tab in (self.http, self.ws):
            tab.name_edit.clear()
            tab.pattern_edit.setText(".*")
        self.ws.freeze_cb.setChecked(False)
        self.http.search_edit.clear()
        # A modal dialog would block the offscreen run forever: make any
        # dialog a test does not expect fail loudly instead.
        for name in ("warning", "critical", "question", "information"):
            guard = patch.object(QMessageBox, name, side_effect=AssertionError(
                f"unexpected QMessageBox.{name}"))
            guard.start()
            self.addCleanup(guard.stop)

    def select_first(self, tab):
        tab.tree.setCurrentItem(tab.tree.topLevelItem(0))

    def test_poll_fills_table_and_selection_fills_form(self):
        S._gui_log_queue.put(http_entry(path="/api/users"))
        self.http.poll()
        self.assertEqual(self.http.tree.topLevelItemCount(), 1)
        self.select_first(self.http)
        self.assertEqual(self.http.pattern_edit.text(), r"^/api/users$")
        self.assertEqual(self.http.name_edit.text(), "users")
        self.assertIn('"a"', self.http.body_box.toPlainText())

    def test_new_rows_respect_active_search(self):
        self.http.search_edit.setText("users")
        S._gui_log_queue.put(http_entry(path="/api/users"))
        S._gui_log_queue.put(http_entry(path="/api/orders"))
        self.http.poll()
        hidden = [self.http.tree.topLevelItem(i).isHidden() for i in range(2)]
        self.assertEqual(hidden, [False, True])

    def test_pushed_bodies_are_capped_for_the_gui(self):
        big = b"z" * (S._EDITOR_MAX_BYTES * 3)
        with patch.object(S, "HOOK_GUI", True):
            S._gui_push_raw("GET", "/big.bin", 200, "text/plain", big, _skip_log=True)
        self.http.poll()
        entry = next(iter(self.http.rows.values()))
        self.assertEqual(len(entry["body"]), S._EDITOR_MAX_BYTES)
        self.assertEqual(entry["size"], len(big))
        self.select_first(self.http)
        self.assertIn(S._fmt_size(len(big)), self.http.body_box.toPlainText())

    def test_trimmed_rows_release_their_entries(self):
        from Site2Local.Hooks.GUI import Traffic
        with patch.object(Traffic, "_MAX_ROWS", 5):
            for i in range(12):
                self.http.add_entry(http_entry(path=f"/p{i}"))
        self.assertEqual(self.http.tree.topLevelItemCount(), 5)
        self.assertEqual(len(self.http.rows), 5)

    def test_save_edit_keeps_wildcard_status(self):
        self.http.name_edit.setText("any-status")
        self.http.body_box.setPlainText("replaced")
        self.http.status_combo.setCurrentText("*")
        self.http.save_hook()
        self.assertEqual(S._gui_hooks[0]["status"], 0)
        self.http.status_combo.setCurrentText("404")
        self.http.edit_hook(S._gui_hooks[0])
        self.assertEqual(self.http.status_combo.currentText(), "*")

    def test_rejected_replacement_keeps_existing_hook(self):
        self.http.name_edit.setText("keep")
        self.http.body_box.setPlainText("v1")
        self.http.save_hook()
        self.http.pattern_edit.setText("(")  # invalid regex
        with patch.object(QMessageBox, "critical") as critical:
            self.http.save_hook()
        critical.assert_called_once()
        self.assertEqual([h["name"] for h in S._gui_hooks], ["keep"])
        self.assertEqual(S._gui_hooks[0]["body_bytes"], b"v1")

    def test_hook_rows_toggle_and_delete(self):
        self.http.name_edit.setText("row")
        self.http.body_box.setPlainText("x")
        self.http.save_hook()
        self.http.toggle_hook(S._gui_hooks[0], False)
        self.assertFalse(S._gui_hooks[0]["enabled"])
        self.http.delete_hook("row")
        self.assertEqual(S._gui_hooks, [])

    def test_ws_select_loads_payload_and_freeze_keeps_match(self):
        S._gui_ws_log_queue.put(ws_entry(b"first"))
        S._gui_ws_log_queue.put(ws_entry(b"second"))
        self.ws.poll()
        self.assertEqual(self.ws.tree.topLevelItemCount(), 2)
        self.select_first(self.ws)
        self.assertEqual(self.ws.text_box.toPlainText(), "first")
        self.assertEqual(self.ws.match_payload, b"first")
        self.ws.freeze_cb.setChecked(True)
        self.ws.tree.setCurrentItem(self.ws.tree.topLevelItem(1))
        self.assertEqual(self.ws.text_box.toPlainText(), "second")
        self.assertEqual(self.ws.match_payload, b"first")
        self.ws.load_selected(force=True)
        self.assertEqual(self.ws.match_payload, b"second")

    def test_ws_hex_text_sync(self):
        self.ws.text_box.setPlainText("Hi")
        self.assertEqual(self.ws.hex_box.toPlainText(), "48 69")
        self.ws.hex_box.setPlainText("4f 4b")
        self.assertEqual(self.ws.text_box.toPlainText(), "OK")

    def test_ws_replace_prompt_runs_without_holding_the_lock(self):
        S._gui_ws_log_queue.put(ws_entry(b"ping"))
        self.ws.poll()
        self.select_first(self.ws)
        self.ws.name_edit.setText("dup")
        self.ws.save_hook()
        lock_free = []

        def answer(*_args):
            acquired = S._gui_ws_hooks_lock.acquire(blocking=False)
            lock_free.append(acquired)
            if acquired:
                S._gui_ws_hooks_lock.release()
            return QMessageBox.StandardButton.Yes

        with patch.object(QMessageBox, "question", side_effect=answer):
            self.ws.save_hook()
        self.assertEqual(lock_free, [True])
        self.assertEqual(len(S._gui_ws_hooks), 1)

    def test_hooks_persist_and_reload(self):
        self.ws.name_edit.setText("disk")
        self.ws.hex_box.setPlainText("01 02")
        self.ws.match_mode_combo.setCurrentText("Any payload")
        self.ws.save_hook()
        S._gui_ws_hooks.clear()
        self.ws.load_hooks_from_disk()
        self.assertEqual(S._gui_ws_hooks[0]["body_bytes"], b"\x01\x02")


if __name__ == "__main__":
    unittest.main(verbosity=2)
