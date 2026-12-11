"""Site2Local: hook inspector tab 2 — WebSocket message log and WS hooks."""
from __future__ import annotations

import json
import queue
import re

from PyQt6.QtCore import Qt, QTimer
from PyQt6.QtWidgets import (
    QAbstractItemView, QCheckBox, QComboBox, QGridLayout, QHeaderView,
    QInputDialog, QMessageBox, QScrollArea, QSizePolicy, QSplitter,
    QTabWidget, QTreeWidget, QTreeWidgetItem, QWidget,
)

from ... import Runtime as _s2l_state
from . import Logic
from .Traffic import _hbox, _vbox

_COLUMNS = ["ts", "dir", "op", "origin", "path", "size"]
_COLUMN_LABELS = ["Time", "Dir", "Op", "Origin", "Path", "Size"]
_COLUMN_WIDTHS = {"ts": 58, "dir": 36, "op": 50, "origin": 130, "size": 56}
_HOOK_COLUMNS = ("Name", "Dir", "Op", "Origin", "Pattern", "On", "", "")
_HOOK_WIDTHS = (12, 5, 5, 14, 22, 4, 4, 4)
_MAX_ROWS = 800
_POLL_BATCH = 60
_POLL_INTERVAL_MS = 150
_PAYLOAD_SEARCH_BYTES = 8192   # payload prefix indexed for the "Payload" filter


class WebSocketTab(QWidget):
    """WS message log (left), When/Then hook editor (right), active WS hooks (bottom)."""

    def __init__(self, window, theme):
        super().__init__()
        self.window_ = window
        self.t = theme
        self.rows: dict[str, dict] = {}
        self.payload_search: dict[str, str] = {}
        self._row_counter = 0
        self.match_mode = "any"
        self.match_payload = b""
        self._syncing = False          # guards the hex <-> text feedback loop
        self._text_sync_error = False
        self.store_save, self.store_delete, self.store_load_all = \
            _s2l_state._make_hook_store("MyWSHooks", extra_binary_fields=("match_payload",))

        v_split = QSplitter(Qt.Orientation.Vertical, self)
        v_split.setChildrenCollapsible(False)
        top, self._bot = QWidget(), QWidget()
        self._bot.setStyleSheet(f"background: {theme.panel};")
        v_split.addWidget(top)
        v_split.addWidget(self._bot)
        v_split.setStretchFactor(0, 6)
        v_split.setStretchFactor(1, 1)
        v_split.setSizes([600, 120])
        _vbox(self).addWidget(v_split)

        h_split = QSplitter(Qt.Orientation.Horizontal, top)
        h_split.setChildrenCollapsible(False)
        left, right = QWidget(), QWidget()
        left.setStyleSheet(f"background: {theme.panel};")
        right.setStyleSheet(f"background: {theme.panel};")
        h_split.addWidget(left)
        h_split.addWidget(right)
        h_split.setStretchFactor(0, 50)
        h_split.setStretchFactor(1, 50)
        h_split.setSizes([520, 460])
        _vbox(top).addWidget(h_split)

        self._build_message_log(left)
        self._build_editor(right)
        self._build_active_hooks()
        self.apply_filters()
        self.update_when_panel()
        self.render_hooks()
        QTimer.singleShot(100, lambda: (self.load_hooks_from_disk(), self.render_hooks()))

    # ── Layout ───────────────────────────────────────────────────────────────

    def _build_message_log(self, left: QWidget) -> None:
        t = self.t
        lay = _vbox(left, (4, 4, 4, 4), 2)
        lay.addWidget(t.label(left, "WebSocket Messages", font=t.mono_lg, color=t.accent))

        filters = QWidget(left)
        fl = _hbox(filters)
        self.filter_edit = t.entry(filters)
        self.filter_edit.setPlaceholderText("Filter by origin or path…")
        fl.addWidget(self.filter_edit, 1)
        self.filter_payload_cb = QCheckBox("Payload", filters)
        self.filter_payload_cb.setToolTip(
            "Include the first 8 KiB of each UTF-8 payload in text filtering.")
        fl.addWidget(self.filter_payload_cb)
        self.dir_filter = QComboBox(filters)
        self.dir_filter.addItems(["All directions", "Incoming", "Outgoing"])
        self.dir_filter.setFont(t.mono_sm)
        fl.addWidget(self.dir_filter)
        self.op_filter = QComboBox(filters)
        self.op_filter.addItems(["All opcodes", "Text", "Binary"])
        self.op_filter.setFont(t.mono_sm)
        fl.addWidget(self.op_filter)
        self.filter_count = t.label(filters, "0 / 0", color=t.dim)
        fl.addWidget(self.filter_count)
        lay.addWidget(filters)

        tree = self.tree = QTreeWidget(left)
        tree.setColumnCount(len(_COLUMNS))
        tree.setHeaderLabels(_COLUMN_LABELS)
        tree.setSelectionMode(QAbstractItemView.SelectionMode.SingleSelection)
        tree.setRootIsDecorated(False)
        tree.setFont(t.mono)
        hdr = tree.header()
        for i, col in enumerate(_COLUMNS):
            if col == "path":
                hdr.setSectionResizeMode(i, QHeaderView.ResizeMode.Stretch)
            else:
                hdr.setSectionResizeMode(i, QHeaderView.ResizeMode.Interactive)
                if col in _COLUMN_WIDTHS:
                    tree.setColumnWidth(i, _COLUMN_WIDTHS[col])
        lay.addWidget(tree, 1)
        tree.itemSelectionChanged.connect(lambda: self.load_selected())

        ctrl = QWidget(left)
        ctrl.setStyleSheet(f"background: {t.panel};")
        cl = _hbox(ctrl, (8, 0, 8, 0), 6)
        lay.addWidget(ctrl)
        self.auto_scroll_cb = QCheckBox("Auto-scroll", ctrl)
        self.auto_scroll_cb.setChecked(True)
        self.paused_cb = QCheckBox("Pause", ctrl)
        cl.addWidget(self.auto_scroll_cb)
        cl.addWidget(self.paused_cb)
        cl.addWidget(t.button(ctrl, "Clear", self.clear))
        cl.addStretch(1)

        refilter = lambda *_: self.apply_filters()  # noqa: E731
        self.filter_edit.textChanged.connect(refilter)
        self.filter_payload_cb.toggled.connect(refilter)
        self.dir_filter.currentIndexChanged.connect(refilter)
        self.op_filter.currentIndexChanged.connect(refilter)
        self.paused_cb.toggled.connect(refilter)

    def _build_editor(self, right: QWidget) -> None:
        t = self.t
        lay = _vbox(right, (4, 4, 4, 4), 2)
        lay.addWidget(t.label(right, "WebSocket Hook Editor", font=t.mono_lg, color=t.accent))

        info_row = QWidget(right)
        il = _hbox(info_row)
        self.info_lbl = t.label(info_row, "← Select a WS message", color=t.accent)
        self.info_lbl.setMinimumWidth(0)
        self.info_lbl.setSizePolicy(QSizePolicy.Policy.Ignored, QSizePolicy.Policy.Preferred)
        il.addWidget(self.info_lbl, 1)
        load_btn = t.button(info_row, "Set match from selected",
                            lambda: self.load_selected(force=True), font=t.mono_sm)
        load_btn.setObjectName("s2l_ws_load_selected")
        load_btn.setToolTip(
            "Set the selected message as the original match target, even while "
            "Freeze is on. The replacement editor also loads this message.")
        il.addWidget(load_btn)
        lay.addWidget(info_row)

        row1, row2, row3 = QWidget(right), QWidget(right), QWidget(right)
        r1, r2, r3 = _hbox(row1), _hbox(row2), _hbox(row3)
        for row in (row1, row2, row3):
            lay.addWidget(row)

        r1.addWidget(t.label(row1, "Name:", color=t.accent))
        self.name_edit = t.entry(row1, width=14)
        r1.addWidget(self.name_edit)
        r1.addWidget(t.label(row1, "Dir:", color=t.accent))
        self.dir_combo = QComboBox(row1)
        self.dir_combo.setEditable(False)
        self.dir_combo.addItems(["*", "in", "out"])
        self.dir_combo.setFont(t.mono)
        self.dir_combo.setMaximumWidth(70)
        r1.addWidget(self.dir_combo)
        r1.addWidget(t.label(row1, "Op:", color=t.accent))
        self.op_combo = QComboBox(row1)
        self.op_combo.setEditable(False)
        self.op_combo.addItems(["*", "text", "bin"])
        self.op_combo.setFont(t.mono)
        self.op_combo.setMaximumWidth(80)
        r1.addWidget(self.op_combo)
        r1.addStretch(1)

        r2.addWidget(t.label(row2, "Pattern URL:", color=t.accent))
        self.pattern_edit = t.entry(row2)
        self.pattern_edit.setText(r".*")
        r2.addWidget(self.pattern_edit, 1)

        r3.addWidget(t.label(row3, "Origin URL:", color=t.accent))
        self.origin_edit = t.entry(row3)
        self.origin_edit.setText("*")
        r3.addWidget(self.origin_edit, 1)
        r3.addWidget(t.label(row3, "  (target / * / host)", color=t.dim))

        buttons = QWidget(right)
        buttons.setStyleSheet(f"background: {t.panel};")
        bl = _hbox(buttons)
        lay.addWidget(buttons)
        self.status_lbl = t.label(right, "", color=t.dim)
        lay.addWidget(self.status_lbl)

        when_then = QSplitter(Qt.Orientation.Horizontal, right)
        when_then.setChildrenCollapsible(False)
        when, then = QWidget(), QWidget()
        when.setStyleSheet(f"background: {t.panel};")
        then.setStyleSheet(f"background: {t.panel};")
        when_then.addWidget(when)
        when_then.addWidget(then)
        when_then.setStretchFactor(0, 45)
        when_then.setStretchFactor(1, 55)
        when_then.setSizes([300, 380])
        lay.addWidget(when_then, 1)
        self._build_when_panel(when)
        self._build_then_panel(then)

        bl.addWidget(t.button(buttons, "Save WS Hook", self.save_hook, font=t.mono_b), 1)
        bl.addWidget(t.button(buttons, "Test Pattern", self.test_pattern, font=t.mono_sm))

    def _build_when_panel(self, when: QWidget) -> None:
        """Left of the editor: the original payload the hook matches (read-only)."""
        t = self.t
        lay = _vbox(when, (4, 2, 4, 2), 2)
        lay.addWidget(t.label(when, "Original payload to match (kept intact):",
                              font=t.mono_sm_b, color=t.red))
        top_row = QWidget(when)
        top_row.setStyleSheet(f"background: {t.panel};")
        tr = _hbox(top_row)
        lay.addWidget(top_row)
        tr.addWidget(t.label(when, "(read-only — saved as the original match target)",
                             font=t.mono_xs, color=t.dim), 1)
        self.freeze_cb = QCheckBox("Freeze match", top_row)
        self.freeze_cb.setFont(t.mono_xs)
        self.freeze_cb.setToolTip(
            "Lock the original payload in the When panel as the match target. "
            "Selecting another message will still load it into the replacement "
            "editor, so you can edit what should replace the original.")
        self.freeze_lbl = t.label(top_row, "", font=t.mono_sm_b, color=t.accent)
        self.match_mode_combo = QComboBox(top_row)
        self.match_mode_combo.addItems(list(Logic.WS_MATCH_MODES))
        self.match_mode_combo.setFont(t.mono_xs)
        self.match_mode_combo.setCurrentText("Any payload")
        self.match_mode_combo.setToolTip(
            "Choose whether a hook matches any payload, exact bytes, a regex, or contained bytes.")
        tr.addWidget(self.freeze_lbl)
        tr.addWidget(self.match_mode_combo)
        tr.addWidget(self.freeze_cb)
        self.freeze_cb.stateChanged.connect(self._on_freeze_toggle)
        self.match_mode_combo.currentTextChanged.connect(self._on_match_mode_changed)

        tabs = QTabWidget(when)
        tabs.setFont(t.mono_sm)
        self.when_text = t.text_box(tabs, wrap=True, readonly=True)
        self.when_text.setStyleSheet(f"background: {t.panel}; color: {t.yellow};")
        self.when_json = t.text_box(tabs, wrap=False, readonly=True)
        self.when_json.setStyleSheet(f"background: {t.panel}; color: {t.fg};")
        self.when_hex = t.text_box(tabs, wrap=False, readonly=True)
        self.when_hex.setObjectName("s2l_ws_match_hex")
        self.when_hex.setStyleSheet(f"background: {t.panel}; color: {t.green};")
        tabs.addTab(self.when_text, "Text")
        tabs.addTab(self.when_json, "JSON")
        tabs.addTab(self.when_hex, "Hex")
        lay.addWidget(tabs, 1)

    def _build_then_panel(self, then: QWidget) -> None:
        """Right of the editor: the replacement payload (synchronized hex and text)."""
        t = self.t
        lay = _vbox(then, (4, 2, 4, 2), 2)
        lay.addWidget(t.label(then, "Replacement payload (saved separately from the original):",
                              font=t.mono_sm_b, color=t.green))
        tabs = self.then_tabs = QTabWidget(then)
        tabs.setFont(t.mono_sm)
        ignored = QSizePolicy(QSizePolicy.Policy.Ignored, QSizePolicy.Policy.Ignored)
        self.hex_box = t.text_box(tabs, wrap=False)
        self.hex_box.setObjectName("s2l_ws_replacement_hex")
        self.hex_box.setPlaceholderText(
            "Enter bytes such as: 48 65 6c 6c 6f\n"
            "Offsets are optional; bytes can be added or removed freely.")
        self.hex_box.setToolTip("Space-separated bytes. No offsets or length fields are required.")
        self.hex_box.setStyleSheet(f"background: {t.panel}; color: {t.green};")
        self.hex_box.setSizePolicy(ignored)
        self.text_box = t.text_box(tabs, wrap=True)
        self.text_box.setObjectName("s2l_ws_replacement_text")
        self.text_box.setStyleSheet(f"background: {t.panel_alt}; color: {t.fg};")
        self.text_box.setSizePolicy(ignored)

        enc_row = QWidget(then)
        er = _hbox(enc_row)
        er.addWidget(t.label(enc_row, "Text encoding:", color=t.accent))
        self.encoding_combo = QComboBox(enc_row)
        self.encoding_combo.setObjectName("s2l_ws_encoding")
        self.encoding_combo.setEditable(True)
        self.encoding_combo.addItems(Logic.ENCODING_OPTS)
        self.encoding_combo.setCurrentText("Auto")
        self.encoding_combo.setToolTip(
            "Auto detects BOMs and common Unicode byte patterns; choose or type "
            "any encoding supported by Python's codecs for other payloads.")
        er.addWidget(self.encoding_combo, 1)
        lay.addWidget(enc_row)
        tabs.addTab(self.hex_box, "Hex (raw bytes)")
        tabs.addTab(self.text_box, "Text")
        tabs.setToolTip("Edit either representation. Text uses the selected encoding; "
                        "use Hex for arbitrary binary payloads.")
        lay.addWidget(tabs, 1)

        self.hex_box.textChanged.connect(self.sync_text_from_hex)
        self.text_box.textChanged.connect(self.sync_hex_from_text)
        self.encoding_combo.currentTextChanged.connect(self.sync_text_from_hex)

    def _build_active_hooks(self) -> None:
        t, bot = self.t, self._bot
        lay = _vbox(bot, (0, 4, 0, 0), 2)
        lay.addWidget(t.label(bot, "Active WebSocket Hooks", font=t.mono_lg, color=t.accent))
        scroll = QScrollArea(bot)
        scroll.setWidgetResizable(True)
        self.hooks_inner = QWidget()
        self.hooks_inner.setStyleSheet(f"background: {t.panel};")
        self.hooks_grid = QGridLayout(self.hooks_inner)
        self.hooks_grid.setContentsMargins(8, 4, 8, 4)
        self.hooks_grid.setSpacing(4)
        scroll.setWidget(self.hooks_inner)
        lay.addWidget(scroll, 1)

    # ── Message log ──────────────────────────────────────────────────────────

    def _status(self, text: str, color: str) -> None:
        self.t.set_status(self.status_lbl, text, color)

    def clear(self) -> None:
        self.tree.clear()
        self.rows.clear()
        self.payload_search.clear()
        self.apply_filters()

    def add_entry(self, entry: dict) -> None:
        direction = entry["direction"]
        color = self.t.color("green" if direction == "in" else "cyan")
        item = QTreeWidgetItem([
            entry["ts"], Logic.ws_direction_label(direction),
            (entry.get("op_name") or "").upper(), entry["origin"], entry["path"],
            Logic.fmt_row_size(entry["size"]),
        ])
        for col in range(item.columnCount()):
            item.setForeground(col, color)
        self._row_counter += 1
        row_id = str(self._row_counter)
        item.setData(0, Qt.ItemDataRole.UserRole, row_id)
        self.tree.addTopLevelItem(item)
        self.rows[row_id] = entry
        self.payload_search[row_id] = (
            (entry.get("payload") or b"")[:_PAYLOAD_SEARCH_BYTES]
            .decode("utf-8", "replace").casefold())
        if self.tree.topLevelItemCount() > _MAX_ROWS:
            removed = self.tree.takeTopLevelItem(0).data(0, Qt.ItemDataRole.UserRole)
            self.rows.pop(removed, None)
            self.payload_search.pop(removed, None)

    def poll(self) -> None:
        """Drain the proxy's WS message queue into the table (runs on a QTimer)."""
        try:
            if self.paused_cb.isChecked():
                self.apply_filters()  # refresh the "+N queued" counter
                return
            received = 0
            for _ in range(_POLL_BATCH):
                try:
                    entry = _s2l_state._gui_ws_log_queue.get_nowait()
                except queue.Empty:
                    break
                self.add_entry(entry)
                received += 1
            if received:
                self.apply_filters(scroll=True)
        except Exception as exc:
            _s2l_state.log(f"WebSocket poll raised {type(exc).__name__}: {exc}", "ERROR")

    def start_polling(self) -> QTimer:
        timer = QTimer(self._bot)
        timer.timeout.connect(self.poll)
        timer.start(_POLL_INTERVAL_MS)
        return timer

    def apply_filters(self, scroll: bool = False) -> None:
        query = self.filter_edit.text().strip().casefold()
        search_payload = self.filter_payload_cb.isChecked()
        direction, opcode = self.dir_filter.currentText(), self.op_filter.currentText()
        total = self.tree.topLevelItemCount()
        visible, last_visible = 0, None
        for i in range(total):
            item = self.tree.topLevelItem(i)
            row_id = item.data(0, Qt.ItemDataRole.UserRole)
            matches = Logic.ws_row_matches(
                self.rows.get(row_id, {}), self.payload_search.get(row_id, ""),
                query, search_payload, direction, opcode)
            item.setHidden(not matches)
            if matches:
                visible += 1
                last_visible = item

        count = self.filter_count
        if self.paused_cb.isChecked():
            queued = _s2l_state._gui_ws_log_queue.qsize()
            count.setText(f"Paused (+{queued} queued)" if queued else
                          (f"{visible} / {total} · Paused" if total else "Paused"))
            count.setToolTip(f"{visible} visible out of {total} captured; "
                             f"{queued} message(s) waiting in the queue.")
        elif total:
            count.setText(f"{visible} / {total}")
            count.setToolTip(f"{visible} WebSocket message(s) visible out of {total} captured.")
        else:
            count.setText("Waiting for frames")
            count.setToolTip("The WebSocket connection can be open while idle. "
                             "Interact with the page to make it send or receive a frame.")
        if scroll and self.auto_scroll_cb.isChecked() and last_visible is not None:
            self.tree.scrollToItem(last_visible)

    def load_selected(self, force: bool = False) -> None:
        """Load the selected message into the editor.

        The replacement editor always follows the selection; the match target
        (When panel) does too, unless Freeze is on and ``force`` is False.
        """
        items = self.tree.selectedItems()
        if not items:
            self._status("Select a WebSocket message first.", self.t.yellow)
            return
        data = self.rows.get(items[0].data(0, Qt.ItemDataRole.UserRole))
        if not data:
            return
        payload = data.get("payload") or b""
        full_len = max(len(payload), data.get("size") or 0)
        cap = _s2l_state._EDITOR_MAX_BYTES
        # Cap what the editor/matcher sees so a multi-MB message cannot freeze
        # the UI. The full message is still captured to disk with CAPTURE_WS.
        payload = payload[:cap]
        direction = data.get("direction", "?")
        dir_disp = Logic.ws_direction_label(direction, upper_unknown=True)
        op_disp = (data.get("op_name") or "?").upper()
        note = f"  · editor-capped @ {_s2l_state._fmt_size(cap)}" if full_len > cap else ""
        info = f"{dir_disp}  {op_disp}  {data['ws_url']}  [{_s2l_state._fmt_size(full_len)}]{note}"
        self.info_lbl.setText(info)
        self.info_lbl.setToolTip(info)
        self.hex_box.setPlainText(Logic.bytes_to_hexdump(payload))
        self.sync_text_from_hex()
        self.dir_combo.setCurrentText(direction if direction in ("in", "out") else "*")
        self.op_combo.setCurrentText(Logic.WS_OPCODE_NAMES.get(data.get("opcode", 0), "*"))
        self.pattern_edit.setText(Logic.ws_path_pattern(data.get("ws_url", "")))
        self.origin_edit.setText(data.get("origin", "") or "*")
        if not self.name_edit.text().strip():
            self.name_edit.setText(f"ws_{direction}_{op_disp.lower()}")
        frozen = self.freeze_cb.isChecked()
        if not frozen or force:
            self.match_payload = bytes(payload)
            self.match_mode = "exact"
            self.match_mode_combo.setCurrentText(Logic.WS_MATCH_LABELS["exact"])
        self.update_when_panel()
        if frozen and not force:
            self._status("Replacement loaded from selected message; frozen match target unchanged.",
                         self.t.accent)

    # ── When panel ───────────────────────────────────────────────────────────

    def _on_freeze_toggle(self, _state) -> None:
        if self.freeze_cb.isChecked():
            self.t.set_status(self.freeze_lbl, "[FROZEN]", self.t.accent)
        else:
            self.freeze_lbl.setText("")

    def _on_match_mode_changed(self, text: str) -> None:
        self.match_mode = Logic.WS_MATCH_MODES.get(text, "any")
        self.update_when_panel()

    def update_when_panel(self, *_):
        t = self.t
        mode = (self.match_mode or "any").strip().lower() or "any"
        payload = self.match_payload
        if mode == "any" or not payload:
            self.when_text.setPlainText(
                "Any payload matching the URL, direction and opcode filters "
                "will trigger this hook.\n\n"
                "Freeze locks only the original match target. Selecting another "
                "message still loads it into the replacement editor.")
            self.when_json.setPlainText("No exact payload selected.")
            self.when_hex.setPlainText("")
            self.when_text.setStyleSheet(f"background: {t.panel}; color: {t.dim};")
            return
        display = Logic.printable_preview(payload)
        if mode == "regex":
            self.when_text.setPlainText(
                f"[payload regex]\n{display}\n\n"
                "Only payloads matching this expression trigger the hook.")
        elif mode == "contains":
            self.when_text.setPlainText(
                f"[payload contains]\n{display}\n\n"
                "Only payloads containing these bytes trigger the hook.")
        else:
            self.when_text.setPlainText(display)
        try:
            pretty = json.dumps(json.loads(payload.decode("utf-8", errors="replace")),
                                indent=2, ensure_ascii=False)
        except (json.JSONDecodeError, RecursionError):
            pretty = "This payload is not valid JSON."
        self.when_json.setPlainText(pretty)
        self.when_hex.setPlainText(Logic.bytes_to_hexdump(payload))
        self.when_text.setStyleSheet(f"background: {t.panel}; color: {t.yellow};")

    # ── Then panel (hex <-> text sync) ───────────────────────────────────────

    def sync_text_from_hex(self, *_):
        """Decode valid replacement bytes with the selected codec into the text tab."""
        if self._syncing:
            return
        t = self.t
        data = Logic.hexdump_to_bytes(self.hex_box.toPlainText())
        if data is None:
            self._text_sync_error = True
            self._status("Hex invalid: odd digit count or non-hex character.", t.red)
            return
        try:
            requested, encoding = Logic.resolve_encoding(self.encoding_combo.currentText(), data)
        except ValueError as exc:
            self._text_sync_error = True
            self._status(str(exc), t.red)
            return
        lossy = False
        try:
            decoded = data.decode(encoding, errors="strict")
        except UnicodeError:
            try:
                decoded = data.decode(encoding, errors="replace")
            except UnicodeError as exc:
                self._text_sync_error = True
                self._status(f"Cannot decode with {encoding}: {exc}", t.red)
                return
            lossy = True
        self._syncing = True
        try:
            self.text_box.setPlainText(decoded)
        finally:
            self._syncing = False
        self._text_sync_error = False
        detected = f" · detected {encoding}" if requested.casefold() == "auto" else f" · {encoding}"
        message = f"Replacement valid: {len(data)} byte(s){detected}."
        if lossy:
            message += " Decode used replacement characters; select another encoding."
        self._status(message, t.yellow if lossy else t.dim)

    def sync_hex_from_text(self, *_):
        """Encode text edits with the chosen codec and refresh the hex tab."""
        if self._syncing:
            return
        try:
            current = Logic.hexdump_to_bytes(self.hex_box.toPlainText()) or b""
            requested, encoding = Logic.resolve_encoding(self.encoding_combo.currentText(), current)
            data = self.text_box.toPlainText().encode(encoding, errors="strict")
        except (LookupError, UnicodeError, ValueError) as exc:
            self._text_sync_error = True
            self._status(f"Text cannot be encoded: {exc}", self.t.red)
            return
        self._syncing = True
        try:
            self.hex_box.setPlainText(Logic.bytes_to_hexdump(data))
        finally:
            self._syncing = False
        self._text_sync_error = False
        label = encoding if requested.casefold() == "auto" else requested
        self._status(f"Text encoded as {label}: {len(data)} byte(s).", self.t.dim)

    # ── Hooks ────────────────────────────────────────────────────────────────

    def load_hooks_from_disk(self) -> None:
        """Load WS hooks saved under Userspace/site_data/MyWSHooks/{host}/."""
        for hook in self.store_load_all(dict(Logic.WS_HOOK_DEFAULTS)):
            hook.setdefault("match_mode", "any")
            hook.setdefault("match_payload", b"")
            hook.setdefault("frozen", False)
            with _s2l_state._gui_ws_hooks_lock:
                if any(h["name"] == hook["name"] for h in _s2l_state._gui_ws_hooks):
                    continue
                _s2l_state._gui_ws_hooks.append(hook)
            detail = "· FROZEN" if hook.get("frozen") else "match=" + hook.get("match_mode", "any")
            _s2l_state.log(f"Loaded WS hook '{hook['name']}' ({detail}) from disk", "HOOK")

    def save_hook(self):
        win, t = self.window_, self.t
        name = self.name_edit.text().strip()
        if not name:
            QMessageBox.warning(win, "S2L", "Hook name is required.")
            return
        if self.then_tabs.currentWidget() is self.text_box and self._text_sync_error:
            QMessageBox.warning(win, "S2L",
                "The text editor is not synchronized. Fix the encoding or "
                "switch to Hex and correct the payload before saving.")
            return
        body = Logic.hexdump_to_bytes(self.hex_box.toPlainText())
        if body is None:
            QMessageBox.critical(win, "S2L", "Invalid hex — fix the highlighted error before saving.")
            return
        if not body:
            QMessageBox.warning(win, "S2L", "Hook payload is empty — nothing to inject.")
            return
        pattern = self.pattern_edit.text().strip() or r".*"
        error = Logic.validate_pattern(pattern)
        if error:
            QMessageBox.critical(win, "S2L", f"Invalid pattern: {error}")
            return
        mode = self.match_mode
        match_payload = self.match_payload if mode != "any" else b""
        if mode != "any" and not match_payload:
            QMessageBox.warning(win, "S2L",
                "Select a captured message for a payload match, or choose Any payload.")
            return
        if mode == "regex":
            error = Logic.validate_pattern(match_payload.decode("utf-8", "ignore"), re.DOTALL)
            if error:
                QMessageBox.critical(win, "S2L", f"Invalid payload regex: {error}")
                return
        op_text = self.op_combo.currentText()
        # `frozen` is persisted with the hook so the When panel stays pinned
        # after a restart: editing the hook restores the Freeze checkbox.
        hook = {
            "name":          name,
            "direction":     self.dir_combo.currentText(),
            "opcode":        Logic.WS_OPCODES.get(op_text, 0),
            "pattern":       pattern,
            "origin_url":    self.origin_edit.text().strip() or "*",
            "body_bytes":    body,
            "enabled":       True,
            "match_mode":    mode,
            "match_payload": match_payload,
            "frozen":        self.freeze_cb.isChecked(),
        }
        # Ask before taking the lock: the WS pumps read these hooks on every
        # frame and must not stall behind a modal dialog.
        with _s2l_state._gui_ws_hooks_lock:
            exists = any(h["name"] == name for h in _s2l_state._gui_ws_hooks)
        if exists and QMessageBox.question(
                win, "S2L", f"A WS hook named '{name}' already exists.\nReplace it?"
                ) != QMessageBox.StandardButton.Yes:
            return
        with _s2l_state._gui_ws_hooks_lock:
            _s2l_state._gui_ws_hooks[:] = [h for h in _s2l_state._gui_ws_hooks if h["name"] != name]
            _s2l_state._gui_ws_hooks.append(hook)
        saved = self.store_save(hook)
        self.render_hooks()
        if not saved:
            self._status(f"'{name}' is active for this session, but disk save failed. "
                         "Check the terminal log.", t.red)
            return
        trigger = Logic.WS_TRIGGER_DESC.get(mode, "any payload")
        summary = f"[dir={hook['direction']} op={op_text} trigger={trigger}]"
        self._status(f"Saved '{name}'  {summary}  {pattern}", t.green)
        _s2l_state.log(f"GUI WS hook saved: '{name}' {summary} {pattern}", "HOOK")

    def test_pattern(self):
        pattern = self.pattern_edit.text().strip()
        path, ok = QInputDialog.getText(self.window_, "Test WS Hook",
                                        "Enter a WS path to test (e.g. /ws/chat):")
        if not ok or path is None:
            return
        error = Logic.validate_pattern(pattern)
        if error:
            QMessageBox.critical(self.window_, "S2L", f"Invalid pattern: {error}")
            return
        matched = Logic.pattern_matches(pattern, path)
        self._status(f"{'MATCH' if matched else 'NO MATCH'}: pattern against '{path}'",
                     self.t.green if matched else self.t.red)

    def edit_hook(self, hook: dict) -> None:
        self.name_edit.setText(hook["name"])
        self.dir_combo.setCurrentText(hook.get("direction", "*") or "*")
        self.op_combo.setCurrentText(Logic.WS_OPCODE_NAMES.get(hook.get("opcode", 0), "*"))
        self.pattern_edit.setText(hook["pattern"])
        self.origin_edit.setText(hook.get("origin_url", "*") or "*")
        self.hex_box.setPlainText(Logic.bytes_to_hexdump(hook["body_bytes"]))
        self.sync_text_from_hex()
        # Restore the payload before the mode: the When panel renders from it.
        self.match_payload = hook.get("match_payload", b"") or b""
        self.match_mode = hook.get("match_mode", "any") or "any"
        self.match_mode_combo.setCurrentText(
            Logic.WS_MATCH_LABELS.get(self.match_mode, "Any payload"))
        self.freeze_cb.setChecked(bool(hook.get("frozen", False)))
        self.update_when_panel()
        self._status(f"Editing '{hook['name']}'", self.t.yellow)

    def toggle_hook(self, hook: dict, enabled: bool) -> None:
        with _s2l_state._gui_ws_hooks_lock:
            hook["enabled"] = enabled
        self.store_save(hook)
        self.render_hooks()

    def delete_hook(self, name: str) -> None:
        with _s2l_state._gui_ws_hooks_lock:
            _s2l_state._gui_ws_hooks[:] = [h for h in _s2l_state._gui_ws_hooks if h["name"] != name]
        self.store_delete(name)
        self.render_hooks()
        self._status(f"Deleted '{name}'.", self.t.yellow)

    def render_hooks(self) -> None:
        """Rebuild the Active WebSocket Hooks grid from the shared hook list."""
        t, grid, inner = self.t, self.hooks_grid, self.hooks_inner
        while grid.count():
            widget = grid.takeAt(0).widget()
            if widget is not None:
                widget.deleteLater()
        left, center = Qt.AlignmentFlag.AlignLeft, Qt.AlignmentFlag.AlignCenter
        for col, (title, width) in enumerate(zip(_HOOK_COLUMNS, _HOOK_WIDTHS)):
            lbl = t.label(inner, title, font=t.mono_sm_b, color=t.accent)
            lbl.setMinimumWidth(width * 8)
            grid.addWidget(lbl, 0, col, left)
        with _s2l_state._gui_ws_hooks_lock:
            hooks = list(_s2l_state._gui_ws_hooks)
        if not hooks:
            grid.addWidget(t.label(inner, "No WS hooks saved yet.", color=t.dim), 1, 0, 1, 8, left)
            return
        op_names = {1: "TEXT", 2: "BIN", 0: "*"}
        for row, h in enumerate(hooks, start=1):
            on = h["enabled"]
            pattern = h["pattern"]
            cells = (
                (h["name"], t.fg),
                (h.get("direction", "*") or "*", t.yellow),
                (op_names.get(h.get("opcode", 0), "*"), t.green),
                (Logic.ellipsize(h.get("origin_url", "*") or "*", 14), t.cyan),
                (pattern[:22] + ("…" if len(pattern) > 22 else ""), t.dim),
            )
            for col, (text, color) in enumerate(cells):
                grid.addWidget(t.label(inner, text, color=color if on else t.dim), row, col, left)

            cb = QCheckBox(inner)
            cb.setChecked(on)
            cb.stateChanged.connect(
                lambda _state, hook=h, box=cb: self.toggle_hook(hook, box.isChecked()))
            grid.addWidget(cb, row, 5, center)

            edit_btn = t.button(inner, "Ed", lambda _=False, hook=h: self.edit_hook(hook), font=t.mono_xs)
            edit_btn.setStyleSheet(f"background: {t.green_bg}; color: {t.green}; border: 1px solid #2a4a35;")
            grid.addWidget(edit_btn, row, 6, center)

            del_btn = t.button(inner, "X", lambda _=False, name=h["name"]: self.delete_hook(name), font=t.mono_xs)
            del_btn.setStyleSheet(f"background: {t.red_bg}; color: {t.red}; border: 1px solid #5a2a30;")
            grid.addWidget(del_btn, row, 7, center)
