"""Site2Local: hook inspector tab 1 — HTTP traffic log, body editor and HTTP hooks."""
from __future__ import annotations

import json
import queue
import re

from PyQt6.QtCore import Qt, QTimer
from PyQt6.QtGui import QKeySequence, QShortcut, QTextCursor
from PyQt6.QtWidgets import (
    QAbstractItemView, QApplication, QCheckBox, QComboBox, QFileDialog,
    QGridLayout, QHBoxLayout, QHeaderView, QInputDialog, QMessageBox,
    QScrollArea, QSizePolicy, QSplitter, QTreeWidget, QTreeWidgetItem,
    QVBoxLayout, QWidget,
)

from ... import Runtime as _s2l_state
from ...Rewriting.HTML.ServiceWorker import _strip_s2l_injector
from . import Logic

_COLUMNS = ["ts", "method", "origin", "path", "status", "web_type", "ct", "size"]
_COLUMN_LABELS = ["Time", "Method", "Origin", "Path", "Status", "Web Type", "File Type", "Size"]
_COLUMN_WIDTHS = {"ts": 58, "method": 50, "origin": 110, "status": 44,
                  "web_type": 72, "ct": 100, "size": 56}
_HOOK_COLUMNS = ("Name", "Method", "Status", "Origin", "Pattern", "On", "", "")
_HOOK_WIDTHS = (16, 7, 6, 18, 28, 4, 4, 4)
_MAX_ROWS = 800        # traffic rows kept in the table (oldest dropped first)
_POLL_BATCH = 60       # queue entries drained per tick
_POLL_INTERVAL_MS = 120


def _hbox(parent, margins=(0, 0, 0, 0), spacing=4) -> QHBoxLayout:
    lay = QHBoxLayout(parent)
    lay.setContentsMargins(*margins)
    lay.setSpacing(spacing)
    return lay


def _vbox(parent, margins=(0, 0, 0, 0), spacing=None) -> QVBoxLayout:
    lay = QVBoxLayout(parent)
    lay.setContentsMargins(*margins)
    if spacing is not None:
        lay.setSpacing(spacing)
    return lay


def _set_combo(combo: QComboBox, text: str) -> None:
    """Select ``text``, adding it first when it is not a predefined choice."""
    if combo.findText(text) < 0:
        combo.addItem(text)
    combo.setCurrentText(text)


class TrafficTab(QWidget):
    """Traffic log (left), body editor + hook form (right), active hooks (bottom)."""

    def __init__(self, window, theme):
        super().__init__()
        self.window_ = window
        self.t = theme
        self.rows: dict[str, dict] = {}   # row id -> traffic entry
        self._row_counter = 0             # monotonic ids (id() can collide after GC)
        self._find_positions: list[int] = []
        self._find_index = 0
        self.store_save, self.store_delete, self.store_load_all = \
            _s2l_state._make_hook_store("MyHooks")

        v_split = QSplitter(Qt.Orientation.Vertical, self)
        v_split.setChildrenCollapsible(False)
        top_area, bot_area = QWidget(), QWidget()
        bot_area.setStyleSheet(f"background: {theme.panel};")
        top_lay = _vbox(top_area)
        self._bot_lay = _vbox(bot_area)
        self._bot_area = bot_area
        v_split.addWidget(top_area)
        v_split.addWidget(bot_area)
        v_split.setStretchFactor(0, 6)
        v_split.setStretchFactor(1, 1)
        v_split.setSizes([600, 120])
        _vbox(self).addWidget(v_split)

        h_split = QSplitter(Qt.Orientation.Horizontal, top_area)
        h_split.setChildrenCollapsible(False)
        left, right = QWidget(), QWidget()
        left.setStyleSheet(f"background: {theme.panel};")
        right.setStyleSheet(f"background: {theme.panel};")
        h_split.addWidget(left)
        h_split.addWidget(right)
        h_split.setStretchFactor(0, 55)
        h_split.setStretchFactor(1, 45)
        h_split.setSizes([560, 420])
        top_lay.addWidget(h_split)

        self._build_traffic_log(left)
        self._build_editor(right)
        self._build_active_hooks()
        self.render_hooks()
        QTimer.singleShot(100, lambda: (self.load_hooks_from_disk(), self.render_hooks()))

    # ── Layout ───────────────────────────────────────────────────────────────

    def _build_traffic_log(self, left: QWidget) -> None:
        t = self.t
        lay = _vbox(left, (4, 4, 4, 4), 2)
        lay.addWidget(t.label(left, "Traffic Log", font=t.mono_lg, color=t.accent))

        tree = self.tree = QTreeWidget(left)
        tree.setColumnCount(len(_COLUMNS))
        tree.setHeaderLabels(_COLUMN_LABELS)
        tree.setSelectionMode(QAbstractItemView.SelectionMode.SingleSelection)
        tree.setRootIsDecorated(False)
        tree.setAlternatingRowColors(False)
        tree.setFont(t.mono)
        hdr = tree.header()
        hdr.setMinimumSectionSize(40)
        for i, col in enumerate(_COLUMNS):
            if col == "path":
                hdr.setSectionResizeMode(i, QHeaderView.ResizeMode.Stretch)
            else:
                hdr.setSectionResizeMode(i, QHeaderView.ResizeMode.Interactive)
                if col in _COLUMN_WIDTHS:
                    tree.setColumnWidth(i, _COLUMN_WIDTHS[col])
        lay.addWidget(tree, 1)
        tree.itemSelectionChanged.connect(self.on_select)

        ctrl = QWidget(left)
        ctrl.setStyleSheet(f"background: {t.panel};")
        ctrl_lay = _hbox(ctrl, (8, 0, 8, 0), 6)
        lay.addWidget(ctrl)
        self.auto_scroll_cb = QCheckBox("Auto-scroll", ctrl)
        self.auto_scroll_cb.setChecked(True)
        self.paused_cb = QCheckBox("Pause", ctrl)
        ctrl_lay.addWidget(self.auto_scroll_cb)
        ctrl_lay.addWidget(self.paused_cb)
        ctrl_lay.addWidget(t.button(ctrl, "Clear", self.clear))
        ctrl_lay.addStretch(1)

        # Ctrl+F search bar, hidden until requested.
        self.search_frame = QWidget(left)
        self.search_frame.setStyleSheet(f"background: {t.panel};")
        sf_lay = _hbox(self.search_frame, (4, 0, 4, 0))
        sf_lay.addWidget(t.label(self.search_frame, "Find:", color=t.dim))
        self.search_edit = t.entry(self.search_frame)
        sf_lay.addWidget(self.search_edit, 1)
        self.search_frame.setVisible(False)
        lay.addWidget(self.search_frame)
        self.search_edit.textChanged.connect(self.apply_search)

        QShortcut(QKeySequence("Ctrl+F"), self.window_).activated.connect(self.show_search)
        esc = QShortcut(QKeySequence("Escape"), self.search_edit)
        esc.setContext(Qt.ShortcutContext.WidgetShortcut)
        esc.activated.connect(self.close_search)

    def _build_editor(self, right: QWidget) -> None:
        t = self.t
        lay = _vbox(right, (4, 4, 4, 4), 2)
        lay.addWidget(t.label(right, "Body Editor", font=t.mono_lg, color=t.accent))
        self.info_lbl = t.label(right, "← Select a request", color=t.accent)
        self.info_lbl.setMinimumWidth(0)
        self.info_lbl.setSizePolicy(QSizePolicy.Policy.Ignored, QSizePolicy.Policy.Preferred)
        lay.addWidget(self.info_lbl)

        body = self.body_box = t.text_box(right, wrap=True)
        # Ignored size policy: the pane size follows the splitter handle only.
        # QPlainTextEdit's sizeHint grows with the document, so a large body
        # would otherwise push the splitter until it swallows the traffic log.
        body.setSizePolicy(QSizePolicy(QSizePolicy.Policy.Ignored, QSizePolicy.Policy.Ignored))
        body.setMinimumHeight(60)
        lay.addWidget(body, 1)

        # Body Ctrl+F find bar.
        self.find_frame = QWidget(right)
        self.find_frame.setStyleSheet(f"background: {t.panel};")
        bf_lay = _hbox(self.find_frame)
        bf_lay.addWidget(t.label(self.find_frame, "Find:", color=t.dim))
        self.find_edit = t.entry(self.find_frame)
        bf_lay.addWidget(self.find_edit, 1)
        self.find_count_lbl = t.label(self.find_frame, "", color=t.dim)
        bf_lay.addWidget(self.find_count_lbl)
        self.find_frame.setVisible(False)
        lay.addWidget(self.find_frame)

        self.find_edit.textChanged.connect(self.find_apply)
        self.find_edit.returnPressed.connect(lambda: self.find_step(1))
        for key, slot, owner in (("Shift+Return", lambda: self.find_step(-1), self.find_edit),
                                 ("Escape", self.find_close, self.find_edit),
                                 ("Ctrl+F", self.find_show, body)):
            sc = QShortcut(QKeySequence(key), owner)
            sc.setContext(Qt.ShortcutContext.WidgetShortcut)
            sc.activated.connect(slot)

        # Hook form.
        form = QWidget(right)
        form.setStyleSheet(f"background: {t.panel};")
        form_lay = _vbox(form, spacing=2)
        lay.addWidget(form)
        row1, row2, row3 = QWidget(form), QWidget(form), QWidget(form)
        r1, r2, r3 = _hbox(row1), _hbox(row2), _hbox(row3)
        for row in (row1, row2, row3):
            form_lay.addWidget(row)

        r1.addWidget(t.label(row1, "Name:", color=t.accent))
        self.name_edit = t.entry(row1, width=14)
        r1.addWidget(self.name_edit)
        r1.addWidget(t.label(row1, "Method:", color=t.accent))
        self.method_combo = QComboBox(row1)
        self.method_combo.setEditable(False)
        self.method_combo.addItems(Logic.METHOD_OPTS)
        self.method_combo.setCurrentText("*")
        self.method_combo.setFont(t.mono)
        self.method_combo.setMaximumWidth(90)
        r1.addWidget(self.method_combo)
        r1.addWidget(t.label(row1, "Status:", color=t.accent))
        self.status_combo = QComboBox(row1)
        self.status_combo.setEditable(False)
        self.status_combo.addItems(Logic.STATUS_OPTS)
        self.status_combo.setCurrentText("*")
        self.status_combo.setFont(t.mono)
        self.status_combo.setMaximumWidth(80)
        r1.addWidget(self.status_combo)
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

        self.status_lbl = t.label(right, "", color=t.dim)
        lay.addWidget(self.status_lbl)

        toolbar = QWidget(right)
        toolbar.setStyleSheet(f"background: {t.panel};")
        tb = _hbox(toolbar)
        lay.addWidget(toolbar)
        for text, slot in (("Copy as cURL", self.copy_as_curl),
                           ("Copy Request Headers", self.copy_request_headers),
                           ("Export Hooks", self.export_hooks),
                           ("Import Hooks", self.import_hooks)):
            tb.addWidget(t.button(toolbar, text, slot, font=t.mono_sm))
        tb.addStretch(1)

        buttons = QWidget(right)
        buttons.setStyleSheet(f"background: {t.panel};")
        br = _hbox(buttons)
        lay.addWidget(buttons)
        br.addWidget(t.button(buttons, "Save Hook", self.save_hook, font=t.mono_b), 1)
        br.addWidget(t.button(buttons, "Test Pattern", self.test_pattern, font=t.mono_sm))

    def _build_active_hooks(self) -> None:
        t, bot = self.t, self._bot_area
        self._bot_lay.addWidget(t.label(bot, "Active Hooks", font=t.mono_lg, color=t.accent))
        scroll = QScrollArea(bot)
        scroll.setWidgetResizable(True)
        scroll.setHorizontalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAsNeeded)
        scroll.setVerticalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAsNeeded)
        self.hooks_inner = QWidget()
        self.hooks_inner.setStyleSheet(f"background: {t.panel};")
        self.hooks_grid = QGridLayout(self.hooks_inner)
        self.hooks_grid.setContentsMargins(8, 4, 8, 4)
        self.hooks_grid.setSpacing(4)
        scroll.setWidget(self.hooks_inner)
        self._bot_lay.addWidget(scroll, 1)

    # ── Traffic log ──────────────────────────────────────────────────────────

    def clear(self) -> None:
        self.tree.clear()
        self.rows.clear()

    def selected_entry(self) -> dict | None:
        items = self.tree.selectedItems()
        if not items:
            return None
        return self.rows.get(items[0].data(0, Qt.ItemDataRole.UserRole))

    def add_entry(self, entry: dict) -> QTreeWidgetItem:
        color = self.t.color(Logic.traffic_color_role(entry))
        item = QTreeWidgetItem([
            entry["ts"], entry["method"], entry.get("origin", "") or "",
            entry["path"], str(entry["status"]), entry.get("web_type", "") or "None",
            entry["ct"], Logic.fmt_row_size(entry["size"]),
        ])
        for col in range(item.columnCount()):
            item.setForeground(col, color)
        self._row_counter += 1
        row_id = str(self._row_counter)
        item.setData(0, Qt.ItemDataRole.UserRole, row_id)
        self.rows[row_id] = entry
        self.tree.addTopLevelItem(item)
        query = self.search_edit.text()
        if query and not Logic.traffic_row_matches(entry, query):
            item.setHidden(True)   # respect the active search for new rows too
        if self.tree.topLevelItemCount() > _MAX_ROWS:
            # Drop the entry too: it holds the full response body.
            removed = self.tree.takeTopLevelItem(0)
            self.rows.pop(removed.data(0, Qt.ItemDataRole.UserRole), None)
        return item

    def poll(self) -> None:
        """Drain the proxy's traffic queue into the table (runs on a QTimer)."""
        try:
            if self.paused_cb.isChecked():
                return
            last = None
            for _ in range(_POLL_BATCH):
                try:
                    entry = _s2l_state._gui_log_queue.get_nowait()
                except queue.Empty:
                    break
                item = self.add_entry(entry)
                if not item.isHidden():
                    last = item
            # One scroll per batch: scrolling per row cost ~20 ms per tick.
            if last is not None and self.auto_scroll_cb.isChecked():
                self.tree.scrollToItem(last)
        except Exception as exc:
            # Log the traceback: a silently failing slot leaves the log empty.
            _s2l_state.log(f"Traffic poll raised {type(exc).__name__}: {exc}", "ERROR")

    def start_polling(self) -> QTimer:
        timer = QTimer(self.window_)
        timer.setTimerType(Qt.TimerType.PreciseTimer)
        timer.timeout.connect(self.poll)
        timer.start(_POLL_INTERVAL_MS)
        return timer

    def apply_search(self, *_):
        query = self.search_edit.text()
        for i in range(self.tree.topLevelItemCount()):
            item = self.tree.topLevelItem(i)
            entry = self.rows.get(item.data(0, Qt.ItemDataRole.UserRole), {})
            item.setHidden(not Logic.traffic_row_matches(entry, query))

    def show_search(self, *_):
        self.search_frame.setVisible(True)
        self.search_edit.setFocus()

    def close_search(self):
        self.search_edit.clear()
        self.search_frame.setVisible(False)
        self.tree.setFocus()

    def on_select(self, *_):
        data = self.selected_entry()
        if not data:
            return
        origin = data.get("origin", "")
        web_type = data.get("web_type", "")
        info = (f"{f'[{origin}]  ' if origin else ''}{data['method']}  "
                f"{Logic.path_with_query(data)}  [{data['status']}]"
                f"{f'  {web_type}' if web_type else ''}  {data['ct']}")
        self.info_lbl.setText(info)
        self.info_lbl.setToolTip(info)
        text, _truncated = _s2l_state._editor_preview(data["body"], data.get("ct", ""),
                                                      full_size=data.get("size"))
        self.body_box.setPlainText(text)
        _set_combo(self.method_combo, data["method"])
        _set_combo(self.status_combo, Logic.status_text(data["status"]))
        self.pattern_edit.setText("^" + re.escape(data["path"]) + "$")
        self.origin_edit.setText(origin or "*")
        if not self.name_edit.text().strip():
            name = Logic.suggest_hook_name(data["path"])
            if name:
                self.name_edit.setText(name)

    # ── Body find bar ────────────────────────────────────────────────────────

    def _move_cursor(self, position: int) -> None:
        cur = QTextCursor(self.body_box.document())
        cur.setPosition(position)
        self.body_box.setTextCursor(cur)

    def find_apply(self, *_):
        self._find_positions = self.t.highlight_all(self.body_box, self.find_edit.text())
        n = len(self._find_positions)
        self.find_count_lbl.setText(f"{n} match{'es' if n != 1 else ''}")
        if self._find_positions:
            self._find_index = 0
            self._move_cursor(self._find_positions[0])

    def find_step(self, delta: int) -> None:
        if not self._find_positions:
            return
        self._find_index = (self._find_index + delta) % len(self._find_positions)
        self._move_cursor(self._find_positions[self._find_index])

    def find_close(self):
        self.body_box.setExtraSelections([])
        self.find_frame.setVisible(False)
        self.body_box.setFocus()

    def find_show(self, *_):
        self.find_frame.setVisible(True)
        self.find_edit.setFocus()
        selected = self.body_box.textCursor().selectedText()
        if selected:
            self.find_edit.setText(selected)
            self.find_apply()

    # ── Toolbar ──────────────────────────────────────────────────────────────

    def _status(self, text: str, color: str) -> None:
        self.t.set_status(self.status_lbl, text, color)

    def copy_as_curl(self):
        data = self.selected_entry()
        if not data:
            return
        QApplication.clipboard().setText(
            Logic.build_curl(data, _s2l_state.PORT, _s2l_state._SAFE_METHODS))
        self._status("cURL command copied to clipboard.", self.t.green)

    def copy_request_headers(self):
        if not self.tree.selectedItems():
            self._status("Select a request first.", self.t.red)
            return
        data = self.selected_entry()
        if not data:
            return
        headers = data.get("req_headers") or {}
        if not headers:
            self._status("No request headers captured for this entry.", self.t.red)
            return
        QApplication.clipboard().setText(Logic.format_request_headers(data))
        self._status(f"Request headers copied to clipboard ({len(headers)} headers).", self.t.green)

    def export_hooks(self):
        path, _ = QFileDialog.getSaveFileName(
            self.window_, "Export Hooks", f"{_s2l_state.SITE_NAME}_hooks.json",
            "JSON (*.json);;All (*)")
        if not path:
            return
        with _s2l_state._gui_hooks_lock:
            data = Logic.hooks_for_export(_s2l_state._gui_hooks)
        try:
            with open(path, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2)
        except OSError as exc:
            QMessageBox.critical(self.window_, "S2L", f"Export failed: {exc}")
            return
        self._status(f"Exported {len(data)} hook(s) to disk.", self.t.green)

    def import_hooks(self):
        path, _ = QFileDialog.getOpenFileName(
            self.window_, "Import Hooks", "", "JSON (*.json);;All (*)")
        if not path:
            return
        try:
            with open(path, "r", encoding="utf-8") as f:
                hooks = [Logic.hook_from_import(item) for item in json.load(f)]
        except Exception as exc:
            QMessageBox.critical(self.window_, "S2L", f"Import failed: {exc}")
            return
        imported = []
        with _s2l_state._gui_hooks_lock:
            names = {h["name"] for h in _s2l_state._gui_hooks}
            for hook in hooks:
                if hook["name"] not in names:
                    _s2l_state._gui_hooks.append(hook)
                    names.add(hook["name"])
                    imported.append(hook)
        for hook in imported:  # persist, so imports survive a restart
            self.store_save(hook)
        self.render_hooks()
        self._status(f"Imported {len(imported)} hook(s) from disk.", self.t.green)

    # ── Hooks ────────────────────────────────────────────────────────────────

    def load_hooks_from_disk(self) -> None:
        """Load hooks saved under Userspace/site_data/MyHooks/{host}/ at startup."""
        for hook in self.store_load_all(dict(Logic.HTTP_HOOK_DEFAULTS)):
            hook["status"] = int(hook.get("status", 200) or 0)
            hook.setdefault("origin_url", "*")
            with _s2l_state._gui_hooks_lock:
                if any(h["name"] == hook["name"] for h in _s2l_state._gui_hooks):
                    continue
                _s2l_state._gui_hooks.append(hook)
            _s2l_state.log(f"Loaded hook '{hook['name']}' from disk", "HOOK")

    def save_hook(self):
        win, t = self.window_, self.t
        name = self.name_edit.text().strip()
        if not name:
            QMessageBox.warning(win, "S2L", "Hook name is required.")
            return
        body_text = self.body_box.toPlainText()
        if not body_text.strip():
            QMessageBox.warning(win, "S2L", "Hook body is empty — nothing to inject.")
            return
        status = Logic.parse_status(self.status_combo.currentText())
        if status is None:
            QMessageBox.critical(win, "S2L", "Status must be a number or *.")
            return
        pattern = self.pattern_edit.text().strip() or r".*"
        error = Logic.validate_pattern(pattern)
        if error:
            QMessageBox.critical(win, "S2L", f"Invalid pattern: {error}")
            return
        # Validate everything before replacing: a rejected edit must not
        # drop the hook it was meant to update.
        with _s2l_state._gui_hooks_lock:
            exists = any(h["name"] == name for h in _s2l_state._gui_hooks)
        if exists and QMessageBox.question(
                win, "S2L", f"A hook named '{name}' already exists.\nReplace it?"
                ) != QMessageBox.StandardButton.Yes:
            return
        hook = {
            "name":       name,
            "method":     self.method_combo.currentText(),
            "status":     status,
            "pattern":    pattern,
            "origin_url": self.origin_edit.text().strip() or "*",
            "body_bytes": _strip_s2l_injector(body_text.encode("utf-8")),
            "enabled":    True,
        }
        with _s2l_state._gui_hooks_lock:
            _s2l_state._gui_hooks[:] = [h for h in _s2l_state._gui_hooks if h["name"] != name]
            _s2l_state._gui_hooks.append(hook)
        self.store_save(hook)
        self.render_hooks()
        self._status(f"Saved '{name}'  [{hook['method']}]  {pattern}", t.green)
        _s2l_state.log(f"GUI hook saved: '{name}' [{hook['method']}] {pattern}", "HOOK")

    def test_pattern(self):
        pattern = self.pattern_edit.text().strip()
        method = self.method_combo.currentText()
        path, ok = QInputDialog.getText(self.window_, "Test Pattern", "Enter a path to test:")
        if not ok or path is None:
            return
        error = Logic.validate_pattern(pattern)
        if error:
            QMessageBox.critical(self.window_, "S2L", f"Invalid pattern: {error}")
            return
        matched = Logic.pattern_matches(pattern, path)
        self._status(
            f"{'MATCH' if matched else 'NO MATCH'}: pattern={'yes' if matched else 'no'}  "
            f"method={'any' if method in ('', '*') else method}",
            self.t.green if matched else self.t.red)

    def edit_hook(self, hook: dict) -> None:
        self.name_edit.setText(hook["name"])
        _set_combo(self.method_combo, hook["method"] or "*")
        _set_combo(self.status_combo, Logic.status_text(hook["status"]))
        self.pattern_edit.setText(hook["pattern"])
        self.origin_edit.setText(hook.get("origin_url", "*") or "*")
        body = hook["body_bytes"]
        try:
            text = _strip_s2l_injector(body).decode("utf-8", errors="replace")
            if body.startswith((b"{", b"[")):
                try:
                    text = json.dumps(json.loads(text), indent=2, ensure_ascii=False)
                except ValueError:
                    pass
        except Exception:
            text = body.hex()
        self.body_box.setPlainText(text)
        self._status(f"Editing '{hook['name']}'", self.t.yellow)

    def toggle_hook(self, hook: dict, enabled: bool) -> None:
        with _s2l_state._gui_hooks_lock:
            hook["enabled"] = enabled
        self.store_save(hook)
        self.render_hooks()

    def delete_hook(self, name: str) -> None:
        with _s2l_state._gui_hooks_lock:
            _s2l_state._gui_hooks[:] = [h for h in _s2l_state._gui_hooks if h["name"] != name]
        self.store_delete(name)
        self.render_hooks()
        self._status(f"Deleted '{name}'.", self.t.yellow)

    def render_hooks(self) -> None:
        """Rebuild the Active Hooks grid from the shared hook list."""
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
        with _s2l_state._gui_hooks_lock:
            hooks = list(_s2l_state._gui_hooks)
        if not hooks:
            grid.addWidget(t.label(inner, "No hooks saved yet.", color=t.dim), 1, 0, 1, 8, left)
            return
        for row, h in enumerate(hooks, start=1):
            on = h["enabled"]
            pattern = h["pattern"]
            cells = (
                (h["name"], t.fg),
                (h["method"], t.yellow),
                (str(h["status"]), t.green),
                (Logic.ellipsize(h.get("origin_url", "*") or "*", 18), t.cyan),
                (pattern[:28] + ("…" if len(pattern) > 28 else ""), t.dim),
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
            edit_btn.setMaximumWidth(36)
            grid.addWidget(edit_btn, row, 6, center)

            del_btn = t.button(inner, "X", lambda _=False, name=h["name"]: self.delete_hook(name), font=t.mono_xs)
            del_btn.setStyleSheet(f"background: {t.red_bg}; color: {t.red}; border: 1px solid #5a2a30;")
            del_btn.setMaximumWidth(36)
            grid.addWidget(del_btn, row, 7, center)
