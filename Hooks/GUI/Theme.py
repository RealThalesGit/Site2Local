"""Site2Local: hook inspector theme (Fusion palette colors, fonts) and widget builders."""
from __future__ import annotations

from PyQt6.QtGui import QColor, QFont, QPalette, QTextCharFormat, QTextCursor
from PyQt6.QtWidgets import (
    QApplication, QLabel, QLineEdit, QPlainTextEdit, QPushButton, QTextEdit,
)


def _mono(size: int, bold: bool = False) -> QFont:
    font = QFont("Consolas", size)  # falls back to a generic monospace font
    font.setBold(bold)
    return font


class Theme:
    """Colors derived from the platform palette, so light and dark themes both work.

    No custom palette or stylesheet is installed: Fusion draws every widget,
    and these values keep the few explicit setStyleSheet calls consistent
    with it. Semantic colors without a palette equivalent are fixed.
    """

    def __init__(self, app: QApplication):
        pal = app.palette()
        role = QPalette.ColorRole
        self.panel     = pal.color(role.Base).name()
        self.panel_alt = pal.color(role.AlternateBase).name()
        self.accent    = pal.color(role.WindowText).name()
        self.fg        = pal.color(role.WindowText).name()
        self.dim       = pal.color(role.PlaceholderText).name() or pal.color(role.Mid).name()
        self.blue      = pal.color(role.Highlight).name()
        self.green     = pal.color(role.Link).name() or "#2a9c4a"
        self.yellow    = "#c67e1a"
        self.red       = "#c64042"
        self.cyan      = pal.color(role.Highlight).name()
        self.purple    = pal.color(role.LinkVisited).name()
        # Muted tints for destructive / affirmative buttons.
        self.red_bg    = "#a52a2a"
        self.green_bg  = "#2a5c3a"
        self.find_hi   = "#ccae5a"

        self.mono      = _mono(10)
        self.mono_b    = _mono(10, bold=True)
        self.mono_lg   = _mono(11, bold=True)
        self.mono_sm   = _mono(9)
        self.mono_sm_b = _mono(9, bold=True)
        self.mono_xs   = _mono(8)

    def color(self, role: str) -> QColor:
        """QColor for a Logic.traffic_color_role() name."""
        return QColor(getattr(self, role))

    # ── Widget builders ──────────────────────────────────────────────────────

    def button(self, parent, text, command, font=None) -> QPushButton:
        b = QPushButton(text, parent)
        b.clicked.connect(command)
        b.setFont(font or self.mono_sm)
        return b

    def label(self, parent, text="", font=None, color=None) -> QLabel:
        lbl = QLabel(text, parent)
        lbl.setFont(font or self.mono_sm)
        if color:
            lbl.setStyleSheet(f"color: {color}; background: transparent;")
        return lbl

    def entry(self, parent, width=0) -> QLineEdit:
        e = QLineEdit(parent)
        e.setFont(self.mono)
        if width:
            e.setMaximumWidth(width * 8)  # rough char -> px
        return e

    def text_box(self, parent, wrap=False, font=None, readonly=False) -> QPlainTextEdit:
        t = QPlainTextEdit(parent)
        t.setFont(font or self.mono)
        t.setReadOnly(readonly)
        if not wrap:
            t.setLineWrapMode(QPlainTextEdit.LineWrapMode.NoWrap)
        return t

    def set_status(self, label: QLabel, text: str, color: str) -> None:
        """Show a status message in one of the theme colors."""
        label.setText(text)
        label.setStyleSheet(f"color: {color}; background: transparent;")

    def highlight_all(self, edit: QPlainTextEdit, query: str) -> list[int]:
        """Highlight every case-insensitive match; return their start positions."""
        edit.setExtraSelections([])
        if not query:
            return []
        doc = edit.document()
        positions = []
        cur = QTextCursor(doc)
        cur.movePosition(QTextCursor.MoveOperation.Start)
        while True:
            cur = doc.find(query, cur)
            if cur.isNull():
                break
            positions.append(cur.selectionStart())
        if positions:
            fmt = QTextCharFormat()
            fmt.setBackground(QColor(self.find_hi))
            fmt.setForeground(QColor("#000000"))
            selections = []
            for p in positions:
                sel = QTextEdit.ExtraSelection()
                sel.cursor = QTextCursor(doc)
                sel.cursor.setPosition(p)
                sel.cursor.setPosition(p + len(query), QTextCursor.MoveMode.KeepAnchor)
                sel.format = fmt
                selections.append(sel)
            edit.setExtraSelections(selections)
        return positions
