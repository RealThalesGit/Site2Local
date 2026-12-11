"""Site2Local: hook inspector main window and Qt application setup."""
from __future__ import annotations

import sys
import traceback

from PyQt6.QtCore import qFormatLogMessage, qInstallMessageHandler
from PyQt6.QtWidgets import QApplication, QMainWindow, QTabWidget, QVBoxLayout, QWidget

from ... import Runtime as _s2l_state
from .Theme import Theme
from .Traffic import TrafficTab
from .WebSocket import WebSocketTab


def _qt_message_handler(message_type, context, message):
    """Drop Qt's harmless thread-storage warning emitted during shutdown."""
    if (_s2l_state._qt_shutdown_requested.is_set()
            and message.startswith("QThreadStorage: entry ")
            and " destroyed before end of thread " in message):
        return
    previous = _s2l_state._s2l_qt_previous_message_handler
    if previous is not None:
        previous(message_type, context, message)
    else:
        sys.stderr.write(qFormatLogMessage(message_type, context, message) + "\n")
        sys.stderr.flush()


def _log_slot_exception(exc_type, exc_value, exc_tb):
    """Route exceptions raised in Qt slots to the proxy log.

    Otherwise a failing timer slot prints to stderr (which may never flush
    on Windows) and the GUI just stays silently empty.
    """
    try:
        trace = "".join(traceback.format_exception(exc_type, exc_value, exc_tb))
        _s2l_state.log(f"GUI slot raised {exc_type.__name__}: {exc_value}\n{trace}", "ERROR")
    except Exception:
        sys.__excepthook__(exc_type, exc_value, exc_tb)


class HookInspector(QMainWindow):
    """Main window: the HTTP and WebSocket tabs."""

    def __init__(self, app: QApplication):
        super().__init__()
        self.setWindowTitle("S2L — Hook Inspector")
        self._fit_to_screen(app)
        self.setMinimumSize(900, 560)
        self.theme = theme = Theme(app)

        central = QWidget(self)
        self.setCentralWidget(central)
        root = QVBoxLayout(central)
        root.setContentsMargins(4, 4, 4, 4)
        root.setSpacing(4)
        tabs = QTabWidget(central)
        tabs.setFont(theme.mono)
        root.addWidget(tabs)

        self.traffic = TrafficTab(self, theme)
        tabs.addTab(self.traffic, "  Traffic / Hooks")
        self.websocket = WebSocketTab(self, theme)
        tabs.addTab(self.websocket, "  WebSocket Hooks")

    def _fit_to_screen(self, app: QApplication) -> None:
        """Fill ~90% of the primary screen, centered."""
        screen = app.primaryScreen()
        if screen is None:
            return
        geo = screen.availableGeometry()
        w = max(1000, int(geo.width() * 0.90))
        h = max(640, int(geo.height() * 0.88))
        x = geo.x() + (geo.width() - w) // 2
        y = max(geo.y(), geo.y() + (geo.height() - h) // 2 - 20)
        self.setGeometry(x, y, w, h)

    def start_polling(self) -> None:
        self._timers = (self.websocket.start_polling(), self.traffic.start_polling())


_app: QApplication | None = None   # must outlive create_window(): Qt deletes
                                   # every widget when the application object dies


def create_window() -> HookInspector:
    """Set up QApplication (Fusion style, logging hooks) and build the window."""
    global _app
    app = _app = QApplication.instance() or QApplication(sys.argv)
    app.setStyle("Fusion")  # platform palette, no custom QSS
    _s2l_state._s2l_qt_message_handler = _qt_message_handler
    _s2l_state._s2l_qt_previous_message_handler = qInstallMessageHandler(_qt_message_handler)
    sys.excepthook = _log_slot_exception
    return HookInspector(app)


def run() -> None:
    """Show the inspector and run the Qt event loop (blocks; main thread only)."""
    window = create_window()
    window.start_polling()
    _s2l_state.log("PyQt6 GUI ready — Traffic Log poller started "
                   f"(HOOK_GUI={_s2l_state.HOOK_GUI}, interval=120ms)", "INFO")
    window.show()
    _app.exec()
