"""Site2Local: PyQt6 hook inspector (HOOK_GUI=True).

Layout:
  Logic.py      pure helpers (formatting, filters, hex/encoding, hook import)
  Theme.py      palette-derived colors, fonts and widget builders
  Traffic.py    tab 1: HTTP traffic log, body editor, HTTP hooks
  WebSocket.py  tab 2: WebSocket message log, When/Then editor, WS hooks
  App.py        main window, QApplication setup, event loop

PyQt6 is optional, so only this module is imported at startup; the Qt
modules load when the GUI is launched.
"""
from __future__ import annotations

from ... import Runtime as _s2l_state


def _launch_hook_gui() -> None:
    """Run the hook inspector. Must be called from the main thread; blocks.

    When HOOK_GUI=True, Flask runs on a daemon thread and this owns main.
    """
    try:
        from .App import run
    except ImportError as exc:
        if getattr(exc, "name", "") and not exc.name.startswith("PyQt6"):
            raise
        _s2l_state.log("PyQt6 not available — HOOK_GUI ignored "
                       "(pip install PyQt6)", "WARN")
        return
    run()


__all__ = ["_launch_hook_gui"]
