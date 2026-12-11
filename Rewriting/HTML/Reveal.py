"""Site2Local: HTML visibility, service-worker and URL rewriting."""
from __future__ import annotations

from bs4 import BeautifulSoup
import re

from ... import Runtime as _s2l_state

try:  # lxml is faster and more lenient; html.parser ships with Python.
    import lxml  # noqa: F401
    _REVEAL_PARSER = "lxml"
except ImportError:
    _REVEAL_PARSER = "html.parser"


def _reveal_hidden(html_bytes: bytes) -> bytes:
    try:
        # surrogateescape: non-UTF-8 bytes survive the round trip instead of
        # being deleted; a parser that rejects them lands in the except below,
        # which serves the page unchanged.
        soup = BeautifulSoup(html_bytes.decode("utf-8", "surrogateescape"), _REVEAL_PARSER)
        style_tag = soup.new_tag("style")
        style_tag.string = _s2l_state._REVEAL_STYLE
        head = soup.find("head")
        (head or soup).insert(0, style_tag)
        for sel in _s2l_state._HIDDEN_SELECTORS:
            for el in soup.select(sel):
                style = el.attrs.get("style", "")
                style = re.sub(r"display\s*:\s*none\s*;?",      "display:block;",      style, flags=re.I)
                style = re.sub(r"visibility\s*:\s*hidden\s*;?", "visibility:visible;", style, flags=re.I)
                style = re.sub(r"opacity\s*:\s*0\s*;?",         "opacity:1;",          style, flags=re.I)
                if style.strip():
                    el.attrs["style"] = style
                for attr in ("hidden", "disabled", "readonly"):
                    el.attrs.pop(attr, None)
        return str(soup).encode("utf-8", "surrogateescape")
    except Exception as e:
        _s2l_state.log(f"reveal_hidden() failed: {e}", "WARN")
        return html_bytes
