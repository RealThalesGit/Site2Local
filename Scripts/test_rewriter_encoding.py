"""Rewriters must keep non-UTF-8 bytes (ISO-8859-1 / Windows-1252 pages).

They decoded with "ignore", so every accented character of a legacy page,
stylesheet or JSON body was deleted ("Promoção" → "Promoo").

Run from the project root:
    python -B Scripts/test_rewriter_encoding.py
"""
import os
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _testenv  # noqa: E402

_testenv.import_copy("s2l-encoding-")
from Site2Local import Runtime as S  # noqa: E402
from Site2Local.Rewriting.HTML import Reveal  # noqa: E402

PAGE = ('<html><head><meta charset="iso-8859-1"></head><body>'
        '<p>Promoção de verão — São Paulo</p>'
        '<img src="https://cdn.example.net/a.png"></body></html>')


class EncodingTests(unittest.TestCase):
    def setUp(self):
        guard = patch.object(S, "PROXY_CDN", True)
        guard.start()
        self.addCleanup(guard.stop)

    def test_html_keeps_bytes_and_still_rewrites(self):
        for enc in ("utf-8", "iso-8859-1", "windows-1252"):
            with self.subTest(encoding=enc):
                raw = PAGE.encode(enc, "replace")
                out = S._rewrite_ext_urls(raw, html_doc=True)
                self.assertIn("Promoção de verão".encode(enc), out)
                self.assertIn(b"__s2l_ext__/cdn.example.net/a.png", out)

    def test_css_json_and_doc_relative_keep_bytes(self):
        css = 'a::before{content:"Seção"} b{background:url(https://cdn.example.net/b.png)}'
        self.assertIn("Seção".encode("latin-1"), S._rewrite_ext_urls(css.encode("latin-1")))
        out = S._rewrite_json_urls('{"t":"Ação","u":"https://cdn.example.net/c.png"}'.encode("latin-1"))
        self.assertIn("Ação".encode("latin-1"), out)
        self.assertIn(b"__s2l_ext__", out)
        out = S.rewrite_doc_relative('<a href="/x">ção</a>'.encode("latin-1"), "cdn.example.net")
        self.assertIn("ção".encode("latin-1"), out)

    def test_utf8_output_is_unchanged_by_the_fix(self):
        raw = PAGE.encode("utf-8")
        self.assertEqual(S._rewrite_ext_urls(raw, html_doc=True).decode("utf-8").count("ção"), 1)

    def test_reveal_keeps_bytes(self):
        html = '<html><head></head><body><div style="display:none">Atenção</div></body></html>'
        for enc in ("utf-8", "iso-8859-1"):
            with self.subTest(encoding=enc):
                out = Reveal._reveal_hidden(html.encode(enc))
                self.assertIn("Atenção".encode(enc), out)


if __name__ == "__main__":
    unittest.main(verbosity=2)
