#!/usr/bin/env python3
"""ai-cloudscraper sessions against a real local HTTPS server.

The library's defaults re-mount a certificate-verifying adapter on every
request, count concurrent requests as recursion and add artificial delays.
"""
import datetime
import http.server
import pathlib
import ssl
import sys
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import _testenv  # noqa: E402

_testenv.import_copy("s2l-scraper-")

# cryptography comes with ai-cloudscraper (through pyOpenSSL).
from cryptography import x509  # noqa: E402
from cryptography.hazmat.primitives import hashes, serialization  # noqa: E402
from cryptography.hazmat.primitives.asymmetric import ec  # noqa: E402
from cryptography.x509.oid import NameOID  # noqa: E402

from Site2Local import Runtime as S  # noqa: E402


def _self_signed(folder: pathlib.Path) -> pathlib.Path:
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "wrong.invalid")])
    now = datetime.datetime.now(datetime.timezone.utc)
    cert = (x509.CertificateBuilder().subject_name(name).issuer_name(name)
            .public_key(key.public_key()).serial_number(1)
            .not_valid_before(now - datetime.timedelta(days=1))
            .not_valid_after(now + datetime.timedelta(days=1))
            .sign(key, hashes.SHA256()))
    pem = folder / "server.pem"
    pem.write_bytes(
        key.private_bytes(serialization.Encoding.PEM,
                          serialization.PrivateFormat.PKCS8,
                          serialization.NoEncryption())
        + cert.public_bytes(serialization.Encoding.PEM))
    return pem


class _Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    seen: list = []

    def do_GET(self):
        _Handler.seen.append(dict(self.headers))
        time.sleep(0.05)
        self.send_response(200)
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"ok")

    def log_message(self, *args):
        pass


class _Server(http.server.ThreadingHTTPServer):
    request_queue_size = 128


class ScraperSessionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with tempfile.TemporaryDirectory() as tmp:
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ctx.load_cert_chain(_self_signed(pathlib.Path(tmp)))
        cls.server = _Server(("127.0.0.1", 0), _Handler)
        cls.server.socket = ctx.wrap_socket(cls.server.socket, server_side=True,
                                            do_handshake_on_connect=False)
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()
        cls.url = f"https://localhost:{cls.server.server_port}/"
        cls.cffi_ok, S._CURL_CFFI_OK = S._CURL_CFFI_OK, False

    @classmethod
    def tearDownClass(cls):
        S._CURL_CFFI_OK = cls.cffi_ok
        cls.server.shutdown()
        cls.server.server_close()

    def get(self, session):
        return session.get(self.url, verify=False, timeout=10).status_code

    def test_self_signed_https_works(self):
        for factory in (S._make_session, S._make_cloudscraper_session):
            with self.subTest(factory=factory.__name__):
                session = factory("desktop")
                self.assertIsInstance(session, S.cloudscraper.CloudScraper)
                adapter = session.get_adapter(self.url)
                self.assertEqual([self.get(session) for _ in range(2)], [200, 200])
                self.assertIs(session.get_adapter(self.url), adapter)

    def test_many_requests_share_one_session(self):
        session = S._make_session("desktop")
        with ThreadPoolExecutor(40) as pool:
            codes = list(pool.map(lambda _: self.get(session), range(80)))
        self.assertEqual(codes, [200] * 80)

    def test_no_artificial_delay_or_invented_headers(self):
        session = S._make_session("desktop")
        _Handler.seen.clear()
        start = time.monotonic()
        for _ in range(8):
            self.get(session)
        # The server itself takes 0.4 s; the library defaults took over 8 s.
        self.assertLess(time.monotonic() - start, 4)
        extra = {k for h in _Handler.seen for k in h if k.lower().startswith("x-")}
        self.assertEqual(extra, set())


if __name__ == "__main__":
    unittest.main(warnings="ignore")  # urllib3 warns on every verify=False call
