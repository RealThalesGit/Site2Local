"""Site2Local: outgoing request header filtering and rewriting."""
from __future__ import annotations

from flask import request as flask_request
from urllib.parse import urlparse
import re

from ... import Runtime as _s2l_state


def filter_fwd(headers: dict) -> dict:
    skip = _s2l_state._HOP_BY_HOP | _s2l_state._STRIP_FWD_EXTRA
    # RFC 7230 §6.1: the client's own Connection field names extra
    # hop-by-hop headers for this message — honor them dynamically
    # instead of hoping every name is in the static list.
    skip |= _s2l_state._connection_tokens(
        _s2l_state._ci_get_header(headers, "Connection", ""))
    return {k: v for k, v in headers.items() if k.lower() not in skip}


def inject_csrf_headers(fwd: dict) -> None:
    """Forward CSRF tokens from browser → upstream so POST/PUT requests don't 403."""
    for key in flask_request.headers.keys():
        kl = key.lower()
        if kl in ("x-csrf-token", "x-csrftoken", "x-xsrf-token",
                  "x-requested-with", "x-request-id"):
            fwd[key] = flask_request.headers[key]


def rewrite_origin(fwd: dict, origin_base: str) -> None:
    """Rewrite Origin/Referer from proxy localhost address → real target origin.

    Without this, CORS preflight checks see Origin: http://localhost:8080 and
    reject it.  Referer is rewritten similarly so hotlink-protection passes.

    Additionally strips any header value that still contains localhost /
    127.0.0.1 / 0.0.0.0 / the proxy port — some sites read these to detect
    proxy/MITM usage and trigger CAPTCHAs ("verify you are human"). We make
    a final sweep AFTER the standard rewrite to catch anything that slipped
    through (e.g. a Referer built from window.location that the injector missed).
    """
    # Proxy addresses only: loopback names plus the Host the browser used
    # (a LAN IP from a phone), always WITH the proxy port. A bare
    # "://127.0.0.1" marker also matched a target that itself runs on
    # loopback (a local dev server) and mangled its correct Referer.
    hosts = ["localhost", "127.0.0.1", "0.0.0.0", "[::1]"]
    try:
        req_host = flask_request.host.rsplit(":", 1)[0]
        if req_host and req_host not in hosts:
            hosts.append(req_host)
    except RuntimeError:          # outside a request context
        pass
    host_alt = "|".join(re.escape(h) for h in hosts)
    # Every port the proxy serves: the main port → the real target, each
    # MULTIPORT CDN port → that CDN's real https origin.
    ports = {str(_s2l_state.PORT): (origin_base, _s2l_state.MAIN_HOST)}
    with _s2l_state._cdn_port_lock:
        cdn_ports = dict(_s2l_state._cdn_host_port)
    for cdn_host, cdn_port in cdn_ports.items():
        if cdn_port and cdn_port > 0:
            ports.setdefault(str(cdn_port), ("https://" + cdn_host, cdn_host))
    port_alt = "|".join(re.escape(p) for p in ports)
    # The port is optional only for port 80; (?![0-9:]) stops a shorter port
    # (or no port) from matching the front of a longer one (":8087").
    url_re = re.compile(r"(?:(?P<scheme>https?|wss?):)?//(?:" + host_alt + r")"
                        r"(?::(?P<port>" + port_alt + r"))?(?![0-9:])", re.I)
    bare_re = re.compile(r"(?<![\w.\-/])(?:" + host_alt + r"):(?P<port>" + port_alt + r")(?![0-9:])", re.I)

    def _url_sub(m: re.Match) -> str:
        found = m.group("port") or "80"
        if found not in ports:
            return m.group(0)
        base, real_host = ports[found]
        if (m.group("scheme") or "").lower() in ("ws", "wss"):
            return ("wss://" if base.startswith("https:") else "ws://") + real_host
        return base

    def _bare_sub(m: re.Match) -> str:
        return ports[m.group("port")][1]
    for key in list(fwd.keys()):
        kl = key.lower()
        if kl == "origin":
            fwd[key] = origin_base
            continue
        if kl == "referer":
            try:
                p = urlparse(fwd[key])
                fwd[key] = origin_base + p.path + (f"?{p.query}" if p.query else "")
            except Exception:
                fwd[key] = origin_base + "/"
            continue
        if kl in ("x-forwarded-for", "x-forwarded-host", "x-forwarded-proto",
                  "x-real-ip", "via", "forwarded"):
            # Strip proxy-revealing headers entirely — their presence is
            # itself a fingerprint that some bot-detection systems key on.
            del fwd[key]
            continue
        # Final sweep — a proxy URL left in any other header (e.g. a custom
        # header built from window.location): scheme+host → the real origin,
        # bare host:port → the real host. The old sweep swapped only the host
        # for the whole origin ("http://https://site/...").
        val = fwd.get(key)
        if isinstance(val, str) and val:
            new_val = bare_re.sub(_bare_sub, url_re.sub(_url_sub, val))
            if new_val != val:
                fwd[key] = new_val
