"""Site2Local: hook inspector logic that does not depend on Qt.

Everything here is a pure function over plain data (traffic entries, hook
dicts, editor text), so it can be unit-tested without PyQt6 or a display.
"""
from __future__ import annotations

import codecs
import re
from urllib.parse import urlparse

METHOD_OPTS = ["*", "GET", "POST", "PUT", "PATCH", "DELETE", "HEAD"]
STATUS_OPTS = ["*", "200", "201", "204", "301", "302", "304",
               "400", "401", "403", "404", "405", "419", "422",
               "500", "502", "503"]
ENCODING_OPTS = ["Auto", "UTF-8", "UTF-8-SIG", "UTF-16", "UTF-16-LE",
                 "UTF-16-BE", "UTF-32", "UTF-32-LE", "UTF-32-BE",
                 "Windows-1252", "ISO-8859-1", "Shift-JIS", "GB18030",
                 "EUC-KR", "Big5"]

# WebSocket payload match modes: combo label <-> stored value.
WS_MATCH_LABELS = {
    "exact": "Exact payload",
    "any": "Any payload",
    "regex": "Regex payload",
    "contains": "Contains payload",
}
WS_MATCH_MODES = {label: mode for mode, label in WS_MATCH_LABELS.items()}
WS_TRIGGER_DESC = {
    "exact": "exact payload",
    "any": "any payload",
    "regex": "payload regex",
    "contains": "payload contains",
}
WS_OPCODES = {"text": 1, "bin": 2}
WS_OPCODE_NAMES = {1: "text", 2: "bin"}

HTTP_HOOK_DEFAULTS = {"name": "?", "method": "*", "status": 200,
                      "pattern": ".*", "origin_url": "*", "enabled": True}
WS_HOOK_DEFAULTS = {"name": "?", "direction": "*", "opcode": 0,
                    "pattern": ".*", "origin_url": "*", "enabled": True,
                    "match_mode": "any", "match_payload": b"", "frozen": False}


# ── Formatting ───────────────────────────────────────────────────────────────

def fmt_row_size(size: int) -> str:
    """Compact size for the traffic tables ("—" for empty bodies)."""
    if size >= 1024 * 1024:
        return f"{size / 1024 / 1024:.1f}MB"
    if size >= 1024:
        return f"{size // 1024}KB"
    if size > 0:
        return f"{size}B"
    return "—"


def ellipsize(text: str, limit: int) -> str:
    return text if len(text) <= limit else text[:limit - 1] + "…"


def path_with_query(entry: dict) -> str:
    return entry["path"] + (f"?{entry['query']}" if entry.get("query") else "")


def ws_direction_label(direction: str, upper_unknown: bool = False) -> str:
    labels = {"in": "[->] IN", "out": "[<-] OUT"}
    return labels.get(direction, direction.upper() if upper_unknown else direction)


def ws_path_pattern(ws_url: str) -> str:
    """Default hook pattern for a WebSocket URL: its escaped path."""
    try:
        return re.escape(urlparse(ws_url).path or "/")
    except ValueError:
        return r".*"


# ── HTTP traffic ─────────────────────────────────────────────────────────────

def traffic_color_role(entry: dict) -> str:
    """Name of the theme color for one traffic-log row."""
    method, status = entry["method"], entry["status"]
    if entry.get("hooked"):
        return "purple"
    if status >= 400:
        return "red"
    if any(x in entry.get("ct", "") for x in ("json", "xml", "event-stream")):
        return "blue"
    if method == "GET":
        return "green"
    if method in ("POST", "PUT", "PATCH"):
        return "yellow"
    if method == "DELETE":
        return "red"
    return "fg"


def traffic_row_matches(entry: dict, query: str) -> bool:
    """Ctrl+F filter for the traffic log (path, status, type, method)."""
    q = query.lower()
    return (not q or q in str(entry.get("path", "")).lower()
            or q in str(entry.get("status", ""))
            or q in str(entry.get("ct", "")).lower()
            or q in str(entry.get("method", "")).lower())


def suggest_hook_name(path: str) -> str:
    """Readable default hook name from the last meaningful path segment."""
    segs = [s for s in path.split("/") if s]
    for seg in reversed(segs):
        clean = seg.split("=")[-1]
        if len(clean) > 32 and re.search(r"^[A-Za-z0-9._-]+$", clean):
            continue  # hashes / ids make poor names
        if clean:
            return clean[:28]
        break
    if segs:
        return "_".join(s[:12] for s in segs[-2:])[:28]
    return ""


def build_curl(entry: dict, port: int, safe_methods) -> str:
    """Shell command that replays a captured request against the proxy."""
    url = f"http://localhost:{port}{path_with_query(entry)}"
    method = entry["method"]
    parts = [f"curl -X {method}"]
    for k, v in (entry.get("req_headers") or {}).items():
        if k.lower() in ("host", "content-length", "transfer-encoding"):
            continue
        safe_v = str(v).replace("'", "'\\''")
        parts.append(f"  -H '{k}: {safe_v}'")
    if entry.get("body") and method not in safe_methods:
        body_str = entry["body"].decode("utf-8", errors="replace").replace("'", "'\\''")
        parts.append(f"  -d '{body_str}'")
    parts.append(f"  '{url}'")
    return " \\\n".join(parts)


def format_request_headers(entry: dict) -> str:
    lines = [f"{entry['method']} {path_with_query(entry)}", ""]
    lines.extend(f"{k}: {v}" for k, v in (entry.get("req_headers") or {}).items())
    return "\n".join(lines)


def parse_status(text: str) -> int | None:
    """Status combo text -> stored value (0 = any status); None if invalid."""
    value = text.strip()
    if value in ("*", "any", ""):
        return 0
    return int(value) if value.isdigit() else None


def status_text(status) -> str:
    """Stored status -> combo text. 0 is the "any status" wildcard."""
    return "*" if status in (0, "0", "*", "any", "", None) else str(status)


def validate_pattern(pattern: str, flags: int = 0) -> str | None:
    """Return an error message, or None when the regex compiles."""
    try:
        re.compile(pattern, flags)
    except re.error as exc:
        return str(exc)
    return None


def pattern_matches(pattern: str, path: str) -> bool:
    return bool(re.search(pattern, path, re.IGNORECASE))


def hooks_for_export(hooks: list[dict]) -> list[dict]:
    """JSON-ready copies of HTTP hooks (body as text)."""
    return [{k: v for k, v in h.items() if k != "body_bytes"}
            | {"body": h["body_bytes"].decode("utf-8", errors="replace")}
            for h in hooks]


def hook_from_import(item: dict) -> dict:
    """Normalize one exported/imported JSON object into an HTTP hook."""
    return {
        "name":       item.get("name", "imported"),
        "method":     item.get("method", "*"),
        "status":     int(item.get("status", 200) or 0),
        "pattern":    item.get("pattern", ".*"),
        "origin_url": item.get("origin_url", item.get("origin", "*")),
        "body_bytes": item.get("body", "").encode("utf-8"),
        "enabled":    item.get("enabled", True),
    }


# ── WebSocket traffic ────────────────────────────────────────────────────────

def ws_row_matches(entry: dict, payload_text: str, query: str,
                   search_payload: bool, direction_filter: str,
                   opcode_filter: str) -> bool:
    """Filter-bar predicate for one WebSocket message row."""
    searchable = f"{entry.get('origin', '')} {entry.get('path', '')}".casefold()
    if search_payload:
        searchable += " " + payload_text
    direction, opcode = entry.get("direction"), entry.get("opcode")
    return (
        (not query or query in searchable)
        and (direction_filter == "All directions"
             or (direction_filter == "Incoming" and direction == "in")
             or (direction_filter == "Outgoing" and direction == "out"))
        and (opcode_filter == "All opcodes"
             or (opcode_filter == "Text" and opcode == 1)
             or (opcode_filter == "Binary" and opcode == 2))
    )


def bytes_to_hexdump(data: bytes) -> str:
    """Format editable bytes, 16 per line, without offsets or length fields."""
    return "\n".join(" ".join(f"{b:02x}" for b in data[off:off + 16])
                     for off in range(0, len(data), 16))


def hexdump_to_bytes(text: str) -> bytes | None:
    """Parse raw hex bytes or legacy offset-prefixed dumps; None if invalid."""
    out = bytearray()
    for line in text.splitlines():
        stripped = re.sub(r"^[0-9a-fA-F]{8}\s{2,}", "", line).strip()
        for tok in stripped.split():
            if not re.fullmatch(r"[0-9a-fA-F]+", tok) or len(tok) % 2:
                return None
            out.extend(bytes.fromhex(tok))
    return bytes(out)


def auto_encoding(data: bytes) -> str:
    """Detect common Unicode encodings; arbitrary legacy encodings are ambiguous."""
    for marker, encoding in (
        (codecs.BOM_UTF32_LE, "utf-32"),
        (codecs.BOM_UTF32_BE, "utf-32"),
        (codecs.BOM_UTF8, "utf-8-sig"),
        (codecs.BOM_UTF16_LE, "utf-16"),
        (codecs.BOM_UTF16_BE, "utf-16"),
    ):
        if data.startswith(marker):
            return encoding
    sample = data[:256]
    if len(sample) >= 4:
        even_nuls = sum(sample[i] == 0 for i in range(0, len(sample), 2))
        odd_nuls = sum(sample[i] == 0 for i in range(1, len(sample), 2))
        pairs = len(sample) // 2
        if even_nuls > pairs * 0.3 and odd_nuls == 0:
            return "utf-16-be"
        if odd_nuls > pairs * 0.3 and even_nuls == 0:
            return "utf-16-le"
    try:
        data.decode("utf-8", errors="strict")
        return "utf-8"
    except UnicodeDecodeError:
        return "cp1252"


def resolve_encoding(requested: str, data: bytes) -> tuple[str, str]:
    """Combo text -> (label, codec name). Raises ValueError for unknown codecs."""
    requested = requested.strip()
    if not requested or requested.casefold() == "auto":
        return requested or "Auto", auto_encoding(data)
    try:
        return requested, codecs.lookup(requested).name
    except LookupError as exc:
        raise ValueError(
            f"Unknown encoding '{requested}'. Choose or type a Python codec name."
        ) from exc


def printable_preview(data: bytes) -> str:
    """UTF-8 text with control characters shown as middle dots."""
    decoded = data.decode("utf-8", errors="replace")
    return "".join(c if (c.isprintable() or c in "\n\r\t") else "·" for c in decoded)
