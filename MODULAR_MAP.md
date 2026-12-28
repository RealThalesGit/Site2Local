# Site2Local — Modular Map (9.0)

Living documentation of the modular tree. **The modular tree is the only
code.** The pre-9.0 monolith `s2l.py` and the `Archive/` releases were
removed after a parity audit (see "Stabilization pass" below); they remain
in the git history.

## Layout

```
Site2Local/
├── Boot.py              launcher; works whatever the folder is called
├── __main__.py          python -m Site2Local entrypoint
├── Application.py       Flask app assembly (routes + before/after hooks)
├── Runtime.py           shared process state, compat re-exports, main()
├── Config.py            user settings (VERSION, SITE, flags)
│
├── Core/                framework-agnostic building blocks
│   ├── Cache/           URL → disk-path mapping
│   │   ├── Paths.py       local_path() + .q sidecar collision guard
│   │   ├── Naming.py      _safe_seg, _beautify_query_name (every param
│   │   │                  joins NAME_VALUE), _cap_query_fname (post-join
│   │   │                  FS cap), _encode_query_for_filename (the
│   │   │                  reversible collision-fallback encoding)
│   │   └── Sweep.py       startup garbage sweep (9.0): deletes cache
│   │                       files no URL can resolve to (pre-9.1 / 9.1a /
│   │                       09/10 layouts, orphan .q sidecars), liveness
│   │                       proven via local_path()
│   ├── MIME/
│   │   ├── Guess.py       guess_mime + UNIFIED content resolver (Fix 6R, 9.1)
│   │   ├── ContentType.py _ensure_wasm_content_type, _ct_base
│   │   └── Assets.py      is_static_asset
│   ├── Compression.py   gzip/deflate/br/zstd (incl. streaming bomb guard)
│   ├── Logging/         log(), lolcat rainbow
│   ├── Stats/           _Stats counters + CDN health tracking
│   └── URL/             normalize/rewrite/detect-platform helpers
│
├── HTTP/                request/response plumbing (no Flask routes)
│   ├── Headers/
│   │   ├── Isolation.py  COOP/COEP logic (Fix 7, 9.1):
│   │   │                  · documents AND iframes establish isolation
│   │   │                  · workers + worklets get COEP
│   │   │                  · COEP credentialless (Chromium, Firefox ≥119)
│   │   │                  · body-signal fallback (_needs_isolation)
│   │   ├── CORS.py        credentialed CORS + CORP + PNA
│   │   ├── Response.py    filter_resp() + _finalize_security_headers()
│   │   ├── Security.py    nosniff + Referrer-Policy
│   │   ├── CI.py          case-insensitive header container shims
│   │   ├── Cookies.py     Set-Cookie extraction/flattening (the
│   │   │                  SameSite/Secure rewrite itself lives in
│   │   │                  Headers/Response.py _rewrite_cookie)
│   │   └── Forwarding.py  request-header filtering for upstream
│   ├── Sessions/        curl_cffi → cloudscraper → requests session tiers
│   └── Streaming/       _stream_resp (decompress+cache) + SSE proxy
│
├── Proxy/               the main reverse proxy
│   ├── Routes.py        proxy() — the /<path> view (live pipeline)
│   ├── Assets.py        /__s2l_ext__/<host>/<path> CDN fallback route
│   ├── Upstream/        _do_upstream, _make_flask_resp, redirect policy
│   ├── Cache/           Serve (_serve_cached/_cached_response),
│   │                    Validators (ETag w/ CT crc32 — 9.1 auto-heal,
│   │                    304s), Range (206 from disk)
│   └── TunnelRoutes.py  ws/tcp/udp tunnel views (socket-layer handles them)
│
├── CDN/
│   ├── Server.py        per-host Werkzeug mini-servers (MULTIPORT)
│   └── Registry/        host→port registry, real-origin rewrite
│
├── Crawler/
│   ├── Crawl/           queues, workers, link extraction, SAVE WORKER
│   │                    (writes bodies + .q sidecars — 9.1)
│   └── Scanner/         SCAN_PATHS wordlist scanner
│
├── Rewriting/           HTML/CSS/JSON URL rewriting + S2L JS injector
├── WebSockets/          frame codec, WS proxy, tunnels
├── Network/             pooled WSGI server + raw TCP/UDP pumps
├── Hooks/
│   ├── Hooks/           hook context, registry, GUI hook application, disk store
│   └── GUI/             PyQt6 inspector (HOOK_GUI): App (window + event loop),
│                        Traffic (HTTP tab), WebSocket (WS tab), Theme,
│                        Logic (Qt-free helpers, unit-tested)
├── Capture/             request/response/WS JSON capture workers
├── Viewers/             /__s2l_viewer__ + CDN host table page
├── CLI/                 startup banner
└── Scripts/             test batteries (_testenv.py = shared harness)
```

## Response pipeline (who sets what)

| Stage | Function | Sets |
|---|---|---|
| upstream headers in | `filter_fwd` | strips hop-by-hop / client hints |
| upstream headers out | `filter_resp` | CORS+CORP, COOP/COEP, nosniff, cookie rewrite |
| final Flask response | `_make_flask_resp` / `_finalize_security_headers` | same trio again (safety net) |
| cache hit (main) | `_cached_response` → `_serve_cached` | CT via **unified resolver**, Cache-Control, ETag(+CT crc32) |
| cache hit (CDN/ext) | `_cdn_serve` / `ext_asset` | + 206 via `_serve_range_from_disk` (9.1) |
| 304 | `_conditional_304` | ETag folds CT crc32 → MIME auto-heal |

## Content-Type resolution (Fix 6R, one resolver everywhere)

`_resolve_mime_with_sniff(lp, data=None, live_ct="")` — authority order:

1. magic bytes at 0 (`\0asm`, PNG, JPEG, GIF, RIFF/WEBP, woff2, ftyp/mp4…)
2. SVG prologue
3. HTML doctype (not RSC wire payload)
4. extension via `guess_mime` — **trusted** unless the extension belongs to
   the lying family (`.js/.css/.json`) or maps to an obscure type outside
   `_TRUSTED_CT_BASES` (the `.gl` → `video/gl` globe.gl case)
5. content: JSON (prefix-completing parser) → JS (token consensus ≥4) →
   CSS (@-rules / property shapes)
6. keep extension answer → live_ct → `application/octet-stream`

One 2048-byte window everywhere (200 / 304-probe / 206 agree).

## __query__ cache names (9.2 corrected beautify)

```
/runtime/Aya.App.js?v=26b38…  → __query__/runtime/Aya.App_v_26b38….js
/css2?family=Montserrat:wght@400&display=swap
                               → __query__/css2_family_Montserrat_wght@400_N_display_swap
/v1/asset?id=7                 → __query__/v1/asset_id_7
```

The user's sketch: every parameter joins its NAME with its value —
1 param → `[ARQUIVO]_[NOMEQUERY]_[VALOR]`, 2+ params →
`[ARQUIVO]_[K1]_[V1]_N_[K2]_[V2]` (`N` stands for "&").

Every query cache write records the owning raw query in `<file>.q`. When a
different query would beautify to the same name, `local_path()` detects the
conflict via the sidecar and the losing URL falls back to the collision-free
reversible encoding. Joined names that would still overflow the filesystem
limit get a head+sha1 cap (`_cap_query_fname`).

**9.0 (the "new generation" cut):** the migration bridges are GONE — old-
layout caches (pre-9.1 `_= encodings, 9.1a value-only names, 09/10 host-tree
files) are no longer renamed on request; such a URL is a plain MISS (online
re-fetches into the current name, offline 404s). The startup sweep
(`Sweep.py`, unconditional) deletes those unreachable files
— a file goes only when NO candidate URL maps back to it via `local_path()`,
so the sweep can never delete anything servable.

## Fix history (this release)

- **Fix 6R** — content-based MIME resolver restored + unified (was lost in a
  sandbox recycle; cured the Google-Fonts-as-octet-stream marketplace break
  and the globe.gl `video/gl` black-globe break).
- **Fix 7** — cross-origin isolation hardened: iframes + fencedframes join
  documents, worklets join workers, XHTML joins HTML, COEP `credentialless`
  on Chromium AND Firefox ≥ 119, live-HTML from CDN mini-servers and the
  ext route now pass through the isolation gate, streamed worker scripts
  get COEP.
- **Fix 8** — beautify design correction: the query NAME always joins the
  value (`Aya.App_v_26b38….js`, `asset_id_7`); post-join filename caps keep
  overlong no-extension/collision-fallback names writable.
- **Fix 9** — race-condition hardening (2026-11-08 audit): atomic cache
  writes (temp + `os.replace`, `.s2l-tmp` temps skipped by sweep/purge);
  the save worker resolves `local_path()` at FLUSH time and dedups by
  (url, device) key, so same-batch colliding queries split into pretty +
  fallback instead of clobbering each other; malformed queue items can
  no longer kill the save/capture workers; discovery workers start only
  after the crawl sentinels (main() no longer starts them early);
  procedural/OFFLINE boots mark `_crawl_done` so `url_queue` can't grow
  without a consumer; `snapshot/prune_cdn_health` snapshot the port
  registry under `_cdn_port_lock` (no more viewer 500s); the SSE consumer
  sets `upstream_done` on abandonment (no more leaked sse-reader
  threads); visited eviction follows insertion order (deque) instead of
  hash order; WSGI pool gains an overflow path so long-lived WS/SSE
  connections can't starve all HTTP serving; the tunnel 101-send failure
  closes the upstream socket (fd leak); streamed saves count 'saved'
  once (worker side only). Plus 324 dead import bindings stripped from
  61 files.
- **Fix 10** — hop-by-hop correctness (RFC 7230): header names listed in a
  `Connection` field are now stripped dynamically on BOTH legs (request
  and response) — the peer itself declares what is hop-by-hop, so custom
  names work with zero list maintenance; `upgrade` stays exempt (the
  WebSocket handler owns it); the static list's ancestral "trailers"
  typo (inherited verbatim from the frozen monolith) is fixed to the
  RFC 7230 §4.4 name `Trailer`.
- **Fix 11** — CDN port-sentinel leak (the "localhost:-1" report): the
  browser injector serialized the RAW host→port registry, so a page
  served during a mini-server's registration race window carried
  `HP[host] = -1`; the JS rewriter's truthiness checks then emitted
  `http://localhost:-1/…` (and the WS twin). The injector now ships
  only live ports (`> 0`, same filter as `.__s2l_hp`), the rw()/WS
  guards are explicit `> 0`, and the live HP poll REPLACES a changed
  port instead of skipping existing entries — a server that re-registered
  on a new port now heals without a page reload.
- **Fix 12** — human byte-size literals: `parse_size()` in Config accepts
  `"512"`, `"512BYTE"`, `"256KB"`, `"8MB"`, `"1.5GB"` (case-insensitive,
  1024-based, plain ints still pass through, garbage raises a loud
  ValueError at boot). All 7 size flags (`SCAN_LIMIT`, `WS_MAX_MSG_BYTES`,
  `MAX_BODY_BYTES`, `MAX_DECOMPRESSED_BYTES`, `STREAM_CACHE_MAX_BYTES`,
  `_EDITOR_MAX_BYTES`, `_STREAM_MIN_BYTES`) are now human strings,
  normalized to ints once at import — zero behavior change (battery
  asserts bit-for-bit parity with the old `256*1024`-era values).
- **Fix 13** — streamed-response TypeError (live 500 on `/api/cdn/dl/…zip`):
  `HTTP/Streaming/Response.py` has passed `is_worker_script=` to
  `filter_resp()` since the Worker hardening landed, but the signature
  never accepted the keyword — EVERY streamed response (large downloads,
  media, 206 ranges) died with `TypeError: filter_resp() got an
  unexpected keyword argument 'is_worker_script'`. No battery exercised
  `_stream_resp`, so it survived until real usage. `filter_resp()` now
  takes `is_worker_script: bool | None = None` — `None` auto-detects via
  Sec-Fetch-Dest (all other callers keep byte-identical behavior), an
  explicit bool overrides. The battery also audits the WHOLE tree for
  the same bug class (caller keywords vs. callee signatures): 124 files,
  zero remaining mismatches.
- **Fix 14** (tiers partly superseded: ai-cloudscraper and wafw00f are now
  required, see the last entries) — optional-dependency audit (the "_brotli/_zstd/_ai_cloudscraper
  are missing" report): the three are NOT missing — they are optional-dep
  tiers with graceful fallback, and every requirements.txt claim matches
  PyPI reality (cloudscraper frozen at 1.2.71/2023-04-25; ai-cloudscraper
  3.8.4 active, installs module `cloudscraper`, so the first import in the
  tier chain is a future-proofing no-op and the second is what binds;
  curl-cffi 0.17.0 alive with cp314 + abi3 Windows wheels). The audit found
  REAL garbage instead: (1) the brotli "tolerant streaming fallback" called
  `Decompressor.finish()`, a method the official brotli package NEVER
  exposed (verified 1.1.0 and 1.2.0) — dead code since the monolith that
  silently returned raw compressed bytes; finish() is now only called when
  the binding actually has it (brotlipy-style APIs). (2) The zstd
  size-less-frame fallback ITERATED stream_reader(), which modern
  zstandard (0.25.0) rejects with io.UnsupportedOperation — size-less
  frames came back as raw compressed bytes; now a bounded read() loop
  with the same bomb cap/log as gzip, plus a frame-header pre-check
  (zstandard's one-shot decompress() ignores max_output_size when the
  frame declares its size — verified empirically). (3) requirements.txt
  never listed zstandard although the code supports Content-Encoding:
  zstd. (4) The WAFW00F not-installed notice logged at ERROR while every
  other optional dep logs WARN — now WARN, with a clearer message.
- **Fix 15** — lint-polish pass (the "any more garbage?" sweep): pyflakes
  over the live tree reported 260 warnings — 251 are the three documented
  re-export surfaces (Runtime.py's compat hub, 261 imports all
  re-referenced via `_s2l_state`; `Proxy/Routes.py`'s noqa'd TunnelRoutes
  compat line; `__init__.py`'s public `app`/`main`), 9 were real dead
  imports that had survived `strip_dead_imports.py` because their names
  appear inside docstrings ("time a WSGI request reaches…", "socket,
  CLOSE frame…"): `time` ×3, `json`, `field`, `socket`,
  `requests.adapters` ×3 — and dropping the last exposed `import
  requests` as dead in the same three Proxy files (pyflakes had been
  folding the duplicate binding into one warning). 12 bindings removed
  across 8 files, zero behavior change (py_compile + full 8-battery
  rerun, 90/90). The wider sweep found nothing else: no junk files
  (`.bak`/`__pycache__`/`*.orig`/…), no TODO/FIXME markers in the live
  tree, all 41 dead-code-scan candidates verified alive (including the
  three newest: `_SIZE_RE`/`_SIZE_UNITS` from Fix 12 and `_pool_slots`),
  and the frozen monolith's own legacy code stays untouched by design.
- **Fix 16** — universal-default pass (the "remove everything site-specific"
  request): the whole-tree audit found exactly ONE functional site-specific
  line — `Config.py`'s `SITE = "jeskojets.com"`. Now `SITE = "example.com"`
  (RFC 2606 §3 reserved domain; identical to the frozen s2l.py monolith's
  own default, so both flavors ship the same neutral target). Everything
  else that mentions real domains is universal machinery, not site config:
  WAF/bot-gate markers (`ddos-guard.net`, `challenges.cloudflare.com`,
  hcaptcha/reCAPTCHA paths), DONT_REWRITE suffix-match examples in
  comments, and aya.nodium.lol citations kept as fix-provenance docs.
  The dev batteries no longer string-replace the old default — each
  injects its test host with a regex over the SITE assignment itself, so
  a future default change can never silently turn the patch into a no-op.
- **Fix 17** — root-relative URLs in externally-served documents (found by
  the 2026-11-09 live Chromium+Firefox field check on the aya mirror): the
  Discord.com widget iframe (fetched via /__s2l_ext__/discord.com/widget)
  ships `<link href="/assets/…css">` / `<script src="/assets/…js">` and
  its 626KB CSS ships `url(/assets/…woff2)` — all ROOT-relative. In the
  mirror those resolve against the proxy origin and land on the MAIN site
  route: aya answers its JSON 404 (`{"detail":"Not Found"}`, nosniff),
  the browser logs a MIME mismatch and drops the resource → unstyled,
  script-less widget. New `rewrite_doc_relative(body, doc_host, html_doc)`
  (Rewriting/HTML/URLs.py) re-points root-relative resource URLs at the
  DOCUMENT's own host via _proxy_target (dedicated MULTIPORT port when
  registered, the catch-all __s2l_ext__ prefix otherwise); applied at all
  six serve points — ext_asset fresh-HTML/fresh-CSS/cache-HIT and the
  MULTIPORT mini-server's fresh-HTML/fresh-CSS/cache-HIT. The pass is
  surgical: protocol-relative //host values stay with the absolute passes,
  already-proxied values are skipped (_proxy_target's idempotency guard +
  `(?!/)`), DONT_REWRITE hosts are exempt wholesale, and the disk cache
  keeps storing RAW upstream bodies (rewriting is a view — never
  persisted), so fresh and cached serves agree byte-for-byte.
- **Fix 18** — plain-http absolute URLs routed through the proxy (found by
  the same field check, round 2): with Fix 17 the Discord widget's JS
  finally ran inside the mirror — and immediately XHRed
  `http://discord.com/api/guilds/…/widget.json` (plain http, absolute,
  hardcoded in the bundle). The main injector's rw() only routed https:
  third-party URLs, so the http: request leaked DIRECT to the real host;
  on the real site that call is same-origin (the widget iframe IS
  discord.com), but in the mirror the iframe origin is the proxy → the
  browser killed it on CORS (the Discord API sends no ACAO — it never
  needed one). The branch now takes http: exactly like https: through the
  EXT catch-all (which always fetches the upstream over https anyway).
  One-line change in the shared __s2l_core, so fetch/XHR/WebSocket/Worker
  patches and the Worker prelude all inherit it. Verified by running the
  REAL core under Node.js (10-case rw() matrix + idempotence).
- **9.0 cleanup (the "new generation" cut)** — migration machinery removed
  (`Legacy.py`, `Migration.py`, `_migration_checked` state, frozen 9.1a
  formula, 09/10 lossy sanitizer); unreachable legacy caches swept at
  startup; query strings in every access-log line; version line held at
  9.0 per user decision.
- **9.x extras** — ETag folds a crc32 of the CT base (MIME auto-heal);
  Range requests on CDN/ext cache-hits return real 206s; beautified
  `__query__` names with `.q` sidecar collision guard; purges never leave
  orphan sidecars.
- **Stabilization pass (2026-12-10)** — parity audit: 383 of the monolith's
  389 top-level names live in the package; the other 6 groups were removed
  on purpose (migration bridges, `URL_REGEX`/`_clean_url_match` replaced by
  the unified extractor, `saved_paths` replaced by `saved_keys`,
  `is_subresource` dropped when every upstream response started being
  logged). All Flask routes, before/after hooks and Config flags match.
  Fixes: `SITE = "http://host:port"` no longer probes `https://http://…`
  (an explicit scheme is honored, also in OFFLINE); the crawler follows
  links of a loopback target instead of discarding them as "the proxy
  itself"; upstream `Server`/`Date` are dropped so responses no longer
  carry duplicate fields; the plain-requests fallback warning prints once
  instead of per session; the banner no longer claims cloudscraper when it
  is absent; `[Unavailable]` no longer tags every access-log line without
  wafw00f. Tests: 10 batteries pointed at a stale `download/Site2Local`
  sandbox path and failed before running — all now use `Scripts/_testenv.py`
  (temp copy, offline import); 3 stale expectations updated (auto-mode
  COEP, the cache-HIT rewrite consolidated in `Proxy/Cache/Serve.py`, a
  UTF-8 BOM in `test_upstream_retry.py`).
- **Hook GUI split (2026-12-10)** — the 1.8k-line `Hooks/GUI.py` (one
  function with ~50 nested closures) became the `Hooks/GUI/` package; the
  widget inventory (labels, buttons, combos, tabs, shortcuts) is unchanged.
  Fixes found on the way: trimmed traffic rows kept their full response
  bodies in memory; editing a hook with status `*` (0) turned it into 200,
  and other codes outside the combo list were lost; a rejected "Replace?"
  save removed the old hook first; imported hooks were never written to
  disk; the WS replace prompt ran while holding the WS hooks lock, stalling
  every WS pump during the dialog; an export write error escaped as an
  unhandled exception.
- **Path traversal fix (2026-12-10)** — `local_path()` kept "." / ".."
  segments, so `GET /..%2f..%2f..%2fsecret.txt` (Werkzeug decodes `%2f`;
  browsers do not normalize it) served files outside the mirror once
  `site_src/<site>/<host>/` existed, and the save worker could write
  upstream bodies outside it. With the reflected credentialed CORS, any
  visited website could read local files through the proxy. `_safe_seg`
  now renames dot-only components, host folders go through `_safe_seg`,
  `local_path()` refuses any path outside `SRC_FOLDER`, and captures use
  the same sanitizing. Default `HOST` is now `127.0.0.1` (was `0.0.0.0`).
  Battery: `test_cache_path_safety.py`.
- **Serve/crawl fixes (2026-12-10)** — found by crawling a fake origin and
  then serving it OFFLINE:
  - `local_path()` decodes `%XX` in the path: the crawler saved
    `/a%20b.html` as `a_20b.html` while the proxy route (Werkzeug-decoded
    path) looked for `a_b.html`, so non-ASCII/space paths were 404 offline
    and stored twice online.
  - Extensionless CSS/JSON/JS stored as `<path>/index.html` is served with
    its sniffed type (`_resolve_mime_uncached` + `_serve_cached`) instead of
    being purged as "Stale RSC" on every online hit and served as HTML
    offline. Content starting with `<` and RSC payloads keep the old rule.
  - The crawler also saves a followed redirect's final URL (`/old` →
    `/new` cached only `/old` before).
  - `rewrite_abs_urls()` also rewrites protocol-relative `//MAIN_HOST`.
  Known, not fixed: a URL that is both a file and a directory
  (`/lib/x.js` and `/lib/x.js/map`) keeps only one of them; `/dir` and
  `/dir/` share one file, so relative links on a page served at `/dir`
  (no slash) resolve one level up; extensionless query files without a
  sniffable type are served as `application/octet-stream`.
  Battery: `test_serve_crawl_fixes.py`.
- **Injector leaks + Origin/Referer sweep (2026-12-11)** — found with
  headless Firefox 153 against a fake origin, comparing proxy and origin
  logs:
  - `fetch(new URL(...))`, XHR `open()` with a URL object, `EventSource`,
    `navigator.sendBeacon` and `new Audio(url)` went straight to the real
    host. All are now rewritten (EventSource also inside workers).
  - Location's `href`/`assign`/`replace` (and `protocol`/`origin`) are own,
    non-configurable properties in Firefox and Chrome, so the prototype
    patches never ran and `location.href = "https://real/..."` left the
    proxy. A Navigation API `navigate` handler now cancels such navigations
    and re-navigates to the rewritten URL, but only for the mirrored host
    (and `www.`) and registered CDN hosts: other sites (OAuth, payment,
    external links opened from JS) still go direct. Form posts, downloads,
    history traversals and hash changes are left alone.
  - `rewrite_origin()`'s final sweep replaced only the proxy host with the
    whole origin (`http://https://site/x`) and also re-touched the freshly
    rewritten Referer, mangling it when the target runs on loopback. It now
    rewrites whole proxy URLs (loopback names or the request's Host, with
    the main port → the target, a MULTIPORT CDN port → that CDN; ws/wss
    keep a WebSocket scheme) and skips Origin/Referer.
  Known, not fixed: dynamic `import("https://real/...")` cannot be
  intercepted from page JavaScript.
  Battery: `test_injector_leaks.py` (JavaScript part needs Node.js).
- **Crawl sentinel race (2026-12-11)** — `crawl_parallel()` queued one
  `None` sentinel per initial worker and started the discovery pool without
  waiting, so a discovery worker could take a sentinel and exit (pool one
  short for the whole run) while a crawl worker lived on. This was the
  "flaky" RF6 (`discovery=7/8 crawl-alive=1`). The initial workers are now
  joined first. Battery: `test_serve_crawl_fixes.py` (forces the race).
- **Rewriter encoding (2026-12-11)** — `_rewrite_ext_urls`,
  `rewrite_doc_relative`, `_rewrite_json_urls` and `_reveal_hidden`
  decoded bodies with `"ignore"`, deleting every non-UTF-8 byte: accented
  text of ISO-8859-1 / Windows-1252 pages, stylesheets and JSON vanished
  ("Promoção" → "Promoo"). They now round-trip with `surrogateescape`.
  With `lxml` installed, `_reveal_hidden` may reject such a page and serve
  it unrevealed (unchanged) instead. Battery: `test_rewriter_encoding.py`.
- **ai-cloudscraper and wafw00f are required (2026-12-28)** — both moved to
  the core requirements. `Runtime` refuses to start, with an
  `ImportError` naming the pip packages, when either is missing (supersedes
  the optional tiers of Fix 14). `_CLOUDSCRAPER_OK`, the "Unavailable"
  platform and the not-installed notices are gone. Plain requests stays as
  the fallback when a scraper session cannot be created. Known limit: the
  original `cloudscraper` package satisfies the same import and is not
  detected. Battery: `test_optdeps.py` (OD5, OD6).
- **HTTPS through ai-cloudscraper (2026-12-28)** — without `curl_cffi`,
  HTTPS requests failed with `Cannot set verify_mode to CERT_NONE when
  check_hostname is enabled`: the library's TLS rotation re-mounted its own
  certificate-verifying adapter over ours on each request. Two more of its
  defaults did not fit a proxy: a "recursion" guard that counts concurrent
  requests (`RecursionError` above 10 on the shared session) and artificial
  waits of over 1 s per request plus made-up `X-Canvas-Fingerprint` headers.
  All are off now (`_SCRAPER_OPTIONS` in `HTTP/Sessions/Factory.py`); its
  Cloudflare v1 challenge solver stays on, and `_make_session()` reuses
  `_make_cloudscraper_session()`. Battery: `test_scraper_session.py`.

## Test batteries

Batteries live in `Scripts/`. Each runs standalone from the project root
(`python -B Scripts/test_<name>.py`) against a temporary copy of the
package, so the user's Config.py and mirror are never modified. The copy
keeps the user's settings, and some batteries assume `SITE = "example.com"`:

- `test_aya_e2e.py` — the 9.0 contract battery (42 checks): isolation
  matrix, NO-migration semantics + startup sweep (deletes pre-9.1/9.1a/
  09/10, keeps live pretty/fallback/sidecar files, idempotent), sidecar
  collision (percent-decode pairs), lying/obscure extensions, truncated
  JSON, ETag auto-heal, 206/200 CT parity, COEP-by-UA, beautify unit
  matrix, filename caps. Uses the real aya.nodium.lol files + Google
  Fonts css2.
- `test_log_query.py` — access-log query-string battery (HIT/304/206/
  EXT/no-ext lines, `_fmt_path_qs` unit matrix).
- `test_hopbyhop.py` — Fix 10 battery (6 checks): RFC 7230 §6.1 dynamic
  `Connection` tokens on both legs, the `upgrade`/WS exemption, the
  `Trailer` (§4.4) name fix, list-valued Connection fields (curl_cffi
  shape), keyword-only no-op guard.
- `test_cdn_port.py` — Fix 11 battery (5 checks): injector HP excludes
  -1/0 sentinels, `>0` JS guards, live-poll replace-on-change,
  `.__s2l_hp` filtering, `_proxy_target` ext fallback.
- `test_size_flags.py` — Fix 12 battery (5 checks): `parse_size` unit
  matrix, bit-for-bit parity with the pre-Fix-12 values, int consumer
  surface, pure string literals in Config, re-export.
- `test_stream_worker.py` — Fix 13 battery (6 checks): kwarg + auto-detect
  semantics, full `_stream_resp` happy path (the user's zip-download
  scenario), streamed worker script gets COEP, explicit override, Fix 10
  rules preserved inside the streaming path (dynamic Connection tokens,
  gzip + Content-Length drop), and a whole-tree keyword/signature audit
  (package `_s2l_state.*` calls + local by-name calls) so this bug class
  can never ship silently again.
- `test_optdeps.py` — Fix 14 battery (7 checks): brotli one-shot
  regression, revived fallback (brotlipy-shape and official-shape shims
  with the one-shot forced to fail), zstd sized + size-less frames +
  bomb guard on both, Accept-Encoding negotiation tracks _BROTLI_OK,
  startup refusal when ai-cloudscraper or wafw00f is missing, both listed
  as active requirements, zstd streamed end-to-end through _stream_resp.
- `test_ext_doc_rewrite.py` — Fix 17 battery (10 checks): unit matrix for
  rewrite_doc_relative (attrs/srcset/CSS, untouched families, idempotence,
  DONT_REWRITE), the exact Discord-widget cache-HIT scenario (HTML + CSS
  re-pointed to the doc's own host), cache-is-truth (disk stays RAW),
  fresh-path parity through a fake upstream (save still enqueues RAW),
  JSON absolute-rewrite regression, and a source contract over the five
  call sites (fresh paths in Assets/Server, shared HIT path in Serve).
- `test_http_xhr.py` — Fix 18 battery (5 checks): source contract on the
  widened condition, the real __s2l_core extracted from the built injector
  and executed under Node.js (10-case rw() matrix: http/https third-party,
  MAIN_HOST, localhost, relative, protocol-relative, DONT_REWRITE,
  dedicated port, ws:// — plus idempotence on every case), XHR/fetch patch
  contract, and an EXT HTML cache-HIT serving the widened injector.
- `test_race_fixes.py` — Fix 9 battery (9 checks): same-batch sidecar
  collision, atomic-write torn reads, CDN-registry churn, SSE reader
  leak, visited eviction order, crawl sentinel lifecycle, malformed-item
  worker resilience, save accounting, source contracts.
- `test_hook_gui.py` — hook inspector battery (21 tests): Qt-free Logic
  (sizes, hex dumps, encodings, cURL, status wildcard, import/export, WS
  filters) plus offscreen widget tests (poll → table → form, row trimming
  frees entries, wildcard status survives edit, rejected replacement keeps
  the old hook, WS freeze semantics, hex↔text sync, replace prompt runs
  without the WS hooks lock, disk round-trip). Widget tests skip without
  PyQt6.
- `test_site_url.py` — stabilization battery (5 checks): bare-host vs
  explicit-scheme SITE probing (online and OFFLINE), loopback-target link
  discovery, upstream Server/Date dropped.
- `test_scraper_session.py` — ai-cloudscraper sessions against a local
  HTTPS server with an untrusted certificate: requests succeed, 40 at once
  on one session, no artificial delay, no invented headers.
- `test_injector_origin.py`, `test_injector_leaks.py` — injected JavaScript
  under Node.js (skipped without it).
- `test_launcher.py` (renamed checkout), `test_userspace.py` (run output
  under `Userspace/`), `test_link_extraction.py`, `test_save_integrity.py`.
- `test_flags.py`, `test_cached_*.py`, `test_cdn_cached_hooks.py`,
  `test_hook_editor.py`, `test_isolation_headers.py`,
  `test_stream_cache.py`, `test_upstream_retry.py`, … — unittest suites for
  Config flags, cache serving, MIME, headers and hooks.
- Field check (`field_check_all.py`, `test_browser_iso.py`, need
  Playwright and a running proxy) — headless Chromium + Firefox against the live mirror:
  `crossOriginIsolated: true`, zero console errors, hero renders.
