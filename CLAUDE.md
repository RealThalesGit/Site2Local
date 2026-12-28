# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

Site2Local (S2L) is a Flask reverse proxy that mirrors a website to disk and serves it locally, online or fully offline. It also handles CDN hosts, WebSockets, SSE, captures, and a PyQt6 hook editor.

## Commands

```bash
pip install -r requirements.txt          # core (all required, incl. ai-cloudscraper and wafw00f); commented entries are optional
python Boot.py                           # run; settings live in Config.py (SITE, PORT, CRAWL, OFFLINE, ...)
python -B Scripts/run_all.py             # every offline test battery (skips test_browser_iso.py: Playwright + live proxy)
python -B Scripts/test_cache_path_safety.py   # a single battery: each test_*.py is a standalone script
QT_QPA_PLATFORM=offscreen python -B Scripts/test_hook_gui.py   # GUI widget tests (skipped without PyQt6)
python -m pyflakes Core Proxy Crawler Hooks Scripts   # lint (pip install pyflakes); the TunnelRoutes re-export warnings in Proxy/Routes.py are intentional
```

There is no CLI: configuration means editing `Config.py`. `Boot.py` chdirs to the project folder, so every relative path resolves there. Size flags accept literals such as `"8MB"` (`Config.parse_size`).

Environment causes of test failures that are not regressions:
- `test_optdeps.py` imports `zstandard`, which is commented out in `requirements.txt`; install it first (`brotli` comes with `ai-cloudscraper`).
- `test_stream_worker.py` check `W6` audits every `.py` under the project root, so a populated `venv/` there makes it report mismatches in `site-packages`. Judge it by paths outside `venv/`, or keep the virtualenv outside the checkout.
- Without `node` on `PATH`, `test_http_xhr.py` fails and the JavaScript parts of the injector batteries are skipped, so check for skips before trusting a green run.
- The test copy keeps the user's `Config.py` apart from `OFFLINE`/`CRAWL`. With a `SITE` other than `"example.com"`, `test_serve_crawl_fixes.py`, `test_log_query.py` and `test_injector_leaks.py` fail; run them against the committed `Config.py` before calling it a regression.

## Architecture

**Package identity.** The checkout folder can have any name, but the code is always the package `Site2Local`. `Boot.py` loads it with `importlib` `spec_from_file_location`; `python -m Site2Local` needs the folder to have that name. All intra-package imports are relative.

**`Runtime.py` is a service locator.**
- It imports nearly every function and constant from the subpackages and re-exports them.
- Modules never import each other's helpers directly: they do `from .. import Runtime as _s2l_state` and call `_s2l_state.fn(...)` at call time.
- New helpers must be added to the `Runtime.py` import list, and to the subpackage `__init__` re-exports where those exist (e.g. `Hooks/Hooks/__init__.py`). Otherwise `_s2l_state.fn` raises `AttributeError`.
- Tests can patch `Runtime.<name>` and every caller sees the patch.

**Import has side effects.** Importing `Runtime` reads `Config.py`, then:
- probes the upstream (`build_base_url`), unless `OFFLINE`;
- computes `SITE_URL`, `MAIN_HOST`, `SITE_NAME`, `SRC_FOLDER` and `DATA_FOLDER`;
- creates the Flask app. `Application.create_app()` registers the routes and the before/after hooks.

Workers start only in `Runtime.main()`, along with folder creation, the save worker, the crawler, CDN servers and `app.run`. When enabled, the hook GUI is launched last and blocks the main thread.

**Request flow.**
1. `Proxy/Routes.proxy()` builds the upstream URL from the Werkzeug-decoded path (`Proxy/Upstream/Request._upstream_url`).
2. It looks up the cache via `local_path()`, trying the device variant first.
3. On a miss it fetches upstream, rewrites the response, and queues the raw body on `save_queue` for the save worker.
4. `OFFLINE` serves from disk only.
- **CDN and third-party hosts** go either to a dedicated port per host (`MULTIPORT`, `CDN/`) or to `/__s2l_ext__/<host>/...` (`Proxy/Assets.py`).
- **Rewriting** of HTML, CSS and JSON lives in `Rewriting/` and `Core/URL/Rewrite.py`. An injected JS runtime patches fetch, XHR and WebSocket so client-side requests come back through the proxy.

**Cache layout** (`Core/Cache/`). The mirror lives at `Userspace/site_src/<SITE_NAME>/<host>/<path>`; run data (hooks, captures) lives in `Userspace/site_data/`.
- Extensionless paths are stored as `<path>/index.html`.
- Any query string goes under `<host>/__query__/` with a beautified name, plus a `.q` sidecar recording the owning raw query (collision guard).
- `local_path()` is the single URL→file mapping for both reads and writes. It decodes `%XX`, neutralizes `.`/`..` via `_safe_seg`, and refuses paths outside `SRC_FOLDER`.
- The crawler sees encoded URLs and the proxy route sees decoded paths, so any naming change must keep both landing on the same file.
- Content-Type is not stored. On serve it is re-derived from extension plus content sniffing (`Core/MIME/Guess.py`, `Proxy/Cache/Serve.py`).

**Hooks.**
- `Hooks/Hooks/` holds the runtime hook pipeline and the persistent stores (`Userspace/site_data/MyHooks|MyWSHooks/<MAIN_HOST>`).
- `Hooks/GUI/` is the PyQt6 inspector:
  - `Logic.py` is Qt-free and unit-tested without Qt;
  - `Traffic.py` and `WebSocket.py` are the tabs;
  - `App.py` builds the window;
  - PyQt6 is imported lazily.
- GUI producers cap bodies and payloads at `_EDITOR_MAX_BYTES`, and the real size travels in `size`.

## Tests

- **Isolation.** Batteries use `Scripts/_testenv.import_copy(prefix)`. It copies the package to a temp dir as `Site2Local` and forces `OFFLINE = True` and `CRAWL = False`, so importing `Runtime` never touches the network or the real `Userspace/`.
- **Working directory.** Tests that read or write cache, hook or capture paths must `chdir` into a temp dir, because those paths are cwd-relative.
- **Two styles coexist.** Newer files use `unittest`. Older ones print `[PASS]`/`[FAIL]` lines and set the exit code. `run_all.py` judges only the exit code.

## Conventions

- **Notable behavior changes and fixes** get an entry in `MODULAR_MAP.md`: what broke, the fix, the regression battery, and known limits left unfixed. `MODULAR_MAP.md` is also the module map. `DOCUMENTARY.MD` documents the runtime design.
- **Intentional security-relevant defaults** (don't "fix" them without asking):
  - CORS reflects any origin, with credentials, so MULTIPORT CDN works;
  - upstream TLS uses `verify=False`;
  - `HOST` defaults to `127.0.0.1`.
- **Default branch:** `Site2Local/trunk`.
