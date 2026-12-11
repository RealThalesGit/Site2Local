"""Shared helpers for the standalone test batteries in Scripts/.

Every battery runs against a throw-away copy of the project, imported under
the stable package name ``Site2Local`` regardless of the checkout folder's
own name (``S2L``, ``Site2Local``, ``My Site Proxy``...).
"""
import os
import re
import shutil
import sys
import tempfile

# Project root: the folder that holds Config.py (one level above Scripts/).
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# Everything that is not part of the live package: history, the frozen
# monolith, generated mirrors and local environments.
IGNORE = shutil.ignore_patterns(
    ".git", "Archive", "Scripts", "Wordlists", "wordlists", "SecLists",
    "venv", ".venv", "Userspace", "site_src", "site_data", "__pycache__", "*.pyc",
    "s2l.py")


def copy_package(work: str) -> str:
    """Copy the live package to ``<work>/Site2Local`` and return that path."""
    dst = os.path.join(work, "Site2Local")
    shutil.copytree(ROOT, dst, ignore=IGNORE)
    return dst


def import_copy(prefix: str, offline: bool = True):
    """Copy the package into a fresh temp dir and make it importable.

    Returns the temp directory; ``import Site2Local`` then resolves to the
    copy, so the user's own Config.py and mirror are never touched. With
    ``offline`` (the default) the copy skips the import-time upstream probe,
    so the batteries never need network access.
    """
    work = tempfile.mkdtemp(prefix=prefix)
    dst = copy_package(work)
    if offline:
        cfg = os.path.join(dst, "Config.py")
        with open(cfg, encoding="utf-8") as f:
            txt = f.read()
        txt = re.sub(r"^OFFLINE\s*=\s*\w+", "OFFLINE = True", txt, flags=re.M)
        txt = re.sub(r"^CRAWL\s*=\s*\w+", "CRAWL = False", txt, flags=re.M)
        with open(cfg, "w", encoding="utf-8") as f:
            f.write(txt)
    sys.path.insert(0, work)
    return work
