"""Run every offline test battery in Scripts/ and summarize the results.

Run from anywhere:
    python -B Scripts/run_all.py

Browser field checks (they need Playwright and a running proxy) are skipped.
"""
import pathlib
import subprocess
import sys
import time

HERE = pathlib.Path(__file__).resolve().parent
ROOT = HERE.parent
SKIP = {"test_browser_iso.py"}


def main() -> int:
    failed = []
    for test in sorted(HERE.glob("test_*.py")):
        if test.name in SKIP:
            continue
        start = time.monotonic()
        proc = subprocess.run([sys.executable, "-B", str(test)], cwd=ROOT,
                              capture_output=True, text=True, timeout=600)
        took = time.monotonic() - start
        status = "ok" if proc.returncode == 0 else "FAIL"
        print(f"{status:4}  {test.name:32} {took:5.1f}s")
        if proc.returncode:
            failed.append(test.name)
            tail = (proc.stdout + proc.stderr).strip().splitlines()[-15:]
            print("      " + "\n      ".join(tail))
    print(f"\n{'FAILED: ' + ', '.join(failed) if failed else 'all batteries passed'}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
