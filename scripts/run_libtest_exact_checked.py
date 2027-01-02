#!/usr/bin/env python3
"""Fail closed unless one exact ignored libtest case exists and passes."""
from __future__ import annotations

import subprocess
import sys


def main() -> int:
    if len(sys.argv) != 4 or sys.argv[1] not in {"list", "run"}:
        return 2
    mode, binary, name = sys.argv[1:]
    if not name or ":" not in name:
        return 2
    listing = subprocess.run(
        [binary, name, "--ignored", "--exact", "--list"],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, check=False,
    )
    sys.stdout.write(listing.stdout)
    if listing.returncode or listing.stdout.splitlines().count(f"{name}: test") != 1:
        print(f"missing exact ignored test: {name}", file=sys.stderr)
        return 1
    if mode == "list":
        return 0
    run = subprocess.run(
        [binary, name, "--ignored", "--exact", "--test-threads=1"],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, check=False,
    )
    sys.stdout.write(run.stdout)
    import re
    result = re.findall(r"^test result: ok\.\s+(\d+) passed;\s+(\d+) failed;\s+(\d+) ignored;", run.stdout, re.M)
    if run.returncode or result != [("1", "0", "0")] or run.stdout.splitlines().count(f"test {name} ... ok") != 1:
        print(f"exact ignored test did not pass: {name}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
