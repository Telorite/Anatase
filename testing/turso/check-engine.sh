#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
# An ambiguous -i fails before this check. Also reject a missing storage edge.
tree=$(cargo tree --locked --all-features -i turso_core)
printf '%s\n' "$tree"
grep -q 'teloxide-storage v' <<< "$tree"
grep -q 'anatase-turso v' <<< "$tree"
python3 - <<'PY'
import tomllib
from pathlib import Path
rev = tomllib.loads(Path("Cargo.toml").read_text())["dependencies"]["turso"]["rev"]
packages = tomllib.loads(Path("Cargo.lock").read_text())["package"]
for name in ("turso", "turso_core"):
    sources = [p["source"] for p in packages if p["name"] == name and "source" in p]
    if len(sources) != 1 or not sources[0].endswith("#" + rev):
        raise SystemExit(f"unexpected {name} sources {sources}")
PY
