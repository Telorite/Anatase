#!/usr/bin/env bash
# Validate resolved dependencies, not matching version strings alone.
set -euo pipefail
cd "$(dirname "$0")/.."
pin=8e0e39645899bf6ab90de758d280c651f2b07e80
check_graph() {
    cargo metadata --format-version 1 --offline --locked "$@" |
        python3 -c '
import json,sys
m=json.load(sys.stdin)
pin=sys.argv[1]
# Include only packages in the actual resolved graph.
resolved={node["id"] for node in m["resolve"]["nodes"]}
for name in ("turso","turso_core"):
    packages=[p for p in m["packages"] if p["id"] in resolved and p["name"]==name]
    real=[p for p in packages if p["source"] is not None]
    expected="git+https://github.com/Mar2ianen/turso?rev="+pin+"#"+pin
    if len(real)!=1 or real[0]["version"]!="0.9.0-pre.8" or real[0]["source"]!=expected:
        raise SystemExit(f"unexpected {name} engine packages: {real!r}")
    # testing/turso intentionally contains one local re-export-only
    # compatibility shim; check-engine.sh validates its edges separately.
    shims=[p for p in packages if p["source"] is None]
    if shims and (name!="turso" or len(shims)!=1 or not shims[0]["manifest_path"].endswith("/testing/turso/storage-pin/Cargo.toml")):
        raise SystemExit(f"unexpected {name} local packages: {shims!r}")
    print(f"{name} {real[0]['"'"'version'"'"']} {pin}")
' "$pin"
}
check_graph --features turso-ops,search-turso
check_graph --manifest-path tools/turso-migration/Cargo.toml
check_graph --manifest-path testing/turso/Cargo.toml --all-features
default_tree=$(cargo tree --offline --locked -e normal --prefix none)
if grep -Eq '^turso(_core)? v' <<< "$default_tree"; then
    echo "default runtime unexpectedly includes Turso" >&2
    exit 1
fi
echo "default runtime Turso-free; three opt-in dependency graphs use the same pinned engine"
