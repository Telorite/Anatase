#!/usr/bin/env bash
# Fresh output directory. Set ONLINE=1 for the original inline FTS schedule.
set -euo pipefail
cd "$(dirname "$0")"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$PWD/target}"
out=$(mktemp -d)
echo "Results and databases in $out"
export ROWS="${ROWS:-2260000}" BATCH=4096 READS=30
unset TURSO_HASH_AGG V1 STAGED
if [[ ${ONLINE:-0} == 0 ]]; then export STAGED=1; fi
RUSTUP_TOOLCHAIN=stable bash check-engine.sh
bash baseline.sh
cargo +stable build --release --locked --example latency --example plans --example formats
for x in latency plans formats; do
    cp "$CARGO_TARGET_DIR/release/examples/$x" "$CARGO_TARGET_DIR/new-$x"
done
cargo +stable build --release --locked --example vectors --features lab
cd "$CARGO_TARGET_DIR"
for m in old new; do
    BENCH_DB="$out/$m.db" "./$m-latency" | tee "$out/$m.txt"
done
for m in old new; do
    export BENCH_DB="$out/$m.db"
    for probe in days literal fts vector hybrid distinct wide group; do
        PROBE=$probe "./$m-plans"
    done
    if [[ $m == new ]]; then
        for probe in control group; do
            PROBE=$probe TURSO_HASH_AGG=1 ./new-plans
        done
    fi
done | tee "$out/plans.txt"
for m in exact tq pbq bounded cascade dense; do
    ./release/examples/vectors "$m"
done | tee "$out/vectors.txt"
export BENCH_DB="$out/v1.db"
{
    ./old-formats interrupt
    ./new-formats resume
    V1=1 ./new-formats read
    ./old-formats read
    export BENCH_DB="$out/v2.db"
    ./new-formats create
    ./old-formats reject
    ./new-formats read
    BENCH_DB="$out/v1.db" ./old-formats read
} | tee "$out/formats.txt"
