#!/usr/bin/env bash
# Invoke only from a disposable network-none PG16 composite-v3 fixture
# runner after its exact migration test and BEFORE the synthetic PG closes.
# Intentionally rejects real snapshot sizes, scopes and non-synthetic URLs.
set -euo pipefail
[[ $# == 3 ]] || { echo 'usage: synthetic-companion NEW_SYNTHETIC_RESULTS VERIFIED_MIGRATION_CLI APP_TEST_BIN' >&2; exit 2; }
umask 077
out=$(realpath "$1"); cli=$(realpath "$2"); app=$(realpath "$3")
[[ "$out" = /srv/cache/builds/* && -f "$out/composite-voice-v3-fixture-expected.json" ]]
[[ ${ANATASE_TURSO_A_TEST_DATABASE_URL:-} =~ ^postgres://postgres:synthetic-local-only@localhost/anatase_real_schema\?host=(/srv/cache/tmp/pg-post-floor\.[[:alnum:]]+)$ ]]
socket=${BASH_REMATCH[1]}; [[ -S "$socket/.s.PGSQL.5432" ]]
# Only this separately copied synthetic artifact may be opened by the oracle.
mkdir "$out/offline-stats-fixture"
w="$out/offline-stats-fixture"
cp -p "$out/floor-only-copy.db" "$w/stats-copy.db"
cp -p "$out/floor-only-copy.db-wal" "$w/stats-copy.db-wal"
python - "$out" "$w" <<'PY'
import json,hashlib,sys
from pathlib import Path
out,w=map(Path,sys.argv[1:]);expect=json.loads((out/'composite-voice-v3-fixture-expected.json').read_text());assert len(expect['table_counts'])==66 and sum(expect['table_counts'].values())==292
# A synthetic operator simulates independence with the already verified
# fresh fixture. NEVER use this self-pinning helper for an actual snapshot.
def pin(path):
 h=hashlib.sha256();n=0
 with path.open('rb') as f:
  for b in iter(lambda:f.read(65536),b''): h.update(b);n+=len(b)
 return dict(sha256=h.hexdigest(),bytes=n)
pins=dict(format='anatase-composite-voice-v3-post-floor-pins-v1',snapshot=pin(out/'final.jsonl'),native_manifest=pin(out/'native-manifest.json'),sequences=pin(out/'sequences.json'),floor_report=pin(out/'post-floor-seed.stdout'),main=pin(w/'stats-copy.db'),wal=pin(w/'stats-copy.db-wal'))
(w/'stats-pins.json').write_text(json.dumps(pins,separators=(',',':')))
PY
pins_sha=$(sha256sum "$w/stats-pins.json" | cut -d' ' -f1)
"$cli" audit-post-floor-composite-voice-v3 --snapshot "$out/final.jsonl" --native-manifest "$out/native-manifest.json" --manifest "$out/sequences.json" --floor-report "$out/post-floor-seed.stdout" --target-path "$w/stats-copy.db" --pins "$w/stats-pins.json" --pins-sha256 "$pins_sha" --target-quiesced true > "$w/stats-audit.json"
python - "$out" "$w" "$socket" <<'PY'
import json,hashlib,sys
from pathlib import Path
out,w,socket=map(Path,sys.argv[1:]);audit=json.loads((w/'stats-audit.json').read_text());assert audit['rows']==292 and len(audit['table_counts'])==66 and audit['writable_target_supported'] is False
seq=json.loads((out/'sequences.json').read_text())['evidence'];assert seq['source_database']=='anatase_real_schema'
spec=dict(format='anatase-offline-cursed-stats-spec-v1',scope_chat_id=-1004242,as_of='2026-01-02T00:00:00Z',pg_socket=str(socket),pg_socket_private_parent=str(socket.parent),pg_database=seq['source_database'],pg_database_oid=seq['source_database_oid'],pg_libc='glibc '+(out/'source-libc-package.txt').read_text().strip(),post_floor_pins_sha256=hashlib.sha256((w/'stats-pins.json').read_bytes()).hexdigest(),post_floor_audit_sha256=hashlib.sha256((w/'stats-audit.json').read_bytes()).hexdigest())
(w/'stats-spec.json').write_text(json.dumps(spec,separators=(',',':')))
PY
spec_sha=$(sha256sum "$w/stats-spec.json" | cut -d' ' -f1)
libc="glibc $(cat "$out/source-libc-package.txt")"
env -i HOME="$HOME" PATH="$PATH" TMPDIR="${TMPDIR:-/srv/cache/tmp}" RUST_MIN_STACK=8388608 ANATASE_OFFLINE_STATS_ACK=quiescent-pinned-copy-local-read-only ANATASE_OFFLINE_STATS_SPEC="$w/stats-spec.json" ANATASE_OFFLINE_STATS_SPEC_SHA256="$spec_sha" ANATASE_OFFLINE_STATS_PINS="$w/stats-pins.json" ANATASE_OFFLINE_STATS_AUDIT="$w/stats-audit.json" ANATASE_OFFLINE_STATS_TARGET="$w/stats-copy.db" ANATASE_OFFLINE_STATS_SNAPSHOT="$out/final.jsonl" ANATASE_OFFLINE_STATS_SEQUENCES="$out/sequences.json" ANATASE_OFFLINE_STATS_PG_URL="$ANATASE_TURSO_A_TEST_DATABASE_URL" ANATASE_TEST_PG_LIBC="$libc" "$app" features::stats::turso::offline_stats::actual_offline_archive_statistics_oracle --ignored --exact --nocapture > "$w/offline-stats.log" 2>&1
cat "$w/offline-stats.log"
grep -q '^test result: ok. 1 passed; 0 failed' "$w/offline-stats.log"

# Distinct source-only benchmark proof: same approved baseline pin, no
# self-repinning derived target, full row/ledger/FK/floor reconciliation.
"$cli" create-offline-stats-index-copy --snapshot "$out/final.jsonl" --native-manifest "$out/native-manifest.json" --manifest "$out/sequences.json" --floor-report "$out/post-floor-seed.stdout" --target-path "$w/stats-copy.db" --pins "$w/stats-pins.json" --pins-sha256 "$pins_sha" --target-quiesced true --derived-target-path "$w/stats-index-copy.db" > "$w/stats-index-report.json"
index_report_sha=$(sha256sum "$w/stats-index-report.json" | cut -d' ' -f1)
python - "$w/stats-index-report.json" "$pins_sha" <<'PY_INDEX'
import json,sys
r=json.load(open(sys.argv[1])); assert r['format']=='anatase-offline-stats-index-copy-v1' and r['approved_pins_sha256']==sys.argv[2] and r['baseline_rows']==292 and len(r['table_counts'])==66 and r['runtime_admission'] is False and r['writable_target_supported'] is False
PY_INDEX
common=(HOME="$HOME" PATH="$PATH" TMPDIR="${TMPDIR:-/srv/cache/tmp}" RUST_MIN_STACK=8388608 ANATASE_OFFLINE_STATS_ACK=quiescent-pinned-copy-local-read-only ANATASE_OFFLINE_STATS_SPEC="$w/stats-spec.json" ANATASE_OFFLINE_STATS_SPEC_SHA256="$spec_sha" ANATASE_OFFLINE_STATS_PINS="$w/stats-pins.json" ANATASE_OFFLINE_STATS_AUDIT="$w/stats-audit.json" ANATASE_OFFLINE_STATS_TARGET="$w/stats-copy.db" ANATASE_OFFLINE_STATS_SNAPSHOT="$out/final.jsonl" ANATASE_OFFLINE_STATS_SEQUENCES="$out/sequences.json" ANATASE_OFFLINE_STATS_PG_URL="$ANATASE_TURSO_A_TEST_DATABASE_URL" ANATASE_TEST_PG_LIBC="$libc")
env -i "${common[@]}" "$app" features::stats::turso::offline_stats::actual_offline_archive_rank_route_diagnostic --ignored --exact --nocapture > "$w/offline-route.log" 2>&1
cat "$w/offline-route.log"
grep -q '^test result: ok. 1 passed; 0 failed' "$w/offline-route.log"
env -i "${common[@]}" ANATASE_OFFLINE_STATS_INDEX_TARGET="$w/stats-index-copy.db" ANATASE_OFFLINE_STATS_INDEX_REPORT="$w/stats-index-report.json" ANATASE_OFFLINE_STATS_INDEX_REPORT_SHA256="$index_report_sha" "$app" features::stats::turso::offline_stats::actual_offline_archive_index_statistics_oracle --ignored --exact --nocapture > "$w/offline-index.log" 2>&1
cat "$w/offline-index.log"
grep -q '^test result: ok. 1 passed; 0 failed' "$w/offline-index.log"
grep -q 'offline_index_summary .*mismatch_cases=0.*runtime_admission=false' "$w/offline-index.log"

# Exact per-actor fallback and one-query batch diagnostic (only audited index).
env -i "${common[@]}" ANATASE_OFFLINE_STATS_INDEX_TARGET="$w/stats-index-copy.db" ANATASE_OFFLINE_STATS_INDEX_REPORT="$w/stats-index-report.json" ANATASE_OFFLINE_STATS_INDEX_REPORT_SHA256="$index_report_sha" "$app" features::stats::turso::offline_stats::actual_offline_archive_name_route_diagnostic --ignored --exact --nocapture > "$w/offline-name.log" 2>&1
cat "$w/offline-name.log"
grep -q '^test result: ok. 1 passed; 0 failed' "$w/offline-name.log"
grep -q 'offline_name_summary class=index exact_all_names=true exact_full_and_k=true runtime_admission=false' "$w/offline-name.log"

# Materialize solely a new private derivative of the independently audited
# synthetic index copy. Then independently reconcile original rows again
# with exact overlay and prove every materialized value before measurements.
export_projection=(ANATASE_OFFLINE_STATS_INDEX_TARGET="$w/stats-index-copy.db" ANATASE_OFFLINE_STATS_INDEX_REPORT="$w/stats-index-report.json" ANATASE_OFFLINE_STATS_INDEX_REPORT_SHA256="$index_report_sha" ANATASE_OFFLINE_PROJECTION_TARGET="$w/stats-projection-copy.db" ANATASE_OFFLINE_PROJECTION_BUILD_REPORT="$w/stats-projection-build.json")
env -i "${common[@]}" "${export_projection[@]}" ANATASE_OFFLINE_PROJECTION_ACK=new-private-disposable-projection-only "$app" features::stats::turso::offline_stats::actual_offline_archive_projection_build --ignored --exact --nocapture > "$w/offline-projection-build.log" 2>&1
cat "$w/offline-projection-build.log"
build_sha=$(sha256sum "$w/stats-projection-build.json" | cut -d' ' -f1)
main_sha=$(python -c 'import json,sys;r=json.load(open(sys.argv[1]));assert r["runtime_admission"] is False;print(r["main"]["sha256"])' "$w/stats-projection-build.json")
wal_sha=$(python -c 'import json,sys;r=json.load(open(sys.argv[1]));print(r["wal"]["sha256"] if r["wal"] else "absent")' "$w/stats-projection-build.json")
# Strict storage reconciliation: original independent pins + exact overlay;
# no caller-supplied SQL or repinning of the baseline.
projection_audit=(audit-offline-stats-projection-copy --snapshot "$out/final.jsonl" --native-manifest "$out/native-manifest.json" --manifest "$out/sequences.json" --floor-report "$out/post-floor-seed.stdout" --target-path "$w/stats-copy.db" --pins "$w/stats-pins.json" --pins-sha256 "$pins_sha" --target-quiesced true --derived-target-path "$w/stats-projection-copy.db" --derived-main-sha256 "$main_sha" --derived-wal-sha256 "$wal_sha")
"$cli" "${projection_audit[@]}" > "$w/stats-projection-storage.json"
storage_sha=$(sha256sum "$w/stats-projection-storage.json" | cut -d' ' -f1)
# Wrong independently supplied artifact digest must fail closed.
neg=("${projection_audit[@]}"); neg[${#neg[@]}-3]=$(printf '0%.0s' {1..64})
if "$cli" "${neg[@]}" > "$w/offline-projection-bad-pin.log" 2>&1; then echo 'wrong projection pin admitted' >&2; exit 1; fi
# Existing destination must fail, and preserve the positive artifact.
if env -i "${common[@]}" "${export_projection[@]}" ANATASE_OFFLINE_PROJECTION_ACK=new-private-disposable-projection-only "$app" features::stats::turso::offline_stats::actual_offline_archive_projection_build --ignored --exact > "$w/offline-projection-existing.log" 2>&1; then echo 'existing projection destination admitted' >&2; exit 1; fi
env -i "${common[@]}" "${export_projection[@]}" ANATASE_OFFLINE_PROJECTION_BUILD_SHA256="$build_sha" ANATASE_OFFLINE_PROJECTION_STORAGE_REPORT="$w/stats-projection-storage.json" ANATASE_OFFLINE_PROJECTION_STORAGE_SHA256="$storage_sha" "$app" features::stats::turso::offline_stats::actual_offline_archive_projection_statistics_oracle --ignored --exact --nocapture > "$w/offline-projection-compare.log" 2>&1
cat "$w/offline-projection-compare.log"
grep -q '^test result: ok. 1 passed; 0 failed' "$w/offline-projection-compare.log"
grep -q 'offline_projection_summary .*mismatch_cases=0.*runtime_admission=false' "$w/offline-projection-compare.log"
