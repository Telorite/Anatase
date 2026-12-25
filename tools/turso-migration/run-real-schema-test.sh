#!/usr/bin/env bash
# Actual, pinned migrated PostgreSQL schema. Synthetic fixture only.
set -euo pipefail
if [ "$#" -lt 3 ] || [ "$#" -gt 4 ] || { [ "$#" -eq 4 ] && [ "$4" != --catalog-only ] && [ "$4" != --voice ] && [ "$4" != --reaction ] && [ "$4" != --decision ] && [ "$4" != --membership ] && [ "$4" != --first-comment ] && [ "$4" != --manual-moderation ] && [ "$4" != --combined-archive ] && [ "$4" != --derived-storage ] && [ "$4" != --spam-label ] && [ "$4" != --audit-action ] && [ "$4" != --combined-decision ] && [ "$4" != --combined-decision-avatar-review ] && [ "$4" != --combined-url ] && [ "$4" != --ask-storage ] && [ "$4" != --voice-v2 ] && [ "$4" != --combined-qr-gemma2 ] && [ "$4" != --core-identity ] && [ "$4" != --moderation-reports ] && [ "$4" != --avatar-storage ] && [ "$4" != --research-storage ] && [ "$4" != --unified-data ] && [ "$4" != --combined-ask-dispatch ] && [ "$4" != --gemma2-v2-selected ] && [ "$4" != --gemma2-v2-unified ] && [ "$4" != --ask-delivery-v2 ] && [ "$4" != --report-delivery-v2 ] && [ "$4" != --unified-composite-v2 ] && [ "$4" != --unified-composite-voice-v3 ] && [ "$4" != --cursed-empty-rag ] && [ "$4" != --cursed-terminal-legacy ]; }; then
    echo "usage: $0 LOCAL_B1327E8B_IMAGE RUNTIME_SOURCE_REPO NEW_RESULTS_DIR [--catalog-only|--voice|--reaction|--decision|--membership|--first-comment|--manual-moderation|--combined-archive|--derived-storage|--spam-label|--audit-action|--combined-decision|--combined-decision-avatar-review|--combined-url|--ask-storage|--voice-v2|--combined-qr-gemma2|--core-identity|--moderation-reports|--avatar-storage|--research-storage|--unified-data|--combined-ask-dispatch|--gemma2-v2-selected|--gemma2-v2-unified|--ask-delivery-v2|--report-delivery-v2|--unified-composite-v2|--unified-composite-voice-v3|--cursed-empty-rag|--cursed-terminal-legacy]" >&2
    exit 2
fi
root="$(cd "$(dirname "$0")" && pwd)"
image="$1"; runtime="$2"; out="$3"
expected=b1327e8b15720f1be08791275fc4b423c065e346
pg_image=docker.io/pgvector/pgvector:0.8.2-pg16-bookworm
pg_digest=sha256:6d5c7b5aa3eb2098a2365f6d8cff723fded9e0e680757908b0b144b47f9c069c
test "$(podman image inspect "$image" --format '{{index .Labels "org.opencontainers.image.revision"}}')" = "$expected"
podman image exists "$pg_image"
test "$(podman image inspect "$pg_image" --format '{{.Digest}}')" = "$pg_digest"
umask 077
mkdir "$out"
out="$(cd "$out" && pwd)"
if [ "${4:-}" = --voice ]; then
    python "$root/real-schema/extract_voice_ddl.py" "$runtime" "$out/native-runtime.sql"
    contract="$root/real-schema/voice-source-contract.json"
    python "$root/real-schema/check_native_mapping.py" "$out/native-runtime.sql" "$contract" "$root/real-schema/voice-native-mapping-contract.json"
    fixture="$root/real-schema/voice_source_fixture.sql"
    test_name=actual_voice_native_direct_final_rehearsal
elif [ "${4:-}" = --unified-data ]; then
    python "$root/real-schema/prepare_unified_source_contract.py" --out-dir "$out"
    cmp "$out/unified-source-contract.json" "$root/real-schema/unified-source-contract.json"
    cmp "$out/unified-native-mapping-contract.json" "$root/real-schema/unified-native-mapping-contract.json"
    cmp "$out/unified-source-topology.json" "$root/real-schema/unified-source-topology.json"
    python "$root/real-schema/prepare_unified_native_schema.py" "$runtime" --out "$out/native-runtime.sql"
    cmp "$out/native-runtime.sql" "$root/real-schema/unified_snapshot_native.sql"
    contract="$out/unified-source-contract.json"
    python "$root/real-schema/check_native_mapping.py" "$out/native-runtime.sql" "$contract" "$out/unified-native-mapping-contract.json"
    python "$root/real-schema/check_post_comment_authoritative_ddl.py" "$runtime" --candidate "$out/native-runtime.sql"
    python "$root/real-schema/prepare_unified_source_fixture.py" "${ANATASE_VOICE_V2_SOURCE_REPO:-$runtime}" --out "$out/unified-source-fixture.sql" --manifest "$out/unified-source-fixture-manifest.json"
    cmp "$out/unified-source-fixture.sql" "$root/real-schema/unified_source_fixture.sql"
    cmp "$out/unified-source-fixture-manifest.json" "$root/real-schema/unified-source-fixture-manifest.json"
    fixture="$out/unified-source-fixture.sql"
    test_name=actual_unified_data_direct_final_rehearsal
elif [ "${4:-}" = --combined-ask-dispatch ]; then
    PYTHONDONTWRITEBYTECODE=1 python "$root/real-schema/prepare_ask_dispatch_source.py" "$out"
    cmp "$out/native-runtime.sql" "$root/real-schema/combined_ask_dispatch_native.sql"
    contract="$out/ask-dispatch-source-contract.json"
    python "$root/real-schema/check_native_mapping.py" "$out/native-runtime.sql" "$contract" "$out/ask-dispatch-native-mapping-contract.json"
    fixture="$out/ask-dispatch-source-fixture.sql"
    test_name=actual_combined_ask_dispatch_direct_final_rehearsal
elif { [ "${4:-}" = --unified-composite-voice-v3 ] || [[ "${4:-}" == --cursed-empty-rag || "${4:-}" == --cursed-terminal-legacy ]]; }; then
    PYTHONDONTWRITEBYTECODE=1 python "$root/real-schema/prepare_composite_voice_v3.py" "${ANATASE_GEMMA2_V2_SOURCE_REPO:-$runtime}" "${ANATASE_GEMMA2_V2_RUNTIME_REPO:-$runtime}" "${ANATASE_ASK_DELIVERY_SOURCE_REPO:-$runtime}" "${ANATASE_REPORT_DELIVERY_SOURCE_REPO:-$runtime}" "${ANATASE_VOICE_V3_SOURCE_REPO:-$runtime}" "$out"
    cmp "$out/native-runtime.sql" "$root/real-schema/composite_voice_v3_native.sql"
    cmp "$out/composite-voice-v3-fixture-expected.json" "$root/real-schema/composite-voice-v3-fixture-expected.json"
    contract="$out/composite-voice-v3-source-contract.json"
    python "$root/real-schema/check_native_mapping.py" "$out/native-runtime.sql" "$contract" "$out/composite-voice-v3-native-mapping-contract.json"
    fixture="$out/composite-voice-v3-source-fixture.sql"
    test_name=actual_unified_composite_voice_v3_direct_final_rehearsal
    if [[ "${4:-}" == --cursed-empty-rag || "${4:-}" == --cursed-terminal-legacy ]]; then
        PYTHONDONTWRITEBYTECODE=1 python "$root/real-schema/prepare_cursed_empty_rag_fixture.py" "$out"
        cp "$root/real-schema/cursed-empty-rag-fixture-expected.json" "$out/"
        fixture="$out/cursed-empty-rag-source-fixture.sql"
        test_name=actual_cursed_empty_rag_direct_final_rehearsal
        if [ "${4:-}" = --cursed-terminal-legacy ]; then
            # The old generated source is an input program only; execute
            # the independently authored terminal program on a fresh PG.
            PYTHONDONTWRITEBYTECODE=1 python "$root/real-schema/prepare_cursed_terminal_legacy_fixture.py" "$out"
            fixture="$out/cursed-terminal-legacy-source-fixture.sql"
            test_name=actual_cursed_terminal_legacy_direct_final_rehearsal
        fi
    fi
elif [ "${4:-}" = --unified-composite-v2 ]; then
    PYTHONDONTWRITEBYTECODE=1 python "$root/real-schema/prepare_composite_v2.py" "${ANATASE_GEMMA2_V2_SOURCE_REPO:-$runtime}" "${ANATASE_GEMMA2_V2_RUNTIME_REPO:-$runtime}" "${ANATASE_ASK_DELIVERY_SOURCE_REPO:-$runtime}" "${ANATASE_REPORT_DELIVERY_SOURCE_REPO:-$runtime}" "$out"
    cmp "$out/native-runtime.sql" "$root/real-schema/composite_v2_native.sql"
    cmp "$out/composite-v2-fixture-expected.json" "$root/real-schema/composite-v2-fixture-expected.json"
    contract="$out/composite-v2-source-contract.json"
    python "$root/real-schema/check_native_mapping.py" "$out/native-runtime.sql" "$contract" "$out/composite-v2-native-mapping-contract.json"
    fixture="$out/composite-v2-source-fixture.sql"
    test_name=actual_unified_composite_v2_direct_final_rehearsal
elif [ "${4:-}" = --gemma2-v2-selected ] || [ "${4:-}" = --gemma2-v2-unified ]; then
    mode=selected; extra=()
    if [ "$4" = --gemma2-v2-unified ]; then mode=unified; extra=(--unified); fi
    PYTHONDONTWRITEBYTECODE=1 python "$root/real-schema/prepare_gemma2_v2_rehearsal.py" "${ANATASE_GEMMA2_V2_SOURCE_REPO:-$runtime}" "${ANATASE_GEMMA2_V2_RUNTIME_REPO:-$runtime}" "$out" "${extra[@]}"
    cmp "$out/native-runtime.sql" "$root/real-schema/gemma2_v2_${mode}_native.sql"
    contract="$out/gemma2-v2-source-contract.json"
    python "$root/real-schema/check_native_mapping.py" "$out/native-runtime.sql" "$contract" "$out/gemma2-v2-native-mapping-contract.json"
    fixture="$out/gemma2-v2-source-fixture.sql"
    if [ "$mode" = unified ]; then test_name=actual_gemma2_v2_unified_direct_final_rehearsal; else test_name=actual_gemma2_v2_selected_direct_final_rehearsal; fi
elif [ "${4:-}" = --ask-delivery-v2 ]; then
    TMPDIR="${TMPDIR:-/tmp}" PYTHONDONTWRITEBYTECODE=1 python "$root/real-schema/prepare_ask_delivery_v2_source.py" "${ANATASE_ASK_DELIVERY_SOURCE_REPO:-$runtime}" "$out"
    cmp "$out/native-runtime.sql" "$root/real-schema/combined_ask_delivery_v2_native.sql"
    contract="$out/ask-delivery-source-contract.json"
    python "$root/real-schema/check_native_mapping.py" "$out/native-runtime.sql" "$contract" "$out/ask-delivery-native-mapping-contract.json"
    fixture="$out/ask-delivery-source-fixture.sql"
    test_name=actual_ask_delivery_v2_direct_final_rehearsal
elif [ "${4:-}" = --voice-v2 ]; then
    python "$root/real-schema/prepare_voice_v2_source.py" "${ANATASE_VOICE_V2_SOURCE_REPO:-$runtime}" "$out"
    contract="$root/real-schema/voice-v2-source-contract.json"
    python "$root/real-schema/check_native_mapping.py" "$out/native-runtime.sql" "$contract" "$root/real-schema/voice-v2-native-mapping-contract.json"
    fixture="$root/real-schema/voice_source_fixture.sql"
    test_name=actual_voice_v2_legacy_upgrade_direct_final_rehearsal
elif [ "${4:-}" = --reaction ]; then
    python "$root/real-schema/extract_reaction_ddl.py" "$runtime" "$out/native-runtime.sql"
    contract="$root/real-schema/reaction-source-contract.json"
    python "$root/real-schema/check_native_mapping.py" "$out/native-runtime.sql" "$contract" "$root/real-schema/reaction-native-mapping-contract.json"
    fixture="$root/real-schema/reaction_source_fixture.sql"
    test_name=actual_reaction_native_direct_final_rehearsal
elif [ "${4:-}" = --decision ]; then
    cp "$root/real-schema/decision_snapshot_native.sql" "$out/native-runtime.sql"
    contract="$root/real-schema/decision-source-contract.json"
    python "$root/real-schema/check_native_mapping.py" "$out/native-runtime.sql" "$contract" "$root/real-schema/decision-native-mapping-contract.json"
    fixture="$root/real-schema/decision_source_fixture.sql"
    test_name=actual_decision_storage_direct_final_rehearsal
elif [ "${4:-}" = --membership ]; then
    python "$root/real-schema/extract_membership_ddl.py" "$runtime" "$out/native-runtime.sql"
    contract="$root/real-schema/membership-source-contract.json"
    python "$root/real-schema/check_native_mapping.py" "$out/native-runtime.sql" "$contract" "$root/real-schema/membership-native-mapping-contract.json"
    fixture="$root/real-schema/membership_source_fixture.sql"
    test_name=actual_membership_native_direct_final_rehearsal
elif [ "${4:-}" = --first-comment ]; then
    cp "$root/real-schema/first_comment_snapshot_native.sql" "$out/native-runtime.sql"
    contract="$root/real-schema/first-comment-source-contract.json"
    python "$root/real-schema/check_native_mapping.py" "$out/native-runtime.sql" "$contract" "$root/real-schema/first-comment-native-mapping-contract.json"
    fixture="$root/real-schema/first_comment_source_fixture.sql"
    test_name=actual_first_comment_storage_direct_final_rehearsal
elif [ "${4:-}" = --manual-moderation ]; then
    cp "$root/real-schema/manual_moderation_snapshot_native.sql" "$out/native-runtime.sql"
    contract="$root/real-schema/manual-moderation-source-contract.json"
    python "$root/real-schema/check_native_mapping.py" "$out/native-runtime.sql" "$contract" "$root/real-schema/manual-moderation-native-mapping-contract.json"
    fixture="$root/real-schema/manual_moderation_source_fixture.sql"
    test_name=actual_manual_moderation_storage_direct_final_rehearsal
elif [ "${4:-}" = --avatar-storage ]; then
    cp "$root/real-schema/avatar_storage_snapshot_native.sql" "$out/native-runtime.sql"
    contract="$root/real-schema/avatar-storage-source-contract.json"
    python "$root/real-schema/check_native_mapping.py" "$out/native-runtime.sql" "$contract" "$root/real-schema/avatar-storage-native-mapping-contract.json"
    fixture="$root/real-schema/avatar_storage_source_fixture.sql"
    test_name=actual_avatar_storage_direct_final_rehearsal
elif [ "${4:-}" = --research-storage ]; then
    cp "$root/real-schema/research_storage_snapshot_native.sql" "$out/native-runtime.sql"
    contract="$root/real-schema/research-storage-source-contract.json"
    python "$root/real-schema/check_native_mapping.py" "$out/native-runtime.sql" "$contract" "$root/real-schema/research-storage-native-mapping-contract.json"
    fixture="$root/real-schema/research_storage_source_fixture.sql"
    test_name=actual_research_storage_direct_final_rehearsal
elif [ "${4:-}" = --report-delivery-v2 ]; then
    PYTHONDONTWRITEBYTECODE=1 python "$root/real-schema/prepare_report_delivery_v2.py" "${ANATASE_REPORT_DELIVERY_SOURCE_REPO:-$runtime}" "$out"
    cmp "$out/native-runtime.sql" "$root/real-schema/moderation_reports_v2_native.sql"
    contract="$out/report-v2-source-contract.json"
    python "$root/real-schema/check_native_mapping.py" "$out/native-runtime.sql" "$contract" "$out/report-v2-native-mapping-contract.json"
    fixture="$out/report-v2-source-fixture.sql"
    test_name=actual_report_delivery_v2_direct_final_rehearsal
elif [ "${4:-}" = --moderation-reports ]; then
    cp "$root/real-schema/moderation_reports_snapshot_native.sql" "$out/native-runtime.sql"
    contract="$root/real-schema/moderation-reports-source-contract.json"
    python "$root/real-schema/check_native_mapping.py" "$out/native-runtime.sql" "$contract" "$root/real-schema/moderation-reports-native-mapping-contract.json"
    fixture="$root/real-schema/moderation_reports_source_fixture.sql"
    test_name=actual_moderation_reports_storage_direct_final_rehearsal
elif [ "${4:-}" = --core-identity ]; then
    cp "$root/real-schema/core_identity_snapshot_native.sql" "$out/native-runtime.sql"
    contract="$root/real-schema/core-identity-source-contract.json"
    python "$root/real-schema/check_native_mapping.py" "$out/native-runtime.sql" "$contract" "$root/real-schema/core-identity-native-mapping-contract.json"
    fixture="$root/real-schema/core_identity_source_fixture.sql"
    test_name=actual_core_identity_storage_direct_final_rehearsal
elif [ "${4:-}" = --combined-qr-gemma2 ]; then
    python "$root/real-schema/extract_combined_archive_ddl.py" "$runtime" "$out/native-runtime.sql"
    python "$root/real-schema/check_url_runtime_ddl.py" "$runtime"
    python "$root/real-schema/check_qr_gemma2_runtime_ddl.py" "${ANATASE_QR_GEMMA2_SOURCE_REPO:-$runtime}"
    cat "$root/real-schema/combined_url_additional_native.sql" "$root/real-schema/combined_qr_gemma2_additional_native.sql" >> "$out/native-runtime.sql"
    contract="$root/real-schema/combined-qr-gemma2-source-contract.json"
    python "$root/real-schema/check_native_mapping.py" "$out/native-runtime.sql" "$contract" "$root/real-schema/combined-qr-gemma2-native-mapping-contract.json"
    fixture="$root/real-schema/combined_qr_gemma2_source_fixture.sql"
    test_name=actual_combined_qr_gemma2_native_direct_final_rehearsal
elif [ "${4:-}" = --ask-storage ]; then
    cp "$root/real-schema/ask_storage_snapshot_native.sql" "$out/native-runtime.sql"
    contract="$root/real-schema/ask-storage-source-contract.json"
    python "$root/real-schema/check_native_mapping.py" "$out/native-runtime.sql" "$contract" "$root/real-schema/ask-storage-native-mapping-contract.json"
    fixture="$root/real-schema/ask_storage_source_fixture.sql"
    test_name=actual_ask_storage_direct_final_rehearsal
elif [ "${4:-}" = --combined-url ]; then
    python "$root/real-schema/extract_combined_archive_ddl.py" "$runtime" "$out/native-runtime.sql"
    python "$root/real-schema/check_url_runtime_ddl.py" "$runtime"
    cat "$root/real-schema/combined_url_additional_native.sql" >> "$out/native-runtime.sql"
    contract="$root/real-schema/combined-url-source-contract.json"
    python "$root/real-schema/check_native_mapping.py" "$out/native-runtime.sql" "$contract" "$root/real-schema/combined-url-native-mapping-contract.json"
    fixture="$root/real-schema/combined_url_source_fixture.sql"
    test_name=actual_combined_url_native_direct_final_rehearsal
elif [ "${4:-}" = --combined-decision-avatar-review ]; then
    python "$root/real-schema/extract_combined_archive_ddl.py" "$runtime" "$out/native-runtime.sql"
    cat "$root/real-schema/audit_action_snapshot_native.sql" "$root/real-schema/spam_label_snapshot_native.sql" "$root/real-schema/combined_decision_avatar_review_additional_native.sql" >> "$out/native-runtime.sql"
    contract="$root/real-schema/combined-decision-avatar-review-source-contract.json"
    python "$root/real-schema/check_native_mapping.py" "$out/native-runtime.sql" "$contract" "$root/real-schema/combined-decision-avatar-review-native-mapping-contract.json"
    fixture="$root/real-schema/combined_decision_avatar_review_source_fixture.sql"
    test_name=actual_combined_decision_avatar_review_storage_direct_final_rehearsal
elif [ "${4:-}" = --combined-decision ]; then
    python "$root/real-schema/extract_combined_archive_ddl.py" "$runtime" "$out/native-runtime.sql"
    cat "$root/real-schema/audit_action_snapshot_native.sql" "$root/real-schema/spam_label_snapshot_native.sql" >> "$out/native-runtime.sql"
    contract="$root/real-schema/combined-decision-source-contract.json"
    python "$root/real-schema/check_native_mapping.py" "$out/native-runtime.sql" "$contract" "$root/real-schema/combined-decision-native-mapping-contract.json"
    fixture="$root/real-schema/combined_decision_extra_fixture.sql"
    test_name=actual_combined_decision_storage_direct_final_rehearsal
elif [ "${4:-}" = --audit-action ]; then
    cp "$root/real-schema/audit_action_snapshot_native.sql" "$out/native-runtime.sql"
    contract="$root/real-schema/audit-action-source-contract.json"
    python "$root/real-schema/check_native_mapping.py" "$out/native-runtime.sql" "$contract" "$root/real-schema/audit-action-native-mapping-contract.json"
    fixture="$root/real-schema/audit_action_source_fixture.sql"
    test_name=actual_audit_action_storage_direct_final_rehearsal
elif [ "${4:-}" = --spam-label ]; then
    cp "$root/real-schema/spam_label_snapshot_native.sql" "$out/native-runtime.sql"
    contract="$root/real-schema/spam-label-source-contract.json"
    python "$root/real-schema/check_native_mapping.py" "$out/native-runtime.sql" "$contract" "$root/real-schema/spam-label-native-mapping-contract.json"
    fixture="$root/real-schema/spam_label_source_fixture.sql"
    test_name=actual_spam_label_native_direct_final_rehearsal
elif [ "${4:-}" = --derived-storage ]; then
    cp "$root/real-schema/derived_snapshot_native.sql" "$out/native-runtime.sql"
    contract="$root/real-schema/derived-source-contract.json"
    python "$root/real-schema/check_native_mapping.py" "$out/native-runtime.sql" "$contract" "$root/real-schema/derived-native-mapping-contract.json"
    fixture="$root/real-schema/derived_source_fixture.sql"
    test_name=actual_derived_archive_storage_direct_final_rehearsal
elif [ "${4:-}" = --combined-archive ]; then
    python "$root/real-schema/extract_combined_archive_ddl.py" "$runtime" "$out/native-runtime.sql"
    contract="$root/real-schema/combined-archive-source-contract.json"
    python "$root/real-schema/check_native_mapping.py" "$out/native-runtime.sql" "$contract" "$root/real-schema/combined-archive-native-mapping-contract.json"
    fixture="$root/real-schema/combined_archive_typed_pending_fixture.sql"
    test_name=actual_combined_archive_native_direct_final_rehearsal
else
    python "$root/real-schema/extract_runtime_ddl.py" "$runtime" "$out/native-runtime.sql"
    contract="$root/real-schema/source-contract.json"
    python "$root/real-schema/check_native_mapping.py" "$out/native-runtime.sql"
    fixture="$root/real-schema/source_fixture.sql"
    test_name=actual_migrated_schema_native_direct_final_rehearsal
fi
container=""
socketdir=""
cleanup(){
    if [ -n "$container" ]; then
        if [ -n "$socketdir" ]; then podman stop "$container" >/dev/null 2>&1 || true; fi
        podman rm --force "$container" >/dev/null 2>&1 || true
    fi
    if [ -n "$socketdir" ]; then rmdir "$socketdir" 2>/dev/null || true; fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
ready_host=127.0.0.1
if [ "${4:-}" = --cursed-terminal-legacy ]; then
    # The new source lane needs no network. Share only a disposable socket
    # directory inside its owner-private result root. Both PG and migrator
    # run network-none, no published port, no external transport.
    socketdir="$(mktemp -d "$out/pg-socket.XXXXXX")"
    # Leave room for .s.PGSQL.5432 in AF_UNIX's host path length.
    test "${#socketdir}" -le 80
    chmod 0777 "$socketdir"
    container="$(podman run --pull=never --detach --network=none --volume "$socketdir:/var/run/postgresql:z"         --env POSTGRES_DB=anatase_real_schema --env POSTGRES_USER=postgres         --env POSTGRES_PASSWORD=synthetic-local-only --env "POSTGRES_INITDB_ARGS=--locale-provider=libc --lc-collate=en_US.utf8 --lc-ctype=en_US.utf8 --encoding=UTF8" "$pg_image" -c listen_addresses='')"
    printf '%s\n' "$container" > "$out/source-container-id.txt"
    podman inspect --format '{{.HostConfig.NetworkMode}}' "$container" > "$out/source-network-mode.txt"
    test "$(cat "$out/source-network-mode.txt")" = none
    test -z "$(podman port "$container")"
    ready_host=/var/run/postgresql
else
    container="$(podman run --pull=never --detach --publish 127.0.0.1::5432     --env POSTGRES_DB=anatase_real_schema --env POSTGRES_USER=postgres     --env POSTGRES_PASSWORD=synthetic-local-only --env "POSTGRES_INITDB_ARGS=--locale-provider=libc --lc-collate=en_US.utf8 --lc-ctype=en_US.utf8 --encoding=UTF8" "$pg_image")"
    port="$(podman port "$container" 5432/tcp | cut -d: -f2)"
    case "$port" in ''|*[!0-9]*) echo "Expected unique local port" >&2; exit 1;; esac
fi
for _ in $(seq 1 60); do
    if podman exec "$container" pg_isready -h "$ready_host" -U postgres -d anatase_real_schema >/dev/null 2>&1; then
        if [ -z "$socketdir" ]; then ready=1; break; fi
        # The entrypoint temporarily starts PG before its final startup;
        # wait for completed init and the actual host Unix socket as well.
        if podman logs "$container" 2>&1 | grep -q 'PostgreSQL init process complete; ready for start up' && [ -S "$socketdir/.s.PGSQL.5432" ]; then
            ready=1; break
        fi
    fi
    sleep 1
done
test "${ready:-0}" = 1
# Capture actual disposable-source engine/locale, not inferred container tag.
# Compare the major/minor before fixtures or source catalog certification.
podman exec -i "$container" psql --no-psqlrc -qAt -v ON_ERROR_STOP=1 -U postgres -d anatase_real_schema > "$out/source-engine.json" <<'SQL'
SELECT jsonb_build_object('server_version',current_setting('server_version'),
    'server_version_num',current_setting('server_version_num'),'version',version(),
    'encoding',pg_encoding_to_char(encoding),'datcollate',datcollate,'datctype',datctype,
    'datlocprovider',datlocprovider,'datcollversion',datcollversion)
FROM pg_database WHERE datname=current_database();
SQL
python - "$out/source-engine.json" <<'PYCODE'
import json,sys
engine=json.load(open(sys.argv[1]))
expected={
    "server_version_num":"160014","encoding":"UTF8","datcollate":"en_US.utf8",
    "datctype":"en_US.utf8","datlocprovider":"c","datcollversion":"2.36",
}
for k,v in expected.items():
    if engine.get(k)!=v:
        raise SystemExit(f"disposable migration PostgreSQL source-compatibility drift: {k}={engine.get(k)!r}, expected {v!r}")
print("source_engine="+json.dumps(engine,sort_keys=True))
PYCODE
podman exec "$container" getconf GNU_LIBC_VERSION > "$out/source-libc.txt"
test "$(cat "$out/source-libc.txt")" = "glibc 2.36"
podman exec "$container" dpkg-query -W -f='${Version}' libc6 > "$out/source-libc-package.txt"
# Package patch revision is recorded rather than guessed. A difference
# requires explicit acknowledgement before a source-locale differential.
if [ "$(cat "$out/source-libc-package.txt")" != "2.36-9+deb12u13" ]; then
    echo "NOTE: local glibc package differs from production 2.36-9+deb12u13; see source-libc-package.txt" >&2
fi
podman image inspect "$pg_image" --format '{{.Digest}}' > "$out/source-image-digest.txt"
if [ "${4:-}" = --combined-ask-dispatch ] || [ "${4:-}" = --ask-delivery-v2 ]; then
    podman exec -i "$container" psql --no-psqlrc -qAt -v ON_ERROR_STOP=1 -U postgres -d anatase_real_schema > "$out/source-lexical-identity.json" <<'SQL'
SELECT jsonb_build_object('server_version_num',current_setting('server_version_num')::integer,
 'server_encoding',current_setting('server_encoding'),'provider',datlocprovider,'collate',datcollate,'ctype',datctype,
 'collation_version',datcollversion,'actual_collation_version',pg_database_collation_actual_version(oid))
FROM pg_database WHERE datname=current_database();
SQL
fi
if [ "${4:-}" = --cursed-terminal-legacy ]; then
    for migration_arg in apply check; do
        args=()
        if [ "$migration_arg" = check ]; then args+=(--check); fi
        podman run --pull=never --rm --network=none --volume "$socketdir:/var/run/postgresql:z"             -e 'DATABASE_URL=postgres://postgres:synthetic-local-only@localhost/anatase_real_schema?host=/var/run/postgresql&sslmode=disable'             -e ANATASE_EXPECTED_DATABASE=anatase_real_schema             --entrypoint /usr/local/bin/migrate "$image" "${args[@]}"
    done
else
    podman run --pull=never --rm --network="container:$container"     -e DATABASE_URL=postgres://postgres:synthetic-local-only@127.0.0.1:5432/anatase_real_schema     -e ANATASE_EXPECTED_DATABASE=anatase_real_schema     --entrypoint /usr/local/bin/migrate "$image"
    podman run --pull=never --rm --network="container:$container"     -e DATABASE_URL=postgres://postgres:synthetic-local-only@127.0.0.1:5432/anatase_real_schema     -e ANATASE_EXPECTED_DATABASE=anatase_real_schema     --entrypoint /usr/local/bin/migrate "$image" --check
fi
podman exec -i "$container" psql --no-psqlrc -qAt -v ON_ERROR_STOP=1 -U postgres -d anatase_real_schema > "$out/source-extensions.json" <<'SQL'
SELECT coalesce(jsonb_object_agg(extname,extversion),'{}'::jsonb) FROM pg_extension;
SQL
if [ "${4:-}" = --voice-v2 ]; then
    # Base migration journal checked above; exact fixture rows represent
    # stopped legacy workers. Apply pinned source-v2 SQL before catalog.
    podman exec -i "$container" psql --no-psqlrc -v ON_ERROR_STOP=1 -U postgres -d anatase_real_schema < "$fixture"
    podman exec -i "$container" psql --no-psqlrc -v ON_ERROR_STOP=1 -U postgres -d anatase_real_schema < "$out/incremental-source.sql"
fi
if [ "${4:-}" = --unified-data ] || [ "${4:-}" = --combined-ask-dispatch ] || [ "${4:-}" = --gemma2-v2-selected ] || [ "${4:-}" = --gemma2-v2-unified ] || [ "${4:-}" = --ask-delivery-v2 ] || [ "${4:-}" = --report-delivery-v2 ] || [ "${4:-}" = --unified-composite-v2 ] || { [ "${4:-}" = --unified-composite-voice-v3 ] || [[ "${4:-}" == --cursed-empty-rag || "${4:-}" == --cursed-terminal-legacy ]]; }; then
    # Frozen synthetic fixture includes the explicitly pinned voice-v2 SQL;
    # baseline migrator --check above was before this manual source upgrade.
    podman exec -i "$container" psql --no-psqlrc -v ON_ERROR_STOP=1 -U postgres -d anatase_real_schema < "$fixture"
fi
git -C "$runtime" show 01ad64b3459c9110c076c3ce20fc836f05bc6e56:scripts/turso-source-catalog.sql > "$out/source-catalog.sql"
podman exec -i "$container" psql --no-psqlrc -qAt -v ON_ERROR_STOP=1 -U postgres -d anatase_real_schema < "$out/source-catalog.sql" > "$out/source-catalog.json"
python "$root/real-schema/check_source_contract.py" "$out/source-catalog.json" "$contract"
if [ "${4:-}" = --unified-data ] || [ "${4:-}" = --gemma2-v2-unified ] || [ "${4:-}" = --unified-composite-v2 ] || { [ "${4:-}" = --unified-composite-voice-v3 ] || [[ "${4:-}" == --cursed-empty-rag || "${4:-}" == --cursed-terminal-legacy ]]; }; then
    podman exec -i "$container" psql --no-psqlrc -qAt -v ON_ERROR_STOP=1 -U postgres -d anatase_real_schema < "$root/real-schema/combined_decision_triggers.sql" > "$out/source-triggers.json"
    podman exec -i "$container" psql --no-psqlrc -qAt -v ON_ERROR_STOP=1 -U postgres -d anatase_real_schema < "$root/real-schema/moderation_reports_triggers.sql" > "$out/source-review-triggers.json"
    podman exec -i "$container" psql --no-psqlrc -qAt -v ON_ERROR_STOP=1 -U postgres -d anatase_real_schema < "$root/real-schema/unified_source_triggers.sql" > "$out/source-public-trigger-inventory.json"
    if { [ "${4:-}" = --unified-composite-voice-v3 ] || [[ "${4:-}" == --cursed-empty-rag || "${4:-}" == --cursed-terminal-legacy ]]; }; then
        python "$root/real-schema/check_unified_source_metadata.py" "$out/source-catalog.json" "$out/source-triggers.json" "$out/source-review-triggers.json" --full-trigger-catalog "$out/source-public-trigger-inventory.json" --composite-voice-v3-source-contract "$contract"
    elif [ "${4:-}" = --unified-composite-v2 ]; then
        python "$root/real-schema/check_unified_source_metadata.py" "$out/source-catalog.json" "$out/source-triggers.json" "$out/source-review-triggers.json" --full-trigger-catalog "$out/source-public-trigger-inventory.json" --composite-v2-source-contract "$contract"
    elif [ "${4:-}" = --gemma2-v2-unified ]; then
        python "$root/real-schema/check_unified_source_metadata.py" "$out/source-catalog.json" "$out/source-triggers.json" "$out/source-review-triggers.json" --full-trigger-catalog "$out/source-public-trigger-inventory.json" --gemma2-v2-source-contract "$contract"
    else
        python "$root/real-schema/check_unified_source_metadata.py" "$out/source-catalog.json" "$out/source-triggers.json" "$out/source-review-triggers.json" --full-trigger-catalog "$out/source-public-trigger-inventory.json"
    fi
    podman exec -i "$container" psql --no-psqlrc -qAt -v ON_ERROR_STOP=1 -U postgres -d anatase_real_schema < "$root/real-schema/unified_source_scope_metadata.sql" > "$out/source-private-scope-metadata.json"
    podman exec -i "$container" psql --no-psqlrc -qAt -v ON_ERROR_STOP=1 -U postgres -d anatase_real_schema < "$root/real-schema/source_journal_provenance.sql" > "$out/source-journal-provenance.json"
    # Baseline journal remains source provenance; voice incremental artifact
    # is pinned separately. No fake journal insertion or restore attestation.
    PYTHONPATH="$root/real-schema" PYTHONDONTWRITEBYTECODE=1 python -c 'from verify_source_provenance import journal;import json,sys;print(json.dumps(journal(sys.argv[1]),sort_keys=True))' "$out/source-journal-provenance.json" > "$out/source-journal-evidence.json"
fi
if [ "${4:-}" = --decision ]; then python "$root/real-schema/check_decision_reverse_fk.py" "$out/source-catalog.json"; fi
if [ "${4:-}" = --first-comment ]; then python "$root/real-schema/check_decision_reverse_fk.py" "$out/source-catalog.json" "$contract" "$root/real-schema/first-comment-reverse-fk-contract.json"; fi
if [ "${4:-}" = --manual-moderation ]; then python "$root/real-schema/check_decision_reverse_fk.py" "$out/source-catalog.json" "$contract" "$root/real-schema/manual-moderation-reverse-fk-contract.json"; fi
if [ "${4:-}" = --avatar-storage ]; then
    python "$root/real-schema/check_decision_reverse_fk.py" "$out/source-catalog.json" "$contract" "$root/real-schema/avatar-storage-reverse-fk-contract.json"
fi
if [ "${4:-}" = --research-storage ]; then
    python "$root/real-schema/check_decision_reverse_fk.py" "$out/source-catalog.json" "$contract" "$root/real-schema/research-storage-reverse-fk-contract.json"
fi
if [ "${4:-}" = --moderation-reports ] || [ "${4:-}" = --report-delivery-v2 ]; then
    python "$root/real-schema/check_decision_reverse_fk.py" "$out/source-catalog.json" "$contract" "$root/real-schema/moderation-reports-reverse-fk-contract.json"
    podman exec -i "$container" psql --no-psqlrc -qAt -v ON_ERROR_STOP=1 -U postgres -d anatase_real_schema < "$root/real-schema/moderation_reports_triggers.sql" > "$out/source-triggers.json"
    python "$root/real-schema/check_decision_trigger_contract.py" "$out/source-triggers.json" "$root/real-schema/moderation-reports-trigger-contract.json"
fi
if [ "${4:-}" = --core-identity ]; then
    python "$root/real-schema/check_decision_reverse_fk.py" "$out/source-catalog.json" "$contract" "$root/real-schema/core-identity-reverse-fk-contract.json"
fi
if [ "${4:-}" = --combined-qr-gemma2 ]; then
    python "$root/real-schema/check_decision_reverse_fk.py" "$out/source-catalog.json" "$contract" "$root/real-schema/combined-qr-gemma2-reverse-fk-contract.json"
fi
if [ "${4:-}" = --ask-storage ]; then
    python "$root/real-schema/check_decision_reverse_fk.py" "$out/source-catalog.json" "$contract" "$root/real-schema/ask-storage-reverse-fk-contract.json"
fi
if [ "${4:-}" = --combined-url ]; then
    python "$root/real-schema/check_decision_reverse_fk.py" "$out/source-catalog.json" "$contract" "$root/real-schema/combined-url-reverse-fk-contract.json"
fi
if [ "${4:-}" = --combined-decision-avatar-review ]; then
    python "$root/real-schema/check_decision_reverse_fk.py" "$out/source-catalog.json" "$contract" "$root/real-schema/combined-decision-avatar-review-reverse-fk-contract.json"
    podman exec -i "$container" psql --no-psqlrc -qAt -v ON_ERROR_STOP=1 -U postgres -d anatase_real_schema < "$root/real-schema/combined_decision_triggers.sql" > "$out/source-triggers.json"
    python "$root/real-schema/check_decision_trigger_contract.py" "$out/source-triggers.json" "$root/real-schema/combined-decision-trigger-contract.json"
    podman exec -i "$container" psql --no-psqlrc -qAt -v ON_ERROR_STOP=1 -U postgres -d anatase_real_schema < "$root/real-schema/moderation_reports_triggers.sql" > "$out/source-review-triggers.json"
    python "$root/real-schema/check_decision_trigger_contract.py" "$out/source-review-triggers.json" "$root/real-schema/moderation-reports-trigger-contract.json"
fi
if [ "${4:-}" = --combined-decision ]; then
    python "$root/real-schema/check_decision_reverse_fk.py" "$out/source-catalog.json" "$contract" "$root/real-schema/combined-decision-reverse-fk-contract.json"
    podman exec -i "$container" psql --no-psqlrc -qAt -v ON_ERROR_STOP=1 -U postgres -d anatase_real_schema < "$root/real-schema/combined_decision_triggers.sql" > "$out/source-triggers.json"
    python "$root/real-schema/check_decision_trigger_contract.py" "$out/source-triggers.json" "$root/real-schema/combined-decision-trigger-contract.json"
fi
if [ "${4:-}" = --audit-action ]; then python "$root/real-schema/check_decision_reverse_fk.py" "$out/source-catalog.json" "$contract" "$root/real-schema/audit-action-reverse-fk-contract.json"; fi
if [ "${4:-}" = --spam-label ]; then python "$root/real-schema/check_decision_reverse_fk.py" "$out/source-catalog.json" "$contract" "$root/real-schema/spam-label-reverse-fk-contract.json"; fi
if [ "${4:-}" = --derived-storage ]; then python "$root/real-schema/check_decision_reverse_fk.py" "$out/source-catalog.json" "$contract" "$root/real-schema/derived-reverse-fk-contract.json"; fi
if [ "${4:-}" = --combined-archive ]; then python "$root/real-schema/check_decision_reverse_fk.py" "$out/source-catalog.json" "$contract" "$root/real-schema/combined-archive-reverse-fk-contract.json"; fi
if [ "${4:-}" = --catalog-only ]; then exit 0; fi
if [ "${4:-}" = --reaction ] || [ "${4:-}" = --membership ] || [ "${4:-}" = --combined-archive ] || [ "${4:-}" = --combined-decision ] || [ "${4:-}" = --combined-decision-avatar-review ] || [ "${4:-}" = --combined-url ] || [ "${4:-}" = --combined-qr-gemma2 ]; then
    # Reuse the already verified real identity/read-dependency fixture;
    # only its selected five relations will be exported by reaction test.
    podman exec -i "$container" psql --no-psqlrc -v ON_ERROR_STOP=1 -U postgres -d anatase_real_schema < "$root/real-schema/source_fixture.sql"
fi
if [ "${4:-}" = --combined-archive ] || [ "${4:-}" = --combined-decision ] || [ "${4:-}" = --combined-decision-avatar-review ] || [ "${4:-}" = --combined-url ] || [ "${4:-}" = --combined-qr-gemma2 ]; then
    podman exec -i "$container" psql --no-psqlrc -v ON_ERROR_STOP=1 -U postgres -d anatase_real_schema < "$root/real-schema/reaction_source_fixture.sql"
    podman exec -i "$container" psql --no-psqlrc -v ON_ERROR_STOP=1 -U postgres -d anatase_real_schema < "$root/real-schema/membership_source_fixture.sql"
fi
if [ "${4:-}" = --combined-qr-gemma2 ]; then
    podman exec -i "$container" psql --no-psqlrc -v ON_ERROR_STOP=1 -U postgres -d anatase_real_schema < "$root/real-schema/combined_archive_typed_pending_fixture.sql"
    podman exec -i "$container" psql --no-psqlrc -v ON_ERROR_STOP=1 -U postgres -d anatase_real_schema < "$root/real-schema/combined_url_source_fixture.sql"
fi
if [ "${4:-}" = --combined-url ]; then
    podman exec -i "$container" psql --no-psqlrc -v ON_ERROR_STOP=1 -U postgres -d anatase_real_schema < "$root/real-schema/combined_archive_typed_pending_fixture.sql"
fi
if [ "${4:-}" = --combined-decision ] || [ "${4:-}" = --combined-decision-avatar-review ]; then
    for extra in combined_archive_typed_pending_fixture.sql decision_source_fixture.sql audit_action_source_fixture.sql combined_decision_pre_label_fixture.sql spam_label_source_fixture.sql; do
        podman exec -i "$container" psql --no-psqlrc -v ON_ERROR_STOP=1 -U postgres -d anatase_real_schema < "$root/real-schema/$extra"
    done
fi
if [ "${4:-}" = --combined-decision-avatar-review ]; then
    # Same actual source database: finish the former 22-table synthetic
    # graph before adding review and avatar child facts. No duplicate parents.
    podman exec -i "$container" psql --no-psqlrc -v ON_ERROR_STOP=1 -U postgres -d anatase_real_schema < "$root/real-schema/combined_decision_extra_fixture.sql"
    podman exec -i "$container" psql --no-psqlrc -v ON_ERROR_STOP=1 -U postgres -d anatase_real_schema < "$root/real-schema/moderation_reports_source_fixture.sql"
fi
if [ "${4:-}" = --audit-action ]; then
    podman exec -i "$container" psql --no-psqlrc -v ON_ERROR_STOP=1 -U postgres -d anatase_real_schema < "$root/real-schema/decision_source_fixture.sql"
fi
if [ "${4:-}" = --research-storage ]; then
    podman exec -i "$container" psql --no-psqlrc -v ON_ERROR_STOP=1 -U postgres -d anatase_real_schema < "$root/real-schema/first_comment_source_fixture.sql"
fi
if [ "${4:-}" != --voice-v2 ] && [ "${4:-}" != --unified-data ] && [ "${4:-}" != --combined-ask-dispatch ] && [ "${4:-}" != --gemma2-v2-selected ] && [ "${4:-}" != --gemma2-v2-unified ] && [ "${4:-}" != --ask-delivery-v2 ] && [ "${4:-}" != --report-delivery-v2 ] && [ "${4:-}" != --unified-composite-v2 ] && [ "${4:-}" != --unified-composite-voice-v3 ] && [ "${4:-}" != --cursed-empty-rag ] && [ "${4:-}" != --cursed-terminal-legacy ]; then
    podman exec -i "$container" psql --no-psqlrc -v ON_ERROR_STOP=1 -U postgres -d anatase_real_schema < "$fixture"
fi
if [ "${4:-}" = --cursed-terminal-legacy ]; then
    export ANATASE_TURSO_A_TEST_DATABASE_URL="postgres://postgres:synthetic-local-only@localhost/anatase_real_schema?host=$socketdir&sslmode=disable"
else
    export ANATASE_TURSO_A_TEST_DATABASE_URL="postgres://postgres:synthetic-local-only@127.0.0.1:$port/anatase_real_schema?sslmode=disable"
fi
export ANATASE_REAL_SCHEMA_OUTPUT="$out"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-2}"
export RUSTUP_TOOLCHAIN="${RUSTUP_TOOLCHAIN:-stable}"
cd "$root"
cargo test --offline --locked --test local_pg_turso -- --ignored --exact "$test_name" --nocapture
