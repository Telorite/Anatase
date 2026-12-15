#!/usr/bin/env bash
# Generation-atomic install of prebuilt release binaries. Runs on
# the production host: binaries arrive in a staging dir, a complete
# generation directory is built under
# <instance>/target/generations/<id> (hardlinks where possible), and
# <instance>/target/release is flipped to it with one symlink rename,
# so the visible binary set is never mixed across releases and a
# running executable keeps its old inode. Rollback builds a
# generation from the verified backup and flips the same way. The
# durable journal records built/switched generations; generations
# beyond the newest three per instance are pruned after a switch.
set -euo pipefail

BINARIES=(
    tg_ai_bot_teloxide
    nedonews_mcp_http
    chat_db_mcp
    migrate
    provision_mcp_instance_scope
    generate_mcp_db_manifest
    validate_instance_config
    probe_new_user_audit
    spam_cascade
    spam_decision
    retry_pending_comments
    reconcile_comment_delivery
    backfill_rich_messages
    backfill_post_history_embeddings
    backfill_audit_embeddings
    backfill_chat_embeddings
    import_telegram_export
    probe_ask_route
)

# Durable append-only rollout journal. It lives next to (not inside)
# the per-release backup directory so a partial-backup cleanup cannot
# erase the evidence of an interrupted install. Best effort by
# default (warn once at startup); an explicit NEDOBOT_RELEASE_JOURNAL
# override that cannot be created or written fails closed instead.
JOURNAL_FILE=""
journal() {
    [[ -n "$JOURNAL_FILE" ]] || return 0
    printf '%s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*" >> "$JOURNAL_FILE" 2>/dev/null || true
    sync "$JOURNAL_FILE" 2>/dev/null || true
}
init_journal() {
    local journal_dir explicit=""
    if [[ -n "${NEDOBOT_RELEASE_JOURNAL:-}" ]]; then
        explicit=1
        JOURNAL_FILE="$NEDOBOT_RELEASE_JOURNAL"
    else
        JOURNAL_FILE="${NEDOBOT_BACKUP_ROOT:-/var/backups/nedobot}/journal.log"
    fi
    journal_dir="$(dirname -- "$JOURNAL_FILE")"
    if ! install -d -m 0700 -- "$journal_dir" 2>/dev/null; then
        if [[ -n "$explicit" ]]; then
            echo "error: cannot create release journal directory $journal_dir" >&2
            return 1
        fi
        echo "warning: cannot create release journal directory $journal_dir; continuing without journal" >&2
        JOURNAL_FILE=""
        return 0
    fi
    if ! : >> "$JOURNAL_FILE" 2>/dev/null; then
        if [[ -n "$explicit" ]]; then
            echo "error: cannot write release journal $JOURNAL_FILE" >&2
            return 1
        fi
        echo "warning: cannot write release journal $JOURNAL_FILE; continuing without journal" >&2
        JOURNAL_FILE=""
        return 0
    fi
    chmod 0600 -- "$JOURNAL_FILE" 2>/dev/null || true
}

# Rollout-wide locking: the workflow's remote rollout script holds
# the flock for the whole preflight/install/restart/health/rollback
# sequence and exports NEDOBOT_RELEASE_LOCK_HELD=1; the installer
# then must not re-acquire (a fresh open would block on itself).
acquire_release_lock() {
    local lock_path="${1:?missing lock path}"
    if [[ "${NEDOBOT_RELEASE_LOCK_HELD:-}" == 1 ]]; then
        journal "lock already held by rollout caller"
        return 0
    fi
    exec 9>"$lock_path"
    flock 9
}

# Install src over dest, preserving a differing current dest next to
# it as <dest>.pre-rollback.<timestamp> so operator edits made after
# the backup are not silently clobbered by a rollback.
preserve_and_install() {
    local source="${1:?missing source}"
    local destination="${2:?missing destination}"
    if [[ -f "$destination" ]] && ! cmp --silent -- "$source" "$destination"; then
        local preserved="${destination}.pre-rollback.$(date -u +%Y%m%dT%H%M%S.%N)"
        cp -p -- "$destination" "$preserved"
        journal "preserved current file before rollback install: $preserved"
        echo "preserved current $destination as $preserved"
    fi
    mv -f -- "$source" "$destination"
}

link_or_copy() {
    local source="${1:?missing source}"
    local destination="${2:?missing destination}"

    # Release stage, /opt and /var/backups normally share a filesystem on VPS.
    # A hard link avoids a second copy of large binaries; atomic rename below
    # leaves the old inode intact for rollback. Fall back across filesystems.
    if [[ -f "$source" && ! -L "$source" ]] \
        && ln -- "$source" "$destination" 2>/dev/null; then
        return
    fi
    cp -pL -- "$source" "$destination"
}

# --- Generation-atomic install -------------------------------------
# Each install builds a complete generation directory under
# <instance>/target/generations/<id> and then flips the
# <instance>/target/release symlink to it with a single rename, so
# the visible binary set is never a mix of two releases. Interruption
# before the flip leaves the previous generation live; the journal
# records every built/switched generation. The first install on a
# legacy (real-directory) layout captures the current files into a
# legacy generation and moves the old directory aside intact.
declare -a NEW_GENS=() SWITCHED_GENS=()
BUILD_GEN=""

in_binaries() {
    local needle="$1" binary
    for binary in "${BINARIES[@]}"; do
        [[ "$binary" == "$needle" ]] && return 0
    done
    return 1
}

copy_extras() {
    # Preserve non-shipped top-level entries of the current dest in
    # the new generation (they vanish from view otherwise).
    local dest_dir="${1:?missing dest}" gen_dir="${2:?missing gen}" entry base
    for entry in "$dest_dir"/*; do
        [[ -e "$entry" || -L "$entry" ]] || continue
        base="$(basename -- "$entry")"
        [[ "$base" == .release.* || "$base" == .rollback.* ]] && continue
        in_binaries "$base" && continue
        if [[ -d "$entry" && ! -L "$entry" ]]; then
            cp -a -- "$entry" "$gen_dir/$base"
        else
            link_or_copy "$entry" "$gen_dir/$base"
        fi
    done
}

ensure_generation_layout() {
    local dest_dir="${1:?missing dest}"
    local target_dir gen_root ts legacy aside entry base
    target_dir="$(dirname -- "$dest_dir")"
    gen_root="$target_dir/generations"
    install -d -- "$gen_root"
    if [[ -L "$dest_dir" && -d "$dest_dir" ]]; then
        return 0
    fi
    if [[ ! -e "$dest_dir" || -L "$dest_dir" ]]; then
        # Recovery from an interruption between moving the legacy
        # directory aside and creating the symlink (missing or
        # dangling dest): re-link to the captured legacy generation
        # instead of failing forever.
        local aside legacy_name
        aside="$(ls -1dt -- "$target_dir"/release.pre-generations-* 2>/dev/null | head -n 1)"
        if [[ -n "$aside" ]]; then
            legacy_name="legacy-${aside##*release.pre-generations-}"
            if [[ -d "$gen_root/$legacy_name" ]]; then
                rm -f -- "$dest_dir"
                ln -s "generations/$legacy_name" "$dest_dir"
                SWITCHED_GENS+=("$gen_root/$legacy_name")
                journal "layout_recovered dest=$dest_dir legacy=$gen_root/$legacy_name aside=$aside"
                return 0
            fi
        fi
        echo "destination directory missing or dangling: $dest_dir" >&2
        return 1
    fi
    ts="$(date -u +%Y%m%dT%H%M%S)"
    legacy="$gen_root/legacy-$ts-$$"
    install -d -m 0755 -- "$legacy"
    NEW_GENS+=("$legacy")
    for entry in "$dest_dir"/*; do
        [[ -e "$entry" || -L "$entry" ]] || continue
        base="$(basename -- "$entry")"
        [[ "$base" == .release.* || "$base" == .rollback.* ]] && continue
        if [[ -d "$entry" && ! -L "$entry" ]]; then
            cp -a -- "$entry" "$legacy/$base"
        else
            link_or_copy "$entry" "$legacy/$base"
        fi
    done
    aside="$target_dir/release.pre-generations-$ts-$$"
    # Mark live BEFORE the mv/ln window so a TERM in between cannot
    # clean up the captured generation (ensure_layout recovers the
    # symlink from it on the next run).
    SWITCHED_GENS+=("$legacy")
    mv -- "$dest_dir" "$aside"
    ln -s "generations/$(basename -- "$legacy")" "$dest_dir"
    journal "layout_converted dest=$dest_dir legacy=$legacy aside=$aside"
}

build_generation() {
    # build_generation <dest_dir> <source_dir> <instance> <absent_file|->
    local dest_dir="${1:?missing dest}" source_dir="${2:?missing source}"
    local instance="${3:?missing instance}" absent_file="${4:--}"
    local gen_root gen_id gen binary
    ensure_generation_layout "$dest_dir"
    gen_root="$(dirname -- "$dest_dir")/generations"
    gen_id="$(date -u +%Y%m%dT%H%M%S)-$$-$RANDOM"
    gen="$gen_root/$gen_id"
    install -d -m 0755 -- "$gen"
    NEW_GENS+=("$gen")
    for binary in "${BINARIES[@]}"; do
        if [[ "$absent_file" != "-" && -f "$absent_file" ]] \
            && grep -Fxq "$instance/$binary" "$absent_file"; then
            continue
        fi
        test -x "$source_dir/$binary"
        link_or_copy "$source_dir/$binary" "$gen/$binary"
    done
    copy_extras "$dest_dir" "$gen"
    BUILD_GEN="$gen"
    journal "generation_built instance=$instance gen=$gen"
}

prune_generations() {
    local dest_dir="${1:?missing dest}" gen_root old current
    gen_root="$(dirname -- "$dest_dir")/generations"
    # Keep the live generation plus the newest two others (by mtime);
    # older ones are superseded and removable (running processes keep
    # their inodes). Hardlinked contents make retention cheap
    # regardless. The live target is excluded explicitly so mtime
    # ties can never prune the generation the symlink points to.
    current="$(basename -- "$(readlink "$dest_dir")")"
    while IFS= read -r old; do
        [[ -n "$old" ]] || continue
        [[ "$(basename -- "$old")" == "$current" ]] && continue
        if rm -rf -- "$old"; then
            journal "generation_pruned gen=$old"
        else
            journal "generation_prune_failed gen=$old"
        fi
    done < <(ls -1dt -- "$gen_root"/*/ 2>/dev/null | grep -v "/$current/$" | tail -n +3)
    # Keep only the newest pre-generations aside dir (manual recovery
    # asset); older ones have served their purpose once a later
    # generation is live and the journal holds the conversion record.
    local target_dir aside_old
    target_dir="$(dirname -- "$dest_dir")"
    while IFS= read -r aside_old; do
        [[ -n "$aside_old" ]] || continue
        if rm -rf -- "$aside_old"; then
            journal "pregenerations_aside_pruned aside=$aside_old"
        fi
    done < <(ls -1dt -- "$target_dir"/release.pre-generations-* 2>/dev/null | tail -n +2)
}

switch_generation() {
    # switch_generation <dest_dir> <gen_dir> <instance>
    local dest_dir="${1:?missing dest}" gen_dir="${2:?missing gen}" instance="${3:?missing instance}"
    local target_dir tmp_link
    target_dir="$(dirname -- "$dest_dir")"
    tmp_link="$target_dir/.release-link.$$"
    rm -f -- "$tmp_link"
    ln -s "generations/$(basename -- "$gen_dir")" "$tmp_link"
    # Register BEFORE the flip: a TERM delivered during mv must not
    # let cleanup delete the generation the symlink now points to.
    # A failed flip leaves an orphan generation that prune reclaims.
    SWITCHED_GENS+=("$gen_dir")
    if ! mv -Tf -- "$tmp_link" "$dest_dir"; then
        rm -f -- "$tmp_link"
        journal "generation_switch_failed instance=$instance gen=$gen_dir"
        return 1
    fi
    journal "generation_switched instance=$instance gen=$gen_dir"
    prune_generations "$dest_dir"
}

cleanup_new_generations() {
    local gen switched
    for gen in "${NEW_GENS[@]}"; do
        switched=0
        local kept
        for kept in "${SWITCHED_GENS[@]}"; do
            [[ "$kept" == "$gen" ]] && switched=1
        done
        if [[ "$switched" -eq 0 && -d "$gen" ]]; then
            journal "incomplete_generation_removed gen=$gen"
            rm -rf -- "$gen"
        fi
    done
}

if [[ "${1:-}" == --list-binaries ]]; then
    printf '%s\n' "${BINARIES[@]}"
    exit
fi

restore_release() {
    local backup="${1:?usage: install_release_binaries.sh --restore <verified-backup-dir>}"
    local release_root="${NEDOBOT_RELEASE_ROOT:-/opt}"
    local lock_path="${NEDOBOT_RELEASE_LOCK:-/var/lock/nedobot-release.lock}"
    local -a dest_dirs=(
        "$release_root/tg-ai-bot-teloxide/target/release"
        "$release_root/nedobot-pvo/target/release"
    )
    local -a temp_dirs=()

    init_journal
    journal "rollback_started backup=$backup"
    acquire_release_lock "$lock_path"
    NEW_GENS=()
    SWITCHED_GENS=()
    restore_trap_cleanup() {
        local status=$?
        journal "rollback_exit status=$status"
        cleanup_new_generations
        local temp_file
        for temp_file in ${temp_dirs[@]+"${temp_dirs[@]}"}; do rm -f -- "$temp_file"; done
    }
    trap restore_trap_cleanup EXIT
    trap 'exit 143' TERM INT
    (
        cd -- "$backup"
        sha256sum --strict --check --status SHA256SUMS
    )
    test -f "$backup/llm_profiles.toml"
    test -f "$backup/pvo-llm_profiles.toml"
    # Fail before touching any binary if the TOML restore target is absent.
    test -d "${NEDOBOT_CONFIG_ROOT:-/etc/tg-ai-bot}"
    # Build complete rollback generations first (absent-before-install
    # binaries are omitted), then flip each dest symlink atomically.
    local -a gen_dirs=()
    for dest_dir in "${dest_dirs[@]}"; do
        local instance="${dest_dir#"$release_root"/}"
        instance="${instance%%/*}"
        test -f "$backup/$instance/.env"
        # No test -d dest_dir here: build_generation's layout ensure
        # recovers a dest interrupted mid-conversion (aside+legacy).
        local absent_file="-"
        [[ -f "$backup/ABSENT" ]] && absent_file="$backup/ABSENT"
        build_generation "$dest_dir" "$backup/$instance" "$instance" "$absent_file"
        gen_dirs+=("$BUILD_GEN")
        journal "rollback generation built instance=$instance gen=$BUILD_GEN"
    done

    for index in "${!dest_dirs[@]}"; do
        local dest_dir="${dest_dirs[$index]}"
        local instance="${dest_dir#"$release_root"/}"
        instance="${instance%%/*}"
        switch_generation "$dest_dir" "${gen_dirs[$index]}" "$instance"
        local env_tmp
        env_tmp="$(mktemp "$release_root/$instance/.env.restore.XXXXXXXX")"
        temp_dirs+=("$env_tmp")
        cp -p -- "$backup/$instance/.env" "$env_tmp"
        preserve_and_install "$env_tmp" "$release_root/$instance/.env"
    done
    for temp_file in "${temp_dirs[@]}"; do rm -f -- "$temp_file"; done
    # TOML profiles are part of the verified backup: restore them too
    # (preserving differing current files), not just audit-check them.
    local config_root="${NEDOBOT_CONFIG_ROOT:-/etc/tg-ai-bot}"
    for profile in llm_profiles.toml pvo-llm_profiles.toml; do
        local profile_tmp
        profile_tmp="$(mktemp "$config_root/.profile.XXXXXXXX")"
        cp -p -- "$backup/$profile" "$profile_tmp"
        preserve_and_install "$profile_tmp" "$config_root/$profile"
        journal "rollback restored profile $profile"
    done
    journal "rollback_complete backup=$backup"
    echo "restored binaries and environment files from verified backup: $backup"
}

if [[ "${1:-}" == --restore ]]; then
    [[ "$#" -eq 2 ]] || { echo "usage: $0 --restore <verified-backup-dir>" >&2; exit 2; }
    restore_release "$2"
    exit
fi

STAGE_DIR="${1:?usage: install_release_binaries.sh <staged-artifact-dir> [--backup]}"
RELEASE_ROOT="${NEDOBOT_RELEASE_ROOT:-/opt}"
LOCK_PATH="${NEDOBOT_RELEASE_LOCK:-/var/lock/nedobot-release.lock}"
init_journal
journal "install_started stage=$STAGE_DIR backup_mode=${2:-none} release_root=$RELEASE_ROOT"
acquire_release_lock "$LOCK_PATH"
DEST_DIRS=(
    "$RELEASE_ROOT/tg-ai-bot-teloxide/target/release"
    "$RELEASE_ROOT/nedobot-pvo/target/release"
)

for binary in "${BINARIES[@]}"; do
    test -x "${STAGE_DIR}/${binary}" || { echo "missing executable: $binary" >&2; exit 1; }
done
# Convert legacy layouts (and recover interrupted conversions)
# before the backup reads dest, so backup always reads through the
# generation symlink.
for dest_dir in "${DEST_DIRS[@]}"; do
    ensure_generation_layout "$dest_dir"
done
if [[ "${2:-}" == --backup ]]; then
    backup_root="${NEDOBOT_BACKUP_ROOT:-/var/backups/nedobot}"
    config_root="${NEDOBOT_CONFIG_ROOT:-/etc/tg-ai-bot}"
    umask 077
    install -d -m 0700 -- "$backup_root"
    backup="$(mktemp -d "$backup_root/release.XXXXXXXX")"
    backup_complete=false
    cleanup_partial_backup() {
        local status=$?
        journal "install_exit status=$status (backup phase)"
        if [[ -n "${backup:-}" && "$backup_complete" != true ]]; then
            journal "partial_backup_removed backup=$backup"
            rm -rf -- "$backup"
        fi
    }
    trap cleanup_partial_backup EXIT
    trap 'exit 143' TERM INT
    for profile in llm_profiles.toml pvo-llm_profiles.toml; do
        install -m 0600 -- "$config_root/$profile" "$backup/$profile"
        cmp --silent -- "$config_root/$profile" "$backup/$profile"
    done
    for dest_dir in "${DEST_DIRS[@]}"; do
        instance="${dest_dir#"$RELEASE_ROOT"/}"
        instance="${instance%%/*}"
        install -d -m 0700 -- "$backup/$instance"
        cp -pL -- "$RELEASE_ROOT/$instance/.env" "$backup/$instance/.env"
        cmp --silent -- "$RELEASE_ROOT/$instance/.env" "$backup/$instance/.env"
        test -x "$dest_dir/tg_ai_bot_teloxide"
        for binary in "${BINARIES[@]}"; do
            if [[ -e "$dest_dir/$binary" || -L "$dest_dir/$binary" ]]; then
                link_or_copy "$dest_dir/$binary" "$backup/$instance/$binary"
                cmp --silent -- "$dest_dir/$binary" "$backup/$instance/$binary"
            else
                printf '%s\n' "$instance/$binary" >> "$backup/ABSENT"
            fi
        done
    done
    (
        cd "$backup"
        find . -type f ! -name SHA256SUMS -print0 | sort -z | xargs -0 sha256sum > SHA256SUMS
        sha256sum --check --status SHA256SUMS
    )
    backup_complete=true
    trap - EXIT
    journal "backup_verified backup=$backup"
    echo "verified rollback backup: $backup"
fi
cleanup() {
    local status=$?
    journal "install_exit status=$status"
    cleanup_new_generations
}
trap cleanup EXIT
trap 'exit 143' TERM INT
# Build complete generations for both instances before the first
# flip, then switch each dest symlink atomically. An interruption
# before a flip leaves the previous generation live at the path.
NEW_GENS=()
SWITCHED_GENS=()
GEN_DIRS=()
for dest_dir in "${DEST_DIRS[@]}"; do
    instance="${dest_dir#"$RELEASE_ROOT"/}"
    instance="${instance%%/*}"
    build_generation "$dest_dir" "$STAGE_DIR" "$instance" "-"
    GEN_DIRS+=("$BUILD_GEN")
done
for index in "${!DEST_DIRS[@]}"; do
    instance="${DEST_DIRS[$index]#"$RELEASE_ROOT"/}"
    instance="${instance%%/*}"
    switch_generation "${DEST_DIRS[$index]}" "${GEN_DIRS[$index]}" "$instance"
done

if [[ "$RELEASE_ROOT" == /opt ]]; then
    for dest_dir in "${DEST_DIRS[@]}"; do
        runuser -u tg-ai-bot -- test -x "$dest_dir/tg_ai_bot_teloxide"
    done
fi
journal "installed_complete"
echo "installed to: ${DEST_DIRS[*]}: ${BINARIES[*]}"
