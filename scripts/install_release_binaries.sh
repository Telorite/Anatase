#!/usr/bin/env bash
# Per-file atomic install of prebuilt release binaries. Runs on the
# production host: binaries arrive in a staging dir, then each is
# swapped into /opt/tg-ai-bot-teloxide/target/release via temp file +
# rename, which is safe against the running executable (Linux
# ETXTBSY). The swap is per-file, not all-or-nothing across files or
# instances: an interruption mid-swap leaves mixed generations, the
# durable journal records exactly which swaps completed, and the
# verified backup is the rollback path.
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
    (
        cd -- "$backup"
        sha256sum --strict --check --status SHA256SUMS
    )
    test -f "$backup/llm_profiles.toml"
    test -f "$backup/pvo-llm_profiles.toml"
    # Fail before touching any binary if the TOML restore target is absent.
    test -d "${NEDOBOT_CONFIG_ROOT:-/etc/tg-ai-bot}"
    for dest_dir in "${dest_dirs[@]}"; do
        local instance="${dest_dir#"$release_root"/}"
        instance="${instance%%/*}"
        test -f "$backup/$instance/.env"
        test -d "$dest_dir"
        temp_dir="$(mktemp -d "$dest_dir/.rollback.XXXXXXXX")"
        temp_dirs+=("$temp_dir")
        for binary in "${BINARIES[@]}"; do
            if [[ -f "$backup/ABSENT" ]] \
                && grep -Fxq "$instance/$binary" "$backup/ABSENT"; then
                continue
            fi
            test -x "$backup/$instance/$binary"
            cp -p -- "$backup/$instance/$binary" "$temp_dir/$binary"
        done
        cp -p -- "$backup/$instance/.env" "$temp_dir/.env"
    done

    for index in "${!dest_dirs[@]}"; do
        local dest_dir="${dest_dirs[$index]}"
        local instance="${dest_dir#"$release_root"/}"
        instance="${instance%%/*}"
        local temp_dir="${temp_dirs[$index]}"
        for binary in "${BINARIES[@]}"; do
            if [[ -f "$backup/ABSENT" ]] \
                && grep -Fxq "$instance/$binary" "$backup/ABSENT"; then
                rm -f -- "$dest_dir/$binary"
                journal "rollback removed absent-before-install binary $instance/$binary"
            else
                mv -f -- "$temp_dir/$binary" "$dest_dir/$binary"
                journal "rollback restored binary $instance/$binary"
            fi
        done
        preserve_and_install "$temp_dir/.env" "$release_root/$instance/.env"
        rmdir -- "$temp_dir"
    done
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
TEMP_DIRS=()
cleanup() {
    local status=$?
    journal "install_exit status=$status"
    for temp_dir in "${TEMP_DIRS[@]}"; do rm -rf -- "$temp_dir"; done
}
trap cleanup EXIT
trap 'exit 143' TERM INT
# Все копии готовы до первой замены. Уникальная директория исключает
# совместную запись в inode исполняемого файла при конкурирующих installs.
for dest_dir in "${DEST_DIRS[@]}"; do
    test -d "$dest_dir"
    temp_dir="$(mktemp -d "$dest_dir/.release.XXXXXXXX")"
    TEMP_DIRS+=("$temp_dir")
    for binary in "${BINARIES[@]}"; do
        link_or_copy "${STAGE_DIR}/${binary}" "$temp_dir/$binary"
    done
    journal "staged instance=${dest_dir#"$RELEASE_ROOT"/} temp=$temp_dir"
done
for index in "${!DEST_DIRS[@]}"; do
    instance="${DEST_DIRS[$index]#"$RELEASE_ROOT"/}"
    instance="${instance%%/*}"
    for binary in "${BINARIES[@]}"; do
        mv -f "${TEMP_DIRS[$index]}/$binary" "${DEST_DIRS[$index]}/$binary"
        journal "swapped instance=$instance binary=$binary"
    done
    journal "swap_complete instance=$instance"
done

if [[ "$RELEASE_ROOT" == /opt ]]; then
    for dest_dir in "${DEST_DIRS[@]}"; do
        runuser -u tg-ai-bot -- test -x "$dest_dir/tg_ai_bot_teloxide"
    done
fi
journal "installed_complete"
echo "installed to: ${DEST_DIRS[*]}: ${BINARIES[*]}"
