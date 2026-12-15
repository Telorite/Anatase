#!/usr/bin/env python3
"""Synthetic two-database upgrade/rollback rehearsal (P0 #4).

For each of two scratch databases (A and B, different synthetic data):
  1. migrate at the previous binary (120f3cc, --prev-binary)
  2. insert synthetic rows (profiles/messages/voice jobs/intents)
  3. upgrade with the current binary (--current-binary)
  4. insert post-upgrade rows (incl. voice failure_count values)
  5. reconcile: pre-upgrade rows unchanged, new rows present
  6. rollback attempt with the previous binary (expected to refuse:
     the post-120f3cc additive migration is missing from its source)
  7. documented rollback procedure: delete exactly the
     post-prev journal rows (20261213170000, 20261215180000),
     previous binary then starts cleanly
  8. insert a rollback-era row at the previous schema
  9. re-upgrade to candidate; the additive migration re-applies and
     its backfill rewrites failure_count := attempts for in-flight
     voice jobs — the rehearsal asserts exactly those transformations
 10. final reconcile: journals ready (--check), indexes valid+ready,
     grants snapshot, row counts; pg_dump size/time as the
     restore-path space/RTO data point.

SQL runs through psql: $REHEARSAL_PSQL (shell-word prefix, e.g.
"podman exec -i tg-ai-bot-postgres-dev psql") or `psql` from PATH.
Connection settings come from PG* env vars plus REHEARSAL_PGPASSWORD
(default tg_ai_bot_dev, the local dev cluster). WARNING: databases
are confined only by name (rehearsal_a/rehearsal_b); pointing this at
a shared cluster will drop databases of those names without asking.
Binary provenance for the results payload: REHEARSAL_PREV_SHA,
REHEARSAL_CURRENT_SHA, REHEARSAL_BINARY_PROFILE (e.g. debug).
On failure the scratch databases are left in place for debugging
(a rerun drops and recreates them); on success they are dropped
unless --keep is passed.
"""
import json
import os
import shlex
import subprocess
import sys
import time

ADDITIVE_VERSION = 20261213170000
# Migrations present at HEAD but not at prev (120f3cc): the voice
# failure_count column and the update inbox table. Both additive.
POST_PREV_VERSIONS = (20261213170000, 20261215180000)
DATABASES = ("rehearsal_a", "rehearsal_b")
EXPECTED = {
    "rehearsal_a": {"instance": "rehearsal-a", "chat": -1002101, "user_base": 881100000},
    "rehearsal_b": {"instance": "rehearsal-b", "chat": -1002102, "user_base": 882200000},
}


def pg_env():
    env = dict(os.environ)
    env.setdefault("PGHOST", "127.0.0.1")
    env.setdefault("PGPORT", "5433")
    env.setdefault("PGUSER", "tg_ai_bot_dev")
    env["PGPASSWORD"] = os.environ.get("REHEARSAL_PGPASSWORD", "tg_ai_bot_dev")
    return env


def psql_prefix():
    raw = os.environ.get("REHEARSAL_PSQL")
    if raw:
        return shlex.split(raw)
    return ["psql"]


def sql(db, query):
    cmd = psql_prefix() + [
        "-XAt", "-v", "ON_ERROR_STOP=1", "-U", pg_env()["PGUSER"],
        "-d", db, "-c", query,
    ]
    result = subprocess.run(cmd, env=pg_env(), capture_output=True, text=True, timeout=120)
    if result.returncode != 0:
        raise RuntimeError(f"psql failed on {db}: {query[:120]}...\n{result.stderr}")
    return result.stdout.strip()


def sql_json(db, query):
    return json.loads(sql(db, f"select ({query})::text"))


def run_binary(binary, db, check_only=False, expect_ok=True):
    env = dict(pg_env())
    env["DATABASE_URL"] = (
        f"postgres://{env['PGUSER']}:{env['PGPASSWORD']}"
        f"@{env['PGHOST']}:{env['PGPORT']}/{db}"
    )
    cmd = [binary] + (["--check"] if check_only else [])
    started = time.monotonic()
    result = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=600)
    elapsed = round(time.monotonic() - started, 3)
    summary = (result.stdout + result.stderr).strip().splitlines()
    last = summary[-1] if summary else ""
    print(f"  {os.path.basename(binary)}{' --check' if check_only else ''} on {db}: "
          f"exit={result.returncode} {elapsed}s :: {last[:160]}")
    if expect_ok and result.returncode != 0:
        raise RuntimeError(f"{binary} failed on {db}:\n{result.stdout}\n{result.stderr}")
    return result, elapsed


COUNTS_SQL = """
select json_build_object(
  'profiles', (select count(*) from telegram_user_profiles),
  'messages', (select count(*) from telegram_messages),
  'voice_jobs', (select count(*) from voice_transcription_jobs),
  'intents', (select count(*) from telegram_profile_refresh_intents),
  'main_journal', (select count(*) from _sqlx_migrations),
  'main_journal_max', (select coalesce(max(version),0) from _sqlx_migrations),
  'has_additive', exists(select 1 from _sqlx_migrations where version = %d and success),
  'poll_journal', 0,
  'poll_journal_max', 0,
  'invalid_indexes', (select count(*) from pg_index where not indisvalid),
  'poll_index_ready', coalesce((select indisvalid and indisready from pg_index
      where indexrelid = to_regclass('public.telegram_poll_identity')
        and indrelid = to_regclass('public.telegram_messages')), false),
  'mcp_ro_grants', (select count(*) from information_schema.table_privileges
      where grantee = 'nedobot_mcp_ro'),
  'poll_views_exist', to_regclass('mcp_private.telegram_poll_status') is not null
      and to_regclass('mcp_public.telegram_poll_options') is not null,
  'poll_option_events', 0,
  'inbox_rows', 0,
  'db_bytes', pg_database_size(current_database())
)
""" % ADDITIVE_VERSION


def snapshot(db):
    data = sql_json(db, COUNTS_SQL.replace("\n", " "))
    # The poll journal only exists from the current binary onward
    # (120f3cc has no separate polls migrator); count it when present.
    exists = sql(db, "select to_regclass('public._anatase_poll_migrations') is not null")
    if exists == "t":
        data["poll_journal"] = int(sql(db, "select count(*) from _anatase_poll_migrations"))
        data["poll_journal_max"] = int(
            sql(db, "select coalesce(max(version),0) from _anatase_poll_migrations"))
    events = sql(db, "select to_regclass('public.telegram_poll_option_events') is not null")
    if events == "t":
        data["poll_option_events"] = int(
            sql(db, "select count(*) from telegram_poll_option_events"))
    inbox = sql(db, "select to_regclass('public.telegram_update_inbox') is not null")
    if inbox == "t":
        data["inbox_rows"] = int(sql(db, "select count(*) from telegram_update_inbox"))
    return data


def voice_rows(db, chat):
    text = sql(db, f"select coalesce(json_agg(json_build_object("
                   f"'message_id', message_id, 'status', status, 'attempts', attempts, "
                   f"'failure_count', failure_count) order by message_id)::text, '[]') "
                   f"from voice_transcription_jobs where chat_id = {chat}")
    return json.loads(text)


def insert_set1(db, cfg):
    u = cfg["user_base"]
    sql(db, "insert into telegram_user_profiles (telegram_user_id, first_name) values "
            f"({u+1}, 'Rehearsal A1'), ({u+2}, 'Rehearsal A2'), ({u+3}, 'Rehearsal A3')")
    sql(db, "insert into telegram_messages (chat_id, message_id, user_id, text) values "
            f"({cfg['chat']}, 101, {u+1}, 'synthetic pre-upgrade 1'), "
            f"({cfg['chat']}, 102, {u+2}, 'synthetic pre-upgrade 2'), "
            f"({cfg['chat']}, 103, {u+3}, 'synthetic pre-upgrade 3')")
    sql(db, "insert into voice_transcription_jobs (chat_id, message_id, user_id, file_id, media_kind, status, attempts) values "
            f"({cfg['chat']}, 101, {u+1}, 'file-a1', 'voice', 'pending', 2), "
            f"({cfg['chat']}, 102, {u+2}, 'file-a2', 'voice', 'sent', 1)")
    sql(db, "insert into telegram_profile_refresh_intents (instance_id, chat_id, telegram_user_id) values "
            f"('{cfg['instance']}', {cfg['chat']}, {u+1}), "
            f"('{cfg['instance']}', {cfg['chat']}, {u+2})")
    # Poll fixture: parent poll message + a poll_option_added service
    # message. The current binary's polls history replay (absent at
    # prev) must materialize the option event at upgrade time.
    chat = cfg["chat"]

    def json_literal(obj):
        return "'" + json.dumps(obj).replace("'", "''") + "'::jsonb"

    poll_parent = {"poll": {"id": "7770001", "question": "Rehearsal poll?",
                            "options": [{"persistent_id": "opt1", "text": "Yes"},
                                        {"persistent_id": "opt2", "text": "No"}],
                            "is_closed": False}}
    poll_service = {"poll_option_added": {
        "option_persistent_id": "opt3", "option_text": "Maybe",
        "option_text_entities": [],
        "poll_message": {"message_id": "401", "chat": {"id": chat},
                         "poll": {"id": "7770001"}}}}
    sql(db, "insert into telegram_messages (chat_id, message_id, user_id, text, raw_json) values "
            f"({chat}, 401, {u+1}, 'original poll text', {json_literal(poll_parent)})")
    sql(db, "insert into telegram_messages (chat_id, message_id, user_id, text, raw_json) values "
            f"({chat}, 402, {u+2}, 'service', {json_literal(poll_service)})")


def insert_set2(db, cfg):
    u = cfg["user_base"]
    # failure_count exists only post-upgrade.
    sql(db, "insert into telegram_user_profiles (telegram_user_id, first_name) values "
            f"({u+4}, 'Rehearsal post-upgrade')")
    sql(db, "insert into telegram_messages (chat_id, message_id, user_id, text) values "
            f"({cfg['chat']}, 201, {u+4}, 'synthetic post-upgrade')")
    sql(db, "insert into voice_transcription_jobs (chat_id, message_id, user_id, file_id, media_kind, status, attempts, failure_count) values "
            f"({cfg['chat']}, 201, {u+4}, 'file-b1', 'voice', 'pending', 5, 2), "
            f"({cfg['chat']}, 202, {u+4}, 'file-b2', 'voice', 'sent', 1, 7), "
            f"({cfg['chat']}, 203, {u+4}, 'file-b3', 'voice', 'retry_wait', 4, 9), "
            f"({cfg['chat']}, 204, {u+4}, 'file-b4', 'voice', 'delivery_unknown', 6, 8), "
            f"({cfg['chat']}, 205, {u+4}, 'file-b5', 'voice', 'failed', 3, 5)")
    sql(db, "insert into telegram_profile_refresh_intents (instance_id, chat_id, telegram_user_id) values "
            f"('{cfg['instance']}', {cfg['chat']}, {u+4})")


def insert_set3(db, cfg):
    # Rollback-era row at the previous schema (no failure_count ref).
    u = cfg["user_base"]
    sql(db, "insert into voice_transcription_jobs (chat_id, message_id, user_id, file_id, media_kind, status, attempts) values "
            f"({cfg['chat']}, 301, {u+1}, 'file-c1', 'voice', 'pending', 3)")


def assert_eq(actual, expected, label):
    if actual != expected:
        raise AssertionError(f"{label}: expected {expected!r}, got {actual!r}")
    print(f"  ok {label}")


def rehearsal(db, cfg, prev_binary, current_binary):
    print(f"== {db} (instance {cfg['instance']})")
    phases = {}
    sql("postgres", f"drop database if exists {db} with (force)")
    sql("postgres", f"create database {db}")
    _, phases["prev_migrate_empty_s"] = run_binary(prev_binary, db)
    insert_set1(db, cfg)
    before = snapshot(db)
    print(f"  after prev migrate + set1: {before}")

    _, phases["upgrade_s"] = run_binary(current_binary, db)
    upgraded = snapshot(db)
    assert_eq(upgraded["has_additive"], True, "additive migration applied on upgrade")
    insert_set2(db, cfg)
    rows = {r["message_id"]: r for r in voice_rows(db, cfg["chat"])}
    assert_eq(rows[101]["attempts"], 2, "set1 pending voice row preserved")
    assert_eq(rows[101]["failure_count"], 2, "set1 pending failure_count backfilled = attempts")
    assert_eq(rows[201]["failure_count"], 2, "set2 pending failure_count as inserted")
    assert_eq(rows[202]["failure_count"], 7, "set2 sent failure_count as inserted")
    # Poll history replay at upgrade materializes the option event and
    # rewrites the parent poll snapshot (previous text preserved).
    poll_events = sql(db, "select count(*) from telegram_poll_option_events "
                          f"where chat_id = {cfg['chat']} and message_id = 401 "
                          "and persistent_id = 'opt3'")
    assert_eq(poll_events, "1", "poll option event replayed at upgrade")
    poll_state = sql(db, "select (poll_options is not null)::text || ':' || "
                         "coalesce(poll_previous_text, '') || ':' || "
                         "(poll_delta_at is not null)::text "
                         f"from telegram_messages where chat_id = {cfg['chat']} and message_id = 401")
    assert_eq(poll_state, "true:original poll text:true", "poll parent snapshot updated, text preserved")
    # Content read-back (not just counts).
    assert_eq(sql(db, f"select first_name from telegram_user_profiles where telegram_user_id = {cfg['user_base']+1}"),
              "Rehearsal A1", "set1 profile content preserved")
    assert_eq(sql(db, f"select text from telegram_messages where chat_id = {cfg['chat']} and message_id = 201"),
              "synthetic post-upgrade", "set2 message content preserved")

    # Rollback attempt with the previous binary must refuse.
    result, _ = run_binary(prev_binary, db, expect_ok=False)
    assert_eq(result.returncode != 0, True, "prev binary refuses current schema")
    assert_eq(str(ADDITIVE_VERSION) in (result.stdout + result.stderr), True,
              "prev binary refusal names the additive version")

    # Documented rollback procedure.
    started = time.monotonic()
    for version in POST_PREV_VERSIONS:
        deleted = sql(db, f"delete from _sqlx_migrations where version = {version}")
        assert_eq(deleted, "DELETE 1", f"exactly the {version} journal row deleted")
    _, phases["rollback_prev_migrate_s"] = run_binary(prev_binary, db)
    rolled_back = snapshot(db)
    assert_eq(rolled_back["poll_journal"], 4, "poll journal untouched by prev binary")
    assert_eq(rolled_back["poll_option_events"], 1, "poll option event survives rollback")
    insert_set3(db, cfg)
    phases["rollback_procedure_total_s"] = round(time.monotonic() - started, 3)
    rows = {r["message_id"]: r for r in voice_rows(db, cfg["chat"])}
    assert_eq(rows[201]["failure_count"], 2, "prev migrate leaves failure_count untouched")
    assert_eq(rows[301]["failure_count"], 0, "rollback-era row gets default failure_count")

    # Re-upgrade to candidate: additive migration re-applies.
    _, phases["reupgrade_s"] = run_binary(current_binary, db)
    rows = {r["message_id"]: r for r in voice_rows(db, cfg["chat"])}
    # Backfill rewrites failure_count := attempts for in-flight rows.
    assert_eq(rows[101]["failure_count"], 2, "re-upgrade: set1 pending fc = attempts (unchanged)")
    assert_eq(rows[201]["failure_count"], 5, "re-upgrade: set2 pending fc rewritten to attempts")
    assert_eq(rows[301]["failure_count"], 3, "re-upgrade: set3 pending fc rewritten to attempts")
    assert_eq(rows[102]["failure_count"], 0, "re-upgrade: sent fc untouched (set1, never backfilled)")
    assert_eq(rows[202]["failure_count"], 7, "re-upgrade: sent fc untouched (set2)")
    assert_eq(rows[203]["failure_count"], 4, "re-upgrade: retry_wait fc rewritten to attempts")
    assert_eq(rows[204]["failure_count"], 8, "re-upgrade: delivery_unknown fc untouched")
    assert_eq(rows[205]["failure_count"], 5, "re-upgrade: failed fc untouched")

    run_binary(current_binary, db, check_only=True)
    final = snapshot(db)
    assert_eq(final["main_journal_max"], POST_PREV_VERSIONS[-1], "final main journal at newest version")
    assert_eq(final["invalid_indexes"], 0, "no invalid indexes at end")
    assert_eq(final["poll_index_ready"], True, "poll index valid+ready")
    assert_eq(final["profiles"], before["profiles"] + 1, "profiles: set1 + set2 profile")
    assert_eq(final["messages"], before["messages"] + 1, "messages: set1 + set2")
    assert_eq(final["voice_jobs"], before["voice_jobs"] + 6, "voice jobs: set1 + set2(5) + set3")
    assert_eq(final["intents"], before["intents"] + 1, "intents: set1 + set2")
    assert_eq(final["poll_option_events"], 1, "poll option event preserved end-to-end")
    assert_eq(final["mcp_ro_grants"], before["mcp_ro_grants"], "mcp_ro grant count unchanged")
    assert_eq(final["mcp_ro_grants"] > 0, True, "mcp_ro grants present")
    assert_eq(final["poll_views_exist"], True, "poll mcp views exist")
    counted = ("profiles", "messages", "voice_jobs", "intents")
    expected_total = sum(before[k] for k in counted) + 1 + 1 + 6 + 1
    rows_lost = expected_total - sum(final[k] for k in counted)
    restore = restore_phase(db, cfg, current_binary)
    print(f"  final: {final}")
    print(f"  phases: {phases}")
    print(f"  restore: {restore}")
    return {"database": db, "before_upgrade": before, "after_upgrade": upgraded,
            "final": final, "phases_s": phases, "restore": restore,
            "rows_lost_by_rollback_procedure": rows_lost}


def tool_cmd(name):
    prefix = psql_prefix()
    if "podman" in prefix:
        return prefix[:-1] + [name]
    return [name]


def pg_dump(db):
    # Under `podman exec` the host PG* env is not inherited; the dev
    # container's local socket trust auth is what makes this work.
    # With a native psql prefix, pg_env() above supplies credentials.
    cmd = tool_cmd("pg_dump") + ["-Fc", "-U", pg_env()["PGUSER"], "-d", db]
    started = time.monotonic()
    result = subprocess.run(cmd, env=pg_env(), capture_output=True, timeout=300)
    if result.returncode != 0:
        raise RuntimeError(f"pg_dump failed on {db}: {result.returncode}")
    return result.stdout, round(time.monotonic() - started, 3)


def pg_restore(db, dump_bytes):
    # Fresh empty database (created by caller) + pg_restore from stdin.
    cmd = tool_cmd("pg_restore") + ["-U", pg_env()["PGUSER"], "-d", db]
    started = time.monotonic()
    result = subprocess.run(cmd, env=pg_env(), input=dump_bytes,
                            capture_output=True, timeout=600)
    elapsed = round(time.monotonic() - started, 3)
    if result.returncode != 0:
        raise RuntimeError(
            f"pg_restore failed on {db} rc={result.returncode}: "
            f"{result.stderr.decode(errors='replace')[-2000:]}")
    return elapsed


def restore_phase(db, cfg, current_binary):
    """Dump the rehearsed DB, insert post-dump rows into the source,
    restore the dump into a scratch DB, and reconcile. The rows lost
    versus the source are exactly the post-dump inserts: that count
    is the measured RPO (in rows) of the restore path, and the
    restore wall time is its RTO data point on this synthetic size."""
    print(f"  restore phase for {db}...")
    dump_bytes_data, dump_s = pg_dump(db)
    at_dump = snapshot(db)
    u = cfg["user_base"]
    sql(db, "insert into telegram_user_profiles (telegram_user_id, first_name) values "
            f"({u+90}, 'Post-dump profile')")
    sql(db, "insert into telegram_messages (chat_id, message_id, user_id, text) values "
            f"({cfg['chat']}, 901, {u+90}, 'post-dump message')")
    sql(db, "insert into voice_transcription_jobs (chat_id, message_id, user_id, file_id, media_kind, status, attempts, failure_count) values "
            f"({cfg['chat']}, 901, {u+90}, 'file-post-dump', 'voice', 'sent', 2, 3)")
    sql(db, "insert into telegram_profile_refresh_intents (instance_id, chat_id, telegram_user_id) values "
            f"('{cfg['instance']}', {cfg['chat']}, {u+90})")
    sql(db, "insert into telegram_update_inbox (bot_id, update_id, kind, payload) values "
            f"(424242, {1700000000 + (u % 100000)}, 'message', '{{\"rehearsal\":\"post-dump\"}}'::jsonb)")
    current = snapshot(db)

    restore_db = f"{db}_restore"
    sql("postgres", f"drop database if exists {restore_db} with (force)")
    sql("postgres", f"create database {restore_db}")
    try:
        restore_s = pg_restore(restore_db, dump_bytes_data)
        restored = snapshot(restore_db)
        for key in ("profiles", "messages", "voice_jobs", "intents",
                    "inbox_rows", "main_journal", "poll_journal",
                    "poll_option_events", "mcp_ro_grants"):
            assert_eq(restored.get(key), at_dump.get(key),
                      f"restore: {key} matches dump-time source")
        lost = {k: current[k] - restored[k]
                for k in ("profiles", "messages", "voice_jobs", "intents", "inbox_rows")}
        assert_eq(lost, {"profiles": 1, "messages": 1, "voice_jobs": 1,
                         "intents": 1, "inbox_rows": 1},
                  "restore RPO is exactly the post-dump inserts")
        assert_eq(sql(restore_db, f"select text from telegram_messages where chat_id = {cfg['chat']} and message_id = 101"),
                  "synthetic pre-upgrade 1", "restore: pre-upgrade content intact")
        assert_eq(sql(restore_db, f"select failure_count from voice_transcription_jobs where chat_id = {cfg['chat']} and message_id = 201"),
                  "5", "restore: post-upgrade failure_count backfill intact")
        run_binary(current_binary, restore_db, check_only=True)
        return {"dump_bytes": len(dump_bytes_data), "dump_s": dump_s,
                "restore_s": restore_s, "at_dump": at_dump,
                "rows_lost_vs_source": lost,
                "restored_db_bytes": restored["db_bytes"]}
    finally:
        sql("postgres", f"drop database if exists {restore_db} with (force)")


def main(argv):
    prev_binary = os.environ.get("REHEARSAL_PREV_BINARY")
    current_binary = os.environ.get("REHEARSAL_CURRENT_BINARY")
    if not prev_binary or not current_binary:
        print("REHEARSAL_PREV_BINARY and REHEARSAL_CURRENT_BINARY are required", file=sys.stderr)
        return 2
    results = []
    for db in DATABASES:
        entry = rehearsal(db, EXPECTED[db], prev_binary, current_binary)
        results.append(entry)
    keep = "--keep" in argv
    if not keep:
        for db in DATABASES:
            sql("postgres", f"drop database if exists {db} with (force)")
            print(f"dropped {db}")
    payload = {"databases": results,
               "prev_sha": os.environ.get("REHEARSAL_PREV_SHA"),
               "current_sha": os.environ.get("REHEARSAL_CURRENT_SHA"),
               "binary_profile": os.environ.get("REHEARSAL_BINARY_PROFILE", "debug (local cargo build)"),
               "pg_target": f"{pg_env()['PGHOST']}:{pg_env()['PGPORT']}",
               "psql_prefix": " ".join(psql_prefix()),
               "pg_version": sql("postgres", "select version()").split(" ")[0:2],
               "rollback_procedure": (
                   "stop writers and the current binary, take a backup, verify "
                   f"{POST_PREV_VERSIONS} are additive, delete their _sqlx_migrations "
                   "rows, then run previous binary; re-upgrade re-applies them and "
                   "the voice backfill rewrites in-flight failure_count := attempts"),
               "rpo_rows_lost_via_journal_procedure": sum(
                   r["rows_lost_by_rollback_procedure"] for r in results),
               "note": ("synthetic near-empty DBs; restore phase dumps at final "
                        "state, inserts post-dump rows, restores into a scratch "
                        "DB and reconciles (rows lost vs source == post-dump "
                        "inserts); timings are single-host figures with the "
                        "binary profiles recorded in binary_profile, not "
                        "production RTO")}
    text = json.dumps(payload, indent=2, sort_keys=True)
    print(text)
    out = os.environ.get("REHEARSAL_OUTPUT")
    if out:
        with open(out, "w", encoding="utf-8") as handle:
            handle.write(text + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
