#!/usr/bin/env python3
"""Read exact staged adapter DDL literals from the pinned runtime source commit.

No PostgreSQL DDL translation. post_comment_jobs is the only separately
authored native read-only dependency, based on the source catalog.
"""
import re
import subprocess
import sys
from pathlib import Path
if not __debug__:
    raise SystemExit('rehearsal checks require Python asserts enabled')

repo = Path(sys.argv[1])
revision = "01ad64b3459c9110c076c3ce20fc836f05bc6e56"
out = Path(sys.argv[2])
def source(path):
    return subprocess.check_output(["git","-C",str(repo),"show",f"{revision}:{path}"],text=True)
def const_ddl(text, name):
    hits = re.findall(r'pub const ' + re.escape(name) + r': &str = "(CREATE TABLE [^"]+)";',text)
    assert len(hits)==1, name
    return hits[0]
def sql_ddl(text, literal):
    hits = re.findall(r'"(' + re.escape(literal) + r'[^"]+)"',text)
    assert len(hits)==1, (literal,len(hits))
    return hits[0]

archive = source("src/db/telegram/archive_row/embedded.rs")
identity = source("src/db/telegram/archive_row/embedded/identity.rs")
inbox = source("src/db/inbox/embedded.rs")
poll_inbox = source("src/db/polls/inbox_store.rs")
poll_answer = source("src/db/polls/answer_store.rs")
poll_option = source("src/db/polls/projection_store/embedded.rs")
ddl = [
    const_ddl(archive,"NATIVE_MESSAGES_DDL"),
    const_ddl(archive,"NATIVE_EDITS_DDL"),
    const_ddl(identity,"NATIVE_USER_PROFILES_DDL"),
    const_ddl(identity,"NATIVE_USERNAME_ALIASES_DDL"),
    const_ddl(identity,"NATIVE_CHAT_USERS_DDL"),
    const_ddl(identity,"NATIVE_PROFILE_REFRESH_INTENTS_DDL"),
    sql_ddl(inbox,"CREATE TABLE IF NOT EXISTS telegram_update_inbox ("),
    sql_ddl(inbox,"CREATE INDEX IF NOT EXISTS telegram_update_inbox_pending_idx"),
    sql_ddl(poll_inbox,"CREATE TABLE IF NOT EXISTS telegram_poll_inbox ("),
    sql_ddl(poll_inbox,"CREATE INDEX IF NOT EXISTS telegram_poll_inbox_expiry"),
    sql_ddl(poll_answer,"CREATE TABLE IF NOT EXISTS telegram_poll_answers ("),
    sql_ddl(poll_option,"CREATE TABLE IF NOT EXISTS telegram_poll_option_events ("),
]
# Refuse changed runtime source rather than guessing how to decode escaped Rust strings.
assert all("\\" not in stmt for stmt in ddl)
dependency = Path(__file__).with_name("post_comment_jobs_read_dependency.sql").read_text()
out.write_text(";\n".join(ddl)+";\n"+dependency)
print(f"staged_runtime_source={revision} ddl_statements={len(ddl)} read_only_dependencies=1")
