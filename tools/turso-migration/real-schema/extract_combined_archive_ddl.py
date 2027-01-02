#!/usr/bin/env python3
"""Union of exact staged archive/inbox/poll/reaction/member DDL.
A provisional baseline is only for static review; actual run requires the
mapping's separately verified integrated native selector revision.
"""
import json,re,subprocess,sys
from pathlib import Path
if not __debug__: raise SystemExit('asserts required')
root=Path(__file__).parent
mapping=json.loads((root/'combined-archive-native-mapping-contract.json').read_text())
revision=mapping['runtime_revision']
if not mapping['selector_verified'] and (len(sys.argv)!=4 or sys.argv[3]!='--static-only'):
    raise SystemExit('combined archive requires a verified native selector revision')
def source(path): return subprocess.check_output(['git','-C',sys.argv[1],'show',revision+':'+path],text=True)
def const_ddl(text,name):
    found=re.findall(r'pub const '+re.escape(name)+r'\s*:\s*&str\s*=\s*"(CREATE [^"\\]+)";',text)
    assert len(found)==1,name
    return found[0]
def sql_ddl(text,literal):
    found=re.findall(r'"('+re.escape(literal)+r'[^"\\]+)"',text)
    assert len(found)==1,(literal,len(found))
    return found[0]
archive=source('src/db/telegram/archive_row/embedded.rs')
identity=source('src/db/telegram/archive_row/embedded/identity.rs')
reaction=source('src/db/telegram/archive_row/embedded/reaction.rs')
member=source('src/db/telegram/archive_row/embedded/membership.rs')
inbox=source('src/db/inbox/embedded.rs')
poll_inbox=source('src/db/polls/inbox_store.rs')
poll_answer=source('src/db/polls/answer_store.rs')
poll_option=source('src/db/polls/projection_store/embedded.rs')
ddl=[const_ddl(archive,n) for n in ('NATIVE_MESSAGES_DDL','NATIVE_EDITS_DDL')]
ddl += [const_ddl(identity,n) for n in ('NATIVE_USER_PROFILES_DDL','NATIVE_USERNAME_ALIASES_DDL','NATIVE_CHAT_USERS_DDL','NATIVE_PROFILE_REFRESH_INTENTS_DDL')]
ddl += [sql_ddl(inbox,'CREATE TABLE IF NOT EXISTS telegram_update_inbox ('),sql_ddl(inbox,'CREATE INDEX IF NOT EXISTS telegram_update_inbox_pending_idx'),sql_ddl(poll_inbox,'CREATE TABLE IF NOT EXISTS telegram_poll_inbox ('),sql_ddl(poll_inbox,'CREATE INDEX IF NOT EXISTS telegram_poll_inbox_expiry'),sql_ddl(poll_answer,'CREATE TABLE IF NOT EXISTS telegram_poll_answers ('),sql_ddl(poll_option,'CREATE TABLE IF NOT EXISTS telegram_poll_option_events (')]
ddl += [const_ddl(reaction,n) for n in ('NATIVE_REACTIONS_DDL','NATIVE_REACTION_COUNTS_DDL','NATIVE_REACTION_EVENT_INDEX_DDL')]
ddl += [const_ddl(member,n) for n in ('NATIVE_MEMBER_EVENTS_DDL','NATIVE_MEMBER_SNAPSHOTS_DDL')]
# Non-unique lookup indexes explicitly authored from source key/ordering.
for row in mapping['tables']['telegram_message_reactions']['indexes']:
    if row['name'] in ('telegram_message_reactions_message_idx','telegram_message_reactions_user_idx'):ddl.append(row['native_index'])
for row in mapping['tables']['telegram_chat_member_events']['indexes']:
    if row['disposition']=='authored_native_index':ddl.append(row['native_index'])
Path(sys.argv[2]).write_text(';\n'.join(ddl)+';\n'+(root/'post_comment_jobs_read_dependency.sql').read_text())
print('combined_archive_runtime_source='+revision+' selector_verified='+str(mapping['selector_verified']).lower()+' ddl_statements='+str(len(ddl))+' read_only_dependencies=1')
