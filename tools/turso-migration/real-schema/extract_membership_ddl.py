#!/usr/bin/env python3
"""Read exact tested membership/identity DDL; source lookup indexes authored.
Do not add UNIQUE to historical membership event dedup lookup.
"""
import json,re,subprocess,sys
from pathlib import Path
if not __debug__: raise SystemExit('asserts required')
root=Path(__file__).parent
mapping=json.loads((root/'membership-native-mapping-contract.json').read_text())
revision=mapping['runtime_revision']
def source(path): return subprocess.check_output(['git','-C',sys.argv[1],'show',revision+':'+path],text=True)
def ddl(text,name):
    found=re.findall(r'pub const '+re.escape(name)+r'\s*:\s*&str\s*=\s*"(CREATE [^"\\]+)";',text)
    assert len(found)==1,name
    return found[0]
membership=source('src/db/telegram/archive_row/embedded/membership.rs')
identity=source('src/db/telegram/archive_row/embedded/identity.rs')
statements=[ddl(membership,n) for n in ('NATIVE_MEMBER_EVENTS_DDL','NATIVE_MEMBER_SNAPSHOTS_DDL')]
statements += [ddl(identity,n) for n in ('NATIVE_USER_PROFILES_DDL','NATIVE_USERNAME_ALIASES_DDL','NATIVE_CHAT_USERS_DDL','NATIVE_PROFILE_REFRESH_INTENTS_DDL')]
for row in mapping['tables']['telegram_chat_member_events']['indexes']:
    if row['disposition']=='authored_native_index':statements.append(row['native_index'])
Path(sys.argv[2]).write_text(';\n'.join(statements)+';\n'+(root/'post_comment_jobs_read_dependency.sql').read_text())
print('staged_membership_runtime_source='+revision+' ddl_statements='+str(len(statements))+' read_only_dependencies=1')
