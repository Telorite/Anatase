#!/usr/bin/env python3
"""Exact staged reaction and required identity DDL, plus authored indexes.
No automatic translation of PG JSONB semantics; the reaction-v1 domain gate
establishes the typed canonical key boundary independently before import.
"""
import json,re,subprocess,sys
from pathlib import Path
if not __debug__: raise SystemExit('asserts required')
root=Path(__file__).parent
mapping=json.loads((root/'reaction-native-mapping-contract.json').read_text())
revision=mapping['runtime_revision']
def source(path): return subprocess.check_output(['git','-C',sys.argv[1],'show',revision+':'+path],text=True)
def ddl(text,name):
    found=re.findall(r'pub const '+re.escape(name)+r'\s*:\s*&str\s*=\s*"(CREATE [^"\\]+)";',text)
    assert len(found)==1,name
    return found[0]
reaction=source('src/db/telegram/archive_row/embedded/reaction.rs')
identity=source('src/db/telegram/archive_row/embedded/identity.rs')
statements=[ddl(reaction,n) for n in ('NATIVE_REACTIONS_DDL','NATIVE_REACTION_COUNTS_DDL','NATIVE_REACTION_EVENT_INDEX_DDL')]
statements += [ddl(identity,n) for n in ('NATIVE_USER_PROFILES_DDL','NATIVE_USERNAME_ALIASES_DDL','NATIVE_CHAT_USERS_DDL','NATIVE_PROFILE_REFRESH_INTENTS_DDL')]
# Non-unique lookup indexes follow the exact source access keys and direction;
# only these two are separately authored, not required by staged layout gate.
for row in mapping['tables']['telegram_message_reactions']['indexes']:
    if row['name'] in ('telegram_message_reactions_message_idx','telegram_message_reactions_user_idx'):
        statements.append(row['native_index'])
Path(sys.argv[2]).write_text(';\n'.join(statements)+';\n'+(root/'post_comment_jobs_read_dependency.sql').read_text())
print('staged_reaction_runtime_source='+revision+' ddl_statements='+str(len(statements))+' read_only_dependencies=1')
