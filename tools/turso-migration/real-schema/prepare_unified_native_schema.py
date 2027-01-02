#!/usr/bin/env python3
"""Offline exact authored unified preactivation schema assembly.

Only selected CREATE TABLE/INDEX definitions are reused; duplicate equal DDL
is emitted once. The sole classified weaker post_comment_jobs read dependency
is replaced by the exact verified full writer DDL from research. No auto DDL
translation or arbitrary conflict precedence; no runtime/activation claim.
"""
import argparse
import json
from pathlib import Path
import subprocess
import tempfile
from check_post_comment_authoritative_ddl import TOKEN, statements, object_key, validate_candidate, verify, parent_fragment, RUNTIME_DDL_REVISION, RUNTIME_DDL_PATH, ROOT, require
from prepare_unified_source_contract import prepare


def raw_statements(sql):
    start=0
    for tok in TOKEN.finditer(sql):
        if tok.group()==';':
            raw=sql[start:tok.end()].strip();start=tok.end()
            normalized=list(statements(raw))
            if normalized:
                require(len(normalized)==1,'ambiguous authored schema statement')
                yield raw,normalized[0]
    require(not list(statements(sql[start:])), 'trailing authored schema statement')


def build(runtime_repo):
    sc,mc,topology=prepare();names={t['name'] for t in sc['tables']}
    with tempfile.TemporaryDirectory(prefix='unified-ddl-') as tmp:
        archive=Path(tmp)/'archive.sql'
        subprocess.run(['python',str(ROOT/'extract_combined_archive_ddl.py'),str(runtime_repo),str(archive)],check=True)
        blocks=[('archive',archive.read_text())]
    for item in ('audit_action_snapshot_native.sql','spam_label_snapshot_native.sql','combined_decision_avatar_review_additional_native.sql','derived_snapshot_native.sql','voice_v2_snapshot_native.sql','manual_moderation_snapshot_native.sql','research_storage_snapshot_native.sql','ask_storage_snapshot_native.sql','core_identity_snapshot_native.sql'):
        blocks.append((item,(ROOT/item).read_text()))
    objects={};overlap=[]
    for group,sql in blocks:
        for raw,stmt in raw_statements(sql):
            kind,name,table=object_key(stmt);key=(kind,name)
            require(table in names,'unexpected native table/index')
            # Exact pinned Turso stored SQL omits IF NOT EXISTS for these
            # four runtime inbox/poll constants. The unified schema is a fresh
            # one-time authored reference, so retain canonical CREATE TABLE
            # rather than changing the strict stored-DDL verifier.
            if stmt[:5]==('create','table','if','not','exists'):
                require(group=='archive' and name in {'telegram_poll_answers','telegram_poll_inbox','telegram_poll_option_events','telegram_update_inbox'},'unexpected noncanonical authoring clause')
                require(raw.count('CREATE TABLE IF NOT EXISTS')==1,'archive DDL literal drift')
                raw=raw.replace('CREATE TABLE IF NOT EXISTS','CREATE TABLE',1)
                stmt=tuple(stmt[:2]+stmt[5:])
            if key in objects:
                prev,old_raw,old_stmt,old_table=objects[key]
                require(table==old_table,'native index/table identity overlap differs')
                if stmt!=old_stmt:
                    require(key==('table','post_comment_jobs') and group=='research_storage_snapshot_native.sql' and prev=='archive','native DDL overlap differs without explicit resolution: '+name)
                    objects[key]=(group,raw,stmt,table)
                    overlap.append(name)
            else:objects[key]=(group,raw,stmt,table)
    require(overlap==['post_comment_jobs'],'classified parent DDL replacement drift')
    tables={key[1] for key in objects if key[0]=='table'}
    require(tables==names,'native table set differs from unified source')
    parents={name:set() for name in names}
    for child,parent,_ in topology['physical_fk_edges']:
        if child!=parent:parents[child].add(parent)
    ordered=[]
    while parents:
        ready=sorted(n for n,v in parents.items() if not v)
        require(bool(ready),'unexpected FK cycle in unified source')
        for n in ready:del parents[n]
        for v in parents.values():v.difference_update(ready)
        ordered.extend(ready)
    # Strip comments from each statement's prefix only where generated
    # order detached it from original block. Keep source SQL unchanged.
    output='-- Unified authored preactivation schema; exact source-specific transfer only.\n'
    output+='\n'.join(objects[('table',name)][1] for name in ordered)+'\n'
    output+='\n'.join(objects[k][1] for k in sorted(objects) if k[0]=='index')+'\n'
    evidence=verify(runtime_repo)
    writer=subprocess.check_output(['git','-C',str(runtime_repo),'show',RUNTIME_DDL_REVISION+':'+RUNTIME_DDL_PATH],text=True)
    validate_candidate(output,parent_fragment(writer))
    return output,{'table_count':len(tables),'index_count':sum(k[0]=='index' for k in objects),'parent_fragment_sha256':evidence['parent_fragment_sha256'],'writable_target_supported':False}


def main():
    ap=argparse.ArgumentParser(description=__doc__);ap.add_argument('runtime_repo',type=Path);ap.add_argument('--out',type=Path,required=True);args=ap.parse_args()
    sql,details=build(args.runtime_repo)
    with args.out.open('x') as out:out.write(sql)
    print(json.dumps(details,sort_keys=True))

if __name__=='__main__':main()
