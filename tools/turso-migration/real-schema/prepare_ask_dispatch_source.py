#!/usr/bin/env python3
"""One exact synthetic source subset from actual unified64 contract/fixture.

Selection only; no row copy/merge of SQLite or Turso files. The source
runner applies complete coherent PG fixture plus explicit synthetic facts.
"""
import argparse
import json
from pathlib import Path
from prepare_unified_native_schema import raw_statements
from check_post_comment_authoritative_ddl import object_key,require

ROOT=Path(__file__).parent

def prepare(out):
    archive=json.loads((ROOT/'combined-url-source-contract.json').read_text())
    ask=json.loads((ROOT/'ask-storage-source-contract.json').read_text())
    sc=json.loads((ROOT/'unified-source-contract.json').read_text())
    mc=json.loads((ROOT/'unified-native-mapping-contract.json').read_text())
    topo=json.loads((ROOT/'unified-source-topology.json').read_text())
    names={x['name'] for x in archive['tables']}|{x['name'] for x in ask['tables']}|{'voice_transcription_jobs'}
    require(len(names)==25,'Ask source selection drift')
    source={x['name']:x for x in sc['tables']}
    require(names<=set(source),'missing selected unified source relation')
    edges=[e for e in topo['physical_fk_edges'] if e[0] in names]
    require(all(e[1] in names and e[0]!=e[1] for e in edges),'unclosed selected Ask physical foreign key')
    sc['tables']=[source[n] for n in sorted(names)]
    mc['tables']={n:mc['tables'][n] for n in sorted(names)}
    selected=[];tables=set()
    for raw,stmt in raw_statements((ROOT/'unified_snapshot_native.sql').read_text()):
        kind,name,table=object_key(stmt)
        if table in names:
            if kind=='table': tables.add(table)
            # Detached universal comment does not affect exact DDL tokens.
            selected.append('\n'.join(l for l in raw.splitlines() if not l.lstrip().startswith('--')))
    require(tables==names,'selected Ask DDL table set drift')
    ddl='\n'.join(selected)+'\n'
    expected=json.loads((ROOT/'unified-fixture-expected.json').read_text())
    counts={n:expected['table_counts'][n] for n in sorted(names)}
    for n,delta in {'telegram_update_inbox':-1,'telegram_messages':2,'telegram_user_profiles':1,'telegram_chat_users':1}.items(): counts[n]+=delta
    floors=[x for x in expected['source_sequence_floors'] if x['table'] in names]
    for f in floors:
        if f['table']=='telegram_messages': f['last_value']+=2
    fixture=(ROOT/'unified_source_fixture.sql').read_text().rstrip()+'\n\n'+(ROOT/'combined_ask_dispatch_extra_source_fixture.sql').read_text()
    payload={'table_counts':counts,'total_rows':sum(counts.values()),'source_sequence_floors':floors,'fk_count':len(edges),'runtime_supported':False}
    files={'ask-dispatch-source-contract.json':sc,'ask-dispatch-native-mapping-contract.json':mc,'ask-dispatch-fixture-expected.json':payload}
    for file,value in files.items():
        with (out/file).open('x') as f:json.dump(value,f,indent=2);f.write('\n')
    for file,value in [('native-runtime.sql',ddl),('ask-dispatch-source-fixture.sql',fixture)]:
        with (out/file).open('x') as f:f.write(value)
    print(json.dumps({'table_count':len(names),'fk_count':len(edges),'floors':len(floors),'rows':sum(counts.values()),'runtime_supported':False},sort_keys=True))

if __name__=='__main__':
    ap=argparse.ArgumentParser(description=__doc__);ap.add_argument('out',type=Path);args=ap.parse_args();prepare(args.out)
