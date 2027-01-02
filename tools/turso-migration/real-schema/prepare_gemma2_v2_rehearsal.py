#!/usr/bin/env python3
"""Versioned synthetic source/target contract, using exact candidate runtime DDL.
No database access. PG and native actual qualification remain separate.
"""
import argparse, hashlib, json, re, subprocess
from pathlib import Path
from prepare_gemma2_v2_source import REVISION, MIGRATION, SHA, CLOCK, EMBEDDING, column, constraint
from prepare_unified_native_schema import raw_statements
from check_post_comment_authoritative_ddl import object_key,require

ROOT=Path(__file__).parent
RUNTIME_REV='663f2144674e475530b4e4bbd62167e8a466f29b'
RUNTIME_PATH='src/db/telegram/archive_row/embedded/derived.rs'

def candidate_contract(sc,mc):
    g=next(t for t in sc['tables'] if t['name']==EMBEDDING)
    require(not any(c['attname']=='claim_generation' for c in g['columns']),'old source epoch already altered')
    g['columns'].append(column(max(c['attnum'] for c in g['columns'])+1,'claim_generation','bigint','0'))
    check=constraint(EMBEDDING+'_claim_generation_check','c','CHECK ((claim_generation >= 0))')
    g['constraints'].append(check)
    m=mc['tables'][EMBEDDING];m['defaults'].append({'column':'claim_generation','postgres':'0','disposition':'native_constant_default','native_default':'0'})
    m['constraints'].append({'name':check['conname'],'postgres':check['definition'],'disposition':'authored_native_check','native_check':'CHECK(claim_generation>=0)'})
    cs=[constraint(CLOCK+'_singleton_check','c','CHECK ((singleton = 1))'),constraint(CLOCK+'_generation_check','c','CHECK ((generation >= 0))'),constraint(CLOCK+'_pkey','p','PRIMARY KEY (singleton)')]
    ix=f'CREATE UNIQUE INDEX {CLOCK}_pkey ON public.{CLOCK} USING btree (singleton)'
    sc['tables'].append({'name':CLOCK,'columns':[column(1,'singleton','smallint'),column(2,'generation','bigint')], 'constraints':cs,'indexes':[{'amname':'btree','partial':False,'relname':CLOCK+'_pkey','definition':ix,'expression':False,'indisvalid':True,'indisunique':True,'indisprimary':True}]})
    mc['tables'][CLOCK]={'defaults':[],'constraints':[{'name':c['conname'],'postgres':c['definition'],'disposition':'native_primary_key'} if c['contype']=='p' else {'name':c['conname'],'postgres':c['definition'],'disposition':'authored_native_check','native_check':'CHECK(singleton=1)' if 'singleton' in c['conname'] else 'CHECK(generation>=0)'} for c in cs],'indexes':[{'name':CLOCK+'_pkey','postgres':ix,'disposition':'native_primary_key'}],'target_only_checks':[]}

def produce(source_repo,runtime_repo,out,unified):
    source_sql=subprocess.check_output(['git','-C',str(source_repo),'show',REVISION+':'+MIGRATION]);require(hashlib.sha256(source_sql).hexdigest()==SHA,'exact source migration drift')
    runtime=subprocess.check_output(['git','-C',str(runtime_repo),'show',RUNTIME_REV+':'+RUNTIME_PATH],text=True)
    ddl={}
    for key in ('NATIVE_GEMMA2_V2_DDL','NATIVE_GEMMA2_CLOCK_DDL'):
        found=re.findall(r'pub const '+key+r': &str = "(CREATE [^"\\]+)";',runtime)
        require(len(found)==1,'native candidate DDL missing '+key);ddl[key]=found[0]+';'
    sc=json.loads((ROOT/'unified-source-contract.json').read_text());mc=json.loads((ROOT/'unified-native-mapping-contract.json').read_text());topo=json.loads((ROOT/'unified-source-topology.json').read_text());e=json.loads((ROOT/'unified-fixture-expected.json').read_text())
    candidate_contract(sc,mc)
    sc['source_gemma2_revision']=REVISION;mc['source_gemma2_revision']=REVISION;mc['candidate_runtime_revision']=RUNTIME_REV;mc['native_runtime_verified']=False
    names={t['name'] for t in sc['tables']}
    require(len(names)==65,'full v2 table count drift')
    if not unified:
        names={t['name'] for t in json.loads((ROOT/'combined-qr-gemma2-source-contract.json').read_text())['tables']}|{CLOCK}
        require(len(names)==20 and 'telegram_url_shadow_refresh_jobs' not in names,'selected Gemma2 generation runtime excludes independent shadow worker')
    sc['tables']=sorted((t for t in sc['tables'] if t['name'] in names),key=lambda t:t['name']);mc['tables']={n:mc['tables'][n] for n in sorted(names)}
    edges=[x for x in topo['physical_fk_edges'] if x[0] in names];require(all(x[1] in names for x in edges),'source physical FK selection not closed')
    counts=e['table_counts'];counts[CLOCK]=1;counts['telegram_messages']+=1;counts[EMBEDDING]+=1
    floors=[x for x in e['source_sequence_floors'] if x['table'] in names]
    for f in floors:
        if f['table']=='telegram_messages': f['last_value']+=1
    expects={'table_counts':{n:counts[n] for n in sorted(names)},'total_rows':sum(counts[n] for n in names),'source_sequence_floors':floors,'fk_count':len(edges),'clock_floor':11,'runtime_supported':False}
    selected=[];created=set();replaced=0
    for raw,stmt in raw_statements((ROOT/'unified_snapshot_native.sql').read_text()):
        kind,name,table=object_key(stmt)
        if table not in names:continue
        if kind=='table':created.add(table)
        if kind=='table' and table==EMBEDDING:raw=ddl['NATIVE_GEMMA2_V2_DDL'];replaced+=1
        selected.append('\n'.join(l for l in raw.splitlines() if not l.lstrip().startswith('--')))
    require(replaced==1 and created==names-{CLOCK},'native exact source subset drift')
    selected.append(ddl['NATIVE_GEMMA2_CLOCK_DDL']);native='\n'.join(selected)+'\n'
    fixture=(ROOT/'unified_source_fixture.sql').read_text().rstrip()+'\n\n'+(ROOT/'gemma2_v2_pre_upgrade_fixture.sql').read_text()+'\n'+source_sql.decode()+'\n'+(ROOT/'gemma2_v2_post_upgrade_fixture.sql').read_text()
    for name,value in [('gemma2-v2-source-contract.json',sc),('gemma2-v2-native-mapping-contract.json',mc),('gemma2-v2-fixture-expected.json',expects)]:
        with (out/name).open('x') as f:json.dump(value,f,indent=2);f.write('\n')
    for name,value in [('native-runtime.sql',native),('gemma2-v2-source-fixture.sql',fixture),('gemma2-v2-source-upgrade.sql',source_sql.decode())]:
        with (out/name).open('x') as f:f.write(value)
    print(json.dumps({'tables':len(names),'rows':expects['total_rows'],'fk_count':len(edges),'floors':len(floors),'clock_floor':11,'runtime_supported':False},sort_keys=True))

if __name__=='__main__':
    a=argparse.ArgumentParser(description=__doc__);a.add_argument('source_repo',type=Path);a.add_argument('runtime_repo',type=Path);a.add_argument('out',type=Path);a.add_argument('--unified',action='store_true');v=a.parse_args();produce(v.source_repo,v.runtime_repo,v.out,v.unified)
