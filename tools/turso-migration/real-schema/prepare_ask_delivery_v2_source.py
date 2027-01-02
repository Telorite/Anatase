#!/usr/bin/env python3
"""Distinct source-only Ask gateway delivery epoch over verified Ask25.

Expected PostgreSQL deparse catalog is a candidate until actual PG16 gate.
No database access. Source migration / native runtime DDL bytes pinned exactly.
"""
import argparse,hashlib,json,subprocess,tempfile
from pathlib import Path
from prepare_ask_dispatch_source import prepare
from check_post_comment_authoritative_ddl import require

ROOT=Path(__file__).parent
REV='d2c0e7e9c36fa0dbb0bd5ab14be7aac218b2f85d'
MIG='migrations/20261222190000_ask_gateway_delivery_fence.sql'
MIG_SHA='42edd2a2f8d547d1530dfe1ffe1a51efb019cf1fa6913625f825dfffda2a062e'
DDL='tools/turso-migration/real-schema/ask_delivery_fence_native.sql'
DDL_SHA='7a4bff7727540625862279e538e0fac8e362169356bb81a273a548cb79b220d0'
T='ask_gateway_delivery'

def git_bytes(repo,path,sha):
    value=subprocess.check_output(['git','-C',str(repo),'show',REV+':'+path]);require(hashlib.sha256(value).hexdigest()==sha,'exact Ask delivery source bytes drift');return value

def named_checks():
    preview=('sending','private_acknowledged','public_addressable','accepted_without_id','unknown','rejected','not_attempted')
    attempt=('sending','confirmed','accepted_without_id','unknown','rejected','not_attempted')
    def enum(col,values):
        pg=f"CHECK (({col} = ANY (ARRAY["+', '.join(f"'{x}'::text" for x in values)+'])))'
        native=f"CHECK ({col} IN ("+', '.join(f"'{x}'" for x in values)+'))'
        return pg,native
    pairs=[('requester_user_id','CHECK ((requester_user_id > 0))','CHECK (requester_user_id > 0)'),('preview_mode',*enum('preview_mode',('public_edit','private_draft'))),('preview_state',*enum('preview_state',preview)),('preview_message_id','CHECK ((preview_message_id > 0))','CHECK (preview_message_id BETWEEN 1 AND 2147483647)'),('answer_status',*enum('answer_status',('completed','failed'))),('rich_state',*enum('rich_state',attempt)),('rich_message_id','CHECK ((rich_message_id > 0))','CHECK (rich_message_id BETWEEN 1 AND 2147483647)'),('fallback_state',*enum('fallback_state',attempt)),('fallback_message_id','CHECK ((fallback_message_id > 0))','CHECK (fallback_message_id BETWEEN 1 AND 2147483647)')]
    result=[(f'{T}_{n}_check',pg,native) for n,pg,native in pairs]
    cross=[("((preview_state = 'public_addressable'::text) = (preview_message_id IS NOT NULL))","(preview_state = 'public_addressable') = (preview_message_id IS NOT NULL)"),
    ("((preview_state <> 'public_addressable'::text) OR (preview_mode = 'public_edit'::text))","preview_state <> 'public_addressable' OR preview_mode = 'public_edit'"),
    ("((preview_state <> 'private_acknowledged'::text) OR (preview_mode = 'private_draft'::text))","preview_state <> 'private_acknowledged' OR preview_mode = 'private_draft'"),
    ("((preview_state = 'sending'::text) = (preview_finished_at IS NULL))","(preview_state = 'sending') = (preview_finished_at IS NULL)"),
    ("((rich_state IS NULL) = (rich_started_at IS NULL))","(rich_state IS NULL) = (rich_started_at IS NULL)"),
    ("((rich_state IS NULL) = (answer_status IS NULL))","(rich_state IS NULL) = (answer_status IS NULL)"),
    ("((answer_status IS NULL) OR (answer_status = 'failed'::text) OR (ask_run_id IS NOT NULL))","answer_status IS NULL OR answer_status = 'failed' OR ask_run_id IS NOT NULL"),
    ("(((rich_state IS NULL) OR (rich_state = 'sending'::text)) = (rich_finished_at IS NULL))","(rich_state IS NULL OR rich_state = 'sending') = (rich_finished_at IS NULL)"),
    ("(COALESCE((rich_state = 'confirmed'::text), false) = (rich_message_id IS NOT NULL))","COALESCE(rich_state = 'confirmed', 0) = (rich_message_id IS NOT NULL)"),
    ("((fallback_state IS NULL) = (fallback_started_at IS NULL))","(fallback_state IS NULL) = (fallback_started_at IS NULL)"),
    ("((fallback_state IS NULL) OR COALESCE((rich_state = ANY (ARRAY['rejected'::text, 'not_attempted'::text])), false))","fallback_state IS NULL OR COALESCE(rich_state IN ('rejected','not_attempted'), 0)"),
    ("(((fallback_state IS NULL) OR (fallback_state = 'sending'::text)) = (fallback_finished_at IS NULL))","(fallback_state IS NULL OR fallback_state = 'sending') = (fallback_finished_at IS NULL)"),
    ("(COALESCE((fallback_state = 'confirmed'::text), false) = (fallback_message_id IS NOT NULL))","COALESCE(fallback_state = 'confirmed', 0) = (fallback_message_id IS NOT NULL)")]
    result += [(T+'_check'+(str(i) if i else ''),'CHECK ('+pg+')','CHECK ('+native+')') for i,(pg,native) in enumerate(cross)]
    return result

def contract(sc,mc):
    fields=[('instance_id','text'),('chat_id','bigint'),('message_id','integer'),('claim_token','uuid'),('requester_user_id','bigint'),('preview_mode','text'),('preview_state','text'),('preview_message_id','integer'),('preview_started_at','timestamp with time zone'),('preview_finished_at','timestamp with time zone'),('ask_run_id','bigint'),('answer_status','text'),('rich_state','text'),('rich_message_id','integer'),('rich_started_at','timestamp with time zone'),('rich_finished_at','timestamp with time zone'),('fallback_state','text'),('fallback_message_id','integer'),('fallback_started_at','timestamp with time zone'),('fallback_finished_at','timestamp with time zone')]
    columns=[{'type':ty,'attnum':i,'attname':name,'attnotnull':i<=7 or i==9,'attidentity':'','attgenerated':'','default_expression':None} for i,(name,ty) in enumerate(fields,1)]
    checks=named_checks();pk='PRIMARY KEY (instance_id, chat_id, message_id)';fk='FOREIGN KEY (instance_id, chat_id, message_id) REFERENCES ask_gateway_invocations(instance_id, chat_id, message_id) ON DELETE RESTRICT'
    constraints=[{'conname':n,'contype':k,'definition':pg,'condeferred':False,'condeferrable':False} for n,k,pg in [(n,'c',pg) for n,pg,_ in checks]+[(T+'_pkey','p',pk),(T+'_instance_id_chat_id_message_id_fkey','f',fk)]]
    ix=f'CREATE UNIQUE INDEX {T}_pkey ON public.{T} USING btree (instance_id, chat_id, message_id)'
    sc['tables'].append({'name':T,'columns':columns,'constraints':constraints,'indexes':[{'amname':'btree','partial':False,'relname':T+'_pkey','definition':ix,'expression':False,'indisvalid':True,'indisunique':True,'indisprimary':True}]})
    sc['tables'].sort(key=lambda t:t['name']);sc['ask_delivery_source_revision']=REV
    mc['tables'][T]={'defaults':[],'constraints':[{'name':n,'postgres':pg,'disposition':'authored_native_check','native_check':native} for n,pg,native in checks]+[{'name':T+'_pkey','postgres':pk,'disposition':'native_primary_key'},{'name':T+'_instance_id_chat_id_message_id_fkey','postgres':fk,'disposition':'native_immediate_fk_direct_final_only'}],'indexes':[{'name':T+'_pkey','postgres':ix,'disposition':'native_primary_key'}],'target_only_checks':['CHECK (message_id BETWEEN -2147483648 AND 2147483647)','CHECK (length(claim_token)=36)']}
    mc['ask_delivery_source_revision']=REV;mc['runtime_verified']=False

def main():
    ap=argparse.ArgumentParser(description=__doc__);ap.add_argument('source_repo',type=Path);ap.add_argument('out',type=Path);args=ap.parse_args();d=args.out
    source=git_bytes(args.source_repo,MIG,MIG_SHA);native=git_bytes(args.source_repo,DDL,DDL_SHA)
    with tempfile.TemporaryDirectory(prefix='ask25-source-contract-') as tmp:
        q=Path(tmp);prepare(q)
        sc=json.loads((q/'ask-dispatch-source-contract.json').read_text());mc=json.loads((q/'ask-dispatch-native-mapping-contract.json').read_text());e=json.loads((q/'ask-dispatch-fixture-expected.json').read_text());fixture=(q/'ask-dispatch-source-fixture.sql').read_text();ddl=(q/'native-runtime.sql').read_text()
    require(len(sc['tables'])==25,'old Ask selection drift');contract(sc,mc)
    e['table_counts'][T]=13;e['table_counts']['ask_gateway_invocations']+=13;e['table_counts']['ask_runs']+=10;e['total_rows']+=36;e['fk_count']+=1
    for f in e['source_sequence_floors']:
        if f['table']=='ask_runs':f['last_value']+=10
    require((len(sc['tables']),e['total_rows'],e['fk_count'],len(e['source_sequence_floors']))==(26,143,9,10),'Ask delivery expected shape drift')
    for name,value in [('ask-delivery-source-contract.json',sc),('ask-delivery-native-mapping-contract.json',mc),('ask-delivery-fixture-expected.json',e)]:
        with (d/name).open('x') as out:json.dump(value,out,indent=2);out.write('\n')
    for name,value in [('native-runtime.sql',ddl+native.decode()),('ask-delivery-source-fixture.sql',fixture+'\n'+source.decode()+'\n'+(ROOT/'ask_delivery_extra_source_fixture.sql').read_text()),('ask-delivery-source-upgrade.sql',source.decode())]:
        with (d/name).open('x') as out:out.write(value)
    print('candidate_ask_delivery_tables=26 rows=143 fk=9 floors=10 actual_catalog_verified=false native_runtime_verified=false')
if __name__=='__main__':main()
