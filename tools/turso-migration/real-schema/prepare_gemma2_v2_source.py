#!/usr/bin/env python3
"""Prepare expected PG catalog for distinct Gemma2 generation migration; no database IO.

This is a candidate contract generated from the exact already-tested QR19
baseline and one verified incremental source SQL. Actual PG catalog comparison
must pass, and a separate native adapter+full streaming domain is required.
"""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess

REVISION='b6ddc46b261202bb54056a07bd575266aba5001a'
MIGRATION='migrations/20261222183000_gemma2_claim_generation.sql'
SHA='bb3882ba1d2ecdd377e8baf491fe393a55ca29d54202c196204b0a0e859995a1'
BASE=Path(__file__).parent/'combined-qr-gemma2-source-contract.json'
CLOCK='telegram_gemma2_claim_clock'
EMBEDDING='telegram_message_embeddings_gemma2'

def column(n, name, ty, default=None):
    return {'type':ty,'attnum':n,'attname':name,'attnotnull':True,'attidentity':'','attgenerated':'','default_expression':default}

def constraint(name,kind,definition):
    return {'conname':name,'contype':kind,'definition':definition,'condeferred':False,'condeferrable':False}

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('verified_source_repo')
    parser.add_argument('new_output_dir',type=Path)
    args=parser.parse_args()
    root=args.new_output_dir;root.mkdir()
    sql=subprocess.check_output(['git','-C',args.verified_source_repo,'show',REVISION+':'+MIGRATION])
    if hashlib.sha256(sql).hexdigest()!=SHA: raise SystemExit('incremental Gemma2 SQL mismatch')
    base=json.loads(BASE.read_text())
    if len(base['tables'])!=19 or any(t['name']==CLOCK for t in base['tables']): raise SystemExit('QR19 baseline drift')
    gemma=next(t for t in base['tables'] if t['name']==EMBEDDING)
    if any(c['attname']=='claim_generation' for c in gemma['columns']): raise SystemExit('Gemma2 v2 already present')
    gemma['columns'].append(column(max(c['attnum'] for c in gemma['columns'])+1,'claim_generation','bigint','0'))
    gemma['constraints'].append(constraint(EMBEDDING+'_claim_generation_check','c','CHECK ((claim_generation >= 0))'))
    base['tables'].append({'name':CLOCK,'columns':[column(1,'singleton','smallint'),column(2,'generation','bigint')],
        'constraints':[constraint(CLOCK+'_singleton_check','c','CHECK ((singleton = 1))'),constraint(CLOCK+'_generation_check','c','CHECK ((generation >= 0))'),constraint(CLOCK+'_pkey','p','PRIMARY KEY (singleton)')],
        'indexes':[{'amname':'btree','partial':False,'relname':CLOCK+'_pkey','definition':f'CREATE UNIQUE INDEX {CLOCK}_pkey ON public.{CLOCK} USING btree (singleton)','expression':False,'indisvalid':True,'indisunique':True,'indisprimary':True}]})
    base['tables'].sort(key=lambda t:t['name'])
    base['source_incremental_migration']={'revision':REVISION,'path':MIGRATION,'sha256':SHA,'source_runtime_gate':'verified_pg_only','native_runtime_gate':'pending','actual_catalog_verified':False}
    (root/'source-gemma2-v2.sql').write_bytes(sql)
    (root/'combined-qr-gemma2-v2-source-contract.candidate.json').write_text(json.dumps(base,sort_keys=True,indent=2)+'\n')
    print('candidate_source_tables=20 actual_catalog_verified=false native_runtime_verified=false')
if __name__=='__main__': main()
