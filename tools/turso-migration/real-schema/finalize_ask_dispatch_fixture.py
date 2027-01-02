#!/usr/bin/env python3
"""Bind independently verified source storage and official reviewed catalog to synthetic Ask runtime fixture.

Does not modify the DB/WAL, infer source identities, or qualify application behavior.
Run only after actual selected PG16/Turso storage PASS and process exit 0.
"""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import tomllib

CATALOG_SHA='65f20334035d18baa0cbf950bc1390f176bf171a89f10d543a25808101f238c7'
LEXICAL_LOG_SHA='ab117c6264b0f6d05413d9fbaba51aea66a3ab2ee13a0d692f93e63bfa83163d'
LOWER='d60534491581d12d4f5466ef716a61cadb5950e5a48eaea7770912b61d7ef71f'
UPPER='1d1ca9fac1d072385c08d9c8043a80937f4e14b4b092b9631e30c35ec9d6dcfa'
PG_ID={'server_version_num':160014,'server_encoding':'UTF8','provider':'c','collate':'en_US.utf8','ctype':'en_US.utf8','collation_version':'2.36','actual_collation_version':'2.36'}

def sha(p):
    with p.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()

def require(ok,message):
    if not ok: raise SystemExit(message)

def main():
    a=argparse.ArgumentParser(description=__doc__);a.add_argument('fixture_dir',type=Path);a.add_argument('official_catalog',type=Path);a.add_argument('lexical_evidence_log',type=Path);a.add_argument('actual_migration_log',type=Path);a.add_argument('--delivery-v2',action='store_true');v=a.parse_args();d=v.fixture_dir
    require(sha(v.official_catalog)==CATALOG_SHA,'reviewed official synthetic catalog mismatch')
    catalog=tomllib.loads(v.official_catalog.read_text());require(catalog['scope']=={'instance_id':'test','discussion_chat_id':-1002,'source_channel_id':-1001},'official scope mismatch')
    require({'telegram_messages','telegram_chat_notes','telegram_user_notes'}<=set(catalog['tables']),'missing reviewed catalog projection')
    require(sha(v.lexical_evidence_log)==LEXICAL_LOG_SHA,'independent exact PG lexical witness drift')
    lexical=v.lexical_evidence_log.read_text();require(LOWER in lexical and UPPER in lexical and 'scalars=1112063' in lexical,'missing observed lexical evidence')
    require(json.loads((d/'source-lexical-identity.json').read_text())==PG_ID,'actual selected source lexical identity differs from verified profile')
    require((d/'source-libc-package.txt').read_text().strip()=='2.36-9+deb12u13','actual libc package mismatch')
    require((d/'source-image-digest.txt').read_text().strip()=='sha256:6d5c7b5aa3eb2098a2365f6d8cff723fded9e0e680757908b0b144b47f9c069c','actual source image mismatch')
    log=v.actual_migration_log.read_text();marker='actual_ask_delivery_v2_direct_final=pass tables=26 rows=143 floors=10 fk=9' if v.delivery_v2 else 'actual_combined_ask_dispatch_direct_final=pass tables=25 rows=107 floors=10 fk=8';require(marker in log and 'test result: ok. 1 passed; 0 failed' in log,'actual selected storage gate not passed')
    with (d/'final.jsonl').open() as f:header=json.loads(next(f))
    floors=json.loads((d/('ask-delivery-fixture-expected.json' if v.delivery_v2 else 'ask-dispatch-fixture-expected.json')).read_text())['source_sequence_floors'];f={v['table']:v['last_value'] for v in floors}
    db=d/'final-target.db';wal=d/'final-target.db-wal';require(db.is_file() and wal.is_file() and 0<db.stat().st_size<=64*1024*1024 and 0<wal.stat().st_size<=64*1024*1024,'missing or invalid synthetic DB/WAL')
    fixture={'version':2 if v.delivery_v2 else 1,'database_sha256':sha(db),'wal_sha256':sha(wal),'pin':{'instance_id':'test','scope_chat_id':-1002,'snapshot_id':header['snapshot_id'],'capture_seq':header['watermark_change_seq'],'public_metadata':True,'gemma2_model':None,'pg_lexical_profile':{**PG_ID,'libc':'glibc 2.36-9+deb12u13','lexical_fingerprint':LOWER,'uppercase_fingerprint':UPPER}},'message_floor':f['telegram_messages'],'edit_floor':f['telegram_message_edits'],'reaction_floor':f['telegram_message_reactions'],'member_floor':f['telegram_chat_member_events'],'ask_runs_floor':f['ask_runs'],'tool_calls_floor':f['ask_tool_calls'],'chat_notes_floor':f['telegram_chat_notes'],'user_notes_floor':f['telegram_user_notes']}
    # Never overwrite previously published fixture metadata/catalog. Source
    # raw snapshot, DB and WAL remain untouched. App runtime tests copy again.
    for name in ['fixture.json','catalog.toml','runtime-fixture-evidence.json']:require(not (d/name).exists(),'runtime fixture previously published')
    with (d/'catalog.toml').open('xb') as out,v.official_catalog.open('rb') as src:shutil.copyfileobj(src,out)
    with (d/'fixture.json').open('x') as out:json.dump(fixture,out,indent=2);out.write('\n')
    record={'synthetic_only':True,'runtime_verified':False,'catalog_sha256':CATALOG_SHA,'lexical_log_sha256':LEXICAL_LOG_SHA,'storage_log_sha256':sha(v.actual_migration_log),'fixture_sha256':sha(d/'fixture.json'),'source_identity_sha256':sha(d/'source-lexical-identity.json'),'source_snapshot_sha256':sha(d/'final.jsonl'),'native_manifest_sha256':sha(d/'native-manifest.json'),'sequences_sha256':sha(d/'sequences.json')}
    with (d/'runtime-fixture-evidence.json').open('x') as out:json.dump(record,out,indent=2);out.write('\n')
    require(sha(db)==fixture['database_sha256'] and sha(wal)==fixture['wal_sha256'],'source DB/WAL changed during fixture publication')
    print(json.dumps(record,sort_keys=True))

if __name__=='__main__':main()
