#!/usr/bin/env python3
"""Distinct corrective66 + document receipt epoch, exact pinned sources only."""
import argparse, hashlib, json, re, subprocess, sys, tempfile
from pathlib import Path
from check_post_comment_authoritative_ddl import require
ROOT=Path(__file__).parent
REV='8f7d171d78b4b9dde47654072230b22eaa6c5f95'
MIG='migrations/20261222193000_voice_document_delivery_fence.sql'
MIG_SHA='da030c4fd3c4cc35e0724f9c50600aba00622749ac5d7600b7b9699c2aa978ed'
RUNTIME='src/features/voice/repo/embedded.rs'
RUNTIME_SHA='6ff2362074be84357e4a14a31d6f2ac4ab845c205d6a6e36c04206c36783568d'
T='voice_transcription_jobs'
# Expected exact PG16 deparse is checked against an actual pinned disposable
# database before import; this is never accepted from an arbitrary source.
CHECKS={
 'voice_transcription_jobs_document_receipt_check': "CHECK ((((full_text_delivery_state IS NULL) AND (full_text_message_id IS NULL)) OR ((full_text_delivery_state IS NOT NULL) AND (full_text_delivery_state = ANY (ARRAY['sending'::text, 'rejected'::text, 'unknown'::text])) AND (full_text_message_id IS NULL) AND (full_text_file_id IS NULL)) OR ((full_text_delivery_state IS NOT NULL) AND (full_text_delivery_state = 'confirmed'::text) AND (full_text_message_id IS NOT NULL) AND (full_text_message_id > 0) AND (full_text_file_id IS NOT NULL) AND (length(full_text_file_id) > 0))))",
 'voice_transcription_jobs_document_phase_check': "CHECK (((full_text_delivery_state IS NULL) OR ((full_text_delivery_state = 'sending'::text) AND (status = 'delivering'::text)) OR ((full_text_delivery_state = 'confirmed'::text) AND (status = ANY (ARRAY['delivering'::text, 'sent'::text, 'delivery_unknown'::text]))) OR ((full_text_delivery_state = ANY (ARRAY['rejected'::text, 'unknown'::text])) AND (status = ANY (ARRAY['delivering'::text, 'delivery_unknown'::text])))))",
}
def exact(repo,path,sha=None):
    value=subprocess.check_output(['git','-C',str(repo),'show',REV+':'+path]);require(sha is None or hashlib.sha256(value).hexdigest()==sha,'exact voice source migration drift');return value.decode()
def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('gemma_source_repo',type=Path);ap.add_argument('gemma_runtime_repo',type=Path);ap.add_argument('ask_source_repo',type=Path);ap.add_argument('report_source_repo',type=Path);ap.add_argument('voice_repo',type=Path);ap.add_argument('out',type=Path);a=ap.parse_args();d=a.out
    with tempfile.TemporaryDirectory(prefix='composite-voice-v3-') as tmp:
        q=Path(tmp)
        subprocess.check_call([sys.executable,str(ROOT/'prepare_composite_v2.py'),*[str(x) for x in (a.gemma_source_repo,a.gemma_runtime_repo,a.ask_source_repo,a.report_source_repo,q)]])
        sc=json.loads((q/'composite-v2-source-contract.json').read_text());mc=json.loads((q/'composite-v2-native-mapping-contract.json').read_text());e=json.loads((q/'composite-v2-fixture-expected.json').read_text())
        ddl=(q/'native-runtime.sql').read_text();fixture=(q/'composite-v2-source-fixture.sql').read_text()
    require(len(sc['tables'])==66 and e['total_rows']==287 and e['table_counts'][T]==7,'corrective66 baseline drift')
    source=exact(a.voice_repo,MIG,MIG_SHA);rust=exact(a.voice_repo,RUNTIME,RUNTIME_SHA)
    old=re.search(r'pub const NATIVE_VOICE_JOBS_DDL:&str="(.*?)";',rust,re.S).group(1)
    replacement=re.search(r'NATIVE_VOICE_JOBS_DDL\.replace\(" UNIQUE\(chat_id,message_id\)",\s*"(.*?)"\)',rust,re.S).group(1)
    require(ddl.count(old)==1 and old.count(' UNIQUE(chat_id,message_id)')==1,'exact old native voice DDL drift')
    ddl=ddl.replace(old,old.replace(' UNIQUE(chat_id,message_id)',replacement))
    native_checks=[line.strip().rstrip(',') for line in replacement.splitlines() if line.strip().startswith('CHECK(')]
    require(len(native_checks)==2,'new exact native voice checks drift')
    t=next(t for t in sc['tables'] if t['name']==T);require(t['columns'][-1]['attnum']==35,'source voice column drift')
    for i,(name,ty) in enumerate([('full_text_delivery_state','text'),('full_text_message_id','integer')],36):
        t['columns'].append(dict(type=ty,attnum=i,attname=name,attnotnull=False,attidentity='',attgenerated='',default_expression=None))
    for (name,pg),native in zip(CHECKS.items(),native_checks):
        t['constraints'].append(dict(conname=name,contype='c',definition=pg,condeferred=False,condeferrable=False))
        mc['tables'][T]['constraints'].append(dict(name=name,postgres=pg,disposition='authored_native_check',native_check=native))
    sc['voice_document_source_revision']=mc['voice_document_source_revision']=REV
    mc['runtime_verified']=False
    fixture+='\n'+(ROOT/'voice_v3_legacy_extra.sql').read_text()+'\nBEGIN;\n'+source+'\nCOMMIT;\n'+(ROOT/'voice_v3_post_upgrade.sql').read_text()
    e['table_counts'][T]+=5;e['total_rows']+=5
    f=next(f for f in e['source_sequence_floors'] if f['table']==T);require(f['last_value']==10,'voice identity floor drift');f['last_value']+=5
    require((len(sc['tables']),e['total_rows'],e['fk_count'],len(e['source_sequence_floors']))==(66,292,32,33),'v3 source shape drift')
    for name,value in [('composite-voice-v3-source-contract.json',sc),('composite-voice-v3-native-mapping-contract.json',mc),('composite-voice-v3-fixture-expected.json',e)]:
        with (d/name).open('x') as out:json.dump(value,out,indent=2);out.write('\n')
    for name,value in [('native-runtime.sql',ddl),('composite-voice-v3-source-fixture.sql',fixture),('composite-voice-v3-upgrade.sql',source)]:
        with (d/name).open('x') as out:out.write(value)
    print('candidate_composite_voice_v3_tables=66 rows=292 fk=32 floors=33 actual_verified=false')
if __name__=='__main__':main()
