#!/usr/bin/env python3
"""Prepare one coherent synthetic source fixture, never merge DB artifacts.

Shared profile/chat/message parents and sequence allocations are explicit.
Do not execute the output except against a fresh disposable b1327e8b PG16
fixture before the exact unified source capture. It includes the pinned
voice-v2 source upgrade. No live workers, providers or real user data.
"""
import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess

ROOT=Path(__file__).parent
VOICE_REV='77e4729cfb8c220df49a69c9c5ab0f3a39a05172'
VOICE_PATH='migrations/20261222170000_voice_preview_delivery_fence.sql'
VOICE_SHA='5de70a9dfd819e07058ac4999cc56346fd9e61b50243ab8ae5144d09fa3c922a'
BASE=('source_fixture.sql','reaction_source_fixture.sql','membership_source_fixture.sql','combined_archive_typed_pending_fixture.sql','decision_source_fixture.sql','audit_action_source_fixture.sql','combined_decision_pre_label_fixture.sql','spam_label_source_fixture.sql','combined_decision_extra_fixture.sql','moderation_reports_source_fixture.sql','combined_decision_avatar_review_source_fixture.sql')


def require(ok,message):
    if not ok: raise ValueError(message)


def first_comment_offset(text):
    # The first two post_comment_jobs are retained archive read-reference rows
    # 1/2. Keep them intact. Add first-comment jobs 3..15 in distinct chat/channel
    # and explicitly offset ONLY known first-field parent IDs in child fixture.
    start='INSERT INTO public.post_comment_job_operator_audit'
    require(text.count(start)>=1,'first-comment fixture parent/child split drift')
    parent,children=text.split(start,1)
    require(parent.count('VALUES(-1004242,101,-1005252,1101')==1,'first-comment collision fixture drift')
    parent=parent.replace('-1004242','-1004244').replace('-1005252','-1005254')
    children=start+children.replace('-1005252','-1005254')
    children,n=re.subn(r'(?m)^([ \t]*(?:VALUES)?\()([0-9]+)(?=,)',lambda m:m.group(1)+str(int(m.group(2))+2),children)
    # Exactly 8 audit parent refs (6 retained+2 reservations), 5 linked
    # generation refs (4 retained+1 collision), 10 history refs (7 +3).
    require(n==23,'first-comment child explicit parent-ID reference count drift')
    return parent+children


def research_offset(text):
    # Only first VALUES item is the job FK, including inline deleted/rollback
    # reservation INSERT statements. Do not shift message IDs/arrays.
    text,n1=re.subn(r'VALUES\(([0-9]+)(?=,)',lambda m:'VALUES('+str(int(m.group(1))+2),text)
    text,n2=re.subn(r'(?m)^([ \t]*\()([0-9]+)(?=,)',lambda m:m.group(1)+str(int(m.group(2))+2),text)
    require(n1+n2==7,'research parent-ID reference count drift')
    return text


def prepare(voice_repo):
    parts=[]; evidence=[]
    def add(name,data,transformation='verbatim'):
        raw=(ROOT/name).read_bytes() if (ROOT/name).exists() else data
        if isinstance(data,str): data=data.encode()
        require(isinstance(raw,bytes),'fixture input type')
        evidence.append({'source':name,'source_sha256':hashlib.sha256(raw).hexdigest(),'emitted_sha256':hashlib.sha256(data).hexdigest(),'transformation':transformation})
        parts.append(b'\n-- Unified fixture part: '+name.encode()+b'\n'+data+b'\n')
    def verbatim(name):add(name,(ROOT/name).read_bytes())
    for name in BASE:verbatim(name)
    verbatim('derived_source_fixture.sql')
    verbatim('voice_source_fixture.sql')
    migration=subprocess.check_output(['git','-C',str(voice_repo),'show',VOICE_REV+':'+VOICE_PATH])
    require(hashlib.sha256(migration).hexdigest()==VOICE_SHA,'voice-v2 source upgrade digest drift')
    add(VOICE_PATH,migration,'exact incremental upgrade after old voice rows')
    verbatim('manual_moderation_source_fixture.sql')
    name='first_comment_source_fixture.sql';add(name,first_comment_offset((ROOT/name).read_text()),'preserve archive parent IDs 1/2, isolated chat/channel, offset child job FKs by 2')
    name='research_storage_source_fixture.sql';add(name,research_offset((ROOT/name).read_text()),'offset linked job FKs by 2 only')
    name='ask_storage_source_fixture.sql';text=(ROOT/name).read_text();start='INSERT INTO ask_conversation_memory(';require(text.count(start)==1,'Ask profile/child split drift');add(name,'SET timezone=\'Europe/Helsinki\';\n'+text[text.index(start):],'reuse existing combined32 profile parents')
    name='core_identity_source_fixture.sql';text=(ROOT/name).read_text();start='INSERT INTO telegram_user_profiles(';end='INSERT INTO telegram_profile_identity_observations(';require(text.count(start)==1 and text.index(start)<text.index(end),'core profile reuse split drift');add(name,text[:text.index(start)]+text[text.index(end):],'reuse existing combined32 profile parents, preserve all other source statements')
    # Exact expected physical relations/rows and references are checked by
    # separate source/target gates before any runtime selection.
    sql=(b'-- Synthetic unified source fixture; fresh disposable actual source only.\n'+b''.join(parts)).rstrip(b'\n')+b'\n'
    return sql,{'format':'anatase-unified-synthetic-fixture-v1','source_revision':'b1327e8b15720f1be08791275fc4b423c065e346','incremental_revision':VOICE_REV,'parts':evidence,'fixture_sha256':hashlib.sha256(sql).hexdigest(),'runtime_supported':False}


def main():
    ap=argparse.ArgumentParser(description=__doc__);ap.add_argument('voice_repo',type=Path);ap.add_argument('--out',type=Path,required=True);ap.add_argument('--manifest',type=Path,required=True);args=ap.parse_args()
    sql,manifest=prepare(args.voice_repo)
    with args.out.open('xb') as f:f.write(sql)
    with args.manifest.open('x') as f:json.dump(manifest,f,indent=2);f.write('\n')
    print(json.dumps({'fixture_sha256':manifest['fixture_sha256'],'parts':len(manifest['parts']),'runtime_supported':False},sort_keys=True))

if __name__=='__main__':main()
