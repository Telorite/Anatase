#!/usr/bin/env python3
"""Separate exact report delivery source epoch; actual PG gate required."""
import argparse, hashlib, json, re, subprocess
from pathlib import Path
ROOT=Path(__file__).parent
REV='c4c94a6c4f416a794db7b695094b3606931620e4'
MIG='migrations/20261222190100_report_delivery_fence.sql'
DDL='src/features/reports/native_schema.sql'
MIG_SHA='f2b94e3f53094264ed1073e8b4c8bb499bf854e41ec5459a0abc86cabd89aee8'
DDL_SHA='00a4ae43b6c73bcd2a81ba67f2b7ddd0400c83823c1d089cbdc93ac64a2b4652'
OLD="CHECK(status IN ('pending','processing','sent','unreachable','failed'))"
STATES=('pending','processing','sending','sent','unreachable','failed','delivery_unknown','accepted_unaddressable')
NEW="CHECK(status IN ("+','.join("'"+s+"'" for s in STATES)+"))"
PG="CHECK ((status = ANY (ARRAY["+", ".join("'"+s+"'::text" for s in STATES)+"])))"
def exact(repo,path,sha):
    b=subprocess.check_output(['git','-C',str(repo),'show',REV+':'+path])
    if hashlib.sha256(b).hexdigest()!=sha: raise ValueError(f'pinned report source drift: {path}')
    return b.decode()
def tokens(sql):
    return tuple(re.findall(r"'(?:''|[^'])*'|[A-Za-z0-9_]+|[^\s]",sql))
def main():
    ap=argparse.ArgumentParser(description=__doc__);ap.add_argument('source_repo',type=Path);ap.add_argument('out',type=Path);a=ap.parse_args();d=a.out
    source=exact(a.source_repo,MIG,MIG_SHA);authored=exact(a.source_repo,DDL,DDL_SHA)
    ddl=(ROOT/'moderation_reports_snapshot_native.sql').read_text()
    if ddl.count(OLD)!=1: raise ValueError('legacy native check drift')
    ddl=ddl.replace(OLD,NEW)
    # Exact two report tables and three indexes from runtime, regardless of
    # statement order. Never synthesize a writable schema from PG DDL.
    expected={tokens(s.strip()) for s in authored.split(';') if s.strip()}
    actual={tokens(s.strip()) for s in ddl.split(';') if s.strip() and re.match(r'CREATE (?:TABLE|INDEX) telegram_report',s.strip())}
    if expected!=actual: raise ValueError('report runtime DDL drift')
    sc=json.loads((ROOT/'moderation-reports-source-contract.json').read_text())
    mc=json.loads((ROOT/'moderation-reports-native-mapping-contract.json').read_text())
    t=next(t for t in sc['tables'] if t['name']=='telegram_report_deliveries')
    next(c for c in t['constraints'] if c['conname']=='telegram_report_deliveries_status_check')['definition']=PG
    c=next(c for c in mc['tables']['telegram_report_deliveries']['constraints'] if c['name']=='telegram_report_deliveries_status_check')
    c.update(postgres=PG,native_check=NEW)
    sc['report_delivery_source_revision']=mc['report_delivery_source_revision']=REV
    mc['runtime_verified']=False
    for name,obj in [('report-v2-source-contract.json',sc),('report-v2-native-mapping-contract.json',mc)]:
        with (d/name).open('x') as f:json.dump(obj,f,indent=2);f.write('\n')
    fixture=(ROOT/'moderation_reports_source_fixture.sql').read_text()+'\n'+(ROOT/'report_delivery_v2_legacy_extra.sql').read_text()+'\nBEGIN;\n'+source+'\nCOMMIT;\n'+(ROOT/'report_delivery_v2_post_upgrade.sql').read_text()
    for name,value in [('native-runtime.sql',ddl),('report-v2-source-fixture.sql',fixture),('report-v2-source-upgrade.sql',source)]:
        with (d/name).open('x') as f:f.write(value)
    print('candidate_report_v2_tables=6 rows=30 fk=1 floors=4 actual_catalog_verified=false')
if __name__=='__main__':main()
