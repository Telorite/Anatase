#!/usr/bin/env python3
"""Build a distinct, exact, full synthetic source epoch; no database IO."""
import argparse, json, tempfile
from pathlib import Path
from prepare_gemma2_v2_rehearsal import produce
from prepare_ask_delivery_v2_source import contract, git_bytes, MIG as ASK_MIG, MIG_SHA as ASK_SHA, DDL as ASK_DDL, DDL_SHA as ASK_DDL_SHA, REV as ASK_REV
from prepare_report_delivery_v2 import exact, MIG as REPORT_MIG, MIG_SHA as REPORT_SHA, DDL as REPORT_DDL, DDL_SHA as REPORT_DDL_SHA, REV as REPORT_REV, OLD, NEW, PG, tokens
from check_post_comment_authoritative_ddl import require
ROOT=Path(__file__).parent

def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('gemma_source_repo',type=Path);ap.add_argument('gemma_runtime_repo',type=Path)
    ap.add_argument('ask_source_repo',type=Path);ap.add_argument('report_source_repo',type=Path)
    ap.add_argument('out',type=Path);a=ap.parse_args();d=a.out
    with tempfile.TemporaryDirectory(prefix='composite-v2-') as tmp:
        q=Path(tmp);produce(a.gemma_source_repo,a.gemma_runtime_repo,q,True)
        sc=json.loads((q/'gemma2-v2-source-contract.json').read_text())
        mc=json.loads((q/'gemma2-v2-native-mapping-contract.json').read_text())
        e=json.loads((q/'gemma2-v2-fixture-expected.json').read_text())
        ddl=(q/'native-runtime.sql').read_text()
        fixture=(q/'gemma2-v2-source-fixture.sql').read_text()
    ask=git_bytes(a.ask_source_repo,ASK_MIG,ASK_SHA).decode()
    askddl=git_bytes(a.ask_source_repo,ASK_DDL,ASK_DDL_SHA).decode()
    report=exact(a.report_source_repo,REPORT_MIG,REPORT_SHA)
    reportddl=exact(a.report_source_repo,REPORT_DDL,REPORT_DDL_SHA)
    require(len(sc['tables'])==65 and e['total_rows']==240,'Gemma65 baseline drift')
    contract(sc,mc)
    t=next(t for t in sc['tables'] if t['name']=='telegram_report_deliveries')
    next(c for c in t['constraints'] if c['conname']=='telegram_report_deliveries_status_check')['definition']=PG
    c=next(c for c in mc['tables']['telegram_report_deliveries']['constraints'] if c['name']=='telegram_report_deliveries_status_check')
    c.update(postgres=PG,native_check=NEW)
    sc['report_delivery_source_revision']=mc['report_delivery_source_revision']=REPORT_REV
    require(ddl.count(OLD)==1,'native report legacy check drift')
    ddl=ddl.replace(OLD,NEW)
    expected={tokens(s.strip()) for s in reportddl.split(';') if s.strip()}
    actual={tokens(s.strip()) for s in ddl.split(';') if s.strip() and s.strip().startswith(('CREATE TABLE telegram_report','CREATE INDEX telegram_report'))}
    require(expected==actual,'exact report runtime DDL drift')
    ddl+=askddl
    fixture+='\n'+(ROOT/'report_delivery_v2_legacy_extra.sql').read_text()+'\nBEGIN;\n'+ask+'\nCOMMIT;\n'+(ROOT/'ask_delivery_extra_source_fixture.sql').read_text()+'\nBEGIN;\n'+report+'\nCOMMIT;\n'+(ROOT/'report_delivery_v2_post_upgrade.sql').read_text()
    e['table_counts']['ask_gateway_delivery']=13
    for table,n in [('ask_gateway_invocations',13),('ask_runs',10),('telegram_reports',3),('telegram_report_deliveries',8)]:
        e['table_counts'][table]+=n
    e['total_rows']=sum(e['table_counts'].values());e['fk_count']+=1
    for f in e['source_sequence_floors']:
        if f['table']=='ask_runs':f['last_value']+=10
        if f['table']=='telegram_reports':f['last_value']+=3
    require((len(sc['tables']),len(e['table_counts']),e['total_rows'],e['fk_count'],len(e['source_sequence_floors']))==(66,66,287,32,33),'composite shape drift')
    for name,value in [('composite-v2-source-contract.json',sc),('composite-v2-native-mapping-contract.json',mc),('composite-v2-fixture-expected.json',e)]:
        with (d/name).open('x') as out:json.dump(value,out,indent=2);out.write('\n')
    for name,value in [('native-runtime.sql',ddl),('composite-v2-source-fixture.sql',fixture),('composite-ask-upgrade.sql',ask),('composite-report-upgrade.sql',report)]:
        with (d/name).open('x') as out:out.write(value)
    print('candidate_composite_v2_tables=66 rows=287 fk=32 floors=33 actual_verified=false')
if __name__=='__main__':main()
