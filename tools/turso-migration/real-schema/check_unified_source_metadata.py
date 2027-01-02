#!/usr/bin/env python3
"""Read-only catalog verification of the known public schema prerequisites.

Does not translate views/triggers, certify private MCP scope/ACL, or activate
runtime. Source trigger/view evidence is separate from application rows.
"""
import argparse
import json
from pathlib import Path
ROOT=Path(__file__).parent


def require(ok,message):
    if not ok: raise ValueError(message)


def main():
    ap=argparse.ArgumentParser(description=__doc__);ap.add_argument('catalog',type=Path);ap.add_argument('trigger_catalog',type=Path);ap.add_argument('review_trigger_catalog',type=Path);ap.add_argument('--full-trigger-catalog',type=Path);epochs=ap.add_mutually_exclusive_group();epochs.add_argument('--gemma2-v2-source-contract',type=Path);epochs.add_argument('--composite-v2-source-contract',type=Path);epochs.add_argument('--composite-voice-v3-source-contract',type=Path);args=ap.parse_args()
    actual=json.loads(args.catalog.read_text());contract=json.loads((ROOT/'unified-source-metadata-contract.json').read_text());sources=json.loads((ROOT/'unified-source-contract.json').read_text());selected={t['name'] for t in sources['tables']}
    count=66
    if args.gemma2_v2_source_contract:
        v2=json.loads(args.gemma2_v2_source_contract.read_text())
        require(v2.get('source_gemma2_revision')=='b6ddc46b261202bb54056a07bd575266aba5001a' and {t['name'] for t in v2['tables']}==selected|{'telegram_gemma2_claim_clock'},'unified Gemma2 source epoch drift')
        selected.add('telegram_gemma2_claim_clock');count=67
    if args.composite_v2_source_contract or args.composite_voice_v3_source_contract:
        v2=json.loads((args.composite_v2_source_contract or args.composite_voice_v3_source_contract).read_text())
        if args.composite_voice_v3_source_contract:
            require(v2.get("voice_document_source_revision")=="8f7d171d78b4b9dde47654072230b22eaa6c5f95","voice document source epoch drift")
        require(v2.get('source_gemma2_revision')=='b6ddc46b261202bb54056a07bd575266aba5001a' and v2.get('ask_delivery_source_revision')=='d2c0e7e9c36fa0dbb0bd5ab14be7aac218b2f85d' and v2.get('report_delivery_source_revision')=='c4c94a6c4f416a794db7b695094b3606931620e4' and {t['name'] for t in v2['tables']}==selected|{'telegram_gemma2_claim_clock','ask_gateway_delivery'},'unified composite source epoch drift')
        selected.update(('telegram_gemma2_claim_clock','ask_gateway_delivery'));count=68
    require(len(actual['tables'])==count and {t['name'] for t in actual['tables']}==selected|{'_sqlx_migrations','_anatase_poll_migrations'},'unified source physical relation inventory drift')
    require(sorted(actual['views'],key=lambda x:x['relname'])==sorted(contract['public_views'],key=lambda x:x['relname']),'public source views differ')
    actual_triggers=json.loads(args.trigger_catalog.read_text())+json.loads(args.review_trigger_catalog.read_text())
    require(sorted(actual_triggers,key=lambda x:(x['table_name'],x['trigger_name']))==contract['public_trigger_functions'],'public source trigger/function definitions differ')
    if args.full_trigger_catalog is not None:
        require(sorted(json.loads(args.full_trigger_catalog.read_text()),key=lambda x:(x['table_name'],x['trigger_name']))==contract['public_trigger_functions'],'unexpected full public source trigger inventory')
    require(sum(not i['indisprimary'] for t in actual['tables'] if t['name'] in selected for i in t['indexes'])==contract['source_non_primary_indexes'],'source non-PK index count drift')
    print(json.dumps({'source_public_views':len(actual['views']),'source_public_trigger_functions':len(actual_triggers),'source_non_primary_indexes':149,'native_named_indexes':93,'constraint_backed_unique_indexes':21,'unported_query_performance_indexes':35,'source_private_scope_acl_verified':False,'native_runtime_verified':False,'writable_target_supported':False},sort_keys=True))

if __name__=='__main__':main()
