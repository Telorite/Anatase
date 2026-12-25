#!/usr/bin/env python3
"""Compile an exact offline source/mapping union, not a PG DDL translator.

Each input is a locally authored, already individually rehearsed contract.
Only the classified post_comment_jobs read-vs-writer mapping may differ.
Voice-v2 uses the separately pinned actual incremental source contract.
"""
import argparse
import json
from pathlib import Path
import re

ROOT=Path(__file__).parent
GROUPS=('combined-decision-avatar-review','derived','voice-v2','manual-moderation','research-storage','ask-storage','core-identity')
JOURNALS={'_sqlx_migrations','_anatase_poll_migrations'}


def require(ok,message):
    if not ok: raise ValueError(message)


def normal(t):
    key={'columns':'attname','constraints':'conname','indexes':'relname'}
    return {k:sorted([{a:b for a,b in x.items() if not (k=='columns' and a=='attnum')} for x in t[k]],key=lambda x:x[v]) for k,v in key.items()}


def normalized_mapping(m):
    return {**m, 'defaults':sorted(m['defaults'],key=lambda x:x['column']), 'constraints':sorted(m['constraints'],key=lambda x:x['name']), 'indexes':sorted(m['indexes'],key=lambda x:x['name']), 'target_only_checks':sorted(m['target_only_checks'])}


def prepare():
    source={}; mappings={}; owners={}; collisions=[]
    for group in GROUPS:
        sc=json.loads((ROOT/(group+'-source-contract.json')).read_text())
        mc=json.loads((ROOT/(group+'-native-mapping-contract.json')).read_text())
        require(sc['source_revision']==mc['source_revision']=='b1327e8b15720f1be08791275fc4b423c065e346','source revision drift')
        require(set(mc['tables'])=={t['name'] for t in sc['tables']},'mapping table set drift')
        for table in sc['tables']:
            name=table['name']; new=normalized_mapping(mc['tables'][name])
            if name in source:
                require(normal(source[name])==normal(table),f'source contract overlap differs {name}')
                if normalized_mapping(mappings[name])!=new:
                    require(name=='post_comment_jobs' and group=='research-storage' and owners[name]=='combined-decision-avatar-review','unclassified native mapping collision')
                    collisions.append((name,owners[name],group)); mappings[name]=mc['tables'][name]; owners[name]=group
            else:
                source[name]=table;mappings[name]=mc['tables'][name];owners[name]=group
    require(len(source)==64 and not set(source)&JOURNALS,'unified source selection drift')
    require(collisions==[('post_comment_jobs','combined-decision-avatar-review','research-storage')],'post_comment parent resolution drift')
    fks=[]; sequences=[]
    for name in sorted(source):
        for c in source[name]['constraints']:
            if c['contype']=='f':
                m=re.search(r'REFERENCES (?:public\.)?([a-z_][a-z0-9_]*)\(',c['definition'])
                require(m and m.group(1) in source,'unified FK leaves selection')
                fks.append((name,m.group(1),c['conname']))
        for c in source[name]['columns']:
            if c['attidentity'] or (c['default_expression'] or '').startswith('nextval('):sequences.append((name,c['attname']))
    require(len(fks)==31 and [e for e in fks if e[0]==e[1]]==[('manual_moderation_actions','manual_moderation_actions','manual_moderation_actions_supersedes_action_id_fkey')],'unified physical FK topology drift')
    require(len(sequences)==33,'unified source allocator count drift')
    canonical={'source_revision':'b1327e8b15720f1be08791275fc4b423c065e346','source_incremental_revision':'77e4729cfb8c220df49a69c9c5ab0f3a39a05172','tables':[source[n] for n in sorted(source)]}
    mapping={'source_revision':canonical['source_revision'],'source_incremental_revision':canonical['source_incremental_revision'],'notes':'Unified preactivation storage-only; explicit first-comment writer parent mapping; source trigger effects recorded, runtime not certified.','tables':{n:mappings[n] for n in sorted(mappings)}}
    return canonical,mapping,{'table_count':len(source),'physical_fk_edges':fks,'owned_sequence_columns':sequences,'native_parent_resolution':collisions,'canonical_source_journals':sorted(JOURNALS),'runtime_supported':False}


def main():
    ap=argparse.ArgumentParser(description=__doc__);ap.add_argument('--out-dir',type=Path,required=True);args=ap.parse_args()
    sc,mc,evidence=prepare()
    for name,value in [('unified-source-contract.json',sc),('unified-native-mapping-contract.json',mc),('unified-source-topology.json',evidence)]:
        # Explicit output directory owned by caller; never overwrite existing proof.
        with (args.out_dir/name).open('x') as out:json.dump(value,out,indent=2);out.write('\n')
    print(json.dumps({'table_count':evidence['table_count'],'fk_count':len(evidence['physical_fk_edges']),'sequence_count':len(evidence['owned_sequence_columns']),'runtime_supported':False},sort_keys=True))

if __name__=='__main__':main()
