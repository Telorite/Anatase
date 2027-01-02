#!/usr/bin/env python3
"""Static baseline source union, FK closure and explicit mapping conflicts.

Does not construct a writable target or touch a database. Source catalog
from actual b1327e8b migrated synthetic database only.
"""
import hashlib,json,re,sys
from collections import defaultdict
from pathlib import Path
if not __debug__:
    raise SystemExit('asserts required')
root=Path(__file__).parent
revision='b1327e8b15720f1be08791275fc4b423c065e346'
groups=['combined-archive','derived','voice','first-comment','decision','manual-moderation',
        'spam-label','audit-action','ask-storage','core-identity','moderation-reports','avatar-storage','research-storage']
journals={'_sqlx_migrations','_anatase_poll_migrations'}
canonical=lambda obj:json.dumps(obj,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode('utf-8')
def table_norm(t):
    keys={'columns':'attname','constraints':'conname','indexes':'relname'}
    return {'name':t['name'],**{kind:sorted([{k:v for k,v in x.items() if not (kind=='columns' and k=='attnum')} for x in t[kind]],key=lambda x:x[key]) for kind,key in keys.items()}}
def mapping_norm(t):
    out=t.copy()
    for kind,key in [('defaults','column'),('constraints','name'),('indexes','name')]:
        out[kind]=sorted(out[kind],key=lambda x:x[key])
    out['target_only_checks']=sorted(out['target_only_checks'])
    return out
catalog=json.loads(Path(sys.argv[1]).read_text())
actual={t['name']:table_norm(t) for t in catalog['tables']}
assert len(actual)==len(catalog['tables'])==66
source=defaultdict(list);mappings=defaultdict(list)
for group in groups:
    j=json.loads((root/(group+'-source-contract.json')).read_text())
    m=json.loads((root/(group+'-native-mapping-contract.json')).read_text())
    assert j['source_revision']==m['source_revision']==revision,group
    names={t['name'] for t in j['tables']}
    assert len(names)==len(j['tables']) and names==set(m['tables']),group
    for t in j['tables']:
        name=t['name'];norm=table_norm(t)
        assert actual[name]==norm,(group,name,'source definition drift')
        source[name].append(group)
        mappings[name].append((group,mapping_norm(m['tables'][name])))
assert set(source)==set(actual)-journals,('missing',set(actual)-journals-set(source),'extra',set(source)-set(actual))
prov=json.loads((root/'source-journal-contract.json').read_text())
assert prov['source_revision']==revision
assert {t['name'] for t in prov['tables']}==journals
for t in prov['tables']:assert table_norm(t)==actual[t['name']]
fks=[]
for name in sorted(source):
    for c in actual[name]['constraints']:
        if c['contype']!='f':continue
        ref=re.search(r'REFERENCES (?:public\.)?([a-z_][a-z0-9_]*)\(',c['definition'])
        assert ref,(name,c)
        parent=ref.group(1)
        assert parent in source,(name,parent,'forward FK leaves source-data closure')
        fks.append((name,parent,c['conname']))
sequences=[(name,c['attname']) for name in sorted(source) for c in actual[name]['columns'] if c['attidentity'] or (c['default_expression'] or '').startswith('nextval(')]
unsupported=[]
for table,column in sequences:
    pk=next(c['definition'] for c in actual[table]['constraints'] if c['contype']=='p')
    if pk!=f'PRIMARY KEY ({column})':unsupported.append((table,column))
collisions={}
for name,variants in mappings.items():
    by_hash=defaultdict(list)
    for group,m in variants:by_hash[hashlib.sha256(canonical(m)).hexdigest()].append(group)
    if len(by_hash)>1:collisions[name]=list(by_hash.values())
union_sha=hashlib.sha256(canonical([actual[n] for n in sorted(source)])).hexdigest()
result={'source_revision':revision,'canonical_tables':len(actual),'data_table_drafts':len(source),'source_only_journals':sorted(journals),'source_union_sha256':union_sha,'draft_groups':len(groups),'overlap_tables':sum(len(v)>1 for v in source.values()),'physical_fk_edges':len(fks),'self_fk_edges':[e for e in fks if e[0]==e[1]],'owned_sequence_columns':len(sequences),'non_pk_sequence_columns':unsupported,'native_mapping_conflicts':collisions,'forward_fk_closed':True,'writable_target_supported':False}
print(json.dumps(result,sort_keys=True))
assert len(fks)==31
assert len(sequences)==33
assert unsupported==[('telegram_profile_identity_observations','observation_id')]
# The read-dependency post_comment_jobs mapping cannot be silently merged
# with the authored full writer target. Any new conflict must be classified.
assert set(collisions)=={'post_comment_jobs'},collisions
