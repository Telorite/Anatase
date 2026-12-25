#!/usr/bin/env python3
"""Static source-linked resolution of the known native DDL union conflict.

Inspects frozen authored preactivation CREATE TABLE/INDEX SQL only; executes
no SQL and neither constructs nor certifies a complete writable target.
"""
import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess

ROOT = Path(__file__).parent
RELATION = 'post_comment_jobs'
RUNTIME_DDL_REVISION = '5d56ad9dfe408f55d024def1a0379e9d937dfea0'
RUNTIME_DDL_PATH = 'src/features/first_comment/repo/native_schema.sql'
RUNTIME_DDL_SHA256 = '5554a6c742406e732ee92a2ef63173cba143213cf09d1823e99967e867b1ee0d'
TOKEN = re.compile(r"--[^\n]*|/\*[\s\S]*?\*/|'(?:''|[^'])*'|\"(?:\"\"|[^\"])*\"|[A-Za-z0-9_]+|[^\s]")


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def statements(sql):
    current=[]
    for tok in TOKEN.findall(sql):
        if tok.startswith('--') or tok.startswith('/*'):
            continue
        if tok == ';':
            if current:
                yield tuple(current)
                current=[]
            continue
        require(tok not in ('\"', "'", '`', '[', ']'), 'unsupported SQL quoting')
        current.append(tok if tok[0] in "'\"" else tok.lower())
    require(not current, 'authored schema statement missing semicolon')


def ident(token):
    return token.strip('"').lower()


def object_key(stmt):
    # Deliberately admit only the preactivation authored subset. A future
    # runtime trigger/sequence manifest requires a different exact gate.
    require(stmt[0]=='create', 'unexpected non-CREATE preactivation statement')
    kind=stmt[1] if len(stmt)>1 else ''
    pos=2
    if kind=='unique':
        require(stmt[pos]=='index','unsupported CREATE UNIQUE statement')
        kind='index';pos+=1
    require(kind in ('table','index'),'unsupported preactivation schema object')
    if stmt[pos:pos+3]==('if','not','exists'):
        pos+=3
    name=ident(stmt[pos]);pos+=1
    if kind=='table':
        require(stmt[pos]=='(', 'unsupported qualified or nonordinary preactivation table')
        return kind,name,name
    require(stmt[pos]=='on','unsupported index shape')
    table=ident(stmt[pos+1]);pos+=2
    require(stmt[pos]=='(','unsupported qualified or nonordinary preactivation index')
    return kind,name,table


def parent_fragment(sql):
    objects={}
    for stmt in statements(sql):
        kind,name,table=object_key(stmt)
        if table != RELATION and name != RELATION and not name.startswith(RELATION+'_'):
            continue
        require(table==RELATION,'reserved parent object name belongs to an unrelated table')
        key=(kind,name)
        require(key not in objects,f'duplicate parent schema object {key}')
        objects[key]=stmt
    require(('table',RELATION) in objects,'missing parent table')
    return objects


def require_reader_fields(expected):
    # Reader only inspects two fields via PRAGMA table_info, not exact SQL.
    # Verify both fields remain typed and discussion_chat_id NOT NULL.
    table=expected[('table',RELATION)]
    fields={}
    depth=0;current=[]
    for tok in table[3:]:
        if tok=='(':
            depth+=1
            if depth==1:continue
        elif tok==')':
            depth-=1
            if depth==0:
                if current:fields[ident(current[0])]=tuple(current[1:])
                break
        if tok==',' and depth==1:
            if current:fields[ident(current[0])]=tuple(current[1:])
            current=[]
        else:current.append(tok)
    require(fields.get('discussion_chat_id',())[:3]==('integer','not','null'),'writer DDL incompatible with typed discussion reader')
    require(fields.get('bot_comment_message_id',())[:1]==('integer',),'writer DDL incompatible with typed comment ID reader')


def validate_candidate(candidate,expected):
    require(parent_fragment(candidate)==expected,'parent table/default/check/index differs from authoritative writer DDL')


def verify(runtime_repo, candidate=None):
    runtime=subprocess.check_output(['git','-C',str(runtime_repo),'show',RUNTIME_DDL_REVISION+':'+RUNTIME_DDL_PATH])
    require(hashlib.sha256(runtime).hexdigest()==RUNTIME_DDL_SHA256,'runtime source DDL hash drift')
    expected=parent_fragment(runtime.decode())
    require(len(expected)==7 and sum(k[0]=='index' for k in expected)==6,'authoritative parent requires exact six named indexes')
    require_reader_fields(expected)
    for path in ('first_comment_snapshot_native.sql','research_storage_snapshot_native.sql'):
        validate_candidate((ROOT/path).read_text(),expected)
    read_only=(ROOT/'post_comment_jobs_read_dependency.sql').read_text()
    require(parent_fragment(read_only)!=expected,'read dependency unexpectedly equals writer definition')
    maps=[json.loads((ROOT/(g+'-native-mapping-contract.json')).read_text())['tables'][RELATION] for g in ('first-comment','research-storage','combined-archive')]
    require(maps[0]==maps[1] and maps[0]!=maps[2],'parent native mapping conflict changed')
    if candidate is not None:
        validate_candidate(candidate.read_text(),expected)
    digest=hashlib.sha256(json.dumps(sorted((k,v) for k,v in expected.items()),separators=(',',':')).encode()).hexdigest()
    return {'authoritative_relation':RELATION,'runtime_ddl_revision':RUNTIME_DDL_REVISION,'runtime_ddl_sha256':RUNTIME_DDL_SHA256,'parent_fragment_sha256':digest,'named_indexes':sorted(k[1] for k in expected if k[0]=='index'),'storage_mapping_resolution':'full_first_comment_writer','read_dependency_compatible_static':True,'candidate_parent_fragment_verified':candidate is not None,'full_runtime_verified':False,'writable_target_supported':False}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('runtime_repo',type=Path)
    parser.add_argument('--candidate',type=Path,help='authored preactivation CREATE TABLE/INDEX schema; only parent checked')
    args=parser.parse_args()
    print(json.dumps(verify(args.runtime_repo,args.candidate),sort_keys=True))


if __name__=='__main__':
    main()
