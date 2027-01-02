#!/usr/bin/env python3
"""Check every source default/constraint/index has an explicit mapping.

SQLite parses the frozen authored DDL only for metadata comparison.
Pinned Turso execution and constraint behavior are proven independently
by the actual migrated schema Rust integration test. No PG translation.
"""
import json
import re
import sqlite3
import sys
from collections import Counter
from pathlib import Path
if not __debug__:
    raise SystemExit('rehearsal checks require Python asserts enabled')
root=Path(__file__).parent
source=json.loads((Path(sys.argv[2]) if len(sys.argv)>2 else root/"source-contract.json").read_text())
mapping=json.loads((Path(sys.argv[3]) if len(sys.argv)>3 else root/"native-mapping-contract.json").read_text())
assert source["source_revision"]==mapping["source_revision"]
assert {t["name"] for t in source["tables"]}==set(mapping["tables"])

def tokens(sql):
    # Preserve quoted literals precisely; normalize whitespace, keyword
    # and identifier case only, like the staged runtime DDL check.
    return tuple(tok if tok[0] in "'\"" else tok.lower()
                 for tok in re.findall(r"'(?:''|[^'])*'|\"(?:\"\"|[^\"])*\"|[A-Za-z0-9_]+|[^\s]",sql))
def occurs(needle,haystack):
    return any(haystack[i:i+len(needle)]==needle for i in range(len(haystack)-len(needle)+1))
def columns_from_constraint(text):
    m=re.fullmatch(r"(?:PRIMARY KEY|UNIQUE) \(([a-z_0-9, ]+)\)",text)
    assert m, text
    return tuple(x.strip() for x in m.group(1).split(","))
def quote(name):
    assert re.fullmatch(r"[a-z_][a-z_0-9]*",name),name
    return '"'+name+'"'

db=sqlite3.connect(":memory:")
db.executescript(Path(sys.argv[1]).read_text())
summary=Counter()
expected_named_indexes=set()
for table in source["tables"]:
    name=table["name"]; m=mapping["tables"][name]
    fields={r[1]:r for r in db.execute(f"PRAGMA table_info({quote(name)})")}
    ddl=db.execute("SELECT sql FROM sqlite_schema WHERE type='table' AND name=?",(name,)).fetchone()[0]
    actual_tokens=tokens(ddl)
    source_defaults={c["attname"]:c["default_expression"] for c in table["columns"] if c["default_expression"] is not None}
    assert {x["column"]:x["postgres"] for x in m["defaults"]}==source_defaults,name
    assert len(m["defaults"])==len(source_defaults),name
    native_defaults={}
    for x in m["defaults"]:
        status=x["disposition"];summary[status]+=1
        if status=="native_constant_default":
            native_defaults[x["column"]]=x["native_default"]
        elif status=="native_autoincrement_floor":
            assert "autoincrement" in actual_tokens and fields[x["column"]][5]==1,name
        else:
            assert status in ("explicit_value_required_no_native_default","read_dependency_no_writer"),status
    # This rejects unclassified extra native SQL defaults, not just missing ones.
    assert {n:r[4] for n,r in fields.items() if r[4] is not None}==native_defaults,name
    source_constraints={c["conname"]:c["definition"] for c in table["constraints"]}
    assert {c["name"]:c["postgres"] for c in m["constraints"]}==source_constraints,name
    assert len(m["constraints"])==len(source_constraints),name
    pk=tuple(r[1] for r in sorted(fields.values(),key=lambda r:r[5]) if r[5]>0)
    uniques=set()
    for idx in db.execute(f"PRAGMA index_list({quote(name)})"):
        if idx[2] and not idx[4]:
            # SQLite autoindex names use the ordinary allowlist.
            uniques.add(tuple(r[2] for r in db.execute(f"PRAGMA index_info({quote(idx[1])})")))
    expected_checks=[]
    for c in m["constraints"]:
        status=c["disposition"];summary[status]+=1
        if status=="authored_native_check":expected_checks.append(c["native_check"])
        elif status=="native_primary_key":assert pk==columns_from_constraint(c["postgres"]),name
        elif status=="native_unique":assert columns_from_constraint(c["postgres"]) in uniques,name
        else:assert status=="native_immediate_fk_direct_final_only",status
    expected_checks+=m["target_only_checks"]
    assert actual_tokens.count("check")==len(expected_checks),(name,expected_checks)
    for check in expected_checks:
        assert occurs(tokens(check),actual_tokens),(name,check)
    summary["target_only_checks"]+=len(m["target_only_checks"])
    source_indexes={i["relname"]:i["definition"] for i in table["indexes"]}
    assert {i["name"]:i["postgres"] for i in m["indexes"]}==source_indexes,name
    assert len(m["indexes"])==len(source_indexes),name
    for i in m["indexes"]:
        status=i["disposition"];summary[status]+=1
        if status=="authored_native_index":
            expected_named_indexes.add(i["name"])
            r=db.execute("SELECT sql FROM sqlite_schema WHERE type='index' AND name=?",(i["name"],)).fetchone()
            assert r and tokens(r[0])==tokens(i["native_index"]),i["name"]
        elif status=="unported_query_performance_index":
            assert db.execute("SELECT 1 FROM sqlite_schema WHERE type='index' AND name=?",(i["name"],)).fetchone() is None,i["name"]
        else:assert status in ("native_primary_key","native_unique"),status
# Autoindexes are already validated semantically by PK/UNIQUE checks.
assert {r[0] for r in db.execute("SELECT name FROM sqlite_schema WHERE type='index' AND sql IS NOT NULL")}==expected_named_indexes
db.close()
print("native_mapping_contract=pass "+json.dumps(dict(sorted(summary.items())),sort_keys=True))
