#!/usr/bin/env python3
"""Compare source schema catalog only; no row data or SQL translation."""
import json
import sys
from pathlib import Path
expected = json.loads((Path(sys.argv[2]) if len(sys.argv)>2 else Path(__file__).with_name("source-contract.json")).read_text())
actual = json.loads(Path(sys.argv[1]).read_text())
expect_tables = {t["name"]:t for t in expected["tables"]}
actual_tables = {t["name"]:t for t in actual["tables"] if t["name"] in expect_tables}
if len(expect_tables) != len(expected["tables"]):
    raise SystemExit("duplicate expected source tables")
if sum(t["name"] in expect_tables for t in actual["tables"]) != len(actual_tables):
    raise SystemExit("duplicate actual source tables")
def normalized(table,kind):
    # Physical row/column catalog enumeration is irrelevant to explicitly
    # named transfer SQL. Preserve every definition, including PK/index
    # column order, predicates, defaults and deferral; ignore attnum only.
    key={"columns":"attname","constraints":"conname","indexes":"relname"}[kind]
    rows=table.get(kind)
    if not isinstance(rows,list):
        raise SystemExit(f"{table.get('name')}: missing {kind}")
    if len({r.get(key) for r in rows}) != len(rows) or any(not r.get(key) for r in rows):
        raise SystemExit(f"{table.get('name')}: duplicate or unnamed {kind}")
    return sorted(
        [{k:v for k,v in row.items() if not (kind=="columns" and k=="attnum")} for row in rows],
        key=lambda r:r[key],
    )
errors=[]
for name, table in expect_tables.items():
    if name not in actual_tables:
        errors.append(f"{name}: missing")
        continue
    for key in ("columns","constraints","indexes"):
        if normalized(actual_tables[name],key) != normalized(table,key):
            errors.append(f"{name}: {key} differ from pinned source contract")
if errors:
    raise SystemExit("\n".join(errors))
print(f"source_catalog_contract=pass revision={expected['source_revision']} tables={len(expect_tables)}")
