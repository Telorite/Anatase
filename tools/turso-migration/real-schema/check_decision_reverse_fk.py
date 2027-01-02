#!/usr/bin/env python3
"""Pin reverse FK closure into a selected source group, default decision lane."""
import json,re,sys
from pathlib import Path
root=Path(__file__).parent
source=Path(sys.argv[2]) if len(sys.argv)>2 else root/"decision-source-contract.json"
reverse=Path(sys.argv[3]) if len(sys.argv)>3 else root/"decision-reverse-fk-contract.json"
names={t["name"] for t in json.loads(source.read_text())["tables"]}
expected=json.loads(reverse.read_text()); actual=[]
for t in json.loads(Path(sys.argv[1]).read_text())["tables"]:
    for c in t["constraints"]:
        if c["contype"]!="f":continue
        ref=re.search(r"REFERENCES (?:public\.)?([a-z_][a-z0-9_]*)\(",c["definition"])
        if not ref:raise SystemExit("unrecognized catalog FK")
        if ref.group(1) in names and t["name"] not in names:actual.append({"table":t["name"],**c})
if sorted(actual,key=lambda c:(c["table"],c["conname"]))!=sorted(expected,key=lambda c:(c["table"],c["conname"])):raise SystemExit("reverse FK dependency drift")
print(reverse.stem.replace("-","_")+"=pass external_children="+str(len(actual)))
