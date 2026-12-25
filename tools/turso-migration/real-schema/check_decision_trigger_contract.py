#!/usr/bin/env python3
"""Compare exact trigger source bodies and execution events; actual pg catalog only."""
import json,sys
from pathlib import Path
if not __debug__:
    raise SystemExit('asserts required')
contract=json.loads(Path(sys.argv[2]).read_text())
actual=json.loads(Path(sys.argv[1]).read_text())
fields=('table_name','trigger_name','function_name','tgtype','tgenabled','update_columns','function_body')
expected=[{k:t[k] for k in fields} for t in contract['triggers']]
key=lambda t:(t['table_name'],t['trigger_name'])
assert len(actual)==len(expected),(len(actual),len(expected))
assert sorted([{k:t[k] for k in fields} for t in actual],key=key)==sorted(expected,key=key),'actual trigger body or event drift'
print(Path(sys.argv[2]).stem.replace('-','_')+'=pass triggers='+str(len(expected)))
