#!/usr/bin/env python3
"""Check exact URL pair DDL against the verified integrated source selector."""
import json,re,subprocess,sys
from pathlib import Path
if not __debug__:
    raise SystemExit('asserts required')
root=Path(__file__).parent
mapping=json.loads((root/'combined-url-native-mapping-contract.json').read_text())
assert mapping['url_runtime_verified'] is True
revision=mapping['url_runtime_integrated_revision']
source=subprocess.check_output(['git','-C',sys.argv[1],'show',revision+':src/db/url_evidence/embedded.rs'],text=True)
saved=(root/'combined_url_additional_native.sql').read_text()
for name in ['NATIVE_URL_EVIDENCE_DDL','NATIVE_URL_EVIDENCE_RUNS_DDL']:
    found=re.findall(r'pub const '+name+r': &str = "(CREATE [^"\\]+)";',source)
    assert len(found)==1 and found[0]+';' in saved,name
print('url_runtime_ddl=pass integrated_revision='+revision+' tested_revision='+mapping['url_runtime_revision'])
