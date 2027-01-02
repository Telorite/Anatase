#!/usr/bin/env python3
"""Pin exact incremental source migration and native voice v2 DDL."""
import hashlib,json,re,subprocess,sys
from pathlib import Path
if not __debug__:
    raise SystemExit('asserts required')
root=Path(__file__).parent
repo=sys.argv[1]
out=Path(sys.argv[2])
mapping=json.loads((root/'voice-v2-native-mapping-contract.json').read_text())
upgrade=mapping['source_incremental_migration']
sql=subprocess.check_output(['git','-C',repo,'show',upgrade['revision']+':'+upgrade['path']])
assert hashlib.sha256(sql).hexdigest()==upgrade['sha256']
(out/'incremental-source.sql').write_bytes(sql)
text=subprocess.check_output(['git','-C',repo,'show',mapping['runtime_revision']+':src/features/voice/repo/embedded.rs'],text=True)
ddl=re.findall(r'pub const NATIVE_VOICE_JOBS_DDL\s*:\s*&str\s*=\s*"(CREATE TABLE[^"\\]+)";',text)
ix=re.findall(r'pub const NATIVE_VOICE_INDEXES: &\[&str\] = &\[(.*?)\];',text,re.S)
assert len(ddl)==len(ix)==1
indexes=re.findall(r'"(CREATE INDEX[^"\\]+)"',ix[0])
assert len(indexes)==4
rendered=';\n'.join(ddl+indexes)+';\n'
assert rendered==(root/'voice_v2_snapshot_native.sql').read_text()
(out/'native-runtime.sql').write_text(rendered)
print('voice_v2_source_upgrade='+upgrade['revision']+' sha256='+upgrade['sha256']+' native_runtime='+mapping['runtime_revision']+' runtime_verified='+str(mapping['runtime_verified']).lower())
