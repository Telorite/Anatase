#!/usr/bin/env python3
"""Read exact tested native voice DDL literals; no PG translation."""
import json,re,subprocess,sys
from pathlib import Path
if not __debug__: raise SystemExit("asserts required")
revision=json.loads(Path(__file__).with_name("voice-native-mapping-contract.json").read_text())["runtime_revision"]
s=subprocess.check_output(["git","-C",sys.argv[1],"show",revision+":src/features/voice/repo/embedded.rs"],text=True)
ddl=re.findall(r'pub const NATIVE_VOICE_JOBS_DDL\s*:\s*&str\s*=\s*"(CREATE TABLE[^"\\]+)";',s)
ix=re.findall(r'pub const NATIVE_VOICE_INDEXES: &\[&str\] = &\[(.*?)\];',s,re.S)
assert len(ddl)==len(ix)==1
indexes=re.findall(r'"(CREATE INDEX[^"\\]+)"',ix[0]); assert len(indexes)==4
Path(sys.argv[2]).write_text(";\n".join(ddl+indexes)+";\n")
print("staged_voice_runtime_source="+revision+" ddl_statements=5")
