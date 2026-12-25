#!/usr/bin/env python3
"""Verify exact selected native QR/Gemma2 revision-stage DDL."""
import json,re,subprocess,sys
from pathlib import Path
if not __debug__:
    raise SystemExit('asserts required')
root=Path(__file__).parent
mapping=json.loads((root/'combined-qr-gemma2-native-mapping-contract.json').read_text())
assert mapping['qr_gemma2_runtime_verified'] is True, 'staged QR/Gemma2 runtime verification pending'
revision=mapping.get('qr_gemma2_runtime_integrated_revision',mapping['qr_gemma2_runtime_revision'])
source=subprocess.check_output(['git','-C',sys.argv[1],'show',revision+':src/db/telegram/archive_row/embedded/derived.rs'],text=True)
saved=(root/'combined_qr_gemma2_additional_native.sql').read_text()
for name in ['NATIVE_QR_JOBS_DDL','NATIVE_GEMMA2_DDL']:
    found=re.findall(r'pub const '+name+r': &str = "(CREATE [^"\\]+)";',source)
    assert len(found)==1 and found[0]+';' in saved,name
print('qr_gemma2_runtime_ddl=pass integrated_revision='+revision+' tested_revision='+mapping['qr_gemma2_runtime_revision'])
