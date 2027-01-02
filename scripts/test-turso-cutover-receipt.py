#!/usr/bin/env python3
"""Unit-test metadata receipt logic only. No actual source or backup data."""
import importlib.util
from pathlib import Path
import copy
import json
import subprocess
import sys
import tempfile
from datetime import datetime, timezone, timedelta
import unittest
spec=importlib.util.spec_from_file_location('receipt',Path(__file__).with_name('check-turso-cutover-receipt.py'))
m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)

NOW=datetime(2026,12,22,tzinfo=timezone.utc)
STAMP=NOW.isoformat()
HASH='a'*64
COMMIT='b'*40
def evidence(scope,kind,profile=None):
    return {'kind':kind,'passed':True,'sha256':HASH,'candidate_sha':COMMIT,'freeze_id':HASH,
            'scope':scope,'observed_at':STAMP,'profile_digest':profile}
def filled():
    r=m.template();r.update(candidate_sha=COMMIT,freeze_id=HASH)
    for name,p in r['instances'].items():
        p['profile_digest']=HASH
        s=p['source'];s.update(
            source_revision=COMMIT,pre_catalog_sha256=HASH,final_catalog_sha256=HASH,
            pre_public_relations=67 if name=='nedobot' else 66,
            final_public_relations=69 if name=='nedobot' else 68,
            server_version_num=160014,glibc_package='2.36-9+deb12u13',provider='c',
            encoding='UTF8',collate='en_US.utf8',ctype='en_US.utf8',
            recorded_collation=None if name=='nedobot' else '2.36',actual_collation='2.36',
            database_bytes=1000,final_journal_sha256=HASH,final_snapshot_sha256=HASH,
            sequence_sha256=HASH,lexical_profile_sha256=HASH,observed_at=STAMP)
        for cap,c in p['capabilities'].items():
            active=cap in m.MANDATORY[name]
            c.update(decision='enabled_verified' if active else 'disabled_verified',
                     evidence=evidence(name,'synthetic_runtime_actual' if active else 'production_metadata_actual',HASH))
    for k in r['gates']:r['gates'][k]=evidence('all',m.GATE_KINDS[k])
    for phase,b in r["backups"].items():
        b.update(backup_identity=('c' if phase=='preupgrade' else 'd')*64,boundary_sha256=HASH)
        for k in b["artifacts"]:
            b["artifacts"][k]=dict(plaintext_archive_sha256=HASH,plaintext_bytes=1000,
                primary_cipher_sha256=HASH,primary_cipher_bytes=1100,secondary_cipher_sha256=HASH,
                secondary_cipher_bytes=1100,restored_evidence_sha256=HASH,
                encrypted_at_rest_verified=True,both_copies_readback_verified=True)
    for k in ('source_preupgrade_protected','source_final_freeze_restorable','rollback_no_write_boundary','forward_after_write_rehearsed'):
        r[k]=True
    c=r['capacity'];c.update(source_physical_cluster_bytes=1000,source_shared_sqlite_main_bytes=120,
        source_shared_sqlite_wal_bytes=0,primary_copy_volume='stage',secondary_copy_volume='second')
    for vol,dev in [('stage','disk1'),('second','disk2')]:
        c['volumes'][vol]=dict(available_bytes=100000,reserve_bytes=1000,physical_devices=[dev],
                               filesystem_id=vol,observed_at=STAMP,evidence_sha256=HASH)
    for role in c['budget']:
        c['budget'][role]=dict(volume='second' if role=='new_secondary_encrypted_backup' else 'stage',
                              bytes=1000,measured_peak_sha256=HASH)
    return r
class ReceiptTests(unittest.TestCase):
    def test_incomplete(self):
        self.assertTrue(m.check(m.template(),NOW))
    def test_synthetically_complete_format_only(self):
        self.assertEqual(m.check(filled(),NOW),[])
    def test_synthetic_restore_not_accepted(self):
        r=filled();r['gates']['logical_all_three_restore']['kind']='synthetic_runtime_actual'
        self.assertIn('logical_all_three_restore.actual_pass',m.check(r,NOW))
    def test_source_locale_and_history(self):
        r=filled();r['instances']['nedobot']['source']['final_public_relations']=68
        r['instances']['cursed']['source']['recorded_collation']=None
        self.assertIn('nedobot.composite_relations',m.check(r,NOW))
        self.assertIn('cursed.recorded_collation',m.check(r,NOW))
    def test_profile_cannot_hide_mandatory(self):
        r=filled();c=r['instances']['nedobot']['capabilities']['ask_python_sandbox']
        c.update(decision='disabled_verified',evidence=evidence('nedobot','production_metadata_actual',HASH))
        self.assertIn('nedobot.ask_python_sandbox.mandatory',m.check(r,NOW))
    def test_cursed_known_public_mcp_and_embeddings_cannot_be_disabled_to_qualify(self):
        for cap in ('public_mcp','embedding_inference'):
            r=filled()
            c=r['instances']['cursed']['capabilities'][cap]
            c.update(decision='disabled_verified',evidence=evidence('cursed','production_metadata_actual',HASH))
            self.assertIn('cursed.'+cap+'.mandatory',m.check(r,NOW))
    def test_profile_identity(self):
        r=filled();r['instances']['nedobot']['capabilities']['public_mcp']['evidence']['profile_digest']='c'*64
        self.assertIn('nedobot.public_mcp.evidence.profile_identity',m.check(r,NOW))
    def test_disk_independence(self):
        r=filled();c=r['capacity'];c['volumes']['second']['physical_devices']=['disk1']
        self.assertIn('capacity.independent_physical_backups',m.check(r,NOW))
    def test_fs_alias_and_capacity(self):
        r=filled();c=r['capacity'];c['volumes']['second']['filesystem_id']='stage';c['volumes']['stage']['available_bytes']=2000
        self.assertIn('capacity.unique_filesystem',m.check(r,NOW))
        self.assertIn('capacity.volume_peak_fits',m.check(r,NOW))
    def test_stale_freeze(self):
        r=filled();r['gates']['source_quiescence_all_writers']['observed_at']=(NOW-timedelta(days=2)).isoformat()
        r['gates']['source_quiescence_all_writers']['freeze_id']='c'*64
        self.assertIn('source_quiescence_all_writers.fresh',m.check(r,NOW))
        self.assertIn('source_quiescence_all_writers.identity',m.check(r,NOW))
    def test_no_reverse_rollback(self):
        r=filled();r['forward_after_write_rehearsed']=False
        self.assertIn('forward_after_write_rehearsed',m.check(r,NOW))
    def test_invalid_budget_values_dont_crash(self):
        r=filled();r['capacity']['budget']['new_primary_encrypted_backup']={'volume':{},'bytes':0,'measured_peak_sha256':None}
        self.assertIn('capacity.new_primary_encrypted_backup.measured',m.check(r,NOW))
    def test_missing_encrypted_copy(self):
        r=filled();a=r["backups"]["final"]["artifacts"]["shared_sqlite"]
        a["secondary_cipher_sha256"]=None;a["both_copies_readback_verified"]=False
        self.assertIn("backups.final.shared_sqlite.secondary_cipher_sha256",m.check(r,NOW))
        self.assertIn("backups.final.shared_sqlite.encrypted_readback",m.check(r,NOW))
    def test_wrong_boundary(self):
        r=filled();r["backups"]["final"]["boundary_sha256"]="c"*64
        self.assertIn("backups.final.freeze",m.check(r,NOW))
    def test_unknown_key_refused(self):
        r=filled();r['extra']='ignored?'
        self.assertEqual(m.check(r,NOW),['receipt_structure'])
    def test_every_required_field_missing_refused(self):
        # Independent structural negative control: every field in the complete
        # historical fixture is required, including artifact and gate fields.
        baseline=filled()
        def paths(node, prefix=()):
            if isinstance(node, dict):
                for key, value in node.items():
                    path=prefix+(key,)
                    yield path
                    yield from paths(value,path)
        checked=0
        for path in paths(baseline):
            with self.subTest(path=path):
                receipt=copy.deepcopy(baseline)
                parent=receipt
                for key in path[:-1]:
                    parent=parent[key]
                del parent[path[-1]]
                self.assertTrue(m.check(receipt,NOW))
                checked+=1
        self.assertEqual(checked,1267)

    def test_all_gate_types_distinguish_synthetic_from_actual(self):
        for gate, kind in m.GATE_KINDS.items():
            if kind=='synthetic_runtime_actual':
                continue
            with self.subTest(gate=gate):
                receipt=filled()
                receipt['gates'][gate]['kind']='synthetic_runtime_actual'
                self.assertIn(gate+'.actual_pass',m.check(receipt,NOW))

    def test_cli_malformed_and_incomplete_receipts_fail_closed(self):
        invalid=(b'{"format":1,"format":2}', b'{', b'[]', b'\xff', b' '*(1024*1024+1))
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'synthetic-receipt.json'
            for raw in (*invalid, json.dumps(m.template()).encode()):
                with self.subTest(size=len(raw), prefix=raw[:12]):
                    path.write_bytes(raw)
                    result=subprocess.run([sys.executable,m.__file__,'--receipt',str(path)],
                                          capture_output=True,text=True,timeout=10,check=False)
                    self.assertEqual(result.returncode,2,result.stderr)
                    report=json.loads(result.stdout)
                    self.assertFalse(report['receipt_complete'])
                    self.assertTrue(report['blockers'])
                    self.assertTrue(report['attestation_only'])
                    self.assertFalse(report['production_contacted'])
                    self.assertFalse(report['deployment_authorized'])

    def test_historical_v1_cannot_certify_native79(self):
        # New catalogue cannot be made compatible by silently replacing a
        # count in this historical receipt. No new profile is authorized here.
        for name in ('nedobot','cursed','pvo'):
            with self.subTest(instance=name):
                receipt=filled()
                receipt['instances'][name]['source']['final_public_relations']=79
                self.assertIn(name+'.composite_relations',m.check(receipt,NOW))

if __name__=='__main__':unittest.main()
