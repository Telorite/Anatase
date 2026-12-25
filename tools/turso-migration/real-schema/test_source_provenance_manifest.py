#!/usr/bin/env python3
"""Synthetic shape/equality tests only, not a backup attestation."""
import copy
import hashlib
import unittest
from check_source_provenance_manifest import FORMAT,HISTORICAL,validate


def h(label):return hashlib.sha256(label.encode()).hexdigest()


def evidence(role='nedobot'):
    revision='b1327e8b15720f1be08791275fc4b423c065e346'
    journal={'artifact_sha256':h('journal-source'),'typed_sha256':h('canonical'), 'row_counts':{'_sqlx_migrations':136,'_anatase_poll_migrations':4}}
    copier={'artifact_sha256':h('copy-source'),'binary_multiset_sha256':h('multiset'),'row_count':3,'field_count':13}
    check={'status':'pass','report_sha256':h('source-check'),'source_revision':revision,'poll_index_ready':True}
    return {'format':FORMAT,'instance_role':role,'source_identity':'synthetic-instance','backup_identity':'synthetic-backup','source_revision':revision,'image_sha256':h('image'),'source_catalog_sha256':h('catalog'),'restored_catalog_sha256':h('catalog'),'source_engine_sha256':h('engine'),'restored_engine_sha256':h('engine'),'backup_sha256':h('backup'),'backup_bytes':123,'restored_backup_sha256':h('backup'),'restore_report_sha256':h('restore'),'source_migration_check':check,'restored_migration_check':check|{'report_sha256':h('restore-check')},'journals':{'source':journal,'restored':journal|{'artifact_sha256':h('journal-restored')}},'historical_archive':{'relation':HISTORICAL,'source_metadata_sha256':h('metadata'),'restored_metadata_sha256':h('metadata'),'type_send_contract_sha256':h('contract'),'type_send_compatibility_report_sha256':h('compatibility'),'type_send_compatible':True,'archive_dump_sha256':h('dump'),'archive_dump_bytes':456,'source':copier,'restored':copier|{'artifact_sha256':h('copy-restored')}} if role=='nedobot' else None}


class SourceManifestTests(unittest.TestCase):
    def test_exact_per_instance_shape(self):
        for role in ('nedobot','cursedchat','pvo'):validate(evidence(role))
        for changes in [{'historical_archive':None},{'backup_bytes':True},{'source_engine_sha256':h('other-engine')},{'restore_report_sha256':'0'*64},{'source_identity':'postgres://private'}]:
            with self.assertRaises(ValueError):validate(evidence()|changes)
        with self.assertRaises(ValueError):validate(evidence('pvo')|{'historical_archive':evidence()['historical_archive']})
    def test_restore_mismatch_and_unverified_compatibility(self):
        for path,value in [(('journals','restored','typed_sha256'),h('bad')), (('historical_archive','restored','row_count'),2), (('historical_archive','type_send_compatible'),False), (('restored_migration_check','status'),'pending'), (('source_migration_check','poll_index_ready'),False)]:
            obj=copy.deepcopy(evidence()); cur=obj
            for key in path[:-1]:cur=cur[key]
            cur[path[-1]]=value
            with self.assertRaises(ValueError):validate(obj)


if __name__=='__main__':unittest.main()
