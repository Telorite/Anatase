#!/usr/bin/env python3
"""Validate source-only evidence manifest structure and cross-record equality.

Does not open the referenced artifacts, attest an operator's assertions,
verify a real backup, or authorize native runtime/deployment. No database or
network access. The manifest contains private artifact digests, not row values.
"""
import argparse
import hashlib
import json
from pathlib import Path
import re
from verify_source_provenance import JOURNALS, no_duplicate_keys, require

FORMAT='anatase-source-restore-evidence-v1'
ROLES={'nedobot','cursedchat','pvo'}
HISTORICAL='post_memory_notes_backup_20260707_archive'


def keys(obj, expected):
    require(type(obj) is dict and set(obj)==expected,'source provenance record field set mismatch')


def digest(value, chars=64):
    require(type(value) is str and re.fullmatch(r'[0-9a-f]{'+str(chars)+r'}',value) is not None and value!='0'*chars,'invalid or placeholder evidence digest')


def count(value, positive=False):
    require(type(value) is int and (1 if positive else 0)<=value<2**63,'invalid evidence count')


def identifier(value):
    # Opaque operator-issued identifier only, never URL/connection string.
    require(type(value) is str and re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]{7,127}',value) is not None,'invalid opaque evidence identity')
    require(value.lower() not in {'placeholder','unknown-id','fixture-id-unset','unverified'},'placeholder evidence identity')


def check_journal(obj):
    keys(obj,{'artifact_sha256','typed_sha256','row_counts'})
    digest(obj['artifact_sha256']);digest(obj['typed_sha256'])
    keys(obj['row_counts'],JOURNALS)
    for value in obj['row_counts'].values():count(value,True)


def check_copy(obj):
    keys(obj,{'artifact_sha256','binary_multiset_sha256','row_count','field_count'})
    digest(obj['artifact_sha256']);digest(obj['binary_multiset_sha256']);count(obj['row_count'])
    require(type(obj['field_count']) is int and obj['field_count']==13,'historical archive field count drift')


def validate(obj):
    keys(obj,{'format','instance_role','source_identity','backup_identity','source_revision','image_sha256','source_catalog_sha256','restored_catalog_sha256','source_engine_sha256','restored_engine_sha256','backup_sha256','backup_bytes','restored_backup_sha256','restore_report_sha256','source_migration_check','restored_migration_check','journals','historical_archive'})
    require(obj['format']==FORMAT and obj['instance_role'] in ROLES,'unknown source provenance format or instance role')
    identifier(obj['source_identity']);identifier(obj['backup_identity'])
    digest(obj['source_revision'],40)
    for name in ('image_sha256','source_catalog_sha256','restored_catalog_sha256','source_engine_sha256','restored_engine_sha256','backup_sha256','restored_backup_sha256','restore_report_sha256'):
        digest(obj[name])
    count(obj['backup_bytes'],True)
    require(obj['source_catalog_sha256']==obj['restored_catalog_sha256'] and obj['source_engine_sha256']==obj['restored_engine_sha256'] and obj['backup_sha256']==obj['restored_backup_sha256'],'source/restore identity evidence mismatch')
    for name in ('source_migration_check','restored_migration_check'):
        item=obj[name];keys(item,{'status','report_sha256','source_revision','poll_index_ready'})
        require(item['status']=='pass' and item['source_revision']==obj['source_revision'] and item['poll_index_ready'] is True,'source migration check not qualified')
        digest(item['report_sha256'])
    journals=obj['journals'];keys(journals,{'source','restored'})
    a,b=journals['source'],journals['restored'];check_journal(a);check_journal(b)
    require(a['typed_sha256']==b['typed_sha256'] and a['row_counts']==b['row_counts'],'typed source journal restore mismatch')
    historical=obj['historical_archive']
    if obj['instance_role']=='nedobot':
        keys(historical,{'relation','source_metadata_sha256','restored_metadata_sha256','type_send_contract_sha256','type_send_compatibility_report_sha256','type_send_compatible','archive_dump_sha256','archive_dump_bytes','source','restored'})
        require(historical['relation']==HISTORICAL and historical['type_send_compatible'] is True,'missing historical archive or type-send compatibility evidence')
        for name in ('source_metadata_sha256','restored_metadata_sha256','type_send_contract_sha256','type_send_compatibility_report_sha256','archive_dump_sha256'):
            digest(historical[name])
        count(historical['archive_dump_bytes'],True)
        require(historical['source_metadata_sha256']==historical['restored_metadata_sha256'],'historical archive metadata restore mismatch')
        a,b=historical['source'],historical['restored'];check_copy(a);check_copy(b)
        require(a['binary_multiset_sha256']==b['binary_multiset_sha256'] and a['row_count']==b['row_count'],'historical archive binary multiset mismatch')
    else:
        require(historical is None,'unclassified historical relation requires explicit source catalog policy')


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('manifest',type=Path);args=parser.parse_args()
    raw=args.manifest.read_bytes();obj=json.loads(raw,object_pairs_hook=no_duplicate_keys);validate(obj)
    print(json.dumps({'manifest_shape_and_internal_evidence_match':True,'manifest_sha256':hashlib.sha256(raw).hexdigest(),'instance_role':obj['instance_role'],'restore_independently_verified':False,'native_runtime_supported':False,'writable_target_supported':False},sort_keys=True))


if __name__=='__main__':
    try:main()
    except (ValueError,TypeError,KeyError,OSError) as exc:raise SystemExit('source manifest refused: '+type(exc).__name__)
