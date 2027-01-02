#!/usr/bin/env python3
"""Read-only cutover receipt sanity check, never an activation or backup tool.

Only sanitized, operator-produced metadata; no .env, DSN, dump, key, database,
network, containers, or commands that change state. Unknown/missing receipts
are blockers. Receipt completeness is not authenticity or deploy approval.
"""
import argparse
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import sys

INSTANCES = ("nedobot", "cursed", "pvo")
COMMON = (
    "archive_inbox_poll", "message_edit_reaction_membership",
    "url_qr_vector_projection", "profile_refresh_linked_chat",
    "outgoing_poll_receipts", "native_stats_search",
    "command_reply_access_permissions", "queue_restart_delivery_fences",
)
CAPABILITIES = COMMON + (
    "voice_private_group_asr", "ask_gateway_memory_notes",
    "first_comment", "decision_spam_profile_audit", "captcha",
    "manual_moderation_undo", "report_review_delivery",
    "shared_reputation_sqlite", "public_mcp", "internal_mcp",
    "ask_python_sandbox", "youtube_subtitles", "web_search",
    "embedding_inference",
)
# Known active/use-required from prior authorized rollout context. All remaining
# capabilities still require exact current profile inventory, not presumed off.
CORE_REQUIRED = (
    "archive_inbox_poll", "message_edit_reaction_membership",
    "command_reply_access_permissions", "queue_restart_delivery_fences",
)
MANDATORY = {
    "nedobot": set(CORE_REQUIRED + (
        "ask_gateway_memory_notes", "public_mcp", "internal_mcp",
        "shared_reputation_sqlite", "ask_python_sandbox",
        "youtube_subtitles", "web_search", "embedding_inference",
    )),
    # Historical committed deployment explicitly enabled public MCP and
    # chat embeddings; they cannot be silently disabled to satisfy cutover.
    "cursed": set(CORE_REQUIRED + ("voice_private_group_asr","native_stats_search",
                                "public_mcp","embedding_inference")),
    "pvo": set(CORE_REQUIRED + (
        "decision_spam_profile_audit", "shared_reputation_sqlite",
    )),
}
SOURCE_DB = {"nedobot": "tg_ai_bot", "cursed": "tg_ai_bot_cursedchat", "pvo": "tg_ai_bot_pvo"}
GLOBAL_GATES = (
    "exact_candidate_ci_image", "source_catalog_and_profile",
    "encrypted_backup_primary", "encrypted_backup_secondary",
    "physical_manifest_isolated_restore", "logical_all_three_restore",
    "historical_archive_exact_restore", "shared_sqlite_same_boundary_restore",
    "private_scope_acl", "rootless_uid_mount_acl",
    "per_profile_mock_burn_in", "source_quiescence_all_writers",
    "native_full_data_and_floors", "forward_recovery_reverse_reconciliation",
    "rollback_binary_source_schema_compatible", "capacity_measured",
    "single_consumer_cutover_order",
)
# An executed synthetic test is real evidence of the tested code, but never
# the same kind of evidence as a protected actual deployment source/restore.
GATE_KINDS = {
    "exact_candidate_ci_image":"ci_actual",
    "source_catalog_and_profile":"production_metadata_actual",
    "encrypted_backup_primary":"production_backup_actual",
    "encrypted_backup_secondary":"production_backup_actual",
    "physical_manifest_isolated_restore":"production_backup_restore_actual",
    "logical_all_three_restore":"production_backup_restore_actual",
    "historical_archive_exact_restore":"production_backup_restore_actual",
    "shared_sqlite_same_boundary_restore":"production_backup_restore_actual",
    "private_scope_acl":"deployment_scope_verified_actual",
    "rootless_uid_mount_acl":"deployment_scope_verified_actual",
    "per_profile_mock_burn_in":"synthetic_runtime_actual",
    "source_quiescence_all_writers":"production_metadata_actual",
    "native_full_data_and_floors":"production_backup_restore_actual",
    "forward_recovery_reverse_reconciliation":"production_backup_restore_actual",
    "rollback_binary_source_schema_compatible":"production_backup_restore_actual",
    "capacity_measured":"production_metadata_actual",
    "single_consumer_cutover_order":"deployment_scope_verified_actual",
}
# Capacity budgets are future incremental peaks. Retained existing files are
# already charged by the filesystem available count, not double counted.
BUDGET_ROLES = (
    "new_primary_encrypted_backup", "new_secondary_encrypted_backup",
    "physical_restore_cluster", "logical_restore_peak", "sqlite_restore",
    "native_candidates_main_wal", "native_index_temp_spool_peak",
    "rollback_artifacts", "concurrent_growth",
)
BACKUP_ARTIFACTS = (
    "pg_cluster", "pg_globals",
    "nedobot_logical", "cursed_logical", "pvo_logical",
    "nedobot_schema_grants", "cursed_schema_grants", "pvo_schema_grants",
    "nedobot_historical_archive", "source_journals",
    "shared_sqlite", "release_and_private_config",
)
MOUNTS = ("/", "/srv/cache", "/srv/storage", "/mnt/hgst-stage")
SHA = re.compile(r"[0-9a-f]{64}\Z")
COMMIT = re.compile(r"[0-9a-f]{40}\Z")
ID = re.compile(r"[a-zA-Z0-9_.-]{1,48}\Z")


def hardware():
    # Fixed local mounts only. Do not query serials, filesystem labels,
    # credentials or directory contents. lsblk is inventory, not RAID proof.
    p = subprocess.run(
        ["lsblk", "-e", "7", "-J", "-b", "-o",
         "NAME,TYPE,SIZE,FSTYPE,PKNAME,MOUNTPOINTS,ROTA,RO"],
        check=True, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        text=True,
    )
    devices = json.loads(p.stdout)["blockdevices"]
    mounts = {}
    for path in MOUNTS:
        if os.path.ismount(path):
            v = os.statvfs(path)
            mounts[path] = {
                "available_bytes": v.f_bavail * v.f_frsize,
                "capacity_bytes": v.f_blocks * v.f_frsize,
                "filesystem_device": os.stat(path).st_dev,
            }
        else:
            mounts[path] = {"mounted": False}
    return {
        "measured_at": datetime.now(timezone.utc).isoformat(),
        "kind": "local_hardware_metadata_only", "devices": devices,
        "mounts": mounts, "raid_verified": False, "encrypted_backup_verified": False,
        "production_contacted": False, "deployment_authorized": False,
    }


def template():
    return {
        "format": "anatase-cutover-receipt-v1", "candidate_sha": None,
        "freeze_id": None, "instances": {
            name: {
                "db": SOURCE_DB[name], "profile_digest": None,
                "source": {
                    "source_revision": None, "pre_catalog_sha256": None,
                    "final_catalog_sha256": None, "pre_public_relations": None,
                    "final_public_relations": None, "server_version_num": None,
                    "glibc_package": None, "provider": None, "encoding": None,
                    "collate": None, "ctype": None, "recorded_collation": None,
                    "actual_collation": None, "database_bytes": None,
                    "final_journal_sha256": None,
                    "final_snapshot_sha256": None, "sequence_sha256": None,
                    "lexical_profile_sha256": None, "observed_at": None,
                },
                "capabilities": {cap: {"decision": None, "evidence": None} for cap in CAPABILITIES},
            } for name in INSTANCES
        },
        "gates": {gate: None for gate in GLOBAL_GATES},
        "capacity": {
            "volumes": {},
            "budget": {role: None for role in BUDGET_ROLES},
            "source_physical_cluster_bytes": None,
            "source_shared_sqlite_main_bytes": None,
            "source_shared_sqlite_wal_bytes": None,
            "primary_copy_volume": None, "secondary_copy_volume": None,
        },
        "backups": {
            phase: {"backup_identity":None,"boundary_sha256":None,"artifacts":{a:None for a in BACKUP_ARTIFACTS}}
            for phase in ("preupgrade","final")
        },
        "source_preupgrade_protected": None,
        "source_final_freeze_restorable": None,
        "rollback_no_write_boundary": None,
        "forward_after_write_rehearsed": None,
    }


def issha(v):
    return isinstance(v, str) and SHA.fullmatch(v) is not None


def positive(v):
    return type(v) is int and v > 0


def fresh(v, now):
    if not isinstance(v, str):
        return False
    try:
        dt = datetime.fromisoformat(v)
        return dt.tzinfo is not None and now - timedelta(hours=24) <= dt <= now
    except (ValueError, TypeError):
        return False


def check(r, now=None):
    if now is None:
        now = datetime.now(timezone.utc)
    errors = []
    def require(ok, label):
        if not ok:
            errors.append(label)
    def exact(obj, expected, label):
        valid = isinstance(obj, dict) and set(obj) == set(expected)
        require(valid, label)
        return valid
    t = template()
    if not exact(r,t,"receipt_structure"):
        return errors
    require(r["format"] == t["format"],"format")
    candidate = r["candidate_sha"]
    freeze = r["freeze_id"]
    require(isinstance(candidate,str) and COMMIT.fullmatch(candidate),"candidate_sha")
    require(issha(freeze),"freeze_id")
    def evidence(e, scope, label, kind, profile_digest=None):
        fields = ("kind","passed","sha256","candidate_sha","freeze_id","scope","observed_at","profile_digest")
        if not exact(e,fields,label):
            return
        require(e["kind"]==kind and e["passed"] is True,label+".actual_pass")
        require(e["profile_digest"]==profile_digest,label+".profile_identity")
        require(issha(e["sha256"]),label+".sha256")
        require(e["candidate_sha"]==candidate and e["freeze_id"]==freeze and e["scope"]==scope,label+".identity")
        require(fresh(e["observed_at"],now),label+".fresh")
    if exact(r["instances"],INSTANCES,"instances"):
        for name in INSTANCES:
            p = r["instances"][name]
            if not exact(p,t["instances"][name],name+".structure"):
                continue
            require(p["db"]==SOURCE_DB[name],name+".db")
            require(issha(p["profile_digest"]),name+".profile_digest")
            s = p["source"]
            if exact(s,t["instances"][name]["source"],name+".source"):
                require(isinstance(s["source_revision"],str) and COMMIT.fullmatch(s["source_revision"]),name+".source_revision")
                for k in ("pre_catalog_sha256","final_catalog_sha256","final_journal_sha256",
                          "final_snapshot_sha256","sequence_sha256","lexical_profile_sha256"):
                    require(issha(s[k]),name+"."+k)
                require(s["pre_public_relations"]==(67 if name=="nedobot" else 66),name+".baseline_relations")
                require(s["final_public_relations"]==(69 if name=="nedobot" else 68),name+".composite_relations")
                expected = {"server_version_num":160014,"glibc_package":"2.36-9+deb12u13",
                            "provider":"c","encoding":"UTF8","collate":"en_US.utf8",
                            "ctype":"en_US.utf8","actual_collation":"2.36"}
                for k,v in expected.items():
                    require(s[k]==v,name+"."+k)
                require(s["recorded_collation"]=="2.36" or (name=="nedobot" and s["recorded_collation"] is None),name+".recorded_collation")
                require(positive(s["database_bytes"]),name+".database_bytes")
                require(fresh(s["observed_at"],now),name+".source_fresh")
            if exact(p["capabilities"],CAPABILITIES,name+".capabilities"):
                for cap, c in p["capabilities"].items():
                    label=name+"."+cap
                    if not exact(c,("decision","evidence"),label):
                        continue
                    decision=c["decision"]
                    require(decision in ("enabled_verified","disabled_verified"),label+".explicit")
                    if cap in MANDATORY[name]:
                        require(decision=="enabled_verified",label+".mandatory")
                    # Disabled also needs actual current reviewed profile
                    # evidence; unknown/unsupported never means inapplicable.
                    evidence(c["evidence"],name,label+".evidence","synthetic_runtime_actual" if decision=="enabled_verified" else "production_metadata_actual",p["profile_digest"])
    if exact(r["gates"],GLOBAL_GATES,"gates"):
        for gate,e in r["gates"].items():
            evidence(e,"all",gate,GATE_KINDS[gate])
    if exact(r["backups"],("preupgrade","final"),"backups"):
        seen=set()
        for phase,b in r["backups"].items():
            if not exact(b,("backup_identity","boundary_sha256","artifacts"),"backups."+phase):
                continue
            identity=b["backup_identity"]
            require(issha(identity) and identity not in seen,"backups."+phase+".identity")
            if issha(identity):
                seen.add(identity)
            require(issha(b["boundary_sha256"]),"backups."+phase+".boundary")
            if phase=="final":
                require(b["boundary_sha256"]==freeze,"backups.final.freeze")
            if exact(b["artifacts"],BACKUP_ARTIFACTS,"backups."+phase+".artifacts"):
                for artifact,a in b["artifacts"].items():
                    label="backups."+phase+"."+artifact
                    fields=("plaintext_archive_sha256","plaintext_bytes",
                            "primary_cipher_sha256","primary_cipher_bytes",
                            "secondary_cipher_sha256","secondary_cipher_bytes",
                            "restored_evidence_sha256","encrypted_at_rest_verified",
                            "both_copies_readback_verified")
                    if not exact(a,fields,label):
                        continue
                    for k in ("plaintext_archive_sha256","primary_cipher_sha256","secondary_cipher_sha256","restored_evidence_sha256"):
                        require(issha(a[k]),label+"."+k)
                    for k in ("plaintext_bytes","primary_cipher_bytes","secondary_cipher_bytes"):
                        require(positive(a[k]),label+"."+k)
                    require(a["encrypted_at_rest_verified"] is True and a["both_copies_readback_verified"] is True,label+".encrypted_readback")
    for k in ("source_preupgrade_protected","source_final_freeze_restorable",
              "rollback_no_write_boundary","forward_after_write_rehearsed"):
        require(r[k] is True,k)
    c=r["capacity"]
    if not exact(c,t["capacity"],"capacity"):
        return errors
    for key in ("source_physical_cluster_bytes","source_shared_sqlite_main_bytes"):
        require(positive(c[key]),key)
    require(type(c["source_shared_sqlite_wal_bytes"]) is int and c["source_shared_sqlite_wal_bytes"]>=0,"source_shared_sqlite_wal_bytes")
    volumes=c["volumes"]
    if not isinstance(volumes,dict) or not volumes or len(volumes)>16:
        require(False,"capacity.volumes")
        return errors
    usable={}; filesystem_ids=set()
    for name,v in volumes.items():
        # Never reflect arbitrary untrusted strings or potential secrets.
        if not isinstance(name,str) or not ID.fullmatch(name):
            require(False,"capacity.volume_identifier")
            continue
        if not exact(v,("available_bytes","reserve_bytes","physical_devices","filesystem_id","observed_at","evidence_sha256"),"capacity.volume_structure"):
            continue
        ok=positive(v["available_bytes"]) and positive(v["reserve_bytes"])
        require(ok,"capacity.volume_measurement")
        require(fresh(v["observed_at"],now) and issha(v["evidence_sha256"]),"capacity.volume_evidence")
        fs=v["filesystem_id"]
        valid_fs=isinstance(fs,str) and ID.fullmatch(fs) and fs not in filesystem_ids
        require(valid_fs,"capacity.unique_filesystem")
        if valid_fs:
            filesystem_ids.add(fs)
        ds=v["physical_devices"]
        ds_ok=isinstance(ds,list) and bool(ds) and all(isinstance(d,str) and ID.fullmatch(d) for d in ds) and len(ds)==len(set(ds))
        require(ds_ok,"capacity.physical_devices")
        if ok and ds_ok and valid_fs:
            usable[name]=(v["available_bytes"],v["reserve_bytes"],set(ds))
    budgets=c["budget"]
    if exact(budgets,BUDGET_ROLES,"capacity.budget"):
        sums={v:0 for v in usable}
        for role,b in budgets.items():
            if not exact(b,("volume","bytes","measured_peak_sha256"),"capacity."+role):
                continue
            vol=b["volume"]
            valid=isinstance(vol,str) and vol in usable and positive(b["bytes"]) and issha(b["measured_peak_sha256"])
            require(valid,"capacity."+role+".measured")
            if valid:
                sums[vol]+=b["bytes"]
        for v,(available,reserve,_) in usable.items():
            require(available>=sums[v]+reserve,"capacity.volume_peak_fits")
        primary=c["primary_copy_volume"];secondary=c["secondary_copy_volume"]
        valid=isinstance(primary,str) and isinstance(secondary,str) and primary in usable and secondary in usable
        require(valid,"capacity.backup_copy_volume")
        if valid:
            require(primary!=secondary and usable[primary][2].isdisjoint(usable[secondary][2]),"capacity.independent_physical_backups")
            for role,volume in (("new_primary_encrypted_backup",primary),("new_secondary_encrypted_backup",secondary)):
                require(isinstance(budgets[role],dict) and budgets[role].get("volume")==volume,"capacity.backup_copy_budget")
    return errors


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    mode=parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--hardware-only",action="store_true")
    mode.add_argument("--template",action="store_true")
    mode.add_argument("--receipt",type=Path)
    args=parser.parse_args()
    if args.hardware_only:
        print(json.dumps(hardware(),indent=2));return 0
    if args.template:
        print(json.dumps(template(),indent=2));return 0
    # Caller supplies sanitized evidence JSON only; never read path fields
    # from it, backup files, or secret configuration. No input echo on errors.
    try:
        with args.receipt.open("rb") as f:
            raw=f.read(1024*1024+1)
        if len(raw)>1024*1024:
            raise ValueError("receipt too large")
        def no_duplicate_keys(items):
            result={}
            for key,v in items:
                if key in result:
                    raise ValueError("duplicate key")
                result[key]=v
            return result
        r=json.loads(raw,object_pairs_hook=no_duplicate_keys)
        errors=check(r)
    except (OSError,ValueError,TypeError):
        errors=["receipt_unreadable_or_invalid"]
    print(json.dumps({"receipt_complete": not errors,
                      "blockers":sorted(set(errors)),
                      "attestation_only":True,"production_contacted":False,
                      "deployment_authorized":False},indent=2))
    return 2 if errors else 0

if __name__=="__main__":
    sys.exit(main())
