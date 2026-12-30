#!/usr/bin/env python3
"""Run the existing native import CLI against pinned, generated test data only."""
import argparse
import collections
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess

from prepare_native79_fixture import SOURCE, prepare

if not __debug__:
    raise RuntimeError("dense fixture requires active verification assertions")

DOMAIN = "unified-composite-voice-v3-ordered-reactions-rules-v1"
SNAPSHOT = "35149ade989c909dbf6ad30b18e27ba7e711c0674c2c165a00be6874b9fdb639"


def pin(path):
    data = path.read_bytes()
    return {"sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data)}


def private_copy(src, dst):
    shutil.copyfile(src, dst)
    dst.chmod(0o600)
    assert pin(src) == pin(dst)


def independent_readback(snapshot, target):
    lines = snapshot.read_text().splitlines()
    header = json.loads(lines[0])
    rows = [json.loads(line) for line in lines[1:]]
    schemas = {t["name"]: t for t in header["tables"]}
    assert header["snapshot_id"] == SNAPSHOT and len(schemas) == 79 and len(rows) == 270
    grouped = collections.defaultdict(list)
    for row in rows:
        grouped[row["table"]].append(row["values"])

    def literal(value):
        return {"null": lambda: None, "int": lambda: value["v"],
                "bool": lambda: int(value["v"]), "text": lambda: value["v"],
                "bytes_hex": lambda: bytes.fromhex(value["v"])}[value["k"]]()

    def q(name):
        return '"' + name.replace('"', '""') + '"'

    db = sqlite3.connect(target.resolve().as_uri() + "?mode=ro", uri=True)
    try:
        db.execute("PRAGMA query_only=ON")
        observed_rows = observed_values = 0
        for name, table in schemas.items():
            cols = [c["name"] for c in table["columns"]]
            keys = [cols.index(k) for k in table["primary_key"]]
            want = {tuple(literal(r[cols[i]]) for i in keys):
                    tuple(literal(r[c]) for c in cols) for r in grouped[name]}
            assert len(want) == len(grouped[name]), name
            records = db.execute("SELECT " + ",".join(map(q, cols)) + " FROM " + q(name)).fetchall()
            have = {tuple(r[i] for i in keys): r for r in records}
            assert len(records) == len(have) and have == want, name
            observed_rows += len(records)
            observed_values += sum(len(r) for r in records)
        assert observed_rows == 270 and observed_values == 4774
        assert db.execute("PRAGMA foreign_key_check").fetchall() == []
    finally:
        db.close()
    return {"tables": len(schemas), "exact_rows": observed_rows, "exact_values": observed_values}


def run(cli, out):
    prepare(SOURCE, out, "dense")
    out = out.resolve()
    home = out / "home"
    home.mkdir(mode=0o700)
    env = {"PATH": os.environ["PATH"], "HOME": str(home)}
    snapshot = out / "snapshot.jsonl"
    sequences = out / "sequences.json"
    reference = out / "reference.db"
    target = out / "target.db"
    wal = out / "target.db-wal"
    manifest = out / "manifest.json"
    floors = out / "floors.log"
    private_copy(reference, target)
    private_copy(out / "reference.db-wal", wal)

    def invoke(tag, args, fails=False):
        result = subprocess.run([str(cli), *map(str, args)], cwd=out, env=env,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                text=True, timeout=300, check=False)
        log = out / (tag + ".log")
        log.write_text(result.stdout)
        log.chmod(0o600)
        assert (result.returncode != 0) == fails, (tag, result.returncode, result.stdout)
        return result.stdout.strip()

    cap = invoke("capture", ["capture-native-schema-streamed", "--snapshot", snapshot,
                              "--reference-path", reference, "--domain", DOMAIN,
                              "--out", manifest])
    assert cap == "native_schema_objects=279 writable_target_supported=false", cap
    manifest.chmod(0o600)
    common = ["import-native-streamed", "--snapshot", snapshot, "--native-manifest", manifest,
              "--turso-path", target, "--target-quiesced", "true", "--batch-size", "7",
              "--domain", DOMAIN]
    interrupted = invoke("interrupted", common + ["--fail-after-batches", "7"], fails=True)
    assert interrupted == "Error: injected interruption after 7 committed native snapshot batches", interrupted
    expected = f"native_snapshot_imported={SNAPSHOT} imported="
    assert invoke("resumed", common) == expected + "73 skipped=7 writable_target_supported=false"
    assert invoke("repeat", common) == expected + "0 skipped=80 writable_target_supported=false"
    floor_text = invoke("floors", ["seed-unified-ordered-rules-v1-id-floors-streamed",
                                   "--snapshot", snapshot, "--manifest", sequences,
                                   "--native-manifest", manifest, "--target-path", target,
                                   "--target-quiesced", "true"])
    prefix, suffix = "ordered_rules_v1_id_floors=", " writable_target_supported=false"
    assert floor_text.startswith(prefix) and floor_text.endswith(suffix)
    floor = json.loads(floor_text[len(prefix):-len(suffix)])
    assert len(floor["serial_floors"]) == 35 and floor["observation_first_candidate"] > 0
    # Cross-check the full authored source contract and exact allocator identities,
    # rather than treating the two catalogue counts as an authority signal.
    source_contract = SOURCE.parents[2] / "tools/turso-migration/real-schema/unified-ordered-rules-v1-source-contract.json"
    header = json.loads(snapshot.read_text().splitlines()[0])
    contract = json.loads(source_contract.read_text())
    assert header["tables"] == contract
    table_names = {table["name"] for table in contract}
    source_sequences = json.loads(sequences.read_text())["evidence"]["sequences"]
    source_owners = {(seq["table_name"], seq["column_name"]) for seq in source_sequences}
    assert len(source_owners) == len(source_sequences) == 36
    observation = ("telegram_profile_identity_observations", "observation_id")
    serial_owners = {(item["table"], "id") for item in floor["serial_floors"]}
    assert observation in source_owners
    assert len(serial_owners) == len(floor["serial_floors"])
    assert serial_owners == source_owners - {observation}
    assert {table for table, _ in source_owners} <= table_names
    target.chmod(0o600)
    wal.chmod(0o600)
    before = {name: pin(path) for name, path in (("main", target), ("wal", wal))}
    pins = {"format": "anatase-composite-voice-v3-ordered-reactions-rules-v1-post-floor-pins-v1",
            "snapshot": pin(snapshot), "native_manifest": pin(manifest),
            "sequences": pin(sequences), "floor_report": pin(floors), **before}
    pins_path = out / "pins.json"
    pins_path.write_text(json.dumps(pins, sort_keys=True) + "\n")
    pins_path.chmod(0o600)
    audit_args = ["audit-post-floor-ordered-rules-v1", "--snapshot", snapshot,
                  "--native-manifest", manifest, "--manifest", sequences,
                  "--floor-report", floors, "--target-path", target, "--pins", pins_path,
                  "--target-quiesced", "true", "--pins-sha256"]
    wrong = invoke("wrong-pin", audit_args + ["0" * 64], fails=True)
    assert wrong == "Error: post-floor approved pin digest mismatch", wrong
    report = json.loads(invoke("post-floor", audit_args + [pin(pins_path)["sha256"]]))
    assert report["rows"] == 270 and report["batches"] == 80 and len(report["table_counts"]) == 79
    assert set(report["table_counts"]) == table_names
    assert report["foreign_keys"] == 33 and report["serial_floors"] == 35
    assert report["observation_allocator_verified"] is True
    assert report["writable_target_supported"] is False
    # Same genuine approved synthetic pins, same paths, different immutable
    # audit epochs. Legacy66 is the storage-verification core also required by
    # the existing Cursed origin constructor; no owner or transport is created
    # here. The ordered67 storage-only audit must refuse the Rules79 inputs too.
    for tag, legacy_command in (
        ("legacy66-refusal", "audit-post-floor-composite-voice-v3"),
        ("ordered67-refusal", "audit-post-floor-composite-voice-v3-ordered-reactions-v1"),
    ):
        refused = invoke(tag, [legacy_command, *audit_args[1:], pin(pins_path)["sha256"]], fails=True)
        assert refused == "Error: post-floor artifact precheck rejected", refused
        assert {"main": pin(target), "wal": pin(wal)} == before
        for sidecar in ("target.db-shm", "target.db-journal"):
            assert not (out / sidecar).exists(), sidecar
    assert {"main": pin(target), "wal": pin(wal)} == before
    for sidecar in ("target.db-shm", "target.db-journal"):
        assert not (out / sidecar).exists(), sidecar
    independent = out / "independent"
    independent.mkdir(mode=0o700)
    private_copy(target, independent / "local.db")
    private_copy(wal, independent / "local.db-wal")
    result = independent_readback(snapshot, independent / "local.db")
    assert {"main": pin(target), "wal": pin(wal)} == before
    print(json.dumps({**result, "batches": 80, "foreign_keys": 33, "allocators": 36,
                      "wrong_pin_refused": True, "old_storage_epochs_refused": 2,
                      "exact_catalogue_and_allocator_identities": True, "writable_target_supported": False}, sort_keys=True))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cli", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    run(args.cli.resolve(strict=True), args.output)
