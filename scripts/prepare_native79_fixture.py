#!/usr/bin/env python3
"""Materialize only the exact, compact, generated native79 test data."""
import argparse
import gzip
import hashlib
from pathlib import Path
import stat

PINS = {
    "before.db": (4096, "2bcfad6941602bb75efb40a0f81a310d59075336378cf4cf9bc0bb0522629134"),
    "before.db-wal": (3876952, "0482995b84feb8d43b590017cd31dd8bdf04575265d485a24b4f1825465577ca"),
    "after.db": (4096, "2bcfad6941602bb75efb40a0f81a310d59075336378cf4cf9bc0bb0522629134"),
    "after.db-wal": (4004672, "f517d58906348ea27f5f37cae566d55ba4cfb41a9bdda8dbd77a6e5d0d1f80c7"),
    "snapshot.jsonl": (138046, "f0c8f104e016b643b36c7aa3392046834b2549c565c9f2a7d0c916b19042ab4b"),
    "sequences.json": (21296, "e9338a0d6777ffa985829bd82365cbd417284a4a3fdf09d578a772fc3ce47ff0"),
    "after-deletes.db-wal": (3918152, "a40acec82748ddb6a2c210022660862a22ba636ee8eb530698d91ef615efe597"),
    "dense-snapshot.jsonl": (369925, "f9a1e38e3133ae2e532e58acbd280d37e8b95e6fb98489a6173ae512d4b456d7"),
    "dense-sequences.json": (21274, "a9de8bf13bf7af8d872ad3949a4a48cc0cca79a54f1a0652b4726f9d272dc3e9"),
    "empty.db-wal": (3135352, "33ff58b569fb07d6db97b8c376aa51f8dc127f527bd76f05aeeca10b8593718e"),
    "dense-runtime.db": (1691648, "f5b623197555c7b1de34cee6d294517b7c13e8bc21dabc532a1f5e009134ca13"),
    "dense-runtime.db-wal": (1268992, "5274ba9a61fcf9cf25015bb19b406541662fdb3c4504efbfaab9750baac8b53b"),
}
REVERSE_NAMES = ("before.db", "before.db-wal", "after.db", "after.db-wal", "snapshot.jsonl", "sequences.json")
SOURCE = Path(__file__).resolve().parents[1] / "testing/rules/native79"


def read_exact(source: Path, name: str) -> bytes:
    size, digest = PINS[name]
    path = source / (name + ".gz")
    if not stat.S_ISREG(path.lstat().st_mode):
        raise ValueError(f"not a regular fixture: {name}")
    with gzip.open(path, "rb") as stream:
        data = stream.read(size + 1)
    if len(data) != size or hashlib.sha256(data).hexdigest() != digest:
        raise ValueError(f"wrong synthetic fixture length or digest: {name}")
    return data


def prepare(source: Path, out: Path, mode: str) -> None:
    if mode == "rules":
        mapping = {"before.db": "target.db", "before.db-wal": "target.db-wal"}
    elif mode == "dense-runtime":
        mapping = {"dense-runtime.db": "target.db", "dense-runtime.db-wal": "target.db-wal"}
    elif mode == "dense":
        mapping = {"before.db": "reference.db", "empty.db-wal": "reference.db-wal",
                   "dense-snapshot.jsonl": "snapshot.jsonl", "dense-sequences.json": "sequences.json"}
    elif mode in ("reverse", "reverse-deletes"):
        mapping = dict(zip(REVERSE_NAMES, REVERSE_NAMES))
        if mode == "reverse-deletes":
            del mapping["after.db-wal"]
            mapping["after-deletes.db-wal"] = "after.db-wal"
    else:
        raise ValueError("unknown synthetic fixture mode")
    # Validate all inputs before publishing any output.
    contents = {dst: read_exact(source, src) for src, dst in mapping.items()}
    if not out.exists():
        out.mkdir(mode=0o700)
    if not stat.S_ISDIR(out.lstat().st_mode) or any(out.iterdir()):
        raise ValueError("fixture output must be an empty real directory")
    for name, data in contents.items():
        path = out / name
        with path.open("xb") as file:
            file.write(data)
        path.chmod(0o600)
    print(f"verified {len(contents)} exact synthetic native79 files")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("rules", "reverse", "reverse-deletes", "dense", "dense-runtime"))
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    prepare(SOURCE, args.output, args.mode)
