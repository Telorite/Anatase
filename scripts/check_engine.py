"""Check the direct edges of every isolated crate, including optional and build deps."""
import json
import subprocess
from pathlib import Path

ALLOWED = {"anatase-engine-api": set(), "anatase-commands": {"anatase-engine-api"}}


def check(packages):
    by_name = {p["name"]: p for p in packages}
    for name, allowed in ALLOWED.items():
        edges = {d["name"] for d in by_name[name]["dependencies"]}
        if edges != allowed:
            raise ValueError(f"{name}: expected {allowed}, found {edges}")


if __name__ == "__main__":
    root = Path(__file__).resolve().parents[1]
    result = subprocess.check_output(
        ["cargo", "metadata", "--locked", "--format-version", "1", "--no-deps"], cwd=root
    )
    packages = json.loads(result)["packages"]
    check(packages)
    commands = next(p for p in packages if p["name"] == "anatase-commands")
    commands["dependencies"].append({"name": "sqlx"})
    try:
        check(packages)
    except ValueError as error:
        print("Rejected negative control", error)
    else:
        raise AssertionError("commands were allowed to depend on SQLx")
    commands["dependencies"].pop()
    check(packages)
    print("Engine and command boundaries passed")
