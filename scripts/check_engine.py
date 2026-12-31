"""Check compile-time isolation, production wiring and deliberate bypasses."""
import json
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
# The command grammar uses the existing pure regex parser/matcher crates.
# Infrastructure dependencies remain forbidden; engine-api stays dependency-free.
ALLOWED = {"anatase-engine-api": set(), "anatase-commands": {"anatase-engine-api", "regex", "regex-syntax"}}


def check(packages):
    by_name = {p["name"]: p for p in packages}
    for name, allowed in ALLOWED.items():
        edges = {d["name"] for d in by_name[name]["dependencies"]}
        if edges != allowed:
            raise ValueError(f"{name}: expected {allowed}, found {edges}")


def check_source(text):
    if re.search(r"\b(AppState|sqlx|PgPool|teloxide|Requester|Bot|tg_ai_bot_teloxide|include)\b|#\s*\[\s*path\s*=", text):
        raise ValueError("isolated handler has an infrastructure dependency")


def wiring(adapter, report, engine):
    if not re.search(r"request\s*\.\s*handle\s*\(", adapter):
        raise ValueError("statistics entry point bypasses the command")
    if re.search(r"\b(sqlx|PgPool|repo)\b|\.\s*(pool|report|ranking|user_report)\b|\b\w+_report_data\s*\(", adapter + report):
        raise ValueError("transport bypasses a bound capability")
    if re.search(r"map_err\s*\(\s*\|\s*_\s*\|\s*Failure::Unavailable", engine):
        raise ValueError("erased internal error")


def reject(test, *args):
    try:
        test(*args)
    except ValueError:
        return
    raise AssertionError(f"negative control passed {test.__name__}")


if __name__ == "__main__":
    packages = json.loads(subprocess.check_output(
        ["cargo", "metadata", "--locked", "--format-version", "1", "--no-deps"], cwd=ROOT
    ))["packages"]
    check(packages)
    for name in ALLOWED:
        package = next(p for p in packages if p["name"] == name)
        for dep in ["sqlx", "teloxide", "tg_ai_bot_teloxide"]:
            package["dependencies"].append({"name": dep, "rename": "helper", "optional": True})
            reject(check, packages)
            package["dependencies"].pop()
        for path in Path(package["manifest_path"]).parent.rglob("*.rs"):
            check_source(path.read_text())
    for example in ["use sqlx as helper;", "fn call(_: &AppState) {}", 'include!("app.rs");']:
        reject(check_source, example)
    adapter = (ROOT / "src/telegram/command_handler/read_only/stats.rs").read_text()
    report = (ROOT / "src/features/stats/report.rs").read_text()
    engine = (ROOT / "src/engine.rs").read_text()
    wiring(adapter, report, engine)
    reject(wiring, "", report, engine)
    reject(wiring, adapter, report + "state.pool.clone()", engine)
    reject(wiring, adapter, report + "stats::user_stats_report_data(pool)", engine)
    reject(wiring, adapter, report, "x.map_err(|_| Failure::Unavailable)")
    print("Engine and command boundaries passed")
