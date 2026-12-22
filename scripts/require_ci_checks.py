#!/usr/bin/env python3
"""Fail closed unless every required CI check passed on the exact SHA.

Usage:
  require_ci_checks.py <sha> <check-name> [<check-name> ...]
  require_ci_checks.py --check-runs-file FILE <sha> <check-name> ...

Without --check-runs-file, check-runs are fetched from the GitHub API
for <sha> (repo from --repo or $GITHUB_REPOSITORY, token from
$GITHUB_TOKEN or $GH_TOKEN). The latest run per check name (highest
id) decides; it must be completed with conclusion "success".
"""
import json
import os
import sys
import urllib.request


def latest_by_name(check_runs):
    latest = {}
    for run in check_runs:
        name = run.get("name")
        run_id = run.get("id", 0)
        if name is None:
            continue
        if name not in latest or run_id > latest[name].get("id", 0):
            latest[name] = run
    return latest


def evaluate(check_runs, required):
    """Return (report_lines, failures) for the required check names."""
    latest = latest_by_name(check_runs)
    lines = []
    failures = []
    for name in required:
        run = latest.get(name)
        if run is None:
            lines.append(f"{name}: MISSING")
            failures.append(f"{name}: no check run for this SHA")
            continue
        status = run.get("status")
        conclusion = run.get("conclusion")
        lines.append(f"{name}: status={status} conclusion={conclusion} id={run.get('id')}")
        if status != "completed" or conclusion != "success":
            failures.append(
                f"{name}: status={status} conclusion={conclusion} (required: completed/success)"
            )
    return lines, failures


def fetch_check_runs(repo, sha, token):
    runs = []
    page = 1
    while page <= 10:
        url = (
            f"https://api.github.com/repos/{repo}/commits/{sha}/check-runs"
            f"?per_page=100&page={page}"
        )
        request = urllib.request.Request(url, headers={"Accept": "application/vnd.github+json"})
        if token:
            request.add_header("Authorization", f"Bearer {token}")
        with urllib.request.urlopen(request, timeout=30) as response:
            payload = json.load(response)
        batch = payload.get("check_runs", [])
        runs.extend(batch)
        total = payload.get("total_count", len(runs))
        if len(runs) >= total or not batch:
            return runs
        page += 1
    raise SystemExit("too many check-runs pages; refusing to guess")


def load_from_file(path):
    with open(path, encoding="utf-8") as handle:
        payload = json.load(handle)
    if isinstance(payload, list):
        return payload
    return payload.get("check_runs", [])


def main(argv):
    check_runs_file = None
    repo = None
    args = list(argv[1:])
    index = 0
    while index < len(args):
        arg = args[index]
        if arg == "--check-runs-file":
            index += 1
            check_runs_file = args[index]
        elif arg == "--repo":
            index += 1
            repo = args[index]
        elif arg.startswith("--"):
            print(f"unknown option: {arg}", file=sys.stderr)
            return 2
        else:
            break
        index += 1
    positional = args[index:]
    if len(positional) < 2:
        print(
            "usage: require_ci_checks.py [--check-runs-file FILE] [--repo OWNER/REPO] "
            "<sha> <check-name> [...]",
            file=sys.stderr,
        )
        return 2
    sha, required = positional[0], positional[1:]

    if check_runs_file:
        runs = load_from_file(check_runs_file)
    else:
        repo = repo or os.environ.get("GITHUB_REPOSITORY")
        if not repo:
            print("repository is required (--repo or GITHUB_REPOSITORY)", file=sys.stderr)
            return 2
        token = os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN")
        runs = fetch_check_runs(repo, sha, token)

    lines, failures = evaluate(runs, required)
    print(f"required CI checks for {sha}:")
    for line in lines:
        print(f"  {line}")
    if failures:
        for failure in failures:
            print(f"FAIL: {failure}", file=sys.stderr)
        return 1
    print("all required CI checks passed on this SHA")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
