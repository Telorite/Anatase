#!/usr/bin/env python3
"""Author a new terminal-legacy synthetic source before any SQL executes.

The existing empty-RAG program, manifest and artifacts remain independent
and unchanged. Only two independently identified *authored tuple lines*
are replaced while generating a separate source program. No source database
is opened, and no existing pending row is updated or deleted.
"""
import argparse
import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).parent
EMPTY_SQL_SHA = '1e2883ee2c85a09a0b9d8c4f4a76d335a33af0a285abaa46b6a9d1d777ae7072'
EMPTY_MANIFEST_SHA = '7a61c9d92fa73bed175511b1053fc5a79553546beca88c074bd5d37ba5fea1e1'
REPLACEMENTS = {
    'afe43c206fd5e436ceb723aa3e1cd0317438f992d2a033095c152d32a9f0382b':
        (b"(7001,21,", b"'pending',2,NULL", b"'dead',10,'fixture_terminal_no_replay'"),
    'e4903a45cb8e5f5cf1d0266caf568e33dc3e67c5231810cda0011cb97c5215a7':
        (b"VALUES(123456,990001,", b"'pending',0,NULL", b"'dead',10,'fixture_terminal_no_replay'"),
}
TERMINAL_COUNTS = {
    'total': 4,
    'done': 1,
    'dead': 3,
    'pending': 0,
    'authored_terminal_no_replay_examples': 2,
}
SUFFIX = b"""
-- Independent authored terminal-legacy examples: no real prior effects or
-- reconciliation are claimed. Both formerly pending examples are authored
-- dead in this new source; the original pending source remains unchanged.
DO $cursed_terminal_legacy$
BEGIN
  IF (SELECT count(*) FROM public.telegram_update_inbox) <> 4
     OR (SELECT count(*) FROM public.telegram_update_inbox WHERE status='done') <> 1
     OR (SELECT count(*) FROM public.telegram_update_inbox WHERE status='dead') <> 3
     OR (SELECT count(*) FROM public.telegram_update_inbox WHERE status='pending') <> 0
     OR (SELECT count(*) FROM public.telegram_update_inbox
         WHERE (bot_id,update_id) IN ((7001,21),(123456,990001))
           AND status='dead' AND attempts=10
           AND last_error='fixture_terminal_no_replay' AND processed_at IS NULL) <> 2
  THEN RAISE EXCEPTION 'terminal legacy authored source mismatch'; END IF;
END;
$cursed_terminal_legacy$;
"""


def require(ok, message):
    if not ok:
        raise ValueError(message)


def digest(value):
    return hashlib.sha256(value).hexdigest()


def derive(raw):
    require(digest(raw) == EMPTY_SQL_SHA, 'old independent empty source SQL drift')
    seen = set()
    emitted = []
    for line in raw.splitlines(keepends=True):
        sha = digest(line)
        if sha in REPLACEMENTS:
            marker, old, new = REPLACEMENTS[sha]
            require(sha not in seen and marker in line and line.count(old) == 1,
                    'authored legacy tuple drift or duplicate')
            seen.add(sha)
            line = line.replace(old, new, 1)
        emitted.append(line)
    require(seen == set(REPLACEMENTS), 'missing authored pending tuple')
    return b''.join(emitted) + SUFFIX


def derive_manifest(raw):
    require(digest(raw) == EMPTY_MANIFEST_SHA, 'old independent expectation drift')
    value = json.loads(raw)
    require(value['total_rows'] == 251 and len(value['table_counts']) == 66
            and value['table_counts']['telegram_update_inbox'] == 4
            and value['fk_count'] == 32 and len(value['source_sequence_floors']) == 33,
            'old independent source shape drift')
    value['legacy_inbox_terminal'] = TERMINAL_COUNTS
    return value


def produce(new_results_dir):
    raw = (new_results_dir / 'cursed-empty-rag-source-fixture.sql').read_bytes()
    expected = derive_manifest((new_results_dir / 'cursed-empty-rag-fixture-expected.json').read_bytes())
    authored = (ROOT / 'cursed-terminal-legacy-fixture-expected.json').read_bytes()
    require(json.loads(authored) == expected, 'terminal legacy authored expectation drift')
    emitted = derive(raw)
    with (new_results_dir / 'cursed-terminal-legacy-source-fixture.sql').open('xb') as f:
        f.write(emitted)
    with (new_results_dir / 'cursed-terminal-legacy-fixture-expected.json').open('xb') as f:
        f.write(authored)
    evidence = {
        'format': 'anatase-cursed-terminal-legacy-source-recipe-v1',
        'base_empty_source_sql_sha256': EMPTY_SQL_SHA,
        'replaced_authored_tuple_sha256': list(REPLACEMENTS),
        'emitted_sha256': digest(emitted),
        'expected_manifest_sha256': digest(authored),
        'rows': expected['total_rows'],
        'legacy_inbox_terminal': TERMINAL_COUNTS,
        'runtime_supported': False,
    }
    with (new_results_dir / 'cursed-terminal-legacy-source-recipe.json').open('x') as f:
        json.dump(evidence, f, indent=2)
        f.write('\n')
    print(json.dumps(evidence, sort_keys=True))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('new_results_dir', type=Path)
    produce(parser.parse_args().new_results_dir)
