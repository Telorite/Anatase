#!/usr/bin/env python3
"""Author a separate fresh synthetic source recipe; never filter imported rows.

Input is the canonical generated corrective-v3 SQL and manifests in a *new*
results directory, before they are executed. Select the reviewed fixture parts
without first-comment parent/history/research producers. No source database
is opened here. The original nonempty recipe and manifests remain unchanged.
"""
import argparse
import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).parent
BASE_SHA = 'a41d3490f3a72bbfd9308381931139be99de8fb1c16a8aa4aab38443a5cfde2d'
EMPTY = {
    'chat_research_runs': (4, 6),
    'llm_generations': (6, 9),
    'post_comment_job_operator_audit': (6, 8),
    'post_comment_jobs': (15, 18),
    'post_history_entries': (7, 10),
    'search_runs': (3, 5),
}
PARTS = (
    ('INSERT INTO public.post_comment_jobs(',
     '-- Unified fixture part: reaction_source_fixture.sql',
     'ea1a8cfbb16fd164c355909cccda59f372798ec95afeafab6b294b6599721d4e'),
    ('-- Unified fixture part: first_comment_source_fixture.sql',
     '-- Unified fixture part: ask_storage_source_fixture.sql',
     '226cc4f8b40720c6e01c4b858582a304859e65c89072a6029d32c4d46cac2531'),
)


def require(ok, message):
    if not ok:
        raise ValueError(message)


def digest(value):
    return hashlib.sha256(value).hexdigest()


def expected_manifest(base):
    require(base == json.loads((ROOT / 'composite-voice-v3-fixture-expected.json').read_text()),
            'nonempty baseline expected manifest drift')
    for table, (count, floor) in EMPTY.items():
        require(base['table_counts'][table] == count, 'source row count drift: ' + table)
        base['table_counts'][table] = 0
        rows = [f for f in base['source_sequence_floors'] if f['table'] == table]
        require(len(rows) == 1 and rows[0]['last_value'] == floor and rows[0]['column'] == 'id',
                'source floor drift: ' + table)
        rows[0].update(last_value=1, is_called=False)
    base['total_rows'] = sum(base['table_counts'].values())
    require((len(base['table_counts']), base['total_rows'], len(base['source_sequence_floors']), base['fk_count']) == (66, 251, 33, 32), 'empty RAG fixture shape drift')
    return base


def produce(directory):
    raw = (directory / 'composite-voice-v3-source-fixture.sql').read_bytes()
    require(digest(raw) == BASE_SHA, 'canonical source SQL drift')
    sql = raw.decode()
    for start, end, sha in PARTS:
        # The first start spelling also occurs later, but the independent
        # reviewed start/end span hash disambiguates the earlier archive part.
        a, b = sql.index(start), sql.index(end)
        require(a < b and digest(sql[a:b].encode()) == sha, 'source fixture part drift')
        sql = sql[:a] + '-- Cursed-shaped fixture: omit dormant producer part before execution.\n\n' + sql[b:]
    for table in EMPTY:
        # Whole source recipe must have no residual producer statement. No
        # DELETE/TRUNCATE/setval repair even in the disposable source DB.
        import re
        require(not re.search(r'(?i)\b(?:insert\s+into|update|delete\s+from|truncate(?:\s+table)?)\s+(?:public\.)?' + table + r'\b', sql), 'producer remains: ' + table)
    # Audit without mutating/resetting the sequences: fresh PG defaults must
    # be exactly uncalled. Check all omitted tables because child facts cannot
    # be silently orphaned. Runtime profile only requires the two RAG tables.
    sql += '\n-- Independent empty-producer source gate, no row/sequence mutation.\nDO $cursed_empty_rag$\nDECLARE n bigint; v bigint; called boolean;\nBEGIN\n'
    for table in EMPTY:
        sql += f"  SELECT count(*) INTO n FROM public.{table};\n  IF n <> 0 THEN RAISE EXCEPTION 'nonempty {table}'; END IF;\n"
        sql += f"  SELECT last_value,is_called INTO v,called FROM public.{table}_id_seq;\n  IF v IS DISTINCT FROM 1 OR called IS DISTINCT FROM false THEN RAISE EXCEPTION 'nonfresh {table} allocator'; END IF;\n"
    sql += 'END;\n$cursed_empty_rag$;\n'
    expected = expected_manifest(json.loads((directory / 'composite-voice-v3-fixture-expected.json').read_text()))
    require(expected == json.loads((ROOT / 'cursed-empty-rag-fixture-expected.json').read_text()), 'authored empty expected manifest drift')
    emitted = sql.encode()
    with (directory / 'cursed-empty-rag-source-fixture.sql').open('xb') as f:
        f.write(emitted)
    evidence = {'format': 'anatase-cursed-empty-rag-source-recipe-v1', 'base_source_sql_sha256': BASE_SHA, 'omitted_parts_sha256': [p[2] for p in PARTS], 'emitted_sha256': digest(emitted), 'expected_manifest_sha256': digest((ROOT / 'cursed-empty-rag-fixture-expected.json').read_bytes()), 'rows': expected['total_rows'], 'runtime_supported': False}
    with (directory / 'cursed-empty-rag-source-recipe.json').open('x') as f:
        json.dump(evidence, f, indent=2); f.write('\n')
    print(json.dumps(evidence, sort_keys=True))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('new_results_dir', type=Path)
    produce(parser.parse_args().new_results_dir)
