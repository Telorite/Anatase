#!/usr/bin/env python3
"""Offline exact cosine candidate recall on a labeled public vector corpus.

Input files are the local benchmark's meta.json, little-endian f32 corpus.bin
and query.bin, corpus_ids.tsv, query_ids.tsv and qrels.tsv (qid,did,grade).
No service requests are made. NumPy is required only for this benchmark.
"""
import argparse
import csv
import hashlib
import json
import math
from pathlib import Path
import time

import numpy as np


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset", type=Path)
    parser.add_argument("--query-ids", type=Path, help="optional CSV first column: deterministic subset query IDs")
    parser.add_argument("--cap", type=int, default=1000)
    args = parser.parse_args()
    root = args.dataset
    meta = json.loads((root / "meta.json").read_text())
    corpus_ids = np.loadtxt(root / "corpus_ids.tsv", dtype=np.int64, ndmin=1)
    query_ids = np.loadtxt(root / "query_ids.tsv", dtype=np.int64, ndmin=1)
    assert len(corpus_ids) == meta["n_corpus"] and len(query_ids) == meta["n_queries"]
    assert len(set(corpus_ids)) == len(corpus_ids) and len(set(query_ids)) == len(query_ids)
    assert 10 <= args.cap <= len(corpus_ids)
    corpus_path = root / "corpus.bin"
    query_path = root / "query.bin"
    assert corpus_path.stat().st_size == len(corpus_ids) * meta["dims"] * 4
    assert query_path.stat().st_size == len(query_ids) * meta["dims"] * 4
    corpus = np.memmap(corpus_path, dtype="<f4", mode="r", shape=(len(corpus_ids), meta["dims"]))
    queries = np.memmap(query_path, dtype="<f4", mode="r", shape=(len(query_ids), meta["dims"]))
    # Exact reference: all document vectors, no approximate index or lexical
    # ranking; one small query block at a time.
    corpus = np.asarray(corpus) / np.linalg.norm(corpus, axis=1)[:, None]
    queries = np.asarray(queries) / np.linalg.norm(queries, axis=1)[:, None]
    assert np.isfinite(corpus).all() and np.isfinite(queries).all()
    corpus_index = {int(doc): n for n, doc in enumerate(corpus_ids)}
    query_index = {int(query): n for n, query in enumerate(query_ids)}
    relevant = {}
    for query, doc, grade in np.loadtxt(root / "qrels.tsv", dtype=np.int64, ndmin=2):
        if grade > 0:
            relevant.setdefault(int(query), {})[corpus_index[int(doc)]] = int(grade)
    selected_queries = sorted(relevant)
    if args.query_ids:
        with args.query_ids.open(newline="") as handle:
            selected_queries = [int(row[0]) for row in csv.reader(handle)]
    assert len(set(selected_queries)) == len(selected_queries)
    assert all(query in relevant and query in query_index for query in selected_queries)
    thresholds = {"no_threshold": None, "0.5": 0.5, "0.6": 0.6, "0.7": 0.7}
    metrics = {name: [] for name in thresholds}
    start = time.monotonic()
    for chunk in range(0, len(selected_queries), 16):
        ids = selected_queries[chunk : chunk + 16]
        scores = queries[[query_index[q] for q in ids]] @ corpus.T
        for query, score in zip(ids, scores):
            labels = relevant[query]
            relevant_indices = np.array(list(labels), dtype=np.int64)
            boundary = np.partition(score, -args.cap)[-args.cap]
            tied = np.flatnonzero(score >= boundary)
            # Include ties at the partition boundary, then deterministically
            # order by score descending and original document ID ascending.
            order = tied[np.lexsort((corpus_ids[tied], -score[tied]))][: args.cap]
            ideal = sum((2**grade - 1) / math.log2(rank + 2)
                        for rank, grade in enumerate(sorted(labels.values(), reverse=True)[:10]))
            for name, threshold in thresholds.items():
                chosen = order if threshold is None else order[score[order] >= threshold]
                dcg = sum((2**labels.get(int(idx), 0) - 1) / math.log2(rank + 2)
                          for rank, idx in enumerate(chosen[:10]))
                metrics[name].append({
                    "recall10": len(set(chosen[:10]).intersection(labels)) / len(labels),
                    "ndcg10": dcg / ideal,
                    "candidate_recall": len(set(chosen).intersection(labels)) / len(labels),
                    "threshold_only_recall": 1.0 if threshold is None else float(np.mean(score[relevant_indices] >= threshold)),
                    "candidate_count": len(chosen),
                    "empty_rate": len(chosen) == 0,
                })
    elapsed = time.monotonic() - start
    hashes = {}
    for filename in ["meta.json", "corpus.bin", "query.bin", "corpus_ids.tsv", "query_ids.tsv", "qrels.tsv"]:
        with (root / filename).open("rb") as handle:
            hashes[filename] = hashlib.file_digest(handle, "sha256").hexdigest()
    result = {}
    for name, rows in metrics.items():
        result[name] = {key: round(sum(row[key] for row in rows) / len(rows), 6) for key in rows[0]}
        result[name]["candidate_count_p50"] = float(np.percentile([row["candidate_count"] for row in rows], 50))
        result[name]["candidate_count_p95"] = float(np.percentile([row["candidate_count"] for row in rows], 95))
    print(json.dumps({"corpus": len(corpus_ids), "queries": len(selected_queries), "cap": args.cap,
                      "source_npz_sha256": meta.get("source_npz_sha256"), "files_sha256": hashes,
                      "metrics": result, "seconds": round(elapsed, 3)}, indent=2))


if __name__ == "__main__":
    main()
