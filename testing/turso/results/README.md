# Embedded archive comparison

The production database remains PostgreSQL. Reproduce with [compare.sh](../compare.sh)
from [these instructions](../README.md#integration-revision).

| Input | Revision |
|---|---|
| Baseline manifest and lock | Telorite/Anatase `aba6a45a9347ab09af1b74a01efba221548ec390` |
| Old Turso | Mar2ianen/turso `0a340583eabbfeaea1f64c63290f85ec62b64173` |
| Integration | Mar2ianen/turso `8e0e39645899bf6ab90de758d280c651f2b07e80` |
| Storage V2 | Mar2ianen/teloxide-fork `1054a4e4c74c047747db59808b2adb42ef5eb8bc` |

Linux x86_64, Ryzen AI 9 H 365, Rust 1.100.1 release, tmpfs, old then new,
fresh processes, no OS cache flush. Each side uses the same instrumented
adapter and deterministic Russian corpus from the previous test. There are
2,260,000 messages in one scope, 79 authors, 67 groups, no embeddings,
4096 per transaction and a single reader. Every query checks all ten IDs.
Other local builds and PostgreSQL tests overlapped part of the run.
One paired run cannot establish statistical significance. The candidate
changes both the engine and tokenizer.

## Staged import

[Old log](old.txt) and [integration log](new.txt). To time index construction
independently both runs defer CREATE INDEX until ingestion finishes. The
[previous inline run](../../../docs/pr12-regressions.md#turso-scale-historical-inline-baseline)
maintained FTS during inserts. Comparing its 8922 seconds to staged load
would conflate the indexing schedule with the engine change.

| Phase | Old | Integration |
|---|---:|---:|
| Spool s | 0.676 | 0.381 |
| Insert loop excluding commit and reconciliation s | 14.887 | 12.761 |
| Sum of batch commit wall times s | 0.511 | 0.391 |
| Final all-column reconciliation s | 2.460 | 1.984 |
| Load including commits and reconciliation s | 17.858 | 15.137 |
| Largest sampled post-batch WAL bytes | 4935792 | 4935792 |
| Load checkpoint truncate ms | 1.055 | 0.756 |
| DB bytes before FTS | 405291008 | 405291008 |
| FTS build including commit s | 8.994 | 8.554 |
| WAL bytes after FTS | 204632192 | 204702232 |
| FTS checkpoint truncate ms | 9.859 | 8.544 |
| Final DB bytes after truncate | 461926400 | 461996032 |
| Total s | 27.540 | 24.081 |
| Rows/s | 82064 | 93850 |
| Process peak KiB through load | 29788 | 31312 |
| Process peak KiB through queries | 314956 | 310836 |

T01 streams commit payloads internally. Commit includes engine bookkeeping
and possible automatic checkpointing. WAL length samples miss transient peaks.
Explicit checkpoints returned success and zero-length WAL. These timings
on tmpfs cannot predict durable disk sync latency or prove a memory bound.

| Search µs | First | Warm p50 | p95 | p99 |
|---|---:|---:|---:|---:|
| Old literal | 558181 | 546471 | 621495 | 649374 |
| New literal | 518348 | 532883 | 603270 | 617314 |
| Old FTS | 137019 | 40304 | 47496 | 49474 |
| New FTS | 164915 | 47284 | 58182 | 60695 |

30 warm samples per mode, nearest rank, so p99 is the maximum.
Both samples include the same 30 timed reads after reopening the file.

## SQL and runtime gates

[EXPLAIN, EQP, unique opcodes and timings](plans.txt) in execution order,
old first. The statements for cohort reads, literal, FTS, vector and
hybrid retrieval come from the adapter. Both engines use facts_time and
a sorter for human_days. FTS uses IndexMethodQuery and a temporary ordering
B-tree. Literal, vector and hybrid use facts_time and a temporary ordering
B-tree. There are no vector rows in the scale fixture.

T11 Composite Top-K requires explicit score descending and rowid ascending.
Anatase orders by timestamp and message ID, so that path does not apply.
The new FTS schema uses the experimental index method and ru_stem,
including Russian case folding, ё normalization and stemming. T04 compact
JSONB lacks read-path integration in the fork report and these tables use
no JSONB. T05 concerns allocator conflicts in benchmark binaries. Neither
is credited with an improvement here.

The following separate probes run five times in fresh per-case processes,
including row consumption and independent uniqueness, cardinality, count
and order checks. RSS includes the verifier. These queries are diagnostic
and do not replace the application's cohort semantics.

| Probe | Old median ms | New median ms | Old peak KiB | New peak KiB |
|---|---:|---:|---:|---:|
| DISTINCT human, 79 keys | 467.254 | 401.089 | 28272 | 27972 |
| DISTINCT at+0, 2260000 keys | 6254.166 | 9832.035 | 349004 | 210792 |
| GROUP BY human, sorter | 785.297 | 716.816 | 147376 | 149240 |
| GROUP BY human, hash | unavailable | 463.752 | unavailable | 28776 |

T02 updates memory accounting and spill behavior behind HashDistinct.
Both plans used this opcode. The wide probe forces a computed key on
the covering time index. Compare the median and process high-water mark separately.
No spill counters were collected, so the timing cannot identify a causal
mechanism. T03 requires TURSO_HASH_AGG=1 before prepare and a retained
ORDER BY. HashAggInit/Step/Next were present for count ordering with
a human tie-breaker. Removing ORDER BY retained sorting even with the
flag. Leave the environment override unset outside the probe.

## Vector kernel lab

[Raw output](vectors.txt). Each mode ran in its own release process with
4096 deterministic normalized 512-dimensional float32 rows, 100 held-out
queries, seed 42. The oracle exhaustively ranks scalar f64 dots outside
the timed region. The same 8388608-byte corpus stays resident in all modes.
Additional payload is the encoded data including norms, norm array or
reported cache bytes. It excludes allocator and codec overhead. These
kernels provide no persistent SQL index to size. Process RSS includes
the oracle. Latencies cover candidate generation and ranking.

| Kernel | Recall@10 | p50 µs | p95 µs | p99 µs | Peak KiB | Additional bytes |
|---|---:|---:|---:|---:|---:|---:|
| Exact SIMD cosine | 1.0000 | 319 | 344 | 423 | 11736 | 0 |
| TurboQuant | 0.7180 | 1312558 | 1705142 | 1774842 | 15304 | 1081344 |
| PBQ | 0.6870 | 467776 | 661759 | 777260 | 14812 | 1146880 |
| Matryoshka exact bounded | 1.0000 | 1930 | 2187 | 2393 | 11900 | 16384 |
| Matryoshka shortlist | 0.5170 | 1094 | 2367 | 2520 | 11624 | 16384 |
| Dense prefix cache shortlist | 0.5170 | 528 | 1022 | 1030 | 13880 | 2162688 |

T06 uses the fork's dense f32 cosine entry point with simd on Linux x86_64.
The lab feature enables turso_core/bench. T07 uses 4-bit dense Haar IP codes with Gaussian QJL
and per-row estimate_dot, including query rotation. PBQ composes that codec
over the fork evaluator's 128/128/256 blocks. T08 and dense cache shortlist
256 rows on 128 coordinates and rerank in full. Dense uses stage, publish
and token-scoped iteration. This random corpus lacks trained prefix structure.
Quality does not transfer to production embeddings. All experimental modes
remain outside SQL retrieval. PostgreSQL parity remains unmeasured.

## File boundary

[Separate processes](formats.txt) interrupt the old importer via process
exit after its first two rows commit. Integration blocks reads until a
single further two-row batch finishes reconciliation including embeddings.
Storage V2 markers survive cross-version reopen. The v1 analyzer retains
literal word forms. Old Turso rejects ru_stem while loading schema 2,
before the application version check. Integration can still reopen that
file and rollback selects the preserved v1 generation. Unit tests cover
transaction rollback on conflict and digest or embedding mismatches.
There is no atomic commit across archive and KV files.

## Historical inline comparison

The earlier [0a340583 run](inline-old.txt) maintained FTS during the
2,260,000 inserts. [3392ce3](inline-3392ce3.txt) repeated this schedule
before integration advanced to 8e0e396. The old run used tmpfs. The second
used btrfs after a tmpfs quota failure, with concurrent builds and a reopen
before query timing. These measurements do not isolate engine effects.
The last revision change touches TurboQuant and vector dot products.
The controlled staged comparison above uses the final pin on both the
analytics and Storage V2 paths.

| Inline | 0a340583 | 3392ce3 |
|---|---:|---:|
| Import seconds | 8922.09 | 11632.71 |
| Rows per second | 253.3 | 194.3 |
| Peak KiB | 361252 | 319668 |
| Files bytes | 476993512 | 472798928 |
| Literal p50/p95/p99 µs | 494639/517612/531473 | 726863/987650/1176479 |
| FTS p50/p95/p99 µs | 36930/37970/39141 | 111641/167650/174514 |
