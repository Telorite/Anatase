# Embedded read model

Use Rust 1.100.1 and this directory's independent Cargo.lock. This exercises the native Turso fork with FTS enabled. Do not point the adapter at a production file. The application keeps PostgreSQL as its configured store.

```sh
cargo +stable test --locked --all-targets
cargo +stable run --release --locked --example latency
```

Supply one immutable, already authorized snapshot per instance, chat and filename. Use second-precision Telegram dates. Project the human population before import. Exclude private and unsupported content before providing public text. Missing content and empty content are distinct. Embeddings require 512 finite components and nonzero norm. The caller must enforce source visibility.

Repeat import with identical snapshot and a batch size of 1 through 4096 until it returns true. A checkpoint and its rows commit together. The digest covers the sorted input. Incomplete generations cannot serve reads. Keep the previous file available and switch back to that generation for rollback. New edits, deletes or a changed cutoff require a fresh generation. There is no live replication or PostgreSQL exporter here.

Literal search uses folded substring matching. FTS uses the fork tokenizer. Vector retrieval orders by cosine distance. Hybrid prefers literal hits and then embedding distance, falling back to literal when the query vector is absent. This ordering has not been validated against PostgreSQL ranking. No claim is made for morphology, snippets, offset pagination, visibility filters or ANN performance. Both backends read the same cohort fixture. A complete retrieval parity suite remains outstanding.

The benchmark uses a temporary file, 4096 deterministic messages, one reader, a first sample followed by 200 warm reads per mode and verified IDs. It measures the current process without flushing OS caches. A first read is not a controlled cold-cache measurement.

The test-only teloxide-storage dependency comes from Mar2ianen/teloxide-fork #636.
Both crates resolve the same Turso Git revision. The coexistence test uses
separate files for the KV marker and the FTS archive. The marker is written
after import completion and checked after reopening. It is not a distributed
transaction or a production recovery protocol.
