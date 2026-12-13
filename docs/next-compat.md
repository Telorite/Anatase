# Testing the next candidate

URL, antispam, statistics and their Teloxide facade share the snapshot from #634 (includes #632). Its core matches next at 04e326a6. Moderation comes from that next revision after #628. The facade in #634 predates command cleanup and the renderer extraction. Its Message type is exposed by the URL adapter. Moving the facade alone creates incompatible Message types. Cargo also rejects a patch between revisions of the same Git source. Move the pins together once there is one public SHA. Keep the deliberate RC1 decoder in testing/rc1-compat.

Run cargo check --workspace --all-targets --locked, cargo test --workspace --all-targets --locked, cargo check --locked --manifest-path fuzz/Cargo.toml and cargo test --locked --manifest-path testing/rc1-compat/Cargo.toml.
