# AGENTS.md

Rust, edition 2024. Before calling work done: `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test` (set `KAFKA_BROKERS` to run the integration tests against a real Kafka, e.g. sensorgrid's `docker compose --profile kafka up -d kafka` on `127.0.0.1:9095`).

- Every PUBACK/PUBREC goes out only after Kafka acknowledged the record, in the order the PUBLISHes arrived. Keep it that way; `tests/ingress.rs` checks it.
- Records are enqueued in the order they're read (per-key order relies on it with the idempotent producer).
- Keep the output identical to sensorgrid's MQTT-to-Kafka bridge (key, `gateway` header, value as received) so the two are interchangeable.
- Benchmark numbers in README.md come from sensorgrid's `scripts/bench-kafka.ts latency --ingress`; raw lines are in sensorgrid's `docs/results/kafka.jsonl`. Don't change them without rerunning.
- Commits: clear messages, no AI attribution.
