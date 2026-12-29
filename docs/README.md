# Bombay Documentation

- [User-Facing API Guide](user-facing-api.md) — Zero-Tokio host (`#[bombay::main]`, `#[bombay::test]`), method actors (`Answer::then` and `Answer::pipe`), pools, supervision (`SupervisorGroup`, `RunningApp::supervision_tree`), raw `Behavior` actors, durable entities, transactions, clustered entities, projections (`projection`, `table_projection`, `projection_sink`), sagas, operational `StateTable`s, HTTP (`axum`), and remote nodes (`remote`) on one `bombay::App`.
- [Architecture Overview](arch/architecture.md) — 5-layer pyramid, workspace directory segregation, and guarantee boundaries.
- [ADR 0001: Layer Bombay Modules with Pure `crates/` and `tests/layers/` Manifests](adr/0001-layer-bombay-crates.md) — Packaging, dependency, and `sans-IO` boundaries.
- [Driver Law](driver-law.md) — Formal causal-turn invariants of `bombay-engine` verified by [driver-law-manifest.json](driver-law-manifest.json) and [driver-template-manifest.json](driver-template-manifest.json).
