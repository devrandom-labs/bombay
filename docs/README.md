# Bombay Documentation

- [User-Facing API Guide](user-facing-api.md) — Composing typed `Behavior` actors, topologies, entities, HTTP (`axum`), and remote nodes (`remote`) in `bombay-rs`.
- [Architecture Overview](arch/architecture.md) — 5-layer pyramid, workspace directory segregation, and guarantee boundaries.
- [ADR 0001: Layer Bombay Modules with Pure `crates/` and `tests/layers/` Manifests](adr/0001-layer-bombay-crates.md) — Packaging, dependency, and `sans-IO` boundaries.
- [Driver Law](driver-law.md) — Formal causal-turn invariants of `bombay-engine` verified by [driver-law-manifest.json](driver-law-manifest.json) and [driver-template-manifest.json](driver-template-manifest.json).
