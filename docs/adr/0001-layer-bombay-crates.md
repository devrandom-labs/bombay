# ADR 0001: Segregate Publishable `crates/` and Enforce 5-Layer Boundaries via `tests/layers/`

- **Status:** Accepted
- **Date:** 2026-11-30

## Context

Bombay builds a layered, deterministic distributed actor runtime over `bombay-behavior`:

1. **Public `crates.io` footprint (`crates/`):** Only crates generic enough for non-Bombay consumers (`bombay-behavior`, `bombay-behavior-actors`, `bombay-address`, `bombay-communication`, `bombay-timers`, `bombay-engine`, `bombay-macros`) plus the top-level runtime crate `bombay-rs` (`crates/bombay`) are published to `crates.io` (`release-plz.toml`). `observe` and `entity` were intentionally consolidated into `crates/bombay/src/` so users depend on one cohesive `bombay-rs` package.
2. **Repository directory segregation:** Mixing `publish = false` verification harnesses, fuzz targets, benchmark binaries, and CI gate tools inside `crates/` alongside publishable crates obscures the production surface, while embedding multi-thousand-line integration suites or obsolete PRD logs inside `src/` and `docs/` bloats published tarballs and context windows.
3. **Mechanical layer boundaries:** Without standalone Cargo manifests per internal layer, intra-crate cycles (`local <-> terminal`, `application <-> local/entity`, `remote <-> application`) and accidental `tokio`/`zenoh`/`axum` imports can silently leak into `sans-IO` domain logic.

## Decision

1. **Segregate workspace directories cleanly:**
   - `crates/` holds **only** publishable production crates: `crates/bombay` (`bombay-rs`), `crates/bombay-engine`, and `crates/bombay-macros`. Published manifests set explicit `exclude` globs so `crates.io` tarballs ship only production `src/`, `README`, `CHANGELOG.md`, and licenses.
   - `tests/` holds **all** `publish = false` verification, fuzz, performance, downstream-compatibility, transport-custody, and architectural layer-isolation packages (`tests/observe-{tests,fuzz,perf}`, `tests/engine-fuzz`, `tests/renamed-downstream`, `tests/transport-custody`, and `tests/layers/*`).
   - `tools/` holds internal CI tooling (`tools/mutants-gate`, `tools/references.sh`), with mutation baselines under `.cargo/mutants-baseline.json`.
   - `docs/` retains only live user guides, formal invariants (`driver-law.md`), ADRs, and architecture docs; active execution backlog lives on [GitHub Project #6](https://github.com/orgs/devrandom-labs/projects/6).

2. **Enforce the 5-layer pyramid inside `crates/bombay/src/` via `publish = false` manifests under `tests/layers/`:**

```text
Layer 0 (Pure Algebra, published):
  bombay-behavior

Layer 1 (Runtime-Independent Primitives):
  published: bombay-behavior-actors | bombay-engine | bombay-address | bombay-communication | bombay-timers
  in bombay-rs: crates/bombay/src/observe/  <-- verified standalone by tests/observe-tests (publish = false)

Layer 2a (Pure sans-IO Domain State Machines — zero tokio/zenoh/axum/clocks/fs/locks):
  crates/bombay/src/domain/{auth,wire,placement,durable}/
  verified standalone by tests/layers/domain-{auth,wire,placement,durable}/Cargo.toml (publish = false, clippy.toml)

Layer 2b (Local Runtime Kernel, Entity Directory, Narrow Port Traits & Deterministic SIM):
  crates/bombay/src/{actors,actor_outcome,retirement,worker_preparation,termination,address,local,actor_execution,terminal,launch,topology,capabilities,entity,interface,ports,sim}/
  verified standalone by tests/layers/runtime/Cargo.toml (publish = false; zero zenoh/axum/application)

Layer 3 (Single-Technology Adapters — enforced by cargo-deny + ast-grep):
  crates/bombay/src/remote/ (sole owner of bombay-zenoh*, verified by tests/layers/remote/Cargo.toml)
  crates/bombay/src/http/   (sole owner of axum*, verified by tests/layers/axum/Cargo.toml)

Layer 4 (Public Composition Facade & Portable Conformance):
  crates/bombay/src/{lib.rs,application,testing}/ (published as bombay-rs; optional driver-free `durable` + `conformance` features)
  examples/* | ops/k8s
```

3. **First-principles standalone design & crate reuse:** `bombay` owns its actor, entity, placement, SIM, and narrow port contracts directly on first principles (reusing published `cesr-rs` / `keri-events` / `keri-rs` primitives via `#626` and integrating driver-free `mnesis` + `mnesis-store` behind optional `feature = "durable"` via `#626` + `#479`, retiring the separate `mnesis-bombay` bridge while keeping physical database drivers and downstream product choices outside `bombay-rs`).

## Consequences

- `cargo publish -p bombay-rs` packages 100% of Bombay's runtime, domain, adapter, and opt-in conformance modules into one lean tarball with zero extra `crates.io` crates.
- Every internal layer boundary (`observe`, `domain-*`, `runtime`, `http`, `remote`) is enforced by real `rustc` dependency resolution under `tests/layers/*`, `cargo deny check bans`, and `architecture/check.sh`.
