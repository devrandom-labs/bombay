# Bombay Architecture

Bombay is a layered, deterministic distributed actor runtime in Rust built over the pure `bombay-behavior` transition algebra ([ADR 0001](../adr/0001-layer-bombay-crates.md)).

## Repository Layout

```text
bombay/
├── crates/                  # Publishable production crates ONLY
│   ├── bombay/              # bombay-rs (Layers 1–4 packaged as one lean crate)
│   ├── bombay-engine/       # Universal direct-Behavior causal-turn Driver
│   └── bombay-macros/       # #[bombay::actor] and topology! proc-macros
├── examples/                # Runnable standalone and multi-process examples
├── tests/                   # Non-published verification, fuzz, perf & layer checks
│   ├── engine-fuzz/         # Causal-turn libFuzzer harness
│   ├── layers/              # publish = false Cargo manifests enforcing Layers 2a, 2b, 3
│   ├── observe-{tests,fuzz,perf}/
│   ├── renamed-downstream/  # Downstream crate-renaming compatibility test
│   └── transport-custody/   # Isolated TLS & protected-transport verification suite
├── tools/                   # Internal CI gates (mutants-gate, Nix reference audit)
├── architecture/            # Patstack multi-lane harness & AST design gates
└── docs/                    # User API guide, Driver law, ADRs, and architecture
```

## Five-Layer Dependency Pyramid

```mermaid
flowchart TD
    L4["Layer 4: bombay-rs Facade (src/application, src/testing/conformance, examples/*)"]
    L3R["Layer 3: Zenoh Adapter (src/remote, tests/layers/remote)"]
    L3H["Layer 3: Axum Adapter (src/http, tests/layers/axum)"]
    L2B["Layer 2b: Runtime Kernel, Entity Directory, Narrow Ports & SIM (tests/layers/runtime)"]
    L2A["Layer 2a: Pure sans-IO Domains (src/domain/{auth,wire,placement,durable})"]
    L1["Layer 1: Primitives (behavior-actors, bombay-engine, address, communication, timers, src/observe)"]
    L0["Layer 0: bombay-behavior (Pure Behavior -> Actions Algebra)"]

    L4 --> L3R
    L4 --> L3H
    L4 --> L2B
    L3R --> L2B
    L3R --> L2A
    L3H --> L2B
    L2B --> L2A
    L2B --> L1
    L2A --> L1
    L1 --> L0
```

## Non-Negotiable Architectural Invariants

1. **Pure Fold & `sans-IO` Domains (`src/domain/*`):** `Behavior` transitions and Layer 2a state machines take immutable/owned domain values and return `#[must_use]` typed decisions or `Actions`. They never touch `tokio`, `zenoh`, `axum`, `std::time::Instant`, `SystemTime::now`, sockets, filesystems, or locks (`architecture/rules/domain-is-pure.yml` + `tests/layers/domain-*/clippy.toml`).
2. **Authoritative-Fact Conservation:** Typed outcomes from `Driver`, `Address`, `Communication`, `Observe`, `Timers`, and narrow `ports::*` traits are never erased (`keep-error-sources.yml`). Disconnect or timeout uncertainty is never reported as proven non-execution.
3. **Single-Technology Adapter Containment:** `bombay-zenoh*` is confined to `src/remote/` and `axum*` is confined to `src/http/`, enforced mechanically by `deny.toml`, `ast-grep`, and `tests/layers/*`.
4. **Upstream Standalone Completion:** Bombay defines canonical ports (`IdentityPort`, `DurablePort`, `OutboxPort`, `ReminderPort`, `PlacementPort`, `TransportPort`), deterministic `ClusterSimulator` + reference backends, and `bombay::testing::conformance::{identity,durable,placement}` before downstream `mnesis-bombay` and `selo` integrate against them.
