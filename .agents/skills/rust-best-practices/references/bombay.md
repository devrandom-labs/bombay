# Bombay Rust & Distributed Systems Code Rules

Root [AGENTS.md](../../../../AGENTS.md) owns workflow, lanes, review tiers, and merge rules. This document owns how Rust and distributed actor code are designed and written in `bombay`, grounded directly in Joel's verified engineering book library.

## Reuse and dependencies

- **Zero Hand-Rolling ([ponytail](../../ponytail/SKILL.md) & [AGENTS.md](../../../../AGENTS.md#steps-reviews--merge)):** Before writing new machinery, check and reuse the published `devrandom-labs` crates (at the minimum versions specified in [AGENTS.md](../../../../AGENTS.md#steps-reviews--merge)) and maintained permissively-licensed `crates.io` crates:
  - **CESR & KERI primitives (`devrandom-labs/cesr`, `#![no_std]`, `sans-IO`):** `cesr-rs` (`cesr`), `keri-events` (`Identifier`, `Said`), `keri-codec`, `cesr-stream`, and `keri-rs` (`keri` — `KeyState`, `delegation`, `discovery`, `credential`). Never hand-roll string AID/SAID wrappers, base64url codecs, digests, sequence/nonce primitives, or KERI verification.
  - **Event-sourced aggregates & store traits (`devrandom-labs/mnesis`):** `mnesis` and `mnesis-store` (driver-free behind `bombay-rs` `feature = "durable"`, keeping physical database drivers outside `bombay-rs` while tests and examples use `mnesis-inmemory` / `mnesis-fjall`). Never hand-roll binary disk journals, WAL framing, CRC32 segment scanners, or duplicate `mnesis` command/upcaster engines.
  - **Actor algebra, templates & runtime primitives:** `bombay-behavior`, `bombay-behavior-actors`, `bombay-engine`, `bombay-address`, `bombay-communication`, `bombay-timers`, `src/observe`, plus `serde` / `serde_json`, `bytes`, `thiserror`, `parking_lot`, `triomphe`, `axum` / `tower`, and `bombay-zenoh`.
- **Zero-Ceremony Trait + Mode-Enum DX (`mnesis` pattern):** Expose both a narrow static Port/Backend trait and a 1-enum runtime mode config (`DeploymentMode`, `DurabilityMode`, `AuthMode`) plus validated `Default` / `::standard()` presets on bounded config/limit structs so single-node, SIM, and cluster code share identical ~50-line ceremony (`architecture/dx-audit.sh`).
- Any step adding a new production `.rs` module or `> 80` `src` lines requires a concrete `Reuse: <crate/item used, or checked crates for any gap>` Git trailer (`step.sh` `error[reuse-note]` / `error[weak-reuse-note]`).
- **Replace, Never Wrap — Update Upstream Crates Instead ([AGENTS.md](../../../../AGENTS.md#steps-reviews--merge)):** Always replace in place and delete superseded types directly; never wrap internal types or upstream crates (including all first-party `bombay-*`, `mnesis*`, `cesr-*`, and `keri-*` crates) in pass-through delegating structs, adapter shims, or compatibility layers (invariant-enforcing parsed value types, `ActorExt` policy combinators, and [ADR 0001](../../../../docs/adr/0001-layer-bombay-crates.md) Layer 4 `App` composition are not pass-through wrappers). If an upstream crate lacks a required trait, typestate, visibility, or invariant, inspect and update the upstream crate (filing a local `Shared` blocker card if cross-repo release/authority is needed) rather than writing a local wrapper around it. Thin newtypes or narrow Port boundaries are permitted **only** on the extremely rare occasion where genuine **domain isolation or segregation of responsibilities** requires them (preventing foreign SDK leakage across Layer 2a/2b boundaries, or branding distinct domain roles whose raw bytes carry distinct authority).
- Add dependencies only via `nix develop -c cargo add` in a dedicated `Shared` step after checking locked-version docs, `deny.toml` license/advisory gates, and layer boundary rules ([ADR 0001](../../../../docs/adr/0001-layer-bombay-crates.md)). Never work around a missing workspace crate dependency by hand-rolling a substitute, erasing types into generics, or passing closure callbacks across functions.

## Signature & Module Integrity

- Cargo enforces the Rust and Clippy rules in `[workspace.lints]`. The root
  `clippy.toml` and the standalone domain configurations set the complexity
  ceiling. The architecture scan checks vocabulary and imports across the
  production source tree.
- **Holistic Cohesive Types Over Combinator Soup (`architecture/step.sh` `signature-design` — mandatory, zero escape hatch)**:
  - **No tuple-packed parameters (`tuple-parameter-packing`)**: Never destructure tuple parameters `(a, b): (T1, T2)` in function or trait signatures (outside single-argument `From`/`TryFrom` conversions) to evade `clippy.toml` (`too-many-arguments-threshold = 5`). Group cohesive inputs into a named domain struct or move the method onto its owning receiver.
  - **No callback soup (`callback-soup`)**: Never pass 3 or more `FnOnce`/`FnMut`/`Fn`/`AsyncFn*` parameters into a function or trait method. Multi-closure sequencing combinators invert module boundaries and destroy readability; pass concrete domain values, methods on cohesive structs, or narrow ADR 0001 Port traits instead.
  - **No single-letter generic soup (`single-letter-generics`)**: Never declare 3 or more single-letter type parameters (`<H, T, S, R, E>`) on a function, struct, enum, or trait. Use concrete Layer 0/1/2a domain types or full role-revealing type parameter names (`<Protocol, TransportError>`).
  - **No unnamed public `Result` tuples (`pub-result-tuple`)**: Never return `Result<(A, B), E>` from a `pub fn`; return a named struct with intention-revealing fields.
- **Module-Scope Imports Only (`AGENTS.md`)**: Keep every `use` declaration at module scope. Never write an inline `use` inside a function, method, block, closure, macro arm, or test body (`architecture/rules/no-inline-use.yml`).
- **Ubiquitous Domain Vocabulary (Evans, *Domain-Driven Design* (2003), ch. 10, pp. 243–266; `bombay-behavior` `AGENTS.md`)**: Never use `Manager`, `Handler`, `Helper`, `Utils`, `Thing`, `Data`, `Process`, `Fold`, `Fact`, `Boundary`, `Installation`, or `Incarnation` in module, type, trait, or variable names (`architecture/rules/bombay-banned-names.yml`).
- **Standard Traits, Slices & Cost Contracts (Matthews, *Idiomatic Rust* (2024), ch. 2 pp. 19, 27; ch. 4.4 pp. 80–81; ch. 5.7 pp. 124–127; ch. 7.6–7.7 pp. 161–173; ch. 10 pp. 205–224)**:
  - Reuse `From`, `TryFrom`, `AsRef`, `Borrow`, and `IntoIterator` before inventing local traits.
  - Accept `&[T]` and `&str` over `&Vec<T>`, `&String`, or `&Box<T>` (`clippy::ptr_arg`), and expose borrowed view structs (`FooRef<'a>`) rather than cloning or opening invariant-bearing `pub` fields (`pub-field-domain`).
  - Follow `as_` (free borrow), `to_` (allocates/copies), and `into_` (consumes `self`) naming strictly.
  - Use value-consuming typestates (`fn next(self) -> Result<Next, (Self, Error)>`) so rejected transitions return affine inputs intact.
  - Ban `Deref` struct inheritance (`deref-polymorphism`), redundant `Vec<Box<T>>` / unshared `Arc<T>`, borrow-appeasing `.clone()`, and production `.unwrap()`.
- **Constrained Public Interfaces & Async Footprints (Gjengset, *Rust for Rustaceans* (2021), ch. 3 pp. 37–56; ch. 8 pp. 117–129)**:
  - Never encode semantic state, policy, authority, or provenance in a `bool`; use closed domain enums (pp. 48–49).
  - Mark pure decision, action, and transition return types `#[must_use]` (p. 50) and check `Send + Sync + Unpin` on public boundary types (p. 55).
  - Expose explicit consuming `async fn close(self) -> Result<...>` teardown on live `Node`, session, and listener handles alongside best-effort `Drop` (pp. 46–47).
  - Seal internal extension traits and never leak foreign SDK types (`zenoh*`, `axum`, `mnesis*`) across Layer 2 signatures (pp. 52–54).
  - Keep large buffers out of `.await` scopes so generated `Future` state machines remain compact, and never poll unfused futures after `Poll::Ready` (pp. 121–126).

## Runtime and SDKs

- **Pure `Behavior` Fold & `sans-IO` Domain Crates (Evans ch. 10; Sharvit, *Data-Oriented Programming* (2022), ch. 4 p. 72, ch. 6 pp. 111–120)**:
  - `Behavior` methods (`init`, `receive`, `transition`) and all `bombay-domain-*` crates compute pure values and return typed `Actions` or decisions. Keep I/O, clock reads, spawned tasks, channels, and locks outside this code. Run the standalone Cargo and Clippy checks under `tests/layers/domain-*/`.
- **Atomics & Lock Lifetime Hygiene (Bos, *Rust Atomics and Locks* (2023), ch. 1 pp. 20–22; ch. 2–3 pp. 37, 72–73; ch. 5 pp. 94–100)**:
  - Bind `.lock()` extractions in a standalone `let` statement before `if let`, `match`, or `while let` so temporary `MutexGuard` lifetimes never extend across the block (`clippy::significant_drop_in_scrutinee` and `tail_expr_drop_order`).
  - Treat `Ordering::SeqCst` (`seqcst-ordering`) as requiring an explicit happens-before proof; prefer `Mutex`/`OnceLock`, `Relaxed` counters, or paired `Release`/`Acquire`, and guard `fetch_add`/`fetch_sub` wraparound.
  - Prefer move-once `!Copy` capability handles over runtime `AtomicBool` `in_use` flags.
- **Executor vs. Reactor Discipline (Samson, *Asynchronous Programming in Rust* (2024), ch. 8)**:
  - Never block Tokio worker threads with synchronous I/O, `thread::sleep`, or `std::sync::Mutex` held across `.await` (`clippy::await_holding_lock`). Bound every queue and ingress channel explicitly (`clippy::disallowed_methods` and `clippy.toml`).
- **Parse, Don't Validate, Security & Epoch Fencing (Palmieri, *Zero To Production In Rust* (2022), ch. 4 §4.5.13, ch. 6 §§6.1–6.4, ch. 8 §§8.1–8.4; Madden, *API Security in Action* (2020), ch. 2, 6, 8; Kleppmann, *Designing Data-Intensive Applications* (2017), ch. 7–8)**:
  - Parse untrusted wire metadata, AIDs, key expressions, and limits once at the boundary into validated private-field types before allocation (`WIRE-08`).
  - Preserve error causes in conversions (`clippy::map_err_ignore`), and avoid "Ball of Mud" `thiserror` enums (`>= 6 #[from]` variants, `ball-of-mud-error`) when callers only branch on semantic failure classes.
  - Keep auth denials free of key/decryption oracle details (`AUTH-07`), redact credentials in `Debug` / diagnostics (`OBS-05`), preserve disconnect/timeout uncertainty explicitly (`NET-05`, `DUR-07`), and enforce monotonic hosting-epoch fencing tokens at admission (`PLACE-06`) and durable commits (`DUR-13`, `PLACE-07`).

## Tests

- **Stateful Port Fakes Over `unreachable!()` Callback Mocks (`architecture/step.sh` `test-unreachable` — zero rise allowed)**:
  - `architecture/step.sh` rejects any increase in `unreachable!()` macro calls across changed test files (`crates/**/tests/**/*.rs`, `apps/**/tests/**/*.rs`).
  - Never test production logic by passing dummy `|_| unreachable!("not called")` interaction closures; drive pure state machines directly with domain values or deterministic stateful Port fakes (`SimTransport`, `SimDurableStore`, `SimPlacementDirectory`), and assert expected enum variants directly (`assert_eq!`, `assert!(matches!(...))`, or `let Variant::Expected(v) = actual else { panic!(...) }`).
- **Observable Oracles, Defect Inversions & FSM Properties (Hebert, *Property-Based Testing* (2019), ch. 11)**:
  - Never place mutations, ownership transfers, or required calls inside `assert!` / `debug_assert!`.
  - Prove every new guard or regression test fails when the guarded defect is simulated, and test stateful protocols with state-conditioned FSM `proptest` suites and `cargo mutants`.
