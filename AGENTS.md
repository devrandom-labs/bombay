# Working on Bombay

This file holds every standing rule of this repository. [Patstack](.agents/skills/patstack/SKILL.md) owns the step procedure, and the [project bindings](.agents/project.md) bind its tools, lanes, models, and gates here. [Bombay code rules](.agents/skills/rust-best-practices/references/bombay.md) and the resolved `bombay-behavior` `AGENTS.md` own Rust interface and concurrency discipline.

## Workflow

Read Patstack and `.agents/project.md` before editing or reviewing. Load specialist skills only when `.agents/project.md` routes your changed paths to them.

### Roles

- Joel decides product, scope, stack, authority, and any change to an existing test oracle (`needs-joel`). Decide engineering mechanisms inside the accepted stack and [ADR 0001](docs/adr/0001-layer-bombay-crates.md) yourself and record the reason in the PR.
- Three model families power all work across Bombay (`.agents/project.md#models`): Anthropic Claude Code (`claude`), OpenAI Codex (`codex exec`), and Google Antigravity Gemini (`agy`). Codex leads bounded lane steps (`STEP_LEAD`: `gpt-6.2-sol`, `gpt-6-luna` for `mechanical`). Until 2026-12-05, fresh read-only R2 review of a `logic` step crosses families: read-only Claude Opus reviews Codex-authored steps; read-only Codex `gpt-6.2-astra` reviews Claude- or Gemini-authored steps. R3 Councils pair read-only Claude Opus with read-only Codex `gpt-6.2-sol`, with Gemini `gemini-4-neon-high` as third-family judge or fallback. `## Design`, crate, and layer-map reviews pair read-only Codex `gpt-6.2-astra` with read-only Claude Opus. Post-2026-12-05, read-only Claude Opus reviews `agy`-authored `logic` steps and Gemini `gemini-4-neon-xhigh` reviews Claude-authored ones, R3 Councils pair Claude Opus with Gemini `gemini-4-neon-xhigh` (or `gemini-4-carbon-high`), and `## Design`, crate, and layer-map reviews pair Claude Opus with Gemini Carbon (`gemini-4-carbon-high`). Direct holistic owner-clone execution uses Claude Opus, Gemini Neon (`gemini-4-neon-xhigh`), or Codex `gpt-6.2-sol`. Weekly layer reviews use Claude Opus plus Gemini Carbon (`gemini-4-carbon-high`), and fast signal/reuse lookups use Gemini Hydrogen (`gemini-4-hydrogen-low`) or Claude Haiku. The `harness-owner` daemon (`architecture/owner/session.sh`) runs under `agy` with `gemini-4-carbon-high` by default (`HARNESS_OWNER_CLI=agy`), and under Claude Opus with `HARNESS_OWNER_CLI=claude`.
- **Execution-Mode Selection & Quality Circuit-Breaker (`harness-owner`):** For each card or repair, the harness owner selects either the **lane conveyor (`architecture/run.sh`)** for bounded single-lane steps, or **direct one-off holistic execution in an owner clone (`$harness_state/work/<card>`)** with Claude Opus in `claude`, `gemini-4-neon-xhigh` / `gemini-4-neon-high` in `agy`, or `gpt-6.2-sol` in `codex exec` whenever a change spans crates, restructures a module/layer, updates shared contracts or compiler/gate rules, risks micro-slice drift, or encounters a model-provider refusal (`cyber_policy`). When merged steps show systemic design drift, the owner stops affected lanes, lands the holistic repair and compiler/gate rules onto `main`, and restarts lanes with `lane.sh start <lane> --require-ancestor <commit>`.
- The author of a change never reviews it. Every card is assigned to `joeldsouzax`.

### Repository Segregation & Lanes

`crates/` holds **only** publishable production crates (`bombay`, `bombay-engine`, `bombay-macros`). All `publish = false` verification suites, fuzz harnesses, benchmarks, and architectural layer-isolation manifests live under `tests/` (`tests/layers/*`, `tests/observe-*`, `tests/engine-fuzz`, `tests/renamed-downstream`, `tests/transport-custody`), and internal CI tools live under `tools/`. Each lane owns disjoint paths in its own worktree (`bombay-worktrees/<lane>`):

| Lane | Board Workstreams | Owns |
| --- | --- | --- |
| `runtime` | `Runtime`, `Shared` | `crates/bombay/src/{actors,actor_execution,actor_outcome,address,application,capabilities,entity,interface,launch,local,ports,prelude,retirement,sim,terminal,termination,testing,topology,worker_preparation}*` (excluding `application/{node,http}*`), `crates/bombay/{tests,benches}/` (excluding `remote*`/`node*`/`axum*`), `crates/{bombay-engine,bombay-macros}/`, `tests/{layers/runtime,engine-fuzz,observe-perf,renamed-downstream}/`, local `examples/*` |
| `domain` | `Domain` | `crates/bombay/src/{observe,domain}/`, `tests/observe-{tests,fuzz}/`, `tests/layers/domain-*/` |
| `adapters` | `Adapters` | `crates/bombay/src/{remote,http}/`, `crates/bombay/src/application/{node,http}*`, `crates/bombay/tests/{remote*,node*,axum*,network*,protected_counter*,application_clients*}`, `tests/layers/{remote,axum}/`, `tests/transport-custody/`, `examples/{remote-counter,axum}/` |
| `nix` | `DevOps` | `flake.nix`, `flake.lock`, `nix/`, `tools/`, `justfile`, `.githooks/`, `.github/`, `.cargo/`, `.config/`, `ops/` |

- Edit only your lane's files. Cross-lane findings become cards for the owning lane.
- Shared files (`Cargo.toml`, `Cargo.lock`, `deny.toml`, `crates/bombay/Cargo.toml`, `crates/bombay/src/lib.rs`, `AGENTS.md`, `README.md`, `docs/`, `architecture/`, `.agents/`) change in dedicated single-PR steps that merge before dependent lane work.

### Steps, Reviews & Merge

- [Bombay Project #6](https://github.com/orgs/devrandom-labs/projects/6) is the execution backlog. `bombay` finishes 100% standalone as the upstream first-principles authority; downstream `mnesis-bombay` (Project #10) and `selo` (Project #7) have not started yet and will modernize against Bombay 1.0's finished ports and conformance suites.
- **One step is one PR and one fresh session (<200,000 context tokens).** The GitHub card body, PR body, and code hold all state. Never commit chronological session logs, compiler diaries, or scratchpads into `docs/`.
- Reuse before code: any new module or `> 150` added `src` lines requires `Reuse: <crate/primitive used, or concrete gap>`.
- `architecture/step.sh` requires a commit trailer `Skills: <paths>` naming every matched boundary skill/owner doc (`error[skills-routed]`) whenever Rust files change; rejects touched production items that pack tuple parameters (`tuple-parameter-packing`), take 3+ closure parameters (`callback-soup`), declare 3+ single-letter type parameters (`single-letter-generics`), or return unnamed `Result` tuples from `pub fn` (`pub-result-tuple`); rejects rising `unreachable!()` counts in changed test files (`test-unreachable`); and blocks multi-lane diffs without `Lanes:`, rule+code diffs without `Rules:`, assertion removals/edits without `Oracle:`, and increases in book-grounded AST fitness counters (`architecture/design/fitness.sh`) without `Design:`.
- Any card introducing a domain concept, restructuring a module/layer, or containing more than one `logic` step requires one holistic upfront `## Design` section (complete Rust struct/enum/Port signatures and `Cargo.toml` dependencies — never interim callback-soup or generic-erasure wrappers) reviewed by two read-only model families per `.agents/project.md#models` (Codex `gpt-6.2-astra` + Claude Opus until 2026-12-05; Claude Opus + Gemini `gemini-4-carbon-high` post-2026-12-05) before code begins.
- Every step receives an independent fresh-session R2 review; auth, wire, placement fencing, durability, or public API changes receive a cross-family R3 Council per `.agents/project.md#models` (Claude Opus + `gpt-6.2-sol`, with `gemini-4-neon-high` as third-family judge or fallback, until 2026-12-05; Claude Opus + `gemini-4-neon-xhigh` or `gemini-4-carbon-high` post-2026-12-05).
- **Public Cloud-Runner PR Gate (No Local Merge Queue):** Run fast local verification (`just local-gate` + targeted crate `cargo clippy` / `cargo test`), obtain independent fresh-session R2/R3 review on `<head>`, push the branch, file/update the PR (`file-pr`), enable `gh pr merge <pr> --squash --auto --match-head-commit <head>`, watch required GitHub checks (`Nix Flake Check`), repair any Linux CI failure in place if needed, and end with `STEP merged #<pr>` once merged onto `main`. Never bypass rules, force-push `main`, or weaken an oracle.

## Architecture & Behavior Laws (Non-Negotiable)

Follow the 5-layer pyramid in [ADR 0001](docs/adr/0001-layer-bombay-crates.md) and [architecture.md](docs/arch/architecture.md) (publishable crates in `crates/`, internal layers enforced via `publish = false` manifests under `tests/layers/`):

```text
Layer 0: bombay-behavior (pure Behavior -> Actions algebra, published)
Layer 1: bombay-behavior-actors | bombay-engine | bombay-address | bombay-communication | bombay-timers + src/observe (tests/observe-tests)
Layer 2a: src/domain/{auth,wire,placement,durable} (tests/layers/domain-*, sans-IO: Cargo manifests + clippy.toml)
Layer 2b: src/{local,entity,interface,ports,sim} (tests/layers/runtime: Local Env, Entity Dir, Narrow Ports, SIM Host)
Layer 3: src/remote (tests/layers/remote) | src/http (tests/layers/axum)
Layer 4: bombay-rs (published: src/application + src/testing/conformance) | examples/* | ops/k8s
```

1. **Pure Fold & `sans-IO` Boundary:** Inside a `Behavior` transition or `src/domain/*`, compute state/values and return typed `Actions` or `#[must_use]` decisions; never perform I/O, touch clocks/channels/locks, or spawn tasks.
2. **Authoritative-Fact Conservation:** Once Bombay obtains an authoritative typed outcome from Address, Communication, Observe, Timers, Driver, or a Port, no layer may erase or misclassify it (workspace `clippy::map_err_ignore` rejects wildcard `Result::map_err` conversions). Independent observers coexist; disconnect/timeout uncertainty is never reported as proven non-execution.
3. **Macros Last:** Only the distilled `#[bombay::actor]` and `topology!` projections exist. Prototype plain functions, traits, and types first.
4. **Strict Naming & Module-Scope Imports:** Keep all `use` statements at module scope (`no-inline-use.yml`). Never encode semantic state, policy, or authority in a `bool`. Vague/mechanic names (`Manager`, `Handler`, `Helper`, `Utils`, `Thing`, `Data`, `Process`, `Fold`, `Fact`, `Boundary`, `Installation`, `Incarnation`) are forbidden everywhere, including private and test code (`bombay-banned-names.yml`).
5. **Pinned Nix Tooling & Defect Inversions:** Run every Cargo, Rust, format, Clippy, and gate command inside `nix develop` (`just local-gate`, `just gate`, `just architecture`). Never place mutations inside `assert!` / `debug_assert!`. Every new guard or regression test must fail when the guarded defect is simulated.
