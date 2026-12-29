# Bombay

**A statically typed, local-first-to-cloud actor and event-sourced entity
runtime for Rust.**

Bombay (crate `bombay-rs`, library `bombay`) runs actors whose every
transition is a pure, synchronous value step from the
[`bombay-behavior`](https://crates.io/crates/bombay-behavior) algebra
(`State × Message → State × Actions`). One builder, `bombay::App`, registers
plain Rust types as actors and OTP supervision trees, hosts
[`mnesis`](https://crates.io/crates/mnesis) event-sourced aggregates,
projections, sagas and operational state tables, joins a mutual-TLS
[Zenoh](https://zenoh.io) mesh addressed by cryptographic identity, and serves
HTTP through `axum` — with zero direct `tokio` or database-driver boilerplate
in application crates.

## Why Bombay exists

Many actor runtimes were shaped around one kind of deployment: a homogeneous
cluster in a data center, where nodes share a trusted network, actors are
found by host/port or string paths, and messages are checked at run time.

Bombay is built for software services and autonomous agents that run
everywhere at once (local processes, desktop apps, phones, edge and robot
nodes, cloud clusters) and must still talk to each other quickly, with static
types, and without trusting the network in between:

- **Identity is cryptographic.** A node is addressed by its KERI
  [autonomic identifier](https://trustoverip.github.io/kswg-keri-specification/)
  (`NodeAid`), principals by `PrincipalAid`, and the identity provider
  (`MeshIdentity`, built on the `IdentityPort` contract) owns keys and proofs.
  A remote actor is addressed by its node's AID, not by host and port.
- **Transport is mutual TLS 1.3 without a certificate authority.** Each node
  makes its TLS key in memory and signs it with its AID. Peers verify that
  signature during the handshake, and every request and reply carries a proof
  the other side verifies.
- **Types are static end to end.** Starting an actor returns its typed
  reference, so there is no reference to an actor that never started and no
  lookup by name.
- **Uncertainty is never hidden.** A call whose outcome is unknown says so
  (`Uncertain`); it is never reported as "did not run".

## Quickstart

```rust
use bombay::prelude::*;

#[derive(Default)]
struct Counter {
    value: u64,
}

#[bombay::actor]
impl Counter {
    fn increment(&mut self, by: u64) -> u64 {
        self.value += by;
        self.value
    }
}

#[bombay::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut app = App::begin().open().await?;
    let counter = app.actor(Counter::default()).await?;
    let app = app.ready().await?;
    assert_eq!(counter.increment(1).await?, 1);
    app.shutdown().await?;
    Ok(())
}
```

`#[bombay::actor]` leaves `impl Counter` as written and generates a typed
client with one `async` method per actor method. The method itself is still an
ordinary synchronous `&mut self` function, so a unit test needs no runtime:

```rust,ignore
#[test]
fn increments() {
    assert_eq!(Counter::default().increment(1), 1);
}
```

## One builder, two concepts, progressive scaling

An application starts in three steps:

1. `App::begin()` takes the store and the identity, if there are any.
2. `.open().await?` opens them and returns an `OpenApp`. Each registration on it
   starts at once and returns a typed handle, which a later registration can hold.
3. `app.ready().await?` lets peers call the exposed actors and returns the
   `RunningApp`, a plain type without parameters.

Whatever fails before `ready` retires everything that had started, newest first.
Dropping the `OpenApp` does the same. A missing `.store(..)` or `.identity(..)`
is a `cargo check` error, not a runtime failure.

### 1. Pools, supervision and behavior templates

```rust,ignore
let mut app = App::begin().open().await?;
let hasher = app.actor(Hasher.workers(4)).await?;
let worker = app.actor(Worker::default().supervise()).await?;
let app = app.ready().await?;
```

`.workers(n)` builds on the `FifoPool` template, `.supervise()` on
`FixedSupervisor` with a `StableProxy` (so the same `ActorRef` reaches each
replacement), and `OpenApp::supervisor(SupervisorGroup::rest_for_one()..)` groups
heterogeneous actors under one correlated OTP restart policy.
`OpenApp::actor_cyclic(..)` starts two actors that hold each other's reference.
`app.supervision_tree()` snapshots mailbox occupancy, restart counters and entity
residency without locking or messaging any actor. Async work off-turn uses
`Answer::then(future, on_ready)` for non-reentrant turn continuations (holding
the mailbox until the future settles) or
`Answer::pipe(limit, future, on_outcome)` for bounded, cooperatively cancelled
non-blocking background continuations. `#[bombay(priority = "high")]` lets a
method's calls overtake normal ones, and `#[bombay(stash_unless = ..)]` with
`#[bombay(unstash_all)]` holds calls until the actor is ready, except those
marked `#[bombay(bypass_stash)]`. Under load,
`.max_queue_dwell(..)`, `.fair()`, `.batch_workers(..)` and
`.rate_limited(..)` bound how long calls wait, whose turn it is, how many
calls one turn serves and how often one flow may call; `#[bombay(flow_key)]`
marks the argument that names the flow. `OpenApp::pubsub` hosts a
bounded in-process hub whose publishers never wait for a subscriber. Every template of
[`bombay-behavior-actors`](https://crates.io/crates/bombay-behavior-actors)
(`Machine`, `Stash`, `KeyedPool`, `DynamicSupervisor`, timers, workflows, ...)
and any `#[bombay::actor]` with a raw `fn receive(&mut self, ..)` registers as
`behavior.stop_on_shutdown()` or starts later with `app.launch(behavior)`.

### 2. Durable entities, jobs, projections, sagas and state (`feature = "durable"`)

```rust,ignore
#[mnesis::aggregate(state = Balance, error = Infallible, id = String)]
struct Account;

impl Handle<Deposit> for Account {
    fn handle(_: &Balance, Deposit(amount): Deposit) -> Result<Option<Events<Movement>>, Infallible> {
        Ok(Some(Events::new(Movement::Deposited(amount))))
    }
}

struct Nonces;
impl StateTableSchema for Nonces {
    const NAME: &'static str = "nonces";
}

let mut app = App::begin().store(store).open().await?;
let accounts = app.entity(Account).await?;
let nonces = app.state_table(StateTableHosting::<Nonces>::new()).await?;
let app = app.ready().await?;
let decision = accounts.get("alice").handle(Deposit(5)).await?;
```

`.store(..)` takes any `mnesis-store` `PolicyInbox` backend, such as
`mnesis_inmemory::InMemoryStore`, `mnesis_fjall::FjallStore` or
`mnesis_postgres::PostgresStore`; physical database drivers stay outside
`bombay-rs`, and `Entities<A>`, `EntityRef<A>` and `StateTable<T>` erase the
store backend so domain crates stay completely driver-free:

- **Aggregates (`OpenApp::entity`):** Each entity ID is one actor,
  activated on its first command and rehydrated from its events (with optional
  `.snapshot_every(..)` and `.idle_passivate_after(..)`). Commands to one ID
  run in arrival order through an epoch-fenced guarded commit. A write whose
  outcome is unknown returns `EntityError::Uncertain { command, cause }`, and
  `recover(command, &[])` reads back what was recorded. `Account.family(name)`
  (from `Hosted`) isolates one aggregate's streams on a shared store.
- **Read models (`OpenApp::projection`, `OpenApp::table_projection`, `OpenApp::projection_sink`):**
  `OpenApp::projection` folds `$all` into a checkpointed in-memory `ProjectionRef<P>`
  snapshot (bounded by optional `.max_state_bytes(..)`); `OpenApp::table_projection`
  commits `$all` checkpoints and multi-table `StateTable` mutations atomically in
  one ACID transaction with `O(1)` RAM footprint; and `OpenApp::projection_sink`
  drives idempotent external indexes with `SinkRef<S>::catch_up(timeout)`
  read-your-own-writes barriers.
- **Sagas (`OpenApp::saga`):** Event-sourced process managers react at most once per
  upstream event through `0x05`-tagged receipts, run their commands as jobs of
  the queue given to `SagaHosting::on_queue`, and fence cursor ownership across
  takeovers.
- **Job queues (`OpenApp::job_queue`):** Work that must survive a restart, including
  timers and repeating jobs. A `JobSource` derives jobs from committed events, a
  `JobWorker` runs each at least once, and `EntityRef::handle_job` applies one to
  an aggregate at most once. Several processes may host one queue.
- **Durable state (`OpenApp::durable_state`):** Entities stored whole, one row per ID,
  with no event history. A pure `StateCommand` decides a `StateEffect`, which can
  enqueue a job in the same atomic write (`StateEffect::with_job`).
- **Operational state tables (`OpenApp::state_table`):** Mutable, ephemeral,
  range-indexed or TTL-expiring records (`StateTable<T>` / `ReadOnlyStateTable<T>`)
  share the same store through optimistic compare-and-set (`TableBatchBuilder`)
  and `scan_expired` without append-only stream growth. `get_live` and
  `scan_live` leave out expired rows, and `app.table_transaction()` changes
  several tables and enqueues jobs in one atomic write.
- **Transactions (`app.transaction()`):** Read and write several durable states,
  and enqueue jobs, in one atomic write. The transaction holds each entity's turn
  while it runs, taken in one fixed order so that two transactions cannot
  deadlock. The states must share a shard, which `DurableState::shard_key` names.
- **Clusters (`.cluster_sharded(ShardLeaseConfig::standard())`):** The nodes of a
  deployment divide the entities of a family. A node serves an entity only while
  it holds the lease of the entity's shard, and the store refuses writes of an
  earlier holder. `read_linearizable` answers from memory under that lease.

`open()` records format `1` in the row `format` of the system table
`__bombay_store_format` of an empty store, and checks it on every later open.
A store that records another format, or that holds events and records none, is
refused with `StartupError::IncompatibleStoreFormat { found, expected }` before
anything starts. A store written by Bombay 0.27 records no format and nothing
converts one, so start 0.28 on a new store.

### 3. Cryptographic mesh (`feature = "remote"`)

```rust,ignore
#[bombay::actor(remote)]
impl Counter {
    fn increment(&mut self, by: u64) -> u64 { self.value += by; self.value }
}

let mut app = App::begin().identity(identity).open().await?;
let _counter = app.actor(Counter::default().expose()).await?;
let app = app.ready().await?;
match app.remote::<Counter>(peer_aid).increment(1).await {
    Ok(value) => println!("the peer's counter is {value}"),
    Err(RemoteCallError::Uncertain(_)) => println!("the call may have run"),
    Err(_) => println!("the call did not run"),
}
```

`open` starts the Zenoh session over TLS 1.3 with a post-quantum hybrid key
exchange; peers address exposed actors by their `NodeAid`. A deployment has no
certificate authority and no certificate files. `running.rotate_tls_carrier()`
replaces the in-memory TLS key without dropping links. `MeshAdmission` decides who
may join: any node of the deployment, or only nodes holding a grant that a named
issuer signed.

`.expose()` lets nodes of the same mesh call an actor. `.expose_federated()` also
lets a node of another domain call it, through
`running.dial::<Counter>(locator, expected_aid).await?`. The handshake fails
unless the node at `locator` proves `expected_aid`.

`Network` supports all three first-class Zenoh roles:

- `Network::client(connect)` (`NetworkLayout::Client`) — outbound-only
  clients (phones, laptops, NAT'd edge nodes) that dial routers or peers over
  mTLS (`ConnectStrategy::All`, `LinkKeepAlive::standard()`) and remain
  addressable inbound by `NodeAid` without opening a listening port.
- `Network::client_with_strategy(connect, strategy)`
  (`NetworkLayout::Client`) — outbound-only clients selecting
  `ConnectStrategy::PriorityFailover` to dial listed addresses in priority order
  (stopping at the first connection; call
  `app.mesh_control().reprobe_preferred_endpoints()` to fail back when a
  preferred endpoint returns) with `LinkKeepAlive::standard()`.
- `Network::mobile_client(connect)` (`NetworkLayout::Client`) — roaming
  clients pairing `ConnectStrategy::PriorityFailover` with
  `LinkKeepAlive::cellular()` (60 s lease, 15 s outbound keep-alive interval;
  custom values validate through `LinkKeepAlive::new`). Because Zenoh link
  leases are unidirectional, configure
  `link_keep_alive: LinkKeepAlive::cellular()` on **both** the mobile client and
  the serving router for bidirectional 60 s radio-handoff tolerance.
- `Network::peer(listen, connect)` (`NetworkLayout::Peer`) —
  peer-to-peer mesh nodes listening, connecting, or both.
- `Network::router(listen)` (`NetworkLayout::Router`) — embedded Zenoh routers
  that forward traffic between clients and peers (and with `.with_upstream(..)`
  connect to other routers) while also hosting their own `.expose()`d actors in
  the same `App`.

`.expose()` does not compile on an application without an identity, where
`app.try_remote` is refused with `RemoteRefusal::NoIdentity`. A call to an actor
this node exposes itself skips the network, but not the checks of revocation,
permission and `authorize_inbound`.
Every remote call ends in a value, a proof that the method did not run
(`Protection`, `Refused`, `Overloaded`, or the host's authenticated `Denied`),
or explicit `Uncertain`. Tests opt in to simulated proofs with
`.test_identity(..)`.

### 4. Local single-node HTTP (`feature = "axum"`)

```rust,ignore
let mut app = App::begin().open().await?;
let counter = app.actor(Counter::default()).await?;
let router = Router::new().route("/increment", post(increment)).with_state(counter);
app.ready().await?.serve(address, router).await?;
```

`RunningApp::serve` is strictly for single-node local HTTP applications (where
Kubernetes or an external load balancer owns HTTP routing across instances);
mesh nodes interact natively through Zenoh actor messages instead, so `serve`
refuses an application with an identity and shuts it down. Otherwise it binds,
serves until the application is asked to stop or an actor terminates, then shuts
every actor down and reports both results.

## Outcomes stay explicit

| Boundary | "Did not commit / run" is proven by | "May have run" is reported as |
| --- | --- | --- |
| Local call | `Allocation`, `Closed`, `Full`, `Refused`, `Returned`, `KeyedRefused`, `KeyedReturned`, `BatchRefused`, `Throttled`, `RatePartitionsExhausted`, `StashFull`, `Unread` | `LocalCallError::Unanswered` |
| Entity command | Pre-commit `EntityError` variants (`Allocation`, `Refused`, `Declined`, `Busy`, `Interrupted`, `NotApplied`, ...) and domain `Decision::Rejected` (commits nothing) | `EntityError::Uncertain { command, cause }`; for a job, `EntityError::UncertainJob` |
| State table batch | `StateTableError::Rejected(TableRejection)` (`Conflict`, `EntryTooLarge`, ...), `NotApplied` and `Stopped` | `StateTableError::Uncertain` |
| Transaction (`transaction`, `table_transaction`) | Every other `TransactionError` (`Rejected`, `CrossShardUnsupported`, `LeaseTimeout`, `Conflict`, `NotApplied`, ...) | `TransactionError::Uncertain` |
| Job queue call | `JobQueueError::{Encode, Rejected, Contended, NotApplied, Read, Stopped}` | `JobQueueError::Uncertain` |
| Durable state command | `DurableStateError::{Rejected, Superseded, NotApplied, NotRun, Stopped, ...}` | `DurableStateError::Uncertain` |
| Remote call | `Protection`, `Refused`, `Denied`, `Overloaded` | `RemoteCallError::Uncertain` |

A call has no deadline of its own; an expired `bombay::time::timeout` around
it proves nothing about execution. `RunningApp::shutdown` returns `Ok(())`
only when every actor's retirement is established and no failure was found;
`shutdown_with_report` returns the `ShutdownReport` for the caller to judge.
`ShutdownReport::standing()` sums it up as `ShutdownStanding::Clean`,
`RecoveredSupervisionFailuresOnly` (the only failures were contained by a
supervisor or pool that was still running, such as a restarted panic) or
`Unclean`. The entry points that wait for an operating system signal
(`run_until_shutdown_signal`, `run_until_signal`, `serve_until_shutdown_signal`,
...) return `Ok(ShutdownTrigger::Signal(_))` for the first two standings and an
error for `Unclean` or when the application stopped by itself uncleanly; their
`_with_report` variants return the report itself.

`RunningApp` has no type parameters, so `try_remote`, `dial` and
`serve_client_ingress` on an application without `.identity(..)` refuse at run
time (`RemoteRefusal::NoIdentity`, `DialError::NoIdentity`,
`ServeError::RequiresMeshIdentity`), and `serve` refuses one with an identity
(`ServeError::MeshIdentity`). `OpenApp::transactions()` and `OpenApp::dialer()`
exist only with a store or an identity, are `Clone`, and work before
`app.ready().await`; hand those to actors and routes.

## How Bombay compares

Bombay sits alongside Erlang/OTP, Akka/Pekko, Orleans and the Rust actor
crates (Actix, Kameo, Ractor). Its trade-offs are deliberate:

- **Pure `sans-IO` fold core.** Every actor transition is a synchronous value
  step returning typed `Actions`; I/O, clocks and spawning happen outside it.
  Transitions are testable deterministically with no async runtime, lock or
  timer.
- **Static wiring.** Messages travel as each actor's own typed protocol, and
  stores and identities are checked at compile time. Bombay does not
  dispatch messages through `Box<dyn Any>`; type erasure appears only where
  Rust hands over an erased value (caught panic payloads, unread-mailbox
  evidence in a shutdown report) and in one per-protocol namespace map keyed by
  `TypeId`.
- **Identity-addressed, mutually authenticated transport.** Peers are KERI
  AIDs over mTLS Zenoh, so heterogeneous local, mobile, edge and cloud nodes
  share one addressing model instead of a data-center membership ring.
- **Authoritative-fact conservation.** Disconnects, timeouts and unverified
  replies after transmission are never reclassified as "did not run".

What Bombay does not offer: it is pre-1.0 (`0.x`) and its public API still
changes; it has no hot code upgrade; `app.entity` reaches only the entities its
own node hosts, and remote calls reach exposed actors, not entities; its
ecosystem is Rust-only and far smaller than OTP's, Akka's or Orleans'.

## Architecture

Bombay is a five-layer pyramid ([ADR 0001](docs/adr/0001-layer-bombay-crates.md)),
each layer depending only on the layers below it:

| Layer | Contents |
| --- | --- |
| 0 | `bombay-behavior`: the pure `Behavior → Actions` algebra |
| 1 | `bombay-behavior-actors`, `bombay-engine` (the causal-turn `Driver`), address, communication, timers, observe |
| 2a | Pure `sans-IO` domains: auth, wire, placement, durable |
| 2b | Local runtime, entity directory, narrow ports (`IdentityPort`, `TransportPort`), deterministic cluster simulation |
| 3 | Adapters: Zenoh (`remote`) and Axum (`http`) |
| 4 | `bombay-rs`: `App`, `bombay::testing`, examples |

Layer boundaries are enforced by standalone manifests under `tests/layers/`.
The [architecture overview](docs/arch/architecture.md) describes the layers
and the repository layout. The crate requires `panic = "unwind"`.

## Examples

Each example is a separate program; [`examples/README.md`](examples/README.md)
describes them and how to run them.

| Example | Shows | Feature |
| --- | --- | --- |
| [`counter`](examples/counter/src/main.rs) | A method actor, tested without a runtime | none |
| [`worker-pool`](examples/worker-pool/src/main.rs) | `actor.workers(n).supervise()` and worker replacement | none |
| [`keyed-pool`](examples/keyed-pool/src/main.rs) | `actor.keyed_workers::<Key>(n).supervise()` with shard affinity and recovery | none |
| [`supervision`](examples/supervision/src/main.rs) | `actor.supervise()` and a restart | none |
| [`actor-templates`](examples/actor-templates/src/main.rs) | `app.launch` with `Machine` and `ActorExt` policies | none |
| [`axum`](examples/axum/src/main.rs) | `RunningApp::serve` | `axum` |
| [`durable-entity`](examples/durable-entity/src/main.rs) | An `mnesis` aggregate over embedded Fjall, surviving `SIGKILL` | `durable` |
| [`durable-jobs`](examples/durable-jobs/src/main.rs) | A job queue that credits an aggregate once, a whole-stored state and a live hub | `durable` |
| [`remote-counter`](examples/remote-counter/README.md) | Two processes over the mesh | `remote` |
| [`remote-topic`](examples/remote-topic/README.md) | Verified pub/sub readings between two processes | `remote` |

## Cargo features

| Feature | Adds |
| --- | --- |
| `durable` | `bombay::durable`: `App::store`, backend-erased `Entities<A>` / `EntityRef<A>`, `RunningApp::transaction`, `OpenApp::projection`, `OpenApp::table_projection`, `OpenApp::projection_sink`, `OpenApp::saga`, `OpenApp::job_queue`, `OpenApp::durable_state`, and `OpenApp::state_table` (`StateTable<T>`) |
| `remote` | `bombay::remote`: `App::identity`, `#[bombay::actor(remote)]`, `.expose()`, `app.remote`, `app.dial`; with `durable`, `TopicProducer` |
| `axum` | `bombay::http` and `RunningApp::serve` |

The default feature set is empty.

## Documentation

- [User-facing API guide](docs/user-facing-api.md), the crate's rustdoc front
  page; its code blocks run as doctests.
- [Documentation index](docs/README.md)
- [Architecture overview](docs/arch/architecture.md)
- [ADR 0001: layered crates and boundaries](docs/adr/0001-layer-bombay-crates.md)
- [Driver law](docs/driver-law.md)

Roadmap execution is tracked on
[Bombay Project #6](https://github.com/orgs/devrandom-labs/projects/6).

## Development

```console
nix develop -c cargo build --workspace
nix develop -c cargo test --workspace
nix develop -c cargo test --locked -p bombay-rs --all-features
nix develop -c cargo clippy --workspace --all-targets --all-features -- -D warnings
nix develop -c just local-gate
nix flake check
```

The toolchain is pinned in `rust-toolchain.toml`, and `nix develop` provides
every tool. `just local-gate` runs the architecture rules, the step checks,
`cargo deny` and the format check; `nix flake check` is the gate every pull
request must pass.

### Compile-fail snapshot feature sets

`trybuild` `.stderr` snapshots depend on the enabled feature set because
additional crates and feature-gated trait implementations change the paths and
impl lists `rustc` prints:

- **Workspace feature set (without `durable`):** authoritative for every
  non-durable compile-fail suite (`cargo test --workspace`, which unifies
  `remote` and `axum`, as well as default features and the Rust 1.99 MSRV
  checks in `flake.nix`). `examples/durable-jobs` enables `durable`, so run this
  set with `--exclude bombay-example-durable-jobs`; `examples/durable-entity`
  stays in its own workspace. Five targets
  (`application_client_authoring`, `application_shutdown`,
  `infallible_testing`, `interpreter_selection`, `worker_factory`) ignore their
  compile-fail tests when `durable` is enabled because `durable` adds
  feature-gated impls (`ExternalTarget` for `EntityRef`, `InterpretItem` for
  `DurableEffect`) and crates exporting `Result` and `Protocol`.
- **`--all-features` (`durable` + `axum`):** authoritative for the `durable`
  compile-fail suite in `crates/bombay/tests/aggregate.rs` (`axum::Json`
  disambiguates `mnesis_store::Json`), which is ignored when `axum` is absent.
  `remote_app` compile-fail snapshots hold both with and without `durable`.

## License & Contributing

Licensed under the GNU Affero General Public License v3.0 only (`AGPL-3.0-only`); see [LICENSE](LICENSE). Commercial and proprietary licensing is reserved exclusively by DevRandom.

100% of copyright in this repository is held by DevRandom (Joel DSouza). External pull requests are **never** merged without a signed **Copyright Assignment Agreement** transferring full copyright ownership to DevRandom (contributors retain no ownership right or commercial veto over accepted contributions). See [CONTRIBUTING.md](CONTRIBUTING.md).
