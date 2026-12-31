# Bombay examples

Every example is a separate Cargo package that depends on `bombay-rs`. The
[API guide](../docs/user-facing-api.md) describes the calls they use.

| Example | Shows | Feature |
| --- | --- | --- |
| [`counter`](counter/src/main.rs) | A method actor | none |
| [`worker-pool`](worker-pool/src/main.rs) | `actor.workers(n).supervise()` | none |
| [`keyed-pool`](keyed-pool/src/main.rs) | `actor.keyed_workers::<Key>(n).supervise()` | none |
| [`supervision`](supervision/src/main.rs) | `actor.supervise()` | none |
| [`actor-templates`](actor-templates/src/main.rs) | `app.launch` with `ActorExt` policies | none |
| [`axum`](axum/src/main.rs) | `RunningApp::serve` | `axum` |
| [`durable-entity`](durable-entity/src/main.rs) | `App::store` and an `#[mnesis::aggregate]` over `mnesis-fjall` | `durable` |
| [`durable-jobs`](durable-jobs/src/main.rs) | `OpenApp::job_queue`, `OpenApp::durable_state` and `OpenApp::pubsub` over `mnesis-inmemory` | `durable` |
| [`remote-counter`](remote-counter/README.md) | Two programs over a remote node | `remote` |
| [`remote-topic`](remote-topic/README.md) | Verified readings published between two programs | `remote` |

## `counter`

`Counter` has two ordinary methods, `increment(&mut self, by)` and
`value(&self)`, under `#[bombay::actor]`. `main` opens an application with
`App::begin().open()`, starts the actor with
`let counter = app.actor(Counter::default())`, calls `app.ready()`, calls both
methods, prints `counter value: 5` and shuts down with
`app.shutdown()`. The unit test calls the same methods on a plain `Counter`
without a runtime.

## `worker-pool`

`Search` is a `Clone` method actor with one method, `matches(&self, document,
needle)`, which panics on an empty document. `main` registers
`Search.workers(2).supervise()`, runs a normal search (`search matches: 3`),
triggers three empty-document panics (`LocalCallError::Unanswered`) so at least
one replacement worker serves while staying within
`Pooled::DEFAULT_RESTART_LIMIT`, verifies follow-up searches succeed on the
recovered pool, and ends with `app.shutdown_with_report()`. The unit tests call
`matches` without a runtime.

## `keyed-pool`

`ShardLedger` is a `Clone` method actor holding per-account balances in a
`BTreeMap<String, i64>`, with `post(&mut self, account, amount)` (which panics
if an account's balance would become negative) and `balance(&self, account)`.
`main` registers
`ShardLedger::default().keyed_workers::<String>(2).bindings(..).supervise()`,
which returns a `KeyedPoolRef<ShardLedger, String>`,
projects keyed `ActorRef<ShardLedger>` handles with `shards.for_key(..)`,
verifies per-key affinity, triggers a negative-balance panic
(`LocalCallError::Unanswered`), verifies shard replacement recovery with fresh
state (`0` -> `7`) on `"alice"`, and ends with `app.shutdown_with_report()`.
The unit tests call `ShardLedger` without a runtime.

## `supervision`

`Ledger::deposit` panics when the total would become negative. `main`
registers `Ledger::default().supervise()`. A deposit of `-10` returns
`LocalCallError::Unanswered`. The example then polls the read-only `total()`
method until the replacement is ready (`0`, the total of a ledger restarted
from its registered state) before depositing `1`. It ends with
`app.shutdown_with_report()` and prints the report's assessment.

## `actor-templates`

```text
src/processor.rs  messages, phases, state and the machine transition
src/main.rs       two launched machines, an external sender and the report
```

`main` starts an empty `App` and launches two `Machine` behaviors with
`app.launch`. The first is
`Machine::new(..).with_receive_timeout(50 ms, reaction).stop_on_shutdown()`;
the second is `Machine::new(..).stop_on_shutdown()`. An
`app.external::<MessageProtocol<MailAddr, Never>>()` sender delivers
`Work(7)` and then `Open` to the first machine: while closed the machine
defers the work, and opening it runs the deferred work. The receive-timeout
reaction stops the first machine once that work is complete, which resolves
`app.stopped()`. `app.shutdown_with_report()` then stops the second machine,
and the example prints the report's assessment and the second machine's
termination.

## `axum`

```text
src/orders.rs  the OrderBook method actor and the HTTP routes that reach it
src/main.rs    bind address and RunningApp::serve
```

`OrderBook` is a method actor with `place(order)` and `order(order_id)`. `main`
starts the actor, builds the router from its `ActorRef` and `app.stop_handle()`,
and calls `app.ready().await?.serve(address, routes)` on `127.0.0.1:3000`. `POST /orders` places an
order and returns `202`, `GET /orders/{order_id}` returns the order or `404`,
and both return `503` when the actor call fails. `DELETE /admin/shutdown`
calls `StopHandle::stop`, which ends serving; `serve` then shuts the
application down and `main` prints `server stopped`.

## `durable-entity`

```text
src/main.rs       the mnesis aggregate, its command, and the App that hosts it
tests/sigkill.rs  SIGKILL and restart of the running program
```

This package is its own Cargo workspace and enables the `durable` feature.
`main` takes a store directory and an optional `hold` argument. It opens a
`mnesis-fjall` store with `App::begin().store(store)`, hosts the aggregate with
`let counters = app.entity(Counter)`, and runs one `Bump` with
`counters.get("counter").handle(Bump)`. It
prints `committed <total>` from the returned `Decision::Changed` state; with
`hold` it then waits to be killed. The test kills the program with `SIGKILL`
twice and expects `committed 1`, `committed 2` and `committed 3` from three
runs on one directory. A directory written with Bombay 0.27 cannot be reused
with 0.28.

## `durable-jobs`

`main` hosts four things on one in-memory store: the event-sourced `Account`,
the durable state `Statement`, a hub of balances and the job queue `Payouts`,
whose worker `Payer` holds the handles of the other three. It
enqueues one payout. The worker credits the account with
`EntityRef::handle_job(&delivery, Credit(cents))`, which applies the job at most
once however often it runs, replaces the statement with the resulting balance
and publishes that balance. `main` reads it from its subscription, prints
`alice holds 500 cents`, and finds the same balance in the stored statement.
`mnesis-inmemory` forgets everything at exit; the
[`durable-entity`](#durable-entity) store survives it.

## `remote-counter`

The package builds one binary with two roles, `serve` and `call`, and enables
the `remote` feature. Its [README](remote-counter/README.md) documents the
command line, the simulated identity and the exit codes.

The Counter is a method actor marked `#[bombay::actor(remote)]`. `serve`
registers `Counter::default().expose()` on an `App` joined with
`.test_identity(..)`, the explicit opt-in for a `SimulatedMeshIdentity`, and
serves until standard input closes. `call` starts an `App` with its own
identity and calls `app.remote::<Counter>(server).increment()`.

## `remote-topic`

The package builds one binary with two roles, `subscribe` and `publish`, and
enables the `remote` feature. Its [README](remote-topic/README.md) documents
the command line, the printed provenance and the exit codes.

Both roles register a `TopicNode` method actor on an `App` joined with
`.test_identity(..)`. `subscribe` opens
`app.topics().subscriber::<TopicNode, Reading>(&node, topic, TopicSubscriberConfig::standard())`
and records every verified reading with its actor. `publish` opens
`app.topics().publisher::<TopicNode, Reading>(&node, topic, TopicPublisherConfig::ephemeral())`,
waits for a matching subscriber and publishes numbered readings. Each handle
lives no longer than its `TopicNode`.

## Running

```text
nix develop -c cargo run --locked -p bombay-example-counter
nix develop -c cargo run --locked -p bombay-example-worker-pool
nix develop -c cargo run --locked -p bombay-example-keyed-pool
nix develop -c cargo run --locked -p bombay-example-supervision
nix develop -c cargo run --locked -p bombay-example-actor-templates
nix develop -c cargo run --locked -p bombay-example-axum
nix develop -c cargo run --locked -p bombay-example-durable-jobs
nix develop -c cargo test --locked --manifest-path examples/durable-entity/Cargo.toml
nix develop -c cargo test --locked -p bombay-example-remote-counter --test processes
nix develop -c cargo test --locked -p bombay-example-remote-topic --test processes
```

The `axum` command serves until `DELETE /admin/shutdown` is requested.
