# Bombay examples

Every example is a separate Cargo package that depends on `bombay-rs`. The
[API guide](../docs/user-facing-api.md) describes the calls they use.

| Example | Shows | Feature |
| --- | --- | --- |
| [`counter`](counter/src/main.rs) | A method actor | none |
| [`worker-pool`](worker-pool/src/main.rs) | `actor.workers(n)` | none |
| [`supervision`](supervision/src/main.rs) | `actor.supervise()` | none |
| [`actor-templates`](actor-templates/src/main.rs) | `app.launch` with `ActorExt` policies | none |
| [`axum`](axum/src/main.rs) | `App::serve` | `axum` |
| [`entity`](entity/src/main.rs) | `App::entities` | none |
| [`durable-entity`](durable-entity/src/main.rs) | `DurableEntity` over `mnesis-fjall` | `durable` |
| [`remote-counter`](remote-counter/README.md) | Two programs over a remote node | `remote` |

## `counter`

`Counter` has two ordinary methods, `increment(&mut self, by)` and
`value(&self)`, under `#[bombay::actor]`. `main` registers it with
`App::new().actor(Counter::default())`, looks up `let counter: ActorRef<Counter> = app.actor()`, calls both methods, prints `counter value: 5` and shuts down with
`app.shutdown()`. The unit test calls the same methods on a plain `Counter`
without a runtime.

## `worker-pool`

`Search` is a `Clone` method actor with one method, `matches(&self, document,
needle)`. `main` registers `Search.workers(4)`, calls `matches` through the
same typed reference a single actor has, prints `search matches: 3` and shuts
down. The unit test calls `matches` without a runtime.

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
src/main.rs    bind address and App::serve
```

`OrderBook` is a method actor with `place(order)` and `order(order_id)`. `main`
calls `App::new().actor(OrderBook::default()).serve(address, |app| ..)` on
`127.0.0.1:3000`; the closure builds the router from
`app.actor()` and `app.stop_handle()`. `POST /orders` places an
order and returns `202`, `GET /orders/{order_id}` returns the order or `404`,
and both return `503` when the actor call fails. `DELETE /admin/shutdown`
calls `StopHandle::stop`, which ends serving; `serve` then shuts the
application down and `main` prints `server stopped`.

## `entity`

```text
src/account.rs   account commands and the raw receive behavior
src/accounts.rs  the EntityDefinition: hydration only, default hooks
src/main.rs      one Entity reference, its calls, retirement and the report
```

`Accounts` implements `EntityDefinition` with `Id = u64` and
`Behavior = StopOnShutdown<Account>`; `hydrate` returns an account with a zero
balance. `main` declares the family with `App::new().entities(Accounts)`, binds
`accounts.entity(7)` and deposits `40` through `account.call(&app, ..)`.
`accounts.retire_entity(&7)` retires that account, and the next call through
the same `EntityRef` reaches a newly hydrated one. `main` ends with
`app.shutdown_with_report()` and prints each family's name, retirement and
metrics.

## `durable-entity`

```text
src/counter.rs    the mnesis aggregate, its event and the Model
src/main.rs       Fjall store, Mnesis port, DurableEntity family, one call
tests/sigkill.rs  SIGKILL and restart of the running program
```

This package is its own Cargo workspace and enables the `durable` feature.
`main` takes a store directory and an optional `hold` argument. It opens a
`mnesis-fjall` store, builds `Mnesis::local(store, CounterModel::default())`,
declares `App::new().entities(DurableEntity::new(port))`, and sends one
command with `DurableCall::new(DurableRequest::execute(command), reply)`. It
prints `committed <total>`; with `hold` it then waits to be killed. The test
kills the program with `SIGKILL` twice and expects `committed 1`,
`committed 2` and `committed 3` from three runs on one directory.

## `remote-counter`

The package builds one binary with two roles, `serve` and `call`, and enables
the `remote` feature. Its [README](remote-counter/README.md) documents the
command line, the test identity assignment and the results.

The Counter in `src/counter.rs` is a raw `receive` behavior with named send
lanes. `serve` registers `Counter::new().stop_on_shutdown()`, opens a node with
`App::open_node(network)`, attaches the Counter's export with `node.exports`,
and runs `node.run_with` until `application.stopped()` resolves. `call` creates
two external mailboxes with `App::external` before startup, registers its
caller behavior with a receive timeout and `stop_on_shutdown()`, attaches its
client with `node.exports`, and its work awaits one result from an external
mailbox. Both roles end with `node.into_parts()`.

## Running

```text
nix develop -c cargo run --locked -p bombay-example-counter
nix develop -c cargo run --locked -p bombay-example-worker-pool
nix develop -c cargo run --locked -p bombay-example-supervision
nix develop -c cargo run --locked -p bombay-example-actor-templates
nix develop -c cargo run --locked -p bombay-example-entity
nix develop -c cargo run --locked -p bombay-example-axum
nix develop -c cargo test --locked --manifest-path examples/durable-entity/Cargo.toml
nix develop -c cargo test --locked -p bombay-example-remote-counter --test processes
```

The `axum` command serves until `DELETE /admin/shutdown` is requested.
