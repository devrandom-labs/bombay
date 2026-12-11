# Bombay

Bombay runs statically typed Behavior actors on Tokio. The runtime owns each
actor's mailbox, address and task. An application registers its actors on one
`bombay::App` and reaches them through typed references.

The crate is `bombay-rs`; its library name is `bombay`.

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

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let app = App::new().actor(Counter::default()).start().await?;
    let counter: ActorRef<Counter> = app.actor();
    assert_eq!(counter.increment(2).await?, 2);
    app.shutdown().await?;
    Ok(())
}
```

The [API guide](docs/user-facing-api.md) is the crate's rustdoc front page, and
its code blocks compile and run as doctests.

## What an application uses

- **Method actors.** `#[bombay::actor]` on an `impl` of ordinary synchronous
  methods generates a typed client with one `async` method per actor method.
  The methods remain callable directly, without a runtime.
- **Pools.** `actor.workers(n)` runs `n` clones of a method actor behind one
  bounded queue.
- **Supervision.** `actor.supervise()` restarts a method actor from a clone of
  its registered state when a method panics, up to a restart limit.
- **Raw behaviors.** An `impl` with a `receive` method, or any behavior from
  `bombay::behavior` and the Behavior Actors templates, registers as
  `behavior.stop_on_shutdown()` or starts on a running application with
  `app.launch(behavior)`.
- **Entities.** `App::entities(definition)` declares a family of actors that
  are started on demand under stable identities.
- **Optional features.** `durable` adds durable Entity families over `mnesis`,
  `axum` adds `App::serve`, and `remote` adds mutual-TLS Zenoh nodes with
  remote exports and clients. The default feature set is empty.

`App::start` uses the Tokio runtime it is awaited in and returns
`StartupError::NoRuntime` without one. Registrations start in call order and
retire in reverse order.

## Outcomes stay explicit

- A call that returns `LocalCallError::Unanswered` reached the actor, which
  ended it without a value; it proves nothing about whether the method ran.
  The other variants, `Unread` included, prove the method never ran.
- A call has no deadline of its own. A `tokio::time::timeout` around it
  proves nothing about execution when it expires.
- `RunningApp::shutdown` returns `Ok(())` only when every actor's retirement
  is established and no failure was found. `shutdown_with_report` returns the
  `ShutdownReport` for the caller to judge.
- Dropping a `RunningApp` without calling a shutdown method cancels its actors
  without waiting for their retirement.

## Examples

Each example is a separate program; [`examples/README.md`](examples/README.md)
describes them and how to run them.

- [counter](examples/counter/src/main.rs): a method actor.
- [worker-pool](examples/worker-pool/src/main.rs): a pooled method actor.
- [supervision](examples/supervision/src/main.rs): a supervised method actor.
- [actor-templates](examples/actor-templates/src/main.rs): launched template
  behaviors with a receive timeout and a shutdown policy.
- [axum](examples/axum/src/main.rs): HTTP routes over a method actor.
- [entity](examples/entity/src/main.rs): an Entity family.
- [durable-entity](examples/durable-entity/src/main.rs): a durable Entity
  family over an embedded store.
- [remote-counter](examples/remote-counter/README.md): two programs that
  exchange requests over a remote node.

## Architecture

```text
Behavior + bombay-engine::Driver
  inside Environment / ActiveEnvironment
    + Bombay Communication mailbox
    + Bombay Address lease
    + Bombay Observe termination and retirement observations
    + actor-owned Bombay Timers queue
    + typed capability-lane interpreters
    + Bombay-owned task hierarchy
```

`bombay_engine::Driver` executes Behavior turns. An application does not
construct a Driver, mailbox, timer queue or interpreter; it registers actors
on `App`. The crate requires `panic = "unwind"`. The
[architecture overview](docs/arch/architecture.md) describes the layers and
the repository layout.

Roadmap execution is tracked on
[Bombay Project #6](https://github.com/orgs/devrandom-labs/projects/6).

## Documentation

- [Documentation Index](docs/README.md)
- [User-Facing API Guide](docs/user-facing-api.md)
- [Architecture Overview](docs/arch/architecture.md)
- [ADR 0001: Segregate Publishable `crates/` and Enforce 5-Layer Boundaries](docs/adr/0001-layer-bombay-crates.md)
- [Driver Law](docs/driver-law.md)

## Development

```console
nix develop -c cargo build --workspace
nix develop -c cargo test --workspace
nix develop -c cargo fmt --all -- --check
nix develop -c cargo clippy --workspace --all-targets -- -D warnings
nix develop -c just local-gate
```

The toolchain is pinned in `rust-toolchain.toml`; `nix develop` provides the
repository development shell. `just local-gate` runs the architecture rules,
the step checks, `cargo deny` and the format check. `nix flake check` is the
gate that pull requests must pass.

Nix checks omit debug symbols and incremental artifacts to limit build-disk
use.
