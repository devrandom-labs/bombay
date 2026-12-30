# Bombay user-facing API

This guide describes the public surface of `bombay-rs` (library name `bombay`).
It is included in the crate's rustdoc, and its Rust blocks run as doctests.
When this prose and the source disagree, the source is right.

An application is one `bombay::App`: open it on a Tokio runtime, start actors on
it, talk to them through the typed references this returns, and shut it down.
Actors execute statically typed Behaviors from `bombay::behavior`; the runtime
owns mailboxes, addresses and tasks.

The default feature set is empty. `durable` adds `bombay::durable`, `axum` adds
`bombay::http` and `RunningApp::serve`, and `remote` adds `bombay::remote`. The crate
requires `panic = "unwind"`; `panic = "abort"` is a compile error.

## A method actor

`#[bombay::actor]` on an `impl` of ordinary methods makes the type an actor.
The methods stay ordinary: a test calls them directly, with no runtime.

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
    fn value(&self) -> u64 {
        self.value
    }
}

# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let mut plain = Counter::default();
assert_eq!(plain.increment(2), 2);
let mut app = App::begin().open().await?;
let counter = app.actor(Counter::default()).await?;
let app = app.ready().await?;
assert_eq!(counter.increment(40).await?, 40);
assert_eq!(counter.value().await?, 40);
app.shutdown().await?;
# Ok(())
# }
```

When the `impl` has no `receive` method and the attribute has no arguments,
the macro leaves the `impl` as written and adds:

- a hidden call message with one variant per `&self` or `&mut self` method;
- `MethodCalls` and `RegisteredActor` implementations, whose behavior is
  `StopOnShutdown<MethodActor<Actor>>`;
- a client, reached through `ActorRef<Actor>`, with one `async` method per
  actor method. It keeps the method's name, arguments, visibility and doc
  comments and returns `Result<Output, LocalCallError>`.

Methods that take `self` by value or have no receiver are not calls. The call
message crosses a mailbox, so arguments, return values and the actor state are
owned `Send + 'static` values. `Self` in an argument or return type names the
actor, and a method's `#[cfg]` gates its call and client method too. The macro
rejects:

| Input | Error text begins |
| --- | --- |
| `async fn` method taking `&mut self` | `async actor methods require &self` |
| `async fn` method taking `ReplyHandle<T>` | `async actor methods return their output directly` |
| `async fn` method returning `ActorAnswer` | `an async actor method cannot return` |
| `#[bombay(read_only)]` method whose return type names `ActorAnswer` | `an actor method returning` |
| `unsafe fn` method | `an actor method is called from a message` |
| generic method | `an actor method cannot be generic` |
| argument that is not a plain identifier | `name each actor method argument` |
| borrowed (`&T`, non-`'static` lifetime) or `impl Trait` argument or output | `actor call arguments and return values must be owned` |
| method named `clone`, `clone_from`, `clone_into`, `to_owned`, `into` or `try_into` | `` `ActorRef` implements `` |
| `impl` with a lifetime parameter | `a method-call actor must be 'static` |
| `remote` argument, route key or output naming a generic parameter | `remote actor wire arguments and outputs must be concrete types` |
| no `&self` or `&mut self` method and no `receive` | `#[actor] requires a` |

`ActorRef<Actor>` is that generated client itself. It has the actor's methods
and no others, so nothing hides an actor method. Everything else a reference
can do is a function of `bombay::calls` (in the prelude) taking `&actor`:

| Function | Gives |
| --- | --- |
| `calls::local(&actor)` | The message-level `LocalClient`: `send`, `try_send`, `call`, `recipient` |
| `calls::try_tell(&actor)` | Attempts that never wait for the mailbox |
| `calls::cast(&actor)` | One-way calls an actor emits from its own turn |
| `calls::forward(&actor)` | Calls that hand their caller's reply to another actor |
| `calls::endpoint(&actor)` | The `EndpointRef` of its message protocol, or `None` for a pooled, keyed or grouped actor |

### Generic actors and `async fn` methods

The `impl` may declare type and const parameters with bounds and a `where`
clause. An `async fn(&self, ..)` method needs `Self: Clone + Sync`: its body
runs after the turn's fold on a clone of the actor, and the actor reads its
next call only when that future ends. Keep state it must change behind a
synchronous `&mut self` method, and run concurrent I/O on `.workers(n)`. An
actor that awaits a call to itself never answers.

```rust
use bombay::prelude::*;

trait Rates: Clone + Send + Sync + 'static {
    fn rate(&self, currency: &str) -> u64;
}

#[derive(Clone)]
struct Flat(u64);
impl Rates for Flat {
    fn rate(&self, _currency: &str) -> u64 {
        self.0
    }
}

#[derive(Clone)]
struct Exchange<R> {
    rates: R,
}

#[bombay::actor]
impl<R: Rates> Exchange<R> {
    async fn convert(&self, amount: u64, currency: String) -> u64 {
        bombay::yield_now().await;
        amount * self.rates.rate(&currency)
    }
}

# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let mut app = App::begin().open().await?;
let exchange = app.actor(Exchange { rates: Flat(3) }.workers(2)).await?;
let app = app.ready().await?;
assert_eq!(exchange.convert(5, "EUR".to_owned()).await?, 15);
app.shutdown().await?;
# Ok(())
# }
```

### Answers that fold back: `ActorAnswer` and `Answer::then`

A method may return `ActorAnswer<Self>`, built by
`Answer::then(future, on_ready)`: the runtime awaits `future` outside the turn
and folds its output into the actor with `on_ready(&mut actor, output)` in the
actor's next turn. No call, tick or delivery of that actor runs between the
future ending and the fold.

```rust
use bombay::prelude::*;

#[derive(Default)]
struct Cache {
    loaded: Option<u64>,
}

#[bombay::actor]
impl Cache {
    fn load(&mut self, reply: ReplyHandle<u64>) -> ActorAnswer<Self> {
        Answer::then(async { 42 }, |cache: &mut Self, value| {
            cache.loaded = Some(value);
            reply.stage(value)
        })
    }
}

# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let mut app = App::begin().open().await?;
let cache = app.actor(Cache::default()).await?;
let app = app.ready().await?;
let loaded = cache.load().await?;
assert_eq!(loaded, 42);
app.shutdown().await?;
# Ok(())
# }
```

- `on_ready` returns `()`, an `Answer` or another `ActorAnswer<Self>`. What it
  returns runs to its end before the steps staged after it with `.and(next)`
  or `.then(future, on_ready)`.
- Without a `ReplyHandle` the method is a `-> ()` call, answered once the
  whole answer ended. With a trailing `reply: ReplyHandle<T>`, a step stages
  the answer itself with `reply.stage(value)`.
- Every step that awaits keeps the actor in that call until its future ends:
  an `async fn` method, `reply.respond_async(future)`, `Answer::effect(future)`
  and `Answer::then`. The actor reads no other call meanwhile, and a pool
  worker stays busy.
- A future or fold that panics fails the actor, drops the later steps unrun
  and answers the call `Unanswered`.
- A graceful shutdown lets the step in flight finish. An actor registered on
  its own then runs the rest of the answer before it stops. A supervised actor
  is retired by its stopping supervisor: the steps after the one in flight are
  dropped unrun and the call ends `Unanswered`.
- The method cannot be `async`. Under `remote` it is always `Mutating` when
  its return type names `ActorAnswer`, directly or inside another type, and
  `#[bombay(read_only)]` on it does not compile. A read-only `&self` method
  that takes a `ReplyHandle` stages an answer that folds into no actor: one
  returning an `ActorAnswer<Self>` hidden behind a type alias does not
  compile.

### Bounded non-blocking background effects: `Answer::pipe`

`Answer::then` holds the actor in that call until its future ends (non-reentrant
turn execution): no other mailbox message runs meanwhile. When an actor must
start background async work and release its turn immediately so subsequent
mailbox messages, reads or cancellations run without head-of-line blocking,
return `Answer::pipe(limit, future, on_outcome)` (or chain `.pipe(..)` on an
`ActorAnswer<Self>`):

```rust
use core::num::NonZeroUsize;
use bombay::prelude::*;

#[derive(Default)]
struct Enricher {
    completed: Vec<u64>,
}

#[bombay::actor]
impl Enricher {
    fn dispatch(&mut self, item: u64) -> ActorAnswer<Self> {
        Answer::pipe(
            NonZeroUsize::new(4).expect("non-zero"),
            async move { item * 10 },
            |enricher: &mut Self, outcome| {
                if let Ok(value) = outcome {
                    enricher.completed.push(value);
                }
            },
        )
    }

    fn completed(&self) -> Vec<u64> {
        self.completed.clone()
    }
}

# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let mut app = App::begin().open().await?;
let enricher = app.actor(Enricher::default()).await?;
let app = app.ready().await?;
enricher.dispatch(7).await?;
while enricher.completed().await?.is_empty() {
    bombay::yield_now().await;
}
assert_eq!(enricher.completed().await?, vec![70]);
app.shutdown().await?;
# Ok(())
# }
```

- At most `limit` piped futures may be in flight or awaiting delivery on one
  actor activation at once. Exceeding `limit` or the activation's task budget
  never spawns an unbounded task: it drops `future` unpolled and runs
  `on_outcome(&mut actor, Err(PipeRefusal))` (`PipeRefusal::LimitReached` or
  `PipeRefusal::ActorTasksFull`) ahead of the mailbox.
- Because other calls, ticks or deliveries may mutate `&mut Self` while
  `future` is pending, `on_outcome` must re-verify any mutable state
  preconditions rather than assuming state stayed unchanged since admission.
- On `.workers(n)` and `.keyed_workers::<Key>(n)` pools, a worker slot remains
  leased until every piped continuation staged during that call settles, so pool
  concurrency bounds cover in-flight piped work. On `TopicActor` handlers,
  replayable-topic checkpoints and pull credits wait until piped continuations
  of that delivery settle while ordinary RPC calls stay non-blocking.
- When the actor stops or restarts under supervision, all in-flight piped
  futures cancel cooperatively in `O(1)` memory and never deliver stale
  completions to a replacement activation.
- An RPC method can also take a trailing `reply: ReplyHandle<T>` and settle it
  inside `on_outcome` (releasing the actor's turn while `future` runs; if the
  actor stops or restarts before `future` completes, `reply` drops and the
  caller observes `LocalCallError::Unanswered`):

```rust
use core::num::NonZeroUsize;
use bombay::prelude::*;

#[derive(Default)]
struct Resolver {
    calls: u64,
}

#[bombay::actor]
impl Resolver {
    fn resolve(&mut self, input: u64, reply: ReplyHandle<Result<u64, PipeRefusal>>) -> ActorAnswer<Self> {
        self.calls += 1;
        Answer::pipe(
            NonZeroUsize::new(4).expect("non-zero"),
            async move { input + 1 },
            |_resolver: &mut Self, outcome| reply.stage(outcome),
        )
    }

    fn calls(&self) -> u64 {
        self.calls
    }
}

# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let mut app = App::begin().open().await?;
let resolver = app.actor(Resolver::default()).await?;
let app = app.ready().await?;
assert_eq!(resolver.resolve(41).await?, Ok(42));
assert_eq!(resolver.calls().await?, 1);
app.shutdown().await?;
# Ok(())
# }
```

### Urgent calls and calls held until ready

`#[bombay(priority = "high")]` sends a method's calls through a lane the actor
reads before the normal one. Calls of one sender keep their order within one
priority, and a high call may overtake an earlier normal one. It does not
interrupt a turn: an `async fn` method in progress ends first.

```rust
use bombay::prelude::*;

#[derive(Default)]
struct Breaker {
    log: Vec<&'static str>,
}

#[bombay::actor]
impl Breaker {
    fn record(&mut self, sample: &'static str) {
        self.log.push(sample);
    }
    #[bombay(priority = "high")]
    fn trip(&mut self) {
        self.log.push("tripped");
    }
    fn log(&self) -> Vec<&'static str> {
        self.log.clone()
    }
}

# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let mut app = App::begin().open().await?;
let breaker = app.actor(Breaker::default()).await?;
let app = app.ready().await?;
calls::try_tell(&breaker).record("sample")?;
calls::try_tell(&breaker).trip()?;
assert_eq!(breaker.log().await?, ["tripped", "sample"]);
app.shutdown().await?;
# Ok(())
# }
```

`#[bombay(stash_unless = Self::is_open)]` on the `impl`, below
`#[bombay::actor]`, holds every call that arrives while
`fn is_open(&self) -> bool` is false. The method marked
`#[bombay(unstash_all)]` makes the actor ready: its call runs at once, then
every held call in arrival order. A method marked `#[bombay(bypass_stash)]` runs
at once even while the actor is not ready, and leaves the held calls held.

```rust
use bombay::prelude::*;

#[derive(Clone, Copy, Default, Eq, PartialEq)]
enum Gate {
    #[default]
    Closed,
    Open,
}

#[derive(Default)]
struct Session {
    gate: Gate,
    frames: Vec<u64>,
}

#[bombay::actor]
#[bombay(stash_unless = Self::is_open, stash_limit = 256)]
impl Session {
    fn is_open(&self) -> bool {
        self.gate == Gate::Open
    }
    #[bombay(unstash_all)]
    fn open(&mut self, token: u64) -> Result<(), &'static str> {
        if token != 42 {
            return Err("unknown token");
        }
        self.gate = Gate::Open;
        Ok(())
    }
    #[bombay(bypass_stash)]
    fn received(&self) -> usize {
        self.frames.len()
    }
    fn push(&mut self, frame: u64) {
        self.frames.push(frame);
    }
    fn frames(&self) -> Vec<u64> {
        self.frames.clone()
    }
}

# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let mut app = App::begin().open().await?;
let session = app.actor(Session::default()).await?;
let app = app.ready().await?;
calls::try_tell(&session).push(1)?;
calls::try_tell(&session).push(2)?;
assert_eq!(session.open(7).await?, Err("unknown token"));
assert_eq!(session.received().await?, 0);
assert_eq!(session.open(42).await?, Ok(()));
assert_eq!(session.frames().await?, [1, 2]);
app.shutdown().await?;
# Ok(())
# }
```

`stash_limit` defaults to 1,024. A call beyond it fails with
`LocalCallError::StashFull`, and a call still held when the actor retires ends
as `Unread`; neither ran. A stash without an `unstash_all` method does not
compile, nor does the reverse. An `unstash_all` method is a synchronous
`&mut self` method that returns its value, because the held calls replay as its
turn ends. One that leaves the actor not ready, like the first `open` above,
keeps every held call in its place. If a replayed call awaits a future
(`async fn`, `Answer::then`, `respond_async`, `Answer::effect`), stash replay
pauses until that turn finishes before replaying the next held call. A stashing
actor composes with `.supervise()` and `.every(..)`, while `.workers(..)`,
`.keyed_workers(..)` and `.on_topic(..)` reject it at compile time (`UnstashedCalls`):

```rust,compile_fail
use bombay::prelude::*;

#[derive(Clone, Copy, Default, Eq, PartialEq)]
enum Gate {
    #[default]
    Closed,
    Open,
}

#[derive(Clone, Default)]
struct Gated(Gate);

#[bombay::actor]
#[bombay(stash_unless = Self::is_open)]
impl Gated {
    fn is_open(&self) -> bool { self.0 == Gate::Open }
    #[bombay(unstash_all)]
    fn open(&mut self) { self.0 = Gate::Open; }
}

let _ = Gated::default().workers(2);
```

`priority = "high"` and the stash decide different things. The priority decides
the order in which the actor reads its calls. The stash decides whether a call
that was read runs: while the actor is not ready, a high-priority call is held
like any other, and the held calls replay in the order the actor read them. A
call that must run while the actor is not ready carries `bypass_stash`, and one
that must also overtake queued calls carries both:

```rust
use bombay::prelude::*;

#[derive(Clone, Copy, Default, Eq, PartialEq)]
enum Gate {
    #[default]
    Closed,
    Open,
}

#[derive(Default)]
struct Feed {
    gate: Gate,
    log: Vec<&'static str>,
}

#[bombay::actor]
#[bombay(stash_unless = Self::is_open)]
impl Feed {
    fn is_open(&self) -> bool {
        self.gate == Gate::Open
    }
    #[bombay(unstash_all)]
    fn open(&mut self) {
        self.gate = Gate::Open;
    }
    fn push(&mut self, frame: &'static str) {
        self.log.push(frame);
    }
    #[bombay(priority = "high")]
    fn urgent(&mut self, frame: &'static str) {
        self.log.push(frame);
    }
    #[bombay(priority = "high", bypass_stash)]
    fn held(&self) -> usize {
        self.log.len()
    }
    #[bombay(bypass_stash)]
    fn log(&self) -> Vec<&'static str> {
        self.log.clone()
    }
}

# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let mut app = App::begin().open().await?;
let feed = app.actor(Feed::default()).await?;
let app = app.ready().await?;
calls::try_tell(&feed).push("normal")?;
calls::try_tell(&feed).urgent("urgent")?;
assert_eq!(feed.held().await?, 0);
feed.open().await?;
assert_eq!(feed.log().await?, ["urgent", "normal"]);
app.shutdown().await?;
# Ok(())
# }
```

A raw behavior uses `ActorExt::with_stash`.

## `App`, `OpenApp` and `RunningApp`

An application goes through three types:

1. `App::begin()` names the store and the identity, if there are any. Nothing
   runs yet.
2. `.open().await?` opens the store and the mesh session and returns an
   `OpenApp`. Each registration on it starts at once and returns a typed handle,
   which a later registration can hold. Peers cannot reach this node yet.
3. `app.ready().await?` declares the exposed routes and returns the `RunningApp`.

```rust
use bombay::prelude::*;

#[derive(Default)]
struct Ledger {
    total: u64,
}

#[bombay::actor]
impl Ledger {
    fn add(&mut self, cents: u64) -> u64 {
        self.total += cents;
        self.total
    }
}

struct Till {
    ledger: ActorRef<Ledger>,
}

#[bombay::actor]
impl Till {
    fn sell(&mut self, cents: u64) -> ActorAnswer<Self> {
        let ledger = self.ledger.clone();
        Answer::then(async move { ledger.add(cents).await }, |_till: &mut Self, _total| {})
    }
}

# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let mut app = App::begin().open().await?;
let ledger = app.actor(Ledger::default()).await?;
let till = app.actor(Till { ledger: ledger.clone() }).await?;
let app = app.ready().await?;
till.sell(250).await?;
assert_eq!(ledger.add(0).await?, 250);
app.shutdown().await?;
# Ok(())
# }
```

| `App` call | Effect |
| --- | --- |
| `App::begin()` | No store, no identity, default mailbox capacity |
| `.mailbox_capacity(capacity)` | Bound every actor mailbox the application creates |
| `.shutdown_budget(budget)` | Bound how long retirement may take, instead of `ShutdownBudget::standard()` |
| `.store(store)` | With `durable`: the event store every durable registration uses |
| `.identity(identity)` | With `remote`: join the deployment's mesh in production mode |
| `.test_identity(identity)` | With `remote`: join the mesh allowing simulated test proofs |
| `.enable_forwarding()` / `.with_forwarding(config)` | With `remote` and an identity: relay calls between other nodes |
| `.external::<P>()` | Establish one external mailbox before the application opens |
| `.open().await` | Open the store and the mesh session; returns the `OpenApp` |

| `OpenApp` call | Starts, and returns |
| --- | --- |
| `actor(registration).await` | An actor, pool, supervised or periodic actor, or an exposed one (`.expose()`); usually its `ActorRef`, for a keyed pool a `KeyedPoolRef` |
| `actor_cyclic(first, second).await` | Two actors that hold each other's reference; `CyclicActors { first, second }` |
| `supervisor(group).await` | Several actors restarted together; a `SupervisorGroupRef` that gives each member's `ActorRef` |
| `dynamic_supervisor(policy).await` | A supervisor of children started by key; `DynamicSupervisorRef` |
| `pubsub(hosting).await` | A bounded in-process hub; `PubSubRef<K, P>` |
| `circuit_breaker(hosting).await` | A single-flight circuit breaker with lease and reset timers; `BreakerRef` |
| `launch(behavior).await` | A raw behavior without claiming its type for `actor(..)`; its `ActorEndpoint` |
| `entity(aggregate).await` | With `durable` and a store: an event-sourced aggregate; `Entities<A>` |
| `durable_state(hosting).await` | With `durable` and a store: entities whose state is stored whole; `StateEntities<M>` |
| `state_table(hosting).await` | With `durable` and a store: a mutable operational table; `StateTable<T>` |
| `projection(hosting).await` | With `durable` and a store: an in-memory read model of the log; `ProjectionRef<P>` |
| `table_projection(hosting).await` | With `durable` and a store: a read model in state tables; `TableProjectionRef<Tables>` |
| `projection_sink(hosting).await` | With `durable` and a store: a feed of the log to an external index; `SinkRef<S>` |
| `saga(hosting).await`, `saga_with_queue(hosting).await` | With `durable` and a store: a saga; its `SagaRef`, also with the `JobQueue` of its commands |
| `job_queue(hosting).await` | With `durable` and a store: a durable job queue; `JobQueue<Q>` |
| `topic_publisher(topic, config).await` | With `remote` and an identity: a publisher that lives as long as the application |
| `topic_producer(hosting, &entities, map).await` | With both and a store: a feed of one aggregate's events to a topic; its `SinkRef` |

`OpenApp` also has `transactions()` with a store, `remote::<A>(peer)`,
`remote_fan_out`, `dialer()`, `mesh_control()`, `topics()` and
`bound_locators()` with an identity, and always `external`, `stop_handle`,
`shutdown_signal`, `supervision_tree`, `supervision_tree_reader`, `shutdown` and
`shutdown_with_report`. Take `mesh_control()` and `topics()` before `ready`: they
name the identity provider, which a `RunningApp` does not.

`RunningApp` has no type parameters, so a function, a struct field or another
crate can name it whatever the application runs. The compiler checks earlier
that a store or an identity is there: without `.store(..)` there is no
`OpenApp::entity`, and without an identity `.expose()` does not compile.
Several applications can run in one process and share nothing.

`open` must be awaited inside a Tokio runtime; otherwise it returns
`StartupError::NoRuntime`. An actor type is registered at most once per
application, in any of its forms, a member of a supervisor group included; a
second registration fails with `StartupError::DuplicateActor`, and so does a
second one of an aggregate type. A pool of zero workers fails with
`StartupError::NoWorkers`, and a supervisor group whose scaled replacement limit
exceeds `u32::MAX` with `StartupError::UncountableRestarts`.

A registration that fails ends the application: everything started before it is
retired and joined, newest first, before the error is returned, and the error
carries that evidence in its `started` field. Every later call on the `OpenApp`
returns `StartupError::RolledBack`. Dropping an `OpenApp` retires everything in
the same order on the runtime, without a report. `ready` fails with
`StartupError::Stopped` when an actor has already terminated.

| `RunningApp` call | Result |
| --- | --- |
| `remote::<A>(peer)`, `try_remote::<A>(peer)` | With `remote`: the `RemoteRef<A>` of actor `A` on node `peer`. Without an identity, `try_remote` returns `RemoteRefusal::NoIdentity`, and every call of a `remote` reference does |
| `remote_fan_out::<A>(peers)` | With `remote`: a bounded read-only `RemoteFanOutRef<A>` over several nodes |
| `dial::<A>(locator, node).await`, `dialer()` | With `remote`: the `RemoteRef<A>` of an actor in another mesh, or a cloneable `MeshDialer` for actors to dial peers while the application runs ([Calling another mesh](#calling-another-mesh)) |
| `rotate_tls_carrier().await` | With `remote`: replace the TLS key that later handshakes present; open links stay |
| `bound_locators()` | With `remote`: the addresses this node listens on, with their assigned ports |
| `transaction()`, `table_transaction()`, `transactions()` | With `durable`: change several durable states or state tables in one atomic write, or clone a `Transactions` handle into actors and routes ([Transactions](#transactions)) |
| `serve(address, router).await` and its variants | With `axum`: serve HTTP until the application stops, then shut it down |
| `launch(behavior).await` | Start one more raw behavior; returns its `ActorEndpoint` |
| `external::<P>()` | One external mailbox that receives protocol `P` |
| `call_to(&target, build).await` | One correlated call to a recipient |
| `supervision_tree()`, `supervision_tree_reader()` | A `SupervisionTreeSnapshot` of every started root actor and entity family, or a cloneable `SupervisionTreeReader` |
| `stop_handle()` | A cloneable `StopHandle` |
| `shutdown_signal()` | A cloneable `ShutdownSignal`: `is_triggered()`, or `wait().await` for what `stopped()` waits for |
| `stopped().await` | Resolves on a stop request or when any started actor terminates |
| `shutdown().await` | Retire everything; `Ok(())` only when clean |
| `shutdown_with_report().await` | Retire everything; return the `ShutdownReport` |
| `run_until_shutdown_signal().await` | Wait for a signal or `stopped()`, retire everything, and return the `ShutdownTrigger` |
| `run_until_signal(&mut signals).await` | The same with an `OsSignalListener` bound before the application opened |
| `run_until_shutdown_signal_with_report().await`, `run_until_signal_with_report(&mut signals).await` | The same, returning `SignalShutdown { trigger, report }` with the `ShutdownReport` whatever its standing |

`RunningApp` has no type parameters, so it cannot refuse at compile time what
the application was opened without. These calls compile on every `RunningApp`
and answer at run time:

| Call | The application | Answer |
| --- | --- | --- |
| `try_remote::<A>(peer)`, `remote_fan_out::<A>(peers)` | has no identity | `RemoteRefusal::NoIdentity` |
| `remote::<A>(peer)` | has no identity | A `RemoteRef` whose every call ends as `RemoteRefusal::NoIdentity` |
| `dial::<A>(locator, node).await`, `dialer()` | has no identity | `DialError::NoIdentity` from each dial |
| `serve_client_ingress(address, router).await` | has no identity | `ServeError::RequiresMeshIdentity`, after shutting the application down |
| `serve(address, router).await`, `serve_with_shutdown(..)` | has an identity | `ServeError::MeshIdentity`, after shutting the application down |
| `transaction()`, `table_transaction()`, `transactions()` | has no store | No refusal, and nothing to change: `StateEntities`, `StateTable` and `JobQueue` handles come only from an `OpenApp` with a store |

Take the handles from the `OpenApp` instead, where the compiler checks them:
`OpenApp::transactions()` exists only with a store, and `OpenApp::dialer()`,
`OpenApp::remote` and `OpenApp::remote_fan_out` only with an identity. Both
handles are `Clone` and work before `app.ready().await`: every registration
already runs and the mesh session is open, so an actor registered later can
hold a `Transactions` or a `MeshDialer` from its first turn. Only a call to an
actor that this node exposes itself waits for `ready`, which declares its
routes.

A library that starts several actors takes the `OpenApp` and returns their
handles:

```rust
use bombay::prelude::*;
use bombay::{ApplicationIdentity, ApplicationStore, OpenApp, StartupError};

#[derive(Default)]
struct Clock {
    ticks: u64,
}

#[bombay::actor]
impl Clock {
    fn tick(&mut self) -> u64 {
        self.ticks += 1;
        self.ticks
    }
}

/// What this library runs in an application.
struct Clocks {
    wall: ActorRef<Clock>,
}

async fn start_clocks<Store, Identity>(
    app: &mut OpenApp<Store, Identity>,
) -> Result<Clocks, StartupError>
where
    Store: ApplicationStore,
    Identity: ApplicationIdentity,
{
    Ok(Clocks { wall: app.actor(Clock::default()).await? })
}

# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let mut app = App::begin().open().await?;
let clocks = start_clocks(&mut app).await?;
let app = app.ready().await?;
assert_eq!(clocks.wall.tick().await?, 1);
app.shutdown().await?;
# Ok(())
# }
```

`StopHandle::stop` only resolves `stopped`; it shuts no actor down. The
request is latched: every `stopped` waiter, before or after it, resolves.
A `ShutdownSignal` can be cloned into tasks and actors, also from the `OpenApp`. It observes actors that start or launch later, and it
also resolves when the application is dropped. It keeps no actor alive.
Dropping a `RunningApp` without calling a shutdown method cancels its actors
without waiting for their retirement. Its job queues, projections and sagas stop
too; a job attempt that already runs still ends first.

Shutdown requests each actor's stop in reverse start order and joins it before
requesting the next. Aggregate families retire after every actor.
`ShutdownReport::actors()` returns one `RetiredActor` per started actor, in
start order, with `actor()` (the Rust type name), `address()`, `retirement()`,
`notifications()`, `join_error()`, `unread_count()` and `unread::<Message>()`,
the messages its mailbox still held when it retired; each row covers the
descendants that actor created.
With `durable`, `families()` returns one `RetiredFamily` per registered
aggregate, with its `EntityMetrics`, and `followers()` one `RetiredFollower`
per background task that follows the store, such as a projection, a saga cursor
or a job queue's intake, with the `FollowerEndKind` that ended it. `assessment()` combines every row into
`retirement()` (`Established` or `NotEstablished`), `failures()`
(`NoFailuresFound`, `FailuresFound` or `Incomplete`), and
`unrecovered_failures()` (`NoFailuresFound` when every recorded descendant
failure was replaced by an established successor before retirement, or
`FailuresFound` / `Incomplete` otherwise).

Retirement is bounded. `ShutdownBudget::standard()` allows 25 s and keeps the
last 10 s for durable families and state tables to finish the writes they
admitted; `ShutdownBudget::new(total, store_reserve)?` sets both. What has not
retired by its deadline is abandoned and named by
`ShutdownReport::abandoned()`, which makes the shutdown unclean.

`shutdown()` returns `Ok(())` only when the combined assessment is
`Established` with `NoFailuresFound`; otherwise it returns
`ShutdownError::Unclean`. Both shutdown methods return
`ShutdownError::Unjoined` when the runtime lost an actor's join before any
retirement evidence existed. Both errors carry the complete report.

`ShutdownReport::standing()` sums the report up as a `ShutdownStanding`:

| Standing | Meaning |
| --- | --- |
| `Clean` | Everything retired and no failure was found. `shutdown()` accepts this alone |
| `RecoveredSupervisionFailuresOnly` | Everything retired, and every recorded failure was replaced by an active supervisor before shutdown: a supervised actor that panicked and restarted, a pool that replaced a failed worker, or a `KeepEmpty` dynamic child that was replaced |
| `Unclean` | Anything else: an actor's own failure, an unreplaced crash or failed initial child startup (such as an `.unsupervised()` pool worker, a `DynamicSupervisorPolicy::standard()` / `UnexpectedExit::Retire` child crash, a `start` / `start_ready` `init` failure, or a supervisor or pool that spent its restarts), a lost join, an abandoned root, a store follower that failed, or a faulted store |

A process that an operating system signal stops accepts the second standing as
well ([Hosting an application](#hosting-an-application)), so a panic that the
application recovered from does not turn an orderly `SIGTERM` into an error.

## Hosting an application

An application needs no direct `tokio` dependency: Bombay builds the runtime,
listens for shutdown signals, and offers blocking work, deadlines and shared
snapshots.

```rust,no_run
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
    let _counter = app.actor(Counter::default()).await?;
    let app = app.ready().await?;
    let trigger = app.run_until_shutdown_signal().await?;
    println!("stopped by {trigger:?}");
    Ok(())
}
```

`#[bombay::main]` runs on `RuntimeConfig::standard()`, one worker thread per
core (with a 4 MiB stack per spawned thread, tunable via
`RuntimeConfig::with_thread_stack_size`); `#[bombay::test]` runs on
`RuntimeConfig::current_thread()`. Both accept `current_thread`, `multi_thread`
and `worker_threads = N`, where `N` is a constant; zero does not compile. For
other settings, pass a `RuntimeConfig` to `bombay::run_with` from an ordinary
`main`. A mesh application needs worker threads, so its tests use
`#[bombay::test(worker_threads = 2)]`.

`run_until_shutdown_signal` returns `ShutdownTrigger::Signal` for `SIGINT`,
Ctrl-C or `SIGTERM`, and `ShutdownTrigger::ApplicationStopped` when `stopped()`
resolved first. What it accepts depends on the trigger:

| Trigger | `ShutdownReport::standing()` | Result |
| --- | --- | --- |
| `Signal(_)` | `Clean` or `RecoveredSupervisionFailuresOnly` | `Ok(trigger)` |
| `Signal(_)` | `Unclean` | `Err`, with the trigger and the report |
| `ApplicationStopped` | `Clean` | `Ok(trigger)` |
| `ApplicationStopped` | any other | `Err`, with the trigger and the report |

A signal is an operator's request, so failures that supervision contained are no
error of that shutdown. An application that stopped by itself is held to the
standard of `shutdown()`. `run_until_signal` and the signal-aware HTTP calls
([HTTP](#http-axum)) decide the same way. To read the report of a shutdown that
was accepted, such as which supervised actor had panicked, call the
`_with_report` variant: it returns `SignalShutdown { trigger, report }` and
leaves the decision to you.

When the process cannot listen for signals, the application is
still shut down, and `SignalShutdownError::Signal` carries both the listener's
error and the shutdown's own result, which is `Ok` only when `Clean`. Once an application has listened, the
signals no longer end the process by themselves: a second Ctrl-C during the
drain is ignored. The signal items do not exist on iOS and Android.

A process that opens storage before it opens its `App` binds an
`OsSignalListener` first. `run_until_signal` returns the future's output, or
the `OsSignal` that arrived before it was ready; the future is then dropped, so
a signal during startup ends it cleanly:

```rust,no_run
use bombay::prelude::*;
use bombay::{OsSignalListener, RunningApp, StartupError};

struct Journal;

#[bombay::actor]
impl Journal {
    fn record(&mut self, _entry: String) {}
}

async fn start() -> Result<RunningApp, StartupError> {
    let mut app = App::begin().open().await?;
    let _journal = app.actor(Journal).await?;
    app.ready().await
}

#[bombay::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut signals = OsSignalListener::bind()?;
    let started = signals.run_until_signal(start()).await;
    let app = match started {
        Ok(app) => app?,
        Err(signal) => {
            println!("stopped by {signal:?} during startup");
            return Ok(());
        }
    };
    let trigger = app.run_until_signal(&mut signals).await?;
    println!("stopped by {trigger:?}");
    Ok(())
}
```

| Module | Use |
| --- | --- |
| `bombay::blocking` | `run(work)` moves synchronous I/O or a long computation to a blocking thread. `BlockingLimiter` bounds how many run at once; a caller that times out leaves the slot taken until the closure returns |
| `bombay::time` | `sleep`, `sleep_until`, `timeout` and `timeout_at` over `Duration` and `std::time::Instant` |
| `Snapshot` | `Snapshot::new(value)` splits into a `SnapshotWriter` for the owning actor and a cloneable, lock-free `SnapshotReader` |

Use `blocking` and `time` in adapters, services and tests, never inside an
actor's transition; an actor schedules its own time with `timing` or
`PeriodicActor`. Inside a turn, publish a snapshot with
`SnapshotWriter::stage`, which returns an `Answer` that the runtime publishes
after the transition:

```rust
use bombay::prelude::*;

struct Counter {
    value: u64,
    published: SnapshotWriter<u64>,
}

#[bombay::actor]
impl Counter {
    fn increment(&mut self, by: u64, reply: ReplyHandle<u64>) -> Vec<Answer> {
        self.value += by;
        vec![self.published.stage(self.value), reply.stage(self.value)]
    }
}

# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let Snapshot { writer, reader } = Snapshot::new(0);
let mut app = App::begin().open().await?;
let counter = app.actor(Counter { value: 0, published: writer }).await?;
let app = app.ready().await?;
counter.increment(2).await?;
assert_eq!(*reader.load(), 2);
app.shutdown().await?;
# Ok(())
# }
```

A restarted actor keeps the writer its registration held, and readers keep the
last published value while it restarts.

## Call outcomes

A generated client method returns a `LocalCallError` when no value arrived:

| Variant | What it proves |
| --- | --- |
| `Allocation` | No caller identity could be allocated; nothing was delivered |
| `Closed` | The actor no longer admits messages; nothing was delivered |
| `Full` | A pool that sheds on overload had no room in its mailbox, or a supervisor-group member was being replaced; nothing was delivered |
| `Refused(AdmissionRejection)` | A FIFO pool refused the call; no worker received it |
| `Returned(QueuedReturnReason)` | A FIFO pool returned the queued call; no worker received it |
| `KeyedRefused(KeyedAdmissionRejection)` | A keyed pool refused the call; no worker received it |
| `KeyedReturned(KeyedQueuedReturnReason)` | A keyed pool returned the queued call; no worker received it |
| `BatchRefused(BatcherRejection)` | A batching pool could not hold the call; no worker received it |
| `Throttled { retry_after }` | The call's partition used its rate; nothing was delivered |
| `RatePartitionsExhausted` | The rate limiter tracks no further partition; nothing was delivered |
| `StashFull` | The actor's stash of held calls is full; the method never ran |
| `Unread` | The actor retired with the call unread in its mailbox; the method never ran |
| `Unanswered` | Nothing about execution |

`Unanswered` means the actor received the call and ended it without a value,
for instance by failing while running it. A method that panics answers its
call as `Unanswered` and stops its actor; later calls return `Closed`,
`stopped()` resolves, and `shutdown()` returns `Unclean`. A call still waiting
in the mailbox when its actor stops is answered `Unread`; a FIFO pool that
shuts down returns its queued calls as `Returned(PoolShutdown)`, and a keyed
pool returns its queued calls as `KeyedReturned(PoolShutdown)`.

`LocalCallError::is_overloaded()` is true when the actor shed the call under
load, so a later attempt can succeed: `Full`, `StashFull`, `Throttled`,
`RatePartitionsExhausted`, `BatchRefused`, `Refused(BacklogFull)`,
`KeyedRefused(RoleBacklogFull)`, `KeyedRefused(BindingCapacityExhausted)`, and
`Returned(DwellExceeded)` and `KeyedReturned(DwellExceeded)`.

A call has no deadline of its own. Wrap it in `bombay::time::timeout` when one
is needed; expiry proves nothing about whether the method ran. Dropping a call
future after delivery gives up only the answer; the actor keeps running.

### Attempts that never wait

A call waits for mailbox capacity. At an external boundary that must shed load
instead (a `Service`, an Axum route, an orchestrator), attempt the mailbox:

| Attempt | Takes | On refusal returns |
| --- | --- | --- |
| `calls::try_tell(&actor).method(..)` | a synchronous `-> ()` method's arguments | `LocalTrySendError<()>` |
| `calls::local(&actor).try_send(message)` | the actor's message | `LocalTrySendError<Message>` |
| `EndpointRef::try_send(message)` | the protocol's message | `LocalTrySendError<Message>` |

`Ok(())` proves mailbox admission only: a pool or a rate limit can still refuse
the call later, and a dormant virtual actor's activation can still fail, all
unreported.
`Full`, `Closed` and `Allocation` each prove the actor did not receive the
message, and `into_message()` returns it. Never attempt a mailbox inside an
actor method or a `Behavior` transition; emit `calls::cast(&actor)` there.

## Pools

`actor.workers(n)` registers `n` copies of a `Clone` method actor behind one
bounded FIFO queue, built on `bombay::pool::queue`. Each worker starts from a
clone of the registered state and keeps its own copy afterwards. A call waits
in the queue until a worker is free and runs on that worker alone.

```rust
use bombay::prelude::*;

#[derive(Clone)]
struct Search;
#[bombay::actor]
impl Search {
    fn matches(&self, document: String, needle: char) -> usize {
        document.matches(needle).count()
    }
}

# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let mut app = App::begin().open().await?;
let search = app.actor(Search.workers(4).backlog(16)).await?;
let app = app.ready().await?;
assert_eq!(search.matches("bombay behavior".to_owned(), 'b').await?, 3);
app.shutdown().await?;
# Ok(())
# }
```

- `.backlog(calls)` bounds the waiting calls and defaults to the application's
  mailbox capacity. A call the queue cannot hold fails with
  `LocalCallError::Refused(AdmissionRejection::BacklogFull)`.
- `.shed_on_full()` (`OverloadPolicy::Shed`, also on a keyed pool) fails a
  call the pool has no room for at once, instead of making its caller wait
  for the pool's mailbox. The call fails with `Refused(BacklogFull)` when
  every worker is busy and the backlog is full, with
  `KeyedRefused(RoleBacklogFull)` on a keyed pool, and with
  `LocalCallError::Full` when the pool's mailbox has no room. Each proves the
  method never ran. Unless `.backlog(calls)` says otherwise, one call may wait
  per worker. A worker whose call awaits outside its turn is busy until that
  call answers.
- `workers(0)` fails startup with `StartupError::NoWorkers`.
- Workers are supervised by default: a worker whose method panics answers that
  call as `Unanswered` (never replayed) and restarts from a clone of the
  registered state. `.restart_limit(maximum, window)` replaces the default
  `Pooled::DEFAULT_RESTART_LIMIT` (equal to
  `Supervised::DEFAULT_RESTART_LIMIT`). When a worker exhausts its limit, the
  pool stops (`PoolFailureReaction::StopPool`) and `stopped()` resolves.
- `.unsupervised()` opts out: a worker whose method panics retires and the
  remaining workers keep serving.
- A pool runs as two actors, its queue and the actor that settles call
  outcomes, so a shutdown report lists two rows for it.
- `calls::local(&pool).recipient()` is `None` for a pooled actor: its
  workers are reached only through the queue.

### Keyed pools

`actor.keyed_workers::<Key>(n)` registers `n` copies of a `Clone` method actor
behind per-worker bounded queues with generation-exact affinity for a bounded
keyspace, built on `bombay::pool::router`. Each key binds to one worker role
selected by hashing the key; repeated calls for that key queue on its bound
worker in order.

```rust
use core::num::NonZeroUsize;
use bombay::prelude::*;

#[derive(Clone, Default)]
struct Shard {
    count: u64,
}

#[bombay::actor]
impl Shard {
    fn bump(&mut self) -> u64 {
        self.count += 1;
        self.count
    }
}

# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let mut app = App::begin().open().await?;
let shards = app.actor(
        Shard::default()
            .keyed_workers::<String>(2)
            .bindings(NonZeroUsize::new(16).expect("non-zero")),
    ).await?;
let app = app.ready().await?;
let alice = shards.for_key("alice");
assert_eq!(alice.bump().await?, 1);
assert_eq!(alice.bump().await?, 2);
app.shutdown().await?;
# Ok(())
# }
```

- `KeyedPooled` is for bounded-keyspace shard affinity: `.bindings(capacity)`
  bounds retained key-to-worker bindings (default
  `KeyedPooled::DEFAULT_BINDING_CAPACITY = 1024`). A new key beyond it evicts
  the binding that has been idle longest. While every binding has work, it
  fails with
  `LocalCallError::KeyedRefused(KeyedAdmissionRejection::BindingCapacityExhausted)`.
  `.retention(KeyRetentionPolicy::RejectWhenFull)` never evicts and refuses
  every new key instead. An evicted key may bind to another worker later, so
  keep no state in a worker that a key must find again.
  For per-ID state, host an `#[mnesis::aggregate]`
  with `OpenApp::entity`; for explicit `rebalance` / `unbind` control, launch
  `bombay::pool::router::new(...)` directly via `RunningApp::launch`.
- `.backlog(calls)` bounds waiting calls in *each* worker role's queue
  (defaulting to the application's mailbox capacity; overflow fails with
  `LocalCallError::KeyedRefused(KeyedAdmissionRejection::RoleBacklogFull)`).
- Shards are supervised by default: a failed shard restarts from a clone of the
  registered state without replaying the panicked call, and exhausting the
  restart budget (`KeyedPooled::DEFAULT_RESTART_LIMIT`, or
  `.restart_limit(maximum, window)`) stops the pool
  (`PoolFailureReaction::StopPool`) so `stopped()` resolves. With
  `.unsupervised()`, a worker whose method panics retires and subsequent calls
  for keys routed to that shard fail with
  `LocalCallError::KeyedRefused(KeyedAdmissionRejection::RoleUnavailable)`
  (or `NoRecoverableWorkers` if no worker remains).
- `app.actor(..)` returns a cloneable
  `KeyedPoolRef<Actor, Key>`, and `for_key(key)` projects a standard
  `ActorRef<Actor>` whose `calls::local(&actor).recipient()` is `None`.
  Under `remote`, `.expose_keyed()` replaces `.expose()` and routes each call by
  its `#[bombay(route_key)]` parameter.

### Waiting limits, fairness, batches and rates

- `.max_queue_dwell(limit)`, on both kinds of pool, returns a call that waited
  longer than `limit` instead of running it. The wait counts from the caller's
  submission. The call fails with `Returned(DwellExceeded)` or
  `KeyedReturned(DwellExceeded)`, which proves its method never ran and is an
  overload. A zero limit is refused at start.
- `#[bombay(flow_key)]` on one parameter names the flow a call belongs to: a
  tenant, a session, a user. `#[bombay(flow_key = Self::tenant)]` on a method
  reads it from the method's one argument with an associated function of the
  same `impl`. All keys of one actor have one type. When some methods have no
  key, their calls share one flow of their own. A `#[bombay::actor(remote)]`
  actor that marks no other key names the flow of each method with a
  `CallContext` after its verified caller, a `PrincipalAid`. An actor with a
  message type of its own implements `FlowCalls` by hand.
- `.fair()` serves the callers of a `.workers(n)` pool round-robin by flow
  instead of in strict arrival order. Calls of one flow stay in order, and a
  busy flow delays another by at most one of its calls per turn. On a keyed
  pool, the keys that wait for one worker take turns by themselves.
- `.batch_workers(limits)` hands a worker several calls of one method at once.
  The method is marked `#[bombay(batch)]` and takes
  `Batch<Partition, BatchedCall<Request, Output>>`; its client method still
  takes one `Request` and returns that request's own `Output`.
- `.rate_limited(policy)`, on a single, supervised, pooled or keyed actor,
  admits each flow's calls at a bounded rate and refuses the rest at once.
- `.fair_by(flow)` and `.rate_limited_by(policy, partition)` take a function of
  the call message instead of the flow that the actor names.

```rust
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bombay::Batch;
use bombay::prelude::*;

struct Row {
    tenant: u64,
    cents: u64,
}

/// Every worker writes to the same store.
#[derive(Clone, Default)]
struct Ledger {
    committed: Arc<AtomicU64>,
}

impl Ledger {
    /// Stands in for one external write of a whole batch.
    async fn commit(&self, cents: u64) -> u64 {
        bombay::yield_now().await;
        self.committed.fetch_add(cents, Ordering::AcqRel) + cents
    }
}

#[bombay::actor]
impl Ledger {
    fn tenant(row: &Row) -> u64 {
        row.tenant
    }

    #[bombay(batch = Self::tenant)]
    async fn append(&self, batch: Batch<u64, BatchedCall<Row, u64>>) {
        let cents = batch.items.iter().map(|call| call.request().cents).sum();
        let committed = self.commit(cents).await;
        for call in batch.items {
            call.reply(committed);
        }
    }
}

# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let mut app = App::begin().open().await?;
let ledger = app.actor(Ledger::default().workers(2).batch_workers(BatchLimits::standard())).await?;
let app = app.ready().await?;
assert_eq!(ledger.append(Row { tenant: 7, cents: 5 }).await?, 5);
assert_eq!(ledger.append(Row { tenant: 7, cents: 2 }).await?, 7);
app.shutdown().await?;
# Ok(())
# }
```

A call whose partition has no batch running starts one at once, or after
`BatchLimits::linger`. Calls that arrive meanwhile form that partition's next
batch, and batches of different partitions run in parallel. Write plain
`#[bombay(batch)]` when `Partition` is `()`. `BatchLimits::standard()` holds 64
calls per batch, 1,024 waiting calls per partition and 1,024 partitions; a call
beyond them fails with `BatchRefused`. A `BatchedCall` dropped without
`reply(..)` answers its caller as `Unanswered`. An `async fn(&self, batch)` runs
on a clone of its worker, and that worker and the batch's partition stay busy
until it returns. A synchronous batch method takes `&self` or `&mut self`.

```rust
use core::num::NonZeroU32;
use core::time::Duration;

use bombay::prelude::*;

#[derive(Clone, Default)]
struct Search {
    served: u64,
}

#[bombay::actor]
impl Search {
    fn find(&mut self, #[bombay(flow_key)] tenant: String, query: String) -> String {
        self.served += 1;
        format!("{}: {tenant} looked for {query}", self.served)
    }
}

# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
// Tenants take turns, however many calls one of them has waiting.
let mut app = App::begin().open().await?;
let search = app.actor(Search::default().workers(1).fair()).await?;
let app = app.ready().await?;
let found = search.find("acme".to_owned(), "rust".to_owned()).await?;
assert_eq!(found, "1: acme looked for rust");
app.shutdown().await?;

// Each tenant has a rate of its own.
let one_an_hour = RatePolicy::new(NonZeroU32::MIN, Duration::from_secs(3_600))?;
let mut app = App::begin().open().await?;
let search = app.actor(Search::default().rate_limited(one_an_hour)).await?;
let app = app.ready().await?;
search.find("acme".to_owned(), "rust".to_owned()).await?;
let refused = search.find("acme".to_owned(), "nix".to_owned()).await;
assert!(matches!(refused, Err(LocalCallError::Throttled { .. })));
let other = search.find("globex".to_owned(), "nix".to_owned()).await?;
assert_eq!(other, "2: globex looked for nix");
app.shutdown().await?;
# Ok(())
# }
```

`RatePolicy::new(burst, replenish_one_every)` admits `burst` calls at once and
one more every interval, for at most 65,536 partitions unless
`.with_max_partitions(..)` says otherwise. The limiter is one more actor in the
shutdown report. To limit every call of an actor together, name one partition:
`.rate_limited_by(policy, |_call| ())`.

### Single-flight circuit breakers

`OpenApp::circuit_breaker(BreakerHosting::new(threshold, reset_after)?)` hosts a
single-flight `CircuitBreaker` actor (`BreakerHostingError` rejects zero
durations and durations above `MAX_BREAKER_DURATION`) and returns a cloneable
`BreakerRef` for actors or routes to guard an unstable external dependency:

- `breaker.admit().await` acquires a `BreakerPermit` (`permit.attempt()`) or
  returns `BreakerAdmitError::Rejected(BreakerRejection)` (`Busy`, `Open` or
  `Exhausted`) or `BreakerAdmitError::Stopped`. Dropping the `admit()` future
  before it resolves cancels a still-queued request on a best-effort basis
  without counting a failure when the high-priority completion lane has
  capacity, or immediately releases an already-granted lease via `Failed`
  (`attempt_lease` remains the backstop under high-lane saturation).
- `permit.try_succeeded()`, `permit.try_failed()`, `permit.succeeded()` and
  `permit.failed()` consume the permit to queue the outcome on the high-priority
  completion lane without waiting (`try_*` returns
  `Result<(), BreakerTrySendError>`, returning the still-active permit inside
  `BreakerTrySendError::MailboxFull(permit)` so callers can fall back to
  `report_*`; `succeeded` and `failed` return `Result<(), BreakerSendError>`,
  leaving `attempt_lease` as backstop on `MailboxFull`).
  `permit.report_succeeded().await` and `permit.report_failed().await` deliver
  the outcome and return the authoritative `BreakerCompletion` (`Closed`,
  `FailureRecorded { attempt, consecutive_failures }` or `Opened`), or
  `BreakerReportError` (`Stopped` or `StaleAttempt`).
- Dropping a `BreakerPermit` without reporting immediately sends `Failed` on the
  high-priority completion lane so early `?` returns and cancelled futures free
  the breaker at once; `attempt_lease` (30 s by default, or
  `BreakerHosting::with_attempt_lease(lease)?`) remains the backstop if a caller
  stalls without dropping its permit.

```rust
use core::num::NonZeroU32;
use core::time::Duration;

use bombay::prelude::*;

# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let reset_after = Duration::from_secs(30);
let mut app = App::begin().open().await?;
let breaker = app
    .circuit_breaker(BreakerHosting::new(NonZeroU32::MIN, reset_after)?)
    .await?;
let app = app.ready().await?;

let permit = breaker.admit().await?;
let attempt = permit.attempt();
// The guarded call failed, and one failure is this breaker's threshold.
assert_eq!(
    permit.report_failed().await?,
    BreakerCompletion::Opened { attempt }
);
assert!(matches!(
    breaker.admit().await,
    Err(BreakerAdmitError::Rejected(BreakerRejection::Open { .. }))
));

let tree: SupervisionTreeSnapshot = app.supervision_tree();
assert_eq!(
    tree.nodes[0].kind,
    ActorNodeKind::CircuitBreaker { threshold: 1, reset_after }
);
app.shutdown().await?;
# Ok(())
# }
```

The breaker is one root actor of the application: it retires with the others,
has its row in the `ShutdownReport`, and appears in the
[supervision tree](#inspecting-a-running-application) as
`ActorNodeKind::CircuitBreaker { threshold, reset_after }`.

## Supervision

`actor.supervise()` registers a `Clone` method actor under a one-for-one
supervisor built on `bombay::supervisor::roster`. When a method panics, the
supervisor starts a replacement from a clone of the registered state, and the
same `ActorRef` reaches it.

```rust
use bombay::prelude::*;

#[derive(Clone, Default)]
struct Ledger {
    total: i64,
}

#[bombay::actor]
impl Ledger {
    fn deposit(&mut self, amount: i64) -> i64 {
        assert!(amount >= 0, "a deposit is never negative");
        self.total += amount;
        self.total
    }

    const fn total(&self) -> i64 {
        self.total
    }
}

# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let mut app = App::begin().open().await?;
let ledger = app.actor(Ledger::default().supervise()).await?;
let app = app.ready().await?;
assert_eq!(ledger.deposit(5).await?, 5);
assert!(matches!(ledger.deposit(-1).await, Err(LocalCallError::Unanswered)));
// A call that arrives before the replacement is ready fails too. Retry only
// the read: an unanswered deposit may have run.
let total = loop {
    match ledger.total().await {
        Ok(total) => break total,
        Err(_restarting) => bombay::yield_now().await,
    }
};
assert_eq!(total, 0);
assert_eq!(ledger.deposit(1).await?, 1);
let report = app.shutdown_with_report().await?;
assert_eq!(report.actors().len(), 1);
let failures = report.assessment().failures();
assert_eq!(failures, bombay::ActorFailureAssessment::FailuresFound);
# Ok(())
# }
```

- The default limit is three restarts within five seconds
  (`Supervised::DEFAULT_RESTART_LIMIT`); `.restart_limit(maximum, window)`
  replaces it. When restarts exceed the limit, the supervisor stops and
  `stopped()` resolves.
- A recovered failure stays in the report as `FailuresFound`, so `shutdown()`
  returns `Unclean` after one; `shutdown_with_report()` returns the report.
- `StartupError::Stopped` reports a supervisor that stopped before its actor
  was ready.
- A `DynamicSupervisorRef`'s `start_ready(key, child)` and
  `replace_ready(key, child)` wait until the child is ready. A child that
  fails initialization or exits first returns
  `DynamicSupervisorError::StoppedBeforeReady { key, cancel, cause }`:
  `cancel` is the `CancelAuthority` issued when the change was accepted, and
  `cause` a `ChildNotReady` (`CreationRejected`, `Uncreated`, `ProxyRefused`,
  `Ended`, `Crashed`, `Interrupted`, `Cancelled` or `Retired`), or `None` when
  more children changed at once than the supervisor remembers for its callers.

## Periodic actors

`actor.every(interval, tick)` registers a `Clone` method actor as a
`PeriodicActor`: the runtime runs `tick` every `interval`, between the actor's
calls and never concurrently with one. `tick` is a function or closure over
`&mut Actor` returning `()`, an `Answer` or an `ActorAnswer<Actor>`; define it
outside the `#[bombay::actor]` impl, where every `&mut self` method becomes a
call.

```rust
use core::time::Duration;
use bombay::prelude::*;

#[derive(Clone, Default)]
struct Heartbeat {
    beats: u64,
}

#[bombay::actor]
impl Heartbeat {
    const fn beats(&self) -> u64 {
        self.beats
    }
}

impl Heartbeat {
    fn beat(&mut self) -> Answer {
        self.beats += 1;
        Answer::deferred()
    }
}

# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let periodic = Heartbeat::default().every(Duration::from_millis(1), Heartbeat::beat);
let mut app = App::begin().open().await?;
let heartbeat = app.actor(periodic).await?;
let app = app.ready().await?;
while heartbeat.beats().await? < 2 {
    bombay::time::sleep(Duration::from_millis(1)).await;
}
app.shutdown().await?;
# Ok(())
# }
```

- A tick returns `Answer::deferred()` when it has nothing to run, or
  `Answer::effect(future)` for async work; an effect longer than `interval`
  delays the next tick until it ends.
- `.immediately()` (`InitialTick::Immediate`) folds the first tick while the
  actor initializes, and again after every supervisor restart; the default
  waits one `interval`. The tick's whole answer, every `Answer::then` step
  included, runs before the actor reads its first call. An `.unsupervised()`
  actor also holds `OpenApp::actor` until that answer ended, and a first tick that
  panics fails the start. A supervised one starts once its supervisor bound
  it, and a first tick that panics there is restarted within the restart
  limit.
- Periodic actors are supervised by default: a method or tick that panics
  restarts the actor and its timer from a clone of the registered state, under
  `PeriodicActor::DEFAULT_RESTART_LIMIT` or `.restart_limit(maximum, window)`.
  `.unsupervised()` lets it stop instead.

## Supervisor groups

`OpenApp::supervisor(group)` registers several actors under one supervisor that
restarts them together. `SupervisorGroup::one_for_one()`, `::one_for_all()`
and `::rest_for_one()` begin a group under that `SupervisionStrategy`; a group
is registered once it has at least one member.

| Member call | How the member is built, on the first start and on every restart |
| --- | --- |
| `.actor(member)` | From a clone of `member` |
| `.actor_factory(factory)` | By `factory()` |
| `.actor_with(build)` | By `build(&group)`, where `group.actor::<Peer, _>()` is the `ActorRef` of a member of the same group |

A member is a method actor or a periodic actor (`actor.every(interval, tick)`).
`supervisor` returns a `SupervisorGroupRef`, whose `actor::<Member, _>()` gives
the `ActorRef` of a member. It stays valid across restarts. While a member is
built, `group.actor::<Peer, _>()` names any
member of the finished group: one declared earlier, one declared later, or one
that refers back to the member being built.

```rust
use bombay::prelude::*;

#[derive(Clone, Default)]
struct Inventory {
    held: u64,
}

#[bombay::actor]
impl Inventory {
    fn add(&mut self, amount: u64) -> u64 {
        self.held += amount;
        self.held
    }

    const fn held(&self) -> u64 {
        self.held
    }
}

#[derive(Clone)]
struct Orders {
    inventory: ActorRef<Inventory>,
}

#[bombay::actor]
impl Orders {
    /// `None` while the inventory has no ready worker.
    async fn available(&self) -> Option<u64> {
        self.inventory.held().await.ok()
    }

    fn reject(&mut self, order: u64) -> u64 {
        panic!("order {order} is malformed");
    }
}

# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let group = SupervisorGroup::rest_for_one()
    .actor(Inventory::default())
    .actor_with(|group| Orders {
        inventory: group.actor::<Inventory, _>(),
    });
let mut app = App::begin().open().await?;
let group = app.supervisor(group).await?;
let inventory = group.actor::<Inventory, _>();
let orders = group.actor::<Orders, _>();
let app = app.ready().await?;
assert_eq!(inventory.add(4).await?, 4);
assert!(matches!(orders.reject(9).await, Err(LocalCallError::Unanswered)));
// `Orders` is replaced. `Inventory`, declared before it, kept its state.
let available = loop {
    match orders.available().await {
        Ok(Some(held)) => break held,
        Ok(None) | Err(_) => bombay::yield_now().await,
    }
};
assert_eq!(available, 4);
let report = app.shutdown_with_report().await?;
assert_eq!(report.actors().len(), 1);
# Ok(())
# }
```

- Members start and recover one at a time in declaration order, so an earlier
  member is ready before the next member begins starting. `one_for_one`
  replaces only the member that stopped, `one_for_all` every member, and
  `rest_for_one` the member that stopped and every member declared after it.
  Members declared before it keep running, with their state.
- `supervisor` returns once every member has a ready worker. A call a member
  did not answer ends as `LocalCallError::Unanswered`. A call or a one-way
  `calls::local(&member).send(..)` that arrives while the member has no ready
  replacement fails with `LocalCallError::Full`, and a `try_` attempt with
  `LocalTrySendError::Full`: the member did not receive it, and a later
  attempt can succeed.
- The default limit is three recoveries within five seconds;
  `.restart_limit(max_restarts, window)` replaces it (`one_for_one` and
  `one_for_all` admit `max_restarts` recoveries; `rest_for_one` scales its
  replacement budget by the group's member count, admitting at least
  `max_restarts` full-cascade recoveries from the first member and at most
  `max_restarts * size` tail replacements). When restarts exceed the limit the
  whole group stops (`ActorNodeStatus::StoppedFailed`) and `stopped()`
  resolves. The limit is checked once the replacements are built, so a factory
  or `actor_with` closure also runs for the replacement the limit refuses; that
  member is dropped without starting.
- A periodic member is restarted by its group: its own `.restart_limit(..)`
  and `.unsupervised()` do not apply there. Each periodic member keeps its own
  timer, and restarting a member starts over that member's timer only.
- The shutdown report holds one `RetiredActor` row for the whole group, and
  `calls::local(&member).recipient()` is `None`.

### Two actors that call each other

`OpenApp::actor_cyclic(first, second)` starts two actors of which each is built
from the reference of the other. They form a group with the `one_for_one`
strategy, so a restarted one is built again from the same reference.

```rust
use bombay::prelude::*;

struct Kitchen {
    counter: ActorRef<Service>,
}

#[bombay::actor]
impl Kitchen {
    fn cook(&mut self) -> ActorAnswer<Self> {
        let counter = self.counter.clone();
        Answer::then(async move { counter.serve().await }, |_kitchen: &mut Self, _served| {})
    }
}

struct Service {
    kitchen: ActorRef<Kitchen>,
    served: u64,
}

#[bombay::actor]
impl Service {
    /// The kitchen this service would send its orders to.
    fn kitchen(&self) -> ActorRef<Kitchen> {
        self.kitchen.clone()
    }

    fn serve(&mut self) -> u64 {
        self.served += 1;
        self.served
    }
}

# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let mut app = App::begin().open().await?;
let CyclicActors { first: kitchen, second: service } = app
    .actor_cyclic(
        |counter| Kitchen { counter },
        |kitchen| Service { kitchen, served: 0 },
    )
    .await?;
let app = app.ready().await?;
kitchen.cook().await?;
service.kitchen().await?.cook().await?;
assert_eq!(service.serve().await?, 3);
app.shutdown().await?;
# Ok(())
# }
```

## Publish and subscribe in one process

`OpenApp::pubsub` hosts a hub that offers each value published on a topic to every
current subscriber of that topic. It replaces a subscriber list kept by hand
inside an actor. An application hosts one hub per pair of topic and value
types.

```rust
use core::num::NonZeroUsize;

use bombay::prelude::*;

# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let mut app = App::begin().open().await?;
let hub = app.pubsub(PubSubHosting::<&'static str, u32>::default()).await?;
let app = app.ready().await?;
let buffer = NonZeroUsize::new(16).expect("non-zero");
let mut readings = hub.subscribe("readings", buffer).await?;
let _offered = hub.publish("readings", 21).await?;
let received = readings.recv().await.expect("the hub is running");
assert_eq!((received.topic, received.ordinal.get(), received.value), ("readings", 1, 21));
assert_eq!(hub.publish("nobody", 1).await?, bombay::Published::NoSubscribers);
app.shutdown().await?;
# Ok(())
# }
```

- A publisher never waits for a subscriber. `Published::Offered` says how many
  subscribers the value was offered to, not that they received it.
- `subscribe(topic, buffer)` bounds what may wait for this subscriber. A value
  its full buffer refuses is missed, and `Publication::ordinal` then skips a
  number. After eight refusals in a row the standard hub evicts the subscriber;
  `PubSubLimits::slow_subscriber` chooses `SlowSubscriber::Skip` or another
  count.
- `recv()` returns `None` once the hub stopped or evicted the subscriber.
  Dropping the `PubSubSubscription` unsubscribes.
- `PubSubHosting::new(PubSubLimits { .. })` bounds the topics and the
  subscribers per topic, 1,024 each by default.
- Values live in memory only. Publish committed events to other nodes with
  [`TopicProducer`](#publishing-committed-events), and run work that must not be
  lost as [jobs](#job-queues).

## Inspecting a running application

`app.supervision_tree()` returns a `SupervisionTreeSnapshot`: what the application runs
and what its supervisors and pools counted so far. It reads counters and
mailbox occupancy directly and sends no message to any actor.
`app.supervision_tree_reader()` (on both `OpenApp` and `RunningApp`) returns a
cloneable, lock-free `SupervisionTreeReader` whose `.read()` stays current across
actors, group members, families and followers registered later, reports
`ApplicationStopState::StopRequested` once a `StopHandle` stops the application, and
returns an empty `StopRequested` snapshot once the application shuts down or rolls
back, so a `PeriodicActor` watchdog or local diagnostic endpoint can inspect the tree
after `run_until_shutdown_signal` or `serve` consumes `RunningApp`.

| `SupervisionTreeSnapshot` field | Holds |
| --- | --- |
| `stop_state` | `ApplicationStopState::Active`, or `StopRequested` once a `StopHandle` or a signal requested the stop |
| `nodes` | One `ActorNodeSnapshot` per started root actor, in start order: one per registration and launched behavior, for a pool a second one of kind `OutcomeSettler`, and one more for a rate limit (`RateLimiter`) or a batching pool (`Batcher`) |
| `families` | One `EntityFamilySnapshot` per virtual-actor family, hosted aggregate and durable state, in start order |
| `followers` | With `durable`, one `FollowerSnapshot { name, end }` per projection, sink, saga, job queue and other follower of the store, in start order. `end` is `None` while it follows, and otherwise a `FollowerEndKind`: `StopRequested`, `Superseded`, `StoreFault`, `ReadSide` or `Panicked` |

| `ActorNodeSnapshot` field | Holds |
| --- | --- |
| `name`, `address` | The registered actor type (for a group, its member types) and the root actor's address |
| `kind` | An `ActorNodeKind`: `Singleton`, `Supervised`, `Periodic`, `TopicSubscriber`, `SupervisorGroup`, `Pool`, `KeyedPool`, `DynamicSupervisor`, `OutcomeSettler`, `RateLimiter`, `Batcher`, `CircuitBreaker` or `Launched`, with the limits it was configured with |
| `status` | An `ActorNodeStatus`: `Running`, `Retired`, `StoppedNormal`, `StoppedFailed` or `StoppedCancelled` |
| `mailbox` | The root actor's `MailboxSnapshot { depth, capacity, messages_processed }`; `None` once it no longer admits |
| `restarts` | Replacement workers that became ready, for supervisors and pools |
| `failures` | For a supervisor, the worker failures it observed (including a failure that exhausted the restart limit); for a pool, the worker roles it permanently gave up on |
| `unavailable_rejections` | Messages that arrived while a supervised actor or group member had no ready worker |
| `active_children` | Children a dynamic supervisor runs now |
| `pool_rejected`, `pool_returned` | Calls a pool refused because its queue rejected them or its mailbox was full, and calls it returned unrun after admitting them |
| `members` | For a group, one `GroupMemberSnapshot` per member in declaration order: `role_index`, `name`, `address`, `status`, `restarts`, `failures`, `unavailable_rejections` and `proxy_mailbox` |

An `EntityFamilySnapshot` holds the hosted type's `name`, its
`EntityFamilyKind` (`VirtualActors`, `DurableAggregate` or `DurableState`),
`active_residents`, `activations`, `hydration_failures`, `launch_failures`,
`capacity_refusals`, `evicted_idle`, `forced_retirements` and
`peak_hydrations`.

```rust
use bombay::prelude::*;

#[derive(Clone, Default)]
struct Meter {
    reading: u64,
}

#[bombay::actor]
impl Meter {
    fn advance(&mut self) -> u64 {
        self.reading += 1;
        self.reading
    }
}

# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let mut app = App::begin().open().await?;
let meter = app.actor(Meter::default().supervise()).await?;
let app = app.ready().await?;
assert_eq!(meter.advance().await?, 1);

let tree = app.supervision_tree();
assert_eq!(tree.stop_state, ApplicationStopState::Active);
let [node] = tree.nodes.as_slice() else {
    return Err("one registration is one node".into());
};
assert_eq!(node.name, core::any::type_name::<Meter>());
assert_eq!(node.status, ActorNodeStatus::Running);
assert_eq!(node.restarts, 0);
assert!(matches!(node.kind, ActorNodeKind::Supervised { max_restarts: 3, .. }));
app.shutdown().await?;
# Ok(())
# }
```

- Each value is read on its own while the application runs, so two fields of
  one snapshot can describe slightly different moments. `depth` is an estimate
  bounded by `capacity`. A supervisor's own `restarts`, `failures` and
  `unavailable_rejections` are never behind the same counts of its members in
  one snapshot.
- A supervisor records an event after the turn that published it, so a counter
  can trail the call that caused it.
- A supervisor that stopped because its restart limit refused a restart
  reports `StoppedFailed` and counts the failure that exhausted the limit;
  the failed member also reports `StoppedFailed`, while healthy siblings that
  stopped with the group report `StoppedNormal`.
- `pool_rejected` also counts a `try_` attempt refused because the pool's
  mailbox was full.
- With `remote` or `durable`, every snapshot type implements
  `serde::Serialize` and `serde::Deserialize`.
- Internal durable custodians (`StateTable`, `Projection`, `TableProjection`,
  `ProjectionSink`, `Saga` cursors, job queues and durable state) run outside `nodes` (surfacing any
  custodian fault in `ShutdownReport::internal_failures()`); poll
  `ProjectionRef`, `SinkRef` and `SagaRef` for live projection/saga status,
  watermarks and failure causes.

## Raw behaviors

An `impl` that defines `receive`, or whose attribute names an uninhabited
`message`, is a raw behavior. `#[bombay::actor]` reads the message type, and
an optional sender, from `receive`, and passes the arguments `sends`,
`births`, `error` and `creation_settlements` to the attribute of
`bombay::behavior`. A raw behavior registers as `actor.stop_on_shutdown()` or
`actor.finalize_on_shutdown(..)`, or starts through `OpenApp::launch` or
`RunningApp::launch` without claiming its actor type. A launched behavior needs
`.stop_on_shutdown()` or `.finalize_on_shutdown(..)` in its stack to accept the
application's shutdown.

```rust
use bombay::behavior::InterpreterRequests;
use bombay::prelude::*;

struct Double {
    value: u32,
    reply: Reply<u32>,
}

struct Doubler;
#[bombay::actor(sends = InterpreterRequests<ReplyToCaller<u32>>)]
impl Doubler {
    fn receive(&mut self, request: Double) -> BehaviorActed<Self> {
        let answer = request.reply.respond(request.value * 2);
        Ok(Actions::send(InterpreterRequests::one(answer)))
    }
}

# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
let mut app = App::begin().open().await?;
let registered = app.actor(Doubler.stop_on_shutdown()).await?;
let mut app = app.ready().await?;
assert_eq!(registered.call(|reply| Double { value: 21, reply }).await?, 42);
let launched = app.launch(Doubler.stop_on_shutdown()).await?;
let doubled = app
    .call_to(&launched.established_recipient(), |reply| Double { value: 4, reply })
    .await
    .expect("the launched behavior answers");
assert_eq!(doubled, 8);
let report = app.shutdown_with_report().await?;
assert_eq!(report.actors().len(), 2);
let retirement = report.assessment().retirement();
assert_eq!(retirement, bombay::RetirementAssessment::Established);
# Ok(())
# }
```

- The `ActorRef` of a raw behavior is its `LocalClient`, with
  `send(message)`, `call(build)` and `recipient()`.
- `launch` returns `ActorEndpoint<Protocol>`, the launched actor's only
  handle, with `established_recipient()`, `address()`, `termination()`,
  `send_from(from, message)` and `call(from, build)`. The actor retires with
  the application, before every actor started earlier. A failed launch returns
  `LaunchError` and the application keeps running.
- `external::<P>()` returns an `ExternalActor<P>` with a fresh address. Its
  `recipient()` serves as the reply or customer address of a raw protocol;
  `send(&target, message)` and `try_send(&recipient, message)` deliver from
  that address; `receive()` reads; `close_admission()` or a drop stops it.
- `call_to` accepts an `EstablishedRecipient<P>` and returns `Result<Value, CallError<ApplicationCallRefusal<..>>>`. The responder
  answers by emitting `reply.respond(value)` or `reply.decline()`. A `Reply`
  that is dropped or kept unanswered never wakes the caller. `CallReply`, which
  generated method calls carry, answers `Unanswered` when dropped and `Unread`
  when its actor retires without reading it. `LocalClient::call_method`
  delivers a call built around a `CallReply`.
- `ActorExt` (in the prelude) wraps a behavior with a reusable policy:
  `with_stash`, `with_one_shot`, `with_periodic`, `with_deadline`,
  `with_receive_timeout`, `observe_termination`, `stop_on_shutdown` and
  `finalize_on_shutdown`. Each returns a named wrapper type, so call order is
  part of the type.
- `behavior.with_interpreter(factory)`, called last on the complete stack,
  names the factory of the interpreters that run the behavior's external
  requests. The result registers under the wrapped actor type or launches.
- The Behavior Actors templates are re-exported as `bombay::{composition,
  diagnostic, discovery, lifecycle, operations, persistence, pool, proxy,
  routing, supervisor, timing, worker, workflow}`.

## Aggregates (`durable`)

An `#[mnesis::aggregate]` type registers on an application that has a store:

```rust
# #[cfg(feature = "durable")]
# mod durable_example {
# use bombay_durable_drivers::memory as mnesis_inmemory;
use core::convert::Infallible;

use bombay::prelude::*;
use mnesis::{AggregateState, DomainEvent, Events, Handle};
use mnesis_inmemory::InMemoryStore;
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize, DomainEvent)]
enum Movement {
    Deposited(u64),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Balance(u64);

impl AggregateState for Balance {
    type Event = Movement;

    fn initial() -> Self {
        Self(0)
    }

    fn apply(self, Movement::Deposited(amount): &Movement) -> Self {
        Self(self.0 + amount)
    }
}

#[mnesis::aggregate(state = Balance, error = Infallible, id = String)]
struct Account;

struct Deposit(u64);

impl Handle<Deposit> for Account {
    fn handle(_: &Balance, Deposit(amount): Deposit) -> Result<Option<Events<Movement>>, Infallible> {
        Ok(Some(Events::new(Movement::Deposited(amount))))
    }
}

# pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
let mut app = App::begin().store(InMemoryStore::new()).open().await?;
let accounts = app.entity(Account).await?;
let app = app.ready().await?;
let alice = accounts.get("alice");
assert_eq!(alice.handle(Deposit(5)).await?, Decision::Changed(Balance(5)));
assert_eq!(alice.handle(Deposit(2)).await?, Decision::Changed(Balance(7)));
app.shutdown().await?;
# Ok(())
# }
# }
# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
# #[cfg(feature = "durable")]
# durable_example::run().await?;
# Ok(())
# }
```

`.store(store)` accepts a `PolicyInbox` backend (`mnesis_inmemory::InMemoryStore`,
`mnesis_fjall::FjallStore`), a `mnesis_store::Store` of one, or a
`bombay::durable::StoreConfig` that chooses the codec (`JsonCodec` by default),
a shared namespace, or assigned authority. Hosting an aggregate without
`.store` does not compile. `mnesis-fjall` implements the traits a store needs
here under its `snapshot` and `projection` features, so enable both.

Each ID is one actor that rehydrates from the store on its first command.
Commands to one ID run one at a time, in arrival order; different IDs run
concurrently. `Entities<A>`, `EntityRef<A>` and
`EntityError<A>` name only the aggregate, never its backend, codec, authority or
snapshot policy, so an actor or a library crate can hold one without naming the
store. `EntityRef` (in the prelude):

- `handle(command)` runs any `Handle<Cmd>` of the aggregate under a fresh
  command identity and returns `Decision::Changed(state)`, `NoOp(state)` or
  `Rejected(error)`. A rejection writes nothing.
- `EntityError::Uncertain { command, cause }` reports a write whose outcome is
  unknown; it is never reported as a failure. `recover(command, &[])` reads
  back the recorded answer of a `handle` call, or `None` when no record was
  seen. `EntityError::NotApplied` is the opposite proof: the store did nothing,
  for a passing cause, and the same call may be repeated.
- `handle_job(attempt.delivery(), command)` applies a [job](#job-queues) at most
  once, and `recover_job` reads back its recorded answer.
- `state()` reads the current state without writing. `version()` reads the
  current stream version, without replaying events when the entity is cold, and
  `read()` returns both from one turn as `VersionedState { state, version }`.
- `read_only()` returns a `ReadOnlyEntityRef` (`Entities::read_only` a
  `ReadOnlyEntities`) that keeps only these reads and `hosting_epoch()`. Any
  command or lifecycle call on it does not compile.
- `issue_command_id`, `handle_with_id`, `recover` and `advance_window` expose
  command identities: a retry with the same identity and bytes returns the
  recorded answer instead of running again.
- `passivate()` and `retire()` retire the ID's actor; its next command
  rehydrates a fresh one.
- A store, codec or authority cause inside `EntityError<A>` is a `SharedError`,
  which keeps the original value: `cause.downcast_ref::<FjallError>()` returns it.

Every durable error separates what is proven from what is not. A store adapter
classes each failure as an `ErrorProvenance`: `NotApplied` proves that nothing
changed and that the same call may be repeated, `Store` claims neither. The
first becomes the `NotApplied` variant of the call's error. A write that failed
the other way is `Uncertain`. `StoreConfig::fault_escalation(policy)` decides
what a storage fault does beyond that error:
`StoreFaultEscalation::ReturnErrorOnly` (the default) returns it to the caller,
and `FailClosedShutdown` also stops the application and makes its shutdown
unclean. A rejection, a version conflict and a `NotApplied` call never escalate.
A state table, a job queue and a durable state can each override the policy
with `.fault_escalation(policy)`.

A store written by Bombay 0.27 (`MnesisOutbox` / `MnesisReminders`) is not
migrated to 0.28 (`JobQueue` / `ClusterSharded`), so start 0.28 on a new store;
within 0.28+, each `DurableState` (`SCHEMA_VERSION`), `JobQueue` record, and
`__bombay_shard_meta` layout row validates its own stored version when read.

Aggregates that share one store with dedicated streams share one key space, so
their IDs must not collide. `Hosted` (in the prelude) gives one aggregate its
own family on the shared store, `app.entity(Account.family(name))`, and also offers
`namespace`, `capacity` and `directory` overrides. The
[durable Entity example](../examples/durable-entity/src/main.rs) hosts one
aggregate over `mnesis-fjall`.

`bombay::entity` keeps the identity, directory and lifecycle primitives
(`EntityId`, `DirectoryConfig`, `LocalDirectory`, `EntityRuntime`, ...) that
aggregate hosting is built on.

### Projections

A `Projector` folds the store's log into a read model. `OpenApp::projection` hosts
one beside the aggregates that write the log:

```rust
# #[cfg(feature = "durable")]
# mod projection_example {
# use bombay_durable_drivers::memory as mnesis_inmemory;
use core::convert::Infallible;

use bombay::ports::identity::ProtocolName;
use bombay::prelude::*;
use mnesis::DomainEvent;
use mnesis_inmemory::InMemoryStore;
use mnesis_store::projection::Projector;
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize, DomainEvent)]
enum Movement {
    Deposited(u64),
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
struct Turnover {
    deposited: u64,
}

struct TurnoverProjector;

impl Projector for TurnoverProjector {
    type Event = Movement;
    type State = Turnover;
    type Error = Infallible;

    fn initial(&self) -> Turnover {
        Turnover::default()
    }

    fn apply(&self, state: Turnover, Movement::Deposited(amount): &Movement) -> Result<Turnover, Infallible> {
        Ok(Turnover { deposited: state.deposited + amount })
    }
}

# pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
let name = ProtocolName::try_from(Box::<str>::from("turnover")).expect("a valid name");
let turnover = ProjectionHosting::new(name, ProjectionOwner::SingleProcess, TurnoverProjector);
let mut app = App::begin().store(InMemoryStore::new()).open().await?;
let turnover = app.projection(turnover).await?;
let app = app.ready().await?;
assert_eq!(turnover.status(), ProjectionStatus::Live);
assert_eq!(turnover.state().deposited, 0);
app.shutdown().await?;
# Ok(())
# }
# }
# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
# #[cfg(feature = "durable")]
# projection_example::run().await?;
# Ok(())
# }
```

- Startup folds the whole backlog and checkpoints it before the next
  registration starts, then follows new commits until shutdown.
- The checkpoint name and owner are durable. Give each replica that follows the
  store on its own a stable `ProjectionOwner::Replica`.
- `from_families` and `from_namespaces` narrow the streams read. Each filter has
  its own checkpoint.
- `max_state_bytes(limit)` bounds the serialized byte size of the checkpointed
  in-memory state. During startup hydration or catch-up (including when an
  existing stored checkpoint exceeds a newly tightened `limit`), exceeding
  `limit` fails `OpenApp::projection` (`StartupError::Projection`); once live, exceeding
  `limit` stops only the projection with `ProjectionStatus::Failed` without
  tripping `StoreFaultEscalation::FailClosedShutdown`. For unbounded secondary
  indexes that must live on disk in `O(1)` RAM, use `OpenApp::table_projection` or
  `OpenApp::projection_sink`.
- A projector or codec error stops only the projection. It publishes
  `ProjectionStatus::Failed`, keeps its last good state, and
  `ProjectionRef::failure` returns the cause. A store error also makes shutdown
  unclean, and stops the application under `StoreFaultEscalation::FailClosedShutdown`.

### Job queues

`OpenApp::job_queue` hosts work that must survive a restart: calls to another
system, transfers between aggregates, timers. A `JobQueueSchema` names the queue
and its payload, and a `JobWorker` runs one attempt. Jobs are rows of the
application's store. Most are derived from committed events: a `JobSource` turns
each event of an aggregate into the jobs it asks for, so no job is lost between
the commit and the queue.

```rust
# #[cfg(feature = "durable")]
# mod job_queue_example {
# use bombay_durable_drivers::memory as mnesis_inmemory;
use core::convert::Infallible;
use core::time::Duration;

use bombay::durable::{Cancelled, EntityError, Enqueued};
use bombay::prelude::*;
use bombay::time::{sleep, timeout};
use mnesis::{AggregateState, DomainEvent, Events, Handle};
use mnesis_inmemory::InMemoryStore;
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize, DomainEvent)]
enum Movement {
    Sent { to: String, cents: i64 },
    Received { cents: i64 },
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Balance(i64);

impl AggregateState for Balance {
    type Event = Movement;

    fn initial() -> Self {
        Self(0)
    }

    fn apply(self, movement: &Movement) -> Self {
        match movement {
            Movement::Sent { cents, .. } => Self(self.0 - cents),
            Movement::Received { cents } => Self(self.0 + cents),
        }
    }
}

#[mnesis::aggregate(state = Balance, error = Infallible, id = String)]
struct Account;

struct Transfer {
    to: String,
    cents: i64,
}

impl Handle<Transfer> for Account {
    fn handle(_: &Balance, Transfer { to, cents }: Transfer) -> Result<Option<Events<Movement>>, Infallible> {
        Ok(Some(Events::new(Movement::Sent { to, cents })))
    }
}

struct Receive {
    cents: i64,
}

impl Handle<Receive> for Account {
    fn handle(_: &Balance, Receive { cents }: Receive) -> Result<Option<Events<Movement>>, Infallible> {
        Ok(Some(Events::new(Movement::Received { cents })))
    }
}

#[derive(Deserialize, Serialize)]
struct Credit {
    to: String,
    cents: i64,
}

struct Credits;

impl JobQueueSchema for Credits {
    const NAME: &'static str = "credits";
    type Payload = Credit;
}

struct SentMoney;

impl JobSource<Credits> for SentMoney {
    type Event = Movement;

    fn changes(&self, event: &ProjectedEvent<Movement>) -> impl IntoIterator<Item = JobChange<Credits>> {
        match &event.event {
            Movement::Sent { to, cents } => {
                let credit = Credit { to: to.clone(), cents: *cents };
                Some(JobChange::Enqueue(JobDraft::new(credit)))
            }
            Movement::Received { .. } => None,
        }
    }
}

struct Crediting {
    accounts: Entities<Account>,
}

impl JobWorker<Credits> for Crediting {
    type Error = EntityError<Account>;

    async fn run(&self, attempt: JobAttempt<Credit>) -> Result<JobOutcome, Self::Error> {
        let Credit { to, cents } = attempt.payload();
        let recipient = self.accounts.get(to.clone());
        let _applied = recipient.handle_job(attempt.delivery(), Receive { cents: *cents }).await?;
        Ok(JobOutcome::Done)
    }
}

async fn holds(account: &EntityRef<Account>, balance: Balance) -> Result<(), EntityError<Account>> {
    while account.state().await? != balance {
        sleep(Duration::from_millis(5)).await;
    }
    Ok(())
}

# pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
let timings = JobTimings::standard(Duration::from_secs(30))?;
let mut app = App::begin().store(InMemoryStore::new()).open().await?;
let accounts = app.entity(Account).await?;
let worker = Crediting { accounts: accounts.clone() };
let credits = JobQueueHosting::<Credits, _>::new(worker, timings).fed_by(&accounts, SentMoney);
let credits = app.job_queue(credits).await?;
let app = app.ready().await?;
let alice = accounts.get("alice");
let sent = alice.handle(Transfer { to: "bob".to_owned(), cents: 3 }).await?;
assert_eq!(sent, Decision::Changed(Balance(-3)));
let bob = accounts.get("bob");
timeout(Duration::from_secs(10), holds(&bob, Balance(3))).await??;

// A caller can also enqueue a job, and cancel it by its unique key.
let bonus = UniqueKey::new(b"bonus-bob".as_slice())?;
let year_2100 = PersistentTimestamp::from_unix_millis(4_102_444_800_000);
let draft = JobDraft::new(Credit { to: "bob".to_owned(), cents: 1 })
    .scheduled(JobSchedule::At(year_2100))
    .unique(bonus.clone());
let Enqueued::Created(id) = credits.enqueue(draft).await? else {
    return Err("no job held this key".into());
};
assert_eq!(credits.cancel(&bonus).await?, Cancelled::Removed(id));
app.shutdown().await?;
# Ok(())
# }
# }
# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
# #[cfg(feature = "durable")]
# job_queue_example::run().await?;
# Ok(())
# }
```

- A job runs at least once. `EntityRef::handle_job` applies it to an aggregate
  at most once: a delivery that committed before is answered from its record. A
  worker that calls another system passes `attempt.delivery().id()` and
  `occurrence()` as that system's idempotency key. `attempt.prior()` is
  `PriorAttempt::Unresolved` once an earlier attempt of the occurrence ended
  without an outcome: an `Err`, a panic, a timeout or a lost process. It stays so
  through later `Retry` outcomes, because none of them says what that attempt
  did. The attempt owns its `delivery()` and `payload()`; `into_parts()` moves
  both out.
- `JobOutcome` is `Done`, `Retry`, `Later(delay)`, which gives the attempt back,
  or `Discard(reason)`. An `Err`, a panic and an attempt that ran out of time
  are tried again like `Retry`. `RetryPolicy::standard()` waits from one second up to five
  minutes and allows 20 attempts; `.retry(policy)` changes it for the queue or
  for one `JobDraft`.
- `JobTimings::standard(attempt_timeout)` holds a claimed job for 60 s at a time,
  allows 5 s of clock skew between processes and keeps finished jobs for 24
  hours. `with_lease`, `with_max_clock_skew`, `with_retain_settled` and
  `with_max_deferrals` change it.
- `JobSchedule` is `Now`, `At(instant)`, or `Every { first, period, missed }` for
  a repeating job, where `MissedTicks` says what happens to ticks missed while no
  process ran.
- A draft with a `.unique(key)` replaces the live job that holds the key, which
  is how an event moves a timer; `JobChange::Cancel(key)` removes it. A draft with
  `.idempotent(key)` is enqueued once: a second one returns `AlreadyQueued` or
  `AlreadySettled`.
- `changes` must be pure. The first start of a queue with sources on a store
  that already holds events needs `.intake_start(..)`: `IntakeStart::Beginning`
  runs the jobs of those events and `Head` skips them. Without it the start fails
  with `JobQueueRefusal::IntakeStartRequired`. `fed_by` takes the `Entities` of the
  aggregate, so host the aggregate before the queue.
- Several processes may host one queue on one store: each due job is claimed by
  one of them at a time. `.max_running(n)` bounds the attempts in one process, 16
  by default.
- `JobQueueError::NotApplied`, `Rejected`, `Contended`, `Encode` and `Read` prove
  that nothing was written; `Uncertain` means the write may have committed.
- `ManualPersistentClock` from `bombay::ports::job` moves time by hand in tests:
  pass its `clock()` to `.clock(..)`.
- With `remote`, `bombay::remote::ZenohJobTransport` is a `JobWorker` that sends
  each job to the peer a `JobPeerResolver` names, and a `JobResponder` receives it
  there. A job is done once its recipient reports a durable commit.

### Sagas

A `mnesis::Saga` is an aggregate that reacts to events other families commit.
`OpenApp::saga` hosts one: its cursor follows the store's log, offers each event to
the saga instance it correlates to, and runs the commands the saga asks for as
jobs of a [job queue](#job-queues):

```rust
# #[cfg(feature = "durable")]
# mod saga_example {
# use bombay_durable_drivers::memory as mnesis_inmemory;
use core::convert::Infallible;
use core::time::Duration;

use bombay::ports::identity::ProtocolName;
use bombay::prelude::*;
use mnesis::{AggregateState, DomainEvent, Events, Message, React, Saga};
use mnesis_inmemory::InMemoryStore;
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize, DomainEvent)]
enum OrderEvent {
    Placed { order: String, cents: u64 },
}

#[derive(Clone, Debug, Deserialize, Serialize, DomainEvent)]
enum BillingEvent {
    ChargeRequested { order: String, cents: u64 },
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
struct BillingState {
    requested: u64,
}

impl AggregateState for BillingState {
    type Event = BillingEvent;

    fn initial() -> Self {
        Self::default()
    }

    fn apply(self, BillingEvent::ChargeRequested { cents, .. }: &BillingEvent) -> Self {
        Self { requested: *cents }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct Charge {
    order: String,
    cents: u64,
}

impl Message for Charge {}

#[mnesis::aggregate(state = BillingState, error = Infallible, id = String)]
struct Billing;

impl Saga for Billing {
    type CorrelationKey = String;
    type Command = Charge;

    fn intent_for(BillingEvent::ChargeRequested { order, cents }: &BillingEvent) -> Option<Charge> {
        Some(Charge { order: order.clone(), cents: *cents })
    }
}

impl React<OrderEvent> for Billing {
    fn correlate(OrderEvent::Placed { order, .. }: &OrderEvent) -> Option<String> {
        Some(order.clone())
    }

    fn react(
        state: &BillingState,
        OrderEvent::Placed { order, cents }: &OrderEvent,
    ) -> Result<Option<Events<BillingEvent>>, Infallible> {
        Ok((state.requested == 0).then(|| {
            Events::new(BillingEvent::ChargeRequested { order: order.clone(), cents: *cents })
        }))
    }
}

struct Charges;

impl JobQueueSchema for Charges {
    const NAME: &'static str = "charges";
    type Payload = Charge;
}

struct Charging;

impl JobWorker<Charges> for Charging {
    type Error = Infallible;

    async fn run(&self, attempt: JobAttempt<Charge>) -> Result<JobOutcome, Infallible> {
        // Hand the charge to the charging system here, under the job's ID.
        let Charge { order, cents } = attempt.payload();
        println!("charge {cents} cents for {order}");
        Ok(JobOutcome::Done)
    }
}

# pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
let name = |raw: &str| ProtocolName::try_from(Box::<str>::from(raw)).expect("a valid name");
let timings = JobTimings::standard(Duration::from_secs(30))?;
let billing = SagaHosting::new(Billing, name("billing"))
    .on_queue(JobQueueHosting::<Charges, _>::new(Charging, timings))
    .react_from_family::<OrderEvent, 0>(name("orders"));
let mut app = App::begin().store(InMemoryStore::new()).open().await?;
let billing = app.saga(billing).await?;
let app = app.ready().await?;
assert_eq!(billing.status(), SagaCursorStatus::Active);
assert_eq!(billing.processed_count(), 0);
app.shutdown().await?;
# Ok(())
# }
# }
# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
# #[cfg(feature = "durable")]
# saga_example::run().await?;
# Ok(())
# }
```

- Startup claims the saga family's cursor, reacts to the whole backlog and
  checkpoints it before the next registration starts, then follows new commits
  until shutdown. `SagaRef::status` reads `SagaCursorStatus::Active` from then on.
- A reaction commits at most once per upstream event. Its command key is derived
  from the event's stream and version, so an event seen again after a crash is
  answered from the stored receipt and `react` is not called for it.
- One cursor owns a saga family on a store. A later start of the same family
  takes the cursor over; the earlier one publishes
  `SagaCursorStatus::Superseded`, stops reacting, and reports no failure. Every
  process that hosts the saga keeps running its jobs.
- `on_queue(queue)` hosts the saga's queue together with the saga, so it is not
  registered a second time; `app.saga_with_queue(..)` also returns its
  `JobQueue`. Its payload
  is the command, or a type `From` it. `on_queue_with(queue, router)` lets a
  `SagaRouter` choose each command's `JobDraft`: its schedule, its unique key, its
  retry policy.
- `react_from_family::<E, N>` names the saga's `React<E, N>` implementation.
  `react_from_family_events` reads only the named event types of a family, and
  two reactions may share a family when their names do not overlap.
- `SagaHosting::correlated` maps correlation keys to instance IDs with a
  `SagaCorrelator`. `checkpoint_every`, `snapshot_every`, `capacity`, `directory`
  and `idle_passivate_after` tune the cursor and the saga family. When the
  family is at `capacity`, the cursor retires the settled instance it used least
  recently (or another resident hosted by a `SagaRef` read) to host the next one.
- An event the saga rejects, or whose key maps to no instance, is counted in
  `SagaRef::rejected_count` or `SagaRef::unmapped_correlation_count`, kept in
  `SagaRef::last_refusal`, checkpointed at once and never offered again. The
  counts continue across restarts; `last_refusal` covers the current start only.
- An error no retry resolves, or a panic in the saga's own code, stops only the
  cursor. It publishes `SagaCursorStatus::Failed` and `SagaRef::failure` returns
  the cause. An event or intent the codec cannot decode or encode leaves shutdown
  clean; every other cause makes it unclean. Only a store fault stops the
  application under `StoreFaultEscalation::FailClosedShutdown`.

### Operational state tables

State that is inherently mutable, ephemeral, range-indexed or TTL-expiring
(replay nonces, leases, cached replies, mutable directory entries) shares
the application's store through `OpenApp::state_table` without append-only event
growth and without importing database drivers into domain crates:

```rust
# #[cfg(feature = "durable")]
# mod state_table_example {
# use bombay_durable_drivers::memory as mnesis_inmemory;
use bombay::durable::TableRow;
use bombay::prelude::*;
use mnesis_inmemory::InMemoryStore;

struct Nonces;

impl StateTableSchema for Nonces {
    const NAME: &'static str = "nonces";
}

struct Replies;

impl StateTableSchema for Replies {
    const NAME: &'static str = "replies";
}

# pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
let mut app = App::begin().store(InMemoryStore::new()).open().await?;
let nonces = app.state_table(StateTableHosting::<Nonces>::new()).await?;
let replies = app.state_table(StateTableHosting::<Replies>::new()).await?;
let app = app.ready().await?;
let key = TableKey::try_from(b"jti-1".as_slice())?;
let mut batch = TableBatchBuilder::new();
batch
    .expect(key.clone(), ExpectedEntry::Absent)
    .put(key.clone(), Bytes::from_static(b"seen"), Some(ExpiryTick::from_raw(60)));
nonces.commit(batch.build()?).await?;

let stored = nonces.get_live(&key, ExpiryTick::from_raw(59)).await?.expect("not expired yet");
assert_eq!(stored.value.as_ref(), b"seen");
assert_eq!(nonces.get_live(&key, ExpiryTick::from_raw(60)).await?, None);

// Commits only while the nonce is as the closure saw it.
let accepted = Bytes::from_static(b"accepted");
app.table_transaction()
    .read(&nonces, &key)
    .write(&replies, &key)
    .run(|rows| match rows.get(&nonces, &key)? {
        Some(_seen) => rows.put(&replies, &key, TableRow { value: &accepted, expires_at: None }),
        None => Ok(()),
    })
    .await?;
let stored = replies.get(&key).await?.expect("the nonce was there");
assert_eq!(stored.value.as_ref(), b"accepted");
app.shutdown().await?;
# Ok(())
# }
# }
# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
# #[cfg(feature = "durable")]
# state_table_example::run().await?;
# Ok(())
# }
```

- `StateTable<T>` and `ReadOnlyStateTable<T>` (`nonces.read_only()`) erase the store backend, so actors hold
  `StateTable<T>` directly.
- `get(&key)`, `scan(range, limit)` and `scan_expired(as_of, after, limit)` read
  entries and TTL-indexed expirations in deterministic key / `(expires_at, key)`
  order. `get` and `scan` never consult a clock and return expired rows until
  they are swept. `get_live(&key, as_of)` and `scan_live(range, limit, as_of)`
  leave out the rows expired at `as_of`; a page of `scan_live` may hold fewer
  rows than `limit` and still have a continuation. A row is expired from its
  `expires_at` tick on.
- An `ExpiryTick` counts milliseconds since the Unix epoch wherever Bombay
  writes one. Your own tables may use another scale, as the example does.
- `commit(batch)` evaluates all `TableBatchBuilder` preconditions
  (`expect(key, ExpectedEntry::Absent | Revision(..) | Present | AbsentOrExpired(as_of))`,
  where `Absent` tests for the physical row, `Present` accepts any revision and
  `AbsentOrExpired` also accepts a row expired at `as_of`) and mutations (`put`, `delete`,
  `delete_range`) atomically in one transaction. Proven CAS or size rejections return
  `StateTableError::Rejected(TableRejection)` without tripping store-fault
  escalation; pre-admission shutdown returns `StateTableError::Stopped`; a commit
  the store proves it did not apply returns `StateTableError::NotApplied`, does
  not escalate and may be repeated; and any other
  adapter storage fault during commit returns `StateTableError::Uncertain` and
  escalates under the table's effective `StoreFaultEscalation` policy (inherited
  from `StoreConfig`, or overridden per table via `.fault_escalation(policy)`).
- `put_expiring(key, value, EntryExpiry::AfterMs(ttl))` lets the store compute the
  expiry from its own clock when it commits, and
  `ExpectedEntry::AbsentOrStoreExpired` compares with that clock. Several
  processes then need no clock of their own to agree on a lease.
- `app.table_transaction()` reads and writes declared rows of several tables of the
  store and enqueues jobs, in one atomic write. Every declared row, also one that is
  only read, must be unchanged at the commit; after a lost race the rows are read
  and the closure runs again, so it must be pure. It fails with a
  [`TransactionError`](#transactions). The strictest `StoreFaultEscalation` among the
  tables applies.
- `StateTableHosting::<T>::new()` supports `.with_name(name)`,
  `.in_namespace(namespace)`, `.max_in_flight(capacity)` and
  `.fault_escalation(policy)` (for example, `StoreFaultEscalation::ReturnErrorOnly`
  on ephemeral caches hosted beside `FailClosedShutdown` aggregates). The runtime
  drains all admitted operations before closing the store on shutdown.

### Durable state

`OpenApp::durable_state` hosts entities whose state is stored whole, one row per ID,
with no event history. A `DurableState` names the family and its row keys, and a
`StateCommand` decides against the stored state, purely:

```rust
# #[cfg(feature = "durable")]
# mod durable_state_example {
# use bombay_durable_drivers::memory as mnesis_inmemory;
use bombay::prelude::*;
use mnesis_inmemory::InMemoryStore;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
struct Cart {
    items: Vec<String>,
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("the cart is empty")]
struct EmptyCart;

impl DurableState for Cart {
    const NAME: &'static str = "carts";
    type Id = u64;
    type Error = EmptyCart;

    fn key(id: &u64) -> TableKey {
        TableKey::try_from(id.to_be_bytes().as_slice()).expect("eight bytes are a valid key")
    }
}

struct Add(String);

impl StateCommand<Cart> for Add {
    type Reply = usize;

    fn decide(self, stored: Option<&Cart>) -> Result<StateEffect<Cart, usize>, EmptyCart> {
        let mut items = stored.map_or_else(Vec::new, |cart| cart.items.clone());
        items.push(self.0);
        let held = items.len();
        Ok(StateEffect::persist(Cart { items }, held))
    }
}

struct CheckOut;

impl StateCommand<Cart> for CheckOut {
    type Reply = Vec<String>;

    fn decide(self, stored: Option<&Cart>) -> Result<StateEffect<Cart, Vec<String>>, EmptyCart> {
        let cart = stored.ok_or(EmptyCart)?;
        Ok(StateEffect::delete(cart.items.clone()))
    }
}

# pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
let mut app = App::begin().store(InMemoryStore::new()).open().await?;
let carts = app.durable_state(DurableStateHosting::<Cart>::new()).await?;
let app = app.ready().await?;
let cart = carts.get(7_u64);
assert_eq!(cart.ask(Add("tea".to_owned())).await?, 1);
assert_eq!(cart.read().await?, Some(Cart { items: vec!["tea".to_owned()] }));
assert_eq!(cart.ask(CheckOut).await?, ["tea"]);
let refused = cart.ask(CheckOut).await;
assert!(matches!(refused, Err(DurableStateError::Rejected(EmptyCart))));
app.shutdown().await?;
# Ok(())
# }
# }
# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
# #[cfg(feature = "durable")]
# durable_state_example::run().await?;
# Ok(())
# }
```

- `StateEffect` is `keep(reply)`, `persist(state, reply)` or `delete(reply)`. The
  caller gets the reply once the write is confirmed. `.expiring_at(instant)` lets
  the row expire, and a command then sees `None`.
- `.with_job(&queue, JobChange::Enqueue(draft))` enqueues or cancels a job of a
  `JobQueue` in the same atomic write as the state change. The command carries the
  `JobQueue` it needs.
- Commands to one ID run one at a time. A command is not deduplicated: one that is
  sent again runs again, so keep an idempotency key in the state where that
  matters.
- `Superseded` means that another process wrote the row; nothing was written, and
  the next command reads it afresh. `NotApplied` and `NotRun` also prove that
  nothing was written, and `Uncertain` means that the command may have been.
- A row records `DurableState::SCHEMA_VERSION`. There is no migration: a row
  written under another version is refused as `SchemaMismatch`.
- During a rolling upgrade old and new nodes read each other's rows, so keep
  `SCHEMA_VERSION` as it is and change the state's shape compatibly. A row is
  the state as CBOR, a struct as a map of its field names:
  - Add a field with `#[serde(default)]`. The new binary reads an old row with
    the default. The old binary skips the field it does not know (unless the
    type says `#[serde(deny_unknown_fields)]`), and when it writes the row it
    writes it without that field. Until every node runs the new binary the
    field can therefore return to its default.
  - Add a case as a new variant of a tagged enum. The old binary cannot decode
    a row that holds it and answers `DurableStateError::Decode`, so release the
    variant first and write it only once every node can read it.
  - Do not rename or remove a field or a variant that a running binary still
    reads or writes.

  Raising `SCHEMA_VERSION` makes each binary refuse the other's rows as
  `SchemaMismatch`, and no row is converted, so it needs every node stopped and
  no row left under the old version.
- `read()` reads the committed row without activating the entity.
  `read_linearizable()` answers from the memory of the entity's actor, after every
  command sent before it.
- `DurableStateHosting` supports `in_namespace`, `capacity`, `max_in_flight`,
  `idle_passivate_after`, `clock`, `fault_escalation`, `cluster_sharded` and
  `routes`.

### Transactions

`app.transaction()` reads and writes several durable states, of one or several
families, in one atomic write. Name every entity first, then decide in a closure.
To start transactions from an actor or an HTTP route after `RunningApp` is consumed,
clone `app.transactions()` (from `OpenApp` with a store, or `RunningApp`): the
returned `Transactions` handle offers `.transaction()` and `.table_transaction()`.

```rust
# #[cfg(feature = "durable")]
# mod transaction_example {
# use bombay_durable_drivers::memory as mnesis_inmemory;
use core::convert::Infallible;
use std::borrow::Cow;

use bombay::durable::WorkspaceError;
use bombay::prelude::*;
use mnesis_inmemory::InMemoryStore;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
struct Wallet {
    cents: u64,
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct WalletId {
    tenant: u32,
    owner: u32,
}

impl DurableState for Wallet {
    const NAME: &'static str = "wallets";
    type Id = WalletId;
    type Error = Infallible;

    fn key(id: &WalletId) -> TableKey {
        let key = [id.tenant.to_be_bytes(), id.owner.to_be_bytes()].concat();
        TableKey::try_from(key.as_slice()).expect("eight bytes are a valid key")
    }

    /// Wallets of one tenant share a shard, so a transaction can span them.
    fn shard_key(id: &WalletId) -> Cow<'_, [u8]> {
        Cow::Owned(id.tenant.to_be_bytes().to_vec())
    }
}

#[derive(Debug, thiserror::Error)]
enum TransferError {
    #[error("the wallet holds too little")]
    TooLittle,
    #[error(transparent)]
    Workspace(#[from] WorkspaceError),
}

# pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
let mut app = App::begin().store(InMemoryStore::new()).open().await?;
let wallets = app.durable_state(DurableStateHosting::<Wallet>::new()).await?;
let app = app.ready().await?;
let alice = WalletId { tenant: 7, owner: 1 };
let bob = WalletId { tenant: 7, owner: 2 };

app.transaction()
    .write(&wallets, &alice)
    .run(|rows| rows.put(&wallets, &alice, &Wallet { cents: 100 }))
    .await?;
app.transaction()
    .write(&wallets, &alice)
    .write(&wallets, &bob)
    .run(|rows| -> Result<(), TransferError> {
        let held = |wallet: Option<Wallet>| wallet.map_or(0, |wallet| wallet.cents);
        let from = held(rows.get(&wallets, &alice)?);
        let to = held(rows.get(&wallets, &bob)?);
        let rest = from.checked_sub(30).ok_or(TransferError::TooLittle)?;
        rows.put(&wallets, &alice, &Wallet { cents: rest })?;
        rows.put(&wallets, &bob, &Wallet { cents: to + 30 })?;
        Ok(())
    })
    .await?;
assert_eq!(wallets.get(alice).read().await?, Some(Wallet { cents: 70 }));
assert_eq!(wallets.get(bob).read().await?, Some(Wallet { cents: 30 }));
app.shutdown().await?;
# Ok(())
# }
# }
# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
# #[cfg(feature = "durable")]
# transaction_example::run().await?;
# Ok(())
# }
```

- A transaction holds the turn of each entity it named while it runs, so no
  command of theirs runs in between. Turns are taken in one fixed order, so two
  transactions cannot wait for each other. `.lease_timeout(..)`, 5 s by default,
  bounds the wait: `LeaseTimeout` names the entity, and the turns already taken are
  given back.
- The closure may run several times and must be pure. It sees its own writes.
  An `Err` it returns writes nothing and comes back as `TransactionError::Rejected`.
- The entities must be on one virtual shard, which `DurableState::shard_key` decides;
  others fail with `CrossShardUnsupported`. A single node checks this too, so a
  transaction does not start to fail once the store is shared by a cluster.
  `StoreConfig::unsharded_singleton()` lifts it for a store that only one node will
  ever use; the store records that choice for good.
- `.with_job_queue(&queue)` lets the closure enqueue and cancel jobs in the same
  write.
- Only after `TransactionError::Uncertain` may anything have been written.
- A transaction does not cover aggregates. Coordinate those with a
  [job queue](#job-queues) or a [saga](#sagas).

### Sharing entities in a cluster

Several nodes can host one family on one shared store.
`.cluster_sharded(ShardLeaseConfig::standard())`, on a `DurableStateHosting` or an
`AggregateHosting`, divides its entities among them:

```rust
# #[cfg(feature = "durable")]
# mod cluster_example {
# use bombay_durable_drivers::memory as mnesis_inmemory;
use bombay::durable::{RoutedStateCommand, ShardLeaseConfig};
use bombay::prelude::*;
use mnesis_inmemory::InMemoryStore;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
struct Visits(u64);

/// A visit is never refused. A command that travels needs a serializable error.
#[derive(Debug, Deserialize, Serialize, thiserror::Error)]
enum NoRefusal {}

impl DurableState for Visits {
    const NAME: &'static str = "visits";
    type Id = u64;
    type Error = NoRefusal;

    fn key(id: &u64) -> TableKey {
        TableKey::try_from(id.to_be_bytes().as_slice()).expect("eight bytes are a valid key")
    }
}

#[derive(Deserialize, Serialize)]
struct Visit;

impl StateCommand<Visits> for Visit {
    type Reply = u64;

    fn decide(self, stored: Option<&Visits>) -> Result<StateEffect<Visits, u64>, NoRefusal> {
        let visits = stored.map_or(0, |visits| visits.0) + 1;
        Ok(StateEffect::persist(Visits(visits), visits))
    }
}

impl RoutedStateCommand<Visits> for Visit {
    const WIRE_NAME: &'static str = "visit";
}

# pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
let visits = DurableStateHosting::<Visits>::new()
    .cluster_sharded(ShardLeaseConfig::standard())
    .routes::<Visit>();
let mut app = App::begin().store(InMemoryStore::new()).open().await?;
let visits = app.durable_state(visits).await?;
let app = app.ready().await?;
// Runs here or on the node that serves this page.
assert_eq!(visits.get(7_u64).ask_routed(Visit).await?, 1);
assert_eq!(visits.get(7_u64).read().await?, Some(Visits(1)));
app.shutdown().await?;
# Ok(())
# }
# }
# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
# #[cfg(feature = "durable")]
# cluster_example::run().await?;
# Ok(())
# }
```

- Each entity belongs to one of 256 virtual shards, computed from its shard key the
  same way on every machine. `StoreConfig::shards(count)` changes the number. The
  store records it when it first hosts a clustered family, and a node configured for
  another one refuses to start. An application without clustered families records it
  with its first transaction, which another number stops with
  `TransactionError::Layout`.
- A node serves a shard only while it holds the shard's lease in the store. Every
  write also requires that lease, so a node that lost it without noticing cannot
  write. The standard lease lasts 15 s, of which the last 3 s are not used, and must
  exceed how far two clocks can drift apart within one lease. A failed node's shards
  move when its leases end.
- `ask` on another node returns `DurableStateError::Shard`, which names the node that
  serves the entity. `ask_routed` sends the command there, over the mesh, so the
  nodes need an identity. It retries once, only after the first node proved that it
  had not run the command. A lost answer is `Uncertain`.
- `read_linearizable` answers from memory while the lease holds, and only on the node
  that serves the entity. Past the lease's unused last seconds it first asks the store
  whether the lease still holds. `read_linearizable_routed` asks the node that serves
  the entity. `read` works on every node, from the store.
- A sharded aggregate works alike: list its commands with `.route::<Command, _>()` and
  send them with `EntityRef::handle_routed`; `state_routed` reads the state at the
  owner. The ID, state, error and routed commands must be serializable. `handle` on
  another node is refused with `AuthorityError::Shard`, which names the owner. The new
  owner of a shard fences each stream before it writes to it.
- A routed aggregate command whose answer was lost is `EntityError::Uncertain`. Pass its
  identity to `recover` at the node that serves the entity.
- Families that name the same `ShardLeaseConfig::in_group(..)` are placed together, so
  a transaction can span them.

### Disk-backed table projections

When a read model indexes an unbounded keyspace that cannot live as one cloned
struct in RAM, `OpenApp::table_projection` folds `$all` batches into one or more
exclusively owned `StateTableSchema`s (`T` through `(T0, T1, T2, T3)`) and
commits the table mutations alongside the `$all` checkpoint in a single ACID
transaction (`O(1)` in-memory watermark):

```rust
# #[cfg(feature = "durable")]
# mod table_projection_example {
# use bombay_durable_drivers::memory as mnesis_inmemory;
use core::convert::Infallible;
use core::time::Duration;

use bombay::ports::identity::ProtocolName;
use bombay::prelude::*;
use mnesis::{AggregateState, DomainEvent, Events, Handle};
use mnesis_inmemory::InMemoryStore;
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize, DomainEvent)]
enum DirectoryEvent {
    Bound { alias: String, owner: String },
}

#[derive(Clone, Debug, Default)]
struct DirectoryState;

impl AggregateState for DirectoryState {
    type Event = DirectoryEvent;
    fn initial() -> Self { Self }
    fn apply(self, _: &DirectoryEvent) -> Self { self }
}

#[mnesis::aggregate(state = DirectoryState, error = Infallible, id = String)]
struct Directory;

struct Bind {
    alias: String,
    owner: String,
}

impl Handle<Bind> for Directory {
    fn handle(_: &DirectoryState, cmd: Bind) -> Result<Option<Events<DirectoryEvent>>, Infallible> {
        Ok(Some(Events::new(DirectoryEvent::Bound { alias: cmd.alias, owner: cmd.owner })))
    }
}

struct AliasByOwnerTable;
impl StateTableSchema for AliasByOwnerTable {
    const NAME: &'static str = "alias-by-owner";
}

struct AliasByOwnerProjector;

impl TableProjector for AliasByOwnerProjector {
    type Event = DirectoryEvent;
    type Tables = AliasByOwnerTable;
    type Error = mnesis_store::table::TableKeyError;

    async fn plan_batch(
        &self,
        _tables: &ProjectionTables<'_, Self::Tables>,
        batch: &[ProjectedEvent<Self::Event>],
    ) -> Result<TableChangeset<Self::Tables>, Self::Error> {
        let mut changes = TableChangeset::new();
        for item in batch {
            let DirectoryEvent::Bound { alias, owner } = &item.event;
            let key = TableKey::try_from(owner.as_bytes())?;
            changes.on::<AliasByOwnerTable, _>().put(key, Bytes::copy_from_slice(alias.as_bytes()), None);
        }
        Ok(changes)
    }
}

# pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
let name = ProtocolName::try_from(Box::<str>::from("alias-index")).expect("a valid name");
let hosting = TableProjectionHosting::new(
    name,
    TableProjectionOwner::SharedSingleCheckpoint,
    AliasByOwnerProjector,
);
let mut app = App::begin().store(InMemoryStore::new()).open().await?;
let directories = app.entity(Directory).await?;
let aliases = app.table_projection(hosting).await?;
let app = app.ready().await?;
directories
    .get("dir-1")
    .handle(Bind { alias: "primary".to_owned(), owner: "owner-1".to_owned() })
    .await?;
aliases.follower().catch_up(Duration::from_secs(5)).await?;
let table = aliases.table::<AliasByOwnerTable, _>();
let row = table.get(&TableKey::try_from(b"owner-1".as_slice())?).await?.expect("projected");
assert_eq!(row.value.as_ref(), b"primary");
app.shutdown().await?;
# Ok(())
# }
# }
# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
# #[cfg(feature = "durable")]
# table_projection_example::run().await?;
# Ok(())
# }
```

- Startup catches up the whole `$all` backlog (including any
  `ProjectionSchemaPolicy::RebuildOnMismatch` table clear and rebuild) before
  `table_projection` returns, then follows live commits until shutdown.
- `TableProjectionOwner::SharedSingleCheckpoint` coordinates a shared durable
  checkpoint and shared projected tables across writers via optimistic
  checkpoint CAS; `TableProjectionOwner::ReplicaScoped(replica)` gives each
  replica its own durable checkpoint and replica-scoped table keys.
  `TableProjectionOwner::ClusterLease { lease_ttl }` lets the replicas elect one that
  applies the projection to the shared tables. Another one goes on from the shared
  checkpoint when it stops, or when it has not renewed its lease for `lease_ttl`.
- `TableProjectionRef::table::<T, _>()` returns a `ReadOnlyStateTable<T>` only: the
  projector owns all writes to `P::Tables`, and registering the same table
  schema twice fails startup. If a live projector later enters
  `ProjectionStatus::Failed`, `ReadOnlyStateTable<T>` continues serving the last
  committed rows; security-sensitive readers must verify
  `follower().status() == ProjectionStatus::Live` (or await `follower().catch_up(timeout)`,
  which fails if the projection entered `Failed`).
- Under `ProjectionSchemaPolicy::RebuildOnMismatch`, `ProjectionTables` masks
  stale pre-rebuild rows until the first atomic table-clear + checkpoint commit
  succeeds.
- Under any schema policy, multi-event batches that exceed the store's per-batch
  condition or mutation limits halve automatically and retry; a single event
  whose changeset alone exceeds those limits fails the projection.
- `SinkRef::catch_up(timeout)` awaits the store's MVCC readable-head watermark
  (`AllWatermarkStore::await_readable_head`) and resolves once every event
  committed before `catch_up` was called has been durably projected, giving
  read-your-own-writes consistency before reading a projected table.

### External projection sinks

For external search or analytics engines outside the event store (such as a
local full-text index), `OpenApp::projection_sink` streams `$all` batches to an
async `ProjectionSink` while tracking durable checkpoints and a 24-byte
`ProjectionProgress` watermark in `SinkRef<S>`:

```rust
# #[cfg(feature = "durable")]
# mod projection_sink_example {
# use bombay_durable_drivers::memory as mnesis_inmemory;
use core::convert::Infallible;
use std::collections::HashSet;

use bombay::ports::identity::ProtocolName;
use bombay::prelude::*;
use mnesis::{DomainEvent, Version};
use mnesis_inmemory::InMemoryStore;
use mnesis_store::StreamKey;
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize, DomainEvent)]
enum IndexedEvent {
    Added(String),
}

struct SearchIndexSink {
    indexed: SnapshotWriter<HashSet<(StreamKey, Version)>>,
}

impl ProjectionSink for SearchIndexSink {
    type Event = IndexedEvent;
    type Error = Infallible;

    async fn apply_batch<'a>(
        &'a self,
        batch: &'a [ProjectedEvent<Self::Event>],
    ) -> Result<(), Self::Error> {
        let mut next = (*self.indexed.load()).clone();
        for item in batch {
            next.insert((item.stream.clone(), item.version));
        }
        self.indexed.publish(next);
        Ok(())
    }
}

# pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
let Snapshot { writer, reader } = Snapshot::new(HashSet::new());
let name = ProtocolName::try_from(Box::<str>::from("search-sink")).expect("a valid name");
let hosting = ProjectionSinkHosting::new(
    name,
    ProjectionOwner::SingleProcess,
    SearchIndexSink { indexed: writer },
);
let mut app = App::begin().store(InMemoryStore::new()).open().await?;
let sink = app.projection_sink(hosting).await?;
let app = app.ready().await?;
assert_eq!(sink.status(), ProjectionStatus::Live);
assert!(reader.load().is_empty());
app.shutdown().await?;
# Ok(())
# }
# }
# #[bombay::main(current_thread)]
# async fn main() -> Result<(), Box<dyn std::error::Error>> {
# #[cfg(feature = "durable")]
# projection_sink_example::run().await?;
# Ok(())
# }
```

- Because the external write and the store checkpoint live in separate systems,
  a crash between `apply_batch` and the checkpoint commit replays that batch on
  restart: `apply_batch` must deduplicate on `(event.stream, event.version)`.
- `SinkRef<S>` exposes `progress()`, `status()`, `failure()` and
  `catch_up(timeout)`, like `TableProjectionRef::follower()`. During
  startup catch-up, a sink error or panic fails `projection_sink`; once live, neither
  trips `StoreFaultEscalation::FailClosedShutdown` (both transition the sink to
  `ProjectionStatus::Failed`), while a panic makes shutdown unclean whereas a
  returned `Err(Self::Error)` leaves shutdown clean.

## HTTP (`axum`)

```rust,no_run
# #[cfg(feature = "axum")]
# mod http_example {
use std::net::SocketAddr;

use bombay::http::{Router, extract::State, routing::post, types::StatusCode};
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

async fn increment(State(counter): State<ActorRef<Counter>>) -> Result<String, StatusCode> {
    match counter.increment(1).await {
        Ok(value) => Ok(value.to_string()),
        Err(_not_answered) => Err(StatusCode::SERVICE_UNAVAILABLE),
    }
}

# pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
let address = SocketAddr::from(([127, 0, 0, 1], 3000));
let mut app = App::begin().open().await?;
let counter = app.actor(Counter::default()).await?;
let router = Router::new().route("/increment", post(increment)).with_state(counter);
app.ready().await?.serve(address, router).await?;
# Ok(())
# }
# }
# fn main() {}
```

`RunningApp::serve(address, router)` is strictly for single-node local HTTP
applications (leaving HTTP routing across instances to Kubernetes or an
external load balancer). Mesh nodes communicate natively through Zenoh actor
messages, so `serve` refuses an application with an identity
(`ServeError::MeshIdentity`). Otherwise it binds the listener and serves until
`stopped()` resolves; `serve_with_shutdown(address, router, shutdown)` also ends
when a future of yours does. In every case, a refusal and a failed bind included,
it then shuts the application down, and the `ServeError` carries both results.

`serve_local_ipc(endpoint, router)` serves callers on the same machine only, over a
Unix domain socket or loopback, also with an identity. With `remote`,
`serve_client_ingress(address, router)` serves HTTP on an outbound-only
`NetworkLayout::Client` node that exposes no actor.

`serve_until_shutdown_signal`, `serve_local_ipc_until_shutdown_signal` and,
with `remote`, `serve_client_ingress_until_shutdown_signal` serve the same way
and also drain on `SIGINT`, Ctrl-C or `SIGTERM`. They listen before they bind,
so a signal meanwhile ends serving as soon as it begins, and they return
the `ShutdownTrigger`. Their `SignalServeError` keeps what had stopped the
application: `Signal` means the process could not listen and nothing was
bound, `Unprompted` carries a `ServeError` that nothing prompted, and
`Stopped` carries the trigger with the `ServeError` that followed it.

Like `run_until_shutdown_signal`, they return `Ok(ShutdownTrigger::Signal(_))`
when serving ended without an error and the report stands `Clean` or
`RecoveredSupervisionFailuresOnly`; an application that stopped by itself must
be `Clean`. `serve_until_shutdown_signal_with_report`,
`serve_local_ipc_until_shutdown_signal_with_report` and, with `remote`,
`serve_client_ingress_until_shutdown_signal_with_report` return
`SignalShutdown { trigger, report }` instead, with the `ShutdownReport` whatever
its standing, and a `SignalServeError<ShutdownReport>` whose `shutdown` fields
carry the report too.

Draining waits for every request in flight, and a further signal does not end
it. Bound endless responses, such as event streams, with timeout middleware.

### Local IPC and subprocess ports

`serve_local_ipc` takes a `LocalIpcEndpoint` (`bombay::http`), which cannot name
an address another machine reaches:

- `LocalIpcEndpoint::UnixDomainSocket(UnixSocketEndpoint::new(parent_dir, socket_filename))`
  binds a Unix domain socket. `parent_dir` must exist, belong to the server's
  effective user and grant nothing to group or others (`0700`); a symlink, another
  owner or a wider mode is refused as `LocalIpcBindError`. The socket is created
  `0600`, the server holds an exclusive lock on the directory, so one directory
  hosts one server, and the socket is unlinked when serving ends. A socket that a
  dead server left behind is replaced. The joined path must stay below 100 bytes.
- `LocalIpcPolicy::peer_policy` is a `PeerCredentialPolicy` over the effective
  user ID that the kernel reports for each peer:
  `SameEffectiveUid` (the `standard()`) serves only the server's own user, and
  `AllowExplicitUids(uids)` only the listed ones, the server's own user included
  only when listed. A refused peer is disconnected before a byte is read.
  The policy also bounds `max_concurrent_connections` (64) and the
  `first_frame_deadline` of each request head (5 s).
- `LocalIpcEndpoint::LoopbackV4Only { port, policy }` binds `127.0.0.1`. TCP
  carries no peer identity, so any local process can connect; `LoopbackIpcPolicy`
  bounds connections and the request-head deadline only.

The router closure receives the `BoundLocalIpcAddr`, with the port the system
assigned for `port: 0`.

An actor that owns operating system child processes pairs its behavior with a
`FramedProcessPort` (crate root and prelude; not on iOS or Android):
`actor.with_interpreter(FramedProcessPort::factory())`, where
`FramedProcessPort::factory()` is the `FramedProcessPortFactory` that makes one
port per actor. The behavior emits `bombay::ports::process::ProcessPortCommand`
(`Spawn`, `WriteFrame`, `GrantReadCredit`, `GrantStderrCredit`, `CloseStdin`,
`Terminate`) and receives `ProcessPortEvent` on its event lane:

- `ProcessSpawnSpec` names the program, its arguments and working directory, a
  cleared environment with explicit overrides, and the `FrameCodecKind` of
  `stdin` and `stdout`: `LineDelimited` or `LengthPrefixed` (4-byte big-endian
  length), each with a `max_frame_bytes` bound.
- Output is paced by credit: the port reads one `stdout` frame or `stderr` chunk
  per credit the actor granted, so a child that floods its pipe waits instead
  of filling the mailbox.
- Each child runs in its own process group. When the actor retires, also by a
  panic, the port sends `SIGTERM` to the whole group, waits the `grace_period`
  of its `ProcessIsolationSession`, sends `SIGKILL` and reaps the leader before
  the actor's retirement is established. A descendant that starts its own
  session leaves the group and this custody.

## Remote actors (`remote`)

```rust,no_run
# #[cfg(feature = "remote")]
# mod remote_example {
use bombay::prelude::*;
use bombay::remote::NodeAid;

#[derive(Default)]
struct Counter {
    value: u64,
}

#[bombay::actor(remote)]
impl Counter {
    fn increment(&mut self, by: u64) -> u64 {
        self.value += by;
        self.value
    }

    #[bombay(permission = "stop")]
    fn halt(&mut self) -> u64 {
        self.value
    }

    #[bombay(permission = "administer")]
    fn reset(&mut self, value: u64) -> u64 {
        self.value = value;
        self.value
    }
}

# pub async fn run(identity: impl MeshIdentity, peer: NodeAid) -> Result<(), Box<dyn std::error::Error>> {
let mut app = App::begin().identity(identity).open().await?;
let _counter = app.actor(Counter::default().expose()).await?;
let app = app.ready().await?;
match app.remote::<Counter>(peer).increment(1).await {
    Ok(value) => println!("the peer's counter is {value}"),
    Err(RemoteCallError::Uncertain(_)) => println!("the call may have run"),
    Err(_) => println!("the call did not run"),
}
app.shutdown().await?;
# Ok(())
# }
# }
# fn main() {}
```

`App::begin().identity(identity)` joins the application to its deployment's
mTLS Zenoh mesh as one node. `identity` implements `bombay::remote::MeshIdentity`:
the node AID, deployment, tenant, `Network`, assurance, wire limits
(`DEFAULT_MESH_WIRE_LIMITS` allows a 16 KiB proof), request/reply proof
protection and verification, and optional `authorize_inbound`,
`authorize_forwarding`, `grant_issuer` and `authority_revision` hooks.
Wire limits and `Network` buffers go together: startup refuses limits whose
input and proof bytes exceed `Network::max_deliverable_message_bytes()`
(`TransportStartupError::WireLimitsExceedTransport`). Pair
`MeshWireLimits::high_assurance()` with
`Network::with_wire_profile(WireProfile::HighAssurance)`.
`Network` exposes all three first-class Zenoh mesh roles (`NetworkLayout`). Their
addresses are `ConnectionEndpoints::new(addresses)`, made from a `Vec<String>`:

- `Network::client(connect)` (`NetworkLayout::Client`) —
  outbound-only edge/NAT'd client dialing routers or peers over mTLS with no
  listening port, while still exposing actors addressable by its `NodeAid`.
  Uses `ConnectStrategy::All` (dialing every listed address in one group) and
  `LinkKeepAlive::standard()` (10 s lease, 4 probes = 2.5 s outbound interval).
- `Network::client_with_strategy(connect, strategy)`
  (`NetworkLayout::Client`) — outbound-only client with an explicit
  `ConnectStrategy` and `LinkKeepAlive::standard()`. Passing
  `ConnectStrategy::PriorityFailover` dials listed addresses in priority order
  (such as `[lan_router, cloud_hub]`) and stops at the first endpoint that
  connects; TCP refusals fail over immediately while a silently blackholed
  address waits up to `Network::open_timeout` (10 s by default; whole
  milliseconds from 100 ms to 600 s, anything else fails startup). If an established
  session later closes, Zenoh retries configured endpoints in unspecified order
  with per-endpoint backoff and does not automatically fail back to a
  higher-priority endpoint while connected (use
  `app.mesh_control().reprobe_preferred_endpoints()` to fail back when a
  preferred LAN router returns, or `update_connect_endpoints(...)` /
  `evict_principal(...)` for dynamic endpoint updates and immediate principal
  revocation eviction). Endpoint connection failover is distinct from placement
  ownership failover.
- `app.mesh_control().evict_topic_subscriber(topic, subscriber,
  AuthorityRevision::new(floor))` revokes one subscriber on one topic. Local
  handles below the floor end with `Revoked(Stale)` and are undeclared before the
  call returns. Later admission and replay requests below the floor get a signed
  `Forbidden`. RPC, publishers and other topics keep working. The node also stops
  sending that topic to every directly connected session it knows for the
  subscriber, even if the subscriber never closes its handle; the report counts
  them in `known_remote_sessions`. Delivery resumes once the node admits the session
  on that topic again at the floor or above, so the topic needs a publisher with a
  verified `TopicSubscriberGate`. A subscriber behind a router must be evicted on
  that router, and one that reconnects with a new session must be evicted again.
  The cut enforces revocation against honest and stale peers, not against one that
  lies about its runtime: `CallerSession.runtime` is declared by the caller and not
  bound to the transport link. A runtime that a second principal has also called as
  or advertised is therefore never cut, so a revoked caller cannot cut another peer.
  This also spares a revoked session whose runtime another principal names, or whose
  principal differs from the AID of the discovered node it runs on. An admitted
  principal that names a cut runtime resumes its delivery. In-band recovery requires
  `TopicSubscriberGate::Verified`.
  `evict_principal(...)` takes the same `AuthorityRevision` and applies to the
  whole node; it cuts live delivery only for sessions the node had admitted on a
  topic, and forgets the others, so call `evict_topic_subscriber` first for those.
  A node keeps 4,096 floors for principals and 1,024 subscriber floors
  for each topic, so revocations on one topic never affect another. Topics beyond
  the first 256 revoked on share one more set of 1,024. A full set never forgets a
  revocation: it reports `RevocationFloorState::Saturated` and applies its highest
  displaced floor to everyone it covers, which can also refuse authority that was
  never revoked. Watch for it with `replay_floor_state()` and
  `topic_subscriber_floor_state(&topic)`. Floors live in memory and start empty
  after a restart, so your identity provider must refuse revoked authority itself.
- `Network::mobile_client(connect)`
  (`NetworkLayout::Client`) — outbound-only mobile / roaming client pairing
  `ConnectStrategy::PriorityFailover` with `LinkKeepAlive::cellular()` (60 s
  lease, 4 probes = 15 s outbound interval). Custom cadences validate through
  `LinkKeepAlive::new(lease, keep_alives_per_lease)` (1 s–600 s, whole
  milliseconds, at least 2 probes, interval at least 100 ms; returns
  `LinkKeepAliveError`). Because Zenoh link leases are unidirectional — each
  node advertises the duration before its **remote peer** expires the link on
  RX silence — configure `link_keep_alive: LinkKeepAlive::cellular()` on
  **both** the mobile client and the serving router for bidirectional 60 s
  radio-handoff tolerance, and account for up to 60 s of router session-slot
  retention when a cellular client vanishes. Transport link leases are
  unrelated to the shard leases of clustered entities.
- `Network::peer(listen, connect)` (`NetworkLayout::Peer`) —
  peer-to-peer mesh node listening, connecting, or both.
- `Network::router(listen)` (`NetworkLayout::Router`) —
  embedded mTLS Zenoh router forwarding traffic between clients and peers (and,
  with `.with_upstream(addresses)`, dialing other routers) while optionally hosting its own exposed
  Bombay actors in the same `App`.

#### Trust without a certificate authority

A mesh has no certificate authority and reads no certificate file. Each session
makes a TLS key in memory, and the node's KERI identifier signs it. That signed
binding travels in a critical extension of the node's self-signed certificate, and
the peer checks it while the TLS 1.3 handshake runs. The binding names the TLS key,
the node, its deployment and how long it holds.

- `MeshIdentity::sign_transport_binding` signs the binding. A production provider
  must implement it, or the mesh does not start. It is synchronous and must not
  wait for I/O.
- `MeshIdentity::verify_aid_signature` checks a peer's signature. The default
  accepts Ed25519 signatures of non-transferable identifiers (`B...`). For an
  identifier that can rotate its keys, such as `E...`, it replays the key event log
  that the peer sent along and requires qualified Base64 indexed signatures that
  satisfy the log's current keys and threshold. Return this node's complete log from
  `MeshIdentity::key_events`; without one, such an identifier is refused with
  `AidSignatureRefusal::KeyStateUnresolved`. A delegated identifier is refused.
  The default remembers nothing, so it accepts a log that leaves out the latest
  rotations. If a key that was rotated away may have leaked, override this method
  and also compare the log with the latest key state you know.
- `Network::with_admission(admission)` decides who may join.
  `MeshAdmission::SameDeployment`, the default, admits every node that proves its
  identifier and names this deployment. `MeshAdmission::AcdcIssuedBy(issuer)` admits
  only nodes whose provider returns, from `admission_grant`, an unexpired
  `MeshAdmissionGrant` signed by that issuer.
- `MeshIdentity::authorize_router` decides who may relay the routes of other nodes.
  A production provider names its routers there, or admits them by a grant for
  `BindingScope::ClusterRouter`.
- `app.rotate_tls_carrier().await?` replaces the TLS key that later handshakes
  present. Open links stay up.
- Every frame of a link is checked against the node that the link proved to be, and
  a revoked node's frames are dropped at once on links that are open. The expiry of
  a binding or a grant is checked in a handshake and does not end an open link.

`.identity(..)` is callable once and selects `DeploymentMode::Production`,
which refuses an identity whose assurance is `SimulatedTestOnly`; the provider
never chooses its own mode. Tests and examples opt in to simulated proofs with
`App::begin().test_identity(identity)` (`DeploymentMode::ExplicitTest`).

`#[bombay::actor(remote)]` (or `remote = "name"`) on a method actor also
implements two traits. `RemoteProtocol` is the caller side: the protocol name,
schema version, typed client and each method's permission and mutability.
`RemoteActor` is the host side: dispatch and `.expose()`. A generic actor
implements `RemoteProtocol` for every type argument without the `impl`'s
bounds, so a caller-only node names `struct Directory<S = ()>` as
`app.remote::<Directory>(peer)`; put bounds on the `impl`, not on the struct.
Arguments and outputs travel as JSON by default (`wire = "json"`), or as
binary CBOR with `#[bombay::actor(remote, wire = "binary")]`, so each must be
a concrete type implementing `serde::Serialize` and `serde::Deserialize`. Every `&self` /
`&mut self` method of that impl is callable by every verified peer, so an impl
mixing `pub` and private methods does not compile: keep private helpers in a
separate `impl` block. Methods default to `OperationPermission::Send`
(`#[bombay(permission = "send")]`); annotate privileged methods with
`#[bombay(permission = "stop")]` (`OperationPermission::Stop`) or
`#[bombay(permission = "administer")]` (`OperationPermission::Administer`) so
caller requests (`RemoteCaller::call_with_permission`) and host route checks
(`RemoteProtocol::operation_permission`) both bind that permission.

Each method is also `ReadOnly` or `Mutating`
(`RemoteProtocol::operation_mutability`), and only `ReadOnly` methods exist on
a `RemoteFanOutRef`. A synchronous `&self` method with the `send` permission
defaults to `ReadOnly`; `&mut self`, `stop`, `administer` and `async fn(&self)`
methods default to `Mutating`. Mark an `async fn(&self)` that changes nothing
`#[bombay(read_only)]`, and a `&self` method with side effects
`#[bombay(mutating)]`. `read_only` does not compile on a `&mut self`, `stop` or
`administer` method.

`#[bombay(permission = ...)]` is rejected on non-remote actors and on items
other than `&self` / `&mut self` methods. A remote method cannot take the name of
one of `RemoteRef`'s own methods, which would shadow it: `with_timeout`,
`with_schema_version`, `via`, `with_expected_epoch`,
`with_duplicate_responder_policy`, `with_milestones`, `with_read_consolidation`
and `remote_caller`, nor `with_options` of `RemoteFanOutRef`. Each is a compile
error that names the method to rename.
`.actor(actor.expose())`, `.actor(actor.workers(n).expose())`,
`.actor(actor.workers(n).batch_workers(limits).expose())`,
`.actor(actor.workers(n).fair().expose())`, a rate-limited registration,
`.actor(actor.supervise().expose())` or
`.actor(actor.every(interval, tick).expose())` declares the actor's route once the
application starts; each also has `.expose_federated()`.
`.keyed_workers(..)` has no `.expose()`. An exposed registration needs an
identity: without an identity it does not compile, and two exposed
actors sharing one protocol name are refused at start
(`StartupError::DuplicateProtocol`). The exposed actor stays reachable locally
through the `ActorRef` that `app.actor(..)` returned.

`app.remote::<A>(peer_aid)`, where `peer_aid` is a `bombay::remote::NodeAid`
(re-exported from `bombay::ports::identity` alongside `AuthorizationDenial`,
`DeploymentId`, `ForwardingHop`, `ForwardingLimits`, `ForwardingProvenance`,
`ForwardingRefusal`, `IdentityStartupError` and `OperationPermission`), returns a
cloneable `RemoteRef`, the actor's generated remote client, with one async method
per actor method. `.with_timeout(duration)` overrides the default call wait
(`DEFAULT_CALL_TIMEOUT`), and `.via(gateway_aid)` routes every call on that
reference through a two-hop authenticated forwarding gateway (`C -> G -> T`),
allocating a fresh target runtime cache so switching routes never reuses
another route's cached runtime. Each method returns
`Result<Output, RemoteCallError<_>>`:

- `Protection`, `Refused` and `Denied` prove the method did not run (`Denied`
  is the target host's authenticated denial; pre-send forwarding provenance
  failures return `Refused(RemoteRefusal::Forwarding(_))`).
- `Overloaded` also proves it did not run: the target node authenticated that
  it shed the call under load, as an exposed pool with `.shed_on_full()`
  does. The node is reachable and its route stays cached, so a later attempt
  can succeed. A fan-out read counts it as a failed peer.
- `Uncertain` means it may have run: the request left this node and no
  verified reply arrived within the reference's timeout (`with_timeout`).

`RemoteRef<A>` names only the actor, not the identity provider, so an actor or a
library can hold one. A provider's error arrives as a `SharedError`, which keeps
the original value for `downcast_ref`. When `peer` is this node itself, a call
skips the network, but revocation, the method's permission and `authorize_inbound`
apply as for any caller.

### Calling another mesh

Nodes of another domain are not part of this mesh. A node lets them call an actor
with `.expose_federated()` instead of `.expose()`, which also exposes it to its own
mesh. The caller dials the node's address and names whom it expects there:

```rust,no_run
# #[cfg(feature = "remote")]
# mod dial_example {
use bombay::prelude::*;
use bombay::remote::NodeAid;

#[derive(Default)]
struct Catalog {
    items: Vec<String>,
}

#[bombay::actor(remote)]
impl Catalog {
    fn items(&self) -> Vec<String> {
        self.items.clone()
    }
}

# pub async fn host(identity: impl MeshIdentity) -> Result<(), Box<dyn std::error::Error>> {
let mut app = App::begin().identity(identity).open().await?;
let _catalog = app.actor(Catalog::default().expose_federated()).await?;
let app = app.ready().await?;
println!("listening on {:?}", app.bound_locators());
app.run_until_shutdown_signal().await?;
# Ok(())
# }

# pub async fn call(identity: impl MeshIdentity, host: NodeAid) -> Result<(), Box<dyn std::error::Error>> {
let app = App::begin().identity(identity).open().await?.ready().await?;
let catalog = app.dial::<Catalog>("catalog.example:7447", host).await?;
println!("{:?}", catalog.items().await?);
app.shutdown().await?;
# Ok(())
# }
# }
# fn main() {}
```

- The handshake succeeds only with the holder of `host`; anyone else at that address
  ends it with `DialError::Refused`. The address itself is not trusted.
- A dialed link reaches only the actors that node exposes with `.expose_federated()`.
  It carries nothing else of either mesh, and no `MeshAdmission` applies to it. The
  host still decides about each call in `authorize_inbound`.
- Dialing the same node at the same address again reuses the open link. The
  application keeps up to 16 links by default (`DEFAULT_MAX_DIALED_SESSIONS`; change it
  with `Network::with_max_dialed_sessions(max)` and read it with
  `Network::max_dialed_sessions()`) and closes the least recently used one to make
  room once its running calls end. A call over a closed link is refused, so dial again.
- To dial federated peers or build `RemoteRef` / `RemoteFanOutRef` handles inside an
  actor after `RunningApp` is consumed, clone `app.dialer()` (from `OpenApp` with an
  identity, or `RunningApp`); the returned `MeshDialer` offers
  `dial::<A>(locator, expected_aid).await`, `remote::<A>(peer)` and
  `remote_fan_out::<A>(peers)`.

Gateway forwarding is disabled by default. A meshed node opts in with
`App::enable_forwarding()` (using `ForwardingConfig::standard()`, which pairs
`DEFAULT_CALL_TIMEOUT` for Hop 2 with `DEFAULT_DISCOVERY_TIMEOUT` for target
discovery) or `App::with_forwarding(config)` with validated timeouts from
`ForwardingConfig::new(forward_timeout, discovery_timeout)`:

```rust,no_run
# #[cfg(feature = "remote")]
# mod forwarding_example {
use core::time::Duration;
use bombay::prelude::*;
use bombay::remote::{ForwardingConfig, NodeAid};

#[derive(Default)]
struct Counter {
    value: u64,
}

#[bombay::actor(remote)]
impl Counter {
    #[bombay(permission = "administer")]
    fn reset(&mut self, value: u64) -> u64 {
        self.value = value;
        self.value
    }
}

# pub async fn run(
#     gateway_identity: impl MeshIdentity,
#     custom_gateway_identity: impl MeshIdentity,
#     caller_identity: impl MeshIdentity,
#     gateway: NodeAid,
#     target: NodeAid,
# ) -> Result<(), Box<dyn std::error::Error>> {
let gateway_app = App::begin().identity(gateway_identity).enable_forwarding().open().await?;
let gateway_app = gateway_app.ready().await?;
let custom_gateway = App::begin().identity(custom_gateway_identity).with_forwarding(ForwardingConfig::new(
        Duration::from_secs(5),
        Duration::from_secs(2),
    )?).open().await?;
let custom_gateway = custom_gateway.ready().await?;
let caller_app = App::begin().identity(caller_identity).open().await?;
let caller_app = caller_app.ready().await?;
let _ = caller_app.remote::<Counter>(target).via(gateway).reset(0).await?;
caller_app.shutdown().await?;
custom_gateway.shutdown().await?;
gateway_app.shutdown().await?;
# Ok(())
# }
# }
# fn main() {}
```

Before verification the host checks the request's route and scope: its
deployment, node, runtime, tenant, controller, actor name, protocol and the
method's declared `OperationPermission` (`Send` by default, or `Stop` /
`Administer` from `#[bombay(permission = ...)]`; unknown methods and permission
mismatches are dropped unanswered). On a forwarded call, the gateway checks
deployment and two-hop `ForwardingProvenance`, verifies the original caller's
request proof, filters duplicate bursts through its bounded replay guard,
consults `authorize_forwarding` (dropping refused relays unanswered rather than
fabricating `Denied`), countersigns the unmodified request bytes and origin
proof with `bombay::ports::identity::ProofPurpose::Forward`, and relays the
target's first verified reply or denial verbatim. The target validates the
two-hop provenance, verifies both the gateway attestation and the original
caller's proof, checks its replay window against the original caller session
(never substituting the gateway), and runs `authorize_inbound` with the
original caller's `EvidenceClaims` and `RequestBinding` (`request.caller`,
`request.forwarding`) before passing the admitted `InboundCall`
(`InboundCall::caller`, `InboundCall::forwarding`) to `RemoteActor::dispatch`. Each request
carries a sequence, monotonic per target runtime, that the host checks against
its replay window before `authorize_inbound` and reserves only for an
authorized call, so a denied caller claims no replay session. A refused request
is dropped unanswered. A caller keeps reading replies past any unverifiable one
until a verified reply or denial arrives. Discovery is unauthenticated: a
deployment member answering for another node's AID can black-hole calls to it
(they end `Uncertain`) but cannot forge a reply. Shutdown withdraws every
route, answering accepted calls, then retires the actors and closes the session
last, so an actor still reaches its peers while it retires. `bombay::testing::SimulatedMeshIdentity` proves with a keyed SHA-256
digest for tests and examples.

### Topic actors

`actor.on_topic(topic, config, on_message)` registers a `Clone` method actor
as a `TopicActor`: the runtime delivers each verified publication of `topic`
to `on_message(&mut actor, TopicDelivery<Payload>)`, between the actor's calls
and one at a time. `on_message` returns `()`, an `Answer` or an
`ActorAnswer<Self>`, and the next publication is pulled only once that answer
ended, so a slow actor never queues more than its subscription's bounded
buffer.

`actor.on_replayable_topic(topic, config, checkpoints, on_message)` also
resumes from a `TopicCheckpointPort`:

- Each publisher's checkpoint is stored after the whole answer of a delivery
  ended, never before. A delivery or continuation that panics stores nothing,
  and that publication is delivered again.
- What the actor missed is fetched from its publisher's replay buffer and
  delivered first, in sequence, within `TopicHealingLimits`
  (`.healing(limits)`). A publisher with a stored checkpoint is asked as soon
  as the subscription opens, whether or not it publishes again. A publication
  that arrives after a gap waits for the ones before it. A publisher with no
  stored checkpoint is first heard of through a publication, and the earlier
  ones of that session are fetched from its first on.
- Publications a publisher no longer buffers stay missing, and the delivery
  after them reports the gap in `TopicDelivery::provenance()`.

`.on_notice(on_notice)` folds each `TopicNotice` into the actor:
`RejectedProvenance`, `CheckpointLoadFailed`, `CheckpointCommitFailed`,
`SubscribeFailed` and `Ended`. Without it, notices are dropped. Topic actors
are supervised by default, and a restart opens a fresh subscription;
`.restart_limit(maximum, window)` and `.unsupervised()` work as on a periodic
actor. A subscription that the application's identity refuses fails
`OpenApp::actor`. One that ends later, or does not open after a restart, reaches
`on_notice` and leaves the actor serving its calls.

### Publishing committed events

With `durable` as well, `bombay::remote::TopicProducer` publishes the committed
events of one aggregate family to a topic, and `OpenApp::topic_producer` hosts it. It
is a `ProjectionSink`, so its progress is checkpointed and a restart continues where
it stopped. It publishes nothing before `ready` declared the routes, so a subscriber
can reach the publisher before the first event leaves:

```rust,no_run
# #[cfg(all(feature = "durable", feature = "remote"))]
# mod topic_producer_example {
# use bombay_durable_drivers::memory as mnesis_inmemory;
use core::convert::Infallible;

use bombay::ports::identity::ProtocolName;
use bombay::prelude::*;
use bombay::remote::{TopicName, TopicProducerHosting};
use mnesis::{AggregateState, DomainEvent, Events, Handle};
use mnesis_inmemory::InMemoryStore;
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize, DomainEvent)]
enum OrderEvent {
    Paid { cents: u64 },
}

#[derive(Clone, Debug)]
struct OrderState;

impl AggregateState for OrderState {
    type Event = OrderEvent;

    fn initial() -> Self {
        Self
    }

    fn apply(self, _: &OrderEvent) -> Self {
        self
    }
}

#[mnesis::aggregate(state = OrderState, error = Infallible, id = String)]
struct Order;

struct Pay(u64);

impl Handle<Pay> for Order {
    fn handle(_: &OrderState, Pay(cents): Pay) -> Result<Option<Events<OrderEvent>>, Infallible> {
        Ok(Some(Events::new(OrderEvent::Paid { cents })))
    }
}

/// What subscribers receive, instead of the private event.
#[derive(Deserialize, Serialize)]
struct Payment {
    cents: u64,
}

# pub async fn run(identity: impl MeshIdentity) -> Result<(), Box<dyn std::error::Error>> {
let producer = ProtocolName::try_from(Box::<str>::from("payments")).expect("a valid name");
let topic = TopicName::try_from("orders/payments").expect("a topic name");
let payments = TopicProducerHosting::new(producer, ProjectionOwner::SingleProcess, topic);
let mut app = App::begin().store(InMemoryStore::new()).identity(identity).open().await?;
let orders = app.entity(Order).await?;
let published = app
    .topic_producer(payments, &orders, |event: &ProjectedEvent<OrderEvent>| {
        let OrderEvent::Paid { cents } = &event.event;
        Some(Payment { cents: *cents })
    })
    .await?;
let app = app.ready().await?;
println!("published up to {:?}", published.progress());
app.shutdown().await?;
# Ok(())
# }
# }
# fn main() {}
```

- An event for which the function returns `None` stays private.
- Delivery is at least once, in version order within each stream. Subscribers see
  repeats and deduplicate on `(TopicEvent::stream, TopicEvent::version)`. A mesh
  sequence number cannot do that, because a restarted producer starts a new
  sequence.
- Subscribers receive `TopicEvent<Payment>`. `TopicProducerHosting::publisher(config)`
  changes the publisher.

## Imports and sources

`bombay::prelude::*` holds the names the examples above use, among them
`App`, `ActorRef`, `ActorAnswer`, `Answer`, `PipeRefusal`, `ActorExt`,
`KeyedPoolRef`, `LocalCallError`, `Reply`, `Snapshot`, `SnapshotReader`,
`SnapshotWriter`, `SupervisionTreeReader`, `SupervisorGroup`, `StopOnShutdown`, `calls`, `BatchLimits`,
`BatchedCall`, `RatePolicy`, `PubSubHosting`, `PubSubRef`, `BreakerHosting`,
`BreakerRef`, `BreakerPermit`, `BreakerAttempt`, `BreakerCompletion`,
`BreakerRejection`, `BreakerAdmitError`, `BreakerHostingError`,
`BreakerReportError`, `BreakerSendError`, `BreakerTrySendError`, `ShutdownStanding`, with
`durable` `Decision`, `DurableState`, `DurableStateHosting`, `Entities`,
`EntityRef`, `Hosted`, `JobDraft`, `JobQueue`, `JobQueueHosting`,
`JobQueueSchema`, `JobSource`, `JobTimings`, `JobWorker`, `ProjectionHosting`,
`ProjectionOwner`, `ProjectionRef`, `ProjectionSink`, `ProjectionSinkHosting`,
`ReadOnlyEntities`, `ReadOnlyStateTable`, `SagaHosting`, `SagaRef`, `SinkRef`,
`StateCommand`, `StateEffect`, `StateTable`, `StateTableHosting`,
`StateTableSchema`, `StoreConfig`, `TableBatchBuilder`,
`TableChangeset`, `TableKey`, `TableProjectionHosting`,
`TableProjectionOwner`, `TableProjector` and `Transactions`, with `remote`
`MeshDialer`, `MeshIdentity`, `RemoteActor`, `RemoteProtocol`, `RemoteCallError` and
`RemoteRef`, and the
Behavior authoring vocabulary (`Actions`,
`BehaviorActed`, ...). Other names come from the crate root or
`bombay::behavior`. `bombay::ports` holds only contracts, and the local receipt
mint `Identity` is in `bombay::identity`.

| Topic | Source | Executed by |
| --- | --- | --- |
| `App`, `OpenApp`, `RunningApp`, shutdown | [`application/mod.rs`](../crates/bombay/src/application/mod.rs), [`open_app.rs`](../crates/bombay/src/application/open_app.rs), [`running_app.rs`](../crates/bombay/src/application/running_app.rs), [`lifecycle.rs`](../crates/bombay/src/application/lifecycle.rs) | [`tests/app.rs`](../crates/bombay/tests/app.rs) |
| Hosting: runtime, signals, blocking, time, snapshots | [`application/runtime.rs`](../crates/bombay/src/application/runtime.rs), [`signal.rs`](../crates/bombay/src/application/signal.rs), [`blocking.rs`](../crates/bombay/src/application/blocking.rs), [`time.rs`](../crates/bombay/src/application/time.rs), [`snapshot.rs`](../crates/bombay/src/application/snapshot.rs) | [`tests/host_runtime.rs`](../crates/bombay/tests/host_runtime.rs), [`tests/host_signals.rs`](../crates/bombay/tests/host_signals.rs), [`renamed-downstream`](../tests/renamed-downstream/tests/renamed.rs) |
| Method actors, calls, `Answer::then`, `Answer::pipe` | [`application/actor.rs`](../crates/bombay/src/application/actor.rs), [`application/answer.rs`](../crates/bombay/src/application/answer.rs), [`application/answer/pipe.rs`](../crates/bombay/src/application/answer/pipe.rs), [`bombay-macros`](../crates/bombay-macros/src/lib.rs) | [counter](../examples/counter/src/main.rs), [`tests/app_actor_answer.rs`](../crates/bombay/tests/app_actor_answer.rs), [`tests/answer_pipe.rs`](../crates/bombay/tests/answer_pipe.rs) |
| Pools | [`application/pool.rs`](../crates/bombay/src/application/pool.rs), [`application/keyed_pool.rs`](../crates/bombay/src/application/keyed_pool.rs) | [worker-pool](../examples/worker-pool/src/main.rs), [keyed-pool](../examples/keyed-pool/src/main.rs), [`tests/app.rs`](../crates/bombay/tests/app.rs) |
| Batching, rate limits, held calls | [`application/batch_pool.rs`](../crates/bombay/src/application/batch_pool.rs), [`application/rate_limited.rs`](../crates/bombay/src/application/rate_limited.rs), [`application/stash.rs`](../crates/bombay/src/application/stash.rs) | [`application_whitebox/`](../crates/bombay/tests/application_whitebox) |
| Circuit breakers (`BreakerHosting`, `BreakerRef`, `BreakerPermit`, `BreakerCompletion`, `BreakerAdmitError`, `BreakerHostingError`, `BreakerReportError`, `BreakerSendError`, `BreakerTrySendError`) | [`application/circuit_breaker.rs`](../crates/bombay/src/application/circuit_breaker.rs) | [`tests/app_inspect.rs`](../crates/bombay/tests/app_inspect.rs) |
| Local IPC, subprocess ports | [`http/local_ipc.rs`](../crates/bombay/src/http/local_ipc.rs), [`ports/process.rs`](../crates/bombay/src/ports/process.rs), [`local/process_port/`](../crates/bombay/src/local/process_port/mod.rs) | [`local/process_port/tests.rs`](../crates/bombay/src/local/process_port/tests.rs) |
| Publish and subscribe | [`application/pubsub.rs`](../crates/bombay/src/application/pubsub.rs) | [`application_whitebox/pubsub.rs`](../crates/bombay/tests/application_whitebox/pubsub.rs) |
| Supervision | [`application/supervision.rs`](../crates/bombay/src/application/supervision.rs) | [supervision](../examples/supervision/src/main.rs) |
| Supervisor groups | [`application/supervisor_group/`](../crates/bombay/src/application/supervisor_group/mod.rs) | [`tests/app_supervisor_group.rs`](../crates/bombay/tests/app_supervisor_group.rs), [`renamed-downstream`](../tests/renamed-downstream/tests/renamed.rs) |
| Inspection | [`application/inspect.rs`](../crates/bombay/src/application/inspect.rs), [`application/custody.rs`](../crates/bombay/src/application/custody.rs) | [`tests/app_inspect.rs`](../crates/bombay/tests/app_inspect.rs) |
| Templates | [`actors/actor_ext.rs`](../crates/bombay/src/actors/actor_ext.rs) | [actor-templates](../examples/actor-templates/src/main.rs) |
| Aggregates (`Entities<A>`, `EntityRef<A>`) | [`durable/aggregate.rs`](../crates/bombay/src/durable/aggregate.rs), [`application/aggregate.rs`](../crates/bombay/src/application/aggregate.rs) | [durable-entity](../examples/durable-entity/src/main.rs), [`tests/aggregate.rs`](../crates/bombay/tests/aggregate.rs), [`tests/entities_backend_erasure.rs`](../crates/bombay/tests/entities_backend_erasure.rs) |
| Projections, table projections, external sinks | [`durable/projection.rs`](../crates/bombay/src/durable/projection.rs), [`durable/table_projection.rs`](../crates/bombay/src/durable/table_projection.rs), [`durable/projection_sink.rs`](../crates/bombay/src/durable/projection_sink.rs), [`application/projection.rs`](../crates/bombay/src/application/projection.rs), [`application/table_projection.rs`](../crates/bombay/src/application/table_projection.rs), [`application/projection_sink.rs`](../crates/bombay/src/application/projection_sink.rs) | [`tests/app_projection.rs`](../crates/bombay/tests/app_projection.rs), [`tests/app_state_table_projections.rs`](../crates/bombay/tests/app_state_table_projections.rs) |
| Job queues | [`ports/job.rs`](../crates/bombay/src/ports/job.rs), [`durable/job.rs`](../crates/bombay/src/durable/job.rs), [`application/job_queue.rs`](../crates/bombay/src/application/job_queue.rs) | [`durable_whitebox/job_runner.rs`](../crates/bombay/tests/durable_whitebox/job_runner.rs), [`durable_whitebox/conformance/`](../crates/bombay/tests/durable_whitebox/conformance) |
| Sagas | [`durable/saga.rs`](../crates/bombay/src/durable/saga.rs), [`application/saga.rs`](../crates/bombay/src/application/saga.rs) | [`tests/app_saga.rs`](../crates/bombay/tests/app_saga.rs), [`tests/app_saga_faults.rs`](../crates/bombay/tests/app_saga_faults.rs), [`tests/durable_triad_scale.rs`](../crates/bombay/tests/durable_triad_scale.rs) |
| Operational state tables (`StateTable<T>`) | [`durable/state_table.rs`](../crates/bombay/src/durable/state_table.rs), [`application/state_table.rs`](../crates/bombay/src/application/state_table.rs) | [`tests/app_state_table_projections.rs`](../crates/bombay/tests/app_state_table_projections.rs) |
| Durable state (`StateEntities<M>`) | [`durable/durable_state.rs`](../crates/bombay/src/durable/durable_state.rs), [`application/durable_state.rs`](../crates/bombay/src/application/durable_state.rs) | [`durable_whitebox/durable_state_row.rs`](../crates/bombay/tests/durable_whitebox/durable_state_row.rs) |
| Transactions | [`durable/transaction.rs`](../crates/bombay/src/durable/transaction.rs) | [`durable_whitebox/`](../crates/bombay/tests/durable_whitebox) |
| Clustered entities | [`durable/sharding.rs`](../crates/bombay/src/durable/sharding.rs), [`domain/placement/`](../crates/bombay/src/domain/placement) | [`durable_whitebox/cluster.rs`](../crates/bombay/tests/durable_whitebox/cluster.rs) |
| HTTP | [`application/http.rs`](../crates/bombay/src/application/http.rs) | [axum](../examples/axum/src/main.rs) |
| Transport trust, dialing | [`remote/tls/`](../crates/bombay/src/remote/tls), [`domain/auth/tls_binding.rs`](../crates/bombay/src/domain/auth/tls_binding.rs), [`remote/dial.rs`](../crates/bombay/src/remote/dial.rs) | [`remote_tls_whitebox/`](../crates/bombay/tests/remote_tls_whitebox) |
| Remote | [`application/remote.rs`](../crates/bombay/src/application/remote.rs), [`remote/mesh.rs`](../crates/bombay/src/remote/mesh.rs), [`remote/forwarding.rs`](../crates/bombay/src/remote/forwarding.rs) | [remote-counter](../examples/remote-counter/src/main.rs), [`tests/remote_app.rs`](../crates/bombay/tests/remote_app.rs) |
| Deterministic simulation, `bombay::testing::sim` | [`testing/mod.rs`](../crates/bombay/src/testing/mod.rs), [`sim/`](../crates/bombay/src/sim/mod.rs) | its module doctest, [`tests/cluster_sim_transport.rs`](../crates/bombay/tests/cluster_sim_transport.rs) |
