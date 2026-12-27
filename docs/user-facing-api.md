# Bombay user-facing API

This guide describes the public surface of `bombay-rs` (library name `bombay`).
It is included in the crate's rustdoc, and its Rust blocks run as doctests.
When this prose and the source disagree, the source is right.

An application is one `bombay::App`: register actors on it, start it on a
Tokio runtime, talk to the actors through typed references, and shut it down.
Actors execute statically typed Behaviors from `bombay::behavior`; the runtime
owns mailboxes, addresses and tasks.

The default feature set is empty. `durable` adds `bombay::durable`, `axum` adds
`bombay::http` and `App::serve`, and `remote` adds `bombay::remote`. The crate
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
let app = App::new().actor(Counter::default()).start().await?;
let counter: ActorRef<Counter> = app.actor();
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

`ActorRef` answers those trait methods itself before its `Deref` reaches the
client, so an actor method of the same name would be unreachable. Its inherent
functions are associated, so they hide no actor method: `ActorRef::local`,
`forward`, `cast` and `try_tell`, each taking `&actor`.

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
let app = App::new().actor(Exchange { rates: Flat(3) }.workers(2)).start().await?;
let exchange: ActorRef<Exchange<Flat>> = app.actor();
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
let app = App::new().actor(Cache::default()).start().await?;
let cache: ActorRef<Cache> = app.actor();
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
let app = App::new().actor(Enricher::default()).start().await?;
let enricher: ActorRef<Enricher> = app.actor();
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

## `App` and `RunningApp`

| `App` call | Effect |
| --- | --- |
| `App::new()` | No actors, default mailbox capacity |
| `.mailbox_capacity(capacity)` | Bound every actor mailbox the application creates |
| `.store(store)` | With `durable`: the event store every aggregate uses |
| `.identity(identity)` | With `remote`: join the deployment's mTLS mesh in production mode |
| `.test_identity(identity)` | With `remote`: join the mTLS mesh allowing simulated test proofs |
| `.enable_forwarding()` / `.with_forwarding(config)` | With `remote` (after `.identity(..)` / `.test_identity(..)`): expose two-hop authenticated gateway forwarding routes |
| `.actor(registration)` | Register an actor, pool, supervised actor, exposed remote actor (`.expose()`), or aggregate |
| `.projection(hosting)` | With `durable` (after `.store(..)`): fold the store's log into an in-memory read model described by a `ProjectionHosting`; `.projection_with(build)` and `.projection_built(builder)` build it from the earlier registrations |
| `.table_projection(hosting)` | With `durable` (after `.store(..)`): fold the store's log atomically with its checkpoint into declared `StateTable`s (`TableProjectionHosting`, `O(1)` RAM); `_with` and `_built` build from earlier registrations |
| `.projection_sink(hosting)` | With `durable` (after `.store(..)`): stream `$all` batches into an external idempotent `ProjectionSink` (`ProjectionSinkHosting`, `O(1)` RAM); `_with` and `_built` build from earlier registrations |
| `.saga(hosting)` | With `durable` (after `.store(..)`): host an event-sourced saga described by a `SagaHosting`; `.saga_with(build)` and `.saga_built(builder)` build it from the earlier registrations |
| `.state_table(hosting)` | With `durable` (after `.store(..)`): host a mutable/TTL operational `StateTable` described by a `StateTableHosting`; `.state_table_with(build)` and `.state_table_built(builder)` build from earlier registrations |
| `.supervisor(group)` | Register a `SupervisorGroup`: several actors restarted together under one strategy |
| `.actor_built(builder)` | Register what a named `StartupBuilder` builds from the earlier registrations |
| `.install(subsystem)` | Add every registration of an `AppSubsystem`, in the order it declares them |
| `.external::<P>()` | Establish one external mailbox before startup |
| `.start().await` | Start registrations in call order |
| `.serve(address, router).await` | With `axum` (single-node, no `.identity(..)`): bind, start actors, serve HTTP until stop, and shut down |
| `.serve_until_shutdown_signal(address, router).await` | The same, and also drain and shut down on an operating-system signal |

Each `.actor` call extends the application's type, so
`RunningApp` knows every registration at compile time. Name the actor in the
binding, `let counter: ActorRef<Counter> = app.actor();`, and the compiler
infers the rest. The `_` in the turbofish form `app.actor::<Counter, _>()` is
the inferred position of `Counter` among the registrations.

A library exports its registrations as named types, so the application they
extend has a type another crate can write. A `StartupBuilder` builds one
registration from a `StartupContext`, which hands out references to the
earlier registrations. An `AppSubsystem` receives the `App` built so far and
returns it extended by any number of registrations. Both are generic over the
application (`Actors: Registrations<Identity>`, `Identity:
ApplicationIdentity`) and require an earlier actor with a
`HasActor<Actor, Index>` bound; the index parameters are always inferred where
`.actor_built(..)` or `.install(..)` is called. Their rustdoc holds one
complete example each.

`start` must be awaited inside a Tokio runtime; otherwise it returns
`StartupError::NoRuntime`. An actor type is registered at most once per
application, in any of its forms, a member of a supervisor group included; a
second registration fails with
`StartupError::DuplicateActor`, a second registration of one aggregate type
likewise, a pool of zero workers with
`StartupError::NoWorkers`, and a supervisor group whose scaled replacement
limit exceeds `u32::MAX` with `StartupError::UncountableRestarts`. Eager
registrations are checked before anything starts; when a deferred or runtime
declaration fails to start, everything already started is shut down and
joined, newest first, before `start` returns, and the error carries that
evidence in its `started` field.

| `RunningApp` call | Result |
| --- | --- |
| `actor::<A, _>()` | `ActorRef<A>`; looking up an unregistered `A` does not compile |
| `entities::<A, _>()`, `entity::<A, _>(id)` | With `durable`: backend-erased `Entities<A>` family handle or `EntityRef<A>` of aggregate `A`; looking up an unregistered `A` does not compile |
| `entities_read_only::<A, _>()`, `entity_read_only::<A, _>(id)` | With `durable`: the same handles without commands or lifecycle control |
| `projection::<P, _>()` | With `durable`: `ProjectionRef` of projector `P`, its read model and status; also on `PreparedApp` and `StartupContext` |
| `table_projection::<P, _>()`, `projected_table::<T, _>()` | With `durable`: `SinkRef<P>` progress/catch-up handle of table projector `P` and `ReadOnlyStateTable<T>` of any table declared in `P::Tables`; also on `PreparedApp` and `StartupContext` |
| `projection_sink::<S, _>()` | With `durable`: `SinkRef<S>` progress/catch-up handle of external sink `S`; also on `PreparedApp` and `StartupContext` |
| `saga::<S, _>()` | With `durable`: `SagaRef` of saga `S`, its cursor status and counts and its instances, read-only; also on `PreparedApp` and `StartupContext` |
| `state_table::<T, _>()`, `state_table_read_only::<T, _>()` | With `durable`: backend-erased `StateTable<T>` or `ReadOnlyStateTable<T>` for operational table `T`; also on `PreparedApp` and `StartupContext` |
| `remote::<A>(peer_aid)` | With `remote`: `RemoteRef<A, Id>` for actor `A` on peer `peer_aid`; requires `.identity(...)` |
| `launch(behavior).await` | Start one more raw behavior; returns its `ActorEndpoint` |
| `external::<P>()` | One external mailbox that receives protocol `P` |
| `call_to(&target, build).await` | One correlated call to a recipient |
| `inspect()` | A `SupervisionTreeSnapshot` of every started root actor and entity family; also on `PreparedApp` and `AppLifecycle` |
| `stop_handle()` | A cloneable `StopHandle` |
| `shutdown_signal()` | A cloneable `ShutdownSignal`: `is_triggered()`, or `wait().await` for what `stopped()` waits for; also on `PreparedApp`, `AppLifecycle` and `StartupContext` |
| `stopped().await` | Resolves on a stop request or when any started actor terminates |
| `shutdown().await` | Retire everything; `Ok(())` only when clean |
| `shutdown_with_report().await` | Retire everything; return the `ShutdownReport` |
| `run_until_shutdown_signal().await` | Wait for a signal or `stopped()`, retire everything, and return the `ShutdownTrigger`; also on `AppLifecycle` |

`StopHandle::stop` only resolves `stopped`; it shuts no actor down. The
request is latched: every `stopped` waiter, before or after it, resolves.
A `ShutdownSignal` can be cloned into tasks and actors, also from the `StartupContext`
before the application has started. It observes actors that start or launch later, and it
also resolves when the application is dropped. It keeps no actor alive.
Dropping a `RunningApp` without calling a shutdown method cancels its actors
without waiting for their retirement.

Shutdown requests each actor's stop in reverse start order and joins it before
requesting the next. Aggregate families retire after every actor.
`ShutdownReport::actors()` returns one `RetiredActor` per started actor, in
start order, with `actor()` (the Rust type name), `address()`, `retirement()`,
`notifications()`, `join_error()`, `unread_count()` and `unread::<Message>()`,
the messages its mailbox still held when it retired; each row covers the
descendants that actor created.
With `durable`, `families()` returns one `RetiredFamily` per registered
aggregate, with its `EntityMetrics`. `assessment()` combines every row into two
answers:
`retirement()` is `Established` or `NotEstablished`, and `failures()` is
`NoFailuresFound`, `FailuresFound` or `Incomplete`.

`shutdown()` returns `Ok(())` only when the combined assessment is
`Established` with `NoFailuresFound`; otherwise it returns
`ShutdownError::Unclean`. Both shutdown methods return
`ShutdownError::Unjoined` when the runtime lost an actor's join before any
retirement evidence existed. Both errors carry the complete report.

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
    let app = App::new().actor(Counter::default()).start().await?;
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
resolved first. When the process cannot listen for signals, the application is
still shut down, and `SignalShutdownError::Signal` carries both the listener's
error and the shutdown's own result. Once an application has listened, the
signals no longer end the process by themselves: a second Ctrl-C during the
drain is ignored. The signal items do not exist on iOS and Android.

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
let app = App::new().actor(Counter { value: 0, published: writer }).start().await?;
let counter: ActorRef<Counter> = app.actor();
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
| `Full` | A pool that sheds on overload had no room in its mailbox; nothing was delivered |
| `Refused(AdmissionRejection)` | A FIFO pool refused the call; no worker received it |
| `Returned(QueuedReturnReason)` | A FIFO pool returned the queued call; no worker received it |
| `KeyedRefused(KeyedAdmissionRejection)` | A keyed pool refused the call; no worker received it |
| `KeyedReturned(KeyedQueuedReturnReason)` | A keyed pool returned the queued call; no worker received it |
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
load, so a later attempt can succeed: `Full`, `Refused(BacklogFull)`,
`KeyedRefused(RoleBacklogFull)` and `KeyedRefused(BindingCapacityExhausted)`.

A call has no deadline of its own. Wrap it in `bombay::time::timeout` when one
is needed; expiry proves nothing about whether the method ran. Dropping a call
future after delivery gives up only the answer; the actor keeps running.

### Attempts that never wait

A call waits for mailbox capacity. At an external boundary that must shed load
instead (a `Service`, an Axum route, an orchestrator), attempt the mailbox:

| Attempt | Takes | On refusal returns |
| --- | --- | --- |
| `ActorRef::try_tell(&actor).method(..)` | a synchronous `-> ()` method's arguments | `LocalTrySendError<()>` |
| `ActorRef::local(&actor).try_send(message)` | the actor's message | `LocalTrySendError<Message>` |
| `EndpointRef::try_send(message)` | the protocol's message | `LocalTrySendError<Message>` |

`Ok(())` proves mailbox admission only: a pool can still refuse the call later,
and a dormant virtual actor's activation can still fail, both unreported.
`Full`, `Closed` and `Allocation` each prove the actor did not receive the
message, and `into_message()` returns it. Never attempt a mailbox inside an
actor method or a `Behavior` transition; emit `ActorRef::cast(&actor)` there.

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
let app = App::new().actor(Search.workers(4).backlog(16)).start().await?;
let search: ActorRef<Search> = app.actor();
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
- `ActorRef::local(&pool).recipient()` is `None` for a pooled actor: its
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
let app = App::new()
    .actor(
        Shard::default()
            .keyed_workers::<String>(2)
            .bindings(NonZeroUsize::new(16).expect("non-zero")),
    )
    .start()
    .await?;
let shards: KeyedPoolRef<Shard, String> = app.keyed_pool();
let alice = shards.for_key("alice");
assert_eq!(alice.bump().await?, 1);
assert_eq!(alice.bump().await?, 2);
app.shutdown().await?;
# Ok(())
# }
```

- `KeyedPooled` is for bounded-keyspace shard affinity: `.bindings(capacity)`
  bounds retained key-to-worker bindings (default
  `KeyedPooled::DEFAULT_BINDING_CAPACITY = 1024`, no LRU eviction; excess new
  keys fail with
  `LocalCallError::KeyedRefused(KeyedAdmissionRejection::BindingCapacityExhausted)`).
  For unbounded or evicting per-ID lifecycles, host an `#[mnesis::aggregate]`
  with `App::store`; for explicit `rebalance` / `unbind` control, launch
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
- `app.keyed_pool::<Actor, Key, _>()` returns a cloneable
  `KeyedPoolRef<Actor, Key>`, and `for_key(key)` projects a standard
  `ActorRef<Actor>` whose `ActorRef::local(&actor).recipient()` is `None`.
  Under `remote`, `.expose_keyed()` replaces `.expose()` and routes each call by
  its `#[bombay(route_key)]` parameter.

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
let app = App::new().actor(Ledger::default().supervise()).start().await?;
let ledger: ActorRef<Ledger> = app.actor();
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
let app = App::new().actor(periodic).start().await?;
let heartbeat: ActorRef<Heartbeat> = app.actor();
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
  actor also holds `App::start` until that answer ended, and a first tick that
  panics fails the start. A supervised one starts once its supervisor bound
  it, and a first tick that panics there is restarted within the restart
  limit.
- Periodic actors are supervised by default: a method or tick that panics
  restarts the actor and its timer from a clone of the registered state, under
  `PeriodicActor::DEFAULT_RESTART_LIMIT` or `.restart_limit(maximum, window)`.
  `.unsupervised()` lets it stop instead.

## Supervisor groups

`App::supervisor(group)` registers several actors under one supervisor that
restarts them together. `SupervisorGroup::one_for_one()`, `::one_for_all()`
and `::rest_for_one()` begin a group under that `SupervisionStrategy`; a group
is registered once it has at least one member.

| Member call | How the member is built, on the first start and on every restart |
| --- | --- |
| `.actor(member)` | From a clone of `member` |
| `.actor_factory(factory)` | By `factory()` |
| `.actor_with(build)` | By `build(&group)`, where `group.actor::<Peer, _>()` is the `ActorRef` of a member of the same group |

A member is a method actor or a periodic actor (`actor.every(interval, tick)`).
Each member is looked up by its own type, `app.actor::<Member, _>()`, and that
`ActorRef` stays valid across restarts. `group.actor::<Peer, _>()` names any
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
let app = App::new().supervisor(group).start().await?;
let inventory: ActorRef<Inventory> = app.actor();
let orders: ActorRef<Orders> = app.actor();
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
- `App::start` returns once every member has a ready worker. Calls a member
  did not answer, and calls that arrive while it has no ready replacement, end
  as `LocalCallError::Unanswered`.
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
  `ActorRef::recipient()` is `None` for a member.

## Inspecting a running application

`app.inspect()` returns a `SupervisionTreeSnapshot`: what the application runs
and what its supervisors and pools counted so far. It reads counters and
mailbox occupancy directly and sends no message to any actor.

| `SupervisionTreeSnapshot` field | Holds |
| --- | --- |
| `stop_state` | `ApplicationStopState::Active`, or `StopRequested` once a `StopHandle` or a signal requested the stop |
| `nodes` | One `ActorNodeSnapshot` per started root actor, in start order: one per registration and launched behavior, and for a pool a second one of kind `OutcomeSettler` |
| `families` | One `EntityFamilySnapshot` per virtual-actor family and hosted aggregate, in start order |

| `ActorNodeSnapshot` field | Holds |
| --- | --- |
| `name`, `address` | The registered actor type (for a group, its member types) and the root actor's address |
| `kind` | An `ActorNodeKind`: `Singleton`, `Supervised`, `Periodic`, `TopicSubscriber`, `SupervisorGroup`, `Pool`, `KeyedPool`, `DynamicSupervisor`, `OutcomeSettler` or `Launched`, with the limits it was configured with |
| `status` | An `ActorNodeStatus`: `Running`, `Retired`, `StoppedNormal`, `StoppedFailed` or `StoppedCancelled` |
| `mailbox` | The root actor's `MailboxSnapshot { depth, capacity, messages_processed }`; `None` once it no longer admits |
| `restarts` | Replacement workers that became ready, for supervisors and pools |
| `failures` | For a supervisor, the worker failures it observed (including a failure that exhausted the restart limit); for a pool, the worker roles it permanently gave up on |
| `unavailable_rejections` | Messages that arrived while a supervised actor or group member had no ready worker |
| `active_children` | Children a dynamic supervisor runs now |
| `pool_rejected`, `pool_returned` | Calls a pool refused because its queue rejected them or its mailbox was full, and calls it returned unrun after admitting them |
| `members` | For a group, one `GroupMemberSnapshot` per member in declaration order: `role_index`, `name`, `address`, `status`, `restarts`, `failures`, `unavailable_rejections` and `proxy_mailbox` |

An `EntityFamilySnapshot` holds the hosted type's `name`, its
`EntityFamilyKind` (`VirtualActors` or `DurableAggregate`), `active_residents`,
`activations`, `hydration_failures`, `launch_failures`, `capacity_refusals`,
`forced_retirements` and `peak_hydrations`.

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
let app = App::new().actor(Meter::default().supervise()).start().await?;
let meter: ActorRef<Meter> = app.actor();
assert_eq!(meter.advance().await?, 1);

let tree = app.inspect();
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

## Raw behaviors

An `impl` that defines `receive`, or whose attribute names an uninhabited
`message`, is a raw behavior. `#[bombay::actor]` reads the message type, and
an optional sender, from `receive`, and passes the arguments `sends`,
`births`, `error` and `creation_settlements` to the attribute of
`bombay::behavior`. A raw behavior registers as `actor.stop_on_shutdown()` or
`actor.finalize_on_shutdown(..)` and is looked up by that wrapped type, or starts later through
`RunningApp::launch`. A launched behavior needs `.stop_on_shutdown()` or
`.finalize_on_shutdown(..)` in its stack to accept the application's shutdown.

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
let mut app = App::new().actor(Doubler.stop_on_shutdown()).start().await?;
let registered = app.actor::<StopOnShutdown<Doubler>, _>();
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

- The `ActorRef` of a raw behavior dereferences to `LocalClient`, with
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
let app = App::new().store(InMemoryStore::new()).actor(Account).start().await?;
let alice = app.entity::<Account, _>("alice");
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
a shared namespace, or assigned authority. Registering an aggregate without
`.store` does not compile.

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
  seen.
- `state()` reads the current state without writing. `version()` reads the
  current stream version, without replaying events when the entity is cold, and
  `read()` returns both from one turn as `VersionedState { state, version }`.
- `read_only()` returns a `ReadOnlyEntityRef` (`Entities::read_only` a
  `ReadOnlyEntities`) that keeps only these reads and `hosting_epoch()`. Any
  command or lifecycle call on it does not compile. `StartupContext` and
  `RunningApp` both offer `entities_read_only` and `entity_read_only`.
- `issue_command_id`, `handle_with_id`, `recover` and `advance_window` expose
  command identities: a retry with the same identity and bytes returns the
  recorded answer instead of running again.
- `passivate()` and `retire()` retire the ID's actor; its next command
  rehydrates a fresh one.
- A store, codec or authority cause inside `EntityError<A>` is a `SharedError`,
  which keeps the original value: `cause.downcast_ref::<FjallError>()` returns it.
- `quiesce` needs `StoreConfig::with_migration()`, which compiles only when the
  assigned authority implements `MigrationAuthorityPort`. Without it `quiesce`
  returns `QuiesceError::MigrationUnsupported`.

Aggregates that share one store with dedicated streams share one key space, so
their IDs must not collide. `Hosted` (in the prelude) gives one aggregate its
own family on the shared store, `.actor(Account.family(name))`, and also offers
`namespace`, `capacity` and `directory` overrides. The
[durable Entity example](../examples/durable-entity/src/main.rs) hosts one
aggregate over `mnesis-fjall`.

`bombay::entity` keeps the identity, directory and lifecycle primitives
(`EntityId`, `DirectoryConfig`, `LocalDirectory`, `EntityRuntime`, ...) that
aggregate hosting is built on.

### Projections

A `Projector` folds the store's log into a read model. `App::projection` hosts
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
let app = App::new().store(InMemoryStore::new()).projection(turnover).start().await?;
let turnover = app.projection::<TurnoverProjector, _>();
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
- `projection_with` and `projection_built` build the hosting from earlier
  registrations, as `actor_with` and `actor_built` do for actors.
- `max_state_bytes(limit)` bounds the serialized byte size of the checkpointed
  in-memory state. During startup hydration or catch-up (including when an
  existing stored checkpoint exceeds a newly tightened `limit`), exceeding
  `limit` fails `App::start` (`StartupError::Projection`); once live, exceeding
  `limit` stops only the projection with `ProjectionStatus::Failed` without
  tripping `StoreFaultEscalation::FailClosedShutdown`. For unbounded secondary
  indexes that must live on disk in `O(1)` RAM, use `App::table_projection` or
  `App::projection_sink`.
- A projector or codec error stops only the projection. It publishes
  `ProjectionStatus::Failed`, keeps its last good state, and
  `ProjectionRef::failure` returns the cause. A store error also makes shutdown
  unclean, and stops the application under `StoreFaultEscalation::FailClosedShutdown`.

### Sagas

A `mnesis::Saga` is an aggregate that reacts to events other families commit.
`App::saga` hosts one: its cursor follows the store's log, offers each event to
the saga instance it correlates to, and publishes the commands the saga asks for
through an outbox transport:

```rust
# #[cfg(feature = "durable")]
# mod saga_example {
# use bombay_durable_drivers::memory as mnesis_inmemory;
use core::convert::Infallible;

use bombay::ports::identity::ProtocolName;
use bombay::ports::outbox::{
    OutboxDispatch, OutboxTransportPort, PublicationConfirmation, PublicationOutcome,
};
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

impl OutboxTransportPort for Charges {
    type Error = Infallible;

    async fn publish(&self, _dispatch: &OutboxDispatch) -> Result<PublicationOutcome, Infallible> {
        // Hand `_dispatch.intent().payload()`, the encoded `Charge`, to the charging system.
        Ok(PublicationOutcome::Confirmed(PublicationConfirmation::ExternalEffectConfirmed))
    }
}

# pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
let name = |raw: &str| ProtocolName::try_from(Box::<str>::from(raw)).expect("a valid name");
let billing = SagaHosting::new(Billing, name("billing"), Charges)
    .react_from_family::<OrderEvent, 0>(name("orders"));
let app = App::new().store(InMemoryStore::new()).saga(billing).start().await?;
let billing = app.saga::<Billing, _>();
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
  `SagaCursorStatus::Superseded`, stops reacting and publishing, and reports no
  failure.
- `react_from_family::<E, N>` names the saga's `React<E, N>` implementation.
  `react_from_family_events` reads only the named event types of a family, and
  two reactions may share a family when their names do not overlap.
- `SagaHosting::correlated` maps correlation keys to instance IDs with a
  `SagaCorrelator`; `with_router` chooses each command's outbox route with a
  `SagaRouter`. `checkpoint_every`, `snapshot_every`, `capacity`, `directory`
  and `idle_passivate_after` tune the cursor and the saga family. When the
  family is at `capacity`, the cursor retires the settled instance it used least
  recently (or another resident hosted by a `SagaRef` read) to host the next one.
- An event the saga rejects, or whose key maps to no instance, is counted in
  `SagaRef::rejected_count` or `SagaRef::unmapped_correlation_count`, kept in
  `SagaRef::last_refusal`, checkpointed at once and never offered again. The
  counts continue across restarts; `last_refusal` covers the current start only.
- `saga_with` and `saga_built` build the hosting from earlier registrations, as
  `actor_with` and `actor_built` do for actors.
- An error no retry resolves, or a panic in the saga's own code, stops only the
  cursor. It publishes `SagaCursorStatus::Failed` and `SagaRef::failure` returns
  the cause. An event or intent the codec cannot decode or encode leaves shutdown
  clean; every other cause makes it unclean. Only a store fault stops the
  application under `StoreFaultEscalation::FailClosedShutdown`.

### Operational state tables

State that is inherently mutable, ephemeral, range-indexed or TTL-expiring
(replay nonces, leases, delete-on-ack queues, mutable directory entries) shares
the application's store through `App::state_table` without append-only event
growth and without importing database drivers into domain crates:

```rust
# #[cfg(feature = "durable")]
# mod state_table_example {
# use bombay_durable_drivers::memory as mnesis_inmemory;
use bombay::prelude::*;
use mnesis_inmemory::InMemoryStore;

struct Nonces;

impl StateTableSchema for Nonces {
    const NAME: &'static str = "nonces";
}

# pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
let app = App::new()
    .store(InMemoryStore::new())
    .state_table(StateTableHosting::<Nonces>::new())
    .start()
    .await?;
let nonces: StateTable<Nonces> = app.state_table();
let key = TableKey::try_from(b"jti-1".as_slice())?;
let mut batch = TableBatchBuilder::new();
batch
    .expect(key.clone(), ExpectedEntry::Absent)
    .put(key.clone(), Bytes::from_static(b"seen"), Some(ExpiryTick::from_raw(60)));
nonces.commit(batch.build()?).await?;
let stored = nonces.get(&key).await?.expect("entry committed");
assert_eq!(stored.value.as_ref(), b"seen");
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

- `StateTable<T>` and `ReadOnlyStateTable<T>` (`nonces.read_only()` or
  `app.state_table_read_only::<T, _>()`) erase the store backend, so actors hold
  `StateTable<T>` directly.
- `get(&key)`, `scan(range, limit)` and `scan_expired(as_of, after, limit)` read
  entries and TTL-indexed expirations in deterministic key / `(expires_at, key)`
  order.
- `commit(batch)` evaluates all `TableBatchBuilder` preconditions
  (`expect(key, ExpectedEntry::Absent | Revision(..) | Present)`, where `Present`
  requires the row to exist at any revision) and mutations (`put`, `delete`,
  `delete_range`) atomically in one transaction. Proven CAS or size rejections return
  `StateTableError::Rejected(TableRejection)` without tripping store-fault
  escalation; pre-admission shutdown returns `StateTableError::Stopped`; and an
  adapter storage fault during commit returns `StateTableError::Uncertain` and
  escalates under `StoreFaultEscalation::FailClosedShutdown`.
- `StateTableHosting::<T>::new()` supports `.with_name(name)`,
  `.in_namespace(namespace)` and `.max_in_flight(capacity)`. The runtime drains
  all admitted operations before closing the store on shutdown.

### Disk-backed table projections

When a read model indexes an unbounded keyspace that cannot live as one cloned
struct in RAM, `App::table_projection` folds `$all` batches into one or more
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

    async fn plan_batch<'a>(
        &'a self,
        _tables: &'a ProjectionTables<'a, Self::Tables>,
        batch: &'a [ProjectedEvent<Self::Event>],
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
let app = App::new()
    .store(InMemoryStore::new())
    .actor(Directory)
    .table_projection(hosting)
    .start()
    .await?;
app.entity::<Directory, _>("dir-1")
    .handle(Bind { alias: "primary".to_owned(), owner: "owner-1".to_owned() })
    .await?;
let sink: SinkRef<AliasByOwnerProjector> = app.table_projection();
sink.catch_up(Duration::from_secs(5)).await?;
let table: ReadOnlyStateTable<AliasByOwnerTable> = app.projected_table();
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

- `TableProjectionOwner::SharedSingleCheckpoint` coordinates a shared durable
  checkpoint and shared projected tables across writers via optimistic
  checkpoint CAS; `TableProjectionOwner::ReplicaScoped(replica)` gives each
  replica its own durable checkpoint and replica-scoped table keys.
- `app.projected_table::<T, _>()` returns a `ReadOnlyStateTable<T>` only: the
  projector owns all writes to `P::Tables`, and registering the same table
  schema twice fails startup.
- Under `ProjectionSchemaPolicy::RebuildOnMismatch`, `ProjectionTables` masks
  stale pre-rebuild rows until the first atomic table-clear + checkpoint commit
  succeeds.
- Under any schema policy, multi-event batches that exceed the store's per-batch
  condition or mutation limits halve automatically and retry; a single event
  whose changeset alone exceeds those limits fails the projection.
- `SinkRef::catch_up(timeout)` awaits the store's MVCC readable-head watermark
  (`AllWatermarkStore::await_readable_head`) and resolves once every event
  committed before `catch_up` was called has been durably projected, giving
  read-your-own-writes consistency before querying `projected_table`.

### External projection sinks

For external search or analytics engines outside the event store (such as a
local full-text index), `App::projection_sink` streams `$all` batches to an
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
let app = App::new().store(InMemoryStore::new()).projection_sink(hosting).start().await?;
let sink: SinkRef<SearchIndexSink> = app.projection_sink();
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
  `catch_up(timeout)`, matching `app.table_projection::<P, _>()`. During
  startup catch-up, a sink error or panic fails `App::start`; once live, neither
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
App::new()
    .actor(Counter::default())
    .serve(address, |app| {
        Router::new().route("/increment", post(increment)).with_state(app.actor())
    })
    .await?;
# Ok(())
# }
# }
# fn main() {}
```

`App::serve(address, |app| router)` is strictly for single-node local HTTP
applications (leaving HTTP routing across instances to Kubernetes or an
external load balancer). Mesh nodes communicate natively through Zenoh actor
messages, so combining `.identity(..)` (or `.test_identity(..)`) with
`.serve(..)` does not compile; call `.start().await` on a mesh `App`. `serve`
binds the listener before any actor starts, starts the application, builds the
`bombay::http::Router` from the running application, and serves until
`stopped()` resolves. It then shuts the application down. `ServeError`
distinguishes `Bind`, `Startup`, `Serve` and `Shutdown`; a serving failure
still shuts the application down and carries that result.

`serve_until_shutdown_signal`, `serve_local_ipc_until_shutdown_signal` and,
with `remote`, `serve_client_ingress_until_shutdown_signal` serve the same way
and also drain on `SIGINT`, Ctrl-C or `SIGTERM`. They listen before they bind,
so a signal during startup ends serving as soon as it begins, and they return
the `ShutdownTrigger`. Their `SignalServeError` keeps what had stopped the
application: `Signal` means the process could not listen and nothing was
started, `Unprompted` carries a `ServeError` that nothing prompted, and
`Stopped` carries the trigger with the `ServeError` that followed it.

Draining waits for every request in flight, and a further signal does not end
it. Bound endless responses, such as event streams, with timeout middleware.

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
let app = App::new().identity(identity).actor(Counter::default().expose()).start().await?;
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

`App::new().identity(identity)` joins the application to its deployment's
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
`Network` exposes all three first-class Zenoh mesh roles (`NetworkLayout`):

- `Network::client(connect, deployment_roots)` (`NetworkLayout::Client`) —
  outbound-only edge/NAT'd client dialing routers or peers over mTLS with no
  listening port, while still exposing actors addressable by its `NodeAid`.
  Uses `ConnectStrategy::All` (dialing every listed address in one group) and
  `LinkKeepAlive::standard()` (10 s lease, 4 probes = 2.5 s outbound interval).
- `Network::client_with_strategy(connect, strategy, deployment_roots)`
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
- `Network::mobile_client(connect, deployment_roots)`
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
  unrelated to placement authority leases.
- `Network::peer(listen, connect, deployment_roots)` (`NetworkLayout::Peer`) —
  peer-to-peer mesh node listening, connecting, or both.
- `Network::router(listen, connect, deployment_roots)` (`NetworkLayout::Router`) —
  embedded mTLS Zenoh router forwarding traffic between clients and peers (and
  optionally dialing upstream routers) while optionally hosting its own exposed
  Bombay actors in the same `App`.

`.identity(..)` is callable once and selects `DeploymentMode::Production`,
which refuses an identity whose assurance is `SimulatedTestOnly`; the provider
never chooses its own mode. Tests and examples opt in to simulated proofs with
`App::new().test_identity(identity)` (`DeploymentMode::ExplicitTest`). A meshed
`App` starts with `.start().await` and cannot call `App::serve`.

`#[bombay::actor(remote)]` (or `remote = "name"`) on a method actor also
implements two traits. `RemoteProtocol` is the caller side: the protocol name,
schema version, typed client and each method's permission and mutability.
`RemoteActor` is the host side: dispatch and `.expose()`. A generic actor
implements `RemoteProtocol` for every type argument without the `impl`'s
bounds, so a caller-only node names `struct Directory<S = ()>` as
`app.remote::<Directory>(peer)`; put bounds on the `impl`, not on the struct.
Arguments and outputs travel as JSON, so each must be a concrete type
implementing `serde::Serialize` and `serde::Deserialize`. Every `&self` /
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
other than `&self` / `&mut self` methods, and remote method names cannot shadow
`RemoteRef`'s `with_timeout` or `via`.
`.actor(actor.expose())`, `.actor(actor.workers(n).expose())`,
`.actor(actor.supervise().expose())` or
`.actor(actor.every(interval, tick).expose())` declares the actor's route once the
application starts; without an identity it does not compile, and two exposed
actors sharing one protocol name are refused at start
(`StartupError::DuplicateProtocol`). The exposed actor stays reachable locally
through `app.actor::<A, _>()`.

`app.remote::<A>(peer_aid)`, where `peer_aid` is a `bombay::remote::NodeAid`
(re-exported from `bombay::ports::identity` alongside `AuthorizationDenial`,
`DeploymentId`, `ForwardingHop`, `ForwardingLimits`, `ForwardingProvenance`,
`ForwardingRefusal`, `IdentityStartupError` and `OperationPermission`), returns a
cloneable `RemoteRef` that dereferences to a typed client with one async method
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
let gateway_app = App::new()
    .identity(gateway_identity)
    .enable_forwarding()
    .start()
    .await?;
let custom_gateway = App::new()
    .identity(custom_gateway_identity)
    .with_forwarding(ForwardingConfig::new(
        Duration::from_secs(5),
        Duration::from_secs(2),
    )?)
    .start()
    .await?;
let caller_app = App::new().identity(caller_identity).start().await?;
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
route, answering accepted calls, closes the session and then retires the
actors. `bombay::testing::SimulatedMeshIdentity` proves with a keyed SHA-256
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
`App::start`. One that ends later, or does not open after a restart, reaches
`on_notice` and leaves the actor serving its calls.

## Imports and sources

`bombay::prelude::*` holds the names the examples above use, among them
`App`, `ActorRef`, `ActorAnswer`, `Answer`, `PipeRefusal`, `ActorExt`,
`KeyedPoolRef`, `LocalCallError`, `Reply`, `Snapshot`, `SnapshotReader`,
`SnapshotWriter`, `SupervisorGroup`, `StopOnShutdown`, with
`durable` `Decision`, `Entities`, `EntityRef`, `Hosted`, `ProjectionHosting`,
`ProjectionOwner`, `ProjectionRef`, `ProjectionSink`, `ProjectionSinkHosting`,
`ReadOnlyEntities`, `ReadOnlyStateTable`, `SagaHosting`, `SagaRef`, `SinkRef`,
`StateTable`, `StateTableHosting`, `StateTableSchema`, `StoreConfig`,
`TableBatchBuilder`, `TableChangeset`, `TableKey`, `TableProjectionHosting`,
`TableProjectionOwner` and `TableProjector`, with `remote`
`MeshIdentity`, `RemoteActor`, `RemoteProtocol`, `RemoteCallError` and
`RemoteRef`, and the
Behavior authoring vocabulary (`Actions`,
`BehaviorActed`, ...). Other names come from the crate root or
`bombay::behavior`.

| Topic | Source | Executed by |
| --- | --- | --- |
| `App`, `RunningApp`, shutdown | [`application/mod.rs`](../crates/bombay/src/application/mod.rs) | [`tests/app.rs`](../crates/bombay/tests/app.rs) |
| Hosting: runtime, signals, blocking, time, snapshots | [`application/runtime.rs`](../crates/bombay/src/application/runtime.rs), [`signal.rs`](../crates/bombay/src/application/signal.rs), [`blocking.rs`](../crates/bombay/src/application/blocking.rs), [`time.rs`](../crates/bombay/src/application/time.rs), [`snapshot.rs`](../crates/bombay/src/application/snapshot.rs) | [`tests/host_runtime.rs`](../crates/bombay/tests/host_runtime.rs), [`tests/host_signals.rs`](../crates/bombay/tests/host_signals.rs), [`renamed-downstream`](../tests/renamed-downstream/tests/renamed.rs) |
| Method actors, calls, `Answer::then`, `Answer::pipe` | [`application/actor.rs`](../crates/bombay/src/application/actor.rs), [`application/answer.rs`](../crates/bombay/src/application/answer.rs), [`application/answer/pipe.rs`](../crates/bombay/src/application/answer/pipe.rs), [`bombay-macros`](../crates/bombay-macros/src/lib.rs) | [counter](../examples/counter/src/main.rs), [`tests/app_actor_answer.rs`](../crates/bombay/tests/app_actor_answer.rs), [`tests/answer_pipe.rs`](../crates/bombay/tests/answer_pipe.rs) |
| Pools | [`application/pool.rs`](../crates/bombay/src/application/pool.rs), [`application/keyed_pool.rs`](../crates/bombay/src/application/keyed_pool.rs) | [worker-pool](../examples/worker-pool/src/main.rs), [keyed-pool](../examples/keyed-pool/src/main.rs), [`tests/app.rs`](../crates/bombay/tests/app.rs) |
| Supervision | [`application/supervision.rs`](../crates/bombay/src/application/supervision.rs) | [supervision](../examples/supervision/src/main.rs) |
| Supervisor groups | [`application/supervisor_group/`](../crates/bombay/src/application/supervisor_group/mod.rs) | [`tests/app_supervisor_group.rs`](../crates/bombay/tests/app_supervisor_group.rs), [`renamed-downstream`](../tests/renamed-downstream/tests/renamed.rs) |
| Inspection | [`application/inspect.rs`](../crates/bombay/src/application/inspect.rs), [`application/custody.rs`](../crates/bombay/src/application/custody.rs) | [`tests/app_inspect.rs`](../crates/bombay/tests/app_inspect.rs) |
| Templates | [`actors/actor_ext.rs`](../crates/bombay/src/actors/actor_ext.rs) | [actor-templates](../examples/actor-templates/src/main.rs) |
| Aggregates (`Entities<A>`, `EntityRef<A>`) | [`durable/aggregate.rs`](../crates/bombay/src/durable/aggregate.rs), [`application/aggregate.rs`](../crates/bombay/src/application/aggregate.rs) | [durable-entity](../examples/durable-entity/src/main.rs), [`tests/aggregate.rs`](../crates/bombay/tests/aggregate.rs), [`tests/entities_backend_erasure.rs`](../crates/bombay/tests/entities_backend_erasure.rs) |
| Projections, table projections, external sinks | [`durable/projection.rs`](../crates/bombay/src/durable/projection.rs), [`durable/table_projection.rs`](../crates/bombay/src/durable/table_projection.rs), [`durable/projection_sink.rs`](../crates/bombay/src/durable/projection_sink.rs), [`application/projection.rs`](../crates/bombay/src/application/projection.rs), [`application/table_projection.rs`](../crates/bombay/src/application/table_projection.rs), [`application/projection_sink.rs`](../crates/bombay/src/application/projection_sink.rs) | [`tests/app_projection.rs`](../crates/bombay/tests/app_projection.rs), [`tests/app_state_table_projections.rs`](../crates/bombay/tests/app_state_table_projections.rs) |
| Sagas | [`durable/saga.rs`](../crates/bombay/src/durable/saga.rs), [`application/saga.rs`](../crates/bombay/src/application/saga.rs) | [`tests/app_saga.rs`](../crates/bombay/tests/app_saga.rs), [`tests/app_saga_faults.rs`](../crates/bombay/tests/app_saga_faults.rs), [`tests/durable_triad_scale.rs`](../crates/bombay/tests/durable_triad_scale.rs) |
| Operational state tables (`StateTable<T>`) | [`durable/state_table.rs`](../crates/bombay/src/durable/state_table.rs), [`application/state_table.rs`](../crates/bombay/src/application/state_table.rs) | [`tests/app_state_table_projections.rs`](../crates/bombay/tests/app_state_table_projections.rs) |
| HTTP | [`application/http.rs`](../crates/bombay/src/application/http.rs) | [axum](../examples/axum/src/main.rs) |
| Remote | [`application/remote.rs`](../crates/bombay/src/application/remote.rs), [`remote/mesh.rs`](../crates/bombay/src/remote/mesh.rs), [`remote/forwarding.rs`](../crates/bombay/src/remote/forwarding.rs) | [remote-counter](../examples/remote-counter/src/main.rs), [`tests/remote_app.rs`](../crates/bombay/tests/remote_app.rs) |
| Deterministic simulation, `bombay::testing::sim` | [`testing/mod.rs`](../crates/bombay/src/testing/mod.rs), [`sim/`](../crates/bombay/src/sim/mod.rs) | its module doctest, [`tests/cluster_sim_transport.rs`](../crates/bombay/tests/cluster_sim_transport.rs) |
