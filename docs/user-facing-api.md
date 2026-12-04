# Bombay user-facing API

This is the existing API guide, with source and test pointers. Bombay owns the
application and runtime experience over Behavior and Behavior Actors. The
[developer experience coordination](prds/developer-experience.md) records the implemented
feature-branch inference and the remaining migration and release gates.
When prose and source disagree, verify the source and correct the prose.

Implementation status is separate from this target contract. Local application,
external interface, timer, Entity, supervisor, and worker-pool paths have
executable coverage. Async methods use a caller-owned Tokio host. The explicitly
owned `run_blocking` entry takes a configured Tokio Builder for current-thread
or multithread execution. Durability remains planned. PR387 merged the cold
remote Export/Node service; PR388 merged the outbound Client described below.
Complete remote acceptance remains open. The optional `remote`
feature also provides `remote::verify` for
provider-result custody. The merged ingress primitive adds `remote::try_retain`
for nonwaiting count retention (PR363). Neither supplies
authentication, actor admission or multi-node Application assembly.
Protected Counter transport regressions
live in Bombay's tests, built by the isolated transport-custody test package.
The local `examples/counter` and [remote Counter](../examples/remote-counter/README.md)
are separate applications. The remote example selects an explicit finite test
identity and refuses `production-required` before Node startup.
See the [source-backed inventory](prd-backlog/evidence.md). This guide is included in crate rustdoc. The entry fragments below
are owning doctests, awaiting the reconciled branch's complete verification; fragments labelled text or ignore omit surrounding
definitions and remain schematic. The source-bound application spellings are:

Start with an actor, its messages and `Application`. Add a policy to that actor
through `ActorExt`, or construct a queue, supervisor or pool through its owning
constructor. Types are inferred from the actual messages, workers and policy
values. Direct `Behavior` implementations and typed `Actions` remain available
when you need more control; the same ownership and failure contracts apply at
each layer.

| Boundary | Executable or compile-checked owner |
| --- | --- |
| Root execution, typed terminal, application children | [application topology example](../examples/application-topology/src/main.rs), [terminal projection tests](../crates/bombay/tests/terminal_projection.rs) |
| `run_with`, lifecycle, shutdown, exact terminal results | [paired execution tests](../crates/bombay/tests/run_with.rs) |
| Axum adapter | [Axum example](../examples/axum/src/main.rs), [HTTP tests](../crates/bombay/tests/orders.rs) |
| Advanced actor-space product and protocol hosts | [supervision example](../examples/supervision/src/main.rs), [host compile fixtures](../crates/bombay/tests/actor_spaces.rs) |
| `Machine`, timers, and `ActorExt` wrappers | [actor-template example](../examples/actor-templates/src/main.rs), [template application tests](../crates/bombay/tests/template_application.rs) |
| Actor facade and exact send lane | [counter example](../examples/counter/src/counter.rs), [macro parity tests](../crates/bombay/tests/macro_last_authoring.rs) |
| Exact external request and reply | [actor interface tests](../crates/bombay/tests/actor_interface.rs) |
| Node-owned remote request/reply and shutdown | [remote Counter](../examples/remote-counter/README.md), [process tests](../examples/remote-counter/tests/processes.rs) |
| Native Entity definition and application | [Entity example](../examples/entity/src/main.rs), [Entity application test](../crates/bombay/tests/entity_application.rs) |

## Entry boundary

`Application` owns a pure root and its declarations. `run`, `run_with`, and
feature-gated `run_axum` are inherent async methods. They acquire the currently
entered Tokio host when polled, and return original inputs with `TryCurrentError`
when no host is entered. Constructing their futures does not stage or start an
actor. Actors execute on that selected host; supplied Work executes where its
execution future is polled. Work and its output may borrow caller values and
need not be `Send`. Actor tasks keep their actual `Send + 'static` requirements.

### Work and retirement

Execution returns one report containing independent work, root retirement and
notification results. Borrowing or selecting work keeps every other result.
For a started application, Bombay awaits cleanup before returning this report; `cleanup()`
borrows the recorded result. The application still chooses when its root should
stop, through a domain command, a policy or `shutdown()`. Joining does
not itself request a stop, and dropping a future does not promise completed
asynchronous cleanup.
This executable fragment checks that complete handoff.
Ordinary actor composition uses the domain client/template path below; the
complete multi-node contract remains pending. The separate remote Counter uses
the explicit finite test profile described above.

```rust
# struct Service;
# #[bombay::actor(message = bombay::behavior::Never)]
# impl Service {}
# let host = tokio::runtime::Builder::new_current_thread()
#     .enable_all().build().expect("caller-owned host");
# host.block_on(async {
let service = bombay::actors::ActorExt::stop_on_shutdown(Service);
let outcome = bombay::Application::new(service)
    .run_with(|application| async move {
        let shutdown = application.shutdown();
        assert_eq!(shutdown, Ok(()));
        application.termination().await
    })
    .await
    .unwrap_or_else(|original| {
        drop(original);
        panic!("the application must start");
    });
let bombay::CompletedApplicationWork {
    output: termination,
    retirement,
} = outcome.try_into_completed()
    .unwrap_or_else(|original| {
        drop(original);
        panic!("the work must complete");
    });
let report = retirement.root_report().expect("the joined root published its report");
assert_eq!(report.retirement(), bombay::RetirementAssessment::Established);
assert_eq!(report.failures(), bombay::ActorFailureAssessment::NoFailuresFound);
retirement.cleanup().as_ref().expect("independent work cleanup");
let bombay::RootRetirement { retirement: root, .. } =
    retirement.retirement().as_ref().expect("actual joined native root");
let notifications = retirement.notifications().as_ref().expect("actual notification transfer");
assert!(notifications.termination.is_ok());
assert!(notifications.retirement.is_ok());
assert_eq!(termination, Ok(bombay::prelude::Exit::Normal));
assert_eq!(root.completion(), Some(&bombay::Completion::Stopped));
# });
```

A no-birth root infers `Never` descendants and `Vec<Never>` child failures.
When root construction needs an exact recipient, establish it through an affine
`ApplicationScope` first. Consuming that scope declares one root and keeps early
endpoints and later clients on the same allocation source. Missing-host,
staging and prepared-setup rejection retain that namespace with the original
inputs. A prepared retry uses the returned scope's `with_topology` method.

```rust
# type Announcements = bombay::behavior::MessageProtocol<bombay::MailAddr, u64>;
# struct Service { ready: bombay::behavior::EstablishedRecipient<Announcements> }
# #[bombay::actor(message = bombay::behavior::Never,
#     sends = { announcements: Vec<bombay::behavior::EstablishedDelivery<Announcements>> })]
# impl Service {
#     fn init(&mut self) -> bombay::behavior::BehaviorActed<Self> {
#         Ok(bombay::behavior::Actions::cont().send_announcements(
#             bombay::behavior::EstablishedDelivery::new(self.ready.clone(), 42)))
#     }
# }
# let host = tokio::runtime::Builder::new_current_thread()
#     .enable_all().build().expect("caller-owned host");
# host.block_on(async {
let scope = bombay::ApplicationScope::new();
let mut announcements = scope.external::<Announcements>().expect("early endpoint");
let root = bombay::actors::ActorExt::stop_on_shutdown(Service {
    ready: announcements.recipient(),
});
let outcome = scope.with_root(root).run_with(|application| async move {
    let announcement = announcements.receive().await.expect("root ready");
    let shutdown = application.shutdown();
    assert_eq!(shutdown, Ok(()));
    announcement.message
}).await.unwrap_or_else(|original| {
    drop(original);
    panic!("original application must start");
});
let bombay::CompletedApplicationWork {
    output: announcement,
    retirement,
} = outcome.try_into_completed().unwrap_or_else(|original| {
    drop(original);
    panic!("complete original outcome");
});
retirement.cleanup().as_ref().expect("independent work cleanup");
let bombay::RootRetirement { retirement: root, .. } =
    retirement.retirement().as_ref().expect("actual joined native root");
let notifications = retirement.notifications().as_ref().expect("actual notification transfer");
assert!(notifications.termination.is_ok());
assert!(notifications.retirement.is_ok());
assert_eq!(announcement, 42);
assert_eq!(root.completion(), Some(&bombay::Completion::Stopped));
# });
```

For child graphs, one `topology!` declaration selects the closed actor-indexed
schemas through `Application::with_topology(root, declaration::Topology::new())`.
The actual actor, staging failure and descendant custody are inferred by
`run` and `run_with`. Generated products and exhaustive enums permit borrowed
inspection and consuming matches; unmatched sums remain complete owned values.
The [topology tests](../crates/bombay/tests/application_topology.rs) and
[existing custody journeys](../crates/bombay/tests/application_terminal_custody.rs)
execute these paths. No default policy or dummy capability fills an unused lane.

Finite singleton chains infer their actors from the constructed root and its
births. A fixed supervisor declares the root-to-proxy and proxy-to-worker
relationships once. The complete declaration and its owning constructor are in
the [supervision example](../examples/supervision/src/main.rs).

The [executed supervisor](../crates/bombay/tests/application_topology/supervision.rs)
uses the owning constructor directly, without composed return aliases. For
recursive classes with named child roles, `node for Node { ... }` names the
nominal actor owning those roles and derives its actual wrapped type. Cold
members or multiple root roles use `root: Root { ... }`; the constructor still
supplies root decorations. These anchors contain domain types, with no spaces,
structural positions or retirement enums. Rust rejects inconsistent incoming
actors, forged roles and missing report lanes. The
[recursive tests](../crates/bombay/tests/application_topology/recursive.rs)
exercise both wrapper orders and complete failure/retirement custody.

Cold classes also infer their actor types from `.child(role, actor)`. The
declaration names each member role and its class; the constructed actors supply
their actual wrapper types.

The [native timer journey](../crates/bombay/tests/native_timer_retirement.rs)
constructs both actual wrapper orders and consumes every original retirement
with this declaration. [Cold-member tests](../crates/bombay/tests/cold_member_retirement.rs)
cover equal actor types with distinct logical hosting, nested descendants,
recursive creation and original initialization-refusal custody. Recursive cold
classes use the same nominal role-owner rule; their wrapped types stay inferred.
Finite descendants of cold members are inferred from their actual birth types too.
The [cold-descendant journey](../crates/bombay/tests/inferred_cold_descendants.rs)
executes creation, its same-action reply and complete retained actor state without
a wrapped child alias or application-written retirement enum.

Entity families are independent hydrated roots in that same declaration. Its
`hosts` section names the external protocols, and `families` names each role
and its definition. The complete declaration lives with its
[two-family journey](../crates/bombay/tests/entity_application.rs).

Runtime0.5.0 publishes the Entity spelling below, including derived child
failures and `EntityRetirement<D>`. Runtime0.4.0 requires the independent
`ChildFailures` declaration and fourth activation-error type parameter.

The definitions supply their actual `Behavior`; protocol hosts remain explicit
logical address-space choices. A definition with children selects the generated
`ProfileRetirements` as `Terminal`. Native child failures are derived as
`Vec<<Self::Terminal as RetirementSchema>::Failure>`; definitions do not choose
a second carrier. Its hydration and consuming retirement callbacks retain those
exact values. `EntityRetirement<MyDefinition>` names the complete native joined
result, including its original task join error; the runtime report remains
separate. Definitions with the same payload types share that result type, so
existing retirement delegation needs no conversion. The raw acquired
`ActorRetirement` is a different product and stays distinct.
`EntityActivationError<Hydration, Behavior, Terminal>` preserves
the same native child-failure carrier in its launch alternative. The [two-family journey](../crates/bombay/tests/entity_application.rs)
executes simultaneous hydration, refusals, reactivation and child retirement.
Declaring a family class starts no task; `.entity_family(role, definition, directory, capacity)`
supplies its real policy and owned definition.

The successful outer result owns one `ApplicationOutcome`. Its `root_report()`
returns the runtime-issued assessment of the root and its owned subtree. It
remains available after Work finishes and after `try_into_completed()` transfers
the business value. `None` means no report was published. Root retirement and
failure evidence are separate; work, notifications and Entity families retain
their independent results. Reading the report consumes no detailed custody.
Its `work()`,
`retirement()` and `notifications()` methods borrow the original independent
results. An Entity application also selects a family with `family(role)`,
without naming its product position. The borrowed `FamilyRetirement` exposes
`shutdown()`, `metrics()` and the original `disposal_failure()`. Receiving
failure is returned as the original `RecvError`, never as an empty family.

The work phase is `WorkOutcome`; its presence does not imply actor completion
or erase initialization refusal. Its closed alternatives retain the actual
phase and values:

- `StagingRejected` returns the actual cold partial product (`EntityStagingRejection` for entity-capable local and `Node` execution).
- `Unstarted` returns the untouched application and its actual cold Work. Supplied
  Work is bare; no-work remains `None`; cold HTTP uses unit while its original
  application, Router and address remain in the application-input product.
- `Prepared` returns the actual prepared Actor/Spaces/ApplicationScope product, original Work,
  and the actual cleanup result, before actor ownership transfer.
- `NotInvoked` returns original Work, the startup receiving error when
  present, and the independent cleanup result.
- `Completed` returns the original supplied output and independent cleanup.
  No-work completion returns `None` without a fabricated callable.
- `Interrupted` retains cleanup when the Work publication does not provide an
  owned result; it does not infer whether an actor existed from channel closure.

Use `work_output()` to borrow completed work and `cleanup()` to borrow the
independent cleanup Result. `try_into_completed()` consumes a completed outcome
into `CompletedApplicationWork { output, retirement }` even when cleanup failed. The named
`ApplicationRetirement` retains cleanup, root report, root retirement, notifications and
families independently. Another phase returns the entire original report in
`Err`, including every receiving result. These operations require no `Clone`, `Debug`
or `Send` bound on caller values and do not classify actor success. The
[counter](../examples/counter/src/main.rs) exercises owned consumption;
[result tests](../crates/bombay/tests/application_outcome.rs) cover every phase,
move-only values, cleanup failure and actual startup refusal.

No supplied Work uses `Option<Never>` with `None` for both Work and output.
`Completed { output: None }` records an acquired startup grant without supplied
Work. For supplied Work, `output` is the original bare `WorkFuture::Output`. A user
`Err(error)` or `None` remains that exact output. The framework adds no `Some`
layer and cannot fabricate absence when the supplied output type is unit.

Work-phase cleanup is `Result<(), ApplicationCleanupError>`.
`PublicationClosed(RecvError)` retains the original cleanup-publication receiving
error; `TaskFailed(JoinError)` retains the actual cleanup task error. Alongside
the work outcome, `root_receiving` is
`Result<RootRetirement<Owner, ActorRetirement<Actor, Terminal, ChildFailures>>, RecvError>`,
whose named `origin` field keeps the exact `RootOrigin<Owner>` beside the complete joined
native `retirement`,
and `notification_receiving` is `Result<ActorNotificationReceipts, RecvError>`.
The two named notification fields, `termination` and `retirement`, each retain
success or their own original `RetirementNotificationError`. Acquired native and
notification receipts survive a later cleanup-task failure. A closed receipt
retains its actual receiving error; it cannot establish an absent actor or
invent a `JoinError`. The native root's `ActorTaskFailed(JoinError)` separately
owns actor-task failure. `Terminal` is the descendant destination.
The root stays raw. A derived application sum receives its exact owned pair:
destructure `RootRetirement { origin, retirement }` and call `(origin, retirement).into()`. `ProjectTerminal<Origin, Actor>`
is the native interpreter port: its associated `Descendants` selects the child
retirement tree before launch, independently of the projected report. Explicit
native policies retain their original task context and failure causes.
`ApplicationOutcome`, `ApplicationParts`, `ApplicationRetirement`,
`CompletedApplicationWork`, `CompletedWork`, `EntityStagingRejection` and `WorkOutcome`
are explicit `bombay` root imports, not prelude exports. Ordinary construction infers them.
For owned inspection of every work phase, `into_parts()` consumes an `ApplicationOutcome`
or `ApplicationRetirement` into `ApplicationParts { disposition, root_report, root, notifications, families }`,
specializing `disposition` to the work phase or cleanup result respectively; root-only
applications own `()` for `families`. `WorkOutcome::try_into_completed()` then returns
`CompletedWork { output, cleanup }` only, because the other results have already
transferred to the caller. Ordinary inspection uses the named methods.

Advanced custom hosting supplies `RootRegistration` for its physical root
namespace and `ApplicationTopology` for complete custody. A custom accessor's
failure remains an actual setup failure: receiving preserves the original
callable and prepared actor for retry in that same namespace. Custom native
child presentation uses the existing `NativeChild` and sealed
`EstablishNativeChild` interpreter ports; it must retain the complete retirement
and actual native task context. The [completion and receiving tests](../crates/bombay/tests/completed_application_receiving.rs)
exercise panicking host access, distinct actor/caller executors, original
allocation return, and partial family-cleanup cancellation. Ordinary application
assembly uses the generated topology above. A manual namespace that executes
native actors also implements `NativeHost`, returning its selected `Runtime`
by reference. Pure hosting metadata does not require that execution capability.

## Application services

For application effects such as opening a file, keep the request in an explicit
`Actions` lane. Its `ExternalRequest::Interpreter` names the concrete interpreter
that owns the operation; its existing `ActionItem` and `InterpretItem` contracts
retain the original request, acquired reply and complete rejection.

A leaf application selects service setup with
`Application::new(actor).with_interpreter(factory)`. A function or closure can
create each actor's services; named settings implement `InterpreterFactory`.
For a child graph, add `interpreter: Config;` to the existing `topology!`
declaration and pass the settings to `Topology::new(config)`. Root, fresh
children, cold actors and Entity actors each receive their own interpreter.
Their concrete service may be non-`Sync`; its shared setup is `Send + Sync`.
`Runtime` selects these native capabilities and construction, not an executor.

Application retains the topology and handles its sharing. Service setup borrows
the retained settings through `InterpreterFactory::create(&self)`. Ordinary
application code does not build an Arc, Runtime or custom native host to obtain
this behavior. This is internal borrowing of settings supplied to Application;
it does not promise that arbitrary caller-local references can enter actor tasks.
The [public API audit](public-api-audit.md#ordinary-application-review-2026-11-19)
records the remaining consistency and lifetime questions.

Service setup happens after successful pure initialization, before address
commitment and initialization effects. Dropping and recreating a pending native
activation preserves its original interpreter and initialization actions.
Ordinary applications retain their standard capabilities without supplying a
setup function. Even when the declared interpreter is `()`, custom requests
require explicit service setup; absence grants no custom interpretation capability.

The [file/environment journeys](../crates/bombay/tests/application_services.rs),
[configured descendants](../crates/bombay/tests/configured_descendants.rs) and
[service startup failure tests](../crates/bombay/tests/interpreter_startup.rs) execute
this path with complete rejection and retirement. The
[unit interpreter tests](../crates/bombay/tests/interpreter_selection.rs) prove
that explicit unit services can perform real IO while missing or wrongly owned
interpreters remain statically denied.

Use `ActorRetirement::completion()` to borrow the normal stop or exhaustion
reason. Failure and owner cancellation return `None`; inspection leaves the
complete retirement untouched. A normal actor completion can coexist with
child or late-joined capability failures, which remain in `custody()`.

Use `ActorRetirement::behavior()` to borrow retained actor state before
choosing how to consume the complete retirement. State is available in normal
completion and failure alternatives; its presence does not imply success.
`ActorTaskFailed`, `Panicked` and `Cancelled` have no retained actor and return
`None`. Inspection preserves every cause, effect, unread message and child
value in the original retirement. Existing matches remain appropriate when
your decision needs an unavailable alternative's original values.

`ActorRetirement::custody()` borrows the common `ActorCustody` product: actor
state, unread control/user messages, descendants, child failures and acquired
runtime values. Allocation refusal happens before this product exists; its
original actor is still available through `behavior()`. Executor outcomes
without returned actor state also have no custody product. Presence never
certifies successful completion.

`ActorRetirement::outcome()` borrows the exact primary `RetirementOutcome` with
the same availability as `custody()`. Match its domain variant to inspect a
behavior error, rejected effects, normal completion or another retained phase.
Inspection leaves the original cause and every other value owned by the retirement.

`try_into_custody()` consumes a retained retirement into
`RetainedActor { custody, outcome }`. Read or move `custody.behavior`,
`custody.user` and `custody.descendants` directly; initialization progress,
interpretation, source progress, settlements and the primary error belong to the
typed outcome. When custody is unavailable, the method returns the complete
original retirement for the application's decision.

Migration: match `RetirementOutcome::Completed` after consuming `RetainedActor`, rather
than the former `ActorRetirement::Completed` variant. The 20 retained primary
phases and four alternatives without runtime custody preserve all 24 logical
outcomes and their original values.

Supplied Work receives the activated application's concrete handle. Its typed
client sends domain commands and receives their separate replies.

Returning from Work does not request shutdown. The root's concrete Behavior
must accept or transform `ShutdownRequested`; topology does not select policy.
`ApplicationHandle::client()` creates a root-bound client with typed reply
receiving; its protocol can be inferred from the domain reply capability.
`sender()` creates a one-way root sender with a fresh identity and no reply
mailbox. Its target keeps its own lifetime when the sender is dropped. For an
exact local recipient, `sender.try_send(command)` attempts admission without a
capacity wait and returns the complete command in `Full` or `Closed`. Stable
Entity references use asynchronous `send`, which can resolve and hydrate them.
`shutdown()` and `termination()` delegate to the existing lifecycle
owner. Request acknowledgement, observed termination and joined cleanup remain
distinct. `lifecycle()` remains the explicit projection when another consumer
needs only lifecycle authority. Clients and senders gain no such authority.

```text
let mut client = application.client()?;
client.send(CounterMessage::Increment).await?;
client.send(CounterMessage::Read(client.recipient())).await?;
let reply = client.receive().await;
```

Reply mailboxes keep a bounded default of1,024 slots. Select a smaller limit
once on the application or its pre-root scope:

```text
let replies = bombay::MailboxCapacity::new(8)?;
let application = bombay::Application::new(root).client_capacity(replies);
// Or select the limit before establishing early endpoints:
let scope = bombay::ApplicationScope::new().client_capacity(replies);
```

This limit applies to subsequently established external actors, bound clients
and exported interfaces. Changing a scope/application setting does not resize an
existing endpoint. Communication rounds a positive minimum up to a power of two
with floor2: requesting3 means4 effective slots, available through `get()`.
Zero or a requested minimum above 2^30 returns `MailboxCapacityError` with the original
minimum, before mailbox allocation. Closing admission preserves accepted replies;
`try_send` returns the original input when full or closed.

Select actor mailboxes independently on the same application:

```text
let messages = bombay::MailboxCapacity::new(32)?;
let replies = bombay::MailboxCapacity::new(8)?;
let application = bombay::Application::new(root)
    .mailbox_capacity(messages)
    .client_capacity(replies);
```

The actor limit follows the root, fresh children, cold members and Entity actors,
including their descendants. `ApplicationScope::mailbox_capacity` selects the
same limit before root assembly. Configuration survives rejected startup with
the original application. Existing control events and shutdown remain independent
of user mailbox saturation. A mailbox bound covers queued user messages; pending
senders, actor-owned state and retained retirement values can consume additional
memory. Pool backlogs and Entity hydration/resident limits remain separate choices.
The [actor capacity witnesses](../crates/bombay/tests/actor_capacity.rs) exercise
native roots, fresh children, Entity family propagation and complete custody.
The [capacity witnesses](../crates/bombay/tests/client_capacity.rs) exercise
saturation, prefix draining, exact rejection, shutdown and missing-host retry.

The [FIFO pool](../examples/worker-pool/src/main.rs) uses this root-bound path;
the [counter](../examples/counter/src/main.rs) reads through a correlated call.
[Client regressions](../crates/bombay/tests/application_clients.rs) preserve
real sender identity, move-only rejections, accepted replies and both wrapper
orders; compile denials prevent cloned receiving, forged construction,
wrong-root messages and lifecycle authority.

The root is the default target. Select another exact actor recipient or stable
Entity reference once with `application.client_to(target)` or
`application.sender_to(target)`. The same client methods apply; a selected
target keeps its own exact-incarnation or Entity admission contract. If endpoint
allocation fails, both constructors return `ClientTargetError { target, cause }`,
retaining the original target beside the allocation cause for recovery or retry:

```text
let account = application.entities(AccountsRole).entity(account_id);
let sender = application.sender_to(account)?;
sender.send(command).await?;
```

For genuinely shared reply receiving across targets, `application.external()`
establishes the existing affine `ExternalActor` directly; each `caller.send(&target,
command)` makes its target choice explicit. `ActorInterface<Api>` remains the
named product for exported capabilities outside the application callable and
provides the same `client_to`/`sender_to` constructors. Exporting a target never
exports its lifecycle authority. No universal request/reply convention is inferred
from arbitrary domain commands.

### Correlated calls

A command that needs one answer carries a `Reply<Value>` field. The caller forms
the command from a fresh reply token and awaits the answer:
`application.call(build)` targets the exact root, `application.call_to(&target, build)`
an exact recipient or stable Entity reference, `entity.call(&application, build)`
an Entity through the handle's allocator, and `actor_ref.call(from, build)` an exact
local actor from an explicit typed origin. The responder emits
`reply.respond(value)` or `reply.decline()` in a named
`InterpreterRequests<ReplyToCaller<Value>>` lane; the interpreter publishes the
answer outside the fold. One slot per call is the correlation, so overlapping
calls cannot exchange answers and no reply protocol or caller mailbox is declared.

`CallError::Refused` keeps the target's native refusal with the complete original
command; an application call also returns the uninvoked builder when no caller
identity can be allocated. `CallError::Declined` is the responder's explicit
answer. Dropping or retaining an unused `Reply` publishes nothing, so the call stays
pending; select a deadline with `tokio::time::timeout` or end the wait on
`application.termination()`. Neither proves non-execution. Dropping a call after
admission surrenders only the answer; it cannot recall the command or its effects.

A root call with a caller-selected deadline, then a wait that also ends on the
root's observed termination, giving a ready answer priority:

```rust
use bombay::prelude::*;
use core::time::Duration;

enum Command {
    Double { value: u64, reply: Reply<u64> },
}

struct Doubler;

#[bombay::actor(sends = { replies: bombay::behavior::InterpreterRequests<ReplyToCaller<u64>> })]
#[allow(clippy::unnecessary_wraps, reason = "the fold returns typed actions")]
impl Doubler {
    fn receive(&mut self, command: Command) -> BehaviorActed<Self> {
        let Command::Double { value, reply } = command;
        Ok(Actions::cont().send_replies(reply.respond(value * 2)))
    }
}

# #[tokio::main(flavor = "current_thread")]
# async fn main() {
let outcome = Application::new(Doubler.stop_on_shutdown())
    .run_with(|application| async move {
        let deadline = tokio::time::timeout(
            Duration::from_secs(5),
            application.call(|reply| Command::Double { value: 4, reply }),
        );
        let doubled = deadline.await.expect("answered before the deadline");
        assert_eq!(doubled.ok(), Some(8));

        let call = application.call(|reply| Command::Double { value: 5, reply });
        let answer = tokio::select! {
            biased;
            answer = call => answer.ok(),
            _terminated = application.termination() => None,
        };
        assert_eq!(answer, Some(10));
        application.shutdown().expect("shutdown admitted");
    })
    .await;
assert!(outcome.is_ok());
# }
```

A rootless application hosts Entity families without an authored root.
`Application::hosted().entities(role, definition)` uses `DirectoryConfig::default()`
and `EntityCapacity::standard()`, and the [Entity example](../examples/entity/src/main.rs)
implements only `hydrate`:

```rust
use bombay::behavior::{Behavior, InterpreterRequests, Never};
use bombay::entity::{EntityDefinition, EntityId};
use bombay::prelude::*;

enum AccountCommand {
    Deposit { amount: u64, reply: Reply<u64> },
    Balance(Reply<u64>),
}

struct Account {
    balance: u64,
}

#[bombay::actor(sends = { replies: InterpreterRequests<ReplyToCaller<u64>> })]
#[allow(clippy::unnecessary_wraps, reason = "the fold returns typed actions")]
impl Account {
    fn receive(&mut self, command: AccountCommand) -> BehaviorActed<Self> {
        let answer = match command {
            AccountCommand::Deposit { amount, reply } => match self.balance.checked_add(amount) {
                Some(balance) => {
                    self.balance = balance;
                    reply.respond(balance)
                }
                None => reply.decline(),
            },
            AccountCommand::Balance(reply) => reply.respond(self.balance),
        };
        Ok(Actions::cont().send_replies(answer))
    }
}

struct Accounts;

impl EntityDefinition for Accounts {
    type Id = u64;
    type Behavior = StopOnShutdown<Account>;
    type Hosts = Hosted<bombay::ActorSpace<<StopOnShutdown<Account> as Behavior>::Protocol>>;
    type HydrationError = Never;
    type Terminal = Never;

    async fn hydrate(&self, _: EntityId<u64>) -> Result<Self::Behavior, Never> {
        Ok(Account { balance: 0 }.stop_on_shutdown())
    }
}

#[derive(Clone, Copy)]
struct AccountsRole;

# #[tokio::main(flavor = "current_thread")]
# async fn main() {
let outcome = Application::hosted()
    .entities(AccountsRole, Accounts)
    .run_with(|application| async move {
        let account = application.entities(AccountsRole).entity(7);
        let deposited = account
            .call(&application, |reply| AccountCommand::Deposit { amount: 40, reply })
            .await;
        assert_eq!(deposited.ok(), Some(40));
        let retired = application.retire_entity(AccountsRole, &7).await;
        assert!(retired.is_ok());
        let replaced = account.call(&application, AccountCommand::Balance).await;
        assert_eq!(replaced.ok(), Some(0));
        application.shutdown().expect("shutdown admitted");
    })
    .await;
assert!(outcome.is_ok());
# }
```

`ApplicationHandle::root()` projects delivery, and `lifecycle()` projects
shutdown/termination authority. The lifecycle projection's `retirement()` waits for a runtime-issued
`ActorRetirementReport` after the actual actor and owned work have joined, while
application Work can still run. Independent waits and cancellation of one wait
do not consume this shared fact. The report separately assesses whether
retirement was established and whether failures were found, none were found
after complete checking, or checking was incomplete. It preserves known failure
presence even when retirement is unestablished. Later report-notification or
application conversion faults cannot rewrite the issued report. The complete
native result remains with its existing owner; neither ordinary termination
nor the report replaces it. Final native handoff and Entity family shutdown
retain their Work-completion barrier.

For cancellation or unwind recovery, use `execute` or `execute_with` to obtain
separate execution and receiving futures. The paired constructor captures its
entered host immediately and stays cold until execution is polled. Keep and
poll receiving after dropping execution. A one-future `run` or `run_with` owns
both futures; dropping it also surrenders the receiver. Original native setup
or Work panic payloads unwind to the caller. A Ready output is published before
Work-future disposal, so retained receiving can still acquire it if disposal
panics. A recovered Prepared product is actual prepared input, not a fabricated
cold application.

All entry points select descendant custody from the application's topology.
Use `execute_with(work)` and `execute()` without retirement type arguments.
The same selection applies to `execute_axum(address, router)` and
`run_axum(address, router)`. Declaring Entity families keeps the same entry
points for ordinary work and HTTP. Both retain the selected family shutdown
results. The [entry-point regressions](../crates/bombay/tests/application_outcome.rs)
exercise local non-Send work, cold cancellation/retry, initialization refusal
and original-router recovery on HTTP bind refusal.

The selected host must remain live and polling through the required joins.
Holding a Handle or observing termination does not guarantee host liveness.
Runtime destruction can cancel remaining tasks; neither entry promises recovery
of values that user code already consumed or destroyed inside a failing call.
Explicitly surrendering the final receiver discharges its original returned
values once. It does not authorize accidental loss in reusable code.

The sole owned synchronous convenience is `Application::run_blocking(builder)`.
Supply an ordinary configured `tokio::runtime::Builder`. An entered-runtime
refusal occurs before construction or actor effects. Refusal returns
`(application, builder, RunError::BlockingInEnteredRuntime)`; a real build error
returns `(application, builder, RunError::Runtime(original_io_error))`. A
successful build drives the same async pair and preserves its full result.
There is no automatic current-thread default, scheduler enum, or blocking
supplied-Work/HTTP twin. A synchronous supplied-Work caller may explicitly own
its Tokio host and call `block_on` on the same async method.

With `axum`, `execute_axum` checks the Tokio host when called. The first poll of
`run_axum` makes the same check. `HttpOpenError` returns the untouched
`HttpInputs { application, router, address }` and the original host error.
Unpolled paired execution returns those same cold inputs through receiving.
Bind runs before composition. `HttpStagingRejection::Bind` keeps the cold inputs
and socket error. `HttpStagingRejection::Compose` keeps the remaining
declarations, including the uninstalled families, and the bound
`HttpWork { router, listener }`.

After root startup the router receives the live application handle, including
the typed receptionists selected with `application.entities(role)`. The router
runs once and graceful serving follows the original root termination
observation. The exact serving result, root retirement, notifications, and
family shutdowns are available through `HttpOutcome`.

If installation or native setup unwinds, a retained receiver returns
`WorkOutcome::Prepared` with the composed actor, scope, uninvoked router,
original listener, and prepared hosts. Empty-family applications return the
owned topology. Applications with families return the shared topology in an
`Arc`. Installation unwind closes the cleanup and family receipt channels.
Native setup unwind after nonempty installation retires those families and
returns their reports. Empty-family setup unwind reports closed cleanup.

## Remote declarations, verification and ingress retention

The opt-in `remote` feature exposes `bombay::remote::verify`. It borrows the
original request and stores a provider's complete `Result` in the caller's
`Option<Result<Receipt, Error>>` before dropping the completed provider future.
An existing receipt or error prevents a second provider invocation. The caller
keeps the result even when the completed provider's destructor panics.

The function returns unit; the retained result describes the provider outcome.
It does not grant actor access or perform mailbox admission. Keep the operation
pinned outside a temporary borrowed wait to cancel only that wait. Dropping the
operation itself drops its provider future; the outside request and slot remain.

The merged ingress primitive adds `remote::try_retain`, transferring one static
original and an `OwnedSemaphorePermit` into a caller-owned Tokio channel without
waiting or copying. The caller supplies an `Arc<Semaphore>` and keeps each
`(original, permit)` intact across queueing, active work and unread output. Dispose
the original before releasing its permit; dequeue and provider completion do not
release that charge.

`IngressError::Capacity` returns the original and native `NoPermits` or `Closed`
cause. `IngressError::Queue` returns native channel `Full` or `Closed` with the
original and its acquired permit. Diagnostics omit the payload; no original
`Clone` or `Debug` bound is required. The operation selects no numeric default
and establishes no byte, producer-task, native-allocation or provider-heap bound.
Unpacking early or cloning originals can defeat the caller's count discipline.
It performs no authentication, actor admission or network setup; delivery of
this primitive is recorded in PR363.

The new `remote::Metadata` provides fifteen required raw declarations for the
concrete protocol's `bombay` field. Its Serde traits reject unknown/duplicate
object fields, but decoding alone accepts positional structs too. Merged
`remote::json::check` establishes the selected bounded JSON object shape; concrete
protocol schemas and the receiving service must still
check versions, profiles, SDK identities, replay and permission. Metadata neither
authenticates input nor grants actor access. Providers protect the exact original
transmitted bytes; deserializing and reserializing is not proof verification.

The `remote` feature uses `application.open_node(network).await`. Supply Bombay's
`remote::Network` with deployment roots, a `NetworkLayout`, and explicit limits
for retained queries, registered sessions, pending links, batch size and
reassembly. The pending-link limit applies separately to queued incoming links
and incoming establishments. The local batch offer must be at least 4,096
bytes. The negotiated size can be smaller. The reassembly limit applies to
logical fragment bytes in each receive buffer. Peer layout has independent
connecting and listening directions.
`RouterClient` requires connecting endpoints. Each `ConnectionEndpoints` owns an
explicit plain-address list, its certificate and private key. `CredentialSource`
selects each file or base64 value independently. Bombay maps these inputs to its
private TLS configuration.
Build topology, children and Entity families with ordinary Application first. The returned
`remote::Node` owns that declaration and one private fresh network connection.
A refusal returns `remote::NodeOpenError { application, network, cause }` with
the original values.
Await the complete application with
`node.run_with(|application| async move { ... }).await`.
Work receives the same inferred Application handle as local execution and can
return caller-local, non-`Send` values. The joined result is the ordinary
`ApplicationOutcome`, including independent native retirement and both
notification results. For the basic transport owner, finish receiving before
`node.close().await` or the consuming `node.into_closed().await`. Both return the
same independent close result.
Close now returns `Result<(), remote::NodeCloseError>`: `Native` owns the exact
returned SDK error, while `PollPanic` owns the original polling unwind payload.
The latter establishes no joined native cleanup. This source-breaking error is
Send but may be !Sync because the original payload need not be Sync; forward or
match it directly instead of requiring a Sync error box. Abort, construction/
disposal panics and whole-operation cancellation remain outside this poll catch.
Runtime0.5.0 introduced this close-error contract with a seven-value tuple.
Runtime0.4.0 used the same tuple positions with a native-only close error.
The current API exposes those values as named fields on
`bombay::remote::NodeParts`.
For independently driven basic transport operations, use
`node.execute_with(|application| async move { ... })` and retain both returned
futures. This uses the same actor-only Work contract.

For an OS-selected port, configure a listener such as `localhost:0`, open the
Node, then await `node.listen_addresses()`. The returned `Vec<String>` contains
its actual host-and-port addresses, accepted directly by another Node's
`ConnectionEndpoints.addresses`. A connecting-only Node returns an empty list;
multiple listeners are all retained. This is current listener metadata, while
actor execution and explicit grants separately control readiness and admission.

For remote metadata, `node.runtime_id()` returns the connection owner's identity
as a string. `application.actor_address(&recipient)` returns an actor's address
only after checking its association with that Application; foreign actors and
external reply endpoints return `ExportError::UnownedTarget`. Association survives
actor retirement, and the runtime ID survives connection close. These projections
do not grant operation permission or establish readiness.
`application.export_client(recipient)` returns
`remote::ExportClientError { target, cause }` on association or reply endpoint
refusal, retaining the original recipient.

Declared Entity families use that same Node path. Work selects their existing
receptionists with `application.entities(role)`; receiving retains the actual
family shutdown results alongside the root, Work and notifications.

The cold service merged through PR387 attaches declarations with
`node.exports(exports, binding)`. The asynchronous binding returns the actual
root/child target proofs after staging. Construct an export with
`Export::new(CallbackExportInputs { key, limits, json_limits, decode, verify, protect, same_request, current_request, current_reply }, declarations)`.
`key` is an owned `String`. These fields are also available by name when
consuming the export's original inputs. `reply`, `submission` and `stop` each
take operation selection and wire encoding; they require no terminal reporting
callback. Existing actor behaviors and their `ActorExt` policies stay unchanged.

Run an attached node with `run_with` for supplied caller work or `run` for genuine
work absence. The node owns declaration startup, receiving, withdrawal, joined
Application/family cleanup and connection close. Call `node.into_parts()` after
joined execution has acquired a binding result and a close disposition. It
returns the same Node if either is missing. Replace tuple destructuring with
`NodeParts { exports, binding, close, execution_poll_panic, execution_disposal_panic,
withdrawal_poll_panic, withdrawal_disposal_panic }`. The `binding` field carries
the original `Some(Ok(_))` or `Some(Err(_))`. Each panic payload transfers
independently. A withdrawal panic can leave withdrawal or draining incomplete
even when close succeeds. `close` reports interrupted polling through
`NodeCloseError::PollPanic` while `run` still returns the acquired Application
outcome.
Cached replies remain available after target retirement while supplied Work
continues. The existing Application cleanup signal ends declaration serving;
each new native operation still observes its target's actual retirement.
An export's `into_parts` and a retained Request's `try_into_parts` provide deliberate
advanced inspection of originals. Request extraction needs no declaration or
presentation callback and returns the same Request while custody is borrowed.

`ExportLimits::refusals` explicitly chooses `RefusalRetention::Retain` or
`Discharge`. Retain keeps completed refusal originals for later inspection and
charges their capacity for the export's lifetime. Discharge releases an ordinary
refusal only after it has no issued key, native Query or producer loan. Acquired
provider panics and all keyed requests remain retained in either mode. Thus a
completed invalid request need not exclude a later valid one, while replay
references stay stable. Discharge deliberately gives up later inspection of
those refusal originals; its extracted rows have storage order, not request
chronology. These request-count limits are not aggregate byte or CPU bounds.
For small workloads, `ExportLimits::standard()` and `Default` select three
queued queries, three retained queries, three retained requests, three
diagnostic slots, and `Discharge`.

The local outgoing slice attaches a `Client` through the same
`node.exports(client, binding)` owner. The binding returns the actual actor
recipient that will receive checked replies; Node checks its Application
association. Construct the source with `ApplicationScope::external` before
building the actor, and give its recipient to that actor's typed send lane.
The actor returns ordinary `Actions`; Work contains no network loop.

`Client::new` takes the original source and `CallbackClientInputs`.
Use an owned query key and supply the limits, deadline and policies as named
fields. The same names apply when consuming the original inputs. Inline
closures in either constructor may need explicit parameter types such as
`|bytes: &[u8]|` so the callbacks can borrow inputs for each invocation.

```text
let client = Client::new(
    source,
    CallbackClientInputs {
        key: key.to_owned(),
        limits: ClientLimits::standard(),
        json_limits: json::Limits::standard(),
        timeout: query_timeout,
        encode,
        protect,
        verify,
        decode,
        current_request,
        current_reply,
    },
);
let mut node = node.exports(client, binding);
let outcome = node.run().await?;
```

`ClientLimits::standard()` and `Default` select one active request,
four acquired source rows, and one charged response per query.
`json::Limits::standard()` and `Default` admit up to 8,192 input bytes,
64 proof bytes, 1,024 bytes per token, eight nested containers, and
32 parser states. Applications can supply other explicit limits.

The encoder's `Ok(None)` selects no Get, for example for a protocol
acknowledgment. A real Get waits for the first successfully observed matching
native route after protection and framing checks. It acquires fresh request
permission after that wait; no permission guard spans the wait. No-Get messages
remain independent. This initial snapshot promises neither identity, delivery
nor continued availability: later route loss retains ordinary Get/EOF results.
Joined cleanup cancels the initial wait. The native query timeout starts with
Get, so it does not bound the initial visibility wait.

Concurrent requests bounds operations holding a permit through
protection, initial visibility waiting, Get and response handling. Retained requests bounds acquired source
rows, including no-Get messages; reaching it closes admission and keeps any
accepted unread prefix in the original source. Retained responses bounds charged
native replies per query across queue and acquired responses. The first refused
original is retained separately, so native reply custody is at most that count
plus one; later overflow is explicitly discharged. These are not aggregate byte,
provider allocation or accepted-prefix bounds. The query timeout does not
certify actor termination. The public read consumer uses the existing
`ActorExt::with_deadline` policy for its actual one-shot actor lifetime.

Node owns outgoing protection, native queries, callback retirement and joined
cleanup. The source capability and the checked return recipient are separate:
comparing declared numeric origins is routing policy, not authentication.
Optional consuming `Client::into_parts` returns the original source and policy
inputs, actual startup/withdrawal/joined/EOF observations and original request
rows, followed by a triple for listener creation, observed visibility and listener
withdrawal. These native results stay independent: successful Querier startup
can coexist with failed listener creation, while an observation error leaves
Get unattempted. An absent visibility result does not certify a matching route.
A quota stop is not EOF; the returned source keeps its unread accepted
prefix. An acquired `Response` offers borrowed payload/proof fragments and the
actual error through standard `Error`, with no public SDK type. Its consuming
handoff preserves typed results and deliberately disposes unused native
success-envelope metadata. A returned native error retains its original cause
and count charge until that error is dropped. `ClientError` distinguishes
declared-route mismatch, JSON refusal and absent proof without exposing payloads
in its outer diagnostics. Advanced inspection is optional, not a reporting
callback required to run the application.

This outgoing slice is verified and merged through PR388; complete remote support
remains pending. Initial visibility waiting is a subsequent local change with
its own qualification; it is not evidence of a delivery or authentication promise.
Full cancellation/unwind, pressure/retry, public privacy/authentication and
resource acceptance remain open. Zenoh stays an internal networking owner; ordinary
applications must not assemble its request/reply loops. Refusal preserves the
original callable. Missing-host refusal also restores the original declaration;
a second execution returns `NodeExecutionRefusal::ExecutionIssued`, including
when that already-issued Node's Session is closed.

Startup returns the original Application/Network on mapping, host or native
refusal. Bombay constructs TLS-only connections with disabled discovery,
mutual TLS, supplied private roots and verified names. Empty directions,
endpoint metadata/options and unsupported file-path encoding are refused.
Outgoing addresses retain all-of semantics; no fallback is inferred. Actual
credential parsing remains native; construction establishes no peer handshake.
Opening requires an entered multithreaded Tokio host. Native startup timeout
and retry defaults establish no bounded startup or readiness guarantee. The
input-privacy stage passes its focused mapping, caller and original-input
controls; those scoped results do not establish complete interface acceptance.
Whole operation disposal is surrender, not proof of joined retirement.

The former imperative `ApplicationHandle::export`, `retain`/`attempt`/`retry`
and manual `undeclare` path is retired by the cold service. Historical main delivery
is recorded in the remote PRD; it does not select a second current spelling.
Retained requests preserve original protected bytes, opaque receipts, actual
native attempts and replies independently of verification, protection and
permission. In particular, native `Full` preserves its exact rejected command;
automatic retry waits for native capacity and obtains fresh authority. The
owning Ledger and Counter Reply laws pass locally, including original Full retry
custody. The local public read/provider/count controls exercise the outgoing
slice; full remote gates remain open. The separate
[remote Counter](../examples/remote-counter/README.md) demonstrates the ordinary
application with a finite test identity; owning tests retain custody and fault
assertions.

## Application composition

The root is an ordinary Behavior composition. Application-owned user-message
folds use `#[bombay::actor]`. The facade supplies only Bombay's fixed address,
an omitted sender, and scoped framework lint spelling before invoking
Behavior's owning attribute. An explicit nominal `Behavior` or the nested
`#[bombay::behavior::behavior]` path remains available when the complete
foundational algebra is deliberately needed. Bombay maintains no second actor
semantic contract and no protocol macro.

The ordinary prelude is curated by semantic level. It provides `Activate`,
`Actions`, `BehaviorActed`, `Protocol`, typed recipients and deliveries, child
staging, common templates and policy values, Entity values, and the application
runner. Pure tests consume a definition through `.initialize()` and fold its
`Active<B>` value, preserving initialization actions and preventing a second
initialization. Bombay adds no competing test harness. The prelude does not
import `Behavior`, interpreter traits, logical-host requirements, structural
effect paths, explicit actor spaces, host proofs, topology representation
markers. Explicit hosting is selected through `Application::with_topology`.
Library authors reach the exact Behavior-owned items through `bombay::behavior`; advanced runtime composition uses explicit
`bombay::{Application, ActorSpace, ActorSpaces, Hosts}` imports; reusable template
families are browsable through `bombay::atomic`,
`bombay::routing`, `bombay::lifecycle`, `bombay::timing`, and the other
semantic modules.
Reusable roles are concrete Behavior Actors templates. Ordinary wrappers use
`ActorExt`; standalone actors, supervisors, and worker pools use their owning
constructors. Bombay adds no aggregate aliases or compatibility catalogue.

For ordinary replacement workers, pass `WorkerFactory::new(|role| ...)` to the
existing recovery constructor. Return `WorkerSubmission` directly, or a `Result`
with your own worker error. The supervisor or pool infers the role, worker,
activation plan and error types. The [supervision example](../examples/supervision/src/main.rs)
uses this path without a source struct or preparation trait implementations.
The [factory tests](../crates/bombay/tests/worker_factory.rs) cover partial recovery,
exact rejection and both stash/shutdown orders; the [FIFO recovery tests](../crates/bombay/tests/fifo_pool_recovery.rs)
exercise a real replacement and complete worker retirement.

`WorkerFactory` calls the function only when Bombay polls the requested
replacement. For asynchronous construction or whole-source refusal, implement
`WorkerPreparationSource` instead. Consuming a factory through `into_factory()`
returns its original function or closure with its current captured values.
These are successive layers of the same typed recovery contract.

`Application::new(root)` declares one pure root. Chained
`.child(role, actor)` calls declare application-owned actors under nominal
semantic roles while each actor expression determines its concrete type. The
private running application stages them only after the root's initialization
effects, appends their birth nodes to the root birth product, and installs them
through Behavior's existing closed `Children`, `BirthNodeAppend`,
`DispatchBirth`, and `InstallBirth` contracts. Roles never become protocols,
addresses, structural positions, runtime lookups, or events the domain root
must accept.

Every Behavior fold has one absolute rule: compute state and return the
complete `Actions`. Communication, creation, lifecycle, timer, and observation
work must appear in typed action lanes and must be performed only by Bombay's
interpreter. Calling a sender, channel, callback, task, clock, or observation
publisher inside `init`, `receive`, or `transition` is not an integration
shortcut; it makes the returned `Actions` an incomplete account of the
transition.

Advanced multi-protocol applications may still package the pure root separately
from a named product of runtime-owned local actor spaces:

```text
#[derive(Default, ActorSpaces)]
struct ProtocolHosts {
    #[actor_space(SystemProtocol)]
    system: ActorSpace<SystemProtocol>,
    #[actor_space(GroupProtocol)]
    groups: ActorSpace<GroupProtocol>,
    #[actor_space(DeviceProtocol)]
    devices: ActorSpace<DeviceProtocol>,
    #[actor_space(QueryProtocol)]
    queries: ActorSpace<QueryProtocol>,
}

```

`ActorSpaces` is deliberate level-3 runtime plumbing, not the ordinary
application API. It generates one ordinary `Hosts<P>` implementation for each
field explicitly marked `#[actor_space(P)]`; Rust verifies the field is an
`ActorSpace<P>`, including through a type alias. These implementations remain
the static protocol-to-space mapping; they are generated at compile time,
never erased or discovered at runtime. Rust rejects duplicate protocols.
Bombay's generic
`Application<Root, Spaces, Members, Families>` retains the spaces while giving only the root to the
Behavior Driver.

A single-protocol root does not declare that product. Bombay supplies its one
concrete protocol space directly:

```text
let outcome = Application::new(OrderBook::default().stop_on_shutdown())
    .run_axum(address, |application| {
        let orders = application.interface(application.root().established_recipient());
        let lifecycle = application.lifecycle();
        order_http::router(orders, move || lifecycle.shutdown())
    })
    .await;
```

This is the ordinary Axum example boundary. The order route receives a
message-only `ActorInterface`; the admin route receives a separate shutdown
closure. The HTTP module does not name the installed actor's composed event
type. A router that exports several protocols can project a named
`ActorInterface<Api>` from the same application.
Advanced compositions whose
intentional logical-address effects need more local protocols explicitly own
the corresponding concrete actor spaces. Behavior's duplicate-preserving
`LogicalHostRequirements` product validates that product as repeated
`Hosts<P>` evidence; it neither constructs nor normalizes actor spaces.

## Behavior authoring

Applications first select and compose Bombay actor templates. A template-only
single-protocol root can use `Machine` for state transitions and `OneShot` for
timed termination without application code implementing `Behavior`:

```text
let root = Machine::new(state, phase, transition)
    .with_one_shot(Duration::from_secs(1), stop)
    .stop_on_shutdown();

Application::new(root).run().await
```

`bombay::actors::ActorExt` is imported by the ordinary prelude, so reusable
wrapper policy is discoverable from every concrete behavior value. Each method
returns the exact existing Behavior Actors wrapper: the example above is inferred as
`StopOnShutdown<OneShot<Machine<...>>>`. Call order remains visible and
semantic; no wrapper, timer, shutdown rule, or default is selected implicitly.
Standalone templates such as `Machine` and `Task` keep constructors because
their inputs are meaningful policy rather than a behavior to decorate.

Use `.finalize_on_shutdown(reaction)` when shutdown must compute one final pure
transition. The reaction returns complete `Actions`; its sends and creations
are interpreted, and the existing wrapper then selects normal stop. Construction
does not invoke it. Native transition panic retains the actor and original
panic payload independently of the application's work result. Timer expiry is
a separate event and does not invoke shutdown finalization. Two shutdown layers
retain distinct lanes, so inferred lifecycle access is intentionally ambiguous;
choose one meaningful shutdown policy. The complete executable witness is
[`run_with.rs`](../crates/bombay/tests/run_with.rs), including both timer orders,
expiry and panic custody.

Use `.observe_termination(request, reaction)` to react once to the termination
of an exact established recipient. Construct the typed `ObserveEstablished`
request with its real recipient and explicit observation ID. The reaction owns
the complete report and returns `Actions`; it can forward the original report
as a typed message. The returned `EstablishedTerminationMonitor` exposes its
observation and cancellation operations when more control is needed. Shutdown
of the observer does not close the observed endpoint.
[`observation.rs`](../crates/bombay/tests/observation.rs)
executes both shutdown orders, shutdown while observation is pending and rejected
report delivery. Normal actor completion preserves the complete rejected report
in its retirement settlement; the independent endpoint remains owned. A recurring logical
name watch has a different lifetime and keeps its owning `Watch` constructor.

Choose a template by the application problem it owns:

| Application need | Existing Behavior Actors vocabulary |
| --- | --- |
| State transitions and deferred messages | `Machine` |
| Hold and replay selected messages | `.with_stash(...)` |
| Idle, relative, periodic, or absolute time policy | `.with_receive_timeout(...)`, `.with_one_shot(...)`, `.with_periodic(...)`, `.with_deadline(...)`, `Lease` |
| One result with cancellation | `Task` |
| Lifecycle policy | `.stop_on_shutdown()`, `.finalize_on_shutdown(...)`, `.observe_termination(request, reaction)`; `Watch` for recurring logical names |
| Fixed and dynamic supervision (runtime integration incomplete) | `FixedSupervisor`, `DynamicSupervisor`, `StableProxy` |
| FIFO and keyed assignment (runtime integration incomplete) | `FifoPool`, `KeyedPool` |
| Transform or route protocols | `MessageAdapter`, `Router` |
| Admission, ordering, and resilience | `Buffer`, `WorkQueue`, `PriorityQueue`, `RateLimiter`, `CircuitBreaker`, `Sequencer`, `Deduplicator`, `Correlator`, `Acknowledgements`, `OrderGate` |
| Discovery and membership | `Registry`, `Resolver`, `Presence`, `PubSub`, `Topic` |
| Multi-party coordination | `Latch`, `Barrier`, `Workflow` |
| Bounded state retention | `Cache` |
| Operational state | `Health`, `Readiness`, `Configuration`; `FeatureSet` is supporting state |

These names come from the selected owning library. Existing compositions use
the same Behavior algebra and typed interpreter lanes. The owner has an
`atomic` module; Bombay must complete interpretation of its requests before
advertising those templates as executable Application features.

When the template catalogue cannot express an application-specific
user-message fold, `#[bombay::actor]` delegates its nominal algebra to the
owning Behavior attribute while the application authors deterministic state
and exact actions:

```text
struct Device {
    temperature: Option<f64>,
}

enum DeviceMessage {
    Record(f64),
    Read(Recipient<Temperature>),
}

#[bombay::actor(
    sends = { temperatures: Vec<Delivery<Temperature>> },
)]
impl Device {
    fn receive(&mut self, message: DeviceMessage) -> BehaviorActed<Self> {
        // Domain transition returning exact visible Actions.
    }
}
```

The message remains an explicit Rust type on the fold. Bombay's local address
is fixed by the application runtime, so the facade supplies it and the ignored
sender mechanically. The [macro-last comparison](../crates/bombay/tests/macro_last_authoring.rs)
keeps the plain-builder experiment and compares complete observable actions
with the owning Behavior form. [Compile fixtures](../crates/bombay/tests/outer_authoring.rs)
and the [renamed downstream crate](../tests/renamed-downstream/tests/renamed.rs)
exercise diagnostics and generated-path hygiene. The
[facade expansion](../crates/bombay-macros/src/lib.rs) delegates to Behavior's
owning macro.

Effects are authored with Behavior's named semantic send products and
typed `SendEffects::send`. Heterogeneous children use Behavior's closed
`Children` / `ChildChoice` creation algebra. Application code does not
implement product traversal, runtime interpreters, or Bombay capability
protocols.

`Protocol` deliberately contains only the actor's address and message
signature. `Behavior` contains its executable event and effect algebra. This
separation lets `Recipient` and `Delivery` name a destination without
recursively proving the destination's entire actor tree—for example, a root
that sends to a supervisor whose `MessageAdapter` replies to that same root.

`#[bombay::actor(...)]` expands through
`#[bombay::behavior::behavior(...)]`; it does not implement Behavior semantics.
The owner expansion retains the same nominal protocol, named send and closed
birth products, `NoSends`, `NoBirths`, `Never`, and visible `Actions`. Named
destination-only protocols use an ordinary explicit `Protocol` implementation
so nominal identity remains obvious and inspectable.
Template-owned service-event sums, phases, ingress proofs, and wrapper policy
remain explicit Behavior Actors composition rather than macro inference.

## Authoring levels

The intended ordinary experience currently has three escape depths:

1. `#[bombay::actor]` state folds whose declarations enumerate permitted sends
   and births and lower to the exact Behavior-owned expansion;
2. `ActorExt` for policy decorating an existing behavior and owning Behavior
   Actors constructors such as `Machine` and `Task` when their inputs are the
   standalone role's semantic policy;
3. direct foundational `Behavior`, `Actions`, named products, paths, and
   interpreter traits for novel library composition.

All generated and template-produced values are concrete, every operation is
limited by a statically declared capability, and every effect remains explicit
in `Actions`. There is no Akka-style unrestricted context, ambient runtime
lookup, dynamic registry, or erased topology.

Level 3 is intentionally inspectable. A library author implements the existing
`Behavior` contract and returns complete `Actions`; Bombay does not generate a
smaller effect language over it. The selected Actors package owns exhaustive
template laws. Bombay owns concrete activation and interpretation through the
selected Behavior operations.

## Runtime boundary

Actor protocols have two truthful typed destination forms:

- `Recipient<P>` names a logical address that may intentionally resolve the
  current incarnation; and
- `EstablishedRecipient<P>` names one exact already-activated incarnation and
  never retargets.

`ActorRef<P>` remains the external/runtime reference. Its
`established_recipient()` method produces the opaque exact capability that may
then cross typed actor messages. Neither form exposes receive authority, a
mailbox, runtime task ownership, endpoint extraction, or cancellation.

Exact request/reply can therefore state its lifetime policy directly:

```text
enum CounterMessage {
    Read(EstablishedRecipient<CounterValue>),
}

Actions::cont().send_values(EstablishedDelivery::new(reply_to, value))
```

This send needs no destination actor-space declaration or address lookup.
Use the logical `Recipient<P>` / `Delivery<P>` pair when stable-name or
replacement routing is intended instead.

Use the direct Application clients above inside Work. When a transport must
retain a named product of exported capabilities, construct an `ActorInterface`:

```text
struct Api {
    orders: EstablishedRecipient<Orders>,
}

let interface = application.interface(Api {
    orders: application.root().established_recipient(),
});
let lifecycle = application.lifecycle();
let mut caller = interface.external::<OrderReplies>()?;

caller
    .send(
        &interface.api().orders,
        OrderCommand::Get {
            reply_to: caller.recipient(),
        },
    )
    .await?;
let reply = caller.receive().await;
```

`ActorInterface<Api>` does not expose topology, private children,
interpreters, or shutdown. `Api` is the application-owned receptionist
product; Bombay does not infer publicness from behavior types or names.
`ExternalActor<P>` owns a fresh allocated address, supplies that address as the
truthful message origin, clones only its exact reply capability, and keeps the
receiver affine. `ApplicationLifecycle<P, E>` is the separate shutdown and
termination authority.

For application service code that must retain a message when capacity is full,
`caller.try_send(&exact_recipient, message)` returns immediately with respect
to mailbox capacity. Match `bombay::TrySendError::Full(original)` or
`Closed(original)` to recover that same owned message. A later retry needs a
fresh permission check; this call performs no authentication. Closed admission
does not prove completed actor retirement. Borrowed, move-only and non-Debug
messages are supported where existing endpoint construction allows them.
The native error's Debug formatting can reveal its payload; keep private
payloads out of public diagnostics. Stable Entity admission uses `send`.

The direct interface send is intentionally exact. A logical `Recipient<P>` is
relative to a selected Address namespace and cannot be made transport-neutral
by copying its numeric address. Such capabilities remain useful for stable
proxy, membership, discovery, and replacement policy, but direct external use
requires a separately declared logical host/transport interpreter. Similarly,
`ReplyRoute<P>` retains both logical and exact lanes statically; selecting its
exact variant does not remove the logical host bound. Exact-only external
customer seams should instantiate templates with
`EstablishedRecipient<P>`.

The exact directory replies below belong to the repository's unreleased
Core/Actors0.31 adoption. Published Runtime0.5.0 selects Core/Actors0.30.
Dynamic service directories select exact management replies automatically with
Actors0.31: keep `directory::new(config)` and pass `client.recipient()` directly.
The application topology lists the actual root/proxy/worker only; it does not
need five unused reply hosts. Select `.logical_replies()` only when commands
actually use logical reply names. Their existing host requirements remain.
Explicit advanced `DynamicSupervisor`, `DynamicCommand` and
`DynamicSupervisorEvent` annotations name the existing `ExactReplies` or
`MixedReplies` family; ordinary construction infers it. Lifecycle and diagnostics
retain their separate configured routes. The complete real client/custody
journey is in `crates/bombay/tests/application_scope_birth.rs`; it uses the same
Application-owned settings and clients, without a new wrapper or runtime port.

The intended ordinary public surface is:

- inherent async `Application::run`, `run_with`, feature-gated `run_axum`,
  paired `execute`/`execute_with`/`execute_axum`, raw actual root results,
  application-selected descendant projections, and configured `run_blocking`;
- a focused prelude for Level-1/2 Bombay actor vocabulary;
- pure logical `Recipient<P>` and exact `EstablishedRecipient<P>` values in
  actor messages;
- `ApplicationHandle<P, E, Families>` at running application boundaries, with its
  non-owning root `ActorRef<P>` reached through `root()` and its explicit
  `ApplicationLifecycle<P, E>` reached through `lifecycle()`;
- `ActorInterface<Api>` for one explicit receptionist product and creation of
  real typed external actors;
- `ExternalActor<P>` with cloneable exact reply capability, truthful origin,
  and affine receive ownership;
- `ApplicationLifecycle<P, E>` as the projection carrying shutdown authority,
  ordinary termination and the independent joined-retirement report;
- retained terminal facts through `ActorRef::termination`;
- concrete Behavior Actors templates and their policy types;
- `bombay::testing::InfallibleResultExt` as an explicit pure-test import for
  exactly uninhabited fold errors.

Explicit hosting uses `Application::with_topology` with deliberately imported
`bombay::{ActorSpace, ActorSpaces, Hosts}`. `Application` remains in the ordinary
prelude. For child graphs, one `topology!` declaration derives static hosting and
complete native descendant custody. `TerminalProjection` remains an optional
owned presentation of those results.

Users never manually construct or implement:

- a Bombay System, Guardian, Driver, Environment, or actor execution object;
  selecting a caller Tokio host or configuring its ordinary Builder is explicit;
- mailboxes, channels, address claims or leases; explicit topology currently
  supplies `ActorSpace` values, pending generated hosting;
- observation publishers, timer queues, executor tasks, or child-task owners;
- creation, delivery, observation, timer, report, or shutdown interpreters;
- supervision loops, worker scheduling, restart machinery, or shutdown
  traversal;
- `SendEffects`, `SendInput`, creation dispatch, or product-routing
  implementations already supplied generically.

## Stable Entity references

An ordinary application names asynchronous reconstruction and exact lifecycle
report consumers once in a nominal definition. The executable account family keeps
[actor state](../examples/entity/src/account.rs),
[family policy](../examples/entity/src/accounts.rs), and
[application assembly](../examples/entity/src/main.rs) under their respective owners:

Directory limits are validated before any root, child, family or runtime port
transfers. Use `DirectoryConfig::default()` or
`DirectoryConfig::new(shards, activation_waiters)`; rejection returns both
original limits in `DirectoryConfigError`. The limits are immutable. Declaring
a family and constructing its directory/runtime then have no configuration
error branch.

Custom Entity capacities use the fallible `EntityCapacity::new`. Propagate
`bombay::entity::EntityCapacityError` when limits come from configuration. It
identifies the limit above `EntityCapacity::MAX_PERMITS` and preserves the
requested value. `EntityCapacity::standard()` and `EntityCapacity::default()`
use two concurrent hydrations and 32 residents.

```text
struct Accounts;

impl EntityDefinition for Accounts {
    type Id = AccountId;
    type Behavior = StopOnShutdown<Account>;
    type Hosts = Spaces;
    type HydrationError = LoadAccountError;
    type Terminal = ApplicationTerminal;

    async fn hydrate(
        &self,
        id: EntityId<Self::Id>,
    ) -> Result<Self::Behavior, Self::HydrationError> {
        load_account(id).await.map(|account| account.stop_on_shutdown())
    }

    // Optionally override activation_failed, admission_refused,
    // forced_retirement and retired to consume those exact values; each
    // default discards its values without storing them.
}

let capacity = EntityCapacity::new(concurrent_hydrations, residents)?;
let application = Application::with_topology(root, spaces).entity_family(
    AccountsRole,
    Accounts,
    DirectoryConfig::default(),
    capacity,
);

let application_receiving = application.run_with(
    |application| async move {
        let accounts = application.entities(AccountsRole);
        let account = accounts.entity(account_id);
        let caller = application.sender_to(account)?;
        caller.send(AccountCommand::Deposit(amount)).await.expect("deposit admitted");
        let mode = application.retire_entity(AccountsRole, &account_id)
            .await.expect("the captured incarnation retired");
        application.shutdown().expect("root shutdown admitted");
        mode
    },
).await;
```

`application_receiving` is a `Result`: success owns one `ApplicationOutcome`
containing independent work, root, notification and family results; host-entry rejection returns
the original application, Work callable, and actual entered-host error.

`EntityRef<Accounts>` retains the logical account ID, not an actor address or
incarnation. The same value therefore survives passivation and replacement.
Its definition is nominal: two families remain non-interchangeable even when
they select identical ID and message types. `Entities<D>` is only the
cloneable admission/passivation receptionist; `Application` retains family shutdown
and task-join authority. `ApplicationHandle::retire_entity` starts retirement
and awaits release of the captured incarnation's slot, without an application
semaphore or an incarnation address. Its `RetirementMode` records successful
fencing or the actual forced-drain reason; native/callback failures remain
independently owned by the family result. `EntityRetirementError` distinguishes
no active incarnation from family shutdown. Independent waits share the same
completion; cancelling one wait does not cancel retirement. If no completion
was acquired, the observation stays pending and family shutdown retains the
original task failure. Use the paired execution/receiving path when cancellation
and independent result recovery are required.

The lower-level `passivate_entity` operation returns the immediate request
decision. It does not wait for retirement and must not be treated as completion.

External actors use the same `send` operation for exact actor recipients and
Entity references, and their claimed address reaches the incarnation as
truthful caller provenance. Inside a Behavior fold, use
`EntityRef::request(command)` in a named
`InterpreterRequests<EntityAdmission<D>>` lane. The runtime supplies the
emitting actor's address and sends exact refusal ownership to
`EntityDefinition::admission_refused`; no fold performs the admission effect
directly.

Successful admission does not claim that the actor processed the command or
that durable state committed. External rejection returns the exact owned
command in `AdmissionFailure<Command>`. Hydration failure, resident-capacity
refusal, host-launch retirement, forced drain, and final actor retirement are
separate typed facts consumed by the definition. `EntityActivationError` keeps
allocation refusal before an incarnation starts distinct from a started native
retirement, its report and ordinary-notification result. `EntityDefinition::retired`
receives the original native result and the independently derived read-only
`ActorRetirementReport`. Family callback/conversion failures stay in family
failure custody and cannot rewrite that actor-subtree assessment.

The generic `EntityRuntime<I, C, R>`, `EntityId<I>`, directory kernel, and
`LocalEntityRuntime` remain available under `bombay::entity` for integrations
and deliberate advanced use. `EntityRuntime` closes admission, drains every
represented exact incarnation, and joins its logical task group without
polling. The kernel installs and interprets activation/delivery decisions.
`LocalDirectory::dispatch` returns
`InstalledDispatch { dispatch_id, decision }` for one admitted command;
the owned `InstalledSlotDecision` crosses `LocalDirectory::interpret` exactly
once. The pure `EntitySlot`/`SlotEvent` fold remains an advanced model and
benchmark boundary. Slot phase structs and raw effect batches stay private to
Entity.

Native lowering hydrates before address allocation, uses the application allocator, preserves
forced-retirement provenance and descendant terminals, and launches the exact
authored lifecycle stack. `run_with` awaits the same paired owner as
`execute_with`. The result keeps Work outcome, root receiving,
notification receiving, and the recursive family receiving product separate.
Work cleanup has a unit normal result or a distinct `ApplicationCleanupError`
for its receiving/task failure. The independent
root receipt owns its exact origin plus `ActorRetirement`, including an original
native actor failure in `ActorTaskFailed`; each family receipt owns
its original role, complete shutdown, metrics, and native disposal cause.
Root is published before family shutdown; each completed family head is
published before awaiting its tail. A cancelled or panicking later producer
cannot authorize loss of an already acquired root/head report. A receiving
error for an unfinished row is not a fabricated family report. This order is
runtime custody, not a new Behavior shutdown policy.

## Local actor spaces

Behavior cannot infer whether every mentioned protocol is locally hosted,
remote, or externally supplied. At the deliberate advanced boundary,
a named actor-space product owns one exact `ActorSpace<P>` for each locally
hosted protocol and `Hosts<P>` selects that field statically. This is retained
for explicit multi-protocol composition and is not presented as ordinary
single-root application assembly. There is no manifest, namespace, runtime
registry, `TypeId`, `Any`, or endpoint enum.

The ordinary application API contains no manually authored `HList` or positional
witness. Role-first child declarations use the existing generated topology and
`.child(role, actor)` composition; explicit actor-space products remain a
deliberate lower-level host boundary. Multi-node remote assembly remains pending.

The concrete host product is authored independently of Behavior's logical-host
evidence. Equal logical requirements repeat the same lawful `Hosts<P>` bound;
they do not request multiple spaces or compiler-resolved deduplication. Raw
addressed delivery, observation, and child shutdown still require their owning
typed capability boundaries; Bombay neither searches occurrence spaces nor
treats roles as protocol identities.

`InterpretItem<Delivery<P>, RootEvent, Path>` remains the broader routing
capability: an interpreter may route locally, remotely, or through a
composition of both. `Hosts<P>` says only that this actor system can install
and resolve local incarnations of `P`.

Logical destinations use namespace-relative `Recipient<P>` values; exact
established destinations use `EstablishedRecipient<P>`. Meanwhile,
creator-local delivery uses `ChildRecipient<P>` and cannot escape as a stable
identity. Dynamic-supervisor outcomes retain the established stable-proxy capability,
and pool assignments carry their completion recipient. The fixed-supervisor
and FIFO/keyed-pool runtime tests exercise ordinary delivery, proxy input,
complete rejection custody and joined retirement. Dynamic application assembly
remains open because construction needs its durable lifecycle capability first.

## Acceptance application

Bombay is not complete when it can merely run a counter. The acceptance
application must prove all of these while retaining the tiny `main`:

- recursive heterogeneous creation;
- typed local delivery and rejected-payload recovery;
- dynamic supervised membership and explicit restart policy;
- backoff timers and stale-timer rejection;
- worker-pool scheduling;
- exact-incarnation observation and cleanup;
- orderly recursive shutdown;
- exact terminal failure reporting;
- no internal Bombay task, mailbox, or lifecycle plumbing in application code;
  the caller supplies its Tokio host or configured Builder.

Graceful shutdown order is Behavior policy expressed by templates such as
`ShutdownCoordinator` and `HeterogeneousShutdownCoordinator`. Independently of that policy,
Bombay retains cancellation and join ownership for any child still live when
its owner terminates. Completion requires a live polling host and cooperative
operations; noncooperative work can delay retirement indefinitely. An incomplete
graceful protocol does not authorize surrendering that retained ownership.

Current implementation eligibility and upstream blockers are recorded in
[`prd-backlog/status.md`](prd-backlog/status.md).

The acceptance application originated as a manually constructed foundational
composition. Behavior's generated products, `ActorExt` and Bombay's static topology
reduce that mechanical spelling while preserving the same action
visibility, lifecycle ownership, shutdown order, typed errors, and compile-time
capability rejection. Owner differential tests retain the manual constructions
as independent equivalence evidence.
