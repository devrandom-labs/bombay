//! What an application can register and how each registration starts.

use core::any::TypeId;
use core::future::Future;
use std::collections::BTreeMap;
use std::sync::Arc;

use behavior::Behavior;

use super::actor::{ActorRef, LocalClient, ProtocolOf, RegisteredActor, takes_single_calls};
use super::identity::{AppIdentity, NoIdentity};
use super::root::{
    InterpretedHost, LaunchError, LaunchOn, Outermost, RootBehavior, ShutdownLane, StartedRoot,
    start_root_on, start_root_with_host,
};
#[cfg(feature = "durable")]
use super::store_claim::StoreClaim;
use super::{Custody, actor_name};
use crate::address::MailAddr;
use crate::capabilities::interpreters::{Interpreted, InterpreterFactory, Runtime};
use crate::launch::{SettleUnread, keep_unread};
use crate::observe::Observation;
use crate::termination::Termination;
use crate::topology::AppSpaces;

pub use error::StartupError;
pub(crate) use error::StartupRefusal;

mod error;

/// A value [`OpenApp::actor`](crate::OpenApp::actor) starts on an application whose
/// identity is `Identity`.
///
/// Implemented for every [`RegisteredActor`], which runs as a single actor, for the
/// pooled, supervised, periodic and rate-limited forms of a method actor, and with the
/// `remote` feature for an exposed actor once the application has an identity.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be registered on this `OpenApp`",
    label = "not an actor registration, or an exposed actor on an application without an identity",
    note = "host an `#[mnesis::aggregate]` with `app.entity(Aggregate).await?`, after `App::begin().store(store)`",
    note = "an exposed remote actor requires `App::begin().identity(...)`"
)]
pub trait Registration<Identity = NoIdentity> {
    /// What [`OpenApp::actor`](crate::OpenApp::actor) returns once this has started.
    type Started;
}

/// A [`Registration`] that runs one actor.
pub trait ActorRegistration {
    /// The actor type this registration runs.
    type Actor: RegisteredActor;
}

/// One registered actor's started client and termination observation.
pub(crate) struct Started<A: RegisteredActor> {
    pub(crate) client: A::Client,
    pub(crate) termination: Observation<Termination<MailAddr>>,
}

/// A registration that starts one actor and needs nothing but the application's runtime.
pub(crate) trait StartRegistration: ActorRegistration + Send + 'static {
    /// Refuse a registration that cannot start, before anything of it starts.
    fn check(&self) -> Result<(), StartupRefusal> {
        Ok(())
    }

    fn start(
        self,
        custody: &mut Custody,
    ) -> impl Future<Output = Result<Started<Self::Actor>, StartupRefusal>> + Send + '_;
}

/// What one application hosts at most once.
#[derive(Clone, Copy)]
pub(crate) struct EntryKey {
    id: TypeId,
    name: &'static str,
}

impl EntryKey {
    pub(crate) fn of<Key: 'static>() -> Self {
        Self {
            id: TypeId::of::<Key>(),
            name: actor_name::<Key>(),
        }
    }

    #[cfg(feature = "remote")]
    pub(crate) const fn actor_type(self) -> TypeId {
        self.id
    }
}

/// Everything an application has already started, by the type it was started as.
#[derive(Default)]
pub(crate) struct StartedEntries(BTreeMap<TypeId, &'static str>);

impl StartedEntries {
    /// Claim `keys`, or refuse the first that is held already.
    fn claim(&mut self, keys: impl IntoIterator<Item = EntryKey>) -> Result<(), StartupRefusal> {
        for EntryKey { id, name } in keys {
            if self.0.insert(id, name).is_some() {
                return Err(StartupRefusal::Duplicate { actor: name });
            }
        }
        Ok(())
    }
}

/// One thing an [`OpenApp`](crate::OpenApp) starts: an actor registration, a hosted
/// family, or an entry that needs the opened identity.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be registered on this `OpenApp`",
    label = "not an actor registration, or an exposed actor on an application without an identity",
    note = "host an `#[mnesis::aggregate]` with `app.entity(Aggregate).await?`, after `App::begin().store(store)`",
    note = "an exposed remote actor requires `App::begin().identity(...)`"
)]
pub(crate) trait StartEntry<Identity: AppIdentity = NoIdentity>:
    Registration<Identity> + Send + 'static
{
    /// Every type this entry is deduplicated by: more than one for a supervisor group.
    fn keys() -> Vec<EntryKey>;

    /// Refuse an entry that cannot start, before anything of it starts.
    fn check(&self) -> Result<(), StartupRefusal> {
        Ok(())
    }

    /// Everything this entry holds exclusively in the application's store.
    #[cfg(feature = "durable")]
    fn store_claims(&self) -> Vec<StoreClaim> {
        Vec::new()
    }

    /// Start this entry; `identity` is the application's opened identity.
    fn start(
        self,
        custody: &mut Custody,
        identity: &mut Identity::Opened,
    ) -> impl Future<Output = Result<Self::Started, StartupRefusal>> + Send;
}

impl<R: ActorRegistration, Identity> Registration<Identity> for R {
    type Started = ActorRef<R::Actor>;
}

impl<R: StartRegistration, Identity: AppIdentity> StartEntry<Identity> for R {
    fn keys() -> Vec<EntryKey> {
        vec![EntryKey::of::<R::Actor>()]
    }

    fn check(&self) -> Result<(), StartupRefusal> {
        StartRegistration::check(self)
    }

    async fn start(
        self,
        custody: &mut Custody,
        _identity: &mut Identity::Opened,
    ) -> Result<Self::Started, StartupRefusal> {
        let started = StartRegistration::start(self, custody).await?;
        Ok(custody.own_actor(started))
    }
}

/// Check, claim and start `entry` on the application whose custody is `custody`.
pub(crate) async fn start_entry<Entry, Identity>(
    entry: Entry,
    entries: &mut StartedEntries,
    custody: &mut Custody,
    identity: &mut Identity::Opened,
) -> Result<Entry::Started, StartupRefusal>
where
    Entry: StartEntry<Identity>,
    Identity: AppIdentity,
{
    entry.check()?;
    entries.claim(Entry::keys())?;
    #[cfg(feature = "durable")]
    entry
        .store_claims()
        .into_iter()
        .try_for_each(|claim| custody.claim_store(claim))?;
    // The entry starts from the heap: inline, every layer above would hold it once more.
    Box::pin(entry.start(custody, identity)).await
}

impl<A> ActorRegistration for A
where
    A: RegisteredActor,
    A::Behavior: LaunchOn<AppSpaces> + ShutdownLane<Outermost>,
{
    type Actor = Self;
}

impl<A> StartRegistration for A
where
    A: RegisteredActor,
    A::Behavior: LaunchOn<AppSpaces> + ShutdownLane<Outermost>,
{
    fn start(
        self,
        custody: &mut Custody,
    ) -> impl Future<Output = Result<Started<Self>, StartupRefusal>> + Send + '_ {
        let host = Arc::clone(&custody.host().spaces);
        register(self, host, custody)
    }
}

/// Pair an interpreted behavior with the application's namespaces and its
/// own interpreter runtime.
fn hosted<Actor, Interpreter>(
    interpreted: Interpreted<Actor, Interpreter>,
    custody: &Custody,
) -> (Actor, Arc<InterpretedHost<Interpreter>>)
where
    Interpreter: InterpreterFactory,
{
    let host = (
        Arc::clone(&custody.host().spaces),
        Runtime::with_interpreter(interpreted.interpreter),
    );
    (interpreted.actor, Arc::new(host))
}

impl<A, Interpreter> ActorRegistration for Interpreted<A, Interpreter>
where
    A: RegisteredActor,
    Interpreter: InterpreterFactory + 'static,
    A::Behavior: LaunchOn<InterpretedHost<Interpreter>> + ShutdownLane<Outermost>,
{
    type Actor = A;
}

impl<A, Interpreter> StartRegistration for Interpreted<A, Interpreter>
where
    A: RegisteredActor,
    Interpreter: InterpreterFactory + 'static,
    A::Behavior: LaunchOn<InterpretedHost<Interpreter>> + ShutdownLane<Outermost>,
{
    fn start(
        self,
        custody: &mut Custody,
    ) -> impl Future<Output = Result<Started<A>, StartupRefusal>> + Send + '_ {
        let (actor, host) = hosted(self, custody);
        register(actor, host, custody)
    }
}

/// Start `registered` on `host` and keep its client and export root.
async fn register<A, Host>(
    registered: A,
    host: Arc<Host>,
    custody: &mut Custody,
) -> Result<Started<A>, StartupRefusal>
where
    A: RegisteredActor,
    A::Behavior: LaunchOn<Host> + ShutdownLane<Outermost>,
    Host: Send + Sync + 'static,
{
    const { takes_single_calls::<A>() };
    register_behavior::<A, _, _>(registered.into_behavior(), A::settle_unread, host, custody).await
}

/// Start `behavior` as the one root of actor `A` on `host`, settling its unread
/// mailbox with `settle`, and keep its client and export root.
pub(crate) async fn register_behavior<A, B, Host>(
    behavior: B,
    settle: impl SettleUnread<B>,
    host: Arc<Host>,
    custody: &mut Custody,
) -> Result<Started<A>, StartupRefusal>
where
    A: RegisteredActor,
    B: LaunchOn<Host> + ShutdownLane<Outermost> + Behavior<Protocol = ProtocolOf<A>>,
    Host: Send + Sync + 'static,
{
    let actor = actor_name::<A>();
    let root_host = custody.host().with_lanes(A::MAILBOX_LANES);
    let root = start_root_with_host::<_, _, Outermost>(actor, behavior, host, settle, &root_host)
        .await
        .map_err(|refusal| refusal.of(actor))?;
    let client = LocalClient::<A>::new(
        root.endpoint.established_recipient(),
        custody.host().allocations.clone(),
    );
    let termination = root.endpoint.termination_observation();
    custody.track(root.running);
    Ok(Started {
        client: client.into(),
        termination,
    })
}

/// A behavior [`RunningApp::launch`](crate::RunningApp::launch) can start: a plain root behavior, or
/// one paired with its interpreter factory. `Path` is where its event stack
/// accepts shutdown.
pub(crate) trait Launch<B: RootBehavior, Path>: Send + 'static {
    fn start(
        self,
        custody: &Custody,
    ) -> impl Future<Output = Result<StartedRoot<B>, LaunchError>> + Send;
}

impl<B, Path> Launch<B, Path> for B
where
    B: LaunchOn<AppSpaces> + ShutdownLane<Path>,
{
    fn start(
        self,
        custody: &Custody,
    ) -> impl Future<Output = Result<StartedRoot<Self>, LaunchError>> + Send {
        let host = Arc::clone(&custody.host().spaces);
        start_root_on::<_, _, Path>(actor_name::<Self>(), self, host, keep_unread, custody)
    }
}

impl<B, Interpreter, Path> Launch<B, Path> for Interpreted<B, Interpreter>
where
    B: LaunchOn<InterpretedHost<Interpreter>> + ShutdownLane<Path>,
    Interpreter: InterpreterFactory + 'static,
{
    fn start(
        self,
        custody: &Custody,
    ) -> impl Future<Output = Result<StartedRoot<B>, LaunchError>> + Send {
        let (behavior, host) = hosted(self, custody);
        start_root_on::<_, _, Path>(actor_name::<B>(), behavior, host, keep_unread, custody)
    }
}
