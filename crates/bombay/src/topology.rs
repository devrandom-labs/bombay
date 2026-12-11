//! Local actor namespaces of one actor system.

use crate::capabilities::interpreters::{NativeHost, Runtime};
use crate::capabilities::{EstablishNativeChild, NativeChild, PendingChild};
use behavior::{
    Behavior, BehaviorSettlements, ChildCreationOutcome, CreationRejection, ItemSettlement, Never,
    RoutedCreation,
};
use core::any::{Any, TypeId};
use core::future::Future;
use core::hash::Hash;
use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::Arc;

use behavior::Protocol;

use crate::address::MailAddr;
use crate::local::endpoint::ActorSpace;

/// Static proof that a local actor system hosts protocol `P`.
///
/// The returned namespace shares the host's registrations: resolving or
/// claiming through any clone observes the same live endpoints.
#[diagnostic::on_unimplemented(
    message = "the actor system does not host actor protocol `{P}` locally",
    label = "missing local actor protocol"
)]
pub trait Hosts<P>
where
    P: Protocol,
    P::Addr: Hash,
{
    fn space(&self) -> ActorSpace<P>;
}

impl<P> Hosts<P> for ActorSpace<P>
where
    P: Protocol,
    P::Addr: Hash,
{
    fn space(&self) -> ActorSpace<P> {
        self.clone()
    }
}

impl<P, N> Hosts<P> for Arc<N>
where
    P: Protocol,
    P::Addr: Hash,
    N: Hosts<P>,
{
    fn space(&self) -> ActorSpace<P> {
        self.as_ref().space()
    }
}

/// Every local actor namespace of one application, allocated on first use.
///
/// One namespace exists per protocol type, so every actor of a protocol,
/// registered or created as a child, resolves through the same registrations.
#[derive(Default)]
pub(crate) struct AppSpaces {
    spaces: RwLock<HashMap<TypeId, Box<dyn Any + Send + Sync>>>,
}

impl AppSpaces {
    pub(crate) fn of<P>(&self) -> ActorSpace<P>
    where
        P: Protocol + 'static,
        ActorSpace<P>: Send + Sync,
    {
        let protocol = TypeId::of::<P>();
        if let Some(space) = self.spaces.read().get(&protocol) {
            return typed_space(space.as_ref());
        }
        typed_space(
            self.spaces
                .write()
                .entry(protocol)
                .or_insert_with(|| Box::new(ActorSpace::<P>::new()))
                .as_ref(),
        )
    }
}

fn typed_space<P>(space: &(dyn Any + Send + Sync)) -> ActorSpace<P>
where
    P: Protocol + 'static,
{
    space
        .downcast_ref::<ActorSpace<P>>()
        .expect("a protocol key selects only its own namespace type")
        .clone()
}

impl<P> Hosts<P> for AppSpaces
where
    P: Protocol + 'static,
    P::Addr: Hash,
    ActorSpace<P>: Send + Sync,
{
    fn space(&self) -> ActorSpace<P> {
        self.of::<P>()
    }
}

impl NativeHost for AppSpaces {
    type Runtime = Runtime;
    fn runtime(&self) -> &Runtime {
        const RUNTIME: Runtime = Runtime::new();
        &RUNTIME
    }
}

impl<C, Position, Child> NativeChild<C, Position, Child> for AppSpaces
where
    C: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    Position: 'static,
    Child: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr> + 'static, Ph = Never>,
    ActorSpace<Child::Protocol>: Send + Sync,
    Self: EstablishNativeChild<C, Child>,
{
    fn registration(&self) -> ActorSpace<Child::Protocol> {
        self.of::<Child::Protocol>()
    }

    fn establish(
        pending: PendingChild<'_, C, Self, Position, Child>,
    ) -> impl Future<
        Output = ItemSettlement<
            RoutedCreation<MailAddr, Child>,
            ChildCreationOutcome<Child, Position>,
            CreationRejection,
            Never,
        >,
    > + Send {
        <Self as EstablishNativeChild<C, Child>>::establish_native_child::<Position>(pending)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use behavior::User;
    use communication::{Config, mailbox_channel};
    use std::sync::Barrier;
    use std::thread;

    use crate::address::MailAddr;
    use crate::local::endpoint::ActorRef;
    use crate::local::ingress::Admission;
    use crate::observe;

    struct RootProtocol;

    impl Protocol for RootProtocol {
        type Addr = MailAddr;
        type Msg = ();
    }

    #[test]
    fn shared_host_retains_the_owned_registration_scope() {
        let owned_space = Arc::new(ActorSpace::<RootProtocol>::new());
        let shared_space = Arc::clone(&owned_space);
        let owned_scope = owned_space.registration_scope_id();

        assert_eq!(
            Hosts::<RootProtocol>::space(&owned_space).registration_scope_id(),
            owned_scope
        );
        assert_eq!(
            Hosts::<RootProtocol>::space(&shared_space).registration_scope_id(),
            owned_scope
        );
    }

    #[test]
    fn hosted_space_retains_the_owned_registration_scope() {
        let owned_space = ActorSpace::<RootProtocol>::new();
        let owned_scope = owned_space.registration_scope_id();
        let hosted_space = owned_space;

        assert_eq!(
            Hosts::<RootProtocol>::space(&hosted_space).registration_scope_id(),
            owned_scope
        );
    }

    #[test]
    fn logical_host_resolves_an_exact_claimed_endpoint() {
        let address = MailAddr(41);
        let (control, mailbox_owner, mailbox, receiver) =
            mailbox_channel::<User<MailAddr, ()>, User<MailAddr, ()>>(Config::new(1));
        let admission = Arc::new(Admission::new(mailbox_owner));
        let (publisher, observation) = observe::pair();
        let actor = ActorRef::<RootProtocol>::external(
            address,
            mailbox,
            Arc::downgrade(&admission),
            observation,
        );
        let owned_space = ActorSpace::<RootProtocol>::new();
        let claim = owned_space
            .try_claim(address, actor)
            .expect("the address is vacant");
        let hosted_space = owned_space;

        let resolved = hosted_space
            .space()
            .resolve(&address)
            .map(|actor| actor.as_ref().clone())
            .expect("the live claim is resolvable");
        assert_eq!(resolved.address(), address);
        assert!(hosted_space.space().resolve(&MailAddr(42)).is_none());
        drop((claim, control, publisher, admission, receiver));
    }

    struct OtherProtocol;

    impl Protocol for OtherProtocol {
        type Addr = MailAddr;
        type Msg = u8;
    }

    #[test]
    fn application_spaces_allocate_one_shared_namespace_per_protocol() {
        let spaces = AppSpaces::default();
        let first = spaces.of::<RootProtocol>().registration_scope_id();

        assert_eq!(spaces.of::<RootProtocol>().registration_scope_id(), first);
        assert_eq!(
            Hosts::<RootProtocol>::space(&spaces).registration_scope_id(),
            first
        );
        assert_ne!(spaces.of::<OtherProtocol>().registration_scope_id(), first);
    }

    #[test]
    fn concurrent_first_use_allocates_exactly_one_namespace() {
        const THREADS: usize = 8;
        let spaces = Arc::new(AppSpaces::default());
        let start = Arc::new(Barrier::new(THREADS));
        let scopes = (0..THREADS)
            .map(|_| {
                let spaces = Arc::clone(&spaces);
                let start = Arc::clone(&start);
                thread::spawn(move || {
                    start.wait();
                    spaces.of::<RootProtocol>().registration_scope_id()
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|racer| racer.join().expect("the racing lookup returns its scope"))
            .collect::<Vec<_>>();

        let settled = spaces.of::<RootProtocol>().registration_scope_id();
        assert_eq!(scopes, vec![settled; THREADS]);
    }
}
