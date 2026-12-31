//! Local actor namespaces of one actor system.

use crate::capabilities::interpreters::{NativeHost, Runtime};
use crate::capabilities::{EstablishNativeChild, NativeChild, PendingChild};
use behavior::{
    Behavior, BehaviorSettlements, BirthProtocol, ChildCreationOutcome, CreationRejection,
    ItemSettlement, Never, NoBirthProtocols, RoutedCreation,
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

/// The capability to find the local namespace of protocol `P`.
///
/// It does not prove that any actor of `P` was declared: an application host
/// allocates the namespace of a protocol when it is first asked for it. The
/// returned namespace shares the host's registrations: resolving or claiming
/// through any clone observes the same live endpoints.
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
/// An actor asks once, when it is constructed, and keeps what it found
/// ([`ResolveSpaces`]); no send takes this lock.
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

#[cfg(test)]
impl AppSpaces {
    /// Keeps every lookup in this registry waiting while the returned guard lives.
    pub(crate) fn write_lock_for_test(&self) -> impl Drop + '_ {
        self.spaces.write()
    }
}

/// A behavior's logical targets, and the storage for the space of each.
pub(crate) trait TargetProtocols {
    /// One namespace per protocol of the list, in list order.
    type Spaces: FindSpace;
}

/// Finds the spaces of a target list in a registry, once per actor.
pub(crate) trait ResolveSpaces<Registry>: TargetProtocols {
    fn resolve(registry: &Registry) -> Self::Spaces;
}

/// Finds one protocol's namespace among those an actor already resolved.
pub(crate) trait FindSpace {
    fn find<P>(&self) -> Option<&ActorSpace<P>>
    where
        P: Protocol + 'static;
}

/// The resolved namespace of one target, ahead of the later ones.
pub(crate) struct TargetSpace<P, Later>
where
    P: Protocol,
    P::Addr: Hash,
{
    space: ActorSpace<P>,
    later: Later,
}

impl TargetProtocols for NoBirthProtocols {
    type Spaces = ();
}

impl<P, Tail> TargetProtocols for BirthProtocol<P, Tail>
where
    P: Protocol + 'static,
    P::Addr: Hash,
    Tail: TargetProtocols,
{
    type Spaces = TargetSpace<P, Tail::Spaces>;
}

impl<Registry> ResolveSpaces<Registry> for NoBirthProtocols {
    fn resolve(_: &Registry) -> Self::Spaces {}
}

impl<P, Tail, Registry> ResolveSpaces<Registry> for BirthProtocol<P, Tail>
where
    P: Protocol + 'static,
    P::Addr: Hash,
    Tail: ResolveSpaces<Registry>,
    Registry: Hosts<P>,
{
    fn resolve(registry: &Registry) -> Self::Spaces {
        TargetSpace {
            space: registry.space(),
            later: Tail::resolve(registry),
        }
    }
}

impl FindSpace for () {
    fn find<P>(&self) -> Option<&ActorSpace<P>>
    where
        P: Protocol + 'static,
    {
        None
    }
}

impl<Target, Later> FindSpace for TargetSpace<Target, Later>
where
    Target: Protocol + 'static,
    Target::Addr: Hash,
    Later: FindSpace,
{
    fn find<P>(&self) -> Option<&ActorSpace<P>>
    where
        P: Protocol + 'static,
    {
        let space: &dyn Any = &self.space;
        space.downcast_ref().or_else(|| self.later.find())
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
#[path = "../tests/topology_whitebox/mod.rs"]
mod tests;
