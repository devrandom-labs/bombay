//! A rootless application host: a library-owned zero-message root beside the authored spaces.

use behavior::{Behavior, Never, Protocol};
use behavior_actors::StopOnShutdown;
use core::hash::Hash;

use crate::NativeHost;
use crate::local::endpoint::ActorSpace;
use crate::topology::{ApplicationTopology, Hosts, RootRegistration};

/// The library-owned root of a hosted application.
///
/// Its protocol is uninhabited, so it never interprets a user message. The
/// hosted application runs it with `StopOnShutdown`, so an explicit
/// application shutdown stops it.
#[non_exhaustive]
#[derive(Debug)]
pub struct HostedRoot;

#[crate::actor(message = Never)]
impl HostedRoot {}

/// Authored application spaces beside a separate registration for [`HostedRoot`].
///
/// The root registration never answers [`Hosts`], so it adds no candidate for
/// Entity or logical actor routing.
pub struct Hosted<Spaces> {
    root: ActorSpace<<HostedRoot as Behavior>::Protocol>,
    spaces: Spaces,
}

impl<Spaces: Default> Default for Hosted<Spaces> {
    fn default() -> Self {
        Self {
            root: ActorSpace::new(),
            spaces: Spaces::default(),
        }
    }
}

impl<Spaces> RootRegistration<<HostedRoot as Behavior>::Protocol> for Hosted<Spaces> {
    fn root_space(&self) -> &ActorSpace<<HostedRoot as Behavior>::Protocol> {
        &self.root
    }
}

impl<Spaces, P> Hosts<P> for Hosted<Spaces>
where
    P: Protocol,
    P::Addr: Hash,
    Spaces: Hosts<P>,
{
    fn space(&self) -> &ActorSpace<P> {
        self.spaces.space()
    }
}

impl<Spaces: NativeHost> NativeHost for Hosted<Spaces> {
    type Runtime = Spaces::Runtime;
    fn runtime(&self) -> &Self::Runtime {
        self.spaces.runtime()
    }
}

impl<Spaces> ApplicationTopology<StopOnShutdown<HostedRoot>, ()> for Hosted<Spaces> {
    type Descendants = Never;
}
