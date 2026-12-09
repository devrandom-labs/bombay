use crate::observe::{Observation, ObservationFuture};
use crate::termination::Termination;
use behavior::{Address, CreationId, InjectEvent};
use behavior_actors::{ChildStopped, PeerStopped};
use communication::{ControlClosed, ControlSender};
use core::future::{Future, poll_fn};
use core::pin::Pin;
use core::task::Poll;
use std::any::TypeId;
use std::collections::HashSet;
use std::hash::Hash;
use std::time::Instant;

impl<A, E> TerminationObservations<A, E>
where
    A: Address,
{
    pub(crate) fn new() -> Self {
        Self {
            pending: Vec::new(),
            admitted_child_shutdowns: HashSet::new(),
        }
    }

    /// True only for the first request per emitter route and child actor. Keyed on the
    /// child's address because a `CreationId` is only unique within one child occurrence.
    /// Unlike `pending`, entries outlive the delivered `ChildStopped`, so a late repeat
    /// is still a repeat.
    pub(crate) fn admit_child_shutdown<Path: 'static>(&mut self, child: A) -> bool
    where
        A: Eq + Hash,
    {
        self.admitted_child_shutdowns.insert(ChildShutdownKey {
            route: TypeId::of::<Path>(),
            child,
        })
    }

    pub(crate) fn insert_peer<Path>(&mut self, address: A, observation: Observation<Termination<A>>)
    where
        E: InjectEvent<PeerStopped<A>, Path>,
    {
        self.insert(
            observation,
            TerminationSource::Peer(address),
            inject_peer::<A, E, Path>,
        );
    }

    pub(crate) fn insert_child<Path>(
        &mut self,
        creation: CreationId,
        observation: Observation<Termination<A>>,
    ) where
        E: InjectEvent<ChildStopped<A>, Path>,
    {
        self.insert(
            observation,
            TerminationSource::Child(creation),
            inject_child::<A, E, Path>,
        );
    }

    fn insert(
        &mut self,
        observation: Observation<Termination<A>>,
        source: TerminationSource<A>,
        inject: InjectTermination<A, E>,
    ) {
        self.pending.push(PendingTermination {
            future: observation.into_future(),
            source,
            inject,
        });
    }

    pub(crate) async fn next(&mut self) -> TerminationEvent<E> {
        poll_fn(|context| {
            for index in 0..self.pending.len() {
                if let Poll::Ready(outcome) =
                    Pin::new(&mut self.pending[index].future).poll(context)
                {
                    let pending = self.pending.remove(index);
                    let event = (pending.inject)(pending.source, outcome);
                    let event = match pending.source {
                        TerminationSource::Peer(_) => TerminationEvent::Peer(event),
                        TerminationSource::Child(_) => TerminationEvent::Child(event),
                    };
                    return Poll::Ready(event);
                }
            }
            Poll::Pending
        })
        .await
    }
}

#[derive(Clone, Copy)]
enum TerminationSource<A: Address> {
    Peer(A),
    Child(CreationId),
}

/// Child lifecycle facts follow already-admitted parent reports in control FIFO.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum TerminationEvent<E> {
    Peer(E),
    Child(E),
}

impl<E> TerminationEvent<E> {
    pub(crate) fn into_local(self, control: &ControlSender<E>) -> Option<E> {
        match self {
            Self::Peer(event) => Some(event),
            Self::Child(event) => match control.send(event) {
                Ok(()) => None,
                // A closed destination cannot erase the authoritative fact.
                Err(ControlClosed(event)) => Some(event),
            },
        }
    }
}

type InjectTermination<A, E> = fn(TerminationSource<A>, Termination<A>) -> E;

struct PendingTermination<A: Address, E> {
    future: ObservationFuture<Termination<A>>,
    source: TerminationSource<A>,
    inject: InjectTermination<A, E>,
}

/// Pending observations owned by one actor's capability interpreter.
/// Among observations ready at one poll, the earliest registration is delivered first.
pub(crate) struct TerminationObservations<A: Address, E> {
    pending: Vec<PendingTermination<A, E>>,
    admitted_child_shutdowns: HashSet<ChildShutdownKey<A>>,
}

#[derive(PartialEq, Eq, Hash)]
struct ChildShutdownKey<A> {
    route: TypeId,
    child: A,
}

fn inject_peer<A, E, Path>(source: TerminationSource<A>, outcome: Termination<A>) -> E
where
    A: Address,
    E: InjectEvent<PeerStopped<A>, Path>,
{
    let TerminationSource::Peer(address) = source else {
        unreachable!("peer fact mapper receives only peer sources");
    };
    E::inject_at(PeerStopped::new(address, outcome))
}

fn inject_child<A, E, Path>(source: TerminationSource<A>, outcome: Termination<A>) -> E
where
    A: Address,
    E: InjectEvent<ChildStopped<A>, Path>,
{
    let TerminationSource::Child(creation) = source else {
        unreachable!("child fact mapper receives only child sources");
    };
    E::inject_at(ChildStopped::new(creation, outcome, Instant::now()))
}

#[cfg(test)]
mod tests {
    use super::TerminationObservations;
    use crate::address::MailAddr;
    use behavior::{Here, Inside};

    #[test]
    fn child_shutdown_is_admitted_once_per_route_and_child() {
        let (first, second) = (MailAddr(1), MailAddr(2));
        let mut observations = TerminationObservations::<MailAddr, ()>::new();
        assert!(observations.admit_child_shutdown::<Here>(first));
        assert!(!observations.admit_child_shutdown::<Here>(first));
        assert!(observations.admit_child_shutdown::<Here>(second));
        assert!(observations.admit_child_shutdown::<Inside<Here>>(first));
    }
}
