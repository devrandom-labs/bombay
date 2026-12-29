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
            stopped_children: Vec::new(),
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
            TerminationSource::Peer {
                address,
                inject: inject_peer::<A, E, Path>,
            },
        );
    }

    /// Forget every pending observation of `address`, on every route.
    ///
    /// A fact already delivered stays delivered; an address nobody observes
    /// has nothing to forget.
    pub(crate) fn remove_peer(&mut self, address: A) {
        self.pending.retain(|pending| match pending.source {
            TerminationSource::Peer { address: peer, .. } => peer != address,
            TerminationSource::Child { .. } => true,
        });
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
            TerminationSource::Child {
                creation,
                inject: inject_child::<A, E, Path>,
            },
        );
    }

    fn insert(
        &mut self,
        observation: Observation<Termination<A>>,
        source: TerminationSource<A, E>,
    ) {
        self.pending.push(PendingTermination {
            future: observation.into_future(),
            source,
        });
    }

    pub(crate) async fn next(&mut self) -> TerminationEvent<E> {
        poll_fn(|context| {
            for index in 0..self.pending.len() {
                if let Poll::Ready(outcome) =
                    Pin::new(&mut self.pending[index].future).poll(context)
                {
                    let event = match self.pending.remove(index).source {
                        TerminationSource::Peer { address, inject } => {
                            TerminationEvent::Peer(inject(address, outcome))
                        }
                        TerminationSource::Child { creation, inject } => {
                            let event = inject(creation, outcome);
                            if !self.stopped_children.contains(&creation) {
                                self.stopped_children.push(creation);
                            }
                            TerminationEvent::Child(event)
                        }
                    };
                    return Poll::Ready(event);
                }
            }
            Poll::Pending
        })
        .await
    }
}

/// Whose termination is pending, and how it enters the observer's event.
enum TerminationSource<A: Address, E> {
    Peer {
        address: A,
        inject: fn(A, Termination<A>) -> E,
    },
    Child {
        creation: CreationId,
        inject: fn(CreationId, Termination<A>) -> E,
    },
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

struct PendingTermination<A: Address, E> {
    future: ObservationFuture<Termination<A>>,
    source: TerminationSource<A, E>,
}

/// Pending observations owned by one actor's capability interpreter.
/// Among observations ready at one poll, the earliest registration is delivered first.
pub(crate) struct TerminationObservations<A: Address, E> {
    pending: Vec<PendingTermination<A, E>>,
    /// Children whose stop was delivered and whose creator still holds their rows.
    pub(crate) stopped_children: Vec<CreationId>,
    admitted_child_shutdowns: HashSet<ChildShutdownKey<A>>,
}

#[derive(PartialEq, Eq, Hash)]
struct ChildShutdownKey<A> {
    route: TypeId,
    child: A,
}

fn inject_peer<A, E, Path>(address: A, outcome: Termination<A>) -> E
where
    A: Address,
    E: InjectEvent<PeerStopped<A>, Path>,
{
    E::inject_at(PeerStopped::new(address, outcome))
}

fn inject_child<A, E, Path>(creation: CreationId, outcome: Termination<A>) -> E
where
    A: Address,
    E: InjectEvent<ChildStopped<A>, Path>,
{
    E::inject_at(ChildStopped::new(creation, outcome, Instant::now()))
}

#[cfg(test)]
mod tests {
    use super::{TerminationEvent, TerminationObservations};
    use crate::address::MailAddr;
    use crate::observe;
    use behavior::{Here, InjectEvent, Inside};
    use behavior_actors::{Exit, PeerStopped};

    #[derive(Debug, PartialEq, Eq)]
    struct Stopped(PeerStopped<MailAddr>);

    impl<Path> InjectEvent<PeerStopped<MailAddr>, Path> for Stopped {
        fn inject_at(event: PeerStopped<MailAddr>) -> Self {
            Self(event)
        }
    }

    #[tokio::test]
    async fn unwatching_a_peer_drops_every_route_to_it_and_no_other_peer() {
        let (unwatched, watched) = (MailAddr(1), MailAddr(2));
        let (first, first_observation) = observe::pair();
        let (second, second_observation) = observe::pair();
        let (third, third_observation) = observe::pair();
        let mut observations = TerminationObservations::<MailAddr, Stopped>::new();
        observations.insert_peer::<Here>(unwatched, first_observation);
        observations.insert_peer::<Inside<Here>>(unwatched, second_observation);
        observations.insert_peer::<Here>(watched, third_observation);

        observations.remove_peer(unwatched);
        observations.remove_peer(MailAddr(3));
        first.complete(Ok(Exit::Normal));
        second.complete(Ok(Exit::Normal));
        third.complete(Ok(Exit::Normal));

        assert_eq!(
            observations.next().await,
            TerminationEvent::Peer(Stopped(PeerStopped::new(watched, Ok(Exit::Normal))))
        );
        assert!(observations.pending.is_empty());
    }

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
