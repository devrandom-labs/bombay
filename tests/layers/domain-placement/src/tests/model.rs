use proptest::prelude::*;

use crate::domain::auth::AuthorityTime;
use crate::placement::{
    AuthorityView, FenceRefusal, Holder, Lease, Ownership, OwnershipEpoch, PlacementClaim,
    PlacementRefusal, PlacementRequest, PlacementScope,
};

use super::{Admission, epoch, holder, positive, scope, view};

const TERM: u64 = 5;

#[derive(Clone, Copy, Debug)]
enum Side {
    Left,
    Right,
}

impl Side {
    fn other(self) -> Self {
        match self {
            Self::Left => Self::Right,
            Self::Right => Self::Left,
        }
    }

    fn node(self) -> &'static str {
        match self {
            Self::Left => "left",
            Self::Right => "right",
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Link {
    Connected,
    Partitioned,
}

#[derive(Clone, Copy, Debug)]
enum Clock {
    Continuous,
    Interrupted,
}

struct Host {
    link: Link,
    session: u64,
    holder: Holder,
    saved: Option<PlacementClaim>,
}

impl Host {
    fn new(side: Side) -> Self {
        Self {
            link: Link::Connected,
            session: 1,
            holder: holder(side.node(), "1"),
            saved: None,
        }
    }

    fn restart(&mut self, side: Side) {
        self.session += 1;
        self.holder = holder(side.node(), &self.session.to_string());
    }
}

#[derive(Clone, Copy, Debug)]
enum ClaimSource {
    Current,
    Saved,
}

#[derive(Clone, Copy, Debug)]
enum Event {
    Acquire(Side),
    Compete(Side),
    Supersede(Side, ClaimSource),
    Renew(Side, ClaimSource),
    Release(Side, ClaimSource),
    Observe(Side),
    Partition(Side),
    Reconnect(Side),
    RestartSession(Side),
    Advance(u8),
    Expire,
    RestartAuthority,
    InterruptClock,
    ResumeClock,
}

#[derive(Clone, Copy)]
enum Intent<'input> {
    Acquire(&'input Holder),
    Supersede {
        prior: &'input PlacementClaim,
        next: &'input Holder,
    },
    Renew(&'input PlacementClaim),
    Release(&'input PlacementClaim),
}

struct IssuedLease {
    claim: PlacementClaim,
    end: u64,
}

/// One serialized authority history, independent of the hosts' cached receipts.
#[derive(Default)]
struct Ledger {
    tick: u64,
    issued: u64,
    lease: Option<IssuedLease>,
}

impl Ledger {
    fn floor(&self) -> Option<OwnershipEpoch> {
        std::num::NonZeroU64::new(self.issued).map(OwnershipEpoch::new)
    }

    fn live(&self) -> Result<&IssuedLease, FenceRefusal> {
        match &self.lease {
            None => Err(FenceRefusal::Vacant {
                last_issued: self.floor(),
            }),
            Some(lease) if lease.end <= self.tick => Err(FenceRefusal::Expired {
                at: AuthorityTime(lease.end),
            }),
            Some(lease) => Ok(lease),
        }
    }

    fn verify(&self, claim: &PlacementClaim) -> Result<(), FenceRefusal> {
        // Check the claimed generation against the recorded generation before looking at time.
        if let Some(lease) = &self.lease {
            let recorded = &lease.claim;
            if claim.epoch != recorded.epoch {
                let mismatch = claim.epoch.check(Some(recorded.epoch)).unwrap_err();
                return Err(FenceRefusal::Epoch(mismatch));
            }
            if claim.holder != recorded.holder {
                return Err(FenceRefusal::WrongHolder);
            }
        }
        self.live().map(|_| ())
    }

    fn record(&mut self, scope: &PlacementScope, writer: &Holder) {
        self.issued += 1;
        self.lease = Some(IssuedLease {
            claim: PlacementClaim {
                scope: scope.clone(),
                holder: writer.clone(),
                epoch: epoch(self.issued),
            },
            end: self.tick + TERM,
        });
    }

    fn apply(
        &mut self,
        scope: &PlacementScope,
        intent: Intent<'_>,
    ) -> Result<(), PlacementRefusal<'static>> {
        match intent {
            Intent::Acquire(writer) => match self.live() {
                Ok(active) => {
                    return Err(PlacementRefusal::Held {
                        epoch: active.claim.epoch,
                        expires_at: AuthorityTime(active.end),
                    });
                }
                Err(_) => self.record(scope, writer),
            },
            Intent::Supersede { prior, next } => {
                self.verify(prior).map_err(PlacementRefusal::Fence)?;
                if &prior.holder == next {
                    return Err(PlacementRefusal::SameHolder);
                }
                self.record(scope, next);
            }
            Intent::Renew(claim) => {
                self.verify(claim).map_err(PlacementRefusal::Fence)?;
                let active = self.lease.as_mut().unwrap();
                let remaining = active.end - self.tick;
                if remaining >= TERM {
                    return Err(PlacementRefusal::ExpiryNotExtended {
                        current: AuthorityTime(active.end),
                        proposed: AuthorityTime(self.tick + TERM),
                    });
                }
                active.end += TERM - remaining;
            }
            Intent::Release(claim) => {
                self.verify(claim).map_err(PlacementRefusal::Fence)?;
                self.lease = None;
            }
        }
        Ok(())
    }

    fn assert_row(&self, committed: &Ownership) {
        match (self.lease.as_ref(), self.floor(), committed) {
            (None, None, Ownership::Unassigned) => {}
            (None, Some(floor), Ownership::Vacant(actual)) => assert_eq!(*actual, floor),
            (Some(wanted), Some(floor), Ownership::Held(lease)) => {
                assert_eq!(lease.epoch(), floor);
                assert_eq!(lease.holder(), &wanted.claim.holder);
                assert_eq!(lease.expires_at(), AuthorityTime(wanted.end));
            }
            _ => panic!(
                "unexpected committed row at tick {}: {committed:?}",
                self.tick
            ),
        }
    }
}

struct Cluster {
    hosts: [Host; 2],
    clock: Clock,
    admission: Admission,
    scope: PlacementScope,
    committed: Ownership,
    ledger: Ledger,
}

impl Cluster {
    fn new() -> Self {
        Self {
            hosts: [Host::new(Side::Left), Host::new(Side::Right)],
            clock: Clock::Continuous,
            admission: Admission::new(TERM),
            scope: scope(),
            committed: Ownership::Unassigned,
            ledger: Ledger::default(),
        }
    }

    fn active_view(&self, side: Side) -> AuthorityView<'_> {
        match (self.clock, self.hosts[side as usize].link) {
            (Clock::Continuous, Link::Connected) => {
                view(&self.scope, &self.committed, self.ledger.tick)
            }
            _ => AuthorityView::Unavailable,
        }
    }

    fn apply(&mut self, side: Side, intent: Intent<'_>) {
        let policy = self.admission.policy();
        let authority = self.active_view(side);
        let request = match intent {
            Intent::Acquire(writer) => {
                PlacementRequest::Acquire(self.admission.candidacy(&policy, writer))
            }
            Intent::Supersede { prior, next } => PlacementRequest::Supersede {
                expected: prior,
                replacement: self.admission.candidacy(&policy, next),
            },
            Intent::Renew(claim) => PlacementRequest::Renew {
                claim,
                term: positive(TERM),
            },
            Intent::Release(claim) => PlacementRequest::Release(claim),
        };
        let actual = authority.decide(request);
        let expected = match (self.clock, self.hosts[side as usize].link) {
            (Clock::Interrupted, _) | (_, Link::Partitioned) => {
                Err(PlacementRefusal::Fence(FenceRefusal::Unavailable))
            }
            (Clock::Continuous, Link::Connected) => self.ledger.apply(&self.scope, intent),
        };
        match (actual, expected) {
            (Ok(proposed), Ok(())) => self.committed = proposed,
            (Err(actual), Err(expected)) => assert_eq!(actual, expected),
            (actual, expected) => panic!("expected {expected:?}, got {actual:?}"),
        }
    }

    fn observe(&mut self, side: Side) {
        if let Ok(grant) = self.active_view(side).grant() {
            self.hosts[side as usize].saved = Some(grant.into_claim());
        }
    }

    fn acquire(&mut self, side: Side) {
        let writer = self.hosts[side as usize].holder.clone();
        self.apply(side, Intent::Acquire(&writer));
    }

    fn claim(&self, side: Side, source: ClaimSource) -> PlacementClaim {
        let host = &self.hosts[side as usize];
        match source {
            ClaimSource::Current => self.ledger.live().ok().map(|live| live.claim.clone()),
            ClaimSource::Saved => host.saved.clone(),
        }
        // Send an unissued epoch when the selected source has no claim, so the
        // command still exercises its refusal against the current authority.
        .unwrap_or_else(|| PlacementClaim {
            scope: self.scope.clone(),
            holder: host.holder.clone(),
            epoch: epoch(self.ledger.issued + 1),
        })
    }

    fn step(&mut self, event: Event) {
        match event {
            Event::Acquire(side) => self.acquire(side),
            Event::Compete(first) => {
                self.acquire(first);
                self.acquire(first.other());
            }
            Event::Supersede(side, source) => {
                let prior = self.claim(side, source);
                let next = self.hosts[side as usize].holder.clone();
                self.apply(
                    side,
                    Intent::Supersede {
                        prior: &prior,
                        next: &next,
                    },
                );
            }
            Event::Renew(side, source) => {
                let claim = self.claim(side, source);
                self.apply(side, Intent::Renew(&claim));
            }
            Event::Release(side, source) => {
                let claim = self.claim(side, source);
                self.apply(side, Intent::Release(&claim));
            }
            Event::Observe(side) => self.observe(side),
            Event::Partition(side) => self.hosts[side as usize].link = Link::Partitioned,
            Event::Reconnect(side) => self.hosts[side as usize].link = Link::Connected,
            Event::RestartSession(side) => self.hosts[side as usize].restart(side),
            Event::Advance(delta) => self.ledger.tick += u64::from(delta),
            Event::Expire => {
                if let Ok(active) = self.ledger.live() {
                    self.ledger.tick = active.end;
                }
            }
            Event::RestartAuthority => {
                self.committed = match &self.committed {
                    Ownership::Unassigned => Ownership::Unassigned,
                    Ownership::Vacant(floor) => Ownership::Vacant(*floor),
                    Ownership::Held(lease) => Ownership::Held(Lease::from_stored(
                        lease.holder().clone(),
                        lease.epoch(),
                        positive(lease.expires_at().0),
                    )),
                };
            }
            Event::InterruptClock => self.clock = Clock::Interrupted,
            Event::ResumeClock => self.clock = Clock::Continuous,
        }
        self.audit();
    }

    fn audit(&self) {
        self.ledger.assert_row(&self.committed);
        for side in [Side::Left, Side::Right] {
            let authority = self.active_view(side);
            let host = &self.hosts[side as usize];
            match (self.clock, host.link) {
                (Clock::Interrupted, _) | (_, Link::Partitioned) => {
                    let grant = authority.grant();
                    assert_eq!(grant, Err(FenceRefusal::Unavailable));
                    if let Some(saved) = &host.saved {
                        let checked = authority.check(saved);
                        assert_eq!(checked, Err(FenceRefusal::Unavailable));
                    }
                }
                (Clock::Continuous, Link::Connected) => self.audit_connected(&authority),
            }
        }
    }

    fn audit_connected(&self, authority: &AuthorityView<'_>) {
        match (authority.grant(), self.ledger.live()) {
            (Ok(actual), Ok(expected)) => {
                assert_eq!(actual.claim(), &expected.claim);
                assert_eq!(actual.expires_at(), AuthorityTime(expected.end));
                let checked = authority.check(actual.claim());
                assert_eq!(checked, Ok(()));
            }
            (Err(actual), Err(expected)) => assert_eq!(actual, expected),
            (actual, _) => panic!("grant disagreed with authority history: {actual:?}"),
        }
        for host in &self.hosts {
            if let Some(saved) = &host.saved {
                let checked = authority.check(saved);
                assert_eq!(checked, self.ledger.verify(saved));
            }
        }
    }
}

fn events() -> impl Strategy<Value = Event> {
    let side = prop::sample::select([Side::Left, Side::Right].as_slice());
    let source = prop::sample::select([ClaimSource::Current, ClaimSource::Saved].as_slice());
    prop_oneof![
        3 => side.clone().prop_map(Event::Acquire),
        2 => side.clone().prop_map(Event::Compete),
        2 => (side.clone(), source.clone()).prop_map(|(side, source)| Event::Supersede(side, source)),
        2 => (side.clone(), source.clone()).prop_map(|(side, source)| Event::Renew(side, source)),
        2 => (side.clone(), source).prop_map(|(side, source)| Event::Release(side, source)),
        3 => side.clone().prop_map(Event::Observe),
        1 => side.clone().prop_map(Event::Partition),
        2 => side.clone().prop_map(Event::Reconnect),
        1 => side.prop_map(Event::RestartSession),
        2 => (0..10_u8).prop_map(Event::Advance),
        1 => Just(Event::Expire),
        1 => Just(Event::RestartAuthority),
        1 => Just(Event::InterruptClock),
        2 => Just(Event::ResumeClock),
    ]
}

proptest! {
    #[test]
    fn authority_history_agrees_after_every_transition(trace in prop::collection::vec(events(), 1..=96)) {
        let mut cluster = Cluster::new();
        for event in trace {
            cluster.step(event);
        }
    }
}

#[test]
fn partitioned_hosts_in_both_orders_keep_the_last_issued_epoch() {
    for first in [Side::Left, Side::Right] {
        let second = first.other();
        let mut cluster = Cluster::new();
        for event in [
            Event::Compete(first),
            Event::Observe(first),
            Event::Partition(first),
            Event::Expire,
            Event::Partition(second),
            Event::Compete(second),
            Event::InterruptClock,
            Event::RestartAuthority,
            Event::Reconnect(second),
            Event::Acquire(second),
            Event::ResumeClock,
            Event::Acquire(second),
            Event::Observe(second),
            Event::Reconnect(first),
            Event::Release(first, ClaimSource::Saved),
            Event::Renew(first, ClaimSource::Saved),
            Event::Advance(1),
            Event::Renew(second, ClaimSource::Saved),
            Event::RestartSession(second),
            Event::Supersede(second, ClaimSource::Saved),
            Event::Release(second, ClaimSource::Saved),
            Event::Release(second, ClaimSource::Current),
            Event::RestartAuthority,
            Event::Compete(first),
        ] {
            cluster.step(event);
        }
        let grant = cluster.active_view(first).grant().unwrap();
        assert_eq!(grant.claim().epoch, epoch(4));
        assert_eq!(grant.claim().holder, holder(first.node(), "1"));
        assert_eq!(grant.expires_at(), AuthorityTime(11));
    }
}
