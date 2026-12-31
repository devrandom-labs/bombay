//! What one node's handshakes established about the identifiers behind its links.
//!
//! Each peer's binding is checked on its own, so only this record shows that a key event log
//! is older than one seen before, or that an open link has outlived the grant that let it in.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use arc_swap::ArcSwap;
use bytes::Bytes;
use cesr::core::primitives::Number;
use hashlink::LruCache;
use keri_codec::EventMessage;
use keri_events::Said;
use zenoh::link::VerifiedLinkScope;

use super::key_events::{KeyLogRefusal, parse};
use crate::domain::auth::{
    AidSignatureRefusal, BindingScope, NodeAid, PrincipalAid, RevocationView,
};

/// Identifiers whose key event logs one node remembers.
const MAX_KEY_STATES: usize = 4_096;

/// How this node came to see a key event log. When the record is full, the log of the least
/// regarded identifier is forgotten first.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) enum Regard {
    /// Any node can dial a federated listener.
    Federated,
    /// A member of this mesh, or a node this one dialed.
    Peer,
    /// The one issuer that admits members.
    Issuer,
}

/// The latest event seen of one identifier's log.
#[derive(Debug)]
struct KeyState {
    sn: Number,
    said: Said<'static>,
    regard: Regard,
}

type KeyStates = LruCache<PrincipalAid, Arc<KeyState>>;

#[derive(Clone, Copy, Debug, Default)]
struct AdmittedStanding {
    member_until: Option<u64>,
    router_until: Option<u64>,
}

impl AdmittedStanding {
    fn is_expired_at(self, now_ms: u64) -> bool {
        self.member_until.is_none_or(|until| until <= now_ms)
            && self.router_until.is_none_or(|until| until <= now_ms)
    }
}

type AdmittedNodes = LruCache<Box<str>, AdmittedStanding>;

/// A verified key event log and the identifier it belongs to.
#[derive(Clone, Copy)]
pub(super) struct PresentedLog<'a> {
    pub(super) signer: &'a PrincipalAid,
    pub(super) key_events: Option<&'a Bytes>,
    pub(super) regard: Regard,
}

/// Reads the wall clock in milliseconds; `None` when it is not known.
pub(super) type MillisClock = fn() -> Option<u64>;

/// Shared by every link policy and frame check of one node.
pub(super) struct LinkStanding {
    key_states: ArcSwap<KeyStates>,
    /// When the latest admission grant of each linked member or router expires.
    admitted: ArcSwap<AdmittedNodes>,
    /// The issuer whose grants admit members, where the mesh requires one.
    issuer: Option<PrincipalAid>,
    /// What every expiry behind the node's links is judged by.
    clock: MillisClock,
}

impl LinkStanding {
    pub(super) fn new(issuer: Option<PrincipalAid>) -> Self {
        Self::with_clock(issuer, clock_millis)
    }

    pub(crate) fn with_clock(issuer: Option<PrincipalAid>, clock: MillisClock) -> Self {
        Self {
            key_states: ArcSwap::from_pointee(KeyStates::new(MAX_KEY_STATES)),
            admitted: ArcSwap::from_pointee(AdmittedNodes::new(MAX_KEY_STATES)),
            issuer,
            clock,
        }
    }

    pub(super) const fn clock(&self) -> MillisClock {
        self.clock
    }

    /// Refuse a log that is older than the one seen before of the same identifier, or that
    /// contradicts it, and remember it otherwise.
    ///
    /// The caller has verified the signature that covers the log. A log that replaces an event
    /// seen before is refused even where KERI lets a recovery supersede that event: this node
    /// cannot tell the two apart, and accepts the recovered log once it restarts.
    pub(super) fn observe(&self, presented: PresentedLog<'_>) -> Result<(), AidSignatureRefusal> {
        let mut outcome = Ok(());
        self.key_states.rcu(|known| {
            let mut next = KeyStates::clone(known);
            outcome = advance(&mut next, presented);
            next
        });
        Ok(outcome?)
    }

    /// Remember that `node` holds a `scope` grant until `expires_at_ms`.
    pub(super) fn admit(&self, node: &NodeAid, scope: BindingScope, expires_at_ms: u64) {
        if scope == BindingScope::FederatedPointToPoint {
            return;
        }
        let now_ms = (self.clock)();
        let key: Box<str> = node.to_qb64().into();
        self.admitted.rcu(|admitted| {
            let mut next = AdmittedNodes::clone(admitted);
            let mut entry = next.get(&key).copied().unwrap_or_default();
            match scope {
                BindingScope::ClusterRouter => {
                    entry.router_until = Some(raise_until(entry.router_until, expires_at_ms));
                    entry.member_until = Some(raise_until(entry.member_until, expires_at_ms));
                }
                BindingScope::ClusterMember => {
                    entry.member_until = Some(raise_until(entry.member_until, expires_at_ms));
                }
                BindingScope::FederatedPointToPoint => return next,
            }
            if next.len() >= MAX_KEY_STATES
                && !next.contains_key(&key)
                && !evict_one_expired(&mut next, now_ms)
            {
                next.remove_lru();
            }
            next.insert(key.clone(), entry);
            next
        });
    }

    /// Whether the grant that admitted `node` for `scope` still holds. `None` for a node
    /// that no grant admitted, or whose entry was displaced once the bounded cache filled.
    pub(super) fn admission_holds(
        &self,
        node: &str,
        scope: VerifiedLinkScope,
        revocations: &RevocationView,
    ) -> Option<bool> {
        let issuer = self.issuer.as_ref()?;
        if scope == VerifiedLinkScope::FederatedPointToPoint {
            return Some(true);
        }
        let admitted = self.admitted.load();
        let entry = *admitted.peek(node)?;
        let until = match scope {
            VerifiedLinkScope::ClusterRouter => entry.router_until,
            VerifiedLinkScope::ClusterMember => entry.member_until,
            VerifiedLinkScope::FederatedPointToPoint => return Some(true),
        };
        let Some(until) = until else {
            return Some(false);
        };
        Some(
            issuer_in_good_standing(issuer, revocations)
                && (self.clock)().is_some_and(|now_ms| now_ms < until),
        )
    }

    pub(super) const fn requires_admission(&self) -> bool {
        self.issuer.is_some()
    }

    /// The members that `issuer` admitted.
    pub(super) fn admitted_by(&self, issuer: &PrincipalAid) -> Vec<PrincipalAid> {
        if self.issuer.as_ref() != Some(issuer) {
            return Vec::new();
        }
        self.admitted
            .load()
            .iter()
            .filter_map(|(node, _)| PrincipalAid::try_from(&**node).ok())
            .collect()
    }
}

/// A grant carries no revision of its issuer's authority, so any floor revokes it.
pub(super) fn issuer_in_good_standing(issuer: &PrincipalAid, revocations: &RevocationView) -> bool {
    revocations.floor(issuer).is_open()
}

fn raise_until(existing: Option<u64>, expires_at_ms: u64) -> u64 {
    existing.map_or(expires_at_ms, |until| until.max(expires_at_ms))
}

fn evict_one_expired(admitted: &mut AdmittedNodes, now_ms: Option<u64>) -> bool {
    let Some(now_ms) = now_ms else {
        return false;
    };
    let expired = admitted
        .iter()
        .find(|(_, standing)| standing.is_expired_at(now_ms))
        .map(|(node, _)| node.clone());
    expired.is_some_and(|node| admitted.remove(&node).is_some())
}

/// The wall clock in milliseconds; `None` when it reads a time before 1970.
fn clock_millis() -> Option<u64> {
    let since_epoch = SystemTime::now().duration_since(UNIX_EPOCH).ok()?;
    u64::try_from(since_epoch.as_millis()).ok()
}

fn advance(known: &mut KeyStates, presented: PresentedLog<'_>) -> Result<(), KeyLogRefusal> {
    let PresentedLog {
        signer,
        key_events,
        regard,
    } = presented;
    let observed = known.get(signer).cloned();
    let Some(key_events) = key_events else {
        // Without a log, the latest keys of an identifier that rotated them are not proven.
        return match observed {
            Some(observed) => Err(KeyLogRefusal::RolledBack {
                observed: observed.sn,
            }),
            None => Ok(()),
        };
    };
    let events = match (parse(key_events), &observed) {
        (Ok(events), _) => events,
        // The identity provider reads a log that Bombay does not.
        (Err(_unread), None) => return Ok(()),
        (Err(unread), Some(_)) => return Err(unread),
    };
    let latest = events.last().ok_or(KeyLogRefusal::Empty)?.event();
    if *latest.prefix() != *signer.as_ref() {
        return Err(KeyLogRefusal::OtherIdentifier);
    }
    if let Some(observed) = &observed {
        if latest.sn() < observed.sn {
            return Err(KeyLogRefusal::RolledBack {
                observed: observed.sn,
            });
        }
        let continues = events
            .iter()
            .map(EventMessage::event)
            .any(|event| event.sn() == observed.sn && *event.said() == observed.said);
        if !continues {
            return Err(KeyLogRefusal::Duplicitous { at: observed.sn });
        }
    } else if known.len() >= MAX_KEY_STATES && !forget_least_regarded(known, regard) {
        return Ok(());
    }
    known.insert(
        signer.clone(),
        Arc::new(KeyState {
            sn: latest.sn(),
            said: latest.said().clone().into_static(),
            regard: observed.map_or(regard, |observed| observed.regard.max(regard)),
        }),
    );
    Ok(())
}

/// Forget the least recently seen log among those of the lowest regard, unless even that is
/// regarded more highly than the `newcomer`.
fn forget_least_regarded(known: &mut KeyStates, newcomer: Regard) -> bool {
    let least = known
        .iter()
        .min_by_key(|(_, state)| state.regard)
        .filter(|(_, state)| state.regard <= newcomer)
        .map(|(signer, _)| signer.clone());
    least.is_some_and(|signer| known.remove(&signer).is_some())
}

#[cfg(test)]
mod tests {
    use core::num::NonZeroUsize;

    use keri_events::Identifier;

    use super::*;
    use crate::domain::auth::{AuthorityRevision, RevocationFloors};

    fn aid(text: &str) -> PrincipalAid {
        text.parse().expect("valid AID")
    }

    fn member() -> NodeAid {
        "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse()
            .expect("valid node AID")
    }

    fn state(regard: Regard) -> Arc<KeyState> {
        let node = member();
        let Identifier::SelfAddressing(said) = node.as_ref() else {
            panic!("a self-addressing identifier");
        };
        Arc::new(KeyState {
            sn: Number::new(1),
            said: said.clone().into_static(),
            regard,
        })
    }

    #[test]
    fn a_member_outlives_neither_its_grant_nor_its_issuer() {
        let issuer = aid("DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA");
        let standing = LinkStanding::new(Some(issuer.clone()));
        let node = member();
        let open = RevocationView::default();
        assert_eq!(
            standing.admission_holds(&node.to_qb64(), VerifiedLinkScope::ClusterMember, &open),
            None
        );
        standing.admit(&node, BindingScope::ClusterMember, 1);
        assert_eq!(
            standing.admission_holds(&node.to_qb64(), VerifiedLinkScope::ClusterMember, &open),
            Some(false)
        );
        standing.admit(&node, BindingScope::ClusterMember, u64::MAX);
        assert_eq!(
            standing.admission_holds(&node.to_qb64(), VerifiedLinkScope::ClusterMember, &open),
            Some(true)
        );
        assert_eq!(
            standing.admission_holds(&node.to_qb64(), VerifiedLinkScope::ClusterRouter, &open),
            Some(false)
        );
        assert_eq!(
            standing.admission_holds(
                &node.to_qb64(),
                VerifiedLinkScope::FederatedPointToPoint,
                &open
            ),
            Some(true)
        );
        assert_eq!(
            standing.admitted_by(&issuer),
            [PrincipalAid::from(node.clone())]
        );

        let mut floors = RevocationFloors::new(NonZeroUsize::MIN);
        let _raised = floors.raise(issuer, AuthorityRevision::new(1).into());
        assert_eq!(
            standing.admission_holds(
                &node.to_qb64(),
                VerifiedLinkScope::ClusterMember,
                &floors.view()
            ),
            Some(false)
        );
    }

    #[test]
    fn an_admission_ends_with_the_millisecond_its_grant_names_and_without_a_clock() {
        let issuer = || Some(aid("DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"));
        let node = member();
        let other: NodeAid = "EKYLUMmNPZeEs77Zvclf0bSN5IN-mLfLpx2ySb-HDlk4"
            .parse()
            .expect("valid node AID");
        let open = RevocationView::default();
        for (expires_at_ms, holds) in [(1_999, false), (2_000, false), (2_001, true)] {
            let standing = LinkStanding::with_clock(issuer(), || Some(2_000));
            standing.admit(&node, BindingScope::ClusterMember, expires_at_ms);
            standing.admit(&other, BindingScope::ClusterRouter, 5_000);
            assert_eq!(
                standing.admission_holds(&node.to_qb64(), VerifiedLinkScope::ClusterMember, &open),
                Some(holds),
                "{expires_at_ms}"
            );
            assert_eq!(
                standing.admission_holds(&other.to_qb64(), VerifiedLinkScope::ClusterRouter, &open),
                Some(true)
            );
        }
        let dual = LinkStanding::with_clock(issuer(), || Some(2_000));
        dual.admit(&node, BindingScope::ClusterRouter, 1_500);
        dual.admit(&node, BindingScope::ClusterMember, 3_000);
        assert_eq!(
            dual.admission_holds(&node.to_qb64(), VerifiedLinkScope::ClusterRouter, &open),
            Some(false)
        );
        assert_eq!(
            dual.admission_holds(&node.to_qb64(), VerifiedLinkScope::ClusterMember, &open),
            Some(true)
        );
        let unclocked = LinkStanding::with_clock(issuer(), || None);
        unclocked.admit(&node, BindingScope::ClusterMember, u64::MAX);
        assert_eq!(
            unclocked.admission_holds(&node.to_qb64(), VerifiedLinkScope::ClusterMember, &open),
            Some(false)
        );
    }

    #[test]
    fn a_full_record_forgets_the_least_regarded_log_first() {
        let mut known = KeyStates::new(MAX_KEY_STATES);
        let peer = aid("DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA");
        let stranger = PrincipalAid::from(member());
        known.insert(peer.clone(), state(Regard::Peer));
        known.insert(stranger, state(Regard::Federated));
        assert!(forget_least_regarded(&mut known, Regard::Federated));
        assert!(known.contains_key(&peer));
        assert!(!forget_least_regarded(&mut known, Regard::Federated));
        assert!(forget_least_regarded(&mut known, Regard::Peer));
        assert!(known.is_empty());
    }
}
