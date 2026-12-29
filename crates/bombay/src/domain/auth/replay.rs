use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::num::NonZeroUsize;

use super::{
    AuthorityFloor, AuthorityRevision, AuthorizationRefusal, CallerSession, PrincipalAid,
    RequestBinding, RevocationFloors, RuntimeSessionId,
};

/// Why a sequence cannot claim a fresh admission.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReplayRefusal {
    Replayed,
    TooOld,
    Exhausted,
    SessionCapacity,
}

/// The sender has exhausted its session's sequences and must rotate to a fresh session.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SequenceExhausted;

/// The sender's increasing sequence within a single runtime session.
#[derive(Debug, Default)]
pub struct RequestSequence {
    next: u64,
}

impl RequestSequence {
    /// The first sequence a session allocates.
    pub const FIRST: u64 = 0;

    /// Allocate a sequence. The first is [`Self::FIRST`] and `u64::MAX` is
    /// reserved.
    ///
    /// # Errors
    /// Returns `SequenceExhausted` without changing state at the reserved value.
    pub fn issue(&mut self) -> Result<u64, SequenceExhausted> {
        let sequence = self.next;
        self.next = sequence.checked_add(1).ok_or(SequenceExhausted)?;
        Ok(sequence)
    }
}

/// What one [`ReplayWindow::evict_principal`] call left behind.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PrincipalEviction {
    /// Caller sessions purged because they never reached the effective floor.
    pub evicted_sessions: usize,
    /// The effective floor still accepted, which can exceed the requested one.
    pub effective_floor: AuthorityFloor,
}

/// What a [`ReplayWindow`] does for a new caller session once it tracks its capacity.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum AtCapacity {
    Refuse,
    Reclaim,
}

/// Bounded replay state and principal revocation floor for one deployment and
/// receiving runtime.
///
/// It proves only that a sequence is fresh and that no floor refuses its principal. That a
/// request was admitted says nothing about which runtime a link leads to.
///
/// Requests that a gateway forwarded are tracked apart from direct ones: a gateway can
/// neither create, advance nor displace what is known of a caller that calls directly.
pub struct ReplayWindow {
    direct_sessions: TrackedSessions,
    forwarded_sessions: TrackedSessions,
    revocation_floors: RevocationFloors<PrincipalAid>,
}

/// The sequences seen of a bounded number of caller sessions.
struct TrackedSessions {
    windows: BTreeMap<CallerSession, SequenceWindow>,
    capacity: NonZeroUsize,
    at_capacity: AtCapacity,
    /// Positions tracked per session, its highest sequence included.
    width: u32,
    /// Reservations made so far, which orders sessions by their last use.
    reservations: u64,
}

#[derive(Clone, Copy)]
struct SequenceWindow {
    highest: u64,
    // Bit zero is `highest`. Bit n is `highest - n`.
    seen: u128,
    // The window's `reservations` when this session last reserved a sequence.
    last_used: u64,
    // Highest `authority_revision` observed on this runtime session so duplicate
    // or out-of-order `evict_principal` calls never wipe post-rotation replay masks.
    max_seen_revision: AuthorityRevision,
}

impl ReplayWindow {
    /// Configure how many direct, and as many forwarded, caller sessions this receiver can
    /// track.
    ///
    /// It tracks 64 positions per session and refuses a new session at capacity.
    #[must_use]
    pub fn new(sessions: NonZeroUsize) -> Self {
        let tracked = || TrackedSessions::new(sessions, AtCapacity::Refuse, u64::BITS);
        Self {
            direct_sessions: tracked(),
            forwarded_sessions: tracked(),
            revocation_floors: RevocationFloors::new(sessions),
        }
    }

    /// Like [`Self::new`], for a receiver that outlives its callers' sessions.
    ///
    /// It tracks 128 positions per session, so that a caller's concurrent requests may
    /// overtake each other. At capacity a new session takes the place of the least
    /// recently used session of the principal that holds the most, so one principal's
    /// restarts never lock out another.
    ///
    /// A reclaimed session's sequences are forgotten: until its requests' evidence
    /// expires, one of them could be admitted again.
    #[must_use]
    pub fn reclaiming(sessions: NonZeroUsize) -> Self {
        let tracked = || TrackedSessions::new(sessions, AtCapacity::Reclaim, u128::BITS);
        Self {
            direct_sessions: tracked(),
            forwarded_sessions: tracked(),
            revocation_floors: RevocationFloors::new(sessions),
        }
    }

    /// Purge direct and forwarded replay sessions belonging to `revoked` that have only ever
    /// operated below the effective `min_authority_revision` floor, and record
    /// the monotonic floor (`B11`).
    ///
    /// Sessions that have already rotated in-place to `>= effective_floor` keep
    /// their anti-replay bitmask intact across idempotent or out-of-order calls.
    pub fn evict_principal(
        &mut self,
        revoked: &PrincipalAid,
        min_authority_revision: AuthorityRevision,
    ) -> PrincipalEviction {
        self.evict_principal_floor(revoked, AuthorityFloor::AtLeast(min_authority_revision))
    }

    /// Purge every tracked replay session belonging to `revoked` and record a
    /// terminal [`AuthorityFloor::Revoked`] floor refusing all revisions including `u64::MAX`.
    pub fn evict_principal_permanently(&mut self, revoked: &PrincipalAid) -> PrincipalEviction {
        self.evict_principal_floor(revoked, AuthorityFloor::Revoked)
    }

    /// Purge tracked replay sessions belonging to `revoked` not admitted by `floor`,
    /// and record the monotonic floor.
    pub fn evict_principal_floor(
        &mut self,
        revoked: &PrincipalAid,
        floor: AuthorityFloor,
    ) -> PrincipalEviction {
        let effective_floor = self.revocation_floors.raise(revoked.clone(), floor);
        let evicted_sessions = [&mut self.direct_sessions, &mut self.forwarded_sessions]
            .into_iter()
            .flat_map(|tracked| {
                tracked.windows.extract_if(.., |session, window| {
                    &session.principal == revoked
                        && !effective_floor.admits(window.max_seen_revision)
                })
            })
            .count();
        PrincipalEviction {
            evicted_sessions,
            effective_floor,
        }
    }

    /// Runtime sessions this receiver has admitted direct requests from under `principal`,
    /// but never admitted by `floor`.
    pub fn runtimes_of(
        &self,
        principal: &PrincipalAid,
        floor: AuthorityFloor,
    ) -> impl Iterator<Item = &RuntimeSessionId> {
        self.direct_sessions
            .windows
            .iter()
            .filter(move |(session, window)| {
                &session.principal == principal && !floor.admits(window.max_seen_revision)
            })
            .map(|(session, _)| &session.runtime)
    }

    /// Whether this receiver has admitted a direct request of `session` that `floor` admits.
    #[must_use]
    pub fn has_reached(&self, session: &CallerSession, floor: AuthorityFloor) -> bool {
        self.direct_sessions
            .windows
            .get(session)
            .is_some_and(|window| floor.admits(window.max_seen_revision))
    }

    /// Whether a principal other than `principal` has also called directly as `runtime`.
    #[must_use]
    pub fn is_runtime_claimed_by_other(
        &self,
        runtime: &RuntimeSessionId,
        principal: &PrincipalAid,
    ) -> bool {
        self.direct_sessions
            .windows
            .keys()
            .any(|session| &session.runtime == runtime && &session.principal != principal)
    }

    /// Borrow the principal floors that outlive the purged sessions.
    #[must_use]
    pub const fn revocation_floors(&self) -> &RevocationFloors<PrincipalAid> {
        &self.revocation_floors
    }

    /// Whether `principal` is refused in a role that carries no revision.
    ///
    /// Used for roles that carry no authority revision in their wire claim
    /// (such as a `ForwardingHop` gateway or a non-issuing delegated leaf caller).
    /// Once the floors saturate, every principal is refused in those roles.
    #[must_use]
    pub fn is_principal_evicted(&self, principal: &PrincipalAid) -> bool {
        self.revocation_floors.is_evicted(principal)
    }

    /// Check whether `authority_revision` satisfies any recorded revocation
    /// floor for `principal`.
    ///
    /// # Errors
    /// Returns [`AuthorizationRefusal::Stale`] when `principal` was evicted
    /// with a higher `min_authority_revision`, or below the overflow floor.
    pub fn check_authority_revision(
        &self,
        principal: &PrincipalAid,
        authority_revision: AuthorityRevision,
    ) -> Result<(), AuthorizationRefusal> {
        self.revocation_floors.check(principal, authority_revision)
    }

    /// Check whether a direct sequence could be reserved without changing replay state.
    ///
    /// # Errors
    /// Returns the precise replay, age, exhaustion, or capacity refusal.
    pub fn inspect(&self, caller: &CallerSession, sequence: u64) -> Result<(), ReplayRefusal> {
        self.direct_sessions.inspect(caller, sequence)
    }

    /// As [`Self::inspect`], for a request that came directly or through a gateway.
    ///
    /// # Errors
    /// Returns the precise replay, age, exhaustion, or capacity refusal.
    pub fn inspect_request(&self, binding: &RequestBinding) -> Result<(), ReplayRefusal> {
        let tracked = if binding.forwarding.is_some() {
            &self.forwarded_sessions
        } else {
            &self.direct_sessions
        };
        tracked.inspect(&binding.caller, binding.sequence)
    }

    /// Claim an unseen direct sequence at revision `0`. A refused reservation leaves the window
    /// intact.
    ///
    /// # Errors
    /// Returns the precise replay, age, exhaustion, or capacity refusal.
    pub fn reserve(&mut self, caller: &CallerSession, sequence: u64) -> Result<(), ReplayRefusal> {
        self.reserve_at_revision(caller, sequence, AuthorityRevision::ZERO)
    }

    /// Claim an unseen direct sequence while recording `authority_revision` on the
    /// session's window so post-rotation replay masks survive duplicate evictions.
    ///
    /// # Errors
    /// Returns the precise replay, age, exhaustion, or capacity refusal.
    pub fn reserve_at_revision(
        &mut self,
        caller: &CallerSession,
        sequence: u64,
        authority_revision: AuthorityRevision,
    ) -> Result<(), ReplayRefusal> {
        self.direct_sessions
            .reserve(caller, sequence, authority_revision)
    }

    /// Claim the sequence of an authorized request that came directly or through a gateway.
    ///
    /// The session records the request's authority revision only when its caller issued the
    /// grant itself: the revision of another issuer says nothing about the caller.
    ///
    /// # Errors
    /// Returns the precise replay, age, exhaustion, or capacity refusal.
    pub fn reserve_request(&mut self, binding: &RequestBinding) -> Result<(), ReplayRefusal> {
        let caller_revision = if binding.caller.principal == binding.grant_issuer {
            AuthorityRevision::new(binding.authority_revision)
        } else {
            AuthorityRevision::ZERO
        };
        let tracked = if binding.forwarding.is_some() {
            &mut self.forwarded_sessions
        } else {
            &mut self.direct_sessions
        };
        tracked.reserve(&binding.caller, binding.sequence, caller_revision)
    }
}

impl TrackedSessions {
    const fn new(capacity: NonZeroUsize, at_capacity: AtCapacity, width: u32) -> Self {
        Self {
            windows: BTreeMap::new(),
            capacity,
            at_capacity,
            width,
            reservations: 0,
        }
    }

    fn inspect(&self, caller: &CallerSession, sequence: u64) -> Result<(), ReplayRefusal> {
        self.after(caller, sequence, AuthorityRevision::ZERO)
            .map(|_| ())
    }

    fn reserve(
        &mut self,
        caller: &CallerSession,
        sequence: u64,
        authority_revision: AuthorityRevision,
    ) -> Result<(), ReplayRefusal> {
        let next = self.after(caller, sequence, authority_revision)?;
        let reservations = self
            .reservations
            .checked_add(1)
            .ok_or(ReplayRefusal::Exhausted)?;
        self.reservations = reservations;
        let next = SequenceWindow {
            last_used: reservations,
            ..next
        };
        if let Some(window) = self.windows.get_mut(caller) {
            *window = next;
        } else {
            if self.windows.len() >= self.capacity.get()
                && let Some(reclaimed) = self.reclaimable()
            {
                self.windows.remove(&reclaimed);
            }
            self.windows.insert(caller.clone(), next);
        }
        Ok(())
    }

    /// The least recently used session of the principal that holds the most sessions; of
    /// principals that hold equally many, the one whose session was idle longest.
    fn reclaimable(&self) -> Option<CallerSession> {
        // Sessions are ordered by principal first, so each principal's are adjacent.
        let sessions: Vec<_> = self.windows.iter().collect();
        sessions
            .chunk_by(|(one, _), (next, _)| one.principal == next.principal)
            .filter_map(|held| {
                held.iter()
                    .min_by_key(|(_, window)| window.last_used)
                    .map(|(session, window)| (held.len(), Reverse(window.last_used), *session))
            })
            .max_by_key(|(held, idle, _)| (*held, *idle))
            .map(|(_, _, session)| session.clone())
    }

    fn after(
        &self,
        caller: &CallerSession,
        sequence: u64,
        authority_revision: AuthorityRevision,
    ) -> Result<SequenceWindow, ReplayRefusal> {
        if sequence == u64::MAX {
            return Err(ReplayRefusal::Exhausted);
        }
        if let Some(window) = self.windows.get(caller) {
            return window.after(sequence, authority_revision, self.width);
        }
        if self.at_capacity == AtCapacity::Refuse && self.windows.len() >= self.capacity.get() {
            return Err(ReplayRefusal::SessionCapacity);
        }
        Ok(SequenceWindow {
            highest: sequence,
            seen: 1,
            last_used: self.reservations,
            max_seen_revision: authority_revision,
        })
    }
}

impl SequenceWindow {
    fn after(
        self,
        sequence: u64,
        authority_revision: AuthorityRevision,
        width: u32,
    ) -> Result<Self, ReplayRefusal> {
        let max_seen_revision = self.max_seen_revision.max(authority_revision);
        if sequence > self.highest {
            let distance = sequence - self.highest;
            let seen = u32::try_from(distance)
                .ok()
                .and_then(|distance| self.seen.checked_shl(distance))
                .unwrap_or(0);
            return Ok(Self {
                highest: sequence,
                seen: seen | 1,
                max_seen_revision,
                ..self
            });
        }
        let distance = self.highest - sequence;
        if distance >= u64::from(width) {
            return Err(ReplayRefusal::TooOld);
        }
        let bit = 1_u128 << distance;
        if self.seen & bit != 0 {
            return Err(ReplayRefusal::Replayed);
        }
        Ok(Self {
            seen: self.seen | bit,
            max_seen_revision,
            ..self
        })
    }
}

#[cfg(test)]
impl RequestSequence {
    #[allow(dead_code, reason = "the transport tests force sequence exhaustion")]
    pub(crate) const fn at(next: u64) -> Self {
        Self { next }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use super::super::{
        ActorHost, ActorName, AuthorityFloor, DeploymentId, ForwardingProvenance, NodeAid,
        Operation, OperationName, OperationPermission, ProtocolName, RequestScope,
        RevocationFloorState, RevocationFloors, RuntimeSessionId, ScopedActorId, TenantId,
    };
    use super::{
        AuthorityRevision, AuthorizationRefusal, CallerSession, PrincipalAid, PrincipalEviction,
        ReplayRefusal, ReplayWindow, RequestBinding, RequestSequence, SequenceExhausted,
    };

    const REVOKED_AID: &str = "DKxy2sgzfplyr-tgwIxS19f2OchFHtLwPWD3v4oYimBx";
    const SIBLING_AID: &str = "DFs8BBx86uytIM0D2BhsE5rrqVIT8ef8m2pNceHo4XH2";
    const THIRD_AID: &str = "DBFiI632J68c9x1m-y1g7vG-hB1-H6P7xK5R6V8W9X0Y";
    const UNREVOKED_AID: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

    const fn eviction(evicted_sessions: usize, effective_floor: u64) -> PrincipalEviction {
        PrincipalEviction {
            evicted_sessions,
            effective_floor: AuthorityFloor::AtLeast(AuthorityRevision::new(effective_floor)),
        }
    }

    #[test]
    fn request_sequence_reserves_max_without_wrapping() {
        let mut sequence = RequestSequence { next: u64::MAX - 1 };
        let last = sequence.issue();
        assert_eq!(last, Ok(u64::MAX - 1));
        let first_refusal = sequence.issue();
        let retry_refusal = sequence.issue();
        assert_eq!(first_refusal, Err(SequenceExhausted));
        assert_eq!(retry_refusal, Err(SequenceExhausted));
    }

    #[test]
    fn replay_window_evict_principal_purges_sessions_and_fences_stale_revisions() {
        let mut window = ReplayWindow::new(NonZeroUsize::new(8).expect("positive"));
        let revoked = PrincipalAid::try_from(REVOKED_AID).expect("valid AID");
        let sibling = PrincipalAid::try_from(SIBLING_AID).expect("valid AID");
        let session_a = CallerSession {
            principal: revoked.clone(),
            runtime: RuntimeSessionId::try_from(Box::<str>::from("rt-a")).expect("runtime"),
        };
        let session_b = CallerSession {
            principal: revoked.clone(),
            runtime: RuntimeSessionId::try_from(Box::<str>::from("rt-b")).expect("runtime"),
        };
        let sibling_session = CallerSession {
            principal: sibling.clone(),
            runtime: RuntimeSessionId::try_from(Box::<str>::from("rt-c")).expect("runtime"),
        };
        window.reserve(&session_a, 0).expect("admitted");
        window.reserve(&session_b, 4).expect("admitted");
        window.reserve(&sibling_session, 1).expect("admitted");
        assert_eq!(
            window
                .runtimes_of(&revoked, AuthorityFloor::AtLeast(AuthorityRevision::new(1)))
                .collect::<Vec<_>>(),
            [&session_a.runtime, &session_b.runtime]
        );

        let evicted = window.evict_principal(&revoked, AuthorityRevision::new(5));
        assert_eq!(evicted, eviction(2, 5));
        assert_eq!(
            window.check_authority_revision(&revoked, AuthorityRevision::new(4)),
            Err(AuthorizationRefusal::Stale)
        );
        assert_eq!(
            window.check_authority_revision(&revoked, AuthorityRevision::new(5)),
            Ok(())
        );
        assert_eq!(
            window.check_authority_revision(&sibling, AuthorityRevision::new(0)),
            Ok(())
        );

        // Monotonic floor: attempting to lower from 5 to 3 keeps 5.
        assert_eq!(
            window.evict_principal(&revoked, AuthorityRevision::new(3)),
            eviction(0, 5)
        );
        assert_eq!(
            window.check_authority_revision(&revoked, AuthorityRevision::new(4)),
            Err(AuthorizationRefusal::Stale)
        );

        // Post-rotation RPC at revision 5 must remain replay-protected across
        // duplicate (`evict_principal(_, 5)`) and out-of-order (`evict_principal(_, 2)`) evictions.
        window
            .reserve_at_revision(&session_a, 7, AuthorityRevision::new(5))
            .expect("post-rotation sequence admitted");
        assert_eq!(
            window.evict_principal(&revoked, AuthorityRevision::new(5)),
            eviction(0, 5)
        );
        assert_eq!(
            window.evict_principal(&revoked, AuthorityRevision::new(2)),
            eviction(0, 5)
        );
        assert_eq!(
            window.reserve_at_revision(&session_a, 7, AuthorityRevision::new(5)),
            Err(super::ReplayRefusal::Replayed),
            "idempotent or out-of-order eviction must never wipe post-rotation replay masks"
        );
    }

    #[test]
    fn replay_window_sessions_count_as_stale_only_below_the_floor() {
        let rev = AuthorityRevision::new;
        let session = |aid: &str, runtime: &str| CallerSession {
            principal: PrincipalAid::try_from(aid).expect("valid AID"),
            runtime: RuntimeSessionId::try_from(Box::from(runtime)).expect("runtime"),
        };
        let stale = session(REVOKED_AID, "rt-stale");
        let rotated = session(REVOKED_AID, "rt-rotated");
        let unknown = session(REVOKED_AID, "rt-unknown");
        let mut window = ReplayWindow::new(NonZeroUsize::new(8).expect("positive"));
        for (caller, sequence, revision) in [
            (&stale, 0, 1),
            (&rotated, 0, 1),
            (&rotated, 1, 5),
            (&session(SIBLING_AID, "rt-sibling"), 0, 0),
        ] {
            window
                .reserve_at_revision(caller, sequence, rev(revision))
                .expect("admitted");
        }
        // A late eviction below the rotated revision, and one at exactly that revision.
        for floor in [2, 5] {
            assert_eq!(
                window
                    .runtimes_of(&stale.principal, AuthorityFloor::AtLeast(rev(floor)))
                    .collect::<Vec<_>>(),
                [&stale.runtime],
                "floor {floor}"
            );
        }
        assert_eq!(
            window
                .runtimes_of(&stale.principal, AuthorityFloor::AtLeast(rev(6)))
                .count(),
            2
        );
        assert_eq!(
            window
                .runtimes_of(&stale.principal, AuthorityFloor::AtLeast(rev(1)))
                .count(),
            0
        );
        assert_eq!(
            [&stale, &rotated, &unknown]
                .map(|caller| window.has_reached(caller, AuthorityFloor::AtLeast(rev(5)))),
            [false, true, false]
        );
        assert!(!window.has_reached(&rotated, AuthorityFloor::AtLeast(rev(6))));
    }

    #[test]
    fn replay_window_reports_a_runtime_that_another_principal_claims() {
        let principal = |aid: &str| PrincipalAid::try_from(aid).expect("valid AID");
        let runtime =
            |name: &str| RuntimeSessionId::try_from(Box::<str>::from(name)).expect("runtime");
        let mut window = ReplayWindow::new(NonZeroUsize::new(8).expect("positive"));
        for (aid, name) in [
            (REVOKED_AID, "rt-shared"),
            (SIBLING_AID, "rt-shared"),
            (REVOKED_AID, "rt-own"),
        ] {
            let session = CallerSession {
                principal: principal(aid),
                runtime: runtime(name),
            };
            window.reserve(&session, 0).expect("admitted");
        }
        for (name, aid, claimed) in [
            ("rt-shared", REVOKED_AID, true),
            ("rt-own", REVOKED_AID, false),
            ("rt-own", SIBLING_AID, true),
            ("rt-unknown", REVOKED_AID, false),
        ] {
            assert_eq!(
                window.is_runtime_claimed_by_other(&runtime(name), &principal(aid)),
                claimed,
                "{name} {aid}"
            );
        }
    }

    fn session(principal: &str, runtime: &str) -> CallerSession {
        CallerSession {
            principal: PrincipalAid::try_from(principal).expect("valid AID"),
            runtime: RuntimeSessionId::try_from(Box::<str>::from(runtime)).expect("runtime"),
        }
    }

    #[test]
    fn a_full_window_reclaims_the_session_that_was_idle_longest() {
        let mut window = ReplayWindow::reclaiming(NonZeroUsize::new(2).expect("positive"));
        let first = session(REVOKED_AID, "rt-first");
        let second = session(SIBLING_AID, "rt-second");
        window.reserve(&first, 0).expect("admitted");
        window.reserve(&second, 0).expect("admitted");
        // Its later use makes the first session the more recent of the two.
        window.reserve(&first, 1).expect("admitted");
        window
            .reserve(&session(THIRD_AID, "rt-third"), 0)
            .expect("admitted");
        assert_eq!(window.inspect(&first, 0), Err(ReplayRefusal::Replayed));
        assert_eq!(window.inspect(&second, 0), Ok(()));
    }

    #[test]
    fn a_full_window_reclaims_from_the_principal_that_holds_the_most_sessions() {
        let mut window = ReplayWindow::reclaiming(NonZeroUsize::new(3).expect("positive"));
        let lone = session(SIBLING_AID, "rt-lone");
        let older = session(REVOKED_AID, "rt-older");
        let newer = session(REVOKED_AID, "rt-newer");
        // The lone session is idle longest, yet its principal holds the fewest.
        for held in [&lone, &older, &newer] {
            window.reserve(held, 0).expect("admitted");
        }
        window
            .reserve(&session(THIRD_AID, "rt-third"), 0)
            .expect("admitted");
        assert_eq!(window.inspect(&older, 0), Ok(()));
        for kept in [&lone, &newer] {
            assert_eq!(window.inspect(kept, 0), Err(ReplayRefusal::Replayed));
        }
    }

    #[test]
    fn a_sequence_that_arrives_late_still_raises_the_revision_its_session_reached() {
        let mut window = ReplayWindow::new(NonZeroUsize::MIN);
        let caller = session(REVOKED_AID, "rt-direct");
        let rotated = AuthorityFloor::AtLeast(AuthorityRevision::new(3));
        window
            .reserve_at_revision(&caller, 5, AuthorityRevision::new(1))
            .expect("admitted");
        assert!(!window.has_reached(&caller, rotated));
        window
            .reserve_at_revision(&caller, 4, AuthorityRevision::new(3))
            .expect("admitted");
        assert!(window.has_reached(&caller, rotated));
    }

    fn request(principal: &str, session_name: &str, sequence: u64) -> RequestBinding {
        let caller = PrincipalAid::try_from(principal).expect("valid AID");
        let runtime = |name: &str| RuntimeSessionId::try_from(Box::from(name)).expect("runtime");
        RequestBinding {
            caller: CallerSession {
                principal: caller.clone(),
                runtime: runtime(session_name),
            },
            deployment: DeploymentId::try_from(Box::from("deployment")).expect("deployment"),
            scope: RequestScope {
                tenant: TenantId::try_from(Box::from("tenant")).expect("tenant"),
                actor: ScopedActorId {
                    controller: caller.clone(),
                    name: ActorName::try_from(Box::from("counter")).expect("actor"),
                },
                protocol: ProtocolName::try_from(Box::from("counter-v1")).expect("protocol"),
                operation: Operation {
                    name: OperationName::try_from(Box::from("Read")).expect("operation"),
                    permission: OperationPermission::Send,
                },
            },
            target: ActorHost {
                node: node(),
                runtime: runtime("host-runtime"),
                generation: 0,
            },
            sequence,
            grant_issuer: caller,
            authority_revision: 3,
            forwarding: None,
        }
    }

    fn node() -> NodeAid {
        "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse()
            .expect("valid node AID")
    }

    fn through_a_gateway(binding: RequestBinding) -> RequestBinding {
        let gateway = RuntimeSessionId::try_from(Box::from("gateway")).expect("runtime");
        RequestBinding {
            forwarding: Some(ForwardingProvenance::single_hop(node(), gateway)),
            ..binding
        }
    }

    #[test]
    fn a_forwarded_request_proves_nothing_about_a_direct_session() {
        let mut window = ReplayWindow::reclaiming(NonZeroUsize::MIN);
        let direct = request(REVOKED_AID, "rt-direct", 4);
        window.reserve_request(&direct).expect("admitted");

        // Neither a far higher sequence nor another caller's session reaches the direct one.
        let ahead = through_a_gateway(request(REVOKED_AID, "rt-direct", 1_000));
        let other = through_a_gateway(request(SIBLING_AID, "rt-direct", 0));
        for forwarded in [&ahead, &other] {
            window.reserve_request(forwarded).expect("admitted");
            assert_eq!(
                window.inspect_request(forwarded),
                Err(ReplayRefusal::Replayed)
            );
        }
        assert_eq!(
            window.inspect_request(&direct),
            Err(ReplayRefusal::Replayed)
        );
        window
            .reserve_request(&request(REVOKED_AID, "rt-direct", 5))
            .expect("the next direct sequence is fresh");

        let reached = AuthorityFloor::AtLeast(AuthorityRevision::new(3));
        assert!(window.has_reached(&direct.caller, reached));
        assert!(!window.has_reached(&other.caller, reached));
        assert_eq!(
            window
                .runtimes_of(&other.caller.principal, AuthorityFloor::Revoked)
                .count(),
            0
        );
        assert!(
            !window.is_runtime_claimed_by_other(&direct.caller.runtime, &direct.caller.principal)
        );
    }

    #[test]
    fn an_eviction_purges_direct_and_forwarded_sessions_of_the_principal() {
        let mut window = ReplayWindow::new(NonZeroUsize::MIN);
        let direct = request(REVOKED_AID, "rt-direct", 4);
        let forwarded = through_a_gateway(direct.clone());
        for binding in [&direct, &forwarded] {
            window.reserve_request(binding).expect("admitted");
        }
        assert_eq!(
            window.evict_principal(&direct.caller.principal, AuthorityRevision::new(4)),
            eviction(2, 4)
        );
        for binding in [&direct, &forwarded] {
            assert_eq!(window.inspect_request(binding), Ok(()));
        }
    }

    #[test]
    fn replay_window_evict_principal_ignores_zero_floor() {
        let mut window = ReplayWindow::new(NonZeroUsize::new(2).expect("2"));
        let first = PrincipalAid::try_from(REVOKED_AID).expect("valid AID 1");

        assert!(!window.is_principal_evicted(&first));
        assert_eq!(
            window.evict_principal(&first, AuthorityRevision::new(0)),
            eviction(0, 0)
        );
        assert!(
            !window.is_principal_evicted(&first),
            "zero floor must never record an active revocation floor"
        );
        assert_eq!(
            window.evict_principal(&first, AuthorityRevision::new(1)),
            eviction(0, 1)
        );
        assert!(window.is_principal_evicted(&first));
    }

    #[test]
    fn replay_window_evict_principal_maintains_bounded_lru_floors() {
        let rev = AuthorityRevision::new;
        let mut window = ReplayWindow::new(NonZeroUsize::new(2).expect("2"));
        let first = PrincipalAid::try_from(REVOKED_AID).expect("valid AID 1");
        let second = PrincipalAid::try_from(SIBLING_AID).expect("valid AID 2");
        let third = PrincipalAid::try_from(THIRD_AID).expect("valid AID 3");
        let unrevoked = PrincipalAid::try_from(UNREVOKED_AID).expect("valid AID 4");

        let _recorded = window.evict_principal(&first, rev(1));
        let _recorded = window.evict_principal(&second, rev(3));
        for (principal, evicted) in [(&first, true), (&second, true), (&unrevoked, false)] {
            assert_eq!(window.is_principal_evicted(principal), evicted);
        }
        assert_eq!(
            window.revocation_floors().state(),
            RevocationFloorState::Exact
        );

        // Refresh `first` to floor 5 so `second` holds the oldest floor, then displace it.
        let _recorded = window.evict_principal(&first, rev(5));
        let _recorded = window.evict_principal(&third, rev(1));
        assert_eq!(
            window.revocation_floors().state(),
            RevocationFloorState::Saturated {
                overflow_floor: AuthorityFloor::AtLeast(rev(3))
            }
        );

        // The displaced `second` stays fenced at exactly its recorded floor. `first` keeps
        // its own higher floor. The overflow floor now also covers `third`, and fails
        // closed on a principal that was never revoked.
        for (principal, floor) in [(&second, 3), (&first, 5), (&third, 3), (&unrevoked, 3)] {
            assert!(window.is_principal_evicted(principal));
            assert_eq!(
                window.check_authority_revision(principal, rev(floor - 1)),
                Err(AuthorizationRefusal::Stale)
            );
            assert_eq!(
                window.check_authority_revision(principal, rev(floor)),
                Ok(())
            );
        }
    }

    #[test]
    fn an_eviction_below_the_overflow_floor_purges_up_to_that_floor() {
        let rev = AuthorityRevision::new;
        let principal = |aid: &str| PrincipalAid::try_from(aid).expect("valid AID");
        let revoked = principal(REVOKED_AID);
        let session = |runtime: &str| CallerSession {
            principal: revoked.clone(),
            runtime: RuntimeSessionId::try_from(Box::from(runtime)).expect("runtime"),
        };
        for requested in [0, 1] {
            let mut window = ReplayWindow::new(NonZeroUsize::new(2).expect("2"));
            for (runtime, revision) in [("rt-below", 6), ("rt-at", 7)] {
                window
                    .reserve_at_revision(&session(runtime), 0, rev(revision))
                    .expect("admitted");
            }
            for (other, floor) in [(SIBLING_AID, 7), (THIRD_AID, 1), (UNREVOKED_AID, 1)] {
                let _recorded = window.evict_principal(&principal(other), rev(floor));
            }
            assert_eq!(
                window.revocation_floors().state(),
                RevocationFloorState::Saturated {
                    overflow_floor: AuthorityFloor::AtLeast(rev(7))
                }
            );

            // The session at the floor survives; the one below it could never be used again.
            assert_eq!(
                window.evict_principal(&revoked, rev(requested)),
                eviction(1, 7)
            );
            assert_eq!(
                window.reserve_at_revision(&session("rt-at"), 0, rev(7)),
                Err(super::ReplayRefusal::Replayed)
            );
        }
    }

    #[test]
    fn displacing_a_lower_floor_never_lowers_the_overflow_floor() {
        let floor = |value| AuthorityFloor::AtLeast(AuthorityRevision::new(value));
        let mut floors = RevocationFloors::new(NonZeroUsize::MIN);
        assert_eq!(floors.raise("first", floor(5)), floor(5));
        assert_eq!(floors.raise("second", floor(1)), floor(5));
        assert_eq!(floors.raise("third", floor(9)), floor(9));
        assert_eq!(
            floors.state(),
            RevocationFloorState::Saturated {
                overflow_floor: floor(5)
            }
        );
    }

    #[test]
    fn permanent_eviction_refuses_even_max_revision_and_purges_all_sessions() {
        let mut window = ReplayWindow::new(NonZeroUsize::new(8).expect("positive"));
        let revoked = PrincipalAid::try_from(REVOKED_AID).expect("valid AID");
        let sibling = PrincipalAid::try_from(SIBLING_AID).expect("valid AID");
        let session_max = CallerSession {
            principal: revoked.clone(),
            runtime: RuntimeSessionId::try_from(Box::<str>::from("rt-max")).expect("runtime"),
        };
        let sibling_session = CallerSession {
            principal: sibling.clone(),
            runtime: RuntimeSessionId::try_from(Box::<str>::from("rt-sib")).expect("runtime"),
        };
        window
            .reserve_at_revision(&session_max, 1, AuthorityRevision::new(u64::MAX))
            .expect("admitted at u64::MAX");
        window
            .reserve_at_revision(&sibling_session, 1, AuthorityRevision::new(0))
            .expect("sibling admitted");

        let evicted = window.evict_principal_permanently(&revoked);
        assert_eq!(
            evicted,
            PrincipalEviction {
                evicted_sessions: 1,
                effective_floor: AuthorityFloor::Revoked,
            }
        );
        assert_eq!(
            window.check_authority_revision(&revoked, AuthorityRevision::new(u64::MAX)),
            Err(AuthorizationRefusal::Stale),
            "permanent revocation must refuse even u64::MAX"
        );
        assert_eq!(
            window.check_authority_revision(&sibling, AuthorityRevision::new(0)),
            Ok(()),
            "sibling principal must remain unaffected"
        );
        // Attempting to raise a finite floor after permanent revocation must keep Revoked.
        assert_eq!(
            window.evict_principal(&revoked, AuthorityRevision::new(u64::MAX)),
            PrincipalEviction {
                evicted_sessions: 0,
                effective_floor: AuthorityFloor::Revoked,
            }
        );
    }

    #[test]
    fn permanent_revocation_is_spared_when_finite_floors_can_be_displaced() {
        let rev = AuthorityRevision::new;
        let mut floors = RevocationFloors::new(NonZeroUsize::new(2).expect("2"));
        assert_eq!(
            floors.raise("permanent", AuthorityFloor::Revoked),
            AuthorityFloor::Revoked
        );
        assert_eq!(
            floors.raise("finite-old", AuthorityFloor::AtLeast(rev(3))),
            AuthorityFloor::AtLeast(rev(3))
        );
        // Inserting a third key must displace `finite-old` instead of poisoning
        // `overflow_floor` with `AuthorityFloor::Revoked`.
        assert_eq!(
            floors.raise("finite-new", AuthorityFloor::AtLeast(rev(1))),
            AuthorityFloor::AtLeast(rev(3))
        );
        assert_eq!(
            floors.state(),
            RevocationFloorState::Saturated {
                overflow_floor: AuthorityFloor::AtLeast(rev(3)),
            }
        );
        assert_eq!(
            floors.check(&"permanent", rev(u64::MAX)),
            Err(AuthorizationRefusal::Stale)
        );
        assert_eq!(floors.check(&"unrevoked", rev(3)), Ok(()));
    }

    #[test]
    fn finite_floor_folds_into_overflow_when_every_slot_is_permanently_revoked() {
        let rev = AuthorityRevision::new;
        let mut floors = RevocationFloors::new(NonZeroUsize::new(2).expect("2"));
        assert_eq!(
            floors.raise("perm-a", AuthorityFloor::Revoked),
            AuthorityFloor::Revoked
        );
        assert_eq!(
            floors.raise("perm-b", AuthorityFloor::Revoked),
            AuthorityFloor::Revoked
        );
        // Incoming finite floor must fold into overflow_floor instead of displacing a
        // permanent revocation and locking out all honest peers.
        assert_eq!(
            floors.raise("finite-c", AuthorityFloor::AtLeast(rev(4))),
            AuthorityFloor::AtLeast(rev(4))
        );
        assert_eq!(
            floors.state(),
            RevocationFloorState::Saturated {
                overflow_floor: AuthorityFloor::AtLeast(rev(4)),
            }
        );
        assert_eq!(
            floors.check(&"perm-a", rev(u64::MAX)),
            Err(AuthorizationRefusal::Stale)
        );
        assert_eq!(
            floors.check(&"perm-b", rev(u64::MAX)),
            Err(AuthorizationRefusal::Stale)
        );
        assert_eq!(
            floors.check(&"honest", rev(3)),
            Err(AuthorizationRefusal::Stale)
        );
        assert_eq!(floors.check(&"honest", rev(4)), Ok(()));
    }

    #[test]
    fn authority_floor_from_revision_preserves_minimum() {
        let floor = AuthorityFloor::from(AuthorityRevision::new(7));
        assert_eq!(floor, AuthorityFloor::AtLeast(AuthorityRevision::new(7)));
        assert!(!floor.is_open());
        assert!(!floor.admits(AuthorityRevision::new(6)));
        assert!(floor.admits(AuthorityRevision::new(7)));
        assert!(AuthorityFloor::from(AuthorityRevision::ZERO).is_open());
    }
}
