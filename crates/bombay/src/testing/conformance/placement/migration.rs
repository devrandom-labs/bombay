//! Portable planned-migration conformance laws (`MIG-01` to `MIG-06`) for any
//! [`PlacementFixture`] whose authority implements [`MigrationAuthorityPort`].

use core::error::Error;
use core::fmt;
use core::iter;
use core::num::NonZeroU64;
use core::slice;

use crate::ports::placement::{
    AbortOutcome, AttemptEnd, AuthorityClock, AuthorityTime, FenceRefusal, GrantRenewal,
    HandoffRecord, Holder, MemberEligibility, MembershipRefusal, MigrationAuthorityPort,
    MigrationId, MigrationPortError, MigrationRead, MigrationRefusal, MigrationStanding,
    OwnedPlacementRefusal, Ownership, OwnershipEpoch, PlacementAuthorityPort, PlacementClaim,
    PlacementGrant, PlacementPortError, PlacementRead, PlacementScope, QuiescedImage, SourceFreeze,
    StreamVersion,
};

use super::PlacementFixture;
use super::laws::{NODE_A_AID, ScenarioContext, nz64, sample_holder};

/// The planned-migration laws verified by [`run_migration_conformance`].
#[must_use]
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub enum MigrationLaw {
    Mig01FreezeExclusivity,
    Mig02QuiescenceRecord,
    Mig03CommitsEndAttempt,
    Mig04TargetGate,
    Mig05HandoffFence,
    Mig06ReadCoherence,
}

impl MigrationLaw {
    /// Every migration law in canonical execution order.
    pub const ALL: [Self; 6] = [
        Self::Mig01FreezeExclusivity,
        Self::Mig02QuiescenceRecord,
        Self::Mig03CommitsEndAttempt,
        Self::Mig04TargetGate,
        Self::Mig05HandoffFence,
        Self::Mig06ReadCoherence,
    ];

    /// Stable law identifier (e.g. `"MIG-01"`).
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::Mig01FreezeExclusivity => "MIG-01",
            Self::Mig02QuiescenceRecord => "MIG-02",
            Self::Mig03CommitsEndAttempt => "MIG-03",
            Self::Mig04TargetGate => "MIG-04",
            Self::Mig05HandoffFence => "MIG-05",
            Self::Mig06ReadCoherence => "MIG-06",
        }
    }
}

impl fmt::Display for MigrationLaw {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.code())
    }
}

/// Typed failure returned by [`run_migration_conformance`] and [`run_migration_law`].
#[must_use]
#[derive(Debug, thiserror::Error)]
pub enum MigrationConformanceFailure<FixtureError, PortError>
where
    FixtureError: Error + Send + Sync + 'static,
    PortError: Error + Send + Sync + 'static,
{
    #[error("placement fixture setup or teardown failed")]
    Fixture(#[source] Box<FixtureError>),
    #[error("migration authority port returned unexpected error")]
    Port(#[source] Box<MigrationPortError<PortError>>),
    #[error("migration law {law} violated: {detail}")]
    InvariantViolated { law: MigrationLaw, detail: String },
}

type PortCause<Fixture> =
    <<Fixture as PlacementFixture>::Authority as PlacementAuthorityPort>::Error;

type Failure<Fixture> =
    MigrationConformanceFailure<<Fixture as PlacementFixture>::Error, PortCause<Fixture>>;

type LawResult<Fixture, T = ()> = Result<T, Failure<Fixture>>;

/// Execute every law in [`MigrationLaw::ALL`] against `fixture`.
///
/// # Errors
/// Returns the first [`MigrationConformanceFailure`] encountered.
pub async fn run_migration_conformance<Fixture>(fixture: &Fixture) -> LawResult<Fixture>
where
    Fixture: PlacementFixture,
    Fixture::Authority: MigrationAuthorityPort,
{
    for law in MigrationLaw::ALL {
        run_migration_law(fixture, law).await?;
    }
    Ok(())
}

/// Execute one [`MigrationLaw`] against a fresh authority from `fixture`.
///
/// # Errors
/// Returns [`MigrationConformanceFailure`] if the fixture or authority violates `law`.
pub async fn run_migration_law<Fixture>(fixture: &Fixture, law: MigrationLaw) -> LawResult<Fixture>
where
    Fixture: PlacementFixture,
    Fixture::Authority: MigrationAuthorityPort,
{
    let authority = fixture.open().await.map_err(fixture_failure::<Fixture>)?;
    let clock = fixture.clock(&authority);
    let lab = Lab {
        fixture,
        authority: &authority,
        clock: &clock,
        law,
        scenario: ScenarioContext::new(&law.code().to_lowercase()),
    };
    let outcome = match law {
        MigrationLaw::Mig01FreezeExclusivity => verify_mig01(&lab).await,
        MigrationLaw::Mig02QuiescenceRecord => verify_mig02(&lab).await,
        MigrationLaw::Mig03CommitsEndAttempt => verify_mig03(&lab).await,
        MigrationLaw::Mig04TargetGate => verify_mig04(&lab).await,
        MigrationLaw::Mig05HandoffFence => verify_mig05(&lab).await,
        MigrationLaw::Mig06ReadCoherence => verify_mig06(&lab).await,
    };
    drop(clock);
    let closed = fixture
        .close(authority)
        .await
        .map_err(fixture_failure::<Fixture>);
    outcome.and(closed)
}

fn fixture_failure<Fixture: PlacementFixture>(error: Fixture::Error) -> Failure<Fixture> {
    MigrationConformanceFailure::Fixture(Box::new(error))
}

fn port_failure<Fixture: PlacementFixture>(
    error: impl Into<MigrationPortError<PortCause<Fixture>>>,
) -> Failure<Fixture> {
    MigrationConformanceFailure::Port(Box::new(error.into()))
}

/// The claim of the lease `read` shows held, whether or not it has expired.
fn held_claim(read: &PlacementRead) -> Option<PlacementClaim> {
    let row = read.row()?;
    match &row.ownership {
        Ownership::Held(lease) => Some(PlacementClaim {
            scope: row.scope.clone(),
            holder: lease.holder().clone(),
            epoch: lease.epoch(),
        }),
        Ownership::Unassigned | Ownership::Vacant(_) => None,
    }
}

/// Attempt ids at the boundaries of the id space.
const IDS: [u64; 3] = [1, 2, u64::MAX];

const TERM: u64 = 10;

fn attempt(id: u64, source: &PlacementClaim, target: &Holder) -> SourceFreeze {
    SourceFreeze::new(nz64(id), source.clone(), target.clone())
        .expect("conformance freezes name a distinct target")
}

const fn version(value: u64) -> StreamVersion {
    StreamVersion::new(value)
}

/// One law run over one fresh authority.
struct Lab<'run, Fixture: PlacementFixture> {
    fixture: &'run Fixture,
    authority: &'run Fixture::Authority,
    clock: &'run Fixture::Clock,
    law: MigrationLaw,
    scenario: ScenarioContext,
}

impl<Fixture> Lab<'_, Fixture>
where
    Fixture: PlacementFixture,
    Fixture::Authority: MigrationAuthorityPort,
{
    fn check(&self, condition: bool, detail: impl FnOnce() -> String) -> LawResult<Fixture> {
        if condition {
            Ok(())
        } else {
            Err(MigrationConformanceFailure::InvariantViolated {
                law: self.law,
                detail: detail(),
            })
        }
    }

    async fn admit(&self) -> LawResult<Fixture> {
        for holder in [
            &self.scenario.holder_a,
            &self.scenario.holder_b,
            &self.scenario.holder_c,
        ] {
            self.eligibility(holder, MemberEligibility::Eligible)
                .await?;
        }
        Ok(())
    }

    async fn eligibility(
        &self,
        holder: &Holder,
        eligibility: MemberEligibility,
    ) -> LawResult<Fixture> {
        self.fixture
            .set_member_eligibility(
                self.authority,
                &self.scenario.deployment,
                holder,
                eligibility,
            )
            .await
            .map_err(fixture_failure::<Fixture>)
    }

    /// Hold `scope` for holder A.
    async fn hold(&self, scope: &PlacementScope) -> LawResult<Fixture, PlacementGrant> {
        self.authority
            .acquire(
                self.scenario
                    .acquire(scope.clone(), self.scenario.holder_a.clone(), TERM),
            )
            .await
            .map_err(port_failure::<Fixture>)
    }

    /// A holder on holder A's node with another runtime session, admitted to the deployment.
    async fn node_a_session(&self, session: &str) -> LawResult<Fixture, Holder> {
        let holder = sample_holder(NODE_A_AID, &format!("{}-{session}", self.law.code()));
        self.eligibility(&holder, MemberEligibility::Eligible)
            .await?;
        Ok(holder)
    }

    /// `holder` supersedes the live claim `expected`.
    async fn supersede(
        &self,
        holder: &Holder,
        expected: &PlacementClaim,
    ) -> Result<PlacementGrant, PlacementPortError<PortCause<Fixture>>> {
        self.authority
            .acquire(self.scenario.supersede(
                expected.scope.clone(),
                holder.clone(),
                expected.clone(),
                TERM,
            ))
            .await
    }

    /// `holder` acquires `scope` (an expired or vacant lease).
    async fn acquire(
        &self,
        holder: &Holder,
        scope: &PlacementScope,
    ) -> Result<PlacementGrant, PlacementPortError<PortCause<Fixture>>> {
        self.authority
            .acquire(self.scenario.acquire(scope.clone(), holder.clone(), TERM))
            .await
    }

    /// A commit the law requires to succeed.
    fn committed(
        &self,
        call: &str,
        outcome: Result<PlacementGrant, PlacementPortError<PortCause<Fixture>>>,
    ) -> LawResult<Fixture, PlacementGrant> {
        outcome.map_err(|error| match error {
            PlacementPortError::Refused(refusal) => {
                MigrationConformanceFailure::InvariantViolated {
                    law: self.law,
                    detail: format!("{call} was refused: {refusal:?}"),
                }
            }
            other => port_failure::<Fixture>(other),
        })
    }

    /// Assert that a commit was refused with exactly `expected`.
    fn commit_refused(
        &self,
        call: &str,
        outcome: &Result<PlacementGrant, PlacementPortError<PortCause<Fixture>>>,
        expected: &OwnedPlacementRefusal,
    ) -> LawResult<Fixture> {
        self.check(
            matches!(outcome, Err(PlacementPortError::Refused(refusal)) if refusal == expected),
            || format!("{call} returned {outcome:?}, expected refusal {expected:?}"),
        )
    }

    /// What `abort` must report for `source` once its attempt has ended: `Reopened` when the
    /// exact source lease passes the fence `observe` shows, otherwise that exact refusal.
    async fn reopening(&self, source: &PlacementClaim) -> LawResult<Fixture, AbortOutcome> {
        let observed = self
            .authority
            .observe(&source.scope)
            .await
            .map_err(port_failure::<Fixture>)?;
        Ok(observed
            .check_claim(source)
            .map_or_else(AbortOutcome::SourceEnded, |()| AbortOutcome::Reopened))
    }

    async fn advance_to(&self, target: AuthorityTime) -> LawResult<Fixture> {
        let now = self.clock.now();
        let delta = target.0.checked_sub(now.0).and_then(NonZeroU64::new);
        self.check(delta.is_some(), || {
            format!("clock {now:?} already reached {target:?}")
        })?;
        let Some(delta) = delta else {
            return Ok(());
        };
        let reached = self
            .fixture
            .advance_clock_by(self.authority, delta)
            .await
            .map_err(fixture_failure::<Fixture>)?;
        self.check(reached == target, || {
            format!("clock advanced to {reached:?}, expected {target:?}")
        })
    }

    async fn read(&self, scope: &PlacementScope) -> LawResult<Fixture, MigrationRead> {
        self.authority
            .migration(scope)
            .await
            .map_err(port_failure::<Fixture>)
    }

    /// A refusal where the law requires success violates the law; any other error is the port's.
    fn required<T>(
        &self,
        call: &str,
        outcome: Result<T, MigrationPortError<PortCause<Fixture>>>,
    ) -> LawResult<Fixture, T> {
        outcome.map_err(|error| match error {
            MigrationPortError::Refused(refusal) => {
                MigrationConformanceFailure::InvariantViolated {
                    law: self.law,
                    detail: format!("{call} was refused: {refusal:?}"),
                }
            }
            MigrationPortError::Placement(placement) => port_failure::<Fixture>(placement),
        })
    }

    async fn freeze(&self, freeze: &SourceFreeze) -> LawResult<Fixture> {
        self.required("freeze", self.authority.freeze(freeze.clone()).await)
    }

    async fn record(
        &self,
        freeze: &SourceFreeze,
        recovery: StreamVersion,
    ) -> LawResult<Fixture, QuiescedImage> {
        self.required(
            "record_quiescence",
            self.authority.record_quiescence(freeze, recovery).await,
        )
    }

    async fn abort(&self, freeze: &SourceFreeze) -> LawResult<Fixture, AbortOutcome> {
        self.required("abort", self.authority.abort(freeze).await)
    }

    /// Assert that `outcome` is exactly the refusal `expected`.
    fn refused<T: fmt::Debug>(
        &self,
        call: &str,
        outcome: Result<T, MigrationPortError<PortCause<Fixture>>>,
        expected: MigrationRefusal,
    ) -> LawResult<Fixture> {
        match outcome {
            Err(MigrationPortError::Refused(refusal)) if refusal == expected => Ok(()),
            other => self.check(false, || {
                format!("{call} returned {other:?}, expected refusal {expected:?}")
            }),
        }
    }

    fn standing(
        &self,
        read: &MigrationRead,
        expected: Option<&MigrationStanding>,
    ) -> LawResult<Fixture> {
        self.check(read.active.as_ref() == expected, || {
            format!("active standing {:?}, expected {expected:?}", read.active)
        })
    }

    fn ended(&self, read: &MigrationRead, expected: &AttemptEnd) -> LawResult<Fixture> {
        self.check(read.last.as_ref() == Some(expected), || {
            format!("last attempt end {:?}, expected {expected:?}", read.last)
        })
    }

    /// `MIG-06`: `observe` shows a freeze exactly when `migration` shows an active attempt whose
    /// source is the held lease, expired or not.
    async fn coherent(&self, scope: &PlacementScope) -> LawResult<Fixture, MigrationRead> {
        let read = self.read(scope).await?;
        let observed = self
            .authority
            .observe(scope)
            .await
            .map_err(port_failure::<Fixture>)?;
        let current = held_claim(&observed);
        let expected = read
            .active
            .as_ref()
            .map(MigrationStanding::freeze)
            .filter(|freeze| Some(freeze.source()) == current.as_ref());
        self.check(observed.freeze() == expected, || {
            format!(
                "observe freeze {:?} disagrees with migration active {:?}",
                observed.freeze(),
                read.active
            )
        })?;
        Ok(read)
    }
}

/// `MIG-01`: one active attempt per scope, strictly increasing ids, live exact source only.
async fn verify_mig01<Fixture>(lab: &Lab<'_, Fixture>) -> LawResult<Fixture>
where
    Fixture: PlacementFixture,
    Fixture::Authority: MigrationAuthorityPort,
{
    lab.admit().await?;
    let scenario = &lab.scenario;
    let scope = scenario.scope("mig-01");
    let source = lab.hold(&scope).await?.into_claim();
    let unheld = PlacementClaim {
        scope: scenario.scope("mig-01-vacant"),
        ..source.clone()
    };
    lab.refused(
        "freeze of an unheld scope",
        lab.authority
            .freeze(attempt(1, &unheld, &scenario.holder_b))
            .await,
        MigrationRefusal::Fence(FenceRefusal::Vacant { last_issued: None }),
    )?;
    let mut high_water: Option<MigrationId> = None;
    for id in IDS {
        mig01_exclusive(lab, &source, id, high_water).await?;
        high_water = Some(MigrationId::new(nz64(id)));
    }
    mig01_lease_end(lab).await
}

/// One attempt at `id`: ids at or below the high-water mark and rivals are refused, and an exact
/// retry changes nothing.
async fn mig01_exclusive<Fixture>(
    lab: &Lab<'_, Fixture>,
    source: &PlacementClaim,
    id: u64,
    high_water: Option<MigrationId>,
) -> LawResult<Fixture>
where
    Fixture: PlacementFixture,
    Fixture::Authority: MigrationAuthorityPort,
{
    let scenario = &lab.scenario;
    let freeze = attempt(id, source, &scenario.holder_b);
    if let Some(high_water) = high_water {
        let mark = high_water.get().get();
        let below = (mark > 1).then_some(("below", 1));
        for (label, stale) in iter::once(("at", mark)).chain(below) {
            lab.refused(
                &format!("freeze {label} the high-water id"),
                lab.authority
                    .freeze(attempt(stale, source, &scenario.holder_c))
                    .await,
                MigrationRefusal::StaleAttempt { high_water },
            )?;
        }
    }
    lab.freeze(&freeze).await?;
    lab.freeze(&freeze).await?;
    let frozen = MigrationStanding::Frozen(freeze.clone());
    lab.standing(&lab.read(&source.scope).await?, Some(&frozen))?;
    if let Some(higher) = id.checked_add(1) {
        lab.refused(
            "freeze of a higher id while another attempt is active",
            lab.authority
                .freeze(attempt(higher, source, &scenario.holder_c))
                .await,
            MigrationRefusal::AlreadyActive {
                active: freeze.id(),
            },
        )?;
        lab.standing(&lab.read(&source.scope).await?, Some(&frozen))?;
    }
    lab.refused(
        "freeze while another attempt is active",
        lab.authority
            .freeze(attempt(id, source, &scenario.holder_c))
            .await,
        MigrationRefusal::AlreadyActive {
            active: freeze.id(),
        },
    )?;
    lab.standing(&lab.read(&source.scope).await?, Some(&frozen))?;
    let aborted = lab.abort(&freeze).await?;
    lab.check(aborted == AbortOutcome::Reopened, || {
        format!("abort of a live source returned {aborted:?}")
    })
}

/// A freeze is accepted one tick before the lease end and refused at it.
async fn mig01_lease_end<Fixture>(lab: &Lab<'_, Fixture>) -> LawResult<Fixture>
where
    Fixture: PlacementFixture,
    Fixture::Authority: MigrationAuthorityPort,
{
    let scenario = &lab.scenario;
    let grant = lab.hold(&scenario.scope("mig-01-lapse")).await?;
    let lease_end = grant.expires_at();
    let source = grant.into_claim();
    let before_end = AuthorityTime(lease_end.0.checked_sub(1).expect("lease ends after start"));
    lab.advance_to(before_end).await?;
    let live = attempt(1, &source, &scenario.holder_b);
    lab.freeze(&live).await?;
    let aborted = lab.abort(&live).await?;
    lab.check(aborted == AbortOutcome::Reopened, || {
        format!("abort one tick before the lease end returned {aborted:?}")
    })?;
    lab.advance_to(lease_end).await?;
    lab.refused(
        "freeze at the lease end",
        lab.authority
            .freeze(attempt(2, &source, &scenario.holder_b))
            .await,
        MigrationRefusal::Fence(FenceRefusal::Expired { at: lease_end }),
    )
}

/// `MIG-02`: quiescence is attempt-exact, the first record wins, and retries at or above it are
/// idempotent.
async fn verify_mig02<Fixture>(lab: &Lab<'_, Fixture>) -> LawResult<Fixture>
where
    Fixture: PlacementFixture,
    Fixture::Authority: MigrationAuthorityPort,
{
    lab.admit().await?;
    for (id, recorded) in IDS.into_iter().zip([0, 1, u64::MAX]) {
        mig02_first_record_wins(lab, id, version(recorded)).await?;
    }
    mig02_lapse(lab).await?;
    mig02_retry_after_lapse(lab).await
}

/// At the source lease end, `record_quiescence` and `release` are refused and leave the
/// standing, and an exact `freeze` retry still succeeds.
async fn mig02_lapse<Fixture>(lab: &Lab<'_, Fixture>) -> LawResult<Fixture>
where
    Fixture: PlacementFixture,
    Fixture::Authority: MigrationAuthorityPort,
{
    let scenario = &lab.scenario;
    let scope = scenario.scope("mig-02-lapse");
    let grant = lab.hold(&scope).await?;
    let expires_at = grant.expires_at();
    let source = grant.into_claim();
    let freeze = attempt(1, &source, &scenario.holder_b);
    lab.freeze(&freeze).await?;
    lab.advance_to(expires_at).await?;
    lab.refused(
        "record at the lease end",
        lab.authority.record_quiescence(&freeze, version(3)).await,
        MigrationRefusal::Fence(FenceRefusal::Expired { at: expires_at }),
    )?;
    let frozen = MigrationStanding::Frozen(freeze.clone());
    lab.standing(&lab.read(&scope).await?, Some(&frozen))?;
    lab.freeze(&freeze).await?;
    lab.standing(&lab.read(&scope).await?, Some(&frozen))?;
    let released = lab.authority.release(&source).await;
    lab.check(
        matches!(
            &released,
            Err(PlacementPortError::Fence(FenceRefusal::Expired { at })) if *at == expires_at
        ),
        || format!("release of the source at its lease end returned {released:?}"),
    )?;
    lab.standing(&lab.read(&scope).await?, Some(&frozen))
}

/// Once recorded, the image survives the source lease end: record and `freeze` retries at the
/// lease end return the recorded image and leave the standing unchanged.
async fn mig02_retry_after_lapse<Fixture>(lab: &Lab<'_, Fixture>) -> LawResult<Fixture>
where
    Fixture: PlacementFixture,
    Fixture::Authority: MigrationAuthorityPort,
{
    let scenario = &lab.scenario;
    let scope = scenario.scope("mig-02-recorded-lapse");
    let grant = lab.hold(&scope).await?;
    let expires_at = grant.expires_at();
    let source = grant.into_claim();
    let freeze = attempt(1, &source, &scenario.holder_b);
    let recorded = version(5);
    lab.freeze(&freeze).await?;
    let expected = lab.record(&freeze, recorded).await?;
    lab.advance_to(expires_at).await?;
    for offered in [recorded, version(6)] {
        let image = lab.record(&freeze, offered).await?;
        lab.check(image == expected, || {
            format!("record at {offered:?} after the lease end returned {image:?}, expected {expected:?}")
        })?;
    }
    lab.freeze(&freeze).await?;
    let quiesced = MigrationStanding::Quiesced {
        freeze,
        recovery: recorded,
    };
    lab.standing(&lab.read(&scope).await?, Some(&quiesced))
}

async fn mig02_first_record_wins<Fixture>(
    lab: &Lab<'_, Fixture>,
    id: u64,
    recorded: StreamVersion,
) -> LawResult<Fixture>
where
    Fixture: PlacementFixture,
    Fixture::Authority: MigrationAuthorityPort,
{
    let scenario = &lab.scenario;
    let scope = scenario.scope(&format!("mig-02-{id}"));
    let source = lab.hold(&scope).await?.into_claim();
    let freeze = attempt(id, &source, &scenario.holder_b);
    lab.refused(
        "record before the freeze",
        lab.authority.record_quiescence(&freeze, recorded).await,
        MigrationRefusal::WrongAttempt { active: None },
    )?;
    lab.freeze(&freeze).await?;
    lab.refused(
        "record for another attempt",
        lab.authority
            .record_quiescence(&attempt(id, &source, &scenario.holder_c), recorded)
            .await,
        MigrationRefusal::WrongAttempt {
            active: Some(freeze.id()),
        },
    )?;
    let expected = QuiescedImage {
        migration: freeze.id(),
        recovery: recorded,
    };
    let higher = recorded.get().checked_add(1).map(version);
    for offered in [recorded, recorded].into_iter().chain(higher) {
        let image = lab.record(&freeze, offered).await?;
        lab.check(image == expected, || {
            format!("record at {offered:?} returned {image:?}, expected {expected:?}")
        })?;
    }
    let quiesced = MigrationStanding::Quiesced {
        freeze: freeze.clone(),
        recovery: recorded,
    };
    lab.standing(&lab.coherent(&scope).await?, Some(&quiesced))?;
    lab.freeze(&freeze).await?;
    lab.standing(&lab.read(&scope).await?, Some(&quiesced))?;
    if let Some(lower) = recorded.get().checked_sub(1).map(version) {
        lab.refused(
            "record below the recorded version",
            lab.authority.record_quiescence(&freeze, lower).await,
            MigrationRefusal::QuiescenceRegressed {
                recorded,
                offered: lower,
            },
        )?;
    }
    let _reopened = lab.abort(&freeze).await?;
    lab.refused(
        "record after the attempt ended",
        lab.authority.record_quiescence(&freeze, recorded).await,
        MigrationRefusal::WrongAttempt { active: None },
    )
}

/// `MIG-03`: every commit under an active attempt ends it exactly once, `abort` is idempotent,
/// and no `abort` reopens while another attempt is active.
async fn verify_mig03<Fixture>(lab: &Lab<'_, Fixture>) -> LawResult<Fixture>
where
    Fixture: PlacementFixture,
    Fixture::Authority: MigrationAuthorityPort,
{
    lab.admit().await?;
    mig03_abort(lab).await?;
    mig03_release(lab).await?;
    let scenario = &lab.scenario;
    mig03_successor(lab, "target", &scenario.holder_b).await?;
    mig03_successor(lab, "other", &scenario.holder_c).await?;
    mig03_cutover(lab).await?;
    mig03_abort_before_cutover(lab).await
}

/// The target's commit against the live quiesced source cuts over: `abort` and `record_quiescence`
/// retries return the committed handoff, and an attempt matching it by id alone gets none of it.
async fn mig03_cutover<Fixture>(lab: &Lab<'_, Fixture>) -> LawResult<Fixture>
where
    Fixture: PlacementFixture,
    Fixture::Authority: MigrationAuthorityPort,
{
    let scenario = &lab.scenario;
    let scope = scenario.scope("mig-03-cutover");
    let source = lab.hold(&scope).await?.into_claim();
    let freeze = attempt(2, &source, &scenario.holder_b);
    let recorded = version(4);
    lab.freeze(&freeze).await?;
    let image = lab.record(&freeze, recorded).await?;
    let grant = lab.committed(
        "the target's supersede of the quiesced source",
        lab.supersede(&scenario.holder_b, &source).await,
    )?;
    let record = HandoffRecord {
        migration: freeze.id(),
        source: source.clone(),
        claim: grant.into_claim(),
        recovery: recorded,
    };
    let cutover = AttemptEnd::CutOver(Box::new(record.clone()));
    let read = lab.coherent(&scope).await?;
    lab.standing(&read, None)?;
    lab.ended(&read, &cutover)?;
    lab.check(read.handoff.as_ref() == Some(&record), || {
        format!("handoff {:?}, expected {record:?}", read.handoff)
    })?;
    for _retry in 0..2 {
        let outcome = lab.abort(&freeze).await?;
        lab.check(
            outcome == AbortOutcome::CutOver(Box::new(record.clone())),
            || format!("abort after the cutover returned {outcome:?}"),
        )?;
    }
    for offered in [recorded, version(9)] {
        let replayed = lab.record(&freeze, offered).await?;
        lab.check(replayed == image, || {
            format!(
                "record at {offered:?} after the cutover returned {replayed:?}, expected {image:?}"
            )
        })?;
    }
    let other_holder = PlacementClaim {
        holder: scenario.holder_c.clone(),
        ..source.clone()
    };
    let other_epoch = PlacementClaim {
        epoch: OwnershipEpoch::new(
            source
                .epoch
                .get()
                .checked_add(1)
                .expect("epoch below the maximum"),
        ),
        ..source.clone()
    };
    for (label, same_id) in [
        ("target", attempt(2, &source, &scenario.holder_c)),
        (
            "source holder",
            attempt(2, &other_holder, &scenario.holder_b),
        ),
        ("source epoch", attempt(2, &other_epoch, &scenario.holder_b)),
    ] {
        lab.refused(
            &format!("abort of an attempt matching the cutover by id, another {label}"),
            lab.authority.abort(&same_id).await,
            MigrationRefusal::WrongAttempt { active: None },
        )?;
        lab.refused(
            &format!("record of an attempt matching the cutover by id, another {label}"),
            lab.authority.record_quiescence(&same_id, recorded).await,
            MigrationRefusal::WrongAttempt { active: None },
        )?;
    }
    lab.ended(&lab.read(&scope).await?, &cutover)
}

/// A committed `abort` excludes the cutover: the target's later supersede is an ordinary commit
/// that records no handoff, and `abort` never reports a cutover.
async fn mig03_abort_before_cutover<Fixture>(lab: &Lab<'_, Fixture>) -> LawResult<Fixture>
where
    Fixture: PlacementFixture,
    Fixture::Authority: MigrationAuthorityPort,
{
    let scenario = &lab.scenario;
    let scope = scenario.scope("mig-03-abort-first");
    let source = lab.hold(&scope).await?.into_claim();
    let freeze = attempt(1, &source, &scenario.holder_b);
    lab.freeze(&freeze).await?;
    let _image = lab.record(&freeze, version(4)).await?;
    let aborted = lab.abort(&freeze).await?;
    lab.check(aborted == AbortOutcome::Reopened, || {
        format!("abort of the quiesced live source returned {aborted:?}")
    })?;
    let _grant = lab.committed(
        "the target's supersede after the abort",
        lab.supersede(&scenario.holder_b, &source).await,
    )?;
    let read = lab.coherent(&scope).await?;
    lab.ended(&read, &AttemptEnd::Aborted(freeze.clone()))?;
    lab.check(read.handoff.is_none(), || {
        format!(
            "a supersede after the abort recorded a handoff: {:?}",
            read.handoff
        )
    })?;
    let expected = lab.reopening(&source).await?;
    let outcome = lab.abort(&freeze).await?;
    lab.check(
        matches!(expected, AbortOutcome::SourceEnded(_)) && outcome == expected,
        || {
            format!(
                "abort after the post-abort supersede returned {outcome:?}, expected {expected:?}"
            )
        },
    )
}

/// `MIG-04`: while the source lease is live, nobody supersedes a frozen, unquiesced source; the
/// target is admitted once quiescence is recorded, and a lapsed source skips the gate.
async fn verify_mig04<Fixture>(lab: &Lab<'_, Fixture>) -> LawResult<Fixture>
where
    Fixture: PlacementFixture,
    Fixture::Authority: MigrationAuthorityPort,
{
    lab.admit().await?;
    let scenario = &lab.scenario;
    let scope = scenario.scope("mig-04");
    let grant = lab.hold(&scope).await?;
    let expires_at = grant.expires_at();
    let source = grant.into_claim();
    let freeze = attempt(1, &source, &scenario.holder_b);
    lab.freeze(&freeze).await?;
    let frozen = OwnedPlacementRefusal::Frozen(freeze.id());
    let before_end = AuthorityTime(expires_at.0.checked_sub(1).expect("lease ends after start"));
    for at in [None, Some(before_end)] {
        if let Some(at) = at {
            lab.advance_to(at).await?;
        }
        for (label, holder) in [
            ("target", &scenario.holder_b),
            ("other", &scenario.holder_c),
        ] {
            let outcome = lab.supersede(holder, &source).await;
            lab.commit_refused(
                &format!("the {label}'s supersede of the unquiesced source at {at:?}"),
                &outcome,
                &frozen,
            )?;
        }
        lab.standing(
            &lab.coherent(&scope).await?,
            Some(&MigrationStanding::Frozen(freeze.clone())),
        )?;
    }
    mig04_quiesced(lab, &freeze).await?;
    for quiesced in [None, Some(version(2))] {
        mig04_lapse(lab, quiesced).await?;
    }
    Ok(())
}

/// Once quiescence is recorded a non-target is still refused, and the target's supersede one tick
/// before the source lease end cuts over.
async fn mig04_quiesced<Fixture>(
    lab: &Lab<'_, Fixture>,
    freeze: &SourceFreeze,
) -> LawResult<Fixture>
where
    Fixture: PlacementFixture,
    Fixture::Authority: MigrationAuthorityPort,
{
    let scenario = &lab.scenario;
    let source = freeze.source().clone();
    let scope = source.scope.clone();
    let frozen = OwnedPlacementRefusal::Frozen(freeze.id());
    let recovery = version(2);
    let _image = lab.record(freeze, recovery).await?;
    let outcome = lab.supersede(&scenario.holder_c, &source).await;
    lab.commit_refused(
        "a non-target's supersede of the quiesced source",
        &outcome,
        &frozen,
    )?;
    let grant = lab.committed(
        "the target's supersede of the quiesced source one tick before its lease end",
        lab.supersede(&scenario.holder_b, &source).await,
    )?;
    let record = HandoffRecord {
        migration: freeze.id(),
        source,
        claim: grant.into_claim(),
        recovery,
    };
    let read = lab.coherent(&scope).await?;
    lab.ended(&read, &AttemptEnd::CutOver(Box::new(record.clone())))?;
    lab.check(read.handoff.as_ref() == Some(&record), || {
        format!("handoff {:?}, expected {record:?}", read.handoff)
    })?;
    Ok(())
}

/// At the source lease end the gate no longer applies: the target's acquisition commits and ends
/// the attempt as `Overtaken` with no handoff, whether or not quiescence was recorded.
async fn mig04_lapse<Fixture>(
    lab: &Lab<'_, Fixture>,
    quiesced: Option<StreamVersion>,
) -> LawResult<Fixture>
where
    Fixture: PlacementFixture,
    Fixture::Authority: MigrationAuthorityPort,
{
    let scenario = &lab.scenario;
    let scope = scenario.scope(&format!("mig-04-lapse-{}", quiesced.is_some()));
    let grant = lab.hold(&scope).await?;
    let expires_at = grant.expires_at();
    let source = grant.into_claim();
    let freeze = attempt(1, &source, &scenario.holder_b);
    lab.freeze(&freeze).await?;
    if let Some(recovery) = quiesced {
        let _image = lab.record(&freeze, recovery).await?;
    }
    lab.advance_to(expires_at).await?;
    let grant = lab.committed(
        "the target's acquisition at the source lease end",
        lab.acquire(&scenario.holder_b, &scope).await,
    )?;
    let read = lab.coherent(&scope).await?;
    lab.ended(
        &read,
        &AttemptEnd::Overtaken {
            freeze,
            epoch: grant.claim().epoch,
        },
    )?;
    lab.check(read.handoff.is_none(), || {
        format!("a lapse failover recorded a handoff: {:?}", read.handoff)
    })
}

/// `MIG-05`: a committed handoff fences the source exactly while the successor lease is live, a
/// later aborted attempt does not erase it, and a same-node handoff fences only the source session.
async fn verify_mig05<Fixture>(lab: &Lab<'_, Fixture>) -> LawResult<Fixture>
where
    Fixture: PlacementFixture,
    Fixture::Authority: MigrationAuthorityPort,
{
    lab.admit().await?;
    mig05_across_nodes(lab).await?;
    mig05_same_node(lab).await
}

/// The attempt id every `MIG-05` cutover uses.
const HANDOFF: u64 = 1;

/// Cut `scope` over from holder A to `target` and return the successor's grant.
async fn mig05_cut_over<Fixture>(
    lab: &Lab<'_, Fixture>,
    scope: &PlacementScope,
    target: &Holder,
) -> LawResult<Fixture, PlacementGrant>
where
    Fixture: PlacementFixture,
    Fixture::Authority: MigrationAuthorityPort,
{
    let source = lab.hold(scope).await?.into_claim();
    let freeze = attempt(HANDOFF, &source, target);
    lab.freeze(&freeze).await?;
    let _image = lab.record(&freeze, version(1)).await?;
    lab.committed(
        "the target's supersede of the quiesced source",
        lab.supersede(target, &source).await,
    )
}

fn handed_off() -> OwnedPlacementRefusal {
    OwnedPlacementRefusal::HandedOff(MigrationId::new(nz64(HANDOFF)))
}

/// Every holder in `fenced` is refused `HandedOff` superseding `successor` and acquiring its scope.
async fn mig05_fenced<Fixture>(
    lab: &Lab<'_, Fixture>,
    fenced: &[Holder],
    successor: &PlacementClaim,
    label: &str,
) -> LawResult<Fixture>
where
    Fixture: PlacementFixture,
    Fixture::Authority: MigrationAuthorityPort,
{
    for holder in fenced {
        let superseded = lab.supersede(holder, successor).await;
        lab.commit_refused(
            &format!("{label}, supersede: {holder:?}"),
            &superseded,
            &handed_off(),
        )?;
        let acquired = lab.acquire(holder, &successor.scope).await;
        lab.commit_refused(
            &format!("{label}, acquire: {holder:?}"),
            &acquired,
            &handed_off(),
        )?;
    }
    Ok(())
}

/// A cross-node handoff fences every session on the source node, through a later aborted attempt,
/// but not another node, and stops at the successor's lease end.
async fn mig05_across_nodes<Fixture>(lab: &Lab<'_, Fixture>) -> LawResult<Fixture>
where
    Fixture: PlacementFixture,
    Fixture::Authority: MigrationAuthorityPort,
{
    let scenario = &lab.scenario;
    let scope = scenario.scope("mig-05");
    let grant = mig05_cut_over(lab, &scope, &scenario.holder_b).await?;
    let expires_at = grant.expires_at();
    let successor = grant.into_claim();
    let node_a = [scenario.holder_a.clone(), lab.node_a_session("a2").await?];
    mig05_fenced(
        lab,
        &node_a,
        &successor,
        "a source-node session after the cutover",
    )
    .await?;
    let other_node = lab.acquire(&scenario.holder_c, &scope).await;
    lab.check(
        matches!(
            &other_node,
            Err(PlacementPortError::Refused(
                OwnedPlacementRefusal::Held { .. }
            ))
        ),
        || format!("another node's acquisition of the live successor returned {other_node:?}"),
    )?;
    let later = attempt(2, &successor, &scenario.holder_c);
    lab.freeze(&later).await?;
    let _reopened = lab.abort(&later).await?;
    mig05_fenced(
        lab,
        &node_a,
        &successor,
        "a source-node session after a later aborted attempt",
    )
    .await?;
    mig05_target_exempt(lab, &successor, &node_a[1]).await?;
    let before_end = AuthorityTime(expires_at.0.checked_sub(1).expect("lease ends after start"));
    lab.advance_to(before_end).await?;
    mig05_fenced(
        lab,
        &node_a,
        &successor,
        "a source-node session one tick before the successor lease end",
    )
    .await?;
    lab.advance_to(expires_at).await?;
    let reclaim = lab.committed(
        "the source holder's acquisition at the successor lease end",
        lab.acquire(&scenario.holder_a, &scope).await,
    )?;
    let read = lab.coherent(&scope).await?;
    lab.check(
        read.handoff.is_none() && reclaim.claim().epoch > successor.epoch,
        || format!("the reclaim at {reclaim:?} left handoff {:?}", read.handoff),
    )
}

/// The source holder named as an active freeze's target meets that freeze's gate, not the fence;
/// another source-node session is still fenced.
async fn mig05_target_exempt<Fixture>(
    lab: &Lab<'_, Fixture>,
    successor: &PlacementClaim,
    other_session: &Holder,
) -> LawResult<Fixture>
where
    Fixture: PlacementFixture,
    Fixture::Authority: MigrationAuthorityPort,
{
    let scenario = &lab.scenario;
    let returning = attempt(3, successor, &scenario.holder_a);
    lab.freeze(&returning).await?;
    let outcome = lab.supersede(&scenario.holder_a, successor).await;
    lab.commit_refused(
        "the source holder's supersede as the target of an active freeze",
        &outcome,
        &OwnedPlacementRefusal::Frozen(returning.id()),
    )?;
    mig05_fenced(
        lab,
        slice::from_ref(other_session),
        successor,
        "a source-node session that is not the active freeze's target",
    )
    .await?;
    let _reopened = lab.abort(&returning).await?;
    Ok(())
}

/// A same-node handoff fences exactly the source session, not another session on that node, and
/// the successor's release ends the fence.
async fn mig05_same_node<Fixture>(lab: &Lab<'_, Fixture>) -> LawResult<Fixture>
where
    Fixture: PlacementFixture,
    Fixture::Authority: MigrationAuthorityPort,
{
    let scenario = &lab.scenario;
    let scope = scenario.scope("mig-05-same-node");
    let target = lab.node_a_session("same-node-target").await?;
    let successor = mig05_cut_over(lab, &scope, &target).await?.into_claim();
    mig05_fenced(
        lab,
        slice::from_ref(&scenario.holder_a),
        &successor,
        "the source session after a same-node cutover",
    )
    .await?;
    let restarted = lab.node_a_session("same-node-restart").await?;
    let outcome = lab.acquire(&restarted, &scope).await;
    lab.check(
        matches!(
            &outcome,
            Err(PlacementPortError::Refused(
                OwnedPlacementRefusal::Held { .. }
            ))
        ),
        || format!("another session on the shared node was fenced: {outcome:?}"),
    )?;
    let _released = lab
        .authority
        .release(&successor)
        .await
        .map_err(port_failure::<Fixture>)?;
    let _reclaim = lab.committed(
        "the source session's acquisition after the successor released",
        lab.acquire(&scenario.holder_a, &scope).await,
    )?;
    Ok(())
}

/// `renew` keeps the attempt; `abort` is refused for an attempt never frozen, stays permitted
/// while the source holder drains, is idempotent, and is refused under another attempt.
async fn mig03_abort<Fixture>(lab: &Lab<'_, Fixture>) -> LawResult<Fixture>
where
    Fixture: PlacementFixture,
    Fixture::Authority: MigrationAuthorityPort,
{
    let scenario = &lab.scenario;
    let scope = scenario.scope("mig-03-abort");
    let source = lab.hold(&scope).await?.into_claim();
    let first = attempt(1, &source, &scenario.holder_b);
    let second = attempt(2, &source, &scenario.holder_c);
    lab.refused(
        "abort of an attempt never frozen",
        lab.authority.abort(&first).await,
        MigrationRefusal::WrongAttempt { active: None },
    )?;
    lab.freeze(&first).await?;
    let tick = lab
        .clock
        .now()
        .0
        .checked_add(1)
        .expect("clock below the maximum");
    lab.advance_to(AuthorityTime(tick)).await?;
    let renewed = lab
        .authority
        .renew(GrantRenewal {
            claim: source.clone(),
            term: nz64(TERM),
        })
        .await
        .map_err(port_failure::<Fixture>)?;
    let frozen = MigrationStanding::Frozen(first.clone());
    lab.standing(&lab.read(&scope).await?, Some(&frozen))?;
    mig03_rival_refused(lab, &first).await?;
    mig03_abort_draining(lab, &first).await?;
    lab.freeze(&second).await?;
    lab.refused(
        "abort of an ended attempt while another is active",
        lab.authority.abort(&first).await,
        MigrationRefusal::WrongAttempt {
            active: Some(second.id()),
        },
    )?;
    lab.advance_to(renewed.expires_at()).await?;
    let expired = AbortOutcome::SourceEnded(FenceRefusal::Expired {
        at: renewed.expires_at(),
    });
    for _retry in 0..2 {
        let outcome = lab.abort(&second).await?;
        lab.check(outcome == expired, || {
            format!("abort of an expired source returned {outcome:?}")
        })?;
    }
    lab.refused(
        "abort of an attempt that ended before the last one",
        lab.authority.abort(&first).await,
        MigrationRefusal::WrongAttempt { active: None },
    )
}

/// A non-target's supersede of the live frozen source is refused and leaves the attempt.
async fn mig03_rival_refused<Fixture>(
    lab: &Lab<'_, Fixture>,
    freeze: &SourceFreeze,
) -> LawResult<Fixture>
where
    Fixture: PlacementFixture,
    Fixture::Authority: MigrationAuthorityPort,
{
    let scenario = &lab.scenario;
    let source = freeze.source();
    let rival = lab
        .authority
        .acquire(scenario.supersede(
            source.scope.clone(),
            scenario.holder_c.clone(),
            source.clone(),
            TERM,
        ))
        .await;
    lab.check(
        matches!(
            &rival,
            Err(PlacementPortError::Refused(OwnedPlacementRefusal::Frozen(id))) if *id == freeze.id()
        ),
        || format!("a non-target supersede of the live frozen source returned {rival:?}"),
    )?;
    let frozen = MigrationStanding::Frozen(freeze.clone());
    lab.standing(&lab.read(&source.scope).await?, Some(&frozen))
}

/// While the source holder drains, `abort` of the active attempt and its retry both reopen.
async fn mig03_abort_draining<Fixture>(
    lab: &Lab<'_, Fixture>,
    freeze: &SourceFreeze,
) -> LawResult<Fixture>
where
    Fixture: PlacementFixture,
    Fixture::Authority: MigrationAuthorityPort,
{
    let holder = &freeze.source().holder;
    lab.eligibility(
        holder,
        MemberEligibility::Refused(MembershipRefusal::Draining),
    )
    .await?;
    for _retry in 0..2 {
        let outcome = lab.abort(freeze).await?;
        lab.check(outcome == AbortOutcome::Reopened, || {
            format!("abort of a live, draining source returned {outcome:?}")
        })?;
        lab.ended(
            &lab.read(&freeze.source().scope).await?,
            &AttemptEnd::Aborted(freeze.clone()),
        )?;
    }
    lab.eligibility(holder, MemberEligibility::Eligible).await
}

/// The source's own `release` ends the attempt once; later aborts report the ended source.
async fn mig03_release<Fixture>(lab: &Lab<'_, Fixture>) -> LawResult<Fixture>
where
    Fixture: PlacementFixture,
    Fixture::Authority: MigrationAuthorityPort,
{
    let scenario = &lab.scenario;
    let scope = scenario.scope("mig-03-release");
    let source = lab.hold(&scope).await?.into_claim();
    let freeze = attempt(u64::MAX, &source, &scenario.holder_b);
    lab.freeze(&freeze).await?;
    let released = lab
        .authority
        .release(&source)
        .await
        .map_err(port_failure::<Fixture>)?;
    let overtaken = AttemptEnd::Overtaken {
        freeze: freeze.clone(),
        epoch: released,
    };
    let read = lab.coherent(&scope).await?;
    lab.standing(&read, None)?;
    lab.ended(&read, &overtaken)?;
    let ended = AbortOutcome::SourceEnded(FenceRefusal::Vacant {
        last_issued: Some(released),
    });
    for _retry in 0..2 {
        let outcome = lab.abort(&freeze).await?;
        lab.check(outcome == ended, || {
            format!("abort after the source released returned {outcome:?}")
        })?;
        lab.ended(&lab.read(&scope).await?, &overtaken)?;
    }
    Ok(())
}

/// A successor's commit after the source lease ends (the target's own, or another holder's)
/// ends the attempt as `Overtaken` at the committed epoch, and `abort` reports the ended source.
async fn mig03_successor<Fixture>(
    lab: &Lab<'_, Fixture>,
    label: &str,
    successor: &Holder,
) -> LawResult<Fixture>
where
    Fixture: PlacementFixture,
    Fixture::Authority: MigrationAuthorityPort,
{
    let scenario = &lab.scenario;
    let scope = scenario.scope(&format!("mig-03-lapse-{label}"));
    let grant = lab.hold(&scope).await?;
    let expires_at = grant.expires_at();
    let source = grant.into_claim();
    let freeze = attempt(1, &source, &scenario.holder_b);
    lab.freeze(&freeze).await?;
    lab.advance_to(expires_at).await?;
    let grant = lab
        .authority
        .acquire(scenario.acquire(scope.clone(), successor.clone(), TERM))
        .await
        .map_err(port_failure::<Fixture>)?;
    let read = lab.coherent(&scope).await?;
    lab.standing(&read, None)?;
    lab.ended(
        &read,
        &AttemptEnd::Overtaken {
            freeze: freeze.clone(),
            epoch: grant.claim().epoch,
        },
    )?;
    let expected = lab.reopening(&source).await?;
    let outcome = lab.abort(&freeze).await?;
    lab.check(
        matches!(expected, AbortOutcome::SourceEnded(_)) && outcome == expected,
        || format!("abort after the {label} successor's commit returned {outcome:?}, expected {expected:?}"),
    )
}

/// `MIG-06`: `migration` agrees with `observe` at every step, and every commit under an active
/// attempt records an end.
async fn verify_mig06<Fixture>(lab: &Lab<'_, Fixture>) -> LawResult<Fixture>
where
    Fixture: PlacementFixture,
    Fixture::Authority: MigrationAuthorityPort,
{
    lab.admit().await?;
    let scenario = &lab.scenario;
    let scope = scenario.scope("mig-06");
    let empty = lab.coherent(&scope).await?;
    lab.check(empty == MigrationRead::default(), || {
        format!("an untouched scope reports {empty:?}")
    })?;
    let grant = lab.hold(&scope).await?;
    let expires_at = grant.expires_at();
    let source = grant.into_claim();
    let first = attempt(1, &source, &scenario.holder_b);
    lab.freeze(&first).await?;
    lab.coherent(&scope).await?;
    let _image = lab.record(&first, version(7)).await?;
    lab.coherent(&scope).await?;
    let _reopened = lab.abort(&first).await?;
    lab.standing(&lab.coherent(&scope).await?, None)?;

    let second = attempt(2, &source, &scenario.holder_c);
    lab.freeze(&second).await?;
    lab.advance_to(expires_at).await?;
    lab.coherent(&scope).await?;
    let grant = lab
        .authority
        .acquire(scenario.acquire(scope.clone(), scenario.holder_c.clone(), TERM))
        .await
        .map_err(port_failure::<Fixture>)?;
    let read = lab.coherent(&scope).await?;
    lab.standing(&read, None)?;
    lab.ended(
        &read,
        &AttemptEnd::Overtaken {
            freeze: second,
            epoch: grant.claim().epoch,
        },
    )?;
    lab.check(read.handoff.is_none(), || {
        format!("an unplanned commit recorded a handoff: {:?}", read.handoff)
    })
}
