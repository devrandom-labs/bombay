use self::PriorPublication::{NoUnresolvedAttempt, Unresolved};
use self::PublicationConfirmation::{
    ExternalEffectConfirmed, RecipientCommitted, TransportAccepted,
};

use super::dedup::{DeduplicationKey, StreamScope};
use super::epoch::{EpochMismatch, HostingEpoch};

/// One effect in the origin command's committed intent list.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeliveryToken<'scope> {
    origin: DeduplicationKey<'scope>,
    ordinal: u32,
}

impl<'scope> DeliveryToken<'scope> {
    pub const fn new(origin: DeduplicationKey<'scope>, ordinal: u32) -> Self {
        Self { origin, ordinal }
    }
    #[must_use]
    pub const fn origin(&self) -> &DeduplicationKey<'scope> {
        &self.origin
    }
    #[must_use]
    pub const fn ordinal(&self) -> u32 {
        self.ordinal
    }
}

/// The minimum confirmation required by a durable recipient route.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PublicationAck {
    TransportAccepted,
    RecipientCommitted,
}

/// The recovery contract the provider enforces at the effect decision.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExternalEffectContract {
    Idempotent,
    Reconciled,
}

/// A destination and the proof required to advance its checkpoint.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Route<'scope> {
    Durable {
        recipient: StreamScope<'scope>,
        acknowledgement: PublicationAck,
    },
    External {
        destination: &'scope [u8],
        contract: ExternalEffectContract,
    },
}

/// The origin's immutable delivery, borrowing the exact stored bytes.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Intent<'scope> {
    token: DeliveryToken<'scope>,
    route: Route<'scope>,
    payload: &'scope [u8],
}

impl<'scope> Intent<'scope> {
    pub const fn new(
        token: DeliveryToken<'scope>,
        route: Route<'scope>,
        payload: &'scope [u8],
    ) -> Self {
        Self {
            token,
            route,
            payload,
        }
    }
    #[must_use]
    pub const fn token(&self) -> &DeliveryToken<'scope> {
        &self.token
    }
    #[must_use]
    pub const fn route(&self) -> &Route<'scope> {
        &self.route
    }
    #[must_use]
    pub const fn payload(&self) -> &'scope [u8] {
        self.payload
    }
}

/// An absolute relay deadline on the interpreter's Unix time scale.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Time(u64);

impl Time {
    pub const fn from_unix_millis(value: u64) -> Self {
        Self(value)
    }
    #[must_use]
    pub const fn unix_millis(self) -> u64 {
        self.0
    }
}

/// Policy applied to a known refusal.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PoisonDisposition {
    RetryAfter(Time),
    Quarantine,
    DeadLetter,
}

/// The authoritative outcome to retain in the checkpoint.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PublicationConfirmation {
    TransportAccepted,
    RecipientCommitted,
    ExternalEffectConfirmed,
}

/// Whether an earlier attempt could already have applied or could still apply.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PriorPublication {
    NoUnresolvedAttempt,
    Unresolved,
}

/// The durable progress of one immutable intent.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Progress {
    Ready,
    Publishing(PriorPublication),
    RetryAt { due: Time, prior: PriorPublication },
    Reconciling,
    Published(PublicationConfirmation),
    Quarantined(Quarantine),
    DeadLettered,
}

impl Progress {
    /// The uncertainty a final revision must carry if it cannot schedule more work.
    fn unfinished(self) -> Option<PriorPublication> {
        match self {
            Self::Ready => Some(PriorPublication::NoUnresolvedAttempt),
            Self::Publishing(prior) | Self::RetryAt { prior, .. } => Some(prior),
            Self::Reconciling => Some(PriorPublication::Unresolved),
            Self::Published(_) | Self::Quarantined(_) | Self::DeadLettered => None,
        }
    }
}

#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Quarantine {
    Poison(PriorPublication),
    Unresolved,
    RevisionExhausted(PriorPublication),
}

/// Exact correlation for a durable row, a publication attempt or a status query.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stamp<'scope> {
    token: DeliveryToken<'scope>,
    epoch: HostingEpoch,
    revision: u64,
}

impl<'scope> Stamp<'scope> {
    pub const fn new(token: DeliveryToken<'scope>, epoch: HostingEpoch, revision: u64) -> Self {
        Self {
            token,
            epoch,
            revision,
        }
    }
    #[must_use]
    pub const fn token(&self) -> &DeliveryToken<'scope> {
        &self.token
    }
    pub const fn epoch(&self) -> HostingEpoch {
        self.epoch
    }
    #[must_use]
    pub const fn revision(&self) -> u64 {
        self.revision
    }
}

/// A row read from storage. The relay validates its shape against the intent.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Head<'scope> {
    stamp: Stamp<'scope>,
    progress: Progress,
}

/// Authoritative epoch read for the exact origin stream.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Authority<'scope> {
    origin: StreamScope<'scope>,
    epoch: Option<HostingEpoch>,
}

impl<'scope> Authority<'scope> {
    pub const fn new(origin: StreamScope<'scope>, epoch: Option<HostingEpoch>) -> Self {
        Self { origin, epoch }
    }

    fn check(self, token: &DeliveryToken<'_>, epoch: HostingEpoch) -> Result<(), Refusal> {
        if self.origin != *token.origin.scope() {
            return Err(Refusal::WrongAuthorityScope);
        }
        epoch.check(self.epoch).map_err(Refusal::EpochFenced)
    }
}

impl<'scope> Head<'scope> {
    pub const fn ready(token: DeliveryToken<'scope>, epoch: HostingEpoch) -> Self {
        Self::new(Stamp::new(token, epoch, 0), Progress::Ready)
    }
    pub const fn new(stamp: Stamp<'scope>, progress: Progress) -> Self {
        Self { stamp, progress }
    }
    #[must_use]
    pub const fn stamp(&self) -> &Stamp<'scope> {
        &self.stamp
    }
    pub const fn progress(&self) -> Progress {
        self.progress
    }
}

/// Recovery elected by the interpreter after a publication of unknown outcome.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UncertainPublication {
    RetryAt(Time),
    Reconcile,
    Quarantine,
}

/// How broadly a known refusal rules out application.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PublicationRefusal {
    Attempt,
    Token,
    RecordedRejection,
}

#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PublicationObservation {
    Confirmed(PublicationConfirmation),
    Refused {
        evidence: PublicationRefusal,
        disposition: PoisonDisposition,
    },
    Unknown(UncertainPublication),
}

#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReconciliationObservation {
    ConfirmedApplied,
    /// Prior admitted attempts are also incapable of applying later.
    ProvenNeverApplied {
        retry_at: Time,
    },
    Unknown,
    Quarantine,
}

#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event<'scope> {
    Claim {
        now: Time,
    },
    QuarantineRetry,
    Publication {
        attempt: Stamp<'scope>,
        observation: PublicationObservation,
    },
    Recover {
        attempt: Stamp<'scope>,
        disposition: UncertainPublication,
    },
    TakeReconciliation,
    Reconciliation {
        attempt: Stamp<'scope>,
        observation: ReconciliationObservation,
    },
}

/// Pure per-intent decisions under one hosting epoch.
#[must_use]
pub struct Relay<'intent, 'scope> {
    intent: &'intent Intent<'scope>,
    epoch: HostingEpoch,
}

#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum Decision<'scope> {
    Claim(Claim<'scope>),
    Write(OutboxUpdate<'scope>),
    AwaitAcknowledgement,
    RetryAt(Time),
    QueryReconciliation,
    AwaitReconciliation,
}

/// The compare-and-write that must win before the adapter can admit a send.
///
/// ```compile_fail,E0451
/// fn pass_progress_write_as_claim(update: bombay_domain_durable::OutboxUpdate<'_>) {
///     let _forged = bombay_domain_durable::OutboxClaim { update };
/// }
/// ```
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub struct Claim<'scope> {
    update: OutboxUpdate<'scope>,
}

impl<'scope> Claim<'scope> {
    #[must_use]
    pub const fn update(&self) -> &OutboxUpdate<'scope> {
        &self.update
    }
}

/// A proposed atomic write of the successor under the same scope's authority.
///
/// ```compile_fail,E0451
/// fn forge<'scope>(
///     expected: bombay_domain_durable::OutboxStamp<'scope>,
///     next: bombay_domain_durable::OutboxHead<'scope>,
/// ) {
///     let _forged = bombay_domain_durable::OutboxUpdate { expected, next };
/// }
/// ```
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub struct OutboxUpdate<'scope> {
    expected: Stamp<'scope>,
    next: Head<'scope>,
}

impl<'scope> OutboxUpdate<'scope> {
    #[must_use]
    pub const fn expected(&self) -> &Stamp<'scope> {
        &self.expected
    }
    #[must_use]
    pub const fn next(&self) -> &Head<'scope> {
        &self.next
    }

    /// # Errors
    ///
    /// Refuses a different scope, epoch, token or superseded stamp.
    pub fn check(&self, authority: Authority<'_>, head: &Head<'_>) -> Result<(), Refusal> {
        authority.check(&self.expected.token, self.next.stamp.epoch)?;
        if head.stamp.token != self.expected.token {
            return Err(Refusal::WrongIntent);
        }
        if head.stamp != self.expected {
            return Err(Refusal::SupersededWrite);
        }
        Ok(())
    }
}

#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum Refusal {
    WrongAuthorityScope,
    EpochFenced(EpochMismatch),
    WrongIntent,
    HeadFromFutureOwner { head_epoch: HostingEpoch },
    InvalidProgress { progress: Progress },
    StaleAttempt,
    SupersededWrite,
    WrongPhase { progress: Progress },
    UnexpectedConfirmation(PublicationConfirmation),
    UnavailableRecovery(UncertainPublication),
    UnresolvedPriorPublication,
    RecordedRejectionCannotRetry,
    RevisionExhausted,
}

impl<'intent, 'scope> Relay<'intent, 'scope> {
    pub const fn new(intent: &'intent Intent<'scope>, epoch: HostingEpoch) -> Self {
        Self { intent, epoch }
    }

    /// Evaluate an event against one consistent read.
    ///
    /// # Errors
    /// Refuses invalid authority, stored progress, correlation or observations.
    pub fn decide(
        &self,
        authority: Authority<'_>,
        head: &Head<'_>,
        event: Event<'_>,
    ) -> Result<Decision<'scope>, Refusal> {
        authority.check(&self.intent.token, self.epoch)?;
        let revision = self.check_head(head)?;
        let Head { stamp, progress } = *head;
        let route = &self.intent.route;
        let next = match (event, progress) {
            (Event::Claim { .. }, Progress::Ready) => Progress::Publishing(NoUnresolvedAttempt),
            (Event::Claim { now }, Progress::RetryAt { due, prior }) => {
                if now < due {
                    return Ok(Decision::RetryAt(due));
                }
                Progress::Publishing(prior)
            }
            (
                Event::QuarantineRetry,
                Progress::RetryAt {
                    prior: Unresolved, ..
                },
            ) => Progress::Quarantined(Quarantine::Unresolved),
            (
                Event::Publication {
                    attempt,
                    observation,
                },
                Progress::Publishing(prior),
            ) => {
                self.check_report(stamp, attempt)?;
                match observation {
                    PublicationObservation::Confirmed(confirmation) => {
                        if !route.accepts(confirmation) {
                            return if matches!(
                                (route, confirmation),
                                (Route::Durable { .. }, TransportAccepted)
                            ) {
                                Ok(Decision::AwaitAcknowledgement)
                            } else {
                                Err(Refusal::UnexpectedConfirmation(confirmation))
                            };
                        }
                        Progress::Published(confirmation)
                    }
                    PublicationObservation::Refused {
                        evidence,
                        disposition,
                    } => poison(prior, evidence, disposition)?,
                    PublicationObservation::Unknown(disposition) => route.recover(disposition)?,
                }
            }
            (
                Event::Recover {
                    attempt,
                    disposition,
                },
                Progress::Publishing(_),
            ) => {
                if attempt != stamp {
                    return Err(Refusal::StaleAttempt);
                }
                route.recover(disposition)?
            }
            (Event::TakeReconciliation, Progress::Reconciling) => {
                if stamp.epoch == self.epoch {
                    return Ok(Decision::QueryReconciliation);
                }
                Progress::Reconciling
            }
            (
                Event::Reconciliation {
                    attempt,
                    observation,
                },
                Progress::Reconciling,
            ) => {
                self.check_report(stamp, attempt)?;
                match observation {
                    ReconciliationObservation::ConfirmedApplied => {
                        Progress::Published(ExternalEffectConfirmed)
                    }
                    ReconciliationObservation::ProvenNeverApplied { retry_at } => {
                        Progress::RetryAt {
                            due: retry_at,
                            prior: NoUnresolvedAttempt,
                        }
                    }
                    ReconciliationObservation::Unknown => return Ok(Decision::AwaitReconciliation),
                    ReconciliationObservation::Quarantine => {
                        Progress::Quarantined(Quarantine::Unresolved)
                    }
                }
            }
            _ => return Err(Refusal::WrongPhase { progress }),
        };
        Ok(self.propose(stamp, revision, next))
    }

    fn check_head(&self, head: &Head<'_>) -> Result<u64, Refusal> {
        let Head { stamp, progress } = *head;
        if stamp.token != self.intent.token {
            return Err(Refusal::WrongIntent);
        }
        if stamp.epoch > self.epoch {
            return Err(Refusal::HeadFromFutureOwner {
                head_epoch: stamp.epoch,
            });
        }
        if (stamp.revision == 0) != matches!(progress, Progress::Ready)
            || !self.intent.route.supports(progress)
        {
            return Err(Refusal::InvalidProgress { progress });
        }
        stamp
            .revision
            .checked_add(1)
            .ok_or_else(|| match progress.unfinished() {
                Some(_) => Refusal::RevisionExhausted,
                None => Refusal::WrongPhase { progress },
            })
    }

    fn check_report(&self, stamp: Stamp<'_>, attempt: Stamp<'_>) -> Result<(), Refusal> {
        if attempt != stamp || stamp.epoch != self.epoch {
            return Err(Refusal::StaleAttempt);
        }
        Ok(())
    }

    fn propose(&self, stamp: Stamp<'_>, revision: u64, next: Progress) -> Decision<'scope> {
        let next = if revision == u64::MAX
            && let Some(prior) = next.unfinished()
        {
            Progress::Quarantined(Quarantine::RevisionExhausted(prior))
        } else {
            next
        };
        // Borrow the intent's token so the proposal outlives the report and row views.
        let token = self.intent.token;
        let update = OutboxUpdate {
            expected: Stamp::new(token, stamp.epoch, stamp.revision),
            next: Head::new(Stamp::new(token, self.epoch, revision), next),
        };
        if matches!(next, Progress::Publishing(_)) {
            Decision::Claim(Claim { update })
        } else {
            Decision::Write(update)
        }
    }
}

fn poison(
    prior: PriorPublication,
    evidence: PublicationRefusal,
    disposition: PoisonDisposition,
) -> Result<Progress, Refusal> {
    let prior = match evidence {
        PublicationRefusal::Attempt => prior,
        PublicationRefusal::Token | PublicationRefusal::RecordedRejection => NoUnresolvedAttempt,
    };
    match disposition {
        PoisonDisposition::RetryAfter(_) if evidence == PublicationRefusal::RecordedRejection => {
            Err(Refusal::RecordedRejectionCannotRetry)
        }
        PoisonDisposition::RetryAfter(due) => Ok(Progress::RetryAt { due, prior }),
        PoisonDisposition::Quarantine => Ok(Progress::Quarantined(Quarantine::Poison(prior))),
        PoisonDisposition::DeadLetter if prior == Unresolved => {
            Err(Refusal::UnresolvedPriorPublication)
        }
        PoisonDisposition::DeadLetter => Ok(Progress::DeadLettered),
    }
}

impl Route<'_> {
    fn accepts(&self, confirmation: PublicationConfirmation) -> bool {
        matches!(
            (self, confirmation),
            (Self::Durable { .. }, RecipientCommitted)
                | (Self::External { .. }, ExternalEffectConfirmed)
                | (
                    Self::Durable {
                        acknowledgement: PublicationAck::TransportAccepted,
                        ..
                    },
                    TransportAccepted
                )
        )
    }

    fn reconciles(&self) -> bool {
        matches!(
            self,
            Self::External {
                contract: ExternalEffectContract::Reconciled,
                ..
            }
        )
    }

    fn supports(&self, progress: Progress) -> bool {
        match progress {
            Progress::Published(confirmation) => self.accepts(confirmation),
            Progress::Reconciling => self.reconciles(),
            Progress::Publishing(Unresolved)
            | Progress::RetryAt {
                prior: Unresolved, ..
            } => !self.reconciles(),
            _ => true,
        }
    }

    fn recover(&self, disposition: UncertainPublication) -> Result<Progress, Refusal> {
        match disposition {
            UncertainPublication::RetryAt(due) if !self.reconciles() => Ok(Progress::RetryAt {
                due,
                prior: Unresolved,
            }),
            UncertainPublication::Reconcile if self.reconciles() => Ok(Progress::Reconciling),
            UncertainPublication::Quarantine => Ok(Progress::Quarantined(Quarantine::Unresolved)),
            _ => Err(Refusal::UnavailableRecovery(disposition)),
        }
    }
}
