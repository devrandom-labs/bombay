use self::PriorPublication::{NoUnresolvedAttempt, Unresolved};
use self::PublicationConfirmation::{
    ExternalEffectConfirmed, RecipientCommitted, TransportAccepted,
};

use super::dedup::{DeduplicationKey, StreamScope};
use super::epoch::{EpochMismatch, HostingEpoch};

/// One effect in the origin command's committed intent list.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OutboxDeliveryToken<'scope> {
    origin: DeduplicationKey<'scope>,
    ordinal: u32,
}

impl<'scope> OutboxDeliveryToken<'scope> {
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
pub enum OutboxRoute<'scope> {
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
pub struct OutboxIntent<'scope> {
    token: OutboxDeliveryToken<'scope>,
    route: OutboxRoute<'scope>,
    payload: &'scope [u8],
}

impl<'scope> OutboxIntent<'scope> {
    pub const fn new(
        token: OutboxDeliveryToken<'scope>,
        route: OutboxRoute<'scope>,
        payload: &'scope [u8],
    ) -> Self {
        Self {
            token,
            route,
            payload,
        }
    }
    #[must_use]
    pub const fn token(&self) -> &OutboxDeliveryToken<'scope> {
        &self.token
    }
    #[must_use]
    pub const fn route(&self) -> &OutboxRoute<'scope> {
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
pub struct OutboxTime(u64);

impl OutboxTime {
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
    RetryAfter(OutboxTime),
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
pub enum OutboxProgress {
    Ready,
    Publishing(PriorPublication),
    RetryAt {
        due: OutboxTime,
        prior: PriorPublication,
    },
    Reconciling,
    Published(PublicationConfirmation),
    Quarantined(OutboxQuarantine),
    DeadLettered,
}

impl OutboxProgress {
    fn permits_revision(self, revision: u64) -> bool {
        match self {
            Self::Ready => revision == 0,
            Self::Quarantined(OutboxQuarantine::RevisionExhausted(_)) => revision == u64::MAX,
            _ => revision != 0,
        }
    }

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
pub enum OutboxQuarantine {
    Poison(PriorPublication),
    Unresolved,
    RevisionExhausted(PriorPublication),
}

/// Exact correlation for a durable row, a publication attempt or a status query.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OutboxStamp<'scope> {
    token: OutboxDeliveryToken<'scope>,
    epoch: HostingEpoch,
    revision: u64,
}

impl<'scope> OutboxStamp<'scope> {
    pub const fn new(
        token: OutboxDeliveryToken<'scope>,
        epoch: HostingEpoch,
        revision: u64,
    ) -> Self {
        Self {
            token,
            epoch,
            revision,
        }
    }
    #[must_use]
    pub const fn token(&self) -> &OutboxDeliveryToken<'scope> {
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
pub struct OutboxHead<'scope> {
    stamp: OutboxStamp<'scope>,
    progress: OutboxProgress,
}

/// Authoritative epoch read for the exact origin stream.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OutboxAuthority<'scope> {
    origin: StreamScope<'scope>,
    epoch: Option<HostingEpoch>,
}

impl<'scope> OutboxAuthority<'scope> {
    pub const fn new(origin: StreamScope<'scope>, epoch: Option<HostingEpoch>) -> Self {
        Self { origin, epoch }
    }

    fn check(
        self,
        token: &OutboxDeliveryToken<'_>,
        epoch: HostingEpoch,
    ) -> Result<(), OutboxRefusal> {
        if self.origin != *token.origin.scope() {
            return Err(OutboxRefusal::WrongAuthorityScope);
        }
        epoch.check(self.epoch).map_err(OutboxRefusal::EpochFenced)
    }
}

impl<'scope> OutboxHead<'scope> {
    pub const fn ready(token: OutboxDeliveryToken<'scope>, epoch: HostingEpoch) -> Self {
        Self::new(OutboxStamp::new(token, epoch, 0), OutboxProgress::Ready)
    }
    pub const fn new(stamp: OutboxStamp<'scope>, progress: OutboxProgress) -> Self {
        Self { stamp, progress }
    }
    #[must_use]
    pub const fn stamp(&self) -> &OutboxStamp<'scope> {
        &self.stamp
    }
    pub const fn progress(&self) -> OutboxProgress {
        self.progress
    }
}

/// Recovery elected by the interpreter after a publication of unknown outcome.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UncertainPublication {
    RetryAt(OutboxTime),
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
        retry_at: OutboxTime,
    },
    Unknown,
    Quarantine,
}

#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OutboxEvent<'scope> {
    Claim {
        now: OutboxTime,
    },
    QuarantineRetry,
    Publication {
        attempt: OutboxStamp<'scope>,
        observation: PublicationObservation,
    },
    Recover {
        attempt: OutboxStamp<'scope>,
        disposition: UncertainPublication,
    },
    TakeReconciliation,
    Reconciliation {
        attempt: OutboxStamp<'scope>,
        observation: ReconciliationObservation,
    },
}

/// Pure per-intent decisions under one hosting epoch.
#[must_use]
pub struct OutboxRelayMachine<'intent, 'scope> {
    intent: &'intent OutboxIntent<'scope>,
    epoch: HostingEpoch,
}

#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum OutboxDecision<'scope> {
    Claim(OutboxClaim<'scope>),
    Write(OutboxUpdate<'scope>),
    AwaitAcknowledgement,
    RetryAt(OutboxTime),
    QueryReconciliation,
    AwaitReconciliation,
}

/// The compare-and-write that must win before the adapter can admit a send.
///
/// A confirmed win gives the adapter permission to admit the send. If the
/// write reply is lost, a matching reread only establishes the stored progress.
///
/// ```compile_fail,E0451
/// fn pass_progress_write_as_claim(update: bombay_domain_durable::OutboxUpdate<'_>) {
///     let _forged = bombay_domain_durable::OutboxClaim { update };
/// }
/// ```
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub struct OutboxClaim<'scope> {
    update: OutboxUpdate<'scope>,
}

impl<'scope> OutboxClaim<'scope> {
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
    expected: OutboxStamp<'scope>,
    next: OutboxHead<'scope>,
}

impl<'scope> OutboxUpdate<'scope> {
    #[must_use]
    pub const fn expected(&self) -> &OutboxStamp<'scope> {
        &self.expected
    }
    #[must_use]
    pub const fn next(&self) -> &OutboxHead<'scope> {
        &self.next
    }

    /// # Errors
    ///
    /// Refuses a different scope, epoch, token or superseded stamp.
    pub fn check(
        &self,
        authority: OutboxAuthority<'_>,
        head: &OutboxHead<'_>,
    ) -> Result<(), OutboxRefusal> {
        authority.check(&self.expected.token, self.next.stamp.epoch)?;
        if head.stamp.token != self.expected.token {
            return Err(OutboxRefusal::WrongIntent);
        }
        if head.stamp != self.expected {
            return Err(OutboxRefusal::SupersededWrite);
        }
        Ok(())
    }
}

#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum OutboxRefusal {
    WrongAuthorityScope,
    EpochFenced(EpochMismatch),
    WrongIntent,
    HeadFromFutureOwner { head_epoch: HostingEpoch },
    InvalidProgress { progress: OutboxProgress },
    StaleAttempt,
    SupersededWrite,
    WrongPhase { progress: OutboxProgress },
    UnexpectedConfirmation(PublicationConfirmation),
    UnavailableRecovery(UncertainPublication),
    UnresolvedPriorPublication,
    RecordedRejectionCannotRetry,
    RevisionExhausted,
}

impl<'intent, 'scope> OutboxRelayMachine<'intent, 'scope> {
    pub const fn new(intent: &'intent OutboxIntent<'scope>, epoch: HostingEpoch) -> Self {
        Self { intent, epoch }
    }

    /// Evaluate an event against one consistent read.
    ///
    /// # Errors
    /// Refuses invalid authority, stored progress, correlation or observations.
    pub fn decide(
        &self,
        authority: OutboxAuthority<'_>,
        head: &OutboxHead<'_>,
        event: OutboxEvent<'_>,
    ) -> Result<OutboxDecision<'scope>, OutboxRefusal> {
        authority.check(&self.intent.token, self.epoch)?;
        let revision = self.check_head(head)?;
        let OutboxHead { stamp, progress } = *head;
        let route = &self.intent.route;
        let next = match (event, progress) {
            (OutboxEvent::Claim { .. }, OutboxProgress::Ready) => {
                OutboxProgress::Publishing(NoUnresolvedAttempt)
            }
            (OutboxEvent::Claim { now }, OutboxProgress::RetryAt { due, prior }) => {
                if now < due {
                    return Ok(OutboxDecision::RetryAt(due));
                }
                OutboxProgress::Publishing(prior)
            }
            (
                OutboxEvent::QuarantineRetry,
                OutboxProgress::RetryAt {
                    prior: Unresolved, ..
                },
            ) => OutboxProgress::Quarantined(OutboxQuarantine::Unresolved),
            (
                OutboxEvent::Publication {
                    attempt,
                    observation,
                },
                OutboxProgress::Publishing(prior),
            ) => {
                self.check_report(stamp, attempt)?;
                match observation {
                    PublicationObservation::Confirmed(confirmation)
                        if route.accepts(confirmation) =>
                    {
                        OutboxProgress::Published(confirmation)
                    }
                    PublicationObservation::Confirmed(TransportAccepted)
                        if matches!(route, OutboxRoute::Durable { .. }) =>
                    {
                        return Ok(OutboxDecision::AwaitAcknowledgement);
                    }
                    PublicationObservation::Confirmed(confirmation) => {
                        return Err(OutboxRefusal::UnexpectedConfirmation(confirmation));
                    }
                    PublicationObservation::Refused {
                        evidence,
                        disposition,
                    } => poison(prior, evidence, disposition)?,
                    PublicationObservation::Unknown(disposition) => route.recover(disposition)?,
                }
            }
            (
                OutboxEvent::Recover {
                    attempt,
                    disposition,
                },
                OutboxProgress::Publishing(_),
            ) => {
                if attempt != stamp {
                    return Err(OutboxRefusal::StaleAttempt);
                }
                route.recover(disposition)?
            }
            (OutboxEvent::TakeReconciliation, OutboxProgress::Reconciling) => {
                if stamp.epoch == self.epoch {
                    return Ok(OutboxDecision::QueryReconciliation);
                }
                OutboxProgress::Reconciling
            }
            (
                OutboxEvent::Reconciliation {
                    attempt,
                    observation,
                },
                OutboxProgress::Reconciling,
            ) => {
                self.check_report(stamp, attempt)?;
                match observation {
                    ReconciliationObservation::ConfirmedApplied => {
                        OutboxProgress::Published(ExternalEffectConfirmed)
                    }
                    ReconciliationObservation::ProvenNeverApplied { retry_at } => {
                        OutboxProgress::RetryAt {
                            due: retry_at,
                            prior: NoUnresolvedAttempt,
                        }
                    }
                    ReconciliationObservation::Unknown => {
                        return Ok(OutboxDecision::AwaitReconciliation);
                    }
                    ReconciliationObservation::Quarantine => {
                        OutboxProgress::Quarantined(OutboxQuarantine::Unresolved)
                    }
                }
            }
            _ => return Err(OutboxRefusal::WrongPhase { progress }),
        };
        Ok(self.propose(stamp, revision, next))
    }

    fn check_head(&self, head: &OutboxHead<'_>) -> Result<u64, OutboxRefusal> {
        let OutboxHead { stamp, progress } = *head;
        if stamp.token != self.intent.token {
            return Err(OutboxRefusal::WrongIntent);
        }
        if stamp.epoch > self.epoch {
            return Err(OutboxRefusal::HeadFromFutureOwner {
                head_epoch: stamp.epoch,
            });
        }
        if !progress.permits_revision(stamp.revision) || !self.intent.route.supports(progress) {
            return Err(OutboxRefusal::InvalidProgress { progress });
        }
        stamp
            .revision
            .checked_add(1)
            .ok_or_else(|| match progress.unfinished() {
                Some(_) => OutboxRefusal::RevisionExhausted,
                None => OutboxRefusal::WrongPhase { progress },
            })
    }

    fn check_report(
        &self,
        stamp: OutboxStamp<'_>,
        attempt: OutboxStamp<'_>,
    ) -> Result<(), OutboxRefusal> {
        if attempt != stamp || stamp.epoch != self.epoch {
            return Err(OutboxRefusal::StaleAttempt);
        }
        Ok(())
    }

    fn propose(
        &self,
        stamp: OutboxStamp<'_>,
        revision: u64,
        next: OutboxProgress,
    ) -> OutboxDecision<'scope> {
        let next = if revision == u64::MAX
            && let Some(prior) = next.unfinished()
        {
            OutboxProgress::Quarantined(OutboxQuarantine::RevisionExhausted(prior))
        } else {
            next
        };
        // Borrow the intent's token so the proposal outlives the report and row views.
        let token = self.intent.token;
        let update = OutboxUpdate {
            expected: OutboxStamp::new(token, stamp.epoch, stamp.revision),
            next: OutboxHead::new(OutboxStamp::new(token, self.epoch, revision), next),
        };
        if matches!(next, OutboxProgress::Publishing(_)) {
            OutboxDecision::Claim(OutboxClaim { update })
        } else {
            OutboxDecision::Write(update)
        }
    }
}

fn poison(
    prior: PriorPublication,
    evidence: PublicationRefusal,
    disposition: PoisonDisposition,
) -> Result<OutboxProgress, OutboxRefusal> {
    let prior = match evidence {
        PublicationRefusal::Attempt => prior,
        PublicationRefusal::Token | PublicationRefusal::RecordedRejection => NoUnresolvedAttempt,
    };
    match disposition {
        PoisonDisposition::RetryAfter(_) if evidence == PublicationRefusal::RecordedRejection => {
            Err(OutboxRefusal::RecordedRejectionCannotRetry)
        }
        PoisonDisposition::RetryAfter(due) => Ok(OutboxProgress::RetryAt { due, prior }),
        PoisonDisposition::Quarantine => {
            Ok(OutboxProgress::Quarantined(OutboxQuarantine::Poison(prior)))
        }
        PoisonDisposition::DeadLetter if prior == Unresolved => {
            Err(OutboxRefusal::UnresolvedPriorPublication)
        }
        PoisonDisposition::DeadLetter => Ok(OutboxProgress::DeadLettered),
    }
}

impl OutboxRoute<'_> {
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

    fn supports(&self, progress: OutboxProgress) -> bool {
        match progress {
            OutboxProgress::Published(confirmation) => self.accepts(confirmation),
            OutboxProgress::Reconciling => self.reconciles(),
            OutboxProgress::Publishing(Unresolved)
            | OutboxProgress::RetryAt {
                prior: Unresolved, ..
            } => !self.reconciles(),
            _ => true,
        }
    }

    fn recover(&self, disposition: UncertainPublication) -> Result<OutboxProgress, OutboxRefusal> {
        match disposition {
            UncertainPublication::RetryAt(due) if !self.reconciles() => {
                Ok(OutboxProgress::RetryAt {
                    due,
                    prior: Unresolved,
                })
            }
            UncertainPublication::Reconcile if self.reconciles() => Ok(OutboxProgress::Reconciling),
            UncertainPublication::Quarantine => {
                Ok(OutboxProgress::Quarantined(OutboxQuarantine::Unresolved))
            }
            _ => Err(OutboxRefusal::UnavailableRecovery(disposition)),
        }
    }
}
