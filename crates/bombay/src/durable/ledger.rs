//! Translation between the native inbox transaction and Bombay's command policy.

use core::num::{NonZeroU64, NonZeroU128};

use mnesis::{ErrorId, Version};
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandKey, CommandLookup, CommandReceipt, GuardedCommit,
    GuardedWrite, Policy, PolicyChange, PolicyInbox, PolicyRead, PolicyRevision, PolicyValue,
    RecordedCommand,
};
use mnesis_store::{AppendError, StreamKey};
use sha2::{Digest, Sha256};

use crate::domain::durable::{Horizon, HorizonError};

use super::command::PreparedWrite;
use super::{CommandGeneration, CommandId, CommandOffer, HostingEpoch, OrdinaryCommandId};

const POLICY_FORMAT: u8 = 1;
const POLICY_SIZE: usize = 17;

pub(crate) fn key(stream: &StreamKey, offer: &CommandOffer) -> CommandKey {
    let id = command_id(offer.id());
    let bytes = stream.as_bytes();
    let mut digest = Sha256::new();
    digest.update(b"bombay/durable/command/v1\0");
    digest.update((bytes.len() as u64).to_be_bytes());
    digest.update(bytes);
    digest.update(id);
    digest.update(offer.original());
    CommandKey {
        id,
        fingerprint: digest.finalize().into(),
    }
}

fn command_id(command: OrdinaryCommandId) -> [u8; 32] {
    let command = command.get();
    let mut id = [0; 32];
    id[8..16].copy_from_slice(&command.generation().get().get().to_be_bytes());
    id[16..].copy_from_slice(&command.discriminator().get().to_be_bytes());
    id
}

pub(super) fn issue<StoreError>(
    generation: CommandGeneration,
) -> Result<OrdinaryCommandId, IssueError<StoreError>> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).map_err(IssueError::Random)?;
    let discriminator = NonZeroU128::new(OrdinaryCommandId::clear_reserved_bit(
        u128::from_be_bytes(bytes),
    ))
    .ok_or(IssueError::ZeroDiscriminator)?;
    OrdinaryCommandId::try_from(CommandId::new(generation, discriminator))
        .map_err(IssueError::Reserved)
}

/// An unreadable or absent persisted command policy.
#[derive(Debug)]
pub enum PolicyError {
    Missing,
    Malformed(PolicyValueEvidence),
    Invalid(HorizonError),
}

/// The original opaque bytes of a malformed policy.
pub struct PolicyValueEvidence(pub PolicyValue);

impl core::fmt::Debug for PolicyValueEvidence {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter
            .debug_tuple("PolicyValueEvidence")
            .field(&self.0.as_slice())
            .finish()
    }
}

/// A command ID could not be issued from the persisted window.
#[derive(Debug)]
pub enum IssueError<StoreError> {
    Read(StoreError),
    Policy(PolicyError),
    UnexpectedLookup,
    Closed { through: CommandGeneration },
    Random(getrandom::Error),
    ZeroDiscriminator,
    Reserved(super::ReservedReminderCommand),
}

pub(super) struct Window<'scope> {
    pub(super) current: Horizon<&'scope [u8]>,
    pub(super) revision: PolicyRevision,
}

impl<'scope> Window<'scope> {
    pub(super) fn read(scope: &'scope [u8], policy: Option<Policy>) -> Result<Self, PolicyError> {
        let Policy { revision, value } = policy.ok_or(PolicyError::Missing)?;
        let Some((&POLICY_FORMAT, encoded)) = value.as_slice().split_first() else {
            return Err(PolicyError::Malformed(PolicyValueEvidence(value)));
        };
        let ([issued, expired], []) = encoded.as_chunks::<8>() else {
            return Err(PolicyError::Malformed(PolicyValueEvidence(value)));
        };
        let Some(issued) = NonZeroU64::new(u64::from_be_bytes(*issued)) else {
            return Err(PolicyError::Malformed(PolicyValueEvidence(value)));
        };
        let expired = NonZeroU64::new(u64::from_be_bytes(*expired));
        let current = Horizon::new(
            scope,
            CommandGeneration::new(issued),
            expired.map(CommandGeneration::new),
        )
        .map_err(PolicyError::Invalid)?;
        Ok(Self { current, revision })
    }
}

pub(super) fn encode(window: &Horizon<&[u8]>) -> PolicyValue {
    let mut bytes = [0; POLICY_SIZE];
    bytes[0] = POLICY_FORMAT;
    bytes[1..9].copy_from_slice(&window.issued_through().get().get().to_be_bytes());
    let expired = window
        .expired_through()
        .map_or(0, |generation| generation.get().get());
    bytes[9..].copy_from_slice(&expired.to_be_bytes());
    PolicyValue::from_slice(&bytes).expect("fixed policy fits the native inbox limit")
}

/// Result of a policy compare-and-set. Reread before using an uncertain advancement.
#[derive(Debug)]
pub enum AdvanceError<StoreError> {
    Read(StoreError),
    Policy(PolicyError),
    UnexpectedLookup,
    MissingOnExistingStream {
        epoch: Option<HostingEpoch>,
        head: Option<Version>,
    },
    Invalid(HorizonError),
    Mismatch {
        expected: Option<PolicyRevision>,
        current: Option<PolicyRevision>,
    },
    Exhausted,
    Uncertain(StoreError),
    InvalidRevision {
        expected: Option<PolicyRevision>,
        returned: PolicyChange,
    },
}

pub(super) async fn advance<Backend: PolicyInbox>(
    store: &Backend,
    stream: &StreamKey,
    proposed: &Horizon<&[u8]>,
) -> Result<PolicyRevision, AdvanceError<Backend::Error>> {
    let read = read_policy(store, stream, None)
        .await
        .map_err(AdvanceError::Read)?;
    if read.command.is_some() {
        return Err(AdvanceError::UnexpectedLookup);
    }
    let (expected, next) = if read.policy.is_some() {
        let Window { current, revision } =
            Window::read(proposed.scope(), read.policy).map_err(AdvanceError::Policy)?;
        let next = current
            .advance(proposed.issued_through(), proposed.expired_through())
            .map_err(AdvanceError::Invalid)?;
        (Some(revision), next)
    } else {
        if read.epoch.is_some() || read.head.is_some() {
            return Err(AdvanceError::MissingOnExistingStream {
                epoch: read.epoch.map(HostingEpoch::new),
                head: read.head,
            });
        }
        let next = Horizon::new(
            *proposed.scope(),
            proposed.issued_through(),
            proposed.expired_through(),
        )
        .map_err(AdvanceError::Invalid)?;
        (None, next)
    };
    compare(store, stream, expected, &next).await
}

async fn compare<Backend: PolicyInbox>(
    store: &Backend,
    stream: &StreamKey,
    expected: Option<PolicyRevision>,
    proposed: &Horizon<&[u8]>,
) -> Result<PolicyRevision, AdvanceError<Backend::Error>> {
    let change = store
        .compare_policy(stream, expected, encode(proposed))
        .await
        .map_err(AdvanceError::Uncertain)?;
    let successor = PolicyChange::compare(expected, expected);
    match change {
        PolicyChange::Applied(revision) if change == successor => Ok(revision),
        PolicyChange::Mismatch { current } if current != expected => {
            Err(AdvanceError::Mismatch { expected, current })
        }
        PolicyChange::Exhausted if change == successor => Err(AdvanceError::Exhausted),
        returned => Err(AdvanceError::InvalidRevision { expected, returned }),
    }
}

/// Issuance and inclusive expiry established by the migration owner.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LegacyIssuance {
    /// The owner has established that no previous issuer or retained offer exists.
    NoPriorIssuer,
    Reconciled {
        issued_through: CommandGeneration,
        expired_through: Option<CommandGeneration>,
    },
}

/// An exact native stream observation attested by the exclusive migration owner.
#[derive(Clone, Debug)]
pub struct LegacyStream {
    pub stream: StreamKey,
    pub head: Option<Version>,
    pub epoch: Option<HostingEpoch>,
    pub issuance: LegacyIssuance,
}

/// A coherent observation of the stream being adopted.
#[derive(Debug, Eq, PartialEq)]
pub struct LegacyObservation {
    pub head: Option<Version>,
    pub epoch: Option<HostingEpoch>,
    pub policy: Option<LegacyPolicy>,
}

#[derive(Debug, Eq, PartialEq)]
pub struct LegacyPolicy {
    pub revision: PolicyRevision,
    pub issued_through: CommandGeneration,
    pub expired_through: Option<CommandGeneration>,
}

#[derive(Debug)]
pub enum AdoptionError<StoreError> {
    WrongStream {
        selected: StreamKey,
        attested: StreamKey,
    },
    Invalid(HorizonError),
    Read(StoreError),
    Policy(PolicyError),
    UnexpectedLookup,
    MissingHistory,
    Changed(LegacyObservation),
    AlreadyInstalled(LegacyObservation),
    Compare(AdvanceError<StoreError>),
    Uncertain {
        cause: StoreError,
        observed: Result<LegacyObservation, Box<AdoptionError<StoreError>>>,
    },
}

async fn legacy_observation<Backend: PolicyInbox>(
    store: &Backend,
    stream: &StreamKey,
) -> Result<LegacyObservation, AdoptionError<Backend::Error>> {
    let read = read_policy(store, stream, None)
        .await
        .map_err(AdoptionError::Read)?;
    if read.command.is_some() {
        return Err(AdoptionError::UnexpectedLookup);
    }
    let policy = if read.policy.is_some() {
        let Window { revision, current } =
            Window::read(stream.as_bytes(), read.policy).map_err(AdoptionError::Policy)?;
        Some(LegacyPolicy {
            revision,
            issued_through: current.issued_through(),
            expired_through: current.expired_through(),
        })
    } else {
        None
    };
    Ok(LegacyObservation {
        head: read.head,
        epoch: read.epoch.map(HostingEpoch::new),
        policy,
    })
}

pub(super) async fn adopt<Backend: PolicyInbox>(
    store: &Backend,
    stream: StreamKey,
    attested: &LegacyStream,
) -> Result<PolicyRevision, AdoptionError<Backend::Error>> {
    if stream != attested.stream {
        return Err(AdoptionError::WrongStream {
            selected: stream,
            attested: attested.stream.clone(),
        });
    }
    let (issued, expired) = match attested.issuance {
        LegacyIssuance::NoPriorIssuer => (CommandGeneration::new(NonZeroU64::MIN), None),
        LegacyIssuance::Reconciled {
            issued_through,
            expired_through,
        } => (issued_through, expired_through),
    };
    let proposed =
        Horizon::new(stream.as_bytes(), issued, expired).map_err(AdoptionError::Invalid)?;
    let observed = legacy_observation(store, &stream).await?;
    if observed.head != attested.head || observed.epoch != attested.epoch {
        return Err(AdoptionError::Changed(observed));
    }
    if observed.policy.is_some() {
        return Err(AdoptionError::AlreadyInstalled(observed));
    }
    if observed.head.is_none() && observed.epoch.is_none() {
        return Err(AdoptionError::MissingHistory);
    }
    match compare(store, &stream, None, &proposed).await {
        Ok(revision) => Ok(revision),
        Err(AdvanceError::Uncertain(cause)) => Err(AdoptionError::Uncertain {
            cause,
            observed: legacy_observation(store, &stream).await.map_err(Box::new),
        }),
        Err(cause) => Err(AdoptionError::Compare(cause)),
    }
}

pub(super) struct Point<Position> {
    pub(super) epoch: Option<HostingEpoch>,
    pub(super) head: Option<Version>,
    pub(super) policy: Option<Policy>,
    pub(super) lookup: CommandLookup<Position>,
}

/// The incomplete or inconsistent evidence returned by the native inbox.
#[derive(Debug)]
pub enum InboxViolation {
    MissingLookup {
        epoch: Option<HostingEpoch>,
        head: Option<Version>,
        revision: Option<PolicyRevision>,
    },
    PolicyRegressed {
        floor: PolicyRevision,
        current: PolicyRevision,
    },
    StalePolicyRevision {
        expected: PolicyRevision,
        current: Option<PolicyRevision>,
    },
    Conflict {
        stream: ErrorId,
        submitted: Option<Version>,
        expected: Option<Version>,
        actual: Option<Version>,
    },
    Regression {
        expected: Option<Version>,
        actual: Option<Version>,
    },
    Epoch {
        offered: HostingEpoch,
    },
}

impl<Position> Point<Position> {
    pub(super) fn keyed(read: PolicyRead<Position>) -> Result<Self, InboxViolation> {
        let epoch = read.epoch.map(HostingEpoch::new);
        let lookup = read.command.ok_or_else(|| InboxViolation::MissingLookup {
            epoch,
            head: read.head,
            revision: read.policy.as_ref().map(|policy| policy.revision),
        })?;
        Ok(Self {
            epoch,
            head: read.head,
            policy: read.policy,
            lookup,
        })
    }
}

pub(super) async fn read_policy<Backend: PolicyInbox>(
    store: &Backend,
    stream: &StreamKey,
    key: Option<CommandKey>,
) -> Result<PolicyRead<Backend::AllPosition>, Backend::Error> {
    store.read_policy(stream, key).await
}

pub(super) async fn transfer<Backend: PolicyInbox>(
    store: &Backend,
    stream: &StreamKey,
    prior: Option<HostingEpoch>,
) -> Result<HostingEpoch, TransferError<Backend::Error>> {
    let expected = prior.map(HostingEpoch::get);
    let reply = store
        .transfer_authority(stream, expected)
        .await
        .map_err(TransferError::Uncertain)?;
    let successor = AuthorityChange::compare(expected, expected);
    match reply {
        AuthorityChange::Advanced(epoch) if reply == successor => Ok(HostingEpoch::new(epoch)),
        AuthorityChange::Mismatch { current } if current != expected => {
            Err(TransferError::Mismatch {
                current: current.map(HostingEpoch::new),
            })
        }
        AuthorityChange::Exhausted if reply == successor => Err(TransferError::Exhausted),
        returned => Err(TransferError::Invalid { returned }),
    }
}

/// The store did not confirm the requested successor epoch.
#[derive(Debug)]
pub enum TransferError<StoreError> {
    Mismatch { current: Option<HostingEpoch> },
    Exhausted,
    Uncertain(StoreError),
    Invalid { returned: AuthorityChange },
}

pub(super) enum Submission<Position, StoreError> {
    Committed(CommandReceipt<Position>),
    Replayed(RecordedCommand<Position>),
    ConflictingPayload,
    StalePolicy(Point<Position>),
    StaleAuthority { current: Option<HostingEpoch> },
    Conflict { actual: Option<Version> },
    Regressed { actual: Option<Version> },
    Invalid(InboxViolation),
    Uncertain(AppendError<StoreError>),
}

pub(super) struct Fence {
    pub(super) key: CommandKey,
    pub(super) revision: PolicyRevision,
    pub(super) epoch: HostingEpoch,
}

pub(super) async fn submit<Backend: PolicyInbox>(
    store: &Backend,
    stream: &StreamKey,
    fence: Fence,
    write: PreparedWrite<'_>,
) -> Submission<Backend::AllPosition, Backend::Error> {
    let Fence {
        key,
        revision,
        epoch,
    } = fence;
    debug_assert_eq!(key.id, command_id(write.offer.id()));
    let expected = write.expected;
    let guarded = GuardedWrite {
        key,
        epoch: epoch.get(),
        expected,
        events: write.events,
        record: write.result.cloned(),
    };
    match store.commit_guarded(stream, Some(revision), guarded).await {
        Ok(GuardedCommit::Checked(CommandCommit::Committed(receipt))) => {
            Submission::Committed(receipt)
        }
        Ok(GuardedCommit::Checked(CommandCommit::Replayed(record))) => Submission::Replayed(record),
        Ok(GuardedCommit::Checked(CommandCommit::FingerprintMismatch)) => {
            Submission::ConflictingPayload
        }
        Ok(GuardedCommit::Checked(CommandCommit::StaleAuthority { current })) => {
            if current == Some(epoch.get()) {
                Submission::Invalid(InboxViolation::Epoch { offered: epoch })
            } else {
                Submission::StaleAuthority {
                    current: current.map(HostingEpoch::new),
                }
            }
        }
        Ok(GuardedCommit::StalePolicy(read)) => {
            let current = read.policy.as_ref().map(|policy| policy.revision);
            if current.is_some_and(|current| current.get() <= revision.get()) {
                return Submission::Invalid(InboxViolation::StalePolicyRevision {
                    expected: revision,
                    current,
                });
            }
            match Point::keyed(read) {
                Ok(point) => Submission::StalePolicy(point),
                Err(cause) => Submission::Invalid(cause),
            }
        }
        Ok(GuardedCommit::HeadRegressed { actual }) if actual < expected => {
            Submission::Regressed { actual }
        }
        Ok(GuardedCommit::HeadRegressed { actual }) => {
            Submission::Invalid(InboxViolation::Regression { expected, actual })
        }
        Err(AppendError::Conflict {
            stream_id,
            expected: returned,
            actual,
        }) => {
            if returned != expected
                || stream_id != ErrorId::from_display(stream)
                || actual == expected && actual.is_some()
            {
                Submission::Invalid(InboxViolation::Conflict {
                    stream: stream_id,
                    submitted: expected,
                    expected: returned,
                    actual,
                })
            } else if actual.is_some() && actual < expected {
                Submission::Regressed { actual }
            } else {
                Submission::Conflict { actual }
            }
        }
        Err(cause) => Submission::Uncertain(cause),
    }
}
