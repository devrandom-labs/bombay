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
use super::error_cause::SharedError;
use super::outbox::{outbox_delivery_command_id, outbox_delivery_command_key};
use super::reminder::{reminder_delivery_command_id, reminder_delivery_command_key};
use super::{
    CommandAttachment, CommandGeneration, CommandId, CommandIdentity, CommandOffer, HostingEpoch,
    OrdinaryCommandId,
};

const POLICY_FORMAT: u8 = 1;
const POLICY_SIZE: usize = 17;
const ORDINARY_COMMAND_DOMAIN: &[u8] = b"bombay/durable/command/v1\0";
const COMMAND_WITH_OUTBOX_DOMAIN: &[u8] = b"bombay/durable/command-with-outbox/v1\0";
const COMMAND_WITH_REMINDERS_DOMAIN: &[u8] = b"bombay/durable/command-with-reminders/v1\0";

pub(crate) fn key(stream: &StreamKey, offer: &CommandOffer) -> CommandKey {
    match offer.identity() {
        CommandIdentity::Ordinary {
            id: ordinary,
            attachment,
        } => {
            let id = command_id(*ordinary);
            let bytes = stream.as_bytes();
            let domain = match attachment {
                CommandAttachment::None => ORDINARY_COMMAND_DOMAIN,
                CommandAttachment::Outbox(_) => COMMAND_WITH_OUTBOX_DOMAIN,
                CommandAttachment::Reminders(_) => COMMAND_WITH_REMINDERS_DOMAIN,
            };
            let mut digest = Sha256::new();
            digest.update(domain);
            digest.update((bytes.len() as u64).to_be_bytes());
            digest.update(bytes);
            digest.update(id);
            digest.update(offer.original());
            CommandKey {
                id,
                fingerprint: digest.finalize().into(),
            }
        }
        CommandIdentity::OutboxDelivery(token) => {
            outbox_delivery_command_key(stream, token, offer.delivery_payload())
        }
        CommandIdentity::ReminderDelivery(token) => {
            reminder_delivery_command_key(stream, token, offer.original())
        }
        CommandIdentity::SagaReaction(origin) => origin.key(),
    }
}

fn identity_bytes(identity: &CommandIdentity) -> [u8; 32] {
    match identity {
        CommandIdentity::Ordinary { id: ordinary, .. } => command_id(*ordinary),
        CommandIdentity::OutboxDelivery(token) => outbox_delivery_command_id(token),
        CommandIdentity::ReminderDelivery(token) => reminder_delivery_command_id(token),
        CommandIdentity::SagaReaction(origin) => origin.key().id,
    }
}

fn command_id(command: OrdinaryCommandId) -> [u8; 32] {
    let command = command.get();
    let mut id = [0; 32];
    id[8..16].copy_from_slice(&command.generation().get().get().to_be_bytes());
    id[16..].copy_from_slice(&command.discriminator().get().to_be_bytes());
    id
}

pub(super) fn issue(generation: CommandGeneration) -> Result<OrdinaryCommandId, IssueError> {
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

/// The original opaque bytes of a malformed policy (boxed so `EntityError<A>` stays compact).
pub struct PolicyValueEvidence(pub Box<PolicyValue>);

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
pub enum IssueError {
    Read(SharedError),
    Policy(PolicyError),
    UnexpectedLookup,
    Closed { through: CommandGeneration },
    Random(getrandom::Error),
    ZeroDiscriminator,
    Reserved(super::ReservedReminderCommand),
}

pub(in crate::durable) struct Window<'scope> {
    pub(in crate::durable) current: Horizon<&'scope [u8]>,
    pub(in crate::durable) revision: PolicyRevision,
}

impl<'scope> Window<'scope> {
    pub(in crate::durable) fn read(
        scope: &'scope [u8],
        policy: Option<Policy>,
    ) -> Result<Self, PolicyError> {
        let Policy { revision, value } = policy.ok_or(PolicyError::Missing)?;
        let Some((&POLICY_FORMAT, encoded)) = value.as_slice().split_first() else {
            return Err(PolicyError::Malformed(PolicyValueEvidence(Box::new(value))));
        };
        let ([issued, expired], []) = encoded.as_chunks::<8>() else {
            return Err(PolicyError::Malformed(PolicyValueEvidence(Box::new(value))));
        };
        let Some(issued) = NonZeroU64::new(u64::from_be_bytes(*issued)) else {
            return Err(PolicyError::Malformed(PolicyValueEvidence(Box::new(value))));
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
pub enum AdvanceError {
    Read(SharedError),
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
    Uncertain(SharedError),
    InvalidRevision {
        expected: Option<PolicyRevision>,
        returned: PolicyChange,
    },
}

impl AdvanceError {
    /// Whether the store failed or holds an unreadable policy, as opposed to a refusal.
    pub(crate) const fn is_fatal_store_fault(&self) -> bool {
        matches!(self, Self::Read(_) | Self::Uncertain(_) | Self::Policy(_))
    }
}

pub(super) async fn advance<Backend: PolicyInbox>(
    store: &Backend,
    stream: &StreamKey,
    proposed: &Horizon<&[u8]>,
) -> Result<PolicyRevision, AdvanceError> {
    let read = read_policy(store, stream, None)
        .await
        .map_err(|cause| AdvanceError::Read(SharedError::new(cause)))?;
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

/// Open the initial window of a pristine stream without bumping an already-opened policy.
pub(super) async fn open_initial<Backend: PolicyInbox>(
    store: &Backend,
    stream: &StreamKey,
    first: CommandGeneration,
) -> Result<(), AdvanceError> {
    let read = read_policy(store, stream, None)
        .await
        .map_err(|cause| AdvanceError::Read(SharedError::new(cause)))?;
    if read.command.is_some() {
        return Err(AdvanceError::UnexpectedLookup);
    }
    if read.policy.is_some() {
        return Ok(());
    }
    if read.epoch.is_some() || read.head.is_some() {
        return Err(AdvanceError::MissingOnExistingStream {
            epoch: read.epoch.map(HostingEpoch::new),
            head: read.head,
        });
    }
    let initial = Horizon::new(stream.as_bytes(), first, None).map_err(AdvanceError::Invalid)?;
    match compare(store, stream, None, &initial).await {
        Ok(_)
        | Err(AdvanceError::Mismatch {
            expected: None,
            current: Some(_),
        }) => Ok(()),
        Err(cause) => Err(cause),
    }
}

async fn compare<Backend: PolicyInbox>(
    store: &Backend,
    stream: &StreamKey,
    expected: Option<PolicyRevision>,
    proposed: &Horizon<&[u8]>,
) -> Result<PolicyRevision, AdvanceError> {
    let change = store
        .compare_policy(stream, expected, encode(proposed))
        .await
        .map_err(|cause| AdvanceError::Uncertain(SharedError::new(cause)))?;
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
) -> Result<HostingEpoch, TransferError> {
    let expected = prior.map(HostingEpoch::get);
    let reply = store
        .transfer_authority(stream, expected)
        .await
        .map_err(|cause| TransferError::Uncertain(SharedError::new(cause)))?;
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
pub enum TransferError {
    Mismatch { current: Option<HostingEpoch> },
    Exhausted,
    Uncertain(SharedError),
    Invalid { returned: AuthorityChange },
}

pub(super) enum Submission<Position> {
    Committed(CommandReceipt<Position>),
    Replayed(RecordedCommand<Position>),
    ConflictingPayload,
    StalePolicy(Point<Position>),
    StaleAuthority { current: Option<HostingEpoch> },
    Conflict { actual: Option<Version> },
    Regressed { actual: Option<Version> },
    Invalid(InboxViolation),
    Uncertain(AppendError<SharedError>),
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
) -> Submission<Backend::AllPosition> {
    let Fence {
        key,
        revision,
        epoch,
    } = fence;
    debug_assert_eq!(key.id, identity_bytes(write.offer.identity()));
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
        Err(cause) => Submission::Uncertain(SharedError::append(cause)),
    }
}
