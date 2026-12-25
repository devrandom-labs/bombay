//! Outbox route-key validation and versioned JSON wire framing for Layer 3 Zenoh delivery.

use core::num::{NonZeroU64, NonZeroU128};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::super::key::{self, QueryKey};
use super::OutboxDeliveryOutcome;
use crate::domain::auth::validate_concrete_segments;
use crate::ports::identity::{DeploymentId, IdentityNameError, NodeAid, ProtocolName};
use crate::ports::outbox::{
    CommandGeneration, CommandId, HostingEpoch, OutboxDispatch, OwnedDeliveryToken,
    OwnedOutboxStamp, OwnedStreamScope, PublicationAck, PublicationConfirmation,
    PublicationOutcome, PublicationRefusal,
};

/// Wire schema version advertised and required for Layer 3 Zenoh outbox delivery (`DISC-03`).
pub const OUTBOX_WIRE_SCHEMA_VERSION: NonZeroU64 = NonZeroU64::MIN;

const OUTBOX_KEY_PREFIX: &str = "bombay/v1";
const OUTBOX_PROTOCOL_PREFIX: &str = "outbox/";
const MAX_OUTBOX_FAMILY_BYTES: usize = 256 - OUTBOX_PROTOCOL_PREFIX.len();
const OUTBOX_WIRE_VERSION: u64 = 1;

pub(in super::super) const OUTBOX_DELIVER_OPERATION: &str = "deliver";

/// Pure route-syntax refusal for an outbox family, protocol name, or Zenoh route key.
#[derive(Debug, thiserror::Error)]
pub enum OutboxRouteError {
    /// The family name is empty, contains `/`, exceeds 249 bytes, or violates concrete segment rules.
    #[error("outbox family `{family}` is not a single concrete route segment")]
    InvalidFamily {
        /// The refused family string.
        family: Box<str>,
    },
    /// The derived route key was refused by wire key validation.
    #[error("outbox route key was refused")]
    Key(#[source] key::Error),
    /// The derived protocol, actor, or operation name failed identity name validation.
    #[error("outbox identity name `{field}` is invalid: {cause:?}")]
    Name {
        /// Which identity name field failed validation.
        field: &'static str,
        /// The underlying identity name refusal.
        cause: IdentityNameError,
    },
}

pub(super) fn validate_outbox_family(family: &str) -> Result<(), OutboxRouteError> {
    if family.is_empty()
        || family.contains('/')
        || validate_concrete_segments(family, MAX_OUTBOX_FAMILY_BYTES).is_err()
    {
        return Err(OutboxRouteError::InvalidFamily {
            family: family.into(),
        });
    }
    Ok(())
}

/// Build the validated [`ProtocolName`] (`outbox/<family>`) for an outbox family.
///
/// # Errors
/// Returns [`OutboxRouteError::InvalidFamily`] when `family` is not a single concrete segment
/// within the 249-byte bound, or [`OutboxRouteError::Name`] if identity name validation fails.
pub fn outbox_protocol_name(family: &str) -> Result<ProtocolName, OutboxRouteError> {
    validate_outbox_family(family)?;
    ProtocolName::try_from(format!("{OUTBOX_PROTOCOL_PREFIX}{family}").into_boxed_str()).map_err(
        |cause| OutboxRouteError::Name {
            field: "protocol",
            cause,
        },
    )
}

/// Whether `protocol` names a well-formed outbox route (`outbox/<family>` with a valid family).
pub(crate) fn is_outbox_protocol(protocol: &ProtocolName) -> bool {
    protocol
        .as_str()
        .strip_prefix(OUTBOX_PROTOCOL_PREFIX)
        .is_some_and(|family| validate_outbox_family(family).is_ok())
}

/// Build the validated concrete Zenoh route key `bombay/v1/<deployment>/<node>/outbox/<family>`.
///
/// # Errors
/// Returns [`OutboxRouteError::InvalidFamily`] when `family` is not a single concrete segment
/// within the 249-byte bound, or [`OutboxRouteError::Key`] if wire key validation refuses the key.
pub fn outbox_key(
    deployment: &DeploymentId,
    node: &NodeAid,
    family: &str,
) -> Result<QueryKey, OutboxRouteError> {
    validate_outbox_family(family)?;
    QueryKey::try_from(format!(
        "{OUTBOX_KEY_PREFIX}/{}/{}/outbox/{family}",
        deployment.as_str(),
        node.to_qb64()
    ))
    .map_err(OutboxRouteError::Key)
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum WireOutboxRequestKind {
    #[serde(rename = "bombay.remote.outbox.deliver.v1")]
    DeliverV1,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum WireOutboxReplyKind {
    #[serde(rename = "bombay.remote.outbox.reply.v1")]
    ReplyV1,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum WirePublicationAck {
    TransportAccepted,
    RecipientCommitted,
}

impl From<PublicationAck> for WirePublicationAck {
    fn from(ack: PublicationAck) -> Self {
        match ack {
            PublicationAck::TransportAccepted => Self::TransportAccepted,
            PublicationAck::RecipientCommitted => Self::RecipientCommitted,
        }
    }
}

impl From<WirePublicationAck> for PublicationAck {
    fn from(wire: WirePublicationAck) -> Self {
        match wire {
            WirePublicationAck::TransportAccepted => Self::TransportAccepted,
            WirePublicationAck::RecipientCommitted => Self::RecipientCommitted,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct WireStreamScope {
    pub(super) deployment: Box<str>,
    pub(super) family: Box<str>,
    pub(super) entity_id: Vec<u8>,
}

impl From<&OwnedStreamScope> for WireStreamScope {
    fn from(scope: &OwnedStreamScope) -> Self {
        Self {
            deployment: scope.deployment().into(),
            family: scope.family().into(),
            entity_id: scope.entity_id().to_vec(),
        }
    }
}

impl From<WireStreamScope> for OwnedStreamScope {
    fn from(wire: WireStreamScope) -> Self {
        Self::new(wire.deployment, wire.family, wire.entity_id)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct WireDeliveryToken {
    pub(super) origin: WireStreamScope,
    pub(super) generation: u64,
    /// Canonical decimal `NonZeroU128` string so JSON parsers never lose precision above `u64::MAX`.
    pub(super) discriminator: Box<str>,
    pub(super) ordinal: u32,
}

impl From<&OwnedDeliveryToken> for WireDeliveryToken {
    fn from(token: &OwnedDeliveryToken) -> Self {
        Self {
            origin: WireStreamScope::from(token.origin_scope()),
            generation: token.origin_command().generation().get().get(),
            discriminator: token.origin_command().discriminator().to_string().into(),
            ordinal: token.ordinal(),
        }
    }
}

// Intentionally omits `#[derive(Debug)]` so raw `payload`/`entity_id` bytes cannot leak to logs (`OBS-05`).
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in super::super) struct WireOutboxRequest {
    pub(super) version: u64,
    pub(super) kind: WireOutboxRequestKind,
    pub(super) token: WireDeliveryToken,
    pub(super) attempt_epoch: u64,
    pub(super) attempt_revision: u64,
    pub(super) recipient: WireStreamScope,
    pub(super) acknowledgement: WirePublicationAck,
    pub(super) payload: Vec<u8>,
}

pub(in super::super) struct ValidatedOutboxPayload {
    pub(in super::super) stamp: OwnedOutboxStamp,
    pub(in super::super) recipient: OwnedStreamScope,
    pub(in super::super) acknowledgement: PublicationAck,
    pub(in super::super) payload: Arc<[u8]>,
}

fn parse_canonical_discriminator(raw: &str) -> Option<NonZeroU128> {
    let parsed = raw.parse::<NonZeroU128>().ok()?;
    (parsed.to_string() == raw).then_some(parsed)
}

impl WireOutboxRequest {
    pub(in super::super) fn from_dispatch(
        dispatch: &OutboxDispatch,
        recipient: &OwnedStreamScope,
        acknowledgement: PublicationAck,
    ) -> Self {
        Self {
            version: OUTBOX_WIRE_VERSION,
            kind: WireOutboxRequestKind::DeliverV1,
            token: WireDeliveryToken::from(dispatch.intent().token()),
            attempt_epoch: dispatch.epoch().get().get(),
            attempt_revision: dispatch.revision(),
            recipient: WireStreamScope::from(recipient),
            acknowledgement: WirePublicationAck::from(acknowledgement),
            payload: dispatch.intent().payload().to_vec(),
        }
    }

    pub(in super::super) fn into_validated(self) -> Option<ValidatedOutboxPayload> {
        if self.version != OUTBOX_WIRE_VERSION || self.kind != WireOutboxRequestKind::DeliverV1 {
            return None;
        }
        let generation = NonZeroU64::new(self.token.generation).map(CommandGeneration::new)?;
        let discriminator = parse_canonical_discriminator(&self.token.discriminator)?;
        let epoch = NonZeroU64::new(self.attempt_epoch).map(HostingEpoch::new)?;
        if self.attempt_revision == 0 {
            return None;
        }
        let token = OwnedDeliveryToken::new(
            OwnedStreamScope::from(self.token.origin),
            CommandId::new(generation, discriminator),
            self.token.ordinal,
        );
        let stamp = OwnedOutboxStamp::new(token, epoch, self.attempt_revision);
        Some(ValidatedOutboxPayload {
            stamp,
            recipient: OwnedStreamScope::from(self.recipient),
            acknowledgement: PublicationAck::from(self.acknowledgement),
            payload: Arc::from(self.payload),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(in super::super) enum WireOutboxReplyOutcome {
    Committed,
    Recorded,
    TransportAccepted,
    Rejected,
    Uncertain,
}

impl From<OutboxDeliveryOutcome> for WireOutboxReplyOutcome {
    fn from(outcome: OutboxDeliveryOutcome) -> Self {
        match outcome {
            OutboxDeliveryOutcome::Committed => Self::Committed,
            OutboxDeliveryOutcome::Recorded => Self::Recorded,
            OutboxDeliveryOutcome::TransportAccepted => Self::TransportAccepted,
            OutboxDeliveryOutcome::Rejected => Self::Rejected,
            OutboxDeliveryOutcome::Uncertain => Self::Uncertain,
        }
    }
}

impl From<WireOutboxReplyOutcome> for PublicationOutcome {
    fn from(outcome: WireOutboxReplyOutcome) -> Self {
        match outcome {
            WireOutboxReplyOutcome::Committed | WireOutboxReplyOutcome::Recorded => {
                Self::Confirmed(PublicationConfirmation::RecipientCommitted)
            }
            WireOutboxReplyOutcome::TransportAccepted => {
                Self::Confirmed(PublicationConfirmation::TransportAccepted)
            }
            WireOutboxReplyOutcome::Rejected => Self::Refused(PublicationRefusal::Attempt),
            WireOutboxReplyOutcome::Uncertain => Self::Uncertain,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in super::super) struct WireOutboxReply {
    pub(super) version: u64,
    pub(super) kind: WireOutboxReplyKind,
    pub(super) attempt_epoch: u64,
    pub(super) attempt_revision: u64,
    pub(in super::super) outcome: WireOutboxReplyOutcome,
}

impl WireOutboxReply {
    pub(in super::super) const fn new(
        epoch: HostingEpoch,
        revision: u64,
        outcome: OutboxDeliveryOutcome,
    ) -> Self {
        Self {
            version: OUTBOX_WIRE_VERSION,
            kind: WireOutboxReplyKind::ReplyV1,
            attempt_epoch: epoch.get().get(),
            attempt_revision: revision,
            outcome: match outcome {
                OutboxDeliveryOutcome::Committed => WireOutboxReplyOutcome::Committed,
                OutboxDeliveryOutcome::Recorded => WireOutboxReplyOutcome::Recorded,
                OutboxDeliveryOutcome::TransportAccepted => {
                    WireOutboxReplyOutcome::TransportAccepted
                }
                OutboxDeliveryOutcome::Rejected => WireOutboxReplyOutcome::Rejected,
                OutboxDeliveryOutcome::Uncertain => WireOutboxReplyOutcome::Uncertain,
            },
        }
    }

    pub(in super::super) const fn matches_dispatch(&self, dispatch: &OutboxDispatch) -> bool {
        self.version == OUTBOX_WIRE_VERSION
            && matches!(self.kind, WireOutboxReplyKind::ReplyV1)
            && self.attempt_epoch == dispatch.epoch().get().get()
            && self.attempt_revision == dispatch.revision()
    }
}
