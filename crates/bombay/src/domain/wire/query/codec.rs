use core::fmt;
use core::num::NonZeroU64;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::domain::auth::{
    ActorHost, IdentifierError, IdentityNameError, NodeAid, RuntimeSessionId,
};

use super::{
    CommandExpectedEpoch, DuplicateResponderPolicy, ExpectedEpoch, MilestoneMode, OwnershipEpoch,
    QueryWireKind, ResponderIdentity,
};

/// Closed sum representing the validated query directive carried on remote call envelopes (`QUERY-01..03`, `QUERY-06`).
///
/// Illegal cross-field combinations (`milestones` or `duplicates` on reads, `AtLeast` on commands)
/// are unrepresentable in this type.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QueryWireDirective {
    Command {
        milestones: MilestoneMode,
        duplicates: DuplicateResponderPolicy,
        expected_epoch: CommandExpectedEpoch,
    },
    Read {
        expected_epoch: ExpectedEpoch,
    },
    FanOutRead {
        expected_epoch: ExpectedEpoch,
    },
}

impl QueryWireDirective {
    /// Default command directive (`FinalOnly`, `FirstAuthoritative`, `Any`).
    ///
    /// Call envelopes omit the optional `"query"` field when equal to this value, keeping the
    /// default request wire format bit-for-bit stable.
    pub const fn default_command() -> Self {
        Self::Command {
            milestones: MilestoneMode::FinalOnly,
            duplicates: DuplicateResponderPolicy::FirstAuthoritative,
            expected_epoch: CommandExpectedEpoch::Any,
        }
    }

    /// Return the wire query kind discriminator.
    pub const fn kind(self) -> QueryWireKind {
        match self {
            Self::Command { .. } => QueryWireKind::Command,
            Self::Read { .. } => QueryWireKind::Read,
            Self::FanOutRead { .. } => QueryWireKind::FanOutRead,
        }
    }

    /// Return the expected ownership epoch constraint.
    pub const fn expected_epoch(self) -> ExpectedEpoch {
        match self {
            Self::Command {
                expected_epoch: CommandExpectedEpoch::Any,
                ..
            } => ExpectedEpoch::Any,
            Self::Command {
                expected_epoch: CommandExpectedEpoch::Exact(epoch),
                ..
            } => ExpectedEpoch::Exact(epoch),
            Self::Read { expected_epoch } | Self::FanOutRead { expected_epoch } => expected_epoch,
        }
    }
}

impl Default for QueryWireDirective {
    fn default() -> Self {
        Self::default_command()
    }
}

/// Why a query wire directive, responder grant, or reply frame could not be decoded (`QUERY-01..06`).
#[must_use]
#[derive(Debug)]
pub enum QueryCodecError {
    /// Bytes were not valid JSON for the pinned query schema.
    Malformed(serde_json::Error),
    /// An epoch value on the wire was zero.
    ZeroEpoch,
    /// A `Read` or `FanOutRead` directive declared `milestones`.
    MilestonesRequireCommand,
    /// A `Read` or `FanOutRead` directive declared `duplicates`.
    DuplicatesRequireCommand,
    /// A `Command` directive declared `expected_epoch.kind = "at_least"`.
    CommandRequiresExactEpoch,
    /// A responder KERI identifier field was not one canonical CESR frame.
    Identifier {
        field: &'static str,
        cause: IdentifierError,
    },
    /// A responder name field failed validation.
    Name {
        field: &'static str,
        cause: IdentityNameError,
    },
}

impl fmt::Display for QueryCodecError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Malformed(_) => {
                formatter.write_str("query payload is not valid JSON for its schema")
            }
            Self::ZeroEpoch => formatter.write_str("query ownership epoch must be non-zero"),
            Self::MilestonesRequireCommand => {
                formatter.write_str("read or fan-out query directive must not declare milestones")
            }
            Self::DuplicatesRequireCommand => {
                formatter.write_str("read or fan-out query directive must not declare duplicates")
            }
            Self::CommandRequiresExactEpoch => {
                formatter.write_str("command query directive must not declare at_least epoch")
            }
            Self::Identifier { field, .. } => {
                write!(
                    formatter,
                    "query field `{field}` is not a canonical identifier"
                )
            }
            Self::Name { field, .. } => {
                write!(formatter, "query field `{field}` is not a valid name")
            }
        }
    }
}

impl std::error::Error for QueryCodecError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Malformed(cause) => Some(cause),
            Self::Identifier { cause, .. } => Some(cause),
            Self::ZeroEpoch
            | Self::MilestonesRequireCommand
            | Self::DuplicatesRequireCommand
            | Self::CommandRequiresExactEpoch
            | Self::Name { .. } => None,
        }
    }
}

/// Wire JSON representation of a non-`Any` [`ExpectedEpoch`] constraint.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum WireExpectedEpoch {
    Exact { value: u64 },
    AtLeast { value: u64 },
}

impl WireExpectedEpoch {
    const fn from_expected(epoch: ExpectedEpoch) -> Option<Self> {
        match epoch {
            ExpectedEpoch::Any => None,
            ExpectedEpoch::Exact(value) => Some(Self::Exact {
                value: value.get().get(),
            }),
            ExpectedEpoch::AtLeast(value) => Some(Self::AtLeast {
                value: value.get().get(),
            }),
        }
    }
}

impl TryFrom<WireExpectedEpoch> for ExpectedEpoch {
    type Error = QueryCodecError;

    fn try_from(wire: WireExpectedEpoch) -> Result<Self, Self::Error> {
        match wire {
            WireExpectedEpoch::Exact { value } => NonZeroU64::new(value)
                .map(OwnershipEpoch::new)
                .map(Self::Exact)
                .ok_or(QueryCodecError::ZeroEpoch),
            WireExpectedEpoch::AtLeast { value } => NonZeroU64::new(value)
                .map(OwnershipEpoch::new)
                .map(Self::AtLeast)
                .ok_or(QueryCodecError::ZeroEpoch),
        }
    }
}

/// Wire JSON representation of [`QueryWireDirective`] (`#[serde(deny_unknown_fields)]`).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct WireQueryDirective {
    pub kind: QueryWireKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub milestones: Option<MilestoneMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duplicates: Option<DuplicateResponderPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_epoch: Option<WireExpectedEpoch>,
}

impl From<QueryWireDirective> for WireQueryDirective {
    fn from(directive: QueryWireDirective) -> Self {
        match directive {
            QueryWireDirective::Command {
                milestones,
                duplicates,
                expected_epoch,
            } => Self {
                kind: QueryWireKind::Command,
                milestones: Some(milestones),
                duplicates: Some(duplicates),
                expected_epoch: WireExpectedEpoch::from_expected(expected_epoch.into()),
            },
            QueryWireDirective::Read { expected_epoch } => Self {
                kind: QueryWireKind::Read,
                milestones: None,
                duplicates: None,
                expected_epoch: WireExpectedEpoch::from_expected(expected_epoch),
            },
            QueryWireDirective::FanOutRead { expected_epoch } => Self {
                kind: QueryWireKind::FanOutRead,
                milestones: None,
                duplicates: None,
                expected_epoch: WireExpectedEpoch::from_expected(expected_epoch),
            },
        }
    }
}

fn decode_read_expected_epoch(wire: WireQueryDirective) -> Result<ExpectedEpoch, QueryCodecError> {
    if wire.milestones.is_some() {
        return Err(QueryCodecError::MilestonesRequireCommand);
    }
    if wire.duplicates.is_some() {
        return Err(QueryCodecError::DuplicatesRequireCommand);
    }
    match wire.expected_epoch {
        None => Ok(ExpectedEpoch::Any),
        Some(raw) => ExpectedEpoch::try_from(raw),
    }
}

impl TryFrom<WireQueryDirective> for QueryWireDirective {
    type Error = QueryCodecError;

    fn try_from(wire: WireQueryDirective) -> Result<Self, Self::Error> {
        match wire.kind {
            QueryWireKind::Command => {
                let expected = match wire.expected_epoch {
                    None => ExpectedEpoch::Any,
                    Some(raw) => ExpectedEpoch::try_from(raw)?,
                };
                let expected_epoch = match expected {
                    ExpectedEpoch::Any => CommandExpectedEpoch::Any,
                    ExpectedEpoch::Exact(epoch) => CommandExpectedEpoch::Exact(epoch),
                    ExpectedEpoch::AtLeast(_) => {
                        return Err(QueryCodecError::CommandRequiresExactEpoch);
                    }
                };
                Ok(Self::Command {
                    milestones: wire.milestones.unwrap_or_default(),
                    duplicates: wire.duplicates.unwrap_or_default(),
                    expected_epoch,
                })
            }
            QueryWireKind::Read => Ok(Self::Read {
                expected_epoch: decode_read_expected_epoch(wire)?,
            }),
            QueryWireKind::FanOutRead => Ok(Self::FanOutRead {
                expected_epoch: decode_read_expected_epoch(wire)?,
            }),
        }
    }
}

/// Reply milestone discriminator carried on multi-milestone reply envelopes (`QUERY-03`).
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplyMilestoneKind {
    Accepted,
    Committed,
    /// The responder shed the call before any method ran.
    Overloaded,
}

/// Wire JSON representation of a signed responder identity and optional ownership epoch (`QUERY-06`).
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct WireResponderGrant {
    pub node: Box<str>,
    pub runtime: Box<str>,
    pub generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub epoch: Option<u64>,
}

impl From<&ResponderIdentity> for WireResponderGrant {
    fn from(responder: &ResponderIdentity) -> Self {
        Self {
            node: responder.host.node.to_qb64().into(),
            runtime: responder.host.runtime.as_str().into(),
            generation: responder.host.generation,
            epoch: responder.epoch.map(|epoch| epoch.get().get()),
        }
    }
}

impl TryFrom<WireResponderGrant> for ResponderIdentity {
    type Error = QueryCodecError;

    fn try_from(wire: WireResponderGrant) -> Result<Self, Self::Error> {
        let node = wire
            .node
            .parse::<NodeAid>()
            .map_err(|cause| QueryCodecError::Identifier {
                field: "responder.node",
                cause,
            })?;
        let runtime =
            RuntimeSessionId::try_from(wire.runtime).map_err(|cause| QueryCodecError::Name {
                field: "responder.runtime",
                cause,
            })?;
        let epoch = match wire.epoch {
            None => None,
            Some(value) => {
                let nonzero = NonZeroU64::new(value).ok_or(QueryCodecError::ZeroEpoch)?;
                Some(OwnershipEpoch::new(nonzero))
            }
        };
        Ok(Self {
            host: ActorHost {
                node,
                runtime,
                generation: wire.generation,
            },
            epoch,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum AcceptedMilestoneTag {
    Accepted,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum CommittedMilestoneTag {
    Committed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum OverloadedMilestoneTag {
    Overloaded,
}

/// Whether a decoded `Committed` reply carried an explicit `"milestone": "committed"` tag (`QUERY-03`).
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CommittedFraming {
    /// Legacy or `FinalOnly` unfenced reply omitting `"milestone"`.
    Legacy,
    /// Explicitly framed `"milestone": "committed"` reply.
    Explicit,
}

/// Validated `Serialize`-only wire envelope for an `Accepted` milestone reply (`QUERY-03`, `QUERY-06`).
///
/// Structurally carries no `output` field and pins `"milestone": "accepted"`.
#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct AcceptedReplyFrame<Binding> {
    bombay: Binding,
    milestone: AcceptedMilestoneTag,
    responder: WireResponderGrant,
}

impl<Binding> AcceptedReplyFrame<Binding> {
    /// Construct an `Accepted` milestone reply frame for `bombay` and `responder`.
    #[must_use]
    pub fn new(bombay: Binding, responder: &ResponderIdentity) -> Self {
        Self {
            bombay,
            milestone: AcceptedMilestoneTag::Accepted,
            responder: WireResponderGrant::from(responder),
        }
    }
}

/// Validated `Serialize`-only wire envelope for an `Overloaded` terminal reply (`QUERY-03`, `QUERY-06`).
///
/// Structurally carries no `output` field and pins `"milestone": "overloaded"`: the responder
/// proves it shed the call before any method ran.
#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct OverloadedReplyFrame<Binding> {
    bombay: Binding,
    milestone: OverloadedMilestoneTag,
    responder: WireResponderGrant,
}

impl<Binding> OverloadedReplyFrame<Binding> {
    /// Construct an `Overloaded` terminal reply frame for `bombay` and `responder`.
    #[must_use]
    pub fn new(bombay: Binding, responder: &ResponderIdentity) -> Self {
        Self {
            bombay,
            milestone: OverloadedMilestoneTag::Overloaded,
            responder: WireResponderGrant::from(responder),
        }
    }
}

/// Validated `Serialize`-only wire envelope for a `Committed` (or legacy unframed) terminal reply (`QUERY-03`, `QUERY-06`).
///
/// Requires `output` (preserving `null` for `Option<T>::None` and `()`), and can never carry `"milestone": "accepted"`.
#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct CommittedReplyFrame<Binding, Output> {
    bombay: Binding,
    #[serde(skip_serializing_if = "Option::is_none")]
    milestone: Option<CommittedMilestoneTag>,
    #[serde(skip_serializing_if = "Option::is_none")]
    responder: Option<WireResponderGrant>,
    output: Output,
}

impl<Binding, Output> CommittedReplyFrame<Binding, Output> {
    /// Construct an unframed `FinalOnly` unfenced terminal reply omitting `"milestone"` and `"responder"`.
    #[must_use]
    pub const fn legacy(bombay: Binding, output: Output) -> Self {
        Self {
            bombay,
            milestone: None,
            responder: None,
            output,
        }
    }

    /// Construct an explicitly framed `"milestone": "committed"` terminal reply bound to `responder`.
    #[must_use]
    pub fn framed(bombay: Binding, responder: &ResponderIdentity, output: Output) -> Self {
        Self {
            bombay,
            milestone: Some(CommittedMilestoneTag::Committed),
            responder: Some(WireResponderGrant::from(responder)),
            output,
        }
    }
}

/// Two-step decoded reply wire envelope (`QUERY-03`, `QUERY-06`).
#[must_use]
#[derive(Debug, Eq, PartialEq)]
pub enum DecodedReplyFrame<Binding, Output> {
    Accepted {
        bombay: Binding,
        responder: ResponderIdentity,
    },
    Committed {
        bombay: Binding,
        framing: CommittedFraming,
        responder: Option<ResponderIdentity>,
        output: Output,
    },
    Overloaded {
        bombay: Binding,
        responder: ResponderIdentity,
    },
}

fn deserialize_required<'de, De, Value>(deserializer: De) -> Result<Value, De::Error>
where
    De: serde::Deserializer<'de>,
    Value: Deserialize<'de>,
{
    Value::deserialize(deserializer)
}

#[derive(Deserialize)]
struct ReplyMilestonePeek {
    #[serde(default)]
    milestone: Option<ReplyMilestoneKind>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireAcceptedReplyFrame<Binding> {
    bombay: Binding,
    #[serde(rename = "milestone")]
    _milestone: AcceptedMilestoneTag,
    responder: WireResponderGrant,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireOverloadedReplyFrame<Binding> {
    bombay: Binding,
    #[serde(rename = "milestone")]
    _milestone: OverloadedMilestoneTag,
    responder: WireResponderGrant,
}

#[derive(Deserialize)]
#[serde(
    deny_unknown_fields,
    bound(deserialize = "Binding: Deserialize<'de>, Output: Deserialize<'de>")
)]
struct WireCommittedReplyFrame<Binding, Output> {
    bombay: Binding,
    #[serde(default)]
    milestone: Option<CommittedMilestoneTag>,
    #[serde(default)]
    responder: Option<WireResponderGrant>,
    #[serde(deserialize_with = "deserialize_required")]
    output: Output,
}

/// Encode a validated [`QueryWireDirective`] as pinned JSON bytes.
///
/// # Errors
/// Returns any underlying JSON serialization error.
pub fn encode_query_directive(directive: QueryWireDirective) -> Result<Vec<u8>, serde_json::Error> {
    serde_json::to_vec(&WireQueryDirective::from(directive))
}

/// Decode and validate a pinned JSON [`QueryWireDirective`].
///
/// Callers receiving untrusted wire bytes must run [`super::super::json::check`] first.
///
/// # Errors
/// Returns [`QueryCodecError`] on malformed JSON, zero epochs, or forbidden cross-field directives.
pub fn decode_query_directive(protected: &[u8]) -> Result<QueryWireDirective, QueryCodecError> {
    let wire: WireQueryDirective =
        serde_json::from_slice(protected).map_err(QueryCodecError::Malformed)?;
    QueryWireDirective::try_from(wire)
}

/// Encode a [`ResponderIdentity`] as pinned JSON [`WireResponderGrant`] bytes.
///
/// # Errors
/// Returns any underlying JSON serialization error.
pub fn encode_responder_grant(responder: &ResponderIdentity) -> Result<Vec<u8>, serde_json::Error> {
    serde_json::to_vec(&WireResponderGrant::from(responder))
}

/// Decode and validate a pinned JSON [`WireResponderGrant`] into a [`ResponderIdentity`].
///
/// Callers receiving untrusted wire bytes must run [`super::super::json::check`] first.
///
/// # Errors
/// Returns [`QueryCodecError`] on malformed JSON, invalid identifiers/names, or zero epochs.
pub fn decode_responder_grant(protected: &[u8]) -> Result<ResponderIdentity, QueryCodecError> {
    let wire: WireResponderGrant =
        serde_json::from_slice(protected).map_err(QueryCodecError::Malformed)?;
    ResponderIdentity::try_from(wire)
}

/// Decode a reply envelope in two steps so `Accepted` and `Overloaded` forbid `output` while
/// `Committed` preserves `Option<T>::None` and `()` (`QUERY-03`, `QUERY-06`).
///
/// Callers receiving untrusted wire bytes must run [`super::super::json::check`] first.
///
/// # Errors
/// Returns [`QueryCodecError`] on malformed JSON, forbidden fields, invalid responder identity,
/// or zero epoch values.
pub fn decode_reply_frame<Binding, Output>(
    protected: &[u8],
) -> Result<DecodedReplyFrame<Binding, Output>, QueryCodecError>
where
    Binding: DeserializeOwned,
    Output: DeserializeOwned,
{
    let peek: ReplyMilestonePeek =
        serde_json::from_slice(protected).map_err(QueryCodecError::Malformed)?;
    match peek.milestone {
        Some(ReplyMilestoneKind::Accepted) => {
            let frame: WireAcceptedReplyFrame<Binding> =
                serde_json::from_slice(protected).map_err(QueryCodecError::Malformed)?;
            let responder = ResponderIdentity::try_from(frame.responder)?;
            Ok(DecodedReplyFrame::Accepted {
                bombay: frame.bombay,
                responder,
            })
        }
        Some(ReplyMilestoneKind::Overloaded) => {
            let frame: WireOverloadedReplyFrame<Binding> =
                serde_json::from_slice(protected).map_err(QueryCodecError::Malformed)?;
            let responder = ResponderIdentity::try_from(frame.responder)?;
            Ok(DecodedReplyFrame::Overloaded {
                bombay: frame.bombay,
                responder,
            })
        }
        None | Some(ReplyMilestoneKind::Committed) => {
            let frame: WireCommittedReplyFrame<Binding, Output> =
                serde_json::from_slice(protected).map_err(QueryCodecError::Malformed)?;
            let framing = match frame.milestone {
                Some(CommittedMilestoneTag::Committed) => CommittedFraming::Explicit,
                None => CommittedFraming::Legacy,
            };
            let responder = frame
                .responder
                .map(ResponderIdentity::try_from)
                .transpose()?;
            Ok(DecodedReplyFrame::Committed {
                bombay: frame.bombay,
                framing,
                responder,
                output: frame.output,
            })
        }
    }
}
