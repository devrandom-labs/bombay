//! What the nodes of a group send each other: one command for the owner of its shard, or a
//! hint that the group changed.
//!
//! The transport carries opaque bytes and one answer. It decides nothing.

use core::num::NonZeroU32;
use std::collections::BTreeMap;

use mnesis_store::bytes::Bytes;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot};

use super::super::error_cause::SharedError;
use super::super::job::codec::{decode_versioned, encode_versioned};
use super::ShardOwner;
use super::clerk::ShardClerk;
use crate::ports::identity::ProtocolName;

const FRAME_VERSION: NonZeroU32 = NonZeroU32::MIN;

/// Bytes for another node of the group.
#[derive(Debug)]
#[cfg_attr(
    not(feature = "remote"),
    allow(dead_code, reason = "only a transport between nodes reads it")
)]
pub(crate) struct ShardDispatch {
    pub(crate) to: ShardOwner,
    pub(crate) request: Bytes,
    /// Where the other node's answer goes. A hint has none.
    pub(crate) reply: Option<oneshot::Sender<Result<Bytes, ForwardFailure>>>,
}

/// Why no answer came back from another node.
#[derive(Clone, Debug, thiserror::Error)]
#[cfg_attr(
    not(feature = "remote"),
    allow(dead_code, reason = "only a transport between nodes fails to forward")
)]
pub(crate) enum ForwardFailure {
    /// The bytes provably did not reach the other node.
    #[error("the other node was not reached: {0}")]
    NotSent(#[source] SharedError),
    /// The other node may have received the bytes.
    #[error("the other node's answer was lost: {0}")]
    Lost(#[source] SharedError),
}

/// The transport ended without answering.
#[derive(Debug, thiserror::Error)]
#[error("the transport between the nodes stopped")]
pub(crate) struct TransportStopped;

#[derive(Serialize, Deserialize)]
enum ShardFrame {
    Poke { group: Box<str> },
    Command(CommandFrame),
}

/// One command on its way to the node that serves its entity.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct CommandFrame {
    pub(crate) group: Box<str>,
    pub(crate) family: Box<str>,
    pub(crate) command: Box<str>,
    /// The encoded entity ID and command.
    pub(crate) id: Vec<u8>,
    pub(crate) body: Vec<u8>,
}

pub(super) fn poke_frame(group: &ProtocolName) -> Result<Bytes, SharedError> {
    encode_versioned(
        FRAME_VERSION,
        &ShardFrame::Poke {
            group: group.as_str().into(),
        },
    )
}

/// Why the owner of a shard did not run a forwarded command to its answer.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum ForwardRefusal {
    /// The node does not serve the shard (any more).
    NotOwned,
    /// The node hosts no such family, or the family does not forward this command.
    UnknownCommand,
    /// The node could not read the frame.
    Unreadable(Box<str>),
    /// Nothing was written, for a passing cause.
    NotApplied(Box<str>),
    /// The command may have written.
    Uncertain(Box<str>),
    /// The command failed and wrote nothing.
    Failed(Box<str>),
    Stopped,
}

/// What a node answers to one forwarded command. An error the entity decided is a reply.
pub(crate) fn encode_answer(answer: &Result<Vec<u8>, ForwardRefusal>) -> Bytes {
    // An empty answer does not decode, so the caller treats its command as uncertain.
    encode_versioned(FRAME_VERSION, answer).unwrap_or_default()
}

fn decode_answer(bytes: &[u8]) -> Result<Result<Vec<u8>, ForwardRefusal>, SharedError> {
    decode_versioned(FRAME_VERSION, bytes).map_err(SharedError::new)
}

/// Why a forwarded command has no reply.
#[derive(Debug)]
pub(super) enum ForwardStop {
    /// This node reaches no other one.
    NoTransport,
    Refused(ForwardRefusal),
    NotSent(SharedError),
    /// The other node may have run the command.
    Lost(SharedError),
}

pub(super) fn encode_command(frame: CommandFrame) -> Result<Bytes, SharedError> {
    encode_versioned(FRAME_VERSION, &ShardFrame::Command(frame))
}

impl ShardClerk {
    /// Send the encoded command `request` to `owner` once and wait for the encoded reply.
    pub(super) async fn forward(
        &self,
        owner: ShardOwner,
        request: Bytes,
    ) -> Result<Vec<u8>, ForwardStop> {
        let Some(outbound) = self.outbound() else {
            return Err(ForwardStop::NoTransport);
        };
        let (reply, answer) = oneshot::channel();
        let dispatch = ShardDispatch {
            to: owner,
            request,
            reply: Some(reply),
        };
        if outbound.send(dispatch).await.is_err() {
            return Err(ForwardStop::NotSent(SharedError::new(TransportStopped)));
        }
        let bytes = match answer.await {
            Ok(Ok(bytes)) => bytes,
            Ok(Err(ForwardFailure::NotSent(cause))) => return Err(ForwardStop::NotSent(cause)),
            Ok(Err(ForwardFailure::Lost(cause))) => return Err(ForwardStop::Lost(cause)),
            Err(dropped) => return Err(ForwardStop::Lost(SharedError::new(dropped))),
        };
        decode_answer(&bytes)
            .map_err(ForwardStop::Lost)?
            .map_err(ForwardStop::Refused)
    }
}

/// One command from another node, for the family that hosts its entity.
#[derive(Debug)]
pub(crate) struct ForwardedCommand {
    pub(crate) frame: CommandFrame,
    pub(crate) reply: oneshot::Sender<Bytes>,
}

/// A family that takes commands from other nodes.
#[derive(Clone)]
#[cfg_attr(
    not(feature = "remote"),
    allow(dead_code, reason = "only a transport between nodes reads it")
)]
pub(crate) struct ForwardOffer {
    pub(crate) group: ProtocolName,
    pub(crate) family: Box<str>,
    pub(crate) inbox: mpsc::Sender<ForwardedCommand>,
}

/// Where the transport delivers what other nodes sent.
#[derive(Clone)]
#[cfg_attr(
    not(feature = "remote"),
    allow(dead_code, reason = "only a transport between nodes delivers to it")
)]
pub(crate) struct ShardInlet {
    groups: BTreeMap<Box<str>, ShardClerk>,
    families: BTreeMap<OfferKey, mpsc::Sender<ForwardedCommand>>,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
#[cfg_attr(
    not(feature = "remote"),
    allow(
        dead_code,
        reason = "only a transport between nodes delivers to an offer"
    )
)]
struct OfferKey {
    group: Box<str>,
    family: Box<str>,
}

#[cfg_attr(
    not(feature = "remote"),
    allow(dead_code, reason = "only a transport between nodes delivers to it")
)]
impl ShardInlet {
    pub(super) fn new<'clerk>(
        clerks: impl Iterator<Item = &'clerk ShardClerk>,
        offers: &[ForwardOffer],
    ) -> Self {
        Self {
            groups: clerks
                .map(|clerk| (clerk.group().as_str().into(), clerk.clone()))
                .collect(),
            families: offers
                .iter()
                .map(|offer| {
                    let key = OfferKey {
                        group: offer.group.as_str().into(),
                        family: offer.family.clone(),
                    };
                    (key, offer.inbox.clone())
                })
                .collect(),
        }
    }

    /// Take the bytes that `sender` sent and return the answer to send back. The answer to a
    /// hint is empty.
    ///
    /// The transport must have authenticated the sender. A forwarded command runs with
    /// this node's authority, so it is taken only from a member of the group: a node that
    /// writes to the group's store.
    pub(crate) async fn deliver(&self, sender: &str, request: &[u8]) -> Bytes {
        let frame = match decode_versioned::<ShardFrame>(FRAME_VERSION, request) {
            Ok(ShardFrame::Command(frame)) => frame,
            Ok(ShardFrame::Poke { group }) => {
                if let Some(clerk) = self.groups.get(&group) {
                    clerk.nudge();
                }
                return Bytes::new();
            }
            Err(cause) => {
                return encode_answer(&Err(ForwardRefusal::Unreadable(cause.to_string().into())));
            }
        };
        let Some(clerk) = self.groups.get(&frame.group) else {
            return encode_answer(&Err(ForwardRefusal::UnknownCommand));
        };
        if !clerk.has_member(sender) {
            // It may have joined since this node last looked.
            clerk.refreshed().await;
            if !clerk.has_member(sender) {
                return encode_answer(&Err(ForwardRefusal::NotApplied(
                    "the sending node is not a member of the group".into(),
                )));
            }
        }
        let key = OfferKey {
            group: frame.group.clone(),
            family: frame.family.clone(),
        };
        let Some(inbox) = self.families.get(&key) else {
            return encode_answer(&Err(ForwardRefusal::UnknownCommand));
        };
        let (reply, answer) = oneshot::channel();
        if inbox.send(ForwardedCommand { frame, reply }).await.is_err() {
            return encode_answer(&Err(ForwardRefusal::Stopped));
        }
        answer.await.unwrap_or_else(|_lost| {
            encode_answer(&Err(ForwardRefusal::Uncertain(
                "the task that ran the command was lost".into(),
            )))
        })
    }
}
