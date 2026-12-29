//! The remote caller an application holds: plain call terms and a route to the outbound pool.

use core::fmt;
use core::num::NonZeroU64;
use core::time::Duration;
use std::sync::Arc;

use serde::Serialize;
use serde::de::DeserializeOwned;

use super::super::binary_envelope::WireEncoding;
use super::super::dial::DialedSession;
use super::super::discovery;
use super::super::envelope::{EncodedArguments, EncodedReply};
use super::super::mesh::{DEFAULT_CALL_TIMEOUT, RemoteCallError, RemoteUncertainty};
use super::super::outbound::OutboundMesh;
use super::map_envelope_encode_error;
use crate::domain::wire::query::{
    CollectedCommand, CollectedRead, DuplicateResponderPolicy, ExpectedEpoch, MilestoneMode,
    ReadConsolidation, ResponderReply,
};
use crate::ports::identity::{NodeAid, OperationPermission};

/// Whether a [`RemoteCaller`] reaches its target directly, through a two-hop gateway, or over
/// a link of its own into another mesh.
#[derive(Clone, Debug)]
pub(crate) enum CallRoute {
    Direct,
    Forwarded { gateway: NodeAid },
    Dialed(Arc<DialedSession>),
}

/// Everything that addresses one call, without its method and arguments.
#[derive(Clone, Debug)]
pub(crate) struct CallTerms {
    pub(crate) target: NodeAid,
    pub(crate) protocol: &'static str,
    pub(crate) schema_version: NonZeroU64,
    pub(crate) timeout: Duration,
    pub(crate) route: CallRoute,
    pub(crate) expected_epoch: ExpectedEpoch,
    pub(crate) duplicates: DuplicateResponderPolicy,
}

/// One command, with its arguments already encoded.
#[derive(Debug)]
pub(crate) struct CommandOperation {
    pub(crate) method: &'static str,
    pub(crate) permission: OperationPermission,
    pub(crate) milestones: MilestoneMode,
    pub(crate) arguments: EncodedArguments,
}

/// One idempotent read, with its arguments already encoded.
#[derive(Debug)]
pub(crate) struct ReadOperation {
    pub(crate) method: &'static str,
    pub(crate) consolidation: ReadConsolidation,
    pub(crate) arguments: EncodedArguments,
}

/// Calls the actor exposed as one protocol on one target node.
///
/// It names no identity provider: the application's outbound pool, which owns the mesh session,
/// signs, sends and verifies every call. A provider failure reaches the caller as a
/// [`SharedError`](crate::shared_error::SharedError).
#[derive(Clone)]
pub struct RemoteCaller {
    mesh: OutboundMesh,
    terms: CallTerms,
    milestones: MilestoneMode,
    read_consolidation: ReadConsolidation,
    wire_encoding: WireEncoding,
}

impl RemoteCaller {
    pub(crate) const fn new(mesh: OutboundMesh, target: NodeAid, protocol: &'static str) -> Self {
        Self {
            mesh,
            terms: CallTerms {
                target,
                protocol,
                schema_version: discovery::DEFAULT_RPC_WIRE_VERSION,
                timeout: DEFAULT_CALL_TIMEOUT,
                route: CallRoute::Direct,
                expected_epoch: ExpectedEpoch::Any,
                duplicates: DuplicateResponderPolicy::FirstAuthoritative,
            },
            milestones: MilestoneMode::FinalOnly,
            read_consolidation: ReadConsolidation::LatestByResponder,
            wire_encoding: WireEncoding::Json,
        }
    }

    /// Call the federated actor `protocol` of the node that `dialed` leads to.
    pub(crate) fn dialed(
        mesh: OutboundMesh,
        dialed: Arc<DialedSession>,
        protocol: &'static str,
    ) -> Self {
        let mut caller = Self::new(mesh, dialed.node().clone(), protocol);
        caller.terms.route = CallRoute::Dialed(dialed);
        caller
    }

    #[cfg(all(test, not(bombay_layer_check)))]
    pub(crate) const fn terms(&self) -> &CallTerms {
        &self.terms
    }

    /// Select the wire framing (`wire = "json" | "binary"`, `B12`).
    #[must_use]
    pub const fn with_wire_encoding(mut self, wire_encoding: WireEncoding) -> Self {
        self.wire_encoding = wire_encoding;
        self
    }

    pub(crate) const fn with_timeout(mut self, timeout: Duration) -> Self {
        self.terms.timeout = timeout;
        self
    }

    /// Set the protocol wire schema version required from the target node's
    /// discovery advertisement (`DISC-03`).
    #[must_use]
    pub const fn with_schema_version(mut self, schema_version: NonZeroU64) -> Self {
        self.terms.schema_version = schema_version;
        self
    }

    /// Route calls through the authenticated forwarding gateway `gateway` (`C -> G -> T`).
    #[must_use]
    pub fn via(mut self, gateway: NodeAid) -> Self {
        self.terms.route = CallRoute::Forwarded { gateway };
        self
    }

    /// Require the responder's authoritative ownership epoch to satisfy `epoch` (`QUERY-06`).
    #[must_use]
    pub const fn with_expected_epoch(mut self, epoch: ExpectedEpoch) -> Self {
        self.terms.expected_epoch = epoch;
        self
    }

    /// Configure duplicate responder handling for single-target commands (`QUERY-02`).
    #[must_use]
    pub const fn with_duplicate_responder_policy(
        mut self,
        policy: DuplicateResponderPolicy,
    ) -> Self {
        self.terms.duplicates = policy;
        self
    }

    /// Configure `Accepted -> Committed` milestone streaming for single-target commands (`QUERY-03`).
    #[must_use]
    pub const fn with_milestones(mut self, mode: MilestoneMode) -> Self {
        self.milestones = mode;
        self
    }

    /// Configure Bombay-owned post-verification consolidation for read queries (`QUERY-03`).
    #[must_use]
    pub const fn with_read_consolidation(mut self, consolidation: ReadConsolidation) -> Self {
        self.read_consolidation = consolidation;
        self
    }

    /// Call `method` on the target actor with `OperationPermission::Send` and wait for its verified reply.
    ///
    /// # Errors
    /// Returns [`RemoteCallError`]; only its `Uncertain` variant leaves
    /// execution unknown.
    pub async fn call<Arguments, Output>(
        &self,
        method: &'static str,
        arguments: Arguments,
    ) -> Result<Output, RemoteCallError>
    where
        Arguments: Serialize + Send,
        Output: DeserializeOwned,
    {
        self.call_with_permission(method, OperationPermission::Send, arguments)
            .await
    }

    /// Call `method` on the target actor with the declared [`OperationPermission`]
    /// and wait for its verified reply.
    ///
    /// # Errors
    /// Returns [`RemoteCallError`]; only its `Uncertain` variant leaves
    /// execution unknown.
    pub async fn call_with_permission<Arguments, Output>(
        &self,
        method: &'static str,
        permission: OperationPermission,
        arguments: Arguments,
    ) -> Result<Output, RemoteCallError>
    where
        Arguments: Serialize + Send,
        Output: DeserializeOwned,
    {
        let arguments = self.encode(&arguments)?;
        let collected = self
            .command(CommandOperation {
                method,
                permission,
                milestones: self.milestones,
                arguments,
            })
            .await?;
        Ok(collected.output)
    }

    /// Execute a single-target command with explicit `Accepted -> Committed` milestone streaming (`QUERY-03`).
    ///
    /// Always requests [`MilestoneMode::AcceptedAndCommitted`] regardless of prior
    /// [`Self::with_milestones`] configuration.
    ///
    /// # Errors
    /// Returns [`RemoteCallError`], preserving any verified `Accepted` milestone inside
    /// [`RemoteUncertainty::IncompleteStream`] if the stream closes or times out before `Committed`.
    pub async fn call_command_with_milestones<Arguments, Output>(
        &self,
        method: &'static str,
        arguments: Arguments,
    ) -> Result<CollectedCommand<Output>, RemoteCallError>
    where
        Arguments: Serialize + Send,
        Output: DeserializeOwned,
    {
        let arguments = self.encode(&arguments)?;
        self.command(CommandOperation {
            method,
            permission: OperationPermission::Send,
            milestones: MilestoneMode::AcceptedAndCommitted,
            arguments,
        })
        .await
    }

    /// Execute a single-target idempotent read query and return the primary consolidated output (`QUERY-01`, `QUERY-03`).
    ///
    /// # Errors
    /// Returns [`RemoteCallError`]; only `Uncertain` leaves execution unknown.
    pub async fn call_read<Arguments, Output>(
        &self,
        method: &'static str,
        arguments: Arguments,
    ) -> Result<Output, RemoteCallError>
    where
        Arguments: Serialize + Send,
        Output: DeserializeOwned,
    {
        let mut collected = self
            .query_read(method, arguments, self.read_consolidation)
            .await?;
        collected
            .replies
            .pop()
            .map(|reply| reply.output)
            .ok_or(RemoteCallError::Uncertain(RemoteUncertainty::NoReply))
    }

    /// Execute a single-target idempotent read query returning all consolidated replies and completeness (`QUERY-01`, `QUERY-03`).
    ///
    /// # Errors
    /// Returns [`RemoteCallError`]; only `Uncertain` leaves execution unknown.
    pub async fn query_read<Arguments, Output>(
        &self,
        method: &'static str,
        arguments: Arguments,
        consolidation: ReadConsolidation,
    ) -> Result<CollectedRead<Output>, RemoteCallError>
    where
        Arguments: Serialize + Send,
        Output: DeserializeOwned,
    {
        let arguments = self.encode(&arguments)?;
        let CollectedRead {
            replies,
            completeness,
        } = self
            .mesh
            .read(
                self.terms.clone(),
                ReadOperation {
                    method,
                    consolidation,
                    arguments,
                },
            )
            .await?;
        let replies = replies
            .into_iter()
            .map(|ResponderReply { responder, output }| {
                decode_output(output).map(|output| ResponderReply { responder, output })
            })
            .collect::<Result<_, _>>()?;
        Ok(CollectedRead {
            replies,
            completeness,
        })
    }

    fn encode(&self, arguments: &impl Serialize) -> Result<EncodedArguments, RemoteCallError> {
        EncodedArguments::encode(arguments, self.wire_encoding)
            .map_err(|cause| RemoteCallError::Refused(map_envelope_encode_error(cause)))
    }

    async fn command<Output: DeserializeOwned>(
        &self,
        operation: CommandOperation,
    ) -> Result<CollectedCommand<Output>, RemoteCallError> {
        let CollectedCommand {
            accepted,
            responder,
            output,
        } = self.mesh.command(self.terms.clone(), operation).await?;
        Ok(CollectedCommand {
            accepted,
            responder,
            output: decode_output(output)?,
        })
    }
}

/// A verified reply whose output does not decode proves nothing about execution.
fn decode_output<Output: DeserializeOwned>(
    output: EncodedReply,
) -> Result<Output, RemoteCallError> {
    output
        .decode()
        .map_err(|cause| RemoteCallError::Uncertain(RemoteUncertainty::Envelope(cause)))
}

impl fmt::Debug for RemoteCaller {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = formatter.debug_struct("RemoteCaller");
        debug
            .field("target", &self.terms.target)
            .field("protocol", &self.terms.protocol)
            .field("schema_version", &self.terms.schema_version)
            .field("timeout", &self.terms.timeout)
            .field("expected_epoch", &self.terms.expected_epoch)
            .field("duplicates", &self.terms.duplicates)
            .field("milestones", &self.milestones)
            .field("read_consolidation", &self.read_consolidation)
            .field("wire_encoding", &self.wire_encoding);
        match &self.terms.route {
            CallRoute::Direct => {}
            CallRoute::Forwarded { gateway } => {
                debug.field("gateway", gateway);
            }
            CallRoute::Dialed(dialed) => {
                debug.field("dialed", dialed);
            }
        }
        debug.finish_non_exhaustive()
    }
}
