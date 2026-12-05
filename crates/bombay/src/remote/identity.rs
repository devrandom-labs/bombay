//! Identity configured for one native Node session.

use super::ExportError;
use super::json;
use crate::address::MailAddr;
use crate::domain::auth::{ReplayWindow, RequestSequence};
use crate::ports::identity::{
    AuthorizationDenial, AuthorizationPolicy, DeploymentId, DeploymentMode, Identity, IdentityPort,
    IdentityStartupError, NodeAid, PrincipalAid, RequestScope, RuntimeSessionId,
};
use json_event_parser::{JsonEvent, LowLevelJsonParser};
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, PoisonError};

/// Trusted identity deployment for one fresh native runtime.
pub struct IdentityDeployment {
    /// Proof assurance required independently of endpoint configuration.
    pub mode: DeploymentMode,
    /// Deployment to which every typed endpoint must belong.
    pub deployment: DeploymentId,
    /// Principal identity of the Node hosting local endpoints.
    pub host: NodeAid,
    /// Number of caller runtime sessions retained over this Node's lifetime.
    pub replay_sessions: NonZeroUsize,
}

pub(crate) struct NodeIdentity {
    deployment: IdentityDeployment,
    runtime: RuntimeSessionId,
    replay: Arc<Mutex<ReplayWindow>>,
    sequences: Mutex<BTreeMap<PrincipalAid, Arc<Mutex<RequestSequence>>>>,
}

impl NodeIdentity {
    #[cfg(not(bombay_layer_check))]
    pub(crate) fn new(deployment: IdentityDeployment, runtime: RuntimeSessionId) -> Self {
        Self {
            runtime,
            replay: Arc::new(Mutex::new(ReplayWindow::new(deployment.replay_sessions))),
            sequences: Mutex::default(),
            deployment,
        }
    }

    pub(crate) fn runtime(&self) -> &RuntimeSessionId {
        &self.runtime
    }

    pub(crate) fn host(&self) -> &NodeAid {
        &self.deployment.host
    }

    pub(crate) fn deployment(&self) -> &DeploymentId {
        &self.deployment.deployment
    }

    pub(crate) fn replay(&self) -> Arc<Mutex<ReplayWindow>> {
        Arc::clone(&self.replay)
    }

    pub(crate) fn sequence(&self, caller: &PrincipalAid) -> Arc<Mutex<RequestSequence>> {
        let mut sequences = self
            .sequences
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(sequence) = sequences.get(caller) {
            return Arc::clone(sequence);
        }
        let sequence = Arc::new(Mutex::default());
        sequences.insert(caller.clone(), Arc::clone(&sequence));
        sequence
    }
}

pub(crate) struct IdentityPreflight<'node> {
    node: Option<&'node NodeIdentity>,
    failure: Option<IdentityStartupError>,
    scopes: BTreeMap<MailAddr, BTreeSet<RequestScope>>,
}

impl<'node> IdentityPreflight<'node> {
    pub(crate) fn new(node: Option<&'node NodeIdentity>) -> Self {
        Self {
            node,
            failure: None,
            scopes: BTreeMap::new(),
        }
    }

    /// One signed scope at a mailbox generation can select only one export.
    pub(crate) fn register(
        &mut self,
        address: MailAddr,
        scopes: BTreeSet<RequestScope>,
    ) -> Result<(), ExportError> {
        let registered = self.scopes.entry(address).or_default();
        if !registered.is_disjoint(&scopes) {
            return Err(ExportError::DuplicateTarget);
        }
        registered.extend(scopes);
        Ok(())
    }

    pub(crate) fn legacy(&mut self) -> Result<(), ()> {
        if self.node.is_some() {
            return self.refuse(IdentityStartupError::EndpointMode);
        }
        Ok(())
    }

    pub(crate) fn authenticated<Provider: IdentityPort, Policy: AuthorizationPolicy>(
        &mut self,
        identity: &Identity<Provider, Policy>,
    ) -> Result<&'node NodeIdentity, ()> {
        let Some(node) = self.node else {
            return self.refuse(IdentityStartupError::EndpointMode);
        };
        identity
            .startup(node.deployment.mode, node.deployment())
            .or_else(|cause| self.refuse(cause))?;
        Ok(node)
    }

    pub(crate) fn refuse<Control>(&mut self, cause: IdentityStartupError) -> Result<Control, ()> {
        self.failure = Some(cause);
        Err(())
    }

    #[cfg(not(bombay_layer_check))]
    pub(crate) fn outcome(
        &self,
        preflight: &Result<impl Sized, ()>,
    ) -> Option<Result<(), IdentityStartupError>> {
        match (self.failure, self.node, preflight) {
            (Some(cause), _, _) => Some(Err(cause)),
            (None, Some(_), Ok(_)) => Some(Ok(())),
            (None, _, _) => None,
        }
    }
}

pub(super) const FORBIDDEN: &[u8] = AuthorizationDenial::Forbidden.protected_bytes();

// The caller first checks complete JSON and proof limits. The reserved member
// is interpreted only in an authenticated response, and only in its fixed frame.
pub(super) enum ReplyFrame {
    Message,
    Denial(AuthorizationDenial),
    MalformedDenial,
}

pub(super) fn denial(protected: &[u8]) -> Result<ReplyFrame, json::Error> {
    if protected == FORBIDDEN {
        return Ok(ReplyFrame::Denial(AuthorizationDenial::Forbidden));
    }
    let mut parser =
        LowLevelJsonParser::new().with_max_stack_size(protected.len().saturating_add(1));
    let mut remaining = protected;
    let mut depth = 0_usize;
    loop {
        let next = parser.parse_next(remaining, true);
        remaining = &remaining[next.consumed_bytes..];
        match next
            .event
            .ok_or(json::Error::NoEvent)?
            .map_err(json::Error::Syntax)?
        {
            JsonEvent::ObjectKey(key) if depth == 1 && key == "bombay_denial" => {
                return Ok(ReplyFrame::MalformedDenial);
            }
            JsonEvent::StartObject | JsonEvent::StartArray => depth += 1,
            JsonEvent::EndObject | JsonEvent::EndArray => depth -= 1,
            JsonEvent::Eof => return Ok(ReplyFrame::Message),
            _ => {}
        }
    }
}

#[cfg(all(test, not(bombay_layer_check)))]
mod tests;
