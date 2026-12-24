//! Pre-send and reply responder-grant verification for distributed query execution (`QUERY-06`).

use std::sync::PoisonError;

use serde::de::DeserializeOwned;

use super::super::envelope::{self, DecodedReply};
use super::super::mesh::{
    Mesh, MeshIdentity, RemoteCallError, RemoteRefusal, RemoteUncertainty, VerifiedReply,
    VerifiedReplyKind,
};
use super::recheck::CachedRouteCheck;
use super::{
    PreSendAuthority, PreSendAuthoritySource, QueryOperationKind, ReplyCollectionContext,
    ResolvedRoute,
};
use crate::domain::wire::query::{
    ExpectedEpoch, OwnedResponderAuthority, OwnershipEpoch, ReplyObservation,
    ResponderGrantAuthority, ResponderGrantRefusal, ResponderIdentity, VerifiedReplyFrame,
    verify_denial_responder_grant, verify_responder_grant,
};
use crate::ports::identity::{
    ActorHost, ActorName, AuthorityTime, AuthorizationRefusal, DeploymentMode, DiscoveryEpoch,
    ForwardingLimits, HostedActor, HostingGrant, IssuerAuthority, Operation, OperationName,
    OperationPermission, PrincipalAid, ProtocolName, RequestBinding, RequestScope, ScopedActorId,
};

const fn map_hosting_refusal(refusal: AuthorizationRefusal) -> ResponderGrantRefusal {
    match refusal {
        AuthorizationRefusal::Expired => ResponderGrantRefusal::GrantExpired,
        AuthorizationRefusal::Stale => ResponderGrantRefusal::StaleControllerRevision,
        AuthorizationRefusal::Hosting
        | AuthorizationRefusal::Binding
        | AuthorizationRefusal::Origin(_)
        | AuthorizationRefusal::Purpose
        | AuthorizationRefusal::Assurance
        | AuthorizationRefusal::Session
        | AuthorizationRefusal::Unavailable(_)
        | AuthorizationRefusal::Delegation(_)
        | AuthorizationRefusal::Replay(_)
        | AuthorizationRefusal::Forwarding(_) => ResponderGrantRefusal::UnauthorizedHost,
    }
}

pub(super) fn synthetic_test_authority(binding: &RequestBinding) -> OwnedResponderAuthority {
    OwnedResponderAuthority {
        hosting: HostingGrant {
            deployment: binding.deployment.clone(),
            target: HostedActor {
                actor: binding.scope.actor.clone(),
                placement: binding.target.clone(),
            },
            controller_revision: 0,
            expires_at: AuthorityTime(u64::MAX),
        },
        controller: IssuerAuthority::Active { revision: 0 },
        authoritative_epoch: None,
    }
}

pub(super) fn check_cached_route<Id: MeshIdentity>(
    mesh: &Mesh<Id>,
    resolved: &ResolvedRoute,
    binding: &RequestBinding,
    auth: &OwnedResponderAuthority,
) -> CachedRouteCheck {
    let mut rechecks = mesh
        .wrong_host_rechecks_ref()
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    rechecks.check(resolved, binding, auth)
}

/// Remember a re-resolved direct route that still misses the grant, and refuse a re-resolved
/// route whose fenced epoch is still behind the grant's (`PLACE-11`).
pub(super) fn settle_refreshed_route<Id: MeshIdentity>(
    mesh: &Mesh<Id>,
    resolved: &ResolvedRoute,
    binding: &RequestBinding,
    auth: Option<&OwnedResponderAuthority>,
) -> Result<(), RemoteCallError<Id::Error>> {
    let Some(auth) = auth else {
        return Ok(());
    };
    let mut rechecks = mesh
        .wrong_host_rechecks_ref()
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    rechecks.record_refreshed(resolved, binding, auth);
    drop(rechecks);
    match (resolved.target_epoch, auth.authoritative_epoch) {
        (DiscoveryEpoch::Fenced(value), Some(auth_epoch)) if value < auth_epoch.get() => {
            Err(RemoteCallError::Refused(RemoteRefusal::ResponderGrant(
                ResponderGrantRefusal::EpochMismatch {
                    expected: ExpectedEpoch::AtLeast(auth_epoch),
                    offered: OwnershipEpoch::new(value),
                },
            )))
        }
        _ => Ok(()),
    }
}

pub(super) fn validate_pre_send_authority<Id: MeshIdentity>(
    mesh: &Mesh<Id>,
    preliminary: &RequestBinding,
    auth: Option<OwnedResponderAuthority>,
    expected_epoch: ExpectedEpoch,
    kind: QueryOperationKind,
) -> Result<PreSendAuthority, RemoteCallError<Id::Error>> {
    match auth {
        None => {
            if mesh.mode() == DeploymentMode::Production || expected_epoch != ExpectedEpoch::Any {
                return Err(RemoteCallError::Refused(RemoteRefusal::ResponderGrant(
                    ResponderGrantRefusal::UnauthorizedHost,
                )));
            }
            Ok(PreSendAuthority {
                source: PreSendAuthoritySource::ExplicitTestVolatile,
                effective_expected: ExpectedEpoch::Any,
            })
        }
        Some(authority) => {
            authority
                .hosting
                .authorize(
                    preliminary,
                    &authority.controller,
                    mesh.identity_ref().authority_time(),
                )
                .map_err(|refusal| {
                    RemoteCallError::Refused(RemoteRefusal::ResponderGrant(map_hosting_refusal(
                        refusal,
                    )))
                })?;
            let effective_expected = match (expected_epoch, authority.authoritative_epoch, kind) {
                (ExpectedEpoch::Any, Some(epoch), QueryOperationKind::Command) => {
                    ExpectedEpoch::Exact(epoch)
                }
                (
                    ExpectedEpoch::Any,
                    Some(epoch),
                    QueryOperationKind::Read | QueryOperationKind::FanOutRead,
                ) => ExpectedEpoch::AtLeast(epoch),
                (explicit, _, _) => explicit,
            };
            if effective_expected != ExpectedEpoch::Any {
                let auth_epoch = authority
                    .authoritative_epoch
                    .ok_or(RemoteCallError::Refused(RemoteRefusal::ResponderGrant(
                        ResponderGrantRefusal::MissingEpoch,
                    )))?;
                if !effective_expected.matches(auth_epoch) {
                    return Err(RemoteCallError::Refused(RemoteRefusal::ResponderGrant(
                        ResponderGrantRefusal::EpochMismatch {
                            expected: effective_expected,
                            offered: auth_epoch,
                        },
                    )));
                }
            }
            Ok(PreSendAuthority {
                source: PreSendAuthoritySource::ProviderGrant,
                effective_expected,
            })
        }
    }
}

fn resolve_reply_authority<Id: MeshIdentity>(
    mesh: &Mesh<Id>,
    binding: &RequestBinding,
    authority_source: PreSendAuthoritySource,
    effective_expected: ExpectedEpoch,
) -> Result<OwnedResponderAuthority, ResponderGrantRefusal> {
    if let Some(authority) = mesh.identity_ref().responder_authority(binding) {
        return Ok(authority);
    }
    if authority_source == PreSendAuthoritySource::ProviderGrant
        || mesh.mode() == DeploymentMode::Production
        || effective_expected != ExpectedEpoch::Any
    {
        return Err(ResponderGrantRefusal::UnauthorizedHost);
    }
    Ok(synthetic_test_authority(binding))
}

fn is_conflicting_responder_refusal(
    refusal: ResponderGrantRefusal,
    responder: &ResponderIdentity,
    effective_expected: ExpectedEpoch,
    authoritative_epoch: Option<OwnershipEpoch>,
) -> bool {
    match refusal {
        ResponderGrantRefusal::WrongResponder | ResponderGrantRefusal::EpochMismatch { .. } => true,
        ResponderGrantRefusal::MissingEpoch => {
            responder.epoch.is_none()
                && (effective_expected != ExpectedEpoch::Any || authoritative_epoch.is_some())
        }
        ResponderGrantRefusal::UnauthorizedHost
        | ResponderGrantRefusal::GrantExpired
        | ResponderGrantRefusal::EvidenceExpired
        | ResponderGrantRefusal::StaleControllerRevision => false,
    }
}

pub(super) fn build_preliminary_binding<Id: MeshIdentity>(
    mesh: &Mesh<Id>,
    protocol_str: &'static str,
    method: &'static str,
    permission: OperationPermission,
    resolved: &ResolvedRoute,
) -> Result<RequestBinding, RemoteCallError<Id::Error>> {
    let named = |field, cause| RemoteCallError::Refused(RemoteRefusal::Name { field, cause });
    let operation =
        OperationName::try_from(Box::from(method)).map_err(|cause| named("method", cause))?;
    let actor =
        ActorName::try_from(Box::from(protocol_str)).map_err(|cause| named("actor", cause))?;
    let protocol = ProtocolName::try_from(Box::from(protocol_str))
        .map_err(|cause| named("protocol", cause))?;
    let identity = mesh.identity_ref();
    let grant_issuer = identity.grant_issuer(&resolved.target_node, &protocol);
    let authority_revision = identity.authority_revision(&resolved.target_node, &protocol);
    let binding = RequestBinding {
        caller: mesh.caller_ref().clone(),
        deployment: identity.deployment().clone(),
        scope: RequestScope {
            tenant: identity.tenant().clone(),
            actor: ScopedActorId {
                controller: PrincipalAid::from(resolved.target_node.clone()),
                name: actor,
            },
            protocol,
            operation: Operation {
                name: operation,
                permission,
            },
        },
        target: ActorHost {
            node: resolved.target_node.clone(),
            runtime: resolved.host_runtime.clone(),
            generation: 0,
        },
        sequence: 0,
        grant_issuer,
        authority_revision,
        forwarding: resolved.forwarding.clone(),
    };
    if let Some(ref provenance) = binding.forwarding
        && let Err(cause) = provenance.validate_for_request(&binding, ForwardingLimits::two_hop())
    {
        mesh.invalidate_route(
            &binding.target.node,
            &binding.target.runtime,
            binding.forwarding.as_ref(),
        );
        return Err(RemoteCallError::Refused(RemoteRefusal::Forwarding(cause)));
    }
    Ok(binding)
}

pub(super) fn classify_verified_reply<Id: MeshIdentity, Output: DeserializeOwned>(
    context: &ReplyCollectionContext<'_, Id>,
    verified: &VerifiedReply,
) -> ReplyObservation<Output, RemoteUncertainty<Id::Error>> {
    let authority = match resolve_reply_authority(
        context.mesh,
        context.binding,
        context.authority_source,
        context.effective_expected,
    ) {
        Ok(authority) => authority,
        Err(refusal) => {
            return ReplyObservation::Refused(RemoteUncertainty::ResponderGrant(refusal));
        }
    };
    let grant_authority = ResponderGrantAuthority {
        hosting: &authority.hosting,
        controller: authority.controller,
        now: context.mesh.identity_ref().authority_time(),
        evidence_expires_at: verified.claims.expires_at,
        authoritative_epoch: authority.authoritative_epoch,
        expected_epoch: context.effective_expected,
    };
    match verified.kind {
        VerifiedReplyKind::Denial(denial) => {
            if let Err(refusal) = verify_denial_responder_grant(context.binding, &grant_authority) {
                return ReplyObservation::Refused(RemoteUncertainty::ResponderGrant(refusal));
            }
            ReplyObservation::Verified(VerifiedReplyFrame::Denied {
                responder: ResponderIdentity {
                    host: context.binding.target.clone(),
                    epoch: authority.authoritative_epoch,
                },
                denial,
            })
        }
        VerifiedReplyKind::Reply => {
            let decoded = match envelope::decode_reply_frame::<Output>(
                &verified.protected,
                context.binding,
            ) {
                Ok(decoded) => decoded,
                Err(cause) => {
                    return ReplyObservation::Refused(RemoteUncertainty::Envelope(cause));
                }
            };
            let responder = match &decoded {
                DecodedReply::Accepted { responder }
                | DecodedReply::Committed { responder, .. } => responder,
            };
            if let Err(refusal) =
                verify_responder_grant(context.binding, responder, &grant_authority)
            {
                let conflicting = is_conflicting_responder_refusal(
                    refusal,
                    responder,
                    context.effective_expected,
                    authority.authoritative_epoch,
                );
                let responder_owned = match decoded {
                    DecodedReply::Accepted { responder }
                    | DecodedReply::Committed { responder, .. } => responder,
                };
                if conflicting {
                    return ReplyObservation::ConflictingVerifiedResponder {
                        responder: responder_owned,
                        cause: RemoteUncertainty::ResponderGrant(refusal),
                    };
                }
                return ReplyObservation::Refused(RemoteUncertainty::ResponderGrant(refusal));
            }
            match decoded {
                DecodedReply::Accepted { responder } => {
                    ReplyObservation::Verified(VerifiedReplyFrame::Accepted { responder })
                }
                DecodedReply::Committed { responder, output } => {
                    ReplyObservation::Verified(VerifiedReplyFrame::Committed { responder, output })
                }
            }
        }
    }
}
