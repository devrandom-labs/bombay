//! Live 3-node mTLS two-hop authenticated gateway forwarding tests (`R07`, `AUTH-06`, `AUTH-07`, `NET-13`).
//!
//! Mounted from `remote_app.rs` so `bombay-remote-debug`, `bombay-remote-release`, and
//! `bombay-minimum-remote` (MSRV 1.96) execute these scenarios automatically.

use core::convert::Infallible;
use core::future::Future;
use core::num::NonZeroUsize;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use bombay::ports::identity::{
    AuthoritySnapshot, AuthorityTime, AuthorizationDenial, AuthorizationPolicy,
    AuthorizationRefusal, CallerAuthority, DelegationChain, DelegationDepth, DelegationGrant,
    DelegationLimits, DelegationRoot, DeploymentId, DeploymentMode, EvidenceClaims,
    ForwardingProvenance, ForwardingRefusal, GrantId, GrantParent, HostedActor, HostingGrant,
    Identity, IdentityAssurance, IdentityPort, InvalidEvidence, IssuerAuthority, NodeAid,
    Operation, OperationName, OperationPermission, PrincipalAid, ProofBinding, ProofEvidence,
    ProofPurpose, ProtectionInput, ProtocolName, RequestBinding, RequestScope, ScopedActorId,
    TenantId, VerificationContext, VerificationEpoch, VerificationFailure, VerificationInput,
    VerifiedEvidence,
};
use bombay::prelude::*;
use bombay::remote::{
    ForwardingConfig, MeshIdentity, Network, RemoteRefusal, RemoteUncertainty, request_binding,
};
use bombay::testing::{SimulatedMeshIdentity, SimulatedProofError};
use tokio::time::{sleep, timeout};

use super::network_support::certificates::{Holder, deployment_roots, endpoints};
use super::network_support::network::reserve_listener;

const TARGET_AID: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const TARGET_TWO_AID: &str = "EGhvc3QtMgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const GATEWAY_AID: &str = "EGdhdGV3YXktMQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CALLER_AID: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const ADMIN_AID: &str = "DGFkbWluAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const ROOT_ISSUER_AID: &str = "EHJvb3QtYXV0aG9yaXR5AAAAAAAAAAAAAAAAAAAAAAAA";
const GRANT_ID: &str = "EHJvb3QtZ3JhbnQAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const SECRET: u64 = 0x472a;
const BOUND: Duration = Duration::from_secs(30);
const SHORT_TIMEOUT: Duration = Duration::from_millis(600);
const POLL_STEP: Duration = Duration::from_millis(15);

#[derive(Clone, Debug, Default)]
struct Vault {
    balance: u64,
    halted: bool,
}

#[bombay::actor(remote)]
impl Vault {
    const fn balance(&self) -> u64 {
        self.balance
    }

    #[bombay(permission = "send")]
    fn deposit(&mut self, amount: u64) -> u64 {
        self.balance = self.balance.saturating_add(amount);
        self.balance
    }

    #[bombay(permission = "stop")]
    const fn halt(&mut self) -> u64 {
        self.halted = true;
        self.balance
    }

    #[bombay(permission = "administer")]
    const fn reset(&mut self, value: u64) -> u64 {
        self.balance = value;
        self.halted = false;
        self.balance
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum GatewayPolicy {
    AllowAll,
    RefuseForwarding,
}

#[derive(Clone, Debug)]
struct ObservedInbound {
    caller_principal: PrincipalAid,
    grant_issuer: PrincipalAid,
    authority_revision: u64,
    permission: OperationPermission,
    forwarding: Option<ForwardingProvenance>,
}

/// Real `Identity::verify` + `Identity::authorize` (`DelegationChain::authorize` + `HostingGrant` +
/// `ForwardingProvenance`) test provider built on `SimulatedMeshIdentity`.
struct DelegatedPort {
    inner: SimulatedMeshIdentity,
    issuer: PrincipalAid,
    revision: u64,
    grants: BTreeSet<(PrincipalAid, OperationPermission)>,
    verified_claims: Arc<Mutex<Vec<Arc<EvidenceClaims>>>>,
}

impl DelegatedPort {
    fn delegation_for(&self, binding: &RequestBinding) -> DelegationChain {
        let mut scopes = BTreeSet::new();
        for &(ref subject, permission) in &self.grants {
            if subject == &binding.caller.principal {
                for (method, method_perm) in [
                    ("balance", OperationPermission::Send),
                    ("deposit", OperationPermission::Send),
                    ("halt", OperationPermission::Stop),
                    ("reset", OperationPermission::Administer),
                ] {
                    if method_perm == permission {
                        scopes.insert(RequestScope {
                            tenant: binding.scope.tenant.clone(),
                            actor: binding.scope.actor.clone(),
                            protocol: ProtocolName::try_from(Box::<str>::from("Vault"))
                                .expect("valid protocol"),
                            operation: Operation {
                                name: OperationName::try_from(Box::<str>::from(method))
                                    .expect("valid method"),
                                permission,
                            },
                        });
                    }
                }
            }
        }
        if scopes.is_empty() {
            scopes.insert(RequestScope {
                tenant: binding.scope.tenant.clone(),
                actor: ScopedActorId {
                    controller: binding.scope.actor.controller.clone(),
                    name: binding.scope.actor.name.clone(),
                },
                protocol: ProtocolName::try_from(Box::<str>::from("Unrelated"))
                    .expect("valid protocol"),
                operation: Operation {
                    name: OperationName::try_from(Box::<str>::from("none")).expect("valid method"),
                    permission: OperationPermission::Send,
                },
            });
        }
        let grant = DelegationGrant {
            id: GRANT_ID.parse::<GrantId>().expect("valid grant ID"),
            deployment: binding.deployment.clone(),
            parent: GrantParent::Root,
            issuer: self.issuer.clone(),
            subject: binding.caller.principal.clone(),
            issuer_revision: self.revision,
            expires_at: AuthorityTime(u64::MAX),
            scopes,
        };
        DelegationChain::new(
            vec![grant],
            DelegationLimits {
                depth: NonZeroUsize::MIN,
                scopes_per_grant: NonZeroUsize::new(8).expect("positive limit"),
            },
        )
        .expect("valid test delegation chain")
    }
}

impl IdentityPort for DelegatedPort {
    type Error = SimulatedProofError;

    fn assurance(&self) -> IdentityAssurance {
        self.inner.assurance()
    }

    fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> impl Future<Output = Result<Arc<EvidenceClaims>, VerificationFailure<SimulatedProofError>>> + 'a
    {
        let verified = self.inner.verify(input);
        let is_inbound = matches!(input.context, VerificationContext::InboundRequest { .. });
        let parsed_binding = if is_inbound {
            request_binding(input.protected).ok()
        } else {
            None
        };
        async move {
            let claims = verified.await?;
            let result = if is_inbound {
                let Some(binding) = parsed_binding else {
                    return Err(VerificationFailure::Invalid(InvalidEvidence::Proof(None)));
                };
                let chain = self.delegation_for(&binding);
                Arc::new(EvidenceClaims {
                    binding,
                    epoch: VerificationEpoch(0),
                    expires_at: AuthorityTime(u64::MAX),
                    proof: ProofEvidence::Request(chain),
                })
            } else {
                claims
            };
            self.verified_claims
                .lock()
                .expect("verified claims lock")
                .push(Arc::clone(&result));
            Ok(result)
        }
    }

    fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> impl Future<Output = Result<Box<[u8]>, SimulatedProofError>> + 'a {
        self.inner.protect(input)
    }
}

struct DynamicVaultPolicy {
    issuer: PrincipalAid,
    revision: u64,
}

impl AuthorizationPolicy for DynamicVaultPolicy {
    type Error = Infallible;
    type Guard<'a> = Box<AuthoritySnapshot>;

    fn current<'a>(
        &'a self,
        request: &RequestBinding,
    ) -> Result<Self::Guard<'a>, AuthorizationRefusal<Infallible>> {
        let mut scopes = BTreeSet::new();
        for (method, permission) in [
            ("balance", OperationPermission::Send),
            ("deposit", OperationPermission::Send),
            ("halt", OperationPermission::Stop),
            ("reset", OperationPermission::Administer),
        ] {
            scopes.insert(RequestScope {
                tenant: request.scope.tenant.clone(),
                actor: request.scope.actor.clone(),
                protocol: ProtocolName::try_from(Box::<str>::from("Vault"))
                    .expect("valid protocol"),
                operation: Operation {
                    name: OperationName::try_from(Box::<str>::from(method)).expect("valid method"),
                    permission,
                },
            });
        }
        Ok(Box::new(AuthoritySnapshot {
            epoch: VerificationEpoch(0),
            now: AuthorityTime(1),
            caller: CallerAuthority::Current,
            hosting: HostingGrant {
                deployment: request.deployment.clone(),
                target: HostedActor {
                    actor: request.scope.actor.clone(),
                    placement: request.target.clone(),
                },
                controller_revision: 0,
                expires_at: AuthorityTime(u64::MAX),
            },
            root: DelegationRoot {
                deployment: request.deployment.clone(),
                issuer: self.issuer.clone(),
                expires_at: AuthorityTime(u64::MAX),
                depth: DelegationDepth::Exactly(NonZeroUsize::MIN),
                scopes,
            },
            issuers: BTreeMap::from([
                (
                    self.issuer.clone(),
                    IssuerAuthority::Active {
                        revision: self.revision,
                    },
                ),
                (
                    request.scope.actor.controller.clone(),
                    IssuerAuthority::Active { revision: 0 },
                ),
            ]),
            local_delegation: None,
        }))
    }
}

/// Real `Identity::verify` + `Identity::authorize` mesh identity enforcing the exact
/// `DelegationChain` carried in `claims.proof`.
struct DelegatedIdentity {
    inner: SimulatedMeshIdentity,
    issuer: PrincipalAid,
    revision: u64,
    identity: Identity<DelegatedPort, DynamicVaultPolicy>,
    verified_claims: Arc<Mutex<Vec<Arc<EvidenceClaims>>>>,
    receipts: Mutex<Vec<VerifiedEvidence>>,
    policy: GatewayPolicy,
    forwarding_refusals: Arc<AtomicUsize>,
    observed: Arc<Mutex<Vec<ObservedInbound>>>,
}

impl DelegatedIdentity {
    fn new(
        node: &str,
        network: Network,
        grants: BTreeSet<(PrincipalAid, OperationPermission)>,
    ) -> Self {
        let issuer = principal(ROOT_ISSUER_AID);
        let revision = 7;
        let verified_claims = Arc::new(Mutex::new(Vec::new()));
        let port = DelegatedPort {
            inner: SimulatedMeshIdentity::new(
                aid(node),
                deployment(),
                Network::peer(None, None, deployment_roots()),
                SECRET,
            ),
            issuer: issuer.clone(),
            revision,
            grants,
            verified_claims: Arc::clone(&verified_claims),
        };
        let identity = Identity::new(
            DeploymentMode::ExplicitTest,
            deployment(),
            port,
            DynamicVaultPolicy {
                issuer: issuer.clone(),
                revision,
            },
        )
        .expect("explicit test identity constructs");
        Self {
            inner: SimulatedMeshIdentity::new(aid(node), deployment(), network, SECRET),
            issuer,
            revision,
            identity,
            verified_claims,
            receipts: Mutex::new(Vec::new()),
            policy: GatewayPolicy::AllowAll,
            forwarding_refusals: Arc::new(AtomicUsize::new(0)),
            observed: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn with_observed(mut self, observed: Arc<Mutex<Vec<ObservedInbound>>>) -> Self {
        self.observed = observed;
        self
    }

    fn with_policy(mut self, policy: GatewayPolicy, refusals: Arc<AtomicUsize>) -> Self {
        self.policy = policy;
        self.forwarding_refusals = refusals;
        self
    }
}

impl MeshIdentity for DelegatedIdentity {
    type Error = SimulatedProofError;

    fn node_aid(&self) -> &NodeAid {
        self.inner.node_aid()
    }

    fn grant_issuer(&self, _target: &NodeAid) -> PrincipalAid {
        self.issuer.clone()
    }

    fn authority_revision(&self, _target: &NodeAid) -> u64 {
        self.revision
    }

    fn deployment(&self) -> &DeploymentId {
        self.inner.deployment()
    }

    fn tenant(&self) -> &TenantId {
        self.inner.tenant()
    }

    fn network(&self) -> &Network {
        self.inner.network()
    }

    fn assurance(&self) -> IdentityAssurance {
        self.inner.assurance()
    }

    fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> impl Future<Output = Result<Box<[u8]>, SimulatedProofError>> + Send + 'a {
        self.inner.protect(input)
    }

    async fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> Result<Arc<EvidenceClaims>, VerificationFailure<SimulatedProofError>> {
        let evidence = self.identity.verify(input).await?;
        let claims = {
            let mut claims_list = self.verified_claims.lock().expect("verified claims lock");
            let position = claims_list
                .iter()
                .rposition(|candidate| {
                    &candidate.binding == evidence.binding()
                        && matches!(
                            (&candidate.proof, evidence.proof()),
                            (ProofEvidence::Request(_), ProofEvidence::Request(_))
                                | (ProofEvidence::Forward, ProofEvidence::Forward)
                                | (ProofEvidence::Reply, ProofEvidence::Reply)
                                | (ProofEvidence::Denial, ProofEvidence::Denial)
                        )
                })
                .ok_or(VerificationFailure::Invalid(InvalidEvidence::Proof(None)))?;
            claims_list.remove(position)
        };
        if matches!(evidence.proof(), ProofEvidence::Request(_)) {
            let mut receipts = self.receipts.lock().expect("receipts lock");
            receipts.push(evidence);
        }
        Ok(claims)
    }

    fn authorize_inbound(
        &self,
        claims: &EvidenceClaims,
        request: &RequestBinding,
    ) -> Result<(), AuthorizationDenial> {
        let receipt = {
            let mut receipts = self.receipts.lock().expect("receipts lock");
            let position = receipts
                .iter()
                .rposition(|evidence| evidence.binding() == request)
                .ok_or(AuthorizationDenial::Forbidden)?;
            receipts.remove(position)
        };
        if receipt.binding() != &claims.binding {
            return Err(AuthorizationDenial::Forbidden);
        }
        self.identity
            .authorize(
                &receipt,
                ProofBinding {
                    purpose: ProofPurpose::Request,
                    request,
                },
            )
            .map_err(|_refusal| AuthorizationDenial::Forbidden)?;
        let mut observed = self.observed.lock().expect("observed lock");
        observed.push(ObservedInbound {
            caller_principal: request.caller.principal.clone(),
            grant_issuer: request.grant_issuer.clone(),
            authority_revision: request.authority_revision,
            permission: request.scope.operation.permission,
            forwarding: request.forwarding.clone(),
        });
        Ok(())
    }

    fn authorize_forwarding(
        &self,
        _claims: &EvidenceClaims,
        _request: &RequestBinding,
    ) -> Result<(), ForwardingRefusal> {
        match self.policy {
            GatewayPolicy::AllowAll => Ok(()),
            GatewayPolicy::RefuseForwarding => {
                self.forwarding_refusals.fetch_add(1, Ordering::Release);
                Err(ForwardingRefusal::PolicyDenied)
            }
        }
    }
}

fn aid(qb64: &str) -> NodeAid {
    qb64.parse().expect("valid test node AID")
}

fn principal(qb64: &str) -> PrincipalAid {
    qb64.parse().expect("valid test principal AID")
}

fn deployment() -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from("remote-forwarding")).expect("valid deployment")
}

fn free_address() -> String {
    let listener = reserve_listener();
    let port = listener.local_addr().expect("bound port").port();
    drop(listener);
    format!("localhost:{port}")
}

fn default_grants() -> BTreeSet<(PrincipalAid, OperationPermission)> {
    BTreeSet::from([
        // Caller holds ONLY Send (must NOT inherit Gateway's Stop/Administer!).
        (principal(CALLER_AID), OperationPermission::Send),
        // Gateway holds full Send + Stop + Administer to prove zero authority leakage.
        (principal(GATEWAY_AID), OperationPermission::Send),
        (principal(GATEWAY_AID), OperationPermission::Stop),
        (principal(GATEWAY_AID), OperationPermission::Administer),
        // Admin caller holds Send + Stop + Administer.
        (principal(ADMIN_AID), OperationPermission::Send),
        (principal(ADMIN_AID), OperationPermission::Stop),
        (principal(ADMIN_AID), OperationPermission::Administer),
    ])
}

async fn await_vault_ready(vault: &RemoteRef<Vault, DelegatedIdentity>) {
    let probe = vault.clone().with_timeout(SHORT_TIMEOUT);
    loop {
        match probe.balance().await {
            Ok(_) => return,
            Err(
                RemoteCallError::Refused(RemoteRefusal::Unreachable)
                | RemoteCallError::Uncertain(RemoteUncertainty::NoReply),
            ) => sleep(POLL_STEP).await,
            other => panic!("unexpected readiness probe result: {other:?}"),
        }
    }
}

type TargetApp = RunningApp<
    (bombay::remote::Exposed<Vault>, ()),
    (),
    bombay::remote::ConfiguredIdentity<DelegatedIdentity>,
>;
type PeerApp = RunningApp<(), (), bombay::remote::ConfiguredIdentity<DelegatedIdentity>>;

async fn start_target(
    node: &str,
    listen_addr: String,
    grants: BTreeSet<(PrincipalAid, OperationPermission)>,
    observed: Arc<Mutex<Vec<ObservedInbound>>>,
) -> TargetApp {
    App::new()
        .test_identity(
            DelegatedIdentity::new(
                node,
                Network::peer(
                    Some(endpoints(&Holder::Recipient, vec![listen_addr])),
                    None,
                    deployment_roots(),
                ),
                grants,
            )
            .with_observed(observed),
        )
        .actor(Vault::default().expose())
        .start()
        .await
        .expect("target starts")
}

async fn start_caller(
    node: &str,
    connect_addr: String,
    grants: BTreeSet<(PrincipalAid, OperationPermission)>,
) -> PeerApp {
    App::new()
        .test_identity(DelegatedIdentity::new(
            node,
            Network::peer(
                None,
                Some(endpoints(&Holder::Caller, vec![connect_addr])),
                deployment_roots(),
            ),
            grants,
        ))
        .start()
        .await
        .expect("caller starts")
}

async fn start_gateway(
    listen_addr: String,
    connect_addrs: Vec<String>,
    grants: BTreeSet<(PrincipalAid, OperationPermission)>,
    config: Option<ForwardingConfig>,
    policy: GatewayPolicy,
    refusals: Arc<AtomicUsize>,
) -> PeerApp {
    let identity = DelegatedIdentity::new(
        GATEWAY_AID,
        Network::peer(
            Some(endpoints(&Holder::Router, vec![listen_addr])),
            Some(endpoints(&Holder::Caller, connect_addrs)),
            deployment_roots(),
        ),
        grants,
    )
    .with_policy(policy, refusals);
    let app = App::new().test_identity(identity);
    match config {
        Some(cfg) => app.with_forwarding(cfg).start().await,
        None => app.start().await,
    }
    .expect("gateway starts")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn direct_call_and_disabled_gateway_are_unreachable_without_direct_link() {
    timeout(BOUND, async {
        let grants = default_grants();
        let target_addr = free_address();
        let gw_addr = free_address();

        let target = start_target(
            TARGET_AID,
            target_addr.clone(),
            grants.clone(),
            Arc::new(Mutex::new(Vec::new())),
        )
        .await;
        let non_gateway = start_gateway(
            gw_addr.clone(),
            vec![target_addr],
            grants.clone(),
            None,
            GatewayPolicy::AllowAll,
            Arc::new(AtomicUsize::new(0)),
        )
        .await;
        let caller = start_caller(CALLER_AID, gw_addr, grants).await;

        let direct_err = caller
            .remote::<Vault>(aid(TARGET_AID))
            .with_timeout(SHORT_TIMEOUT)
            .balance()
            .await;
        assert!(
            matches!(
                direct_err,
                Err(RemoteCallError::Refused(RemoteRefusal::Unreachable))
            ),
            "direct C -> T must be unreachable: {direct_err:?}"
        );

        let disabled_gw_err = caller
            .remote::<Vault>(aid(TARGET_AID))
            .via(aid(GATEWAY_AID))
            .with_timeout(SHORT_TIMEOUT)
            .balance()
            .await;
        assert!(
            matches!(
                disabled_gw_err,
                Err(RemoteCallError::Refused(RemoteRefusal::Unreachable))
            ),
            "non-gateway peer must not expose forwarding routes: {disabled_gw_err:?}"
        );

        caller.shutdown().await.expect("caller retires");
        non_gateway.shutdown().await.expect("non-gateway retires");
        target.shutdown().await.expect("target retires");
    })
    .await
    .expect("physical isolation test finishes in bound");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn three_node_mtls_forwarding_enforces_caller_delegation_and_permissions() {
    timeout(BOUND, async {
        let grants = default_grants();
        let target_addr = free_address();
        let gw_addr = free_address();
        let observed = Arc::new(Mutex::new(Vec::new()));

        let target = start_target(
            TARGET_AID,
            target_addr.clone(),
            grants.clone(),
            Arc::clone(&observed),
        )
        .await;
        let gateway = App::new()
            .test_identity(DelegatedIdentity::new(
                GATEWAY_AID,
                Network::peer(
                    Some(endpoints(&Holder::Router, vec![gw_addr.clone()])),
                    Some(endpoints(&Holder::Caller, vec![target_addr])),
                    deployment_roots(),
                ),
                grants.clone(),
            ))
            .enable_forwarding()
            .start()
            .await
            .expect("gateway starts");
        let caller = start_caller(CALLER_AID, gw_addr.clone(), grants.clone()).await;
        let admin = start_caller(ADMIN_AID, gw_addr, grants).await;

        let caller_vault = caller
            .remote::<Vault>(aid(TARGET_AID))
            .via(aid(GATEWAY_AID));
        let admin_vault = admin.remote::<Vault>(aid(TARGET_AID)).via(aid(GATEWAY_AID));
        await_vault_ready(&caller_vault).await;
        await_vault_ready(&admin_vault).await;

        let after_deposit = caller_vault
            .deposit(5)
            .await
            .expect("forwarded Send succeeds");
        assert_eq!(after_deposit, 5);
        {
            let records = observed.lock().expect("observed lock");
            let last = records.last().expect("recorded deposit");
            assert_eq!(last.caller_principal, principal(CALLER_AID));
            assert_eq!(last.grant_issuer, principal(ROOT_ISSUER_AID));
            assert_eq!(last.authority_revision, 7);
            assert_eq!(last.permission, OperationPermission::Send);
            let provenance = last
                .forwarding
                .as_ref()
                .expect("forwarding provenance present");
            assert_eq!(provenance.first_hop().gateway, aid(GATEWAY_AID));
        }

        // Gateway holds Stop + Administer, but Caller only holds Send -> Target denies via DelegationChain::authorize.
        let denied_stop = caller_vault.halt().await;
        assert!(
            matches!(
                denied_stop,
                Err(RemoteCallError::Denied(AuthorizationDenial::Forbidden))
            ),
            "caller must not inherit gateway Stop authority: {denied_stop:?}"
        );
        let denied_admin = caller_vault.reset(99).await;
        assert!(
            matches!(
                denied_admin,
                Err(RemoteCallError::Denied(AuthorizationDenial::Forbidden))
            ),
            "caller must not inherit gateway Administer authority: {denied_admin:?}"
        );
        assert_eq!(
            target
                .actor::<Vault, _>()
                .balance()
                .await
                .expect("local balance"),
            5
        );

        let halted = admin_vault.halt().await.expect("admin Stop succeeds");
        assert_eq!(halted, 5);
        let reset = admin_vault
            .reset(42)
            .await
            .expect("admin Administer succeeds");
        assert_eq!(reset, 42);
        assert_eq!(
            target
                .actor::<Vault, _>()
                .balance()
                .await
                .expect("local balance"),
            42
        );

        caller.shutdown().await.expect("caller retires");
        admin.shutdown().await.expect("admin retires");
        gateway.shutdown().await.expect("gateway retires");
        target.shutdown().await.expect("target retires");
    })
    .await
    .expect("three-node delegation test finishes in bound");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gateway_policy_refusal_drops_unanswered_never_fabricating_denial() {
    timeout(BOUND, async {
        let grants = default_grants();
        let target_addr = free_address();
        let gw_addr = free_address();
        let refusals = Arc::new(AtomicUsize::new(0));

        let target = start_target(
            TARGET_AID,
            target_addr.clone(),
            grants.clone(),
            Arc::new(Mutex::new(Vec::new())),
        )
        .await;
        let policy_gw = start_gateway(
            gw_addr.clone(),
            vec![target_addr],
            grants.clone(),
            Some(
                ForwardingConfig::new(Duration::from_secs(2), Duration::from_secs(2))
                    .expect("valid forwarding config"),
            ),
            GatewayPolicy::RefuseForwarding,
            Arc::clone(&refusals),
        )
        .await;
        let caller = start_caller(CALLER_AID, gw_addr, grants).await;
        let vault = caller
            .remote::<Vault>(aid(TARGET_AID))
            .via(aid(GATEWAY_AID))
            .with_timeout(SHORT_TIMEOUT);

        // Retry while gateway discovery/forward queryables finish propagating over mTLS,
        // then prove the request actually reached authorize_forwarding and dropped unanswered.
        let blocked = loop {
            match vault.deposit(10).await {
                Err(RemoteCallError::Refused(RemoteRefusal::Unreachable)) => {
                    sleep(POLL_STEP).await;
                }
                Err(RemoteCallError::Uncertain(RemoteUncertainty::NoReply))
                    if refusals.load(Ordering::Acquire) == 0 =>
                {
                    sleep(POLL_STEP).await;
                }
                outcome => break outcome,
            }
        };
        assert!(
            matches!(
                blocked,
                Err(RemoteCallError::Uncertain(RemoteUncertainty::NoReply))
            ),
            "gateway policy refusal must drop unanswered, never fabricate Denied: {blocked:?}"
        );
        assert!(
            refusals.load(Ordering::Acquire) >= 1,
            "forwarded request must have reached authorize_forwarding"
        );
        let balance = target
            .actor::<Vault, _>()
            .balance()
            .await
            .expect("local balance");
        assert_eq!(balance, 0);

        caller.shutdown().await.expect("caller retires");
        policy_gw.shutdown().await.expect("policy gateway retires");
        target.shutdown().await.expect("target retires");
    })
    .await
    .expect("gateway policy test finishes in bound");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_hop_gateway_routes_same_sequence_to_distinct_targets_and_recovers_after_restart() {
    timeout(BOUND, async {
        let grants = default_grants();
        let t1_addr = free_address();
        let t2_addr = free_address();
        let gw_addr = free_address();

        let target_one = start_target(
            TARGET_AID,
            t1_addr.clone(),
            grants.clone(),
            Arc::new(Mutex::new(Vec::new())),
        )
        .await;
        let target_two = start_target(
            TARGET_TWO_AID,
            t2_addr.clone(),
            grants.clone(),
            Arc::new(Mutex::new(Vec::new())),
        )
        .await;
        let gateway = start_gateway(
            gw_addr.clone(),
            vec![t1_addr.clone(), t2_addr],
            grants.clone(),
            Some(ForwardingConfig::standard()),
            GatewayPolicy::AllowAll,
            Arc::new(AtomicUsize::new(0)),
        )
        .await;
        let caller = start_caller(CALLER_AID, gw_addr, grants.clone()).await;

        // C -> G -> T1 (seq=0) and C -> G -> T2 (seq=0) both succeed without GatewayReplayGuard collision.
        let ref_one = caller
            .remote::<Vault>(aid(TARGET_AID))
            .via(aid(GATEWAY_AID));
        let ref_two = caller
            .remote::<Vault>(aid(TARGET_TWO_AID))
            .via(aid(GATEWAY_AID));
        await_vault_ready(&ref_one).await;
        await_vault_ready(&ref_two).await;

        let t1_balance = ref_one.deposit(11).await.expect("T1 deposit");
        let t2_balance = ref_two.deposit(22).await.expect("T2 deposit");
        assert_eq!(t1_balance, 11);
        assert_eq!(t2_balance, 22);

        // Shut down target_one -> next call ends Uncertain and clears cached route runtimes.
        target_one.shutdown().await.expect("target one retires");
        let lost = ref_one.clone().with_timeout(SHORT_TIMEOUT).deposit(1).await;
        assert!(
            matches!(
                lost,
                Err(RemoteCallError::Uncertain(RemoteUncertainty::NoReply))
            ),
            "stopped target leaves forwarded call uncertain: {lost:?}"
        );

        // Restart target_one on the same address with a fresh runtime -> ref_one rediscovers and succeeds.
        let target_one_restarted = start_target(
            TARGET_AID,
            t1_addr,
            grants,
            Arc::new(Mutex::new(Vec::new())),
        )
        .await;

        await_vault_ready(&ref_one).await;
        let recovered_balance = ref_one.deposit(7).await.expect("rediscovered T1 deposit");
        assert_eq!(recovered_balance, 7);

        caller.shutdown().await.expect("caller retires");
        gateway.shutdown().await.expect("gateway retires");
        target_one_restarted
            .shutdown()
            .await
            .expect("restarted target one retires");
        target_two.shutdown().await.expect("target two retires");
    })
    .await
    .expect("multi-target and restart recovery test finishes in bound");
}
