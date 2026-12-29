//! Deployment namespace and stream-key partitioning for hosted Mnesis aggregates.

use core::convert::Infallible;
use core::marker::PhantomData;
use core::str;

use std::sync::Arc;

use mnesis_store::{Store, StreamKey};

use crate::entity::EntityId;
use crate::ports::identity::{
    ActorName, DeploymentId, IdentityNameError, PrincipalAid, ProtocolName, ScopedActorId, TenantId,
};

use super::DurabilityMode;
use super::fault_escalation::{StoreFaultEscalation, StoreFaultMonitor};
use super::migration::NoMigration;
use super::placement::PlacementScope;

const NAMESPACED_STREAM_PREFIX: &[u8] = b"bombay/durable/stream/v1\0";
const FAMILY_STREAM_PREFIX: &[u8] = b"bombay/durable/family/v1\0";
/// Every key this crate frames itself starts with it.
const RESERVED_KEY_PREFIX: &[u8] = b"bombay/durable/";

/// Split one `len_be8 || component` frame off `cursor`.
fn split_component(cursor: &[u8]) -> Option<(&[u8], &[u8])> {
    let (length, rest) = cursor.split_first_chunk::<8>()?;
    rest.split_at_checked(usize::try_from(u64::from_be_bytes(*length)).ok()?)
}

/// Trusted deployment configuration shared by issuance, receipt lookup and the writer.
/// Each family uses its own protocol name within the deployment, tenant and controller.
/// The aggregate ID's `AsRef<[u8]>` must be its stable, injective canonical representation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Namespace {
    deployment: DeploymentId,
    tenant: TenantId,
    family: ProtocolName,
    controller: PrincipalAid,
}

impl Namespace {
    #[must_use]
    pub const fn new(
        deployment: DeploymentId,
        tenant: TenantId,
        family: ProtocolName,
        controller: PrincipalAid,
    ) -> Self {
        Self {
            deployment,
            tenant,
            family,
            controller,
        }
    }

    /// Copy this namespace with `family` as its aggregate family name.
    #[must_use]
    pub fn with_family(&self, family: ProtocolName) -> Self {
        Self {
            deployment: self.deployment.clone(),
            tenant: self.tenant.clone(),
            family,
            controller: self.controller.clone(),
        }
    }

    /// Borrow the deployment identifier of this namespace.
    #[must_use]
    pub const fn deployment(&self) -> &DeploymentId {
        &self.deployment
    }

    /// Borrow the aggregate family protocol name of this namespace.
    #[must_use]
    pub const fn family(&self) -> &ProtocolName {
        &self.family
    }

    /// Select the native stream key used by this port, including for migrations and backups.
    #[must_use]
    pub fn stream<Id: AsRef<[u8]>>(&self, id: &EntityId<Id>) -> StreamKey {
        self.stream_bytes(id.get().as_ref())
    }

    pub(crate) fn stream_bytes(&self, entity_id: &[u8]) -> StreamKey {
        let controller = self.controller.to_qb64();
        let mut key = NAMESPACED_STREAM_PREFIX.to_vec();
        for component in [
            self.deployment.as_str(),
            self.tenant.as_str(),
            self.family.as_str(),
            &controller,
        ] {
            key.extend_from_slice(&(component.len() as u64).to_be_bytes());
            key.extend_from_slice(component.as_bytes());
        }
        key.extend_from_slice(entity_id);
        StreamKey::from_bytes(key)
    }

    /// Whether `stream_key` belongs to this deployment, tenant and controller,
    /// whatever its aggregate family.
    ///
    /// A key that is not namespace-framed, or that names no entity, never matches.
    #[must_use]
    pub fn matches_store_scope(&self, stream_key: &[u8]) -> bool {
        self.entity_id_in(stream_key, None).is_some()
    }

    /// The entity ID behind this namespace's frames; `None` for `family` accepts every family.
    fn entity_id_in<'key>(
        &self,
        stream_key: &'key [u8],
        family: Option<&ProtocolName>,
    ) -> Option<&'key [u8]> {
        let controller = self.controller.to_qb64();
        let mut cursor = stream_key.strip_prefix(NAMESPACED_STREAM_PREFIX)?;
        for expected in [
            Some(self.deployment.as_str()),
            Some(self.tenant.as_str()),
            family.map(ProtocolName::as_str),
            Some(controller.as_str()),
        ] {
            let (component, rest) = split_component(cursor)?;
            if expected.is_some_and(|name| name.as_bytes() != component) {
                return None;
            }
            cursor = rest;
        }
        (!cursor.is_empty()).then_some(cursor)
    }

    /// Select the exact placement row for this family's entity.
    ///
    /// # Errors
    /// Assigned IDs must be UTF-8 and fit the family's scoped actor name.
    pub fn placement<Id: AsRef<[u8]>>(
        &self,
        id: &EntityId<Id>,
    ) -> Result<PlacementScope, ScopeError> {
        self.textual_placement(id)
    }

    pub(super) fn textual_placement<Id: AsRef<[u8]>, ProviderError>(
        &self,
        id: &EntityId<Id>,
    ) -> Result<PlacementScope, ScopeError<ProviderError>> {
        let id = str::from_utf8(id.get().as_ref()).map_err(ScopeError::Utf8)?;
        let family = self.family.as_str();
        let name = format!("{}:{family}:{id}", family.len());
        let name = ActorName::try_from(name.into_boxed_str()).map_err(ScopeError::Actor)?;
        Ok(PlacementScope {
            deployment: self.deployment.clone(),
            tenant: self.tenant.clone(),
            actor: ScopedActorId {
                controller: self.controller.clone(),
                name,
            },
        })
    }

    pub(super) fn mapped<ProviderError>(
        &self,
        actor: ScopedActorId,
    ) -> Result<PlacementScope, ScopeError<ProviderError>> {
        if actor.controller != self.controller {
            return Err(ScopeError::Controller {
                expected: Box::new(self.controller.clone()),
                observed: Box::new(actor.controller),
            });
        }
        Ok(PlacementScope {
            deployment: self.deployment.clone(),
            tenant: self.tenant.clone(),
            actor,
        })
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ScopeError<ProviderError = Infallible> {
    #[error("the canonical ID starts with the key prefix the store reserves for framed streams")]
    Reserved,
    #[error("the canonical ID is not a textual placement name")]
    Utf8(#[source] str::Utf8Error),
    #[error("the selected placement actor name is invalid")]
    Actor(IdentityNameError),
    #[error("the store has no configured placement scope")]
    Unscoped,
    #[error("the owner has no placement mapping for this ID")]
    Unmapped,
    #[error("the mapped actor belongs to another controller")]
    Controller {
        expected: Box<PrincipalAid>,
        observed: Box<PrincipalAid>,
    },
    #[error("the placement owner refused to resolve the ID")]
    PlacementMap(#[source] ProviderError),
}

/// How a configured assigned family selects its native stream key.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AssignedKeys {
    /// The store is shared and uses the namespace's framed keys.
    Shared,
    /// Canonical IDs are existing injective keys in this scope's storage.
    Existing,
}

/// The writer authority and stable key format of an assigned store.
pub(crate) struct Assigned<Authority> {
    pub(super) authority: Authority,
    pub(super) keys: AssignedKeys,
}

impl<Authority> Assigned<Authority> {
    /// Select the authority owner and stable native key format for this store.
    pub(crate) const fn new(authority: Authority, keys: AssignedKeys) -> Self {
        Self { authority, keys }
    }
}

/// One configured event store, shared by every aggregate hosted on it.
pub(crate) struct FamilyPort<Backend, Codec, Authority, Mig = NoMigration> {
    pub(crate) store: Store<Backend>,
    pub(crate) codec: Arc<Codec>,
    pub(crate) streams: Streams<Authority>,
    pub(crate) fault_monitor: Arc<StoreFaultMonitor>,
    pub(crate) migration: PhantomData<fn() -> Mig>,
}

impl<Backend, Codec, Authority, Mig> FamilyPort<Backend, Codec, Authority, Mig> {
    pub(crate) fn new(
        store: Store<Backend>,
        codec: Codec,
        streams: Streams<Authority>,
        escalation: StoreFaultEscalation,
    ) -> Self {
        Self {
            store,
            codec: Arc::new(codec),
            streams,
            fault_monitor: Arc::new(StoreFaultMonitor::new(escalation)),
            migration: PhantomData,
        }
    }
}

/// How a configured store selects each Entity's native stream key.
pub(crate) enum Streams<Authority> {
    Dedicated,
    Shared {
        namespace: Namespace,
        mode: DurabilityMode<Assigned<Authority>>,
    },
}

/// How one hosted aggregate partitions keys inside its configured event store.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum StreamScope {
    Dedicated,
    DedicatedFamily(ProtocolName),
    Namespaced(Namespace),
}

/// How a hosted aggregate maps its entity IDs onto native stream keys.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum StreamAddressing {
    /// One aggregate on a dedicated store: the key is the entity ID.
    Dedicated,
    /// A named family on a dedicated store: the key frames the family before the ID.
    DedicatedFamily(ProtocolName),
    /// A shared store: the key is [`Namespace::stream`].
    Namespaced(Namespace),
    /// An assigned store with [`AssignedKeys::Existing`]: the key is the entity ID.
    AssignedExisting,
}

impl StreamAddressing {
    /// The native stream key of the entity whose canonical ID is `entity_id`.
    pub(crate) fn stream_key_for_entity_id(&self, entity_id: &[u8]) -> StreamKey {
        match self {
            Self::Dedicated | Self::AssignedExisting => StreamKey::from_slice(entity_id),
            Self::DedicatedFamily(family) => {
                let family = family.as_str().as_bytes();
                let mut key = FAMILY_STREAM_PREFIX.to_vec();
                key.extend_from_slice(&(family.len() as u64).to_be_bytes());
                key.extend_from_slice(family);
                key.extend_from_slice(entity_id);
                StreamKey::from_bytes(key)
            }
            Self::Namespaced(namespace) => namespace.stream_bytes(entity_id),
        }
    }

    /// Whether `entity_id` would name a stream that another partition of the store frames.
    ///
    /// Only an unframed key can: every other one starts with its own prefix.
    pub(crate) fn reserves(&self, entity_id: &[u8]) -> bool {
        match self {
            Self::Dedicated | Self::AssignedExisting => entity_id.starts_with(RESERVED_KEY_PREFIX),
            Self::DedicatedFamily(_) | Self::Namespaced(_) => false,
        }
    }

    /// The entity ID `stream` carries, or `None` when the stream belongs to
    /// another partition of the store.
    pub(crate) fn entity_id_of<'key>(&self, stream: &'key StreamKey) -> Option<&'key [u8]> {
        let bytes = stream.as_bytes();
        let entity_id = match self {
            Self::Dedicated | Self::AssignedExisting => {
                (!bytes.starts_with(RESERVED_KEY_PREFIX)).then_some(bytes)
            }
            Self::DedicatedFamily(family) => {
                let (component, entity_id) =
                    split_component(bytes.strip_prefix(FAMILY_STREAM_PREFIX)?)?;
                (component == family.as_str().as_bytes()).then_some(entity_id)
            }
            Self::Namespaced(namespace) => namespace.entity_id_in(bytes, Some(namespace.family())),
        }?;
        (!entity_id.is_empty()).then_some(entity_id)
    }
}
