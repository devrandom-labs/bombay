//! Deployment namespace and stream-key partitioning for hosted Mnesis aggregates.

use std::sync::Arc;

use mnesis_store::{Store, StreamKey};

use crate::entity::EntityId;
use crate::ports::identity::{DeploymentId, PrincipalAid, ProtocolName, TenantId};

use super::fault_escalation::{StoreFaultEscalation, StoreFaultMonitor};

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
}

/// One configured event store, shared by every aggregate hosted on it.
pub(crate) struct FamilyPort<Backend, Codec> {
    pub(crate) store: Store<Backend>,
    pub(crate) codec: Arc<Codec>,
    pub(crate) streams: Streams,
    pub(crate) fault_monitor: Arc<StoreFaultMonitor>,
}

impl<Backend, Codec> FamilyPort<Backend, Codec> {
    pub(crate) fn new(
        store: Store<Backend>,
        codec: Codec,
        streams: Streams,
        escalation: StoreFaultEscalation,
    ) -> Self {
        Self {
            store,
            codec: Arc::new(codec),
            streams,
            fault_monitor: Arc::new(StoreFaultMonitor::new(escalation)),
        }
    }
}

/// How a configured store selects each Entity's native stream key.
pub(crate) enum Streams {
    Dedicated,
    Shared(Namespace),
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
}

impl StreamAddressing {
    /// The native stream key of the entity whose canonical ID is `entity_id`.
    pub(crate) fn stream_key_for_entity_id(&self, entity_id: &[u8]) -> StreamKey {
        match self {
            Self::Dedicated => StreamKey::from_slice(entity_id),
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
            Self::Dedicated => entity_id.starts_with(RESERVED_KEY_PREFIX),
            Self::DedicatedFamily(_) | Self::Namespaced(_) => false,
        }
    }

    /// The entity ID `stream` carries, or `None` when the stream belongs to
    /// another partition of the store.
    pub(crate) fn entity_id_of<'key>(&self, stream: &'key StreamKey) -> Option<&'key [u8]> {
        let bytes = stream.as_bytes();
        let entity_id = match self {
            Self::Dedicated => (!bytes.starts_with(RESERVED_KEY_PREFIX)).then_some(bytes),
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
