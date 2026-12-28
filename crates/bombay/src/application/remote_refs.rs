//! Typed references to actor protocols on peer nodes and the wire protocol
//! metadata they need, with `remote`.

use core::fmt;
use core::num::NonZeroU64;
use core::time::Duration;

use crate::ports::identity::{NodeAid, OperationPermission};
use crate::remote_adapter::{
    DuplicateResponderPolicy, ExpectedEpoch, FanOutCaller, FanOutReadOptions, MeshIdentity,
    MilestoneMode, OperationMutability, OperationPolicy, ReadConsolidation, RemoteCaller,
};

/// Wire protocol metadata and client projection callable over the mesh via [`RemoteRef`].
///
/// `#[bombay::actor(remote)]` implements this trait for every type and const
/// argument of a generic actor without requiring the bounds its methods need
/// to run, so a caller-only node addresses `app.remote::<Directory>(peer)`
/// for `struct Directory<S = ()>` with `Directory<()>`. Place server bounds on
/// the `impl<S: Store> Directory<S>` block, not on the struct.
pub trait RemoteProtocol {
    /// The protocol name peers address this actor by on a node.
    const PROTOCOL: &'static str;

    /// The non-zero wire schema version advertised for this actor protocol (`DISC-03`).
    const SCHEMA_VERSION: NonZeroU64 = NonZeroU64::MIN;

    /// The typed client [`RemoteRef`] names.
    type RemoteClient<Id: MeshIdentity>: From<RemoteCaller<Id>>
        + AsRef<RemoteCaller<Id>>
        + Clone
        + fmt::Debug
        + Send
        + Sync
        + 'static;

    /// The native operation permission required by `method`, or `None` when
    /// `method` is not exposed by this protocol.
    fn operation_permission(method: &str) -> Option<OperationPermission>;

    /// Whether `method` is strictly read-only or mutating (`QUERY-01`).
    ///
    /// Defaults fail-closed to [`OperationMutability::Mutating`] for every declared
    /// operation so manual implementations never accidentally expose mutating
    /// operations as read-only.
    #[must_use]
    fn operation_mutability(method: &str) -> Option<OperationMutability> {
        Self::operation_permission(method).map(|_permission| OperationMutability::Mutating)
    }
}

/// Read-only fan-out wire protocol projection callable via [`RemoteFanOutRef`] (`QUERY-01`).
///
/// Implemented automatically by `#[bombay::actor(remote)]`.
pub trait RemoteFanOutProtocol: RemoteProtocol {
    /// Typed fan-out client containing only `ReadOnly` methods.
    type RemoteFanOutClient<Id: MeshIdentity>: From<FanOutCaller<Id>>
        + AsRef<FanOutCaller<Id>>
        + Clone
        + fmt::Debug
        + Send
        + Sync
        + 'static;
}

/// Live typed authority over one actor protocol on one peer node: the actor's
/// generated remote client, whose methods mirror the actor's own and return
/// `Result<Output, RemoteCallError<_>>`.
///
/// Clones share the node's mesh and the target's discovered runtime. Options
/// such as a call timeout are the methods of [`RemoteCallOptions`].
pub type RemoteRef<A, Id> = <A as RemoteProtocol>::RemoteClient<Id>;

/// Options of a remote client, each returning the client with one changed.
///
/// `#[bombay::actor(remote)]` also gives each generated client these methods
/// directly, so only code generic over the client imports this trait.
pub trait RemoteCallOptions<Id: MeshIdentity>:
    From<RemoteCaller<Id>> + AsRef<RemoteCaller<Id>> + Sized
{
    /// This client with every call waiting at most `timeout` for its reply.
    ///
    /// An expired wait leaves the call uncertain, never refused.
    #[must_use]
    fn with_timeout(self, timeout: Duration) -> Self {
        Self::from(self.as_ref().clone().with_timeout(timeout))
    }

    /// Require `schema_version` when validating the peer's discovery advertisement (`DISC-03`).
    #[must_use]
    fn with_schema_version(self, schema_version: NonZeroU64) -> Self {
        Self::from(self.as_ref().clone().with_schema_version(schema_version))
    }

    /// Route every call of this client through the authenticated forwarding
    /// gateway `gateway` (`C -> G -> T`).
    #[must_use]
    fn via(self, gateway: NodeAid) -> Self {
        Self::from(self.as_ref().clone().via(gateway))
    }

    /// Require the responder's authoritative ownership epoch to satisfy `epoch` (`QUERY-06`).
    #[must_use]
    fn with_expected_epoch(self, epoch: ExpectedEpoch) -> Self {
        Self::from(self.as_ref().clone().with_expected_epoch(epoch))
    }

    /// Configure duplicate responder handling for single-target commands (`QUERY-02`).
    #[must_use]
    fn with_duplicate_responder_policy(self, policy: DuplicateResponderPolicy) -> Self {
        Self::from(
            self.as_ref()
                .clone()
                .with_duplicate_responder_policy(policy),
        )
    }

    /// Configure `Accepted -> Committed` milestone streaming for single-target commands (`QUERY-03`).
    #[must_use]
    fn with_milestones(self, mode: MilestoneMode) -> Self {
        Self::from(self.as_ref().clone().with_milestones(mode))
    }

    /// Configure Bombay-owned post-verification consolidation for `&self` reads (`QUERY-03`).
    #[must_use]
    fn with_read_consolidation(self, consolidation: ReadConsolidation) -> Self {
        Self::from(self.as_ref().clone().with_read_consolidation(consolidation))
    }

    /// Borrow the underlying [`RemoteCaller`] for explicit milestone commands
    /// (`call_command_with_milestones`) or full read collection (`query_read`).
    #[must_use]
    fn remote_caller(&self) -> &RemoteCaller<Id> {
        self.as_ref()
    }
}

impl<Id, Client> RemoteCallOptions<Id> for Client
where
    Id: MeshIdentity,
    Client: From<RemoteCaller<Id>> + AsRef<RemoteCaller<Id>>,
{
}

/// Options of a fan-out client.
pub trait FanOutCallOptions<Id: MeshIdentity>:
    From<FanOutCaller<Id>> + AsRef<FanOutCaller<Id>> + Sized
{
    /// Apply explicit fan-out target, consolidation, responder bound, epoch, and timeout options.
    #[must_use]
    fn with_options(self, options: FanOutReadOptions) -> Self {
        Self::from(self.as_ref().clone().with_options(options))
    }
}

impl<Id, Client> FanOutCallOptions<Id> for Client
where
    Id: MeshIdentity,
    Client: From<FanOutCaller<Id>> + AsRef<FanOutCaller<Id>>,
{
}

/// Live typed fan-out read handle across a validated bounded set of peer nodes (`QUERY-01..04`).
///
/// The generated `A::RemoteFanOutClient<Id>` projects only `ReadOnly`
/// methods with `OperationPermission::Send`: a synchronous `&self` method, or an
/// `async fn(&self)` marked `#[bombay(read_only)]`. Mutating (`&mut self`,
/// unmarked `async fn(&self)` or `#[bombay(mutating)]`) and lifecycle (`stop` /
/// `administer`) methods do not exist on the fan-out client:
///
/// ```compile_fail,E0599
/// use bombay::prelude::*;
/// use bombay::remote::{NodeAid, RemoteFanOutRef};
///
/// #[derive(Default)]
/// struct Counter { value: u64 }
///
/// #[bombay::actor(remote)]
/// impl Counter {
///     fn increment(&mut self, by: u64) -> u64 {
///         self.value += by;
///         self.value
///     }
///     const fn value(&self) -> u64 { self.value }
/// }
///
/// async fn cannot_fan_out_mutating<Id: MeshIdentity>(fan_out: RemoteFanOutRef<Counter, Id>) {
///     let _ = fan_out.increment(1).await;
/// }
/// ```
///
/// ```compile_fail,E0599
/// use bombay::prelude::*;
/// use bombay::remote::RemoteFanOutRef;
///
/// #[derive(Default)]
/// struct Guarded { value: u64 }
///
/// #[bombay::actor(remote)]
/// impl Guarded {
///     #[bombay(permission = "stop")]
///     const fn halt(&self) -> u64 { self.value }
///     const fn value(&self) -> u64 { self.value }
/// }
///
/// async fn cannot_fan_out_stop<Id: MeshIdentity>(fan_out: RemoteFanOutRef<Guarded, Id>) {
///     let _ = fan_out.halt().await;
/// }
/// ```
///
/// ```compile_fail,E0599
/// use bombay::prelude::*;
/// use bombay::remote::RemoteFanOutRef;
///
/// #[derive(Default)]
/// struct Admin { value: u64 }
///
/// #[bombay::actor(remote)]
/// impl Admin {
///     #[bombay(permission = "administer")]
///     const fn inspect_admin(&self) -> u64 { self.value }
///     const fn value(&self) -> u64 { self.value }
/// }
///
/// async fn cannot_fan_out_administer<Id: MeshIdentity>(fan_out: RemoteFanOutRef<Admin, Id>) {
///     let _ = fan_out.inspect_admin().await;
/// }
/// ```
///
/// ```compile_fail,E0599
/// use bombay::prelude::*;
/// use bombay::remote::RemoteFanOutRef;
///
/// #[derive(Clone, Default)]
/// struct Audited { value: u64 }
///
/// #[bombay::actor(remote)]
/// impl Audited {
///     async fn audit(&self) -> u64 { self.value }
///     #[bombay(read_only)]
///     async fn balance(&self) -> u64 { self.value }
/// }
///
/// async fn cannot_fan_out_unmarked_async<Id: MeshIdentity>(fan_out: RemoteFanOutRef<Audited, Id>) {
///     let _ = fan_out.balance().await;
///     let _ = fan_out.audit().await;
/// }
/// ```
///
/// ```compile_fail,E0599
/// use bombay::prelude::*;
/// use bombay::remote::RemoteFanOutRef;
///
/// #[derive(Default)]
/// struct Touched { value: u64 }
///
/// #[bombay::actor(remote)]
/// impl Touched {
///     #[bombay(mutating)]
///     const fn touch(&self) -> u64 { self.value }
///     const fn value(&self) -> u64 { self.value }
/// }
///
/// async fn cannot_fan_out_marked_mutating<Id: MeshIdentity>(fan_out: RemoteFanOutRef<Touched, Id>) {
///     let _ = fan_out.value().await;
///     let _ = fan_out.touch().await;
/// }
/// ```
pub type RemoteFanOutRef<A, Id> = <A as RemoteFanOutProtocol>::RemoteFanOutClient<Id>;

pub(crate) fn actor_operation_policy<A: RemoteProtocol>(method: &str) -> Option<OperationPolicy> {
    Some(OperationPolicy {
        permission: A::operation_permission(method)?,
        mutability: A::operation_mutability(method)?,
    })
}
