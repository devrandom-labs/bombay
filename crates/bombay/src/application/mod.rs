#[cfg(test)]
#[path = "../../tests/application_whitebox/child_rejection.rs"]
mod child_rejection_custody;
mod composition;
mod execution;
#[cfg(feature = "axum")]
mod http;
#[cfg(test)]
#[path = "../../tests/interface_whitebox/invocation.rs"]
mod invocation;
#[cfg(all(test, tokio_unstable))]
#[path = "../../tests/application_whitebox/measure.rs"]
mod measure;
#[cfg(feature = "remote")]
pub(crate) mod node;
mod outcome;
mod scope;
mod work;

pub use crate::local::mailbox::{MailboxCapacity, MailboxCapacityError};
pub use scope::ApplicationScope;

pub use crate::interface::{
    ActorInterface, ApplicationClient, ApplicationHandle, ApplicationLifecycle, ApplicationSender,
    ClientTargetError, ExternalActor, ExternalActorError, ExternalTarget,
};
pub use composition::{ApplicationBehavior, ApplicationDefinitionError, ApplicationStagingError};
pub use execution::{ApplicationCleanupError, RunError};
#[cfg(feature = "axum")]
pub use http::{HttpInputs, HttpOpenError, HttpOutcome, HttpStagingRejection, HttpWork};
pub use outcome::{
    ApplicationOutcome, ApplicationParts, ApplicationRetirement, CompletedApplicationWork,
    RootRetirement,
};
pub use work::{CompletedWork, EntityStagingRejection, WorkOutcome};

use crate::address::{ApplicationAddresses, MailAddr};
use crate::entity::{DirectoryConfig, EntityCapacity, EntityDefinition};
use crate::local::endpoint::ActorSpace;
use crate::topology::hosted::{Hosted, HostedRoot};
use crate::{InterpreterFactory, Runtime};
use behavior::{Behavior, Never, Protocol};
use behavior_actors::StopOnShutdown;

impl<Root> Application<Root, ActorSpace<Root::Protocol>>
where
    Root: Behavior<Protocol: Protocol<Addr = MailAddr>>,
{
    /// Add actor-owned external interpreters beside standard local capabilities.
    /// The constructor is borrowed after pure initialization, before commitment
    /// or effects. Each actor owns its constructed service; retirement never
    /// invokes the constructor.
    #[must_use]
    pub fn with_interpreter<F: InterpreterFactory>(
        self,
        factory: F,
    ) -> Application<Root, (ActorSpace<Root::Protocol>, Runtime<F>)> {
        Application {
            root: self.root,
            spaces: (self.spaces, Runtime::with_interpreter(factory)),
            members: self.members,
            families: self.families,
            scope: self.scope,
            #[cfg(feature = "durable")]
            entity_host: self.entity_host,
        }
    }

    /// Declare one concrete root behavior in its local protocol space.
    #[must_use]
    pub fn new(root: Root) -> Self {
        Self::with_topology(root, ActorSpace::new())
    }
}

impl<Spaces: Default> Application<StopOnShutdown<HostedRoot>, Hosted<Spaces>> {
    /// Declare a rootless application over default authored spaces.
    ///
    /// A library-owned zero-message root stops on explicit application shutdown
    /// and keeps the ordinary root publication, work result and family cleanup
    /// order. Its registration adds no candidate for Entity or logical routing.
    /// `Spaces` is usually inferred from the declared Entity families.
    #[must_use]
    pub fn hosted() -> Self {
        Self::with_topology(StopOnShutdown::new(HostedRoot), Hosted::default())
    }
}

impl<Root, Spaces> Application<Root, Spaces> {
    /// Own one root and its selected local topology.
    #[must_use]
    pub const fn with_topology(root: Root, spaces: Spaces) -> Self {
        Self {
            root,
            spaces,
            members: (),
            families: (),
            scope: None,
            #[cfg(feature = "durable")]
            entity_host: None,
        }
    }
}

impl<Root, Spaces, Members, Families> Application<Root, Spaces, Members, Families> {
    #[cfg(all(feature = "durable", any(feature = "remote", test)))]
    fn with_entity_host(mut self, host: Option<crate::entity::HostIdentity>) -> Self {
        self.entity_host = host.map(std::sync::Arc::new);
        self
    }

    #[cfg(all(test, feature = "durable"))]
    pub(crate) fn with_test_host(self, host: crate::entity::HostIdentity) -> Self {
        self.with_entity_host(Some(host))
    }

    /// Select the bounded user mailbox size for every actor in this application.
    /// The root, fresh children, cold members and Entity actors inherit this
    /// limit; client reply endpoints keep their independent client capacity.
    /// Admission refusal returns the original message. This limit does not bound
    /// control events, waiting senders, actor state or retained terminal custody.
    ///
    /// Unvalidated integers cannot select an actor mailbox:
    ///
    /// ```compile_fail,E0308
    /// let scope = bombay::ApplicationScope::new().mailbox_capacity(3);
    /// ```
    #[must_use]
    pub fn mailbox_capacity(mut self, capacity: MailboxCapacity) -> Self {
        let scope = self.scope.get_or_insert_with(ApplicationScope::new);
        scope.mailbox_capacity = capacity;
        self
    }

    /// Select the bounded reply mailbox size for clients established during execution.
    /// Existing early endpoints retain their own previously selected capacity.
    ///
    /// Unvalidated integers cannot select a client mailbox:
    ///
    /// ```compile_fail,E0308
    /// let scope = bombay::ApplicationScope::new().client_capacity(3);
    /// ```
    #[must_use]
    pub fn client_capacity(mut self, capacity: MailboxCapacity) -> Self {
        let scope = self.scope.get_or_insert_with(ApplicationScope::new);
        scope.client_capacity = capacity;
        self
    }

    /// Append one application-owned actor under a nominal semantic role.
    ///
    /// The actor expression determines its complete concrete type. The role
    /// identifies the declaration without becoming an actor protocol, runtime
    /// address, or structural birth position.
    #[must_use]
    pub fn child<Role, Actor>(
        self,
        role: Role,
        actor: Actor,
    ) -> Application<Root, Spaces, (Role, Actor, Members), Families>
    where
        Actor: Behavior<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
    {
        Application {
            root: self.root,
            scope: self.scope,
            spaces: self.spaces,
            families: self.families,
            members: (role, actor, self.members),
            #[cfg(feature = "durable")]
            entity_host: self.entity_host,
        }
    }

    /// Borrow the root before execution begins.
    #[must_use]
    pub const fn root(&self) -> &Root {
        &self.root
    }

    pub(crate) fn into_parts(self) -> (Root, Spaces, Members, Families, Option<ApplicationScope>) {
        (
            self.root,
            self.spaces,
            self.members,
            self.families,
            self.scope,
        )
    }

    pub(super) fn allocations(&self) -> ApplicationAddresses {
        match &self.scope {
            Some(scope) => scope.allocations.clone(),
            None => ApplicationAddresses::new(),
        }
    }
}

impl<Root, Spaces, Members, Families> Application<Root, Spaces, Members, Families> {
    /// Declare one application-owned native Entity family under a semantic role.
    ///
    /// Directory configuration is validated before any application input
    /// transfers. Declaration starts no task and retains all existing inputs.
    #[must_use]
    pub fn entity_family<Role, Definition>(
        self,
        role: Role,
        definition: Definition,
        directory: DirectoryConfig,
        capacity: EntityCapacity,
    ) -> Application<Root, Spaces, Members, EntityFamilies<Role, Definition, Families>>
    where
        Definition: EntityDefinition<Hosts = Spaces>,
    {
        Application {
            root: self.root,
            scope: self.scope,
            spaces: self.spaces,
            members: self.members,
            families: (role, definition, directory, capacity, self.families),
            #[cfg(feature = "durable")]
            entity_host: self.entity_host,
        }
    }

    /// Declare one Entity family with the default directory and standard capacity.
    ///
    /// Equivalent to [`Self::entity_family`] with `DirectoryConfig::default()`
    /// and `EntityCapacity::standard()`.
    #[must_use]
    pub fn entities<Role, Definition>(
        self,
        role: Role,
        definition: Definition,
    ) -> Application<Root, Spaces, Members, EntityFamilies<Role, Definition, Families>>
    where
        Definition: EntityDefinition<Hosts = Spaces>,
    {
        self.entity_family(
            role,
            definition,
            DirectoryConfig::default(),
            EntityCapacity::standard(),
        )
    }
}

type EntityFamilies<Role, Definition, Tail> =
    (Role, Definition, DirectoryConfig, EntityCapacity, Tail);

/// One statically typed local application declaration.
///
/// Owns the root, selected topology, cold actors and cold Entity families.
/// Chained declarations infer their complete products.
#[derive(Debug)]
pub struct Application<Root, Spaces, Members = (), Families = ()> {
    root: Root,
    spaces: Spaces,
    members: Members,
    families: Families,
    scope: Option<ApplicationScope>,
    #[cfg(feature = "durable")]
    entity_host: Option<std::sync::Arc<crate::entity::HostIdentity>>,
}
