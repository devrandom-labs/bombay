use super::{ApplicationScope, MailboxCapacity};
use crate::NativeHost;
use crate::address::MailAddr;
use crate::application::composition::ComposeApplication;
use crate::application::execution::{
    ApplicationWorkCustody, ApplicationWorkPresence, ApplicationWorkPublication, RootInterpreter,
    execute_application_with,
};
use crate::application::{
    Application, ApplicationHandle, ApplicationOutcome, EntityStagingRejection, RootRetirement,
    WorkOutcome,
};
use crate::capabilities::children::{
    ChildBindings, ChildBindingsIn, RetireChildTasks, RuntimeChildBindings,
};
use crate::capabilities::interpreters::NativeConstruction;
use crate::entity::{EntityApplicationFamilies, InstallEntityFamilies, InstalledEntityFamilies};
use crate::http::{Router as AxumRouter, TcpListener, bind_listener, serve_until_shutdown};
use crate::local::settlement::CommitActions;
use crate::terminal::{ActorRetirement, RetirementSchema, RootOrigin};
use crate::topology::{ApplicationTopology, RootRegistration};
use behavior::{
    Behavior, BehaviorBase, BehaviorMessage, BehaviorSettlements, BirthMode,
    ChildOccurrenceProduct, ClassifySettlement, Never, Protocol,
};
use core::fmt;
use core::future::Ready;
use std::error::Error;
use std::io;
use std::net::SocketAddr;
use tokio::runtime::{Handle, TryCurrentError};

#[cfg(test)]
mod startup;

/// The original application, router and address before HTTP prebinding.
#[must_use]
pub struct HttpInputs<App, Router> {
    pub application: App,
    pub router: Router,
    pub address: SocketAddr,
}

/// HTTP work with its original bound listener and an uninvoked router.
#[must_use]
pub struct HttpWork<Router> {
    pub router: Router,
    pub listener: TcpListener,
}

/// The original cold inputs and the actual refusal to acquire a native host.
pub struct HttpOpenError<App, Router> {
    pub inputs: HttpInputs<App, Router>,
    pub cause: TryCurrentError,
}

impl<App, Router> fmt::Display for HttpOpenError<App, Router> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.cause, formatter)
    }
}

impl<App, Router> fmt::Debug for HttpOpenError<App, Router> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HttpOpenError")
            .field("cause", &self.cause)
            .finish_non_exhaustive()
    }
}

impl<App, Router> Error for HttpOpenError<App, Router> {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.cause)
    }
}

/// The observed prebind or composition refusal with its original inputs.
#[must_use]
pub enum HttpStagingRejection<App, Root, Spaces, Families, Router, Failure> {
    Bind {
        inputs: HttpInputs<App, Router>,
        cause: io::Error,
    },
    Compose(EntityStagingRejection<Root, Spaces, Families, HttpWork<Router>, Failure>),
}

/// Caller-local HTTP work, root retirement, and the declared family shutdowns.
pub type HttpOutcome<App, Root, Spaces, Families, Router, Failure, Actor, Descendants> =
    ApplicationOutcome<
        WorkOutcome<
            HttpInputs<App, Router>,
            HttpWork<Router>,
            io::Result<()>,
            (),
            HttpStagingRejection<App, Root, Spaces, Families, Router, Failure>,
            (
                Actor,
                <Families as EntityApplicationFamilies<Spaces>>::PreparedHosts,
                ApplicationScope,
            ),
            (),
        >,
        RootRetirement<
            Root,
            ActorRetirement<Actor, Descendants, Vec<<Descendants as RetirementSchema>::Failure>>,
        >,
        <Families as EntityApplicationFamilies<Spaces>>::Shutdowns,
    >;

#[allow(
    private_bounds,
    reason = "the running application and its launch proof remain private"
)]
impl<Root, Spaces, Members, Families, Actor, StagingFailure>
    Application<Root, Spaces, Members, Families>
where
    Root: Behavior<Protocol: Protocol<Addr = MailAddr>, Ph = Never> + BehaviorBase,
    Members: ComposeApplication<Root, Actor = Actor, StagingFailure = StagingFailure>,
    Spaces: ApplicationTopology<Root, Members>
        + RootRegistration<Root::Protocol>
        + Send
        + Sync
        + 'static,
    Families: InstallEntityFamilies<Spaces> + Send,
    Families::Installed: 'static,
    Families::PreparedHosts: RootRegistration<Root::Protocol> + NativeHost + Send + Sync + 'static,
    <Families::PreparedHosts as NativeHost>::Runtime: NativeConstruction,
    Actor:
        BehaviorBase + BehaviorSettlements<Protocol = Root::Protocol, Ph = Never> + Send + 'static,
    Actor::Event: Send + 'static,
    BehaviorMessage<Actor>: Send + 'static,
    Actor::Sends: Send + 'static,
    Actor::Error: Send + 'static,
    Actor::InterpretationCustody: Send + 'static,
    Actor::SourceCustody: Send + 'static,
    <Actor::Birth as BirthMode>::Child: ChildOccurrenceProduct<
            RuntimeChildBindings<
                <Spaces as ApplicationTopology<Root, Members>>::Descendants,
                Members::Origins,
            >,
        > + Send
        + 'static,
    ChildBindings<
        Actor,
        <Spaces as ApplicationTopology<Root, Members>>::Descendants,
        Members::Origins,
    >: ChildBindingsIn<Actor, Families::PreparedHosts>
        + RetireChildTasks<
            Root = <Spaces as ApplicationTopology<Root, Members>>::Descendants,
            Failures = Vec<<Spaces::Descendants as RetirementSchema>::Failure>,
        > + Send
        + 'static,
    RootInterpreter<
        Actor,
        Families::PreparedHosts,
        <Spaces as ApplicationTopology<Root, Members>>::Descendants,
        Members::Origins,
    >: CommitActions<
            Actor,
            Retired = (
                Vec<<Spaces as ApplicationTopology<Root, Members>>::Descendants>,
                Vec<<Spaces::Descendants as RetirementSchema>::Failure>,
            ),
        > + Send
        + 'static,
    Actor::Settlements: ClassifySettlement + Send,
    RootOrigin<Root>: Send + 'static,
    <Spaces as ApplicationTopology<Root, Members>>::Descendants: RetirementSchema + Send + 'static,
    Vec<<Spaces::Descendants as RetirementSchema>::Failure>: Send + 'static,
{
    /// Pair prebinding and caller-local HTTP serving with the same application owner.
    ///
    /// The router receives the live root and the typed receptionists of the
    /// declared families. It runs once after root startup. Graceful serving
    /// finishes after the original root termination observation resolves.
    ///
    /// # Errors
    /// Checks the native host when called and returns the untouched
    /// application, router and address if acquisition fails. A bind refusal
    /// returns the same inputs and socket error. A composition refusal returns
    /// the remaining root and topology, uninstalled family declarations,
    /// scope, router and acquired listener. Serving retains its actual result
    /// alongside independently joined root and family results.
    ///
    /// # Panics
    /// Native composition, installation, setup and router panics propagate to
    /// the execution caller. After composition, the paired receiver retains
    /// the prepared actor, scope, hosts and HTTP work if installation or
    /// setup panics. Hosts are owned directly for an empty family product
    /// and shared through an arc otherwise. Installation unwind closes the
    /// cleanup and family publications. Setup unwind retires installed
    /// families and returns their actual cleanup.
    #[expect(
        clippy::type_complexity,
        reason = "the paired futures return the concrete HTTP outcome"
    )]
    #[expect(
        clippy::too_many_lines,
        reason = "one publication retains HTTP work through prebinding, composition and family installation"
    )]
    pub fn execute_axum<Router>(
        self,
        address: SocketAddr,
        router: Router,
    ) -> ::core::result::Result<
        (
            impl ::core::future::Future<Output = ()>,
            impl ::core::future::Future<
                Output = HttpOutcome<
                    Self,
                    Root,
                    Spaces,
                    Families,
                    Router,
                    StagingFailure,
                    Actor,
                    <Spaces as ApplicationTopology<Root, Members>>::Descendants,
                >,
            >,
        ),
        HttpOpenError<Self, Router>,
    >
    where
        Router: FnOnce(
            ApplicationHandle<Root::Protocol, Actor::Event, Families::Receptionists>,
        ) -> AxumRouter,
    {
        let inputs = HttpInputs {
            application: self,
            router,
            address,
        };
        let executor = match Handle::try_current() {
            Ok(executor) => executor,
            Err(cause) => return Err(HttpOpenError { inputs, cause }),
        };
        let entity_executor = executor.clone();
        let (family_publications, received_families) = Families::Installed::shutdown_receiving();
        let (execution, receiving) = execute_application_with::<
            _,
            Root,
            Actor,
            Families::PreparedHosts,
            Members::Origins,
            <Spaces as ApplicationTopology<Root, Members>>::Descendants,
            Families::Installed,
            _,
            _,
            _,
            _,
            _,
            _,
            _,
            _,
            (),
            Never,
            Ready<()>,
            _,
        >(
            executor,
            inputs,
            (),
            async |inputs: &HttpInputs<Self, Router>| {
                let listener = bind_listener(inputs.address).await;
                #[cfg(test)]
                if let Ok(listener) = &listener {
                    startup::record_prebind(listener);
                }
                (listener, inputs.application.allocations())
            },
            move |original_work: ApplicationWorkPublication<_, _, _, _, _, _>,
                  startup_inputs,
                  allocations| {
                let (inputs, (), publication) = original_work.into_unstarted();
                let listener = match startup_inputs {
                    Ok(listener) => listener,
                    Err(cause) => {
                        return Err(ApplicationWorkPublication {
                            publication: Some((
                                ApplicationWorkCustody::StagingRejected(
                                    HttpStagingRejection::Bind { inputs, cause },
                                ),
                                publication,
                            )),
                        });
                    }
                };
                let HttpInputs {
                    application,
                    router,
                    ..
                } = inputs;
                let work = ApplicationWorkPresence::Supplied((
                    HttpWork { router, listener },
                    |HttpWork { router, listener }: HttpWork<Router>,
                     application: ApplicationHandle<
                        Root::Protocol,
                        Actor::Event,
                        Families::Receptionists,
                    >| async move {
                        let server_shutdown = application.termination();
                        serve_until_shutdown(listener, router(application), async move {
                            match server_shutdown.await {
                                Ok(_) | Err(_) => {}
                            }
                        })
                        .await
                    },
                ));
                let original_work = ApplicationWorkPublication {
                    publication: Some((
                        ApplicationWorkCustody::NotInvoked(work, None),
                        publication,
                    )),
                };
                let (root, spaces, members, families, scope) = application.into_parts();
                let scope = scope.unwrap_or_else(|| ApplicationScope {
                    allocations: allocations.clone(),
                    client_capacity: MailboxCapacity::default(),
                    mailbox_capacity: MailboxCapacity::default(),
                });
                let root = match members.compose(root) {
                    Ok(actor) => actor,
                    Err((root, failure)) => {
                        let (work, publication) = original_work.into_not_invoked();
                        let (work, _) = work.into_supplied();
                        let inputs = HttpStagingRejection::Compose(EntityStagingRejection {
                            root,
                            spaces,
                            families,
                            work,
                            failure,
                            scope,
                        });
                        return Err(ApplicationWorkPublication {
                            publication: Some((
                                ApplicationWorkCustody::StagingRejected(inputs),
                                publication,
                            )),
                        });
                    }
                };
                let spaces = Families::PreparedHosts::from(spaces);
                let (work, publication) = original_work.into_not_invoked();
                let prepared = ApplicationWorkPublication {
                    publication: Some((
                        ApplicationWorkCustody::Prepared((root, spaces, scope), work),
                        publication,
                    )),
                };
                let Some((ApplicationWorkCustody::Prepared((_, spaces, scope), _), _)) =
                    prepared.publication.as_ref()
                else {
                    unreachable!("installation borrows the sole prepared HTTP publication");
                };
                let entered = entity_executor.enter();
                let installed = families.install_prepared(
                    spaces,
                    allocations,
                    entity_executor.clone(),
                    scope.mailbox_capacity,
                );
                drop(entered);
                Ok((prepared, installed))
            },
            (family_publications, Families::Installed::retire_unstarted),
            None::<fn(&_) -> Ready<Result<Option<Ready<()>>, ()>>>,
        );
        let receiving = async move {
            let (work, root_report, root, termination_notification) = receiving.await;
            ApplicationOutcome::from_native(
                work.into_http(),
                root_report,
                root,
                termination_notification,
                received_families.await,
            )
        };
        Ok((execution, receiving))
    }

    /// Await HTTP execution and its joined results.
    ///
    /// Use `execute_axum` to retain receiving separately from execution.
    ///
    /// # Errors
    /// The first poll checks the native host. A missing host returns the
    /// original cold inputs. Bind, composition, serving and retirement each
    /// have independent result fields.
    ///
    /// # Panics
    /// Native composition, installation, setup and router panics propagate.
    /// Dropping this combined future surrenders execution and receiving.
    pub async fn run_axum<Router>(
        self,
        address: SocketAddr,
        router: Router,
    ) -> Result<
        HttpOutcome<
            Self,
            Root,
            Spaces,
            Families,
            Router,
            StagingFailure,
            Actor,
            <Spaces as ApplicationTopology<Root, Members>>::Descendants,
        >,
        HttpOpenError<Self, Router>,
    >
    where
        Router: FnOnce(
            ApplicationHandle<Root::Protocol, Actor::Event, Families::Receptionists>,
        ) -> AxumRouter,
    {
        let (execution, receiving) = self.execute_axum(address, router)?;
        execution.await;
        Ok(receiving.await)
    }
}
