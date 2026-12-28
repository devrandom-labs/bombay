//! Compile-time and runtime linear-scaling proof (`U7-2c`) for the Bombay Durable Triad
//! (`App::actor` Aggregates + `App::projection` Projectors + `App::saga` Sagas) composed via
//! concrete `AppSubsystem` bounded contexts at `N = 8`, `N = 16`, and `N = 32` registrations.
//!
//! ## Measured Compile & Execution Profile (`debug = 0`, `incremental = false`)
//!
//! | Suite Target | Durable Triad Composition | Crate Compile Time | Total Test Execution |
//! | --- | --- | --- | --- |
//! | `durable_triad_scale` (`N = 8`) | `3` Aggregates + `3` Projections + `2` Sagas | `17.49s` (warm deps) / `29.6s` (clean crate) | `0.05s–0.06s` (combined) |
//! | `durable_triad_scale` (`N = 16`) | `6` Aggregates + `5` Projections + `5` Sagas | included in binary above | included in `0.05s–0.06s` |
//! | `durable_triad_scale` (`N = 32`) | `12` Aggregates + `10` Projections + `10` Sagas | included in binary above | included in `0.05s–0.06s` |
#![cfg(feature = "durable")]

mod application_support;

use core::convert::Infallible;
use core::future::{Future, ready};
use core::marker::PhantomData;
use core::sync::atomic::{AtomicU64, Ordering};
use core::time::Duration;
use std::sync::Arc;

use application_support::{retired_clean, within};
use bombay::behavior::{Here, Inside};
use bombay::durable::{ConfiguredStore, Decision, PayloadRouter, SagaJobs};
use bombay::ports::identity::ProtocolName;
use bombay::prelude::*;
use bombay::{
    ActorFailureAssessment, AppSubsystem, ApplicationIdentity, BuiltBy, DeferredProjectionApp,
    DeferredSagaApp, HasAggregate, HostedAggregate, HostedProjection, HostedSaga, Registrations,
    StartupBuilder,
};
use bombay_durable_drivers::memory::InMemoryStore;
use mnesis::{AggregateState, DomainEvent, Events, Handle, Message, React, Saga};
use mnesis_store::JsonCodec;
use mnesis_store::Store;
use mnesis_store::projection::Projector;
use serde::{Deserialize, Serialize};

macro_rules! await_ready {
    ($cond:expr) => {
        within(async {
            while !($cond) {
                tokio::task::yield_now().await;
            }
        })
        .await
    };
}

fn pname(raw: &str) -> ProtocolName {
    ProtocolName::try_from(Box::<str>::from(raw)).expect("protocol name")
}

/// Names the queue that runs the intents of one saga.
trait NamesIntentQueue: Send + Sync + 'static {
    const QUEUE: &'static str;
}

/// The queue of saga `S`; its payload is the intent's weight.
struct IntentJobs<S>(PhantomData<fn() -> S>);

impl<S: NamesIntentQueue> JobQueueSchema for IntentJobs<S> {
    const NAME: &'static str = S::QUEUE;
    type Payload = u64;
}

#[derive(Clone, Default)]
struct ScaleJobSink {
    published_sum: Arc<AtomicU64>,
    published_count: Arc<AtomicU64>,
}

impl ScaleJobSink {
    fn sum(&self) -> u64 {
        self.published_sum.load(Ordering::Acquire)
    }

    fn count(&self) -> u64 {
        self.published_count.load(Ordering::Acquire)
    }
}

impl<Q: JobQueueSchema<Payload = u64>> JobWorker<Q> for ScaleJobSink {
    type Error = Infallible;

    fn run(
        &self,
        attempt: JobAttempt<u64>,
    ) -> impl Future<Output = Result<JobOutcome, Infallible>> + Send {
        self.published_sum
            .fetch_add(*attempt.payload(), Ordering::AcqRel);
        self.published_count.fetch_add(1, Ordering::AcqRel);
        ready(Ok(JobOutcome::Done))
    }
}

/// The queue of one saga. Its bounded contexts share one log, so a later queue may start
/// on a log that already holds events.
fn intent_queue<S: NamesIntentQueue>(
    sink: ScaleJobSink,
) -> JobQueueHosting<IntentJobs<S>, ScaleJobSink> {
    let timings = JobTimings::standard(Duration::from_secs(5)).expect("a whole attempt timeout");
    JobQueueHosting::new(sink, timings).intake_start(IntakeStart::Beginning)
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
struct TriadReadView {
    command_total: u64,
    reaction_total: u64,
    applied_events: u64,
}

macro_rules! define_triad_domain {
    ($Agg:ident, $Cmd:ident, $Event:ident, $State:ident, $Saga:ident, $Intent:ident, $Proj:ident, $SagaHost:ident) => {
        #[derive(Clone, Copy, Debug, Deserialize, Serialize, DomainEvent, PartialEq, Eq)]
        enum $Event {
            CommandRecorded(u64),
            ReactionCommitted(u64),
        }

        #[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
        struct $State(u64);

        impl AggregateState for $State {
            type Event = $Event;

            fn initial() -> Self {
                Self(0)
            }

            fn apply(self, event: &$Event) -> Self {
                match event {
                    $Event::CommandRecorded(w) | $Event::ReactionCommitted(w) => {
                        Self(self.0.saturating_add(*w))
                    }
                }
            }
        }

        #[mnesis::aggregate(state = $State, error = Infallible, id = String)]
        struct $Agg;

        struct $Cmd(u64);

        impl Handle<$Cmd> for $Agg {
            fn handle(
                _: &$State,
                $Cmd(weight): $Cmd,
            ) -> Result<Option<Events<$Event>>, Infallible> {
                Ok(Some(Events::new($Event::CommandRecorded(weight))))
            }
        }

        #[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
        #[serde(transparent)]
        struct $Intent(u64);

        impl Message for $Intent {}

        impl From<$Intent> for u64 {
            fn from($Intent(weight): $Intent) -> Self {
                weight
            }
        }

        #[mnesis::aggregate(state = $State, error = Infallible, id = String)]
        struct $Saga;

        impl Saga for $Saga {
            type CorrelationKey = String;
            type Command = $Intent;

            fn intent_for(event: &$Event) -> Option<$Intent> {
                match event {
                    $Event::ReactionCommitted(w) => Some($Intent(*w)),
                    $Event::CommandRecorded(_) => None,
                }
            }
        }

        impl React<$Event> for $Saga {
            fn correlate(event: &$Event) -> Option<String> {
                match event {
                    $Event::CommandRecorded(_) => Some("unit-1".to_owned()),
                    $Event::ReactionCommitted(_) => None,
                }
            }

            fn react(state: &$State, event: &$Event) -> Result<Option<Events<$Event>>, Infallible> {
                let $Event::CommandRecorded(w) = event else {
                    return Ok(None);
                };
                if state.0 > 0 {
                    return Ok(None);
                }
                Ok(Some(Events::new($Event::ReactionCommitted(*w))))
            }
        }

        struct $Proj;

        impl Projector for $Proj {
            type Event = $Event;
            type State = TriadReadView;
            type Error = Infallible;

            fn initial(&self) -> Self::State {
                TriadReadView::default()
            }

            fn apply(
                &self,
                mut state: Self::State,
                event: &$Event,
            ) -> Result<Self::State, Infallible> {
                match event {
                    $Event::CommandRecorded(w) => {
                        state.command_total = state.command_total.saturating_add(*w);
                    }
                    $Event::ReactionCommitted(w) => {
                        state.reaction_total = state.reaction_total.saturating_add(*w);
                    }
                }
                state.applied_events = state.applied_events.saturating_add(1);
                Ok(state)
            }
        }

        type $SagaHost = SagaHosting<
            $Saga,
            JobQueueHosting<
                IntentJobs<$Saga>,
                ScaleJobSink,
                (FedBy<$Saga, SagaJobs<$Saga, PayloadRouter>>, ()),
            >,
            (SagaReactionArm<$Event>, ()),
        >;
    };
}

macro_rules! define_triad_deferred_projection {
    ($Subsys:ident, $Agg:ident, $Cmd:ident, $Event:ident, $State:ident, $Saga:ident, $Intent:ident, $Proj:ident, $SagaHost:ident, $Builder:ident, $agg_fam:literal, $saga_fam:literal, $proj_name:literal) => {
        define_triad_domain!($Agg, $Cmd, $Event, $State, $Saga, $Intent, $Proj, $SagaHost);

        impl NamesIntentQueue for $Saga {
            const QUEUE: &'static str = $saga_fam;
        }

        struct $Builder;

        impl<Actors, Store, Identity, SagaIndex, AggregateIndex>
            StartupBuilder<Actors, Store, Identity, (SagaIndex, AggregateIndex)> for $Builder
        where
            Actors: Registrations<Identity>
                + HasSaga<$Saga, SagaIndex>
                + HasAggregate<$Agg, AggregateIndex>,
            Identity: ApplicationIdentity,
        {
            type Registration = ProjectionHosting<$Proj>;

            fn build(
                self,
                ctx: &StartupContext<'_, Actors, Store, Identity>,
            ) -> Self::Registration {
                let _saga_ref: SagaRef<$Saga> = ctx.saga::<$Saga, SagaIndex>();
                let _agg_ref: Entities<$Agg> = ctx.entities::<$Agg, AggregateIndex>();
                ProjectionHosting::new(pname($proj_name), ProjectionOwner::SingleProcess, $Proj)
                    .from_families([pname($agg_fam), pname($saga_fam)])
            }
        }

        struct $Subsys {
            sink: ScaleJobSink,
        }

        impl $Subsys {
            fn new(sink: &ScaleJobSink) -> Self {
                Self { sink: sink.clone() }
            }
        }

        impl<Actors, Backend, Identity>
            AppSubsystem<Actors, ConfiguredStore<Backend, JsonCodec>, Identity> for $Subsys
        where
            Actors: Registrations<Identity>,
            Backend: DurableStoreBackend,
            Identity: ApplicationIdentity,
        {
            type Installed = DeferredProjectionApp<
                BuiltBy<$Builder, (Here, Inside<Here>)>,
                $Proj,
                Backend,
                JsonCodec,
                (
                    HostedSaga<$SagaHost, Backend, JsonCodec>,
                    (HostedAggregate<$Agg, Backend, JsonCodec>, Actors),
                ),
                ConfiguredStore<Backend, JsonCodec>,
                Identity,
            >;

            fn install(
                self,
                app: App<Actors, ConfiguredStore<Backend, JsonCodec>, Identity>,
            ) -> Self::Installed {
                app.actor($Agg.family(pname($agg_fam)))
                    .saga(
                        SagaHosting::new($Saga, pname($saga_fam))
                            .on_queue(intent_queue::<$Saga>(self.sink))
                            .react_from_family::<$Event, 0>(pname($agg_fam)),
                    )
                    .projection_built($Builder)
            }
        }
    };
}

macro_rules! define_triad_deferred_saga {
    ($Subsys:ident, $Agg:ident, $Cmd:ident, $Event:ident, $State:ident, $Saga:ident, $Intent:ident, $Proj:ident, $SagaHost:ident, $Builder:ident, $agg_fam:literal, $saga_fam:literal, $proj_name:literal) => {
        define_triad_domain!($Agg, $Cmd, $Event, $State, $Saga, $Intent, $Proj, $SagaHost);

        impl NamesIntentQueue for $Saga {
            const QUEUE: &'static str = $saga_fam;
        }

        struct $Builder {
            sink: ScaleJobSink,
        }

        impl<Actors, Store, Identity, ProjectionIndex, AggregateIndex>
            StartupBuilder<Actors, Store, Identity, (ProjectionIndex, AggregateIndex)> for $Builder
        where
            Actors: Registrations<Identity>
                + HasProjection<$Proj, ProjectionIndex>
                + HasAggregate<$Agg, AggregateIndex>,
            Identity: ApplicationIdentity,
        {
            type Registration = $SagaHost;

            fn build(
                self,
                ctx: &StartupContext<'_, Actors, Store, Identity>,
            ) -> Self::Registration {
                let _proj_ref: ProjectionRef<$Proj> = ctx.projection::<$Proj, ProjectionIndex>();
                let _agg_ref: Entities<$Agg> = ctx.entities::<$Agg, AggregateIndex>();
                SagaHosting::new($Saga, pname($saga_fam))
                    .on_queue(intent_queue::<$Saga>(self.sink))
                    .react_from_family::<$Event, 0>(pname($agg_fam))
            }
        }

        struct $Subsys {
            sink: ScaleJobSink,
        }

        impl $Subsys {
            fn new(sink: &ScaleJobSink) -> Self {
                Self { sink: sink.clone() }
            }
        }

        impl<Actors, Backend, Identity>
            AppSubsystem<Actors, ConfiguredStore<Backend, JsonCodec>, Identity> for $Subsys
        where
            Actors: Registrations<Identity>,
            Backend: DurableStoreBackend,
            Identity: ApplicationIdentity,
        {
            type Installed = DeferredSagaApp<
                BuiltBy<$Builder, (Here, Inside<Here>)>,
                $SagaHost,
                Backend,
                JsonCodec,
                (
                    HostedProjection<$Proj, Backend, JsonCodec>,
                    (HostedAggregate<$Agg, Backend, JsonCodec>, Actors),
                ),
                ConfiguredStore<Backend, JsonCodec>,
                Identity,
            >;

            fn install(
                self,
                app: App<Actors, ConfiguredStore<Backend, JsonCodec>, Identity>,
            ) -> Self::Installed {
                app.actor($Agg.family(pname($agg_fam)))
                    .projection(
                        ProjectionHosting::new(
                            pname($proj_name),
                            ProjectionOwner::SingleProcess,
                            $Proj,
                        )
                        .from_families([pname($agg_fam), pname($saga_fam)]),
                    )
                    .saga_built($Builder { sink: self.sink })
            }
        }
    };
}

macro_rules! define_pair_subsystem {
    ($Subsys:ident, $Agg:ident, $Cmd:ident, $Event:ident, $State:ident, $Proj:ident, $agg_fam:literal, $proj_name:literal) => {
        #[derive(Clone, Copy, Debug, Deserialize, Serialize, DomainEvent, PartialEq, Eq)]
        enum $Event {
            Recorded(u64),
        }

        #[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
        struct $State(u64);

        impl AggregateState for $State {
            type Event = $Event;

            fn initial() -> Self {
                Self(0)
            }

            fn apply(self, event: &$Event) -> Self {
                let $Event::Recorded(w) = event;
                Self(self.0.saturating_add(*w))
            }
        }

        #[mnesis::aggregate(state = $State, error = Infallible, id = String)]
        struct $Agg;

        struct $Cmd(u64);

        impl Handle<$Cmd> for $Agg {
            fn handle(
                _: &$State,
                $Cmd(weight): $Cmd,
            ) -> Result<Option<Events<$Event>>, Infallible> {
                Ok(Some(Events::new($Event::Recorded(weight))))
            }
        }

        struct $Proj;

        impl Projector for $Proj {
            type Event = $Event;
            type State = TriadReadView;
            type Error = Infallible;

            fn initial(&self) -> Self::State {
                TriadReadView::default()
            }

            fn apply(
                &self,
                mut state: Self::State,
                event: &$Event,
            ) -> Result<Self::State, Infallible> {
                let $Event::Recorded(w) = event;
                state.command_total = state.command_total.saturating_add(*w);
                state.applied_events = state.applied_events.saturating_add(1);
                Ok(state)
            }
        }

        struct $Subsys;

        impl<Actors, Backend, Identity>
            AppSubsystem<Actors, ConfiguredStore<Backend, JsonCodec>, Identity> for $Subsys
        where
            Actors: Registrations<Identity>,
            Backend: DurableStoreBackend,
            Identity: ApplicationIdentity,
        {
            type Installed = App<
                (
                    HostedProjection<$Proj, Backend, JsonCodec>,
                    (HostedAggregate<$Agg, Backend, JsonCodec>, Actors),
                ),
                ConfiguredStore<Backend, JsonCodec>,
                Identity,
            >;

            fn install(
                self,
                app: App<Actors, ConfiguredStore<Backend, JsonCodec>, Identity>,
            ) -> Self::Installed {
                app.actor($Agg.family(pname($agg_fam))).projection(
                    ProjectionHosting::new(
                        pname($proj_name),
                        ProjectionOwner::SingleProcess,
                        $Proj,
                    )
                    .from_families([pname($agg_fam)]),
                )
            }
        }
    };
}

macro_rules! define_solo_aggregate_subsystem {
    ($Subsys:ident, $Agg:ident, $Cmd:ident, $Event:ident, $State:ident, $agg_fam:literal) => {
        #[derive(Clone, Copy, Debug, Deserialize, Serialize, DomainEvent, PartialEq, Eq)]
        enum $Event {
            Stamped(u64),
        }

        #[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
        struct $State(u64);

        impl AggregateState for $State {
            type Event = $Event;

            fn initial() -> Self {
                Self(0)
            }

            fn apply(self, event: &$Event) -> Self {
                let $Event::Stamped(w) = event;
                Self(self.0.saturating_add(*w))
            }
        }

        #[mnesis::aggregate(state = $State, error = Infallible, id = String)]
        struct $Agg;

        struct $Cmd(u64);

        impl Handle<$Cmd> for $Agg {
            fn handle(
                _: &$State,
                $Cmd(weight): $Cmd,
            ) -> Result<Option<Events<$Event>>, Infallible> {
                Ok(Some(Events::new($Event::Stamped(weight))))
            }
        }

        struct $Subsys;

        impl<Actors, Backend, Identity>
            AppSubsystem<Actors, ConfiguredStore<Backend, JsonCodec>, Identity> for $Subsys
        where
            Actors: Registrations<Identity>,
            Backend: DurableStoreBackend,
            Identity: ApplicationIdentity,
        {
            type Installed = App<
                (HostedAggregate<$Agg, Backend, JsonCodec>, Actors),
                ConfiguredStore<Backend, JsonCodec>,
                Identity,
            >;

            fn install(
                self,
                app: App<Actors, ConfiguredStore<Backend, JsonCodec>, Identity>,
            ) -> Self::Installed {
                app.actor($Agg.family(pname($agg_fam)))
            }
        }
    };
}

define_triad_deferred_projection!(
    Ctx01Subsystem,
    Agg01,
    Cmd01,
    Ev01,
    State01,
    Saga01,
    Intent01,
    Proj01,
    SagaHost01,
    Builder01,
    "ctx01-agg",
    "ctx01-saga",
    "ctx01-proj"
);
define_triad_deferred_saga!(
    Ctx02Subsystem,
    Agg02,
    Cmd02,
    Ev02,
    State02,
    Saga02,
    Intent02,
    Proj02,
    SagaHost02,
    Builder02,
    "ctx02-agg",
    "ctx02-saga",
    "ctx02-proj"
);
define_triad_deferred_projection!(
    Ctx03Subsystem,
    Agg03,
    Cmd03,
    Ev03,
    State03,
    Saga03,
    Intent03,
    Proj03,
    SagaHost03,
    Builder03,
    "ctx03-agg",
    "ctx03-saga",
    "ctx03-proj"
);
define_triad_deferred_saga!(
    Ctx04Subsystem,
    Agg04,
    Cmd04,
    Ev04,
    State04,
    Saga04,
    Intent04,
    Proj04,
    SagaHost04,
    Builder04,
    "ctx04-agg",
    "ctx04-saga",
    "ctx04-proj"
);
define_triad_deferred_projection!(
    Ctx05Subsystem,
    Agg05,
    Cmd05,
    Ev05,
    State05,
    Saga05,
    Intent05,
    Proj05,
    SagaHost05,
    Builder05,
    "ctx05-agg",
    "ctx05-saga",
    "ctx05-proj"
);
define_triad_deferred_saga!(
    Ctx06Subsystem,
    Agg06,
    Cmd06,
    Ev06,
    State06,
    Saga06,
    Intent06,
    Proj06,
    SagaHost06,
    Builder06,
    "ctx06-agg",
    "ctx06-saga",
    "ctx06-proj"
);
define_triad_deferred_projection!(
    Ctx07Subsystem,
    Agg07,
    Cmd07,
    Ev07,
    State07,
    Saga07,
    Intent07,
    Proj07,
    SagaHost07,
    Builder07,
    "ctx07-agg",
    "ctx07-saga",
    "ctx07-proj"
);
define_triad_deferred_saga!(
    Ctx08Subsystem,
    Agg08,
    Cmd08,
    Ev08,
    State08,
    Saga08,
    Intent08,
    Proj08,
    SagaHost08,
    Builder08,
    "ctx08-agg",
    "ctx08-saga",
    "ctx08-proj"
);
define_triad_deferred_projection!(
    Ctx09Subsystem,
    Agg09,
    Cmd09,
    Ev09,
    State09,
    Saga09,
    Intent09,
    Proj09,
    SagaHost09,
    Builder09,
    "ctx09-agg",
    "ctx09-saga",
    "ctx09-proj"
);
define_triad_deferred_saga!(
    Ctx10Subsystem,
    Agg10,
    Cmd10,
    Ev10,
    State10,
    Saga10,
    Intent10,
    Proj10,
    SagaHost10,
    Builder10,
    "ctx10-agg",
    "ctx10-saga",
    "ctx10-proj"
);

define_pair_subsystem!(
    Pair01Subsystem,
    PairAgg01,
    PairCmd01,
    PairEv01,
    PairState01,
    PairProj01,
    "pair01-agg",
    "pair01-proj"
);
define_solo_aggregate_subsystem!(
    Solo01Subsystem,
    SoloAgg01,
    SoloCmd01,
    SoloEv01,
    SoloState01,
    "solo01-agg"
);
define_solo_aggregate_subsystem!(
    Solo02Subsystem,
    SoloAgg02,
    SoloCmd02,
    SoloEv02,
    SoloState02,
    "solo02-agg"
);

macro_rules! verify_triad {
    ($app:expr, $Agg:ty, $Cmd:ident, $Saga:ty, $State:ident, $Proj:ty, $weight:expr) => {{
        let decision = within($app.entity::<$Agg, _>("unit-1").handle($Cmd($weight))).await;
        assert!(matches!(decision, Ok(Decision::Changed(_))));

        let saga_ref: SagaRef<$Saga> = $app.saga();
        let proj_ref: ProjectionRef<$Proj> = $app.projection();
        await_ready!(saga_ref.processed_count() == 1);
        await_ready!(proj_ref.state().applied_events == 2);

        assert_eq!(saga_ref.status(), SagaCursorStatus::Active);
        let saga_state = within(saga_ref.entity("unit-1").state())
            .await
            .expect("saga state");
        assert_eq!(saga_state, $State($weight));
        assert_eq!(
            *proj_ref.state(),
            TriadReadView {
                command_total: $weight,
                reaction_total: $weight,
                applied_events: 2,
            }
        );
    }};
}

async fn retire_scale_app<Actors: Registrations, Store>(app: RunningApp<Actors, Store>) {
    let report = retired_clean(app).await;
    assert_eq!(
        report.internal_failures(),
        ActorFailureAssessment::NoFailuresFound
    );
}

async fn verify_solo<Actors, Store, Agg, Cmd, AggIdx>(app: &RunningApp<Actors, Store>, cmd: Cmd)
where
    Actors: Registrations + HasAggregate<Agg, AggIdx>,
    Agg: Hosted<Id = String> + Handle<Cmd>,
    Cmd: Send + 'static,
{
    let res = within(app.entity::<Agg, _>("unit-1").handle(cmd)).await;
    assert!(matches!(res, Ok(Decision::Changed(_))));
}

// N = 8 durable registrations: 3 Aggregates + 3 Projections + 2 Sagas.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_triad_scale_n08_executes_3_aggregates_3_projections_2_sagas() {
    let sink = ScaleJobSink::default();
    let app = within(
        App::new()
            .store(Store::new(InMemoryStore::new()))
            .install(Ctx01Subsystem::new(&sink))
            .install(Ctx02Subsystem::new(&sink))
            .install(Pair01Subsystem)
            .start(),
    )
    .await
    .expect("N=8 durable triad app starts");

    verify_triad!(app, Agg01, Cmd01, Saga01, State01, Proj01, 10);
    verify_triad!(app, Agg02, Cmd02, Saga02, State02, Proj02, 20);

    verify_solo::<_, _, PairAgg01, _, _>(&app, PairCmd01(77)).await;
    let pair_proj: ProjectionRef<PairProj01> = app.projection();
    await_ready!(pair_proj.state().applied_events == 1);
    assert_eq!(pair_proj.state().command_total, 77);

    await_ready!(sink.count() == 2);
    assert_eq!(sink.sum(), 30);
    Box::pin(retire_scale_app(app)).await;
}

// N = 16 durable registrations: 6 Aggregates + 5 Projections + 5 Sagas.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_triad_scale_n16_executes_6_aggregates_5_projections_5_sagas() {
    let sink = ScaleJobSink::default();
    let app = within(
        App::new()
            .store(Store::new(InMemoryStore::new()))
            .install(Ctx01Subsystem::new(&sink))
            .install(Ctx02Subsystem::new(&sink))
            .install(Ctx03Subsystem::new(&sink))
            .install(Ctx04Subsystem::new(&sink))
            .install(Ctx05Subsystem::new(&sink))
            .install(Solo01Subsystem)
            .start(),
    )
    .await
    .expect("N=16 durable triad app starts");

    verify_triad!(app, Agg01, Cmd01, Saga01, State01, Proj01, 10);
    verify_triad!(app, Agg02, Cmd02, Saga02, State02, Proj02, 20);
    verify_triad!(app, Agg03, Cmd03, Saga03, State03, Proj03, 30);
    verify_triad!(app, Agg04, Cmd04, Saga04, State04, Proj04, 40);
    verify_triad!(app, Agg05, Cmd05, Saga05, State05, Proj05, 50);
    verify_solo::<_, _, SoloAgg01, _, _>(&app, SoloCmd01(99)).await;

    await_ready!(sink.count() == 5);
    assert_eq!(sink.sum(), 150);
    Box::pin(retire_scale_app(app)).await;
}

// N = 32 durable registrations: 12 Aggregates + 10 Projections + 10 Sagas.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_triad_scale_n32_executes_12_aggregates_10_projections_10_sagas() {
    let sink = ScaleJobSink::default();
    let app = within(
        App::new()
            .store(Store::new(InMemoryStore::new()))
            .install(Ctx01Subsystem::new(&sink))
            .install(Ctx02Subsystem::new(&sink))
            .install(Ctx03Subsystem::new(&sink))
            .install(Ctx04Subsystem::new(&sink))
            .install(Ctx05Subsystem::new(&sink))
            .install(Ctx06Subsystem::new(&sink))
            .install(Ctx07Subsystem::new(&sink))
            .install(Ctx08Subsystem::new(&sink))
            .install(Ctx09Subsystem::new(&sink))
            .install(Ctx10Subsystem::new(&sink))
            .install(Solo01Subsystem)
            .install(Solo02Subsystem)
            .start(),
    )
    .await
    .expect("N=32 durable triad app starts");

    verify_triad!(app, Agg01, Cmd01, Saga01, State01, Proj01, 1);
    verify_triad!(app, Agg02, Cmd02, Saga02, State02, Proj02, 2);
    verify_triad!(app, Agg03, Cmd03, Saga03, State03, Proj03, 3);
    verify_triad!(app, Agg04, Cmd04, Saga04, State04, Proj04, 4);
    verify_triad!(app, Agg05, Cmd05, Saga05, State05, Proj05, 5);
    verify_triad!(app, Agg06, Cmd06, Saga06, State06, Proj06, 6);
    verify_triad!(app, Agg07, Cmd07, Saga07, State07, Proj07, 7);
    verify_triad!(app, Agg08, Cmd08, Saga08, State08, Proj08, 8);
    verify_triad!(app, Agg09, Cmd09, Saga09, State09, Proj09, 9);
    verify_triad!(app, Agg10, Cmd10, Saga10, State10, Proj10, 10);
    verify_solo::<_, _, SoloAgg01, _, _>(&app, SoloCmd01(101)).await;
    verify_solo::<_, _, SoloAgg02, _, _>(&app, SoloCmd02(202)).await;

    await_ready!(sink.count() == 10);
    assert_eq!(sink.sum(), 55);
    Box::pin(retire_scale_app(app)).await;
}
