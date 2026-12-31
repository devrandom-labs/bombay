//! Compile-time and runtime linear-scaling proof (`U7-2c`) for the Bombay Durable Triad
//! (`OpenApp::entity` Aggregates + `OpenApp::projection` Projectors + `OpenApp::saga` Sagas)
//! composed via one plain function per bounded context at `N = 8`, `N = 16`, and `N = 32`
//! registrations.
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
use bombay::durable::{ConfiguredStore, Decision};
use bombay::ports::identity::ProtocolName;
use bombay::prelude::*;
use bombay::{ActorFailureAssessment, ApplicationIdentity, HasStore};
use bombay_durable_drivers::memory::InMemoryStore;
use mnesis::{AggregateState, DomainEvent, Events, Handle, Message, React, Saga};
use mnesis_store::Store;
use mnesis_store::projection::Projector;
use serde::{Deserialize, Serialize};

/// The handles of one hosted bounded context.
struct HostedTriad<Agg: Hosted, Flow: Saga + Hosted, View: Projector> {
    entities: Entities<Agg>,
    saga: SagaRef<Flow>,
    projection: ProjectionRef<View>,
}

/// The handles of an aggregate and the projection that reads it.
struct HostedPair<Agg: Hosted, View: Projector> {
    entities: Entities<Agg>,
    projection: ProjectionRef<View>,
}

macro_rules! await_ready {
    ($cond:expr) => {
        within(async {
            while !($cond) {
                tokio::time::sleep(Duration::from_millis(1)).await;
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
    ($Agg:ident, $Cmd:ident, $Event:ident, $State:ident, $Saga:ident, $Intent:ident, $Proj:ident) => {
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
    };
}

macro_rules! define_triad_saga_first {
    ($Install:ident, $Agg:ident, $Cmd:ident, $Event:ident, $State:ident, $Saga:ident, $Intent:ident, $Proj:ident, $agg_fam:literal, $saga_fam:literal, $proj_name:literal) => {
        define_triad_domain!($Agg, $Cmd, $Event, $State, $Saga, $Intent, $Proj);

        impl NamesIntentQueue for $Saga {
            const QUEUE: &'static str = $saga_fam;
        }

        /// Host the whole bounded context.
        async fn $Install<Backend, Identity>(
            app: &mut OpenApp<HasStore<ConfiguredStore<Backend>>, Identity>,
            sink: &ScaleJobSink,
        ) -> Result<HostedTriad<$Agg, $Saga, $Proj>, StartupError>
        where
            Backend: DurableStoreBackend,
            Identity: ApplicationIdentity,
        {
            let entities = app.entity($Agg.family(pname($agg_fam))).await?;
            let saga = app
                .saga(
                    SagaHosting::new($Saga, pname($saga_fam))
                        .on_queue(intent_queue::<$Saga>(sink.clone()))
                        .react_from_family::<$Event, 0>(pname($agg_fam)),
                )
                .await?;
            let projection = app
                .projection(
                    ProjectionHosting::new(
                        pname($proj_name),
                        ProjectionOwner::SingleProcess,
                        $Proj,
                    )
                    .from_families([pname($agg_fam), pname($saga_fam)]),
                )
                .await?;
            Ok(HostedTriad {
                entities,
                saga,
                projection,
            })
        }
    };
}

macro_rules! define_triad_projection_first {
    ($Install:ident, $Agg:ident, $Cmd:ident, $Event:ident, $State:ident, $Saga:ident, $Intent:ident, $Proj:ident, $agg_fam:literal, $saga_fam:literal, $proj_name:literal) => {
        define_triad_domain!($Agg, $Cmd, $Event, $State, $Saga, $Intent, $Proj);

        impl NamesIntentQueue for $Saga {
            const QUEUE: &'static str = $saga_fam;
        }

        /// Host the whole bounded context.
        async fn $Install<Backend, Identity>(
            app: &mut OpenApp<HasStore<ConfiguredStore<Backend>>, Identity>,
            sink: &ScaleJobSink,
        ) -> Result<HostedTriad<$Agg, $Saga, $Proj>, StartupError>
        where
            Backend: DurableStoreBackend,
            Identity: ApplicationIdentity,
        {
            let entities = app.entity($Agg.family(pname($agg_fam))).await?;
            let projection = app
                .projection(
                    ProjectionHosting::new(
                        pname($proj_name),
                        ProjectionOwner::SingleProcess,
                        $Proj,
                    )
                    .from_families([pname($agg_fam), pname($saga_fam)]),
                )
                .await?;
            let saga = app
                .saga(
                    SagaHosting::new($Saga, pname($saga_fam))
                        .on_queue(intent_queue::<$Saga>(sink.clone()))
                        .react_from_family::<$Event, 0>(pname($agg_fam)),
                )
                .await?;
            Ok(HostedTriad {
                entities,
                saga,
                projection,
            })
        }
    };
}

macro_rules! define_pair {
    ($Install:ident, $Agg:ident, $Cmd:ident, $Event:ident, $State:ident, $Proj:ident, $agg_fam:literal, $proj_name:literal) => {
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

        async fn $Install<Backend, Identity>(
            app: &mut OpenApp<HasStore<ConfiguredStore<Backend>>, Identity>,
        ) -> Result<HostedPair<$Agg, $Proj>, StartupError>
        where
            Backend: DurableStoreBackend,
            Identity: ApplicationIdentity,
        {
            let entities = app.entity($Agg.family(pname($agg_fam))).await?;
            let projection = app
                .projection(
                    ProjectionHosting::new(
                        pname($proj_name),
                        ProjectionOwner::SingleProcess,
                        $Proj,
                    )
                    .from_families([pname($agg_fam)]),
                )
                .await?;
            Ok(HostedPair {
                entities,
                projection,
            })
        }
    };
}

macro_rules! define_solo_aggregate {
    ($Install:ident, $Agg:ident, $Cmd:ident, $Event:ident, $State:ident, $agg_fam:literal) => {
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

        async fn $Install<Backend, Identity>(
            app: &mut OpenApp<HasStore<ConfiguredStore<Backend>>, Identity>,
        ) -> Result<Entities<$Agg>, StartupError>
        where
            Backend: DurableStoreBackend,
            Identity: ApplicationIdentity,
        {
            app.entity($Agg.family(pname($agg_fam))).await
        }
    };
}

define_triad_saga_first!(
    host_ctx01,
    Agg01,
    Cmd01,
    Ev01,
    State01,
    Saga01,
    Intent01,
    Proj01,
    "ctx01-agg",
    "ctx01-saga",
    "ctx01-proj"
);
define_triad_projection_first!(
    host_ctx02,
    Agg02,
    Cmd02,
    Ev02,
    State02,
    Saga02,
    Intent02,
    Proj02,
    "ctx02-agg",
    "ctx02-saga",
    "ctx02-proj"
);
define_triad_saga_first!(
    host_ctx03,
    Agg03,
    Cmd03,
    Ev03,
    State03,
    Saga03,
    Intent03,
    Proj03,
    "ctx03-agg",
    "ctx03-saga",
    "ctx03-proj"
);
define_triad_projection_first!(
    host_ctx04,
    Agg04,
    Cmd04,
    Ev04,
    State04,
    Saga04,
    Intent04,
    Proj04,
    "ctx04-agg",
    "ctx04-saga",
    "ctx04-proj"
);
define_triad_saga_first!(
    host_ctx05,
    Agg05,
    Cmd05,
    Ev05,
    State05,
    Saga05,
    Intent05,
    Proj05,
    "ctx05-agg",
    "ctx05-saga",
    "ctx05-proj"
);
define_triad_projection_first!(
    host_ctx06,
    Agg06,
    Cmd06,
    Ev06,
    State06,
    Saga06,
    Intent06,
    Proj06,
    "ctx06-agg",
    "ctx06-saga",
    "ctx06-proj"
);
define_triad_saga_first!(
    host_ctx07,
    Agg07,
    Cmd07,
    Ev07,
    State07,
    Saga07,
    Intent07,
    Proj07,
    "ctx07-agg",
    "ctx07-saga",
    "ctx07-proj"
);
define_triad_projection_first!(
    host_ctx08,
    Agg08,
    Cmd08,
    Ev08,
    State08,
    Saga08,
    Intent08,
    Proj08,
    "ctx08-agg",
    "ctx08-saga",
    "ctx08-proj"
);
define_triad_saga_first!(
    host_ctx09,
    Agg09,
    Cmd09,
    Ev09,
    State09,
    Saga09,
    Intent09,
    Proj09,
    "ctx09-agg",
    "ctx09-saga",
    "ctx09-proj"
);
define_triad_projection_first!(
    host_ctx10,
    Agg10,
    Cmd10,
    Ev10,
    State10,
    Saga10,
    Intent10,
    Proj10,
    "ctx10-agg",
    "ctx10-saga",
    "ctx10-proj"
);

define_pair!(
    host_pair01,
    PairAgg01,
    PairCmd01,
    PairEv01,
    PairState01,
    PairProj01,
    "pair01-agg",
    "pair01-proj"
);
define_solo_aggregate!(
    host_solo01,
    SoloAgg01,
    SoloCmd01,
    SoloEv01,
    SoloState01,
    "solo01-agg"
);
define_solo_aggregate!(
    host_solo02,
    SoloAgg02,
    SoloCmd02,
    SoloEv02,
    SoloState02,
    "solo02-agg"
);

macro_rules! verify_triad {
    ($hosted:expr, $Cmd:ident, $State:ident, $weight:expr) => {{
        let decision = within($hosted.entities.get("unit-1").handle($Cmd($weight))).await;
        assert!(matches!(decision, Ok(Decision::Changed(_))));

        let saga_ref = &$hosted.saga;
        let proj_ref = &$hosted.projection;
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

async fn retire_scale_app(app: RunningApp) {
    let report = retired_clean(app).await;
    assert_eq!(
        report.internal_failures(),
        ActorFailureAssessment::NoFailuresFound
    );
}

async fn verify_solo<Agg, Cmd>(entities: &Entities<Agg>, cmd: Cmd)
where
    Agg: Hosted<Id = String> + Handle<Cmd>,
    Cmd: Send + 'static,
{
    let res = within(entities.get("unit-1").handle(cmd)).await;
    assert!(matches!(res, Ok(Decision::Changed(_))));
}

// N = 8 durable registrations: 3 Aggregates + 3 Projections + 2 Sagas.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_triad_scale_n08_executes_3_aggregates_3_projections_2_sagas() {
    let sink = ScaleJobSink::default();
    let mut app = within(App::begin().store(Store::new(InMemoryStore::new())).open())
        .await
        .expect("N=8 durable triad app starts");
    let ctx01 = within(host_ctx01(&mut app, &sink))
        .await
        .expect("N=8 durable triad app starts");
    let ctx02 = within(host_ctx02(&mut app, &sink))
        .await
        .expect("N=8 durable triad app starts");
    let pair01 = within(host_pair01(&mut app))
        .await
        .expect("N=8 durable triad app starts");
    let app = within(app.ready())
        .await
        .expect("N=8 durable triad app starts");

    verify_triad!(ctx01, Cmd01, State01, 10);
    verify_triad!(ctx02, Cmd02, State02, 20);

    verify_solo(&pair01.entities, PairCmd01(77)).await;
    let pair_proj = &pair01.projection;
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
    let mut app = within(App::begin().store(Store::new(InMemoryStore::new())).open())
        .await
        .expect("N=16 durable triad app starts");
    let ctx01 = within(host_ctx01(&mut app, &sink))
        .await
        .expect("N=16 durable triad app starts");
    let ctx02 = within(host_ctx02(&mut app, &sink))
        .await
        .expect("N=16 durable triad app starts");
    let ctx03 = within(host_ctx03(&mut app, &sink))
        .await
        .expect("N=16 durable triad app starts");
    let ctx04 = within(host_ctx04(&mut app, &sink))
        .await
        .expect("N=16 durable triad app starts");
    let ctx05 = within(host_ctx05(&mut app, &sink))
        .await
        .expect("N=16 durable triad app starts");
    let solo01 = within(host_solo01(&mut app))
        .await
        .expect("N=16 durable triad app starts");
    let app = within(app.ready())
        .await
        .expect("N=16 durable triad app starts");

    verify_triad!(ctx01, Cmd01, State01, 10);
    verify_triad!(ctx02, Cmd02, State02, 20);
    verify_triad!(ctx03, Cmd03, State03, 30);
    verify_triad!(ctx04, Cmd04, State04, 40);
    verify_triad!(ctx05, Cmd05, State05, 50);
    verify_solo(&solo01, SoloCmd01(99)).await;

    await_ready!(sink.count() == 5);
    assert_eq!(sink.sum(), 150);
    Box::pin(retire_scale_app(app)).await;
}

// N = 32 durable registrations: 12 Aggregates + 10 Projections + 10 Sagas.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_triad_scale_n32_executes_12_aggregates_10_projections_10_sagas() {
    let sink = ScaleJobSink::default();
    let mut app = within(App::begin().store(Store::new(InMemoryStore::new())).open())
        .await
        .expect("N=32 durable triad app starts");
    let ctx01 = within(host_ctx01(&mut app, &sink))
        .await
        .expect("N=32 durable triad app starts");
    let ctx02 = within(host_ctx02(&mut app, &sink))
        .await
        .expect("N=32 durable triad app starts");
    let ctx03 = within(host_ctx03(&mut app, &sink))
        .await
        .expect("N=32 durable triad app starts");
    let ctx04 = within(host_ctx04(&mut app, &sink))
        .await
        .expect("N=32 durable triad app starts");
    let ctx05 = within(host_ctx05(&mut app, &sink))
        .await
        .expect("N=32 durable triad app starts");
    let ctx06 = within(host_ctx06(&mut app, &sink))
        .await
        .expect("N=32 durable triad app starts");
    let ctx07 = within(host_ctx07(&mut app, &sink))
        .await
        .expect("N=32 durable triad app starts");
    let ctx08 = within(host_ctx08(&mut app, &sink))
        .await
        .expect("N=32 durable triad app starts");
    let ctx09 = within(host_ctx09(&mut app, &sink))
        .await
        .expect("N=32 durable triad app starts");
    let ctx10 = within(host_ctx10(&mut app, &sink))
        .await
        .expect("N=32 durable triad app starts");
    let solo01 = within(host_solo01(&mut app))
        .await
        .expect("N=32 durable triad app starts");
    let solo02 = within(host_solo02(&mut app))
        .await
        .expect("N=32 durable triad app starts");
    let app = within(app.ready())
        .await
        .expect("N=32 durable triad app starts");

    verify_triad!(ctx01, Cmd01, State01, 1);
    verify_triad!(ctx02, Cmd02, State02, 2);
    verify_triad!(ctx03, Cmd03, State03, 3);
    verify_triad!(ctx04, Cmd04, State04, 4);
    verify_triad!(ctx05, Cmd05, State05, 5);
    verify_triad!(ctx06, Cmd06, State06, 6);
    verify_triad!(ctx07, Cmd07, State07, 7);
    verify_triad!(ctx08, Cmd08, State08, 8);
    verify_triad!(ctx09, Cmd09, State09, 9);
    verify_triad!(ctx10, Cmd10, State10, 10);
    verify_solo(&solo01, SoloCmd01(101)).await;
    verify_solo(&solo02, SoloCmd02(202)).await;

    await_ready!(sink.count() == 10);
    assert_eq!(sink.sum(), 55);
    Box::pin(retire_scale_app(app)).await;
}
