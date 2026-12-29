//! Laws of a table projection that several replicas host and one of them applies.

use core::convert::Infallible;
use core::pin::pin;
use core::time::Duration;
use std::sync::Arc;

use mnesis::{DomainEvent, Message, Version};
use mnesis_store::bytes::Bytes;
use mnesis_store::table::StateTableStore;
use mnesis_store::{JsonCodec, StreamKey, pending_envelope};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep};

use super::cluster::{SharedStore, row_key, serve_table};
use super::history;
use super::scripted_store::{CallOrigin, ScriptedStore, StoreScript};
use crate::durable::fault_escalation::{StoreFaultEscalation, StoreFaultMonitor};
use crate::durable::mnesis_port::Streams;
use crate::durable::projection::worker::{FollowEnd, FollowGoal, ProjectionFailure};
use crate::durable::table_projection::DeclaredTableChannel;
use crate::durable::table_projection::worker::TableProjectionWorker;
use crate::durable::{
    ProjectedEvent, ProjectionStatus, ProjectionTables, ProtocolName, SinkRef, StateTableSchema,
    TableChangeset, TableProjectionHosting, TableProjectionOwner, TableProjector,
};

const TTL: Duration = Duration::from_secs(6);

#[derive(Debug, Deserialize, Serialize)]
struct Sold {
    cents: u64,
}

impl Message for Sold {}

impl DomainEvent for Sold {
    fn name(&self) -> &'static str {
        "sold"
    }
}

struct Sales;

impl StateTableSchema for Sales {
    const NAME: &'static str = "sales";
}

/// Adds up every sale in one row. Applying an event twice would show.
struct SalesTotal;

impl TableProjector for SalesTotal {
    type Event = Sold;
    type Tables = Sales;
    type Error = Infallible;

    async fn plan_batch(
        &self,
        tables: &ProjectionTables<'_, Sales>,
        batch: &[ProjectedEvent<Sold>],
    ) -> Result<TableChangeset<Sales>, Infallible> {
        let mut changes = TableChangeset::new();
        // An interrupted read voids the plan.
        let Ok(stored) = tables.get::<Sales, _>(&row_key("total")).await else {
            return Ok(changes);
        };
        let before = stored.map_or(0, |row| total_in(&row.value));
        let total: u64 = before + batch.iter().map(|sold| sold.event.cents).sum::<u64>();
        let value = Bytes::copy_from_slice(&total.to_be_bytes());
        changes.on::<Sales, _>().put(row_key("total"), value, None);
        Ok(changes)
    }
}

fn total_in(row: &[u8]) -> u64 {
    u64::from_be_bytes(row.try_into().expect("a total is eight bytes"))
}

type Ended = Result<FollowEnd, ProjectionFailure>;

struct Replica {
    sales: SinkRef<Sales>,
    script: StoreScript,
    follower: JoinSet<Ended>,
    stop: watch::Sender<()>,
    _custodians: JoinSet<()>,
}

impl Replica {
    async fn start(shared: &SharedStore) -> Self {
        let (store, script) = ScriptedStore::over(shared.rows.clone());
        let monitor = Arc::new(StoreFaultMonitor::new(
            StoreFaultEscalation::ReturnErrorOnly,
        ));
        let mut custodians = JoinSet::new();
        let table = StreamKey::from_slice(Sales::NAME.as_bytes());
        let route = serve_table(&mut custodians, &store, table, &monitor);
        let streams = Streams::<()>::Dedicated;
        let hosting = TableProjectionHosting::new(
            ProtocolName::try_from(Box::<str>::from("sales")).expect("a valid name"),
            TableProjectionOwner::ClusterLease { lease_ttl: TTL },
            SalesTotal,
        );
        let checkpoint = hosting.checkpoint_id(&streams);
        let lease = hosting
            .lease(&streams, &checkpoint)
            .expect("a valid lease")
            .expect("the owner elects a replica");
        let selection = hosting.selection(&streams).expect("a valid filter");
        let mut worker = TableProjectionWorker::open(
            store,
            Arc::new(JsonCodec::default()),
            hosting,
            checkpoint,
            selection,
            vec![DeclaredTableChannel {
                schema_name: Sales::NAME,
                route,
            }],
            pin!(core::future::pending()),
        )
        .await
        .expect("the store answers")
        .expect("nothing stops the start")
        .elected_by(lease);
        let sales = worker.reader();
        let started = worker
            .follow(FollowGoal::LiveTail, pin!(core::future::pending()))
            .await;
        assert_eq!(started.ok(), Some(FollowEnd::ReachedLiveTail));
        let (stop, mut stopped) = watch::channel(());
        let mut follower = JoinSet::new();
        follower.spawn(async move {
            let stopped = pin!(async move {
                let _requested = stopped.changed().await;
            });
            worker.follow(FollowGoal::StopRequest, stopped).await
        });
        Self {
            sales,
            script,
            follower,
            stop,
            _custodians: custodians,
        }
    }

    fn status(&self) -> ProjectionStatus {
        self.sales.status()
    }

    async fn caught_up(&self) {
        self.sales
            .catch_up(5 * TTL)
            .await
            .expect("the projection goes on");
    }

    fn checkpoints(&self) -> usize {
        self.script
            .committed()
            .iter()
            .filter(|call| call.origin == CallOrigin::Checkpoint)
            .count()
    }

    /// Stop as an application does.
    async fn stop(&mut self) -> Ended {
        self.stop.send_replace(());
        self.follower
            .join_next()
            .await
            .expect("the follower runs")
            .expect("the follower ends by itself")
    }
}

async fn sell(shared: &SharedStore, stream: &str, cents: u64) {
    let event = serde_json::to_vec(&Sold { cents }).expect("a sale encodes");
    let envelope = pending_envelope(Version::INITIAL)
        .event_type("sold")
        .payload(Bytes::from(event))
        .build()
        .expect("a bounded event");
    let stream = StreamKey::from_slice(stream.as_bytes());
    history(&shared.rows, &stream, &[envelope]).await;
}

async fn total(shared: &SharedStore) -> u64 {
    shared
        .rows
        .get_entry(
            &StreamKey::from_slice(Sales::NAME.as_bytes()),
            &row_key("total"),
        )
        .await
        .expect("the store answers")
        .map_or(0, |row| total_in(&row.value))
}

/// Let every replica look at the log and the lease.
async fn pass(time: Duration) {
    let until = Instant::now() + time;
    while Instant::now() < until {
        sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(start_paused = true)]
async fn one_replica_applies_and_the_other_stands_by() {
    let shared = SharedStore::new();
    sell(&shared, "s1", 5).await;
    let first = Replica::start(&shared).await;
    let second = Replica::start(&shared).await;
    assert_eq!(total(&shared).await, 5);
    sell(&shared, "s2", 7).await;
    // A standby's readers wait for the elected replica's commit.
    second.caught_up().await;
    assert_eq!(total(&shared).await, 12);
    pass(5 * TTL).await;
    sell(&shared, "s3", 1).await;
    first.caught_up().await;
    assert_eq!(total(&shared).await, 13);
    assert_eq!(
        [first.status(), second.status()],
        [ProjectionStatus::Live, ProjectionStatus::Standby]
    );
    assert_eq!(second.checkpoints(), 0);
}

#[tokio::test(start_paused = true)]
async fn the_standby_takes_over_once_the_lease_of_a_dead_replica_expires() {
    let shared = SharedStore::new();
    let first = Replica::start(&shared).await;
    let second = Replica::start(&shared).await;
    sell(&shared, "s1", 5).await;
    first.caught_up().await;
    drop(first);
    let died = Instant::now();
    sell(&shared, "s2", 7).await;
    second.caught_up().await;
    let waited = died.elapsed();
    assert!(
        waited <= TTL + TTL / 3 + Duration::from_secs(1),
        "the standby took over after {waited:?}"
    );
    assert_eq!(total(&shared).await, 12);
    assert_eq!(second.status(), ProjectionStatus::Live);
}

#[tokio::test(start_paused = true)]
async fn a_replica_that_stops_hands_the_projection_over_early() {
    let shared = SharedStore::new();
    let mut first = Replica::start(&shared).await;
    let second = Replica::start(&shared).await;
    sell(&shared, "s1", 5).await;
    first.caught_up().await;
    assert_eq!(first.stop().await.ok(), Some(FollowEnd::StopRequested));
    let left = Instant::now();
    sell(&shared, "s2", 7).await;
    second.caught_up().await;
    assert!(left.elapsed() < TTL / 2, "it took {:?}", left.elapsed());
    assert_eq!(total(&shared).await, 12);
}

#[tokio::test(start_paused = true)]
async fn a_deposed_replica_cannot_commit_and_stands_by() {
    let shared = SharedStore::new();
    let first = Replica::start(&shared).await;
    sell(&shared, "s1", 5).await;
    first.caught_up().await;
    let applied = first.checkpoints();
    // The store sees the lease expire, while the first replica believes that it holds it.
    first.script.hold_intake();
    sell(&shared, "s2", 7).await;
    sleep(Duration::from_millis(10)).await;
    shared.clock.put_ahead(TTL);
    let second = Replica::start(&shared).await;
    second.caught_up().await;
    assert_eq!(total(&shared).await, 12);

    first.script.release_intake();
    sell(&shared, "s3", 1).await;
    second.caught_up().await;
    first.caught_up().await;
    assert_eq!(total(&shared).await, 13);
    assert_eq!(first.checkpoints(), applied);
    assert_eq!(
        [first.status(), second.status()],
        [ProjectionStatus::Standby, ProjectionStatus::Live]
    );
}

#[tokio::test(start_paused = true)]
async fn replicas_that_start_at_once_elect_one() {
    let shared = SharedStore::new();
    for sale in 0..10 {
        sell(&shared, &format!("s{sale}"), 1).await;
    }
    let (first, second, third) = tokio::join!(
        Replica::start(&shared),
        Replica::start(&shared),
        Replica::start(&shared)
    );
    let replicas = [first, second, third];
    for replica in &replicas {
        replica.caught_up().await;
    }
    assert_eq!(total(&shared).await, 10);
    let live = replicas
        .iter()
        .filter(|replica| replica.status() == ProjectionStatus::Live)
        .count();
    assert_eq!(live, 1);
}
