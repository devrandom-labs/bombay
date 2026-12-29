//! Laws of event-sourced entities that the nodes of a shard group share.

use core::num::NonZeroU64;
use core::time::Duration;
use std::sync::Arc;

use bombay_durable_drivers::memory::InMemoryStore;
use tokio::runtime::Handle;
use tokio::time::{Instant, sleep};

use super::Counter;
use super::cluster::{Node, Placement, SHARDS, SharedStore, TTL};
use super::native::{CHANGE, Command, Observations, Wallet, WalletPort, local};
use crate::address::ApplicationAddresses;
use crate::application::MailboxCapacity;
use crate::domain::placement::shard_for_key;
use crate::durable::family_port::{FamilyHandle, HostedFamily};
use crate::durable::{
    AuthorityError, Entities, EntityError, EntityRef, HostingEpoch, Resolution, ShardRefusal,
};
use crate::entity::durable::DurableEntity;
use crate::entity::{DirectoryConfig, EntityCapacity, EntityHost, InstalledEntityFamily};
use crate::topology::AppSpaces;

type Port = WalletPort<InMemoryStore>;

/// The wallets of one node, placed like the node's other families.
struct Wallets {
    entities: Entities<Wallet<String>>,
    decided: Arc<Observations>,
    _residents: InstalledEntityFamily<DurableEntity<Port>>,
}

impl Wallets {
    fn on(node: &Node, shared: &SharedStore) -> Self {
        let port: Port = local(shared.rows.clone()).placed_by(node.placement.clone());
        let allocations = ApplicationAddresses::new();
        let residents = InstalledEntityFamily::install(
            DurableEntity::new(port.clone()),
            DirectoryConfig::default(),
            EntityCapacity::standard(),
            Arc::new(AppSpaces::default()),
            &EntityHost {
                allocations: allocations.clone(),
                executor: Handle::current(),
                mailbox_capacity: MailboxCapacity::default(),
                identity: None,
            },
        );
        let family = HostedFamily::new(residents.entities(), port, allocations);
        Self {
            entities: Entities::new(FamilyHandle::new(family)),
            decided: Arc::new(Observations::default()),
            _residents: residents,
        }
    }

    fn wallet(&self, id: &str) -> EntityRef<Wallet<String>> {
        self.entities.get(id)
    }

    async fn change(&self, id: &str) -> Result<(), EntityError<Wallet<String>>> {
        let command = Command::of(CHANGE, &self.decided);
        self.wallet(id).handle(command).await.map(drop)
    }
}

/// The refusal by which a node declines an entity of a shard it does not hold.
fn refusal<Answer>(answer: Result<Answer, EntityError<Wallet<String>>>) -> Option<ShardRefusal> {
    match answer {
        Err(EntityError::Store(stopped)) => match *stopped {
            Resolution::Authority(AuthorityError::Shard(refusal)) => Some(refusal),
            _ => None,
        },
        _ => None,
    }
}

const ID: &str = "wallet";

#[tokio::test(start_paused = true)]
async fn only_the_node_that_holds_the_shard_runs_an_aggregates_commands() {
    let shared = SharedStore::new();
    let nodes = [
        Node::start(&shared, "first", &Placement::clustered()),
        Node::start(&shared, "second", &Placement::clustered()),
    ];
    sleep(3 * TTL).await;
    let hosted = nodes.each_ref().map(|node| Wallets::on(node, &shared));
    let mut ran = Vec::new();
    let mut named = Vec::new();
    for (name, wallets) in ["first", "second"].into_iter().zip(&hosted) {
        match wallets.change(ID).await {
            Ok(()) => ran.push(name),
            refused => {
                let Some(ShardRefusal::NotOwned { shard, owner }) = refusal(refused) else {
                    panic!("{name} must name the owner");
                };
                assert_eq!(shard, shard_for_key(ID.as_bytes(), SHARDS));
                assert_eq!(wallets.decided.decisions(), 0);
                named.extend(owner.and_then(|owner| owner.endpoint().map(str::to_owned)));
            }
        }
    }
    assert_eq!(ran.len(), 1);
    assert_eq!(named, ran);
}

#[tokio::test(start_paused = true)]
async fn a_new_owner_claims_the_stream_and_fences_the_zombies_writer() {
    let shared = SharedStore::new();
    let mut first = Node::start(&shared, "first", &Placement::clustered());
    let zombie = Wallets::on(&first, &shared);
    zombie.change(ID).await.expect("the only node serves all");
    let claimed = zombie.wallet(ID).hosting_epoch().await;
    let claimed = claimed.expect("the resident answers");
    assert_eq!(claimed, Some(HostingEpoch::new(NonZeroU64::MIN)));

    first.freeze_leases().await;
    shared.clock.put_ahead(TTL);
    let second = Node::start(&shared, "second", &Placement::clustered());
    let owner = Wallets::on(&second, &shared);
    let deadline = Instant::now() + 2 * TTL;
    while let Err(refused) = owner.change(ID).await {
        assert!(Instant::now() < deadline, "never served: {refused:?}");
        sleep(Duration::from_millis(50)).await;
    }
    assert!(owner.wallet(ID).hosting_epoch().await.expect("it answers") > claimed);

    // The zombie still believes that it holds the shard, so only the epoch stops it.
    let answer = zombie.change(ID).await;
    let Err(EntityError::Store(stopped)) = &answer else {
        panic!("the zombie must not commit: {answer:?}");
    };
    assert!(
        matches!(
            **stopped,
            Resolution::Authority(AuthorityError::Stale { .. })
        ),
        "{answer:?}"
    );
    assert_eq!(zombie.decided.decisions(), 1);
    let state = owner.wallet(ID).state().await;
    assert_eq!(state.ok(), Some(Counter(2)));
}

#[tokio::test(start_paused = true)]
async fn a_node_that_left_its_group_refuses_commands_and_reads() {
    let shared = SharedStore::new();
    let mut first = Node::start(&shared, "first", &Placement::clustered());
    let wallets = Wallets::on(&first, &shared);
    wallets.change(ID).await.expect("the only node serves all");
    first.leave().await;
    let left = refusal(wallets.change(ID).await);
    assert!(left.is_some(), "a node that left serves nothing");
    let state = wallets.wallet(ID).state().await;
    assert!(refusal(state).is_some());
}
