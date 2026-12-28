//! Payouts that a job queue applies once, stores as a statement and announces.

use core::convert::Infallible;
use core::num::NonZeroUsize;
use core::time::Duration;

use bombay::durable::{Enqueued, Entities, EntityError};
use bombay::{PubSubError, prelude::*, time::timeout};
use mnesis::{AggregateState, DomainEvent, Events, Handle};
use mnesis_inmemory::InMemoryStore;
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize, DomainEvent)]
enum Movement {
    Credited(u64),
}

#[derive(Clone, Debug)]
struct Balance(u64);

impl AggregateState for Balance {
    type Event = Movement;
    fn initial() -> Self {
        Self(0)
    }
    fn apply(self, Movement::Credited(cents): &Movement) -> Self {
        Self(self.0 + cents)
    }
}

#[mnesis::aggregate(state = Balance, error = Infallible, id = String)]
struct Account;

struct Credit(u64);
impl Handle<Credit> for Account {
    fn handle(_: &Balance, Credit(cents): Credit) -> Result<Option<Events<Movement>>, Infallible> {
        Ok(Some(Events::new(Movement::Credited(cents))))
    }
}

/// The latest balance of one account, stored whole; writing it again is safe.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct Statement(u64);

impl DurableState for Statement {
    const NAME: &'static str = "statements";
    type Id = String;
    type Error = Infallible;
    fn key(id: &String) -> TableKey {
        TableKey::try_from(id.as_bytes()).expect("an account name is a short key")
    }
}

impl StateCommand<Self> for Statement {
    type Reply = ();
    fn decide(self, _: Option<&Self>) -> Result<StateEffect<Self, ()>, Infallible> {
        Ok(StateEffect::persist(self, ()))
    }
}

#[derive(Deserialize, Serialize)]
struct Payout {
    to: String,
    cents: u64,
}

struct Payouts;
impl JobQueueSchema for Payouts {
    const NAME: &'static str = "payouts";
    type Payload = Payout;
}

#[derive(Debug, thiserror::Error)]
enum PayoutError {
    #[error(transparent)]
    Account(#[from] EntityError<Account>),
    #[error(transparent)]
    Statement(#[from] DurableStateError<Infallible>),
    #[error(transparent)]
    Announcement(#[from] PubSubError),
}

struct Payer {
    accounts: Entities<Account>,
    statements: StateEntities<Statement>,
    hub: PubSubRef<String, u64>,
}

impl JobWorker<Payouts> for Payer {
    type Error = PayoutError;

    async fn run(&self, attempt: JobAttempt<Payout>) -> Result<JobOutcome, PayoutError> {
        let (delivery, Payout { to, cents }) = attempt.into_parts();
        let recipient = self.accounts.get(to.clone());
        // Applies once: a second attempt is answered from its record.
        let _applied = recipient.handle_job(&delivery, Credit(cents)).await?;
        let Balance(cents) = recipient.state().await?;
        let kept = self.statements.get(to.clone());
        kept.ask(Statement(cents)).await?;
        let _offered = self.hub.publish(to, cents).await?;
        Ok(JobOutcome::Done)
    }
}

#[bombay::main(current_thread)]
async fn main() -> Result<(), Box<dyn core::error::Error>> {
    let timings = JobTimings::standard(Duration::from_secs(30))?;
    let app = App::new()
        .store(InMemoryStore::new())
        .actor(Account)
        .durable_state(DurableStateHosting::<Statement>::new())
        .pubsub(PubSubHosting::<String, u64>::default())
        .job_queue_with(move |started| {
            let payer = Payer {
                accounts: started.entities(),
                statements: started.durable_states(),
                hub: started.pubsub(),
            };
            JobQueueHosting::<Payouts, _>::new(payer, timings)
        })
        .start()
        .await?;

    let hub: PubSubRef<String, u64> = app.pubsub();
    let to = String::from("alice");
    let mut balances = hub.subscribe(to.clone(), NonZeroUsize::MIN).await?;
    let payouts: JobQueue<Payouts> = app.job_queue();
    let queued = payouts.enqueue(JobDraft::new(Payout { to, cents: 500 }));
    assert!(matches!(queued.await?, Enqueued::Created(_)));
    let announced = timeout(Duration::from_secs(10), balances.recv()).await?;
    let balance = announced.expect("the hub is running").value;
    let statements: StateEntities<Statement> = app.durable_states();
    let stored = statements.get("alice").read().await?;
    assert_eq!((balance, stored), (500, Some(Statement(500))));
    println!("alice holds {balance} cents");
    app.shutdown().await?;
    Ok(())
}
