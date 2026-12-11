//! A durable `mnesis` aggregate hosted as a native Entity over embedded Fjall.
//!
//! `durable-entity <directory> [hold]` commits one `bump`, prints the committed
//! total, then (with `hold`) waits to be killed. Restarting on the same directory
//! continues from the committed total.

mod counter;

use core::num::NonZeroU64;
use std::env;
use std::future;

use bombay::durable::{
    Answer, CommandGeneration, CommandOffer, ConfirmedAnswer, Decision, DurableCall, DurableEntity,
    DurableRequest, Mnesis, Outcome, Resolution,
};
use bombay::entity::EntityId;
use bombay::prelude::*;
use counter::CounterModel;
use mnesis_fjall::FjallStore;
use mnesis_store::RawEventStore;
use mnesis_store::bytes::Bytes;

type Port = Mnesis<FjallStore, CounterModel>;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn core::error::Error>> {
    let mut args = env::args().skip(1);
    let directory = args.next().expect("a store directory");
    let hold = args.next().is_some_and(|mode| mode == "hold");
    let store = FjallStore::builder(directory)
        .open()
        .expect("open Fjall")
        .into_store();
    let port = Port::local(store, CounterModel::default());
    let id = EntityId::new("counter".to_owned());
    let first = CommandGeneration::new(NonZeroU64::MIN);
    port.advance(&id, first, None)
        .await
        .expect("open the window");
    let issued = port.issue(&id).await.expect("issue a command id");
    let command = CommandOffer::new(issued, Bytes::from_static(b"bump"));

    let app = App::new()
        .entities(DurableEntity::new(port))
        .start()
        .await?;
    let counters = app.entities::<DurableEntity<Port>, _>();
    let answer = counters
        .entity(id.into_inner())
        .call(&app, |reply| {
            DurableCall::new(DurableRequest::execute(command), reply)
        })
        .await
        .expect("the entity answers");
    let Answer::Outcome(Outcome {
        result:
            Resolution::Committed {
                answer:
                    ConfirmedAnswer {
                        decision: Decision::Changed(total),
                        ..
                    },
                ..
            },
        ..
    }) = answer
    else {
        panic!("the bump did not commit")
    };
    println!("committed {total}");
    // A held process keeps the application and its Fjall store open for the kill.
    if hold {
        future::pending::<()>().await;
    }
    app.shutdown().await?;
    Ok(())
}
