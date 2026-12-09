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
    DurableProtocol, DurableRequest, Mnesis, Outcome, Resolution,
};
use bombay::entity::EntityId;
use bombay::prelude::*;
use bombay::{ActorSpace, Hosted};
use counter::CounterModel;
use mnesis_fjall::FjallStore;
use mnesis_store::RawEventStore;
use mnesis_store::bytes::Bytes;

#[derive(Clone, Copy)]
struct Counters;

type Port = Mnesis<FjallStore, CounterModel>;
type Spaces = Hosted<ActorSpace<DurableProtocol<Port>>>;

#[tokio::main(flavor = "current_thread")]
async fn main() {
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
    Application::hosted()
        .entities(Counters, DurableEntity::<_, Spaces>::new(port))
        .run_with(|application| async move {
            let answer = application
                .entities(Counters)
                .entity(id.into_inner())
                .call(&application, |reply| {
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
            application.shutdown().expect("shutdown admitted");
        })
        .await
        .unwrap_or_else(|_| panic!("the application starts"))
        .try_into_completed()
        .unwrap_or_else(|_| panic!("the work completes"))
        .retirement
        .cleanup()
        .as_ref()
        .expect("clean retirement");
}
