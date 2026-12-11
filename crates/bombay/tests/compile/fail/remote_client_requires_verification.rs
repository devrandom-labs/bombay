use bombay::actors::ActorExt;
use bombay::behavior::{Never, User};
use bombay::prelude::StopOnShutdown;
use bombay::remote::{CallbackClientInputs, Client, ClientLimits, Network, json};
use bombay::timing::ReceiveTimeout;
use bombay::{App, MailAddr, RunningApp};
use futures_util::future::Either;
use std::time::Duration;

#[path = "../../../../../examples/remote-counter/src/counter.rs"]
#[expect(
    dead_code,
    reason = "the fixture reuses the actual nominal Counter protocol"
)]
mod counter;
#[path = "../../../../../examples/remote-counter/src/deployment.rs"]
#[expect(
    dead_code,
    reason = "the fixture consumes an already validated actual finite deployment"
)]
mod deployment;
#[path = "../../../../../examples/remote-counter/src/protocol.rs"]
#[expect(
    dead_code,
    reason = "the fixture type-checks the actual caller and wire functions"
)]
mod protocol;

use deployment::{Deployment, Operation, Purpose, Receipt};
use protocol::{Caller, Journey, Requests, Results};

type Customer = StopOnShutdown<ReceiveTimeout<Caller>>;

async fn configured(
    network: Network,
    configured: &Deployment,
    counts: ClientLimits,
    framing: json::Limits,
    wait: Duration,
) {
    let application = App::new();
    let requests = application
        .external::<Requests>()
        .expect("actual request source");
    let results = application
        .external::<Results>()
        .expect("actual domain result port");
    let caller = Caller {
        service: requests.recipient(),
        results: results.recipient(),
        journey: Journey::Increment,
    }
    .with_receive_timeout(wait, Caller::expire)
    .stop_on_shutdown();
    let node = application
        .actor(caller)
        .open_node(network)
        .await
        .unwrap_or_else(|original| {
            drop(original);
            panic!("the supplied native configuration opens")
        });
    let client = Client::new(
        requests,
        CallbackClientInputs {
            key: protocol::KEY.to_owned(),
            limits: counts,
            json_limits: framing,
            timeout: wait,
            encode: |original: &User<MailAddr, Operation>, _: &str, _: MailAddr| {
                let grant = configured
                    .metadata(original.message)
                    .map_err(Either::Left)?;
                protocol::request(grant, original.message)
                    .map(Some)
                    .map_err(Either::Right)
            },
            protect: async |bytes: &[u8], _: &User<MailAddr, Operation>| {
                configured.protect(Purpose::Request, bytes)
            },
            decode: |receipt: &Receipt, bytes: &[u8], original: &User<MailAddr, Operation>| {
                let parsed: protocol::Response =
                    serde_json::from_slice(bytes).map_err(|cause| protocol::Refusal::Json { cause })?;
                if parsed.bombay != *receipt.metadata()
                    || parsed.kind != Purpose::Reply
                    || parsed.operation != receipt.operation()
                    || original.message != parsed.operation
                {
                    return Err(protocol::Refusal::Scope);
                }
                Ok(protocol::Reply {
                    operation: parsed.operation,
                    sequence: parsed.bombay.request_sequence,
                    value: parsed.value,
                })
            },
            current_request: |original: &User<MailAddr, Operation>, runtime: &str, target: MailAddr| {
                if original.from == target
                    && configured.caller().runtime == runtime
                    && configured.caller().actor == target.0
                {
                    Ok(())
                } else {
                    Err(protocol::Refusal::Scope)
                }
            },
            current_reply: |receipt: &Receipt,
             original: &User<MailAddr, Operation>,
             runtime: &str,
             target: MailAddr| {
                let grant = configured.metadata(receipt.operation())?;
                if original.from == target
                    && configured.caller().runtime == runtime
                    && configured.caller().actor == target.0
                    && receipt.metadata() == grant
                    && original.message == receipt.operation()
                {
                    Ok(())
                } else {
                    Err(deployment::Refusal::Scope)
                }
            },
        },
    );
    let mut node = node.exports::<Customer, _, _, _, _>(client, async |application| {
        Ok::<_, Never>(application.root().established_recipient())
    });
    let outcome = node.run_with(async |_: &RunningApp<_, _>| ()).await.unwrap_or_else(|original| {
        drop(original);
        panic!("the supplied host executes the actual caller")
    });
    // This is a compile-only consumer. No native/runtime evidence is claimed.
    drop((outcome, node, results));
}

fn main() {
    let _construction = configured;
}
