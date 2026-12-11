use bombay::actors::ActorExt;
use bombay::behavior::Never;
use bombay::remote::{CallbackExportInputs, Export, ExportLimits, Network, json, reply, stop};
use bombay::prelude::StopOnShutdown;
use bombay::{App, MailAddr, RunningApp};

#[path = "../../../../../examples/remote-counter/src/counter.rs"]
#[expect(
    dead_code,
    reason = "the fixture reuses actual nominal Counter operations"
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
    reason = "the fixture reuses the actual typed operation declarations and wire functions"
)]
mod protocol;

use deployment::{Deployment, Purpose, Receipt};

async fn configured(
    network: Network,
    configured: &Deployment,
    counts: ExportLimits,
    framing: json::Limits,
) {
    let node = App::new()
        .actor(counter::Counter::new().stop_on_shutdown())
        .open_node(network)
        .await
        .unwrap_or_else(|original| {
            drop(original);
            panic!("the supplied native configuration opens")
        });
    let current = |receipt: &Receipt, runtime: &str, target: MailAddr| {
        let grant = configured.metadata(receipt.operation())?;
        if receipt.metadata() == grant
            && grant.runtime_generation.as_ref() == runtime
            && grant.actor_generation == target.0
        {
            Ok(())
        } else {
            Err(deployment::Refusal::Scope)
        }
    };
    let export = Export::new(
        CallbackExportInputs {
            key: protocol::KEY.to_owned(),
            limits: counts,
            json_limits: framing,
            decode: |bytes: &[u8]| serde_json::from_slice::<protocol::Request>(bytes),
            protect: async |bytes: &[u8], receipt: &Receipt| {
                let parsed: protocol::Response = serde_json::from_slice(bytes)
                    .map_err(|cause| deployment::Refusal::Json { cause })?;
                if parsed.bombay != *receipt.metadata()
                    || parsed.operation != receipt.operation()
                    || parsed.kind != Purpose::Reply
                {
                    return Err(deployment::Refusal::Scope);
                }
                configured.protect(Purpose::Reply, bytes)
            },
            same_request: |left: &Receipt, right: &Receipt| {
                left.operation() == right.operation() && left.metadata() == right.metadata()
            },
            current_request: &current,
            current_reply: &current,
        },
        (
            reply(protocol::increment, protocol::processed),
            (
                reply(protocol::read, protocol::value),
                stop(protocol::stop, protocol::stopped),
            ),
        ),
    );
    let mut node = node.exports::<StopOnShutdown<counter::Counter>, _, _, _, _>(export, async |application| {
        Ok::<_, Never>(application.root().established_recipient())
    });
    let outcome = node.run_with(async |_: &RunningApp<_, _>| ()).await.unwrap_or_else(|original| {
        drop(original);
        panic!("the supplied host executes the actual Counter")
    });
    // This is a compile-only consumer. No native/runtime evidence is claimed.
    drop((outcome, node));
}

fn main() {
    let _construction = configured;
}
