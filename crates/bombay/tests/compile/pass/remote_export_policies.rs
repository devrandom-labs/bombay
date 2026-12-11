use bombay::actors::ActorExt;
use bombay::behavior::Never;
use bombay::ports::identity::{AuthorizationPolicy, Identity, IdentityPort, OperationName, VerifiedEvidence};
use bombay::remote::{CallbackExportInputs,
    Attempt, Export, ExportLimits, ExportProtocol, IdentityExportConfig, Network, NodeParts,
    SubmissionPermission, json, reply, stop, submission,
};
use bombay::prelude::StopOnShutdown;
use bombay::{App, MailAddr, RunningApp, TrySendError};
use std::error::Error;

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
    let mut export = Export::new(
        CallbackExportInputs {
            key: protocol::KEY.to_owned(),
            limits: counts,
            json_limits: framing,
            decode: |bytes: &[u8]| serde_json::from_slice::<protocol::Request>(bytes),
            verify: async |bytes: &[u8], proof: &[u8]| configured.verify(Purpose::Request, bytes, proof),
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
    let withdraw = export
        .take_withdrawal()
        .expect("a fresh export retains its unique withdrawal authority");
    let mut node = node.exports::<StopOnShutdown<counter::Counter>, _, _, _, _>(export, async |application| {
        Ok::<_, Never>(application.root().established_recipient())
    });
    let outcome = node
        .run_with(async move |_: &RunningApp<_, _>| {
            withdraw().await.map(|withdrawal| {
                withdrawal?;
                Ok::<(), Box<dyn Error + Send + Sync>>(())
            })
        })
        .await
        .unwrap_or_else(|original| {
            drop(original);
            panic!("the supplied host executes the actual Counter")
        });
    // This is a compile-only consumer. No native/runtime evidence is claimed.
    let NodeParts {
        exports: export,
        binding: _,
        close: _,
        execution_poll_panic: _,
        execution_disposal_panics: _,
        withdrawal_poll_panic: _,
        withdrawal_disposal_panic: _,
    } = node.into_parts().expect("legacy Export handoff");
    drop((outcome, export.into_parts()));
}

fn main() {
    let _construction = configured;
}

enum Increment {
    Step,
    Pulse,
}

#[expect(dead_code, reason = "type-check downstream typed Export construction and handoff")]
fn configured_identity<Provider, Policy, Codec>(
    config: IdentityExportConfig,
    codec: Codec,
    identity: Identity<Provider, Policy>,
) where
    Provider: IdentityPort,
    Policy: AuthorizationPolicy,
    Codec: ExportProtocol<Input = Increment>,
{
    let encode = |_: &VerifiedEvidence,
                  _: &Attempt<Result<(), TrySendError<counter::CounterMessage>>>| {
        Ok::<_, Never>(Box::<[u8]>::from(b"{}".as_slice()))
    };
    let step = submission::<_, counter::Counter, _, _>(
        |input| match input {
            Increment::Step => Ok(|| counter::CounterMessage::Increment),
            other => Err(other),
        },
        encode,
    )
    .with_operation(
        OperationName::try_from(Box::<str>::from("step")).unwrap(),
        SubmissionPermission::Send,
    );
    let pulse = submission::<_, counter::Counter, _, _>(
        |input| match input {
            Increment::Pulse => Ok(|| counter::CounterMessage::Increment),
            other => Err(other),
        },
        encode,
    )
    .with_operation(
        OperationName::try_from(Box::<str>::from("pulse")).unwrap(),
        SubmissionPermission::Send,
    );
    let export = Export::with_identity(config, (step, pulse), codec, identity);
    let (_, _, _, _, _, requests) = export.into_parts();
    for request in requests {
        drop(request.try_into_parts());
    }
}
