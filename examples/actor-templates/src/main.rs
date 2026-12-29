//! Select a standalone actor template and compose its timer and shutdown policies.

use core::time::Duration;

use bombay::behavior::MessageProtocol;
use bombay::prelude::*;
use processor::{ProcessorMessage, ProcessorPhase, ProcessorState, transition};

mod processor;

#[bombay::main(current_thread)]
async fn main() -> Result<(), Box<dyn core::error::Error>> {
    let mut app = App::begin().open().await?.ready().await?;
    // A template stack built from closures has no type to register and look
    // up by, so it is launched and reached through the returned endpoint.
    let timed = app
        .launch(
            Machine::new(ProcessorState::new(), ProcessorPhase::Closed, transition)
                .with_receive_timeout(Duration::from_millis(50), |processor| {
                    if processor.state().completed(7) {
                        Actions::stop()
                    } else {
                        Actions::cont()
                    }
                })
                .stop_on_shutdown(),
        )
        .await?
        .established_recipient();
    let plain = app
        .launch(
            Machine::new(ProcessorState::new(), ProcessorPhase::Closed, transition)
                .stop_on_shutdown(),
        )
        .await?;

    // Closed, the machine defers the work; opening it runs the deferred work.
    let caller = app.external::<MessageProtocol<MailAddr, Never>>()?;
    caller.send(&timed, ProcessorMessage::Work(7)).await?;
    caller.send(&timed, ProcessorMessage::Open).await?;
    // Idle with its work done, the first processor stops at its receive timeout.
    app.stopped().await;

    // Shutdown stops the second processor, which no timer ends.
    let report = app.shutdown_with_report().await?;
    println!("receive timeout and shutdown: {:?}", report.assessment());
    println!("shutdown alone: {:?}", plain.termination().await);
    Ok(())
}
