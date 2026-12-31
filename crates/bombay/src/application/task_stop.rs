//! How the task of one internal custodian is told to stop.

use tokio::sync::watch;

/// Stops the task of one internal custodian.
///
/// The custodian holds one and the application holds another; the first of them to go
/// stops the task. The application needs its own: dropped without shutdown, it cancels
/// the custodian, which then joins its task before it goes itself.
#[derive(Clone)]
pub(super) struct TaskStop(watch::Sender<bool>);

impl TaskStop {
    pub(super) fn new() -> (Self, watch::Receiver<bool>) {
        let (stop, stopped) = watch::channel(false);
        (Self(stop), stopped)
    }

    pub(super) fn request(&self) {
        self.0.send_replace(true);
    }
}

impl Drop for TaskStop {
    fn drop(&mut self) {
        self.request();
    }
}

/// Resolve once a [`TaskStop`] was requested.
pub(super) async fn wait_stopped(stop_rx: &mut watch::Receiver<bool>) {
    // An error means every `TaskStop` is gone, which requested the stop as well.
    let _stopped_or_gone = stop_rx.wait_for(|stopped| *stopped).await;
}
