//! Application-layer staging extension over [`crate::local::snapshot::Snapshot`].

use std::sync::Arc;

use super::answer::{Answer, SyncPublish};
pub use crate::local::snapshot::{Snapshot, SnapshotReader, SnapshotWriter};

impl<T: Send + Sync + 'static> SnapshotWriter<T> {
    /// Stage `next` from an actor turn; the runtime publishes it when it
    /// interprets the returned action.
    ///
    /// Dropping the answer publishes nothing.
    ///
    /// ```
    /// use bombay::prelude::*;
    ///
    /// struct Rates {
    ///     current: u64,
    ///     published: SnapshotWriter<u64>,
    /// }
    ///
    /// #[bombay::actor]
    /// impl Rates {
    ///     fn raise(&mut self, by: u64, reply: ReplyHandle<u64>) -> Vec<Answer> {
    ///         self.current += by;
    ///         // Published before the caller is answered.
    ///         vec![self.published.stage(self.current), reply.stage(self.current)]
    ///     }
    /// }
    ///
    /// # bombay::run_test(async {
    /// let Snapshot { writer, reader } = Snapshot::new(0);
    /// let mut app = App::begin().open().await?;
    /// let rates = app.actor(Rates { current: 0, published: writer }).await?;
    /// let app = app.ready().await?;
    /// rates.raise(3).await?;
    /// assert_eq!(*reader.load(), 3);
    /// app.shutdown().await?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// # }).unwrap();
    /// ```
    pub fn stage(&self, next: T) -> Answer {
        self.stage_arc(Arc::new(next))
    }

    /// Stage a value already shared, like [`stage`](Self::stage).
    pub fn stage_arc(&self, next: Arc<T>) -> Answer {
        Answer::publishing(StagedSnapshot {
            writer: self.clone(),
            next,
        })
    }
}

/// One value waiting for the runtime to publish it after the transition.
struct StagedSnapshot<T> {
    writer: SnapshotWriter<T>,
    next: Arc<T>,
}

impl<T: Send + Sync> SyncPublish for StagedSnapshot<T> {
    fn publish(self) {
        self.writer.publish_arc(self.next);
    }
}
