//! A shared value that readers load without a lock or a mailbox turn.

use core::fmt;
use std::sync::Arc;

use arc_swap::ArcSwap;

use super::answer::{Answer, SyncPublish};

/// The two capabilities over one shared value.
///
/// Give the writer to the actor that owns the value and clone the reader for
/// everyone else. Reads and publications are lock-free. A reader sees one
/// complete value, never a mixture of two.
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
/// let app = App::new().actor(Rates { current: 0, published: writer }).start().await?;
/// let rates: ActorRef<Rates> = app.actor();
/// rates.raise(3).await?;
/// assert_eq!(*reader.load(), 3);
/// app.shutdown().await?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// # }).unwrap();
/// ```
#[derive(Debug)]
pub struct Snapshot<T> {
    /// Replaces the value.
    pub writer: SnapshotWriter<T>,
    /// Reads the value and cannot replace it.
    pub reader: SnapshotReader<T>,
}

impl<T> Snapshot<T> {
    /// Share `initial` as the first value.
    pub fn new(initial: T) -> Self {
        let writer = SnapshotWriter {
            current: Arc::new(ArcSwap::from_pointee(initial)),
        };
        let reader = writer.reader();
        Self { writer, reader }
    }
}

/// Replaces a [`Snapshot`]'s value.
///
/// Cloneable so that a supervisor can hand a restarted actor the same
/// snapshot; the last publication wins. Readers keep the last published value
/// while the actor restarts and after every writer is gone.
///
/// [`stage`](Self::stage) and [`stage_arc`](Self::stage_arc) are for actor
/// turns: they return an [`Answer`] that the runtime publishes after the
/// transition. `publish*` and `swap*` take effect at once, so call them only
/// outside a pure `Behavior` transition.
pub struct SnapshotWriter<T> {
    current: Arc<ArcSwap<T>>,
}

impl<T> SnapshotWriter<T> {
    /// Replace the value now; only outside a pure actor transition.
    pub fn publish(&self, next: T) {
        self.publish_arc(Arc::new(next));
    }

    /// Replace the value now with one already shared; only outside a pure
    /// actor transition.
    pub fn publish_arc(&self, next: Arc<T>) {
        self.current.store(next);
    }

    /// Replace the value now and return the one it replaced; only outside a
    /// pure actor transition.
    #[must_use = "use `publish` when the replaced value is not needed"]
    pub fn swap(&self, next: T) -> Arc<T> {
        self.swap_arc(Arc::new(next))
    }

    /// Replace the value now with one already shared and return the one it
    /// replaced; only outside a pure actor transition.
    #[must_use = "use `publish_arc` when the replaced value is not needed"]
    pub fn swap_arc(&self, next: Arc<T>) -> Arc<T> {
        self.current.swap(next)
    }

    /// Another read-only capability over the same value.
    #[must_use]
    pub fn reader(&self) -> SnapshotReader<T> {
        SnapshotReader {
            current: Arc::clone(&self.current),
        }
    }

    /// The current value.
    #[must_use]
    pub fn load(&self) -> Arc<T> {
        self.current.load_full()
    }

    /// Read the current value in place, like [`SnapshotReader::with`].
    pub fn with<Output>(&self, read: impl FnOnce(&T) -> Output) -> Output {
        read(&self.current.load())
    }
}

impl<T: Send + Sync + 'static> SnapshotWriter<T> {
    /// Stage `next` from an actor turn; the runtime publishes it when it
    /// interprets the returned action.
    ///
    /// Dropping the answer publishes nothing.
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

impl<T> Clone for SnapshotWriter<T> {
    fn clone(&self) -> Self {
        Self {
            current: Arc::clone(&self.current),
        }
    }
}

impl<T: fmt::Debug> fmt::Debug for SnapshotWriter<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("SnapshotWriter")
            .field(&self.load())
            .finish()
    }
}

/// Reads a [`Snapshot`]'s value and cannot replace it.
pub struct SnapshotReader<T> {
    current: Arc<ArcSwap<T>>,
}

impl<T> SnapshotReader<T> {
    /// The current value, kept alive for as long as the caller holds it.
    #[must_use]
    pub fn load(&self) -> Arc<T> {
        self.current.load_full()
    }

    /// Read the current value in place, usually without touching its
    /// reference count.
    ///
    /// Keep `read` short: the value it borrows stays alive until it returns.
    pub fn with<Output>(&self, read: impl FnOnce(&T) -> Output) -> Output {
        read(&self.current.load())
    }

    /// Whether `loaded` is still the published value: the same allocation, not
    /// merely an equal one.
    #[must_use]
    pub fn is_current(&self, loaded: &Arc<T>) -> bool {
        Arc::ptr_eq(&self.current.load(), loaded)
    }
}

impl<T> Clone for SnapshotReader<T> {
    fn clone(&self) -> Self {
        Self {
            current: Arc::clone(&self.current),
        }
    }
}

impl<T: fmt::Debug> fmt::Debug for SnapshotReader<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("SnapshotReader")
            .field(&self.load())
            .finish()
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
