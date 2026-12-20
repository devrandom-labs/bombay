//! Zero-boilerplate [`StreamSource`] bridge for `mnesis-store::Subscription` (`B6`).
//!
//! Converts `mnesis_store::Step::Event` into [`StreamStep::Item`] and
//! `mnesis_store::Step::CaughtUp` into [`StreamStep::ReachedLiveTail`] so pure
//! actors consume catch-up + live-tail event streams under explicit demand
//! credit via [`StreamSubscription`](crate::StreamSubscription).

use core::fmt;
use core::pin::Pin;

use futures_util::{Stream, StreamExt};
use mnesis_store::Step;

use crate::ports::stream::{StreamSource, StreamStep};

/// Credit-paced [`StreamSource`] wrapping any `mnesis-store` subscription stream (`B6`).
pub struct MnesisStreamSource<S> {
    inner: Pin<Box<S>>,
}

impl<S, T, E> MnesisStreamSource<S>
where
    S: Stream<Item = Result<Step<T>, E>> + Send + 'static,
    T: Send + 'static,
    E: fmt::Display + Send + 'static,
{
    /// Wrap a `mnesis_store::Subscription` stream (from `subscribe` or `subscribe_all`).
    #[must_use]
    pub fn new(stream: S) -> Self {
        Self {
            inner: Box::pin(stream),
        }
    }
}

impl<S, T, E> StreamSource for MnesisStreamSource<S>
where
    S: Stream<Item = Result<Step<T>, E>> + Send + 'static,
    T: Send + 'static,
    E: fmt::Display + Send + 'static,
{
    type Item = T;
    type Error = E;

    async fn next_step(&mut self) -> StreamStep<Self::Item, Self::Error> {
        match self.inner.as_mut().next().await {
            Some(Ok(Step::Event(item))) => StreamStep::Item(item),
            Some(Ok(Step::CaughtUp)) => StreamStep::ReachedLiveTail,
            Some(Err(error)) => StreamStep::Failed(error),
            None => StreamStep::Completed,
        }
    }
}
