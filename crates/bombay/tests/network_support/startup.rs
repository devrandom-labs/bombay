//! Startup refusals that name every cause in their `source()` chain.
use core::fmt;
use core::iter::successors;
use std::error::Error;

/// An error's message followed by each `source()` message, joined by `: `.
pub(crate) struct SourceChain<'refusal>(pub(crate) &'refusal (dyn Error + 'static));

impl fmt::Display for SourceChain<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)?;
        successors(self.0.source(), |&cause| cause.source())
            .try_for_each(|cause| write!(formatter, ": {cause}"))
    }
}

/// `expect` for a startup result whose panic names the whole cause chain,
/// because a refusal's `Debug` may print only its own message.
pub(crate) trait ExpectStarted<T> {
    fn expect_started(self, subject: &str) -> T;
}

impl<T, E: Error + 'static> ExpectStarted<T> for Result<T, E> {
    #[track_caller]
    fn expect_started(self, subject: &str) -> T {
        match self {
            Ok(started) => started,
            Err(refusal) => panic!("{subject}: {}\n{refusal:?}", SourceChain(&refusal)),
        }
    }
}
