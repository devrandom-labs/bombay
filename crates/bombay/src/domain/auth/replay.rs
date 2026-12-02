use std::collections::BTreeMap;
use std::num::NonZeroUsize;

use super::CallerSession;

/// Why a sequence cannot claim a fresh admission.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReplayRefusal {
    Replayed,
    TooOld,
    Exhausted,
    SessionCapacity,
}

/// The sender has exhausted its session's sequences and must rotate to a fresh session.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SequenceExhausted;

/// The sender's increasing sequence within a single runtime session.
#[derive(Debug, Default)]
pub struct RequestSequence {
    next: u64,
}

impl RequestSequence {
    /// Allocate a sequence. The first is zero and `u64::MAX` is reserved.
    ///
    /// # Errors
    /// Returns `SequenceExhausted` without changing state at the reserved value.
    pub fn issue(&mut self) -> Result<u64, SequenceExhausted> {
        let sequence = self.next;
        self.next = sequence.checked_add(1).ok_or(SequenceExhausted)?;
        Ok(sequence)
    }
}

/// Bounded replay state for one deployment and receiving runtime. The receiver
/// retains tracked caller sessions for its lifetime, including after caller retirement.
pub struct ReplayWindow {
    sessions: BTreeMap<CallerSession, SequenceWindow>,
    capacity: NonZeroUsize,
}

#[derive(Clone, Copy)]
struct SequenceWindow {
    highest: u64,
    // Bit zero is `highest`. Bit n is `highest - n`.
    seen: u64,
}

impl ReplayWindow {
    /// Configure the total number of caller sessions this receiver can track.
    #[must_use]
    pub fn new(sessions: NonZeroUsize) -> Self {
        Self {
            sessions: BTreeMap::new(),
            capacity: sessions,
        }
    }

    /// Check whether a sequence could be reserved without changing replay state.
    ///
    /// # Errors
    /// Returns the precise replay, age, exhaustion, or capacity refusal.
    pub fn inspect(&self, caller: &CallerSession, sequence: u64) -> Result<(), ReplayRefusal> {
        self.after(caller, sequence).map(|_| ())
    }

    /// Claim an unseen sequence. A refused reservation leaves the window intact.
    ///
    /// # Errors
    /// Returns the precise replay, age, exhaustion, or capacity refusal.
    pub fn reserve(&mut self, caller: &CallerSession, sequence: u64) -> Result<(), ReplayRefusal> {
        let next = self.after(caller, sequence)?;
        if let Some(window) = self.sessions.get_mut(caller) {
            *window = next;
        } else {
            self.sessions.insert(caller.clone(), next);
        }
        Ok(())
    }

    fn after(
        &self,
        caller: &CallerSession,
        sequence: u64,
    ) -> Result<SequenceWindow, ReplayRefusal> {
        if sequence == u64::MAX {
            return Err(ReplayRefusal::Exhausted);
        }
        if let Some(window) = self.sessions.get(caller) {
            return window.after(sequence);
        }
        if self.sessions.len() == self.capacity.get() {
            return Err(ReplayRefusal::SessionCapacity);
        }
        Ok(SequenceWindow {
            highest: sequence,
            seen: 1,
        })
    }
}

impl SequenceWindow {
    fn after(self, sequence: u64) -> Result<Self, ReplayRefusal> {
        if sequence > self.highest {
            let distance = sequence - self.highest;
            let seen = if distance < u64::from(u64::BITS) {
                self.seen << distance
            } else {
                0
            };
            return Ok(Self {
                highest: sequence,
                seen: seen | 1,
            });
        }
        let distance = self.highest - sequence;
        if distance >= u64::from(u64::BITS) {
            return Err(ReplayRefusal::TooOld);
        }
        let bit = 1 << distance;
        if self.seen & bit != 0 {
            return Err(ReplayRefusal::Replayed);
        }
        Ok(Self {
            seen: self.seen | bit,
            ..self
        })
    }
}

#[cfg(test)]
impl RequestSequence {
    #[allow(dead_code, reason = "the transport tests force sequence exhaustion")]
    pub(crate) const fn at(next: u64) -> Self {
        Self { next }
    }
}

#[cfg(test)]
mod tests {
    use super::{RequestSequence, SequenceExhausted};

    #[test]
    fn request_sequence_reserves_max_without_wrapping() {
        let mut sequence = RequestSequence { next: u64::MAX - 1 };
        let last = sequence.issue();
        assert_eq!(last, Ok(u64::MAX - 1));
        let first_refusal = sequence.issue();
        let retry_refusal = sequence.issue();
        assert_eq!(first_refusal, Err(SequenceExhausted));
        assert_eq!(retry_refusal, Err(SequenceExhausted));
    }
}
