use behavior::{Here, InjectEvent, Inside};
use behavior_actors::{
    OwnedScheduleAfter, OwnedScheduleAt, OwnedTimerElapsed, ScheduleAfter, ScheduleAt,
    TimerElapsed, TimerId,
};
use std::time::Instant;
use timers::{ScheduleError, TimerQueue};

/// One actor has disjoint named and occurrence-owned replacement namespaces.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum TimerKey {
    Named(TimerId),
    Owned(usize),
}

pub(crate) trait TimerOccurrence {
    const POSITION: usize;
}

impl TimerOccurrence for Here {
    const POSITION: usize = 0;
}

impl<Path: TimerOccurrence> TimerOccurrence for Inside<Path> {
    // Constant evaluation rejects overflow on every supported pointer width.
    const POSITION: usize = Path::POSITION + 1;
}

impl<Event> Default for LocalTimers<Event> {
    fn default() -> Self {
        Self::new()
    }
}

impl<Event> LocalTimers<Event> {
    pub(crate) fn new() -> Self {
        Self {
            queue: TimerQueue::new(),
        }
    }

    pub(crate) fn schedule_at<Path>(&mut self, schedule: ScheduleAt) -> Result<(), TimerError>
    where
        Event: InjectEvent<TimerElapsed, Path>,
    {
        self.queue
            .schedule(
                TimerKey::Named(schedule.id),
                schedule.at,
                Event::inject_at(TimerElapsed::new(schedule.id, schedule.generation)),
            )
            .map(|_token| ())
            .map_err(|error| match error {
                ScheduleError::GenerationExhausted { .. } => TimerError::GenerationExhausted,
                ScheduleError::SequenceExhausted { .. } => TimerError::SequenceExhausted,
            })
    }

    pub(crate) fn schedule_after<Path>(&mut self, schedule: ScheduleAfter) -> Result<(), TimerError>
    where
        Event: InjectEvent<TimerElapsed, Path>,
    {
        let deadline = Instant::now()
            .checked_add(schedule.after)
            .ok_or(TimerError::DeadlineOverflow)?;
        self.schedule_at::<Path>(ScheduleAt::new(schedule.id, schedule.generation, deadline))
    }

    pub(crate) fn schedule_owned_at<Path>(
        &mut self,
        schedule: OwnedScheduleAt,
    ) -> Result<(), TimerError>
    where
        Path: TimerOccurrence,
        Event: InjectEvent<OwnedTimerElapsed, Path>,
    {
        self.queue
            .schedule(
                TimerKey::Owned(Path::POSITION),
                schedule.at,
                Event::inject_at(OwnedTimerElapsed::new(schedule.generation)),
            )
            .map(|_token| ())
            .map_err(|error| match error {
                ScheduleError::GenerationExhausted { .. } => TimerError::GenerationExhausted,
                ScheduleError::SequenceExhausted { .. } => TimerError::SequenceExhausted,
            })
    }

    pub(crate) fn schedule_owned_after<Path>(
        &mut self,
        schedule: OwnedScheduleAfter,
    ) -> Result<(), TimerError>
    where
        Path: TimerOccurrence,
        Event: InjectEvent<OwnedTimerElapsed, Path>,
    {
        let deadline = Instant::now()
            .checked_add(schedule.after)
            .ok_or(TimerError::DeadlineOverflow)?;
        self.schedule_owned_at::<Path>(OwnedScheduleAt::new(schedule.generation, deadline))
    }

    pub(crate) fn next_deadline(&mut self) -> Option<Instant> {
        self.queue.next_deadline()
    }

    pub(crate) fn pop_due(&mut self, now: Instant) -> Option<Event> {
        self.queue.pop_due(now).map(|expired| expired.value)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum TimerError {
    #[error("the relative timer deadline cannot be represented")]
    DeadlineOverflow,
    #[error("the actor timer queue exhausted its generation domain")]
    GenerationExhausted,
    #[error("the actor timer queue exhausted its insertion sequence")]
    SequenceExhausted,
}

/// The exact timer queue owned by one actor's capability interpreter.
pub(crate) struct LocalTimers<Event> {
    queue: TimerQueue<Instant, TimerKey, Event>,
}
