use behavior::{EventPath, EventPathStep, InjectEvent};
use behavior_actors::{
    OwnedScheduleAfter, OwnedScheduleAt, OwnedTimerElapsed, ScheduleAfter, ScheduleAt,
    TimerElapsed, TimerId,
};
use std::time::Instant;
use timers::{ScheduleError, TimerQueue};

/// One actor has disjoint named and occurrence-owned replacement namespaces.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum TimerKey {
    Named(TimerId),
    /// The owning lane's structural position, outermost step first. Depth
    /// alone would give the two branches of a sum the same key.
    Owned(Vec<EventPathStep>),
}

impl TimerKey {
    fn owned<Path: EventPath>() -> Self {
        let mut steps = Vec::new();
        Path::push_steps(&mut steps);
        Self::Owned(steps)
    }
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

    pub(crate) fn schedule_at<Path>(&mut self, schedule: ScheduleAt) -> Result<(), QueueExhausted>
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
                ScheduleError::GenerationExhausted { .. } => QueueExhausted::Generation,
                ScheduleError::SequenceExhausted { .. } => QueueExhausted::Sequence,
            })
    }

    pub(crate) fn schedule_after<Path>(&mut self, schedule: ScheduleAfter) -> Result<(), TimerError>
    where
        Event: InjectEvent<TimerElapsed, Path>,
    {
        let deadline = Instant::now()
            .checked_add(schedule.after)
            .ok_or(TimerError::DeadlineOverflow)?;
        self.schedule_at::<Path>(ScheduleAt::new(schedule.id, schedule.generation, deadline))?;
        Ok(())
    }

    pub(crate) fn schedule_owned_at<Path>(
        &mut self,
        schedule: OwnedScheduleAt,
    ) -> Result<(), QueueExhausted>
    where
        Path: EventPath,
        Event: InjectEvent<OwnedTimerElapsed, Path>,
    {
        self.queue
            .schedule(
                TimerKey::owned::<Path>(),
                schedule.at,
                Event::inject_at(OwnedTimerElapsed::new(schedule.generation)),
            )
            .map(|_token| ())
            .map_err(|error| match error {
                ScheduleError::GenerationExhausted { .. } => QueueExhausted::Generation,
                ScheduleError::SequenceExhausted { .. } => QueueExhausted::Sequence,
            })
    }

    pub(crate) fn schedule_owned_after<Path>(
        &mut self,
        schedule: OwnedScheduleAfter,
    ) -> Result<(), TimerError>
    where
        Path: EventPath,
        Event: InjectEvent<OwnedTimerElapsed, Path>,
    {
        let deadline = Instant::now()
            .checked_add(schedule.after)
            .ok_or(TimerError::DeadlineOverflow)?;
        self.schedule_owned_at::<Path>(OwnedScheduleAt::new(schedule.generation, deadline))?;
        Ok(())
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
    #[error(transparent)]
    Exhausted(#[from] QueueExhausted),
}

/// Why the actor's timer queue takes no further timer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum QueueExhausted {
    #[error("the actor timer queue exhausted its generation domain")]
    Generation,
    #[error("the actor timer queue exhausted its insertion sequence")]
    Sequence,
}

/// The exact timer queue owned by one actor's capability interpreter.
pub(crate) struct LocalTimers<Event> {
    queue: TimerQueue<Instant, TimerKey, Event>,
}

#[cfg(test)]
mod tests {
    use core::time::Duration;
    use std::time::Instant;

    use behavior::{Here, InLeft, InRight, InjectEvent, Inside};
    use behavior_actors::{OwnedScheduleAt, OwnedTimerElapsed, TimerGeneration};

    use super::LocalTimers;

    /// Which lane of one actor's event a fired timer was injected into.
    #[derive(Debug, PartialEq, Eq)]
    enum Fired {
        Left,
        Right,
        Layered,
    }

    impl InjectEvent<OwnedTimerElapsed, InLeft<Here>> for Fired {
        fn inject_at(_elapsed: OwnedTimerElapsed) -> Self {
            Self::Left
        }
    }

    impl InjectEvent<OwnedTimerElapsed, InRight<Here>> for Fired {
        fn inject_at(_elapsed: OwnedTimerElapsed) -> Self {
            Self::Right
        }
    }

    impl InjectEvent<OwnedTimerElapsed, Inside<Here>> for Fired {
        fn inject_at(_elapsed: OwnedTimerElapsed) -> Self {
            Self::Layered
        }
    }

    fn due(timers: &mut LocalTimers<Fired>, now: Instant) -> Vec<Fired> {
        core::iter::from_fn(|| timers.pop_due(now)).collect()
    }

    #[test]
    fn the_branches_of_a_sum_at_equal_depth_keep_their_own_timers() {
        let mut timers = LocalTimers::<Fired>::default();
        let now = Instant::now();
        let scheduled =
            timers.schedule_owned_at::<InLeft<Here>>(OwnedScheduleAt::new(TimerGeneration(1), now));
        assert_eq!(scheduled, Ok(()));
        let scheduled = timers
            .schedule_owned_at::<InRight<Here>>(OwnedScheduleAt::new(TimerGeneration(1), now));
        assert_eq!(scheduled, Ok(()));
        // A layer is as deep as either branch and is a third owner.
        let scheduled =
            timers.schedule_owned_at::<Inside<Here>>(OwnedScheduleAt::new(TimerGeneration(1), now));
        assert_eq!(scheduled, Ok(()));

        assert_eq!(
            due(&mut timers, now),
            [Fired::Left, Fired::Right, Fired::Layered]
        );
    }

    #[test]
    fn one_lane_rescheduling_replaces_only_its_own_timer() {
        let mut timers = LocalTimers::<Fired>::default();
        let now = Instant::now();
        let later = now + Duration::from_secs(60);
        let scheduled =
            timers.schedule_owned_at::<InLeft<Here>>(OwnedScheduleAt::new(TimerGeneration(1), now));
        assert_eq!(scheduled, Ok(()));
        let scheduled = timers
            .schedule_owned_at::<InRight<Here>>(OwnedScheduleAt::new(TimerGeneration(1), now));
        assert_eq!(scheduled, Ok(()));
        // The left lane moves its timer out; the right lane's still fires.
        let scheduled = timers
            .schedule_owned_at::<InLeft<Here>>(OwnedScheduleAt::new(TimerGeneration(2), later));
        assert_eq!(scheduled, Ok(()));

        assert_eq!(due(&mut timers, now), [Fired::Right]);
        assert_eq!(due(&mut timers, later), [Fired::Left]);
    }
}
