//! The event-sourced ledger of the durable campaign cases: the caller commits its outbox intents
//! on [`OriginLedger`], and the campaign effect is one credit on [`RecipientLedger`].

use core::convert::Infallible;
use std::collections::BTreeMap;

use mnesis::{AggregateState, DomainEvent, Events, Handle};
use serde::{Deserialize, Serialize};

use super::law::CallId;

#[derive(Debug, Deserialize, Serialize, DomainEvent)]
pub(super) enum LedgerEvent {
    Credited { call: CallId, by: u64 },
}

/// `settled` maps each call to the total directly after it. The ledger does not refuse a call it
/// has already settled, so only the deduplication of the runtime keeps a retry from counting twice.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct LedgerState {
    pub(super) total: u64,
    pub(super) settled: BTreeMap<CallId, u64>,
}

impl AggregateState for LedgerState {
    type Event = LedgerEvent;

    fn initial() -> Self {
        Self::default()
    }

    fn apply(mut self, event: &LedgerEvent) -> Self {
        let LedgerEvent::Credited { call, by } = event;
        self.total = self
            .total
            .checked_add(*by)
            .expect("campaign credits fit in u64");
        self.settled.insert(*call, self.total);
        self
    }
}

#[mnesis::aggregate(state = LedgerState, error = Infallible, id = String)]
pub(super) struct OriginLedger;

#[mnesis::aggregate(state = LedgerState, error = Infallible, id = String)]
pub(super) struct RecipientLedger;

/// One credit; its JSON form is the outbox payload.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct Credit {
    pub(super) call: CallId,
    pub(super) by: u64,
}

impl Credit {
    fn event(self) -> Events<LedgerEvent> {
        Events::new(LedgerEvent::Credited {
            call: self.call,
            by: self.by,
        })
    }
}

impl Handle<Credit> for OriginLedger {
    fn handle(
        _state: &LedgerState,
        credit: Credit,
    ) -> Result<Option<Events<LedgerEvent>>, Infallible> {
        Ok(Some(credit.event()))
    }
}

impl Handle<Credit> for RecipientLedger {
    fn handle(
        _state: &LedgerState,
        credit: Credit,
    ) -> Result<Option<Events<LedgerEvent>>, Infallible> {
        Ok(Some(credit.event()))
    }
}
