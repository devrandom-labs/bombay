//! The event-sourced ledger of the durable campaign cases: each credit that the caller commits on
//! [`OriginLedger`] is one job, and the campaign effect is one credit on [`RecipientLedger`].

use core::convert::Infallible;
use std::collections::BTreeMap;

use mnesis::{AggregateState, DomainEvent, Events, Handle, events};
use mnesis_store::bytes::Bytes;
use mnesis_store::{Decode, Encode, JsonCodec, PersistedEnvelope};
use serde::{Deserialize, Serialize};

use super::durable_evidence::Credit;
use super::law::{CallId, WakeSubject};

/// Whether the defective codec release can read a [`LedgerEvent::Seeded`] event.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum SeedMark {
    Plain,
    Unreadable,
}

#[derive(Debug, Deserialize, Serialize, DomainEvent)]
pub(super) enum LedgerEvent {
    Credited {
        call: CallId,
        by: u64,
    },
    Seeded(SeedMark),
    /// Sets the periodic timer of `subject`.
    Armed {
        subject: WakeSubject,
        timer: u32,
    },
    Woken {
        timer: u32,
        due: u64,
    },
}

/// The codec release that a host deploys.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum CodecRelease {
    /// Cannot decode [`SeedMark::Unreadable`].
    Defective,
    Corrected,
    /// Defect inversion: replaces the event that it cannot decode instead of refusing it.
    Lenient,
}

#[derive(Debug, thiserror::Error)]
pub(super) enum LedgerDecodeError {
    #[error("the ledger event is not valid JSON")]
    Json(#[from] serde_json::Error),
    #[error("this codec release cannot read the seeded event")]
    UnreadableSeed,
}

pub(super) struct CampaignCodec {
    release: CodecRelease,
    json: JsonCodec,
}

impl CampaignCodec {
    pub(super) fn new(release: CodecRelease) -> Self {
        Self {
            release,
            json: JsonCodec::default(),
        }
    }
}

impl Encode<LedgerEvent> for CampaignCodec {
    type Error = <JsonCodec as Encode<LedgerEvent>>::Error;

    fn encode(&self, event: &LedgerEvent) -> Result<Bytes, Self::Error> {
        self.json.encode(event)
    }
}

impl Decode<LedgerEvent> for CampaignCodec {
    type Output<'event> = LedgerEvent;
    type Error = LedgerDecodeError;

    fn decode<'event>(
        &'event self,
        event: &'event PersistedEnvelope,
    ) -> Result<LedgerEvent, LedgerDecodeError> {
        let decoded = self.json.decode(event)?;
        match (self.release, decoded) {
            (CodecRelease::Defective, LedgerEvent::Seeded(SeedMark::Unreadable)) => {
                Err(LedgerDecodeError::UnreadableSeed)
            }
            (CodecRelease::Lenient, LedgerEvent::Seeded(SeedMark::Unreadable)) => {
                Ok(LedgerEvent::Seeded(SeedMark::Plain))
            }
            (_, readable) => Ok(readable),
        }
    }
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
        match event {
            LedgerEvent::Credited { call, by } => {
                self.total = self
                    .total
                    .checked_add(*by)
                    .expect("campaign credits fit in u64");
                self.settled.insert(*call, self.total);
            }
            LedgerEvent::Seeded(_) | LedgerEvent::Armed { .. } | LedgerEvent::Woken { .. } => {}
        }
        self
    }
}

#[mnesis::aggregate(state = LedgerState, error = Infallible, id = String)]
pub(super) struct OriginLedger;

#[mnesis::aggregate(state = LedgerState, error = Infallible, id = String)]
pub(super) struct RecipientLedger;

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

/// The first events of a ledger that starts with persisted state: the mark, then its timer.
pub(super) struct Seed {
    pub(super) mark: SeedMark,
    pub(super) subject: WakeSubject,
    pub(super) timer: u32,
}

impl Handle<Seed, 1> for RecipientLedger {
    fn handle(
        _state: &LedgerState,
        Seed {
            mark,
            subject,
            timer,
        }: Seed,
    ) -> Result<Option<Events<LedgerEvent, 1>>, Infallible> {
        Ok(Some(events![
            LedgerEvent::Seeded(mark),
            LedgerEvent::Armed { subject, timer }
        ]))
    }
}

/// One due run of a timer.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct Wake {
    pub(super) timer: u32,
    pub(super) due: u64,
}

impl Handle<Wake> for RecipientLedger {
    fn handle(
        _state: &LedgerState,
        Wake { timer, due }: Wake,
    ) -> Result<Option<Events<LedgerEvent>>, Infallible> {
        Ok(Some(Events::new(LedgerEvent::Woken { timer, due })))
    }
}
