//! Conformance aggregate, v1->v2 upcasting codec, and failing snapshot store.

use core::convert::Infallible;
use core::future::{Future, ready};
use core::num::{NonZeroU32, NonZeroU64};

use mnesis::{AggregateState, DomainEvent, Events, Handle, Id, Version};
use mnesis_store::bytes::Bytes;
use mnesis_store::state::{Hydrated, SnapshotStore};
use mnesis_store::upcasting::EventMorsel;
use mnesis_store::{
    Decode, Encode, ErrorProvenance, JsonCodec, PersistedEnvelope, SchemaVersion, StoreError,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

// =============================================================================
// Conformance Aggregate (LedgerAccount) & Legacy v1 Aggregate (LegacyAccount)
// =============================================================================

#[derive(Debug, Deserialize, Serialize, DomainEvent)]
pub(super) enum LedgerEvent {
    Credited(u64),
    Debited(u64),
    /// Asks for two jobs, `first` before `second`.
    TransfersOrdered {
        first: u64,
        second: u64,
    },
    /// Asks for the account's one timer job, replacing any earlier one.
    TimerSet {
        amount: u64,
        plan: TimerPlan,
    },
    /// Cancels the account's timer job.
    TimerCleared,
}

/// When an account's timer fires, in milliseconds since the Unix epoch.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub(super) enum TimerPlan {
    Once {
        due: u64,
    },
    SkippingMissed {
        first: u64,
        period: NonZeroU64,
    },
    ReplayingMissed {
        first: u64,
        period: NonZeroU64,
        limit: NonZeroU32,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct AccountState {
    pub(super) balance: u64,
    pub(super) applied: u64,
}

impl AggregateState for AccountState {
    type Event = LedgerEvent;

    fn initial() -> Self {
        Self {
            balance: 0,
            applied: 0,
        }
    }

    fn apply(self, event: &LedgerEvent) -> Self {
        match event {
            LedgerEvent::Credited(amount) => Self {
                balance: self.balance.saturating_add(*amount),
                applied: self.applied.saturating_add(1),
            },
            LedgerEvent::Debited(amount) => Self {
                balance: self.balance.saturating_sub(*amount),
                applied: self.applied.saturating_add(1),
            },
            LedgerEvent::TransfersOrdered { .. }
            | LedgerEvent::TimerSet { .. }
            | LedgerEvent::TimerCleared => Self {
                applied: self.applied.saturating_add(1),
                ..self
            },
        }
    }
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("insufficient balance {balance} for debit {requested}")]
pub(super) struct InsufficientBalance {
    pub(super) balance: u64,
    pub(super) requested: u64,
}

#[mnesis::aggregate(state = AccountState, error = InsufficientBalance, id = String)]
pub(super) struct LedgerAccount;

pub(super) struct Credit(pub(super) u64);

pub(super) struct DoubleCredit {
    pub(super) first: u64,
    pub(super) second: u64,
}

pub(super) struct Debit(pub(super) u64);

pub(super) struct NoOpCommand;

/// Order two transfers the balance can cover one at a time. Two zero amounts
/// change nothing.
pub(super) struct OrderTransfers {
    pub(super) first: u64,
    pub(super) second: u64,
}

pub(super) struct SetTimer {
    pub(super) amount: u64,
    pub(super) plan: TimerPlan,
}

pub(super) struct ClearTimer;

impl Handle<OrderTransfers> for LedgerAccount {
    fn handle(
        state: &AccountState,
        OrderTransfers { first, second }: OrderTransfers,
    ) -> Result<Option<Events<LedgerEvent>>, InsufficientBalance> {
        let requested = first.max(second);
        if requested > state.balance {
            return Err(InsufficientBalance {
                balance: state.balance,
                requested,
            });
        }
        Ok((requested > 0).then(|| Events::new(LedgerEvent::TransfersOrdered { first, second })))
    }
}

impl Handle<SetTimer> for LedgerAccount {
    fn handle(
        _: &AccountState,
        SetTimer { amount, plan }: SetTimer,
    ) -> Result<Option<Events<LedgerEvent>>, InsufficientBalance> {
        Ok(Some(Events::new(LedgerEvent::TimerSet { amount, plan })))
    }
}

impl Handle<ClearTimer> for LedgerAccount {
    fn handle(
        _: &AccountState,
        ClearTimer: ClearTimer,
    ) -> Result<Option<Events<LedgerEvent>>, InsufficientBalance> {
        Ok(Some(Events::new(LedgerEvent::TimerCleared)))
    }
}

impl Handle<Credit> for LedgerAccount {
    fn handle(
        _: &AccountState,
        Credit(amount): Credit,
    ) -> Result<Option<Events<LedgerEvent>>, InsufficientBalance> {
        Ok(Some(Events::new(LedgerEvent::Credited(amount))))
    }
}

impl Handle<DoubleCredit, 1> for LedgerAccount {
    fn handle(
        _: &AccountState,
        command: DoubleCredit,
    ) -> Result<Option<Events<LedgerEvent, 1>>, InsufficientBalance> {
        let mut events = Events::<LedgerEvent, 1>::new(LedgerEvent::Credited(command.first));
        events.add(LedgerEvent::Credited(command.second));
        Ok(Some(events))
    }
}

impl Handle<Debit> for LedgerAccount {
    fn handle(
        state: &AccountState,
        Debit(requested): Debit,
    ) -> Result<Option<Events<LedgerEvent>>, InsufficientBalance> {
        if requested > state.balance {
            return Err(InsufficientBalance {
                balance: state.balance,
                requested,
            });
        }
        Ok(Some(Events::new(LedgerEvent::Debited(requested))))
    }
}

impl Handle<NoOpCommand> for LedgerAccount {
    fn handle(
        _: &AccountState,
        NoOpCommand: NoOpCommand,
    ) -> Result<Option<Events<LedgerEvent>>, InsufficientBalance> {
        Ok(None)
    }
}

#[derive(Debug, Deserialize, Serialize, DomainEvent)]
pub(super) enum LegacyEvent {
    LegacyCredit(u64),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct LegacyState {
    pub(super) balance: u64,
}

impl AggregateState for LegacyState {
    type Event = LegacyEvent;

    fn initial() -> Self {
        Self { balance: 0 }
    }

    fn apply(self, event: &LegacyEvent) -> Self {
        match event {
            LegacyEvent::LegacyCredit(amount) => Self {
                balance: self.balance.saturating_add(*amount),
            },
        }
    }
}

#[mnesis::aggregate(state = LegacyState, error = Infallible, id = String)]
pub(super) struct LegacyAccount;

pub(super) struct LegacyDeposit(pub(super) u64);

impl Handle<LegacyDeposit> for LegacyAccount {
    fn handle(
        _: &LegacyState,
        LegacyDeposit(amount): LegacyDeposit,
    ) -> Result<Option<Events<LegacyEvent>>, Infallible> {
        Ok(Some(Events::new(LegacyEvent::LegacyCredit(amount))))
    }
}

// =============================================================================
// Deterministic v1 -> v2 EventMorsel Upcast Codec (DUR-10)
// =============================================================================

#[derive(Default)]
pub(super) struct V2UpcastCodec {
    json: JsonCodec,
}

impl Encode<LedgerEvent> for V2UpcastCodec {
    type Error = <JsonCodec as Encode<LedgerEvent>>::Error;

    fn encode(&self, event: &LedgerEvent) -> Result<Bytes, Self::Error> {
        self.json.encode(event)
    }
}

fn upcast_ledger_morsel(morsel: EventMorsel<'_>) -> Result<EventMorsel<'_>, serde_json::Error> {
    if morsel.event_type() == "LegacyCredit" {
        let LegacyEvent::LegacyCredit(amount) = serde_json::from_slice(morsel.payload())?;
        let upgraded = serde_json::to_vec(&LedgerEvent::Credited(amount))?;
        return Ok(EventMorsel::new(
            "Credited",
            SchemaVersion::INITIAL,
            upgraded,
        ));
    }
    Ok(morsel)
}

impl Decode<LedgerEvent> for V2UpcastCodec {
    type Output<'event> = LedgerEvent;
    type Error = serde_json::Error;

    fn decode<'event>(
        &'event self,
        event: &'event PersistedEnvelope,
    ) -> Result<Self::Output<'event>, Self::Error> {
        let morsel = EventMorsel::borrowed(
            event.event_type(),
            event.schema_version_value(),
            event.payload(),
        );
        let upgraded = upcast_ledger_morsel(morsel)?;
        serde_json::from_slice(upgraded.payload())
    }
}

// =============================================================================
// Failing SnapshotStore (DUR-17)
// =============================================================================

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum SnapshotFault {
    FailBoth,
    StaleHydrate,
}

#[derive(Debug, thiserror::Error)]
pub(super) enum SnapshotFailure {
    #[error("injected snapshot commit failure")]
    CommitUnavailable,
    #[error("injected snapshot hydrate failure")]
    HydrateUnavailable,
}

impl StoreError for SnapshotFailure {
    fn provenance(&self) -> ErrorProvenance {
        ErrorProvenance::Store
    }
}

pub(super) struct FailingSnapshotStore {
    mode: Mutex<SnapshotFault>,
}

impl FailingSnapshotStore {
    pub(super) const fn new(mode: SnapshotFault) -> Self {
        Self {
            mode: Mutex::new(mode),
        }
    }

    pub(super) fn set_mode(&self, mode: SnapshotFault) {
        *self.mode.lock() = mode;
    }
}

impl SnapshotStore<AccountState, Version> for FailingSnapshotStore {
    type Error = SnapshotFailure;

    fn hydrate(
        &self,
        _id: &impl Id,
        _schema_version: NonZeroU32,
    ) -> impl Future<Output = Result<Hydrated<AccountState, Version>, Self::Error>> + Send {
        let mode = *self.mode.lock();
        ready(match mode {
            SnapshotFault::FailBoth => Err(SnapshotFailure::HydrateUnavailable),
            SnapshotFault::StaleHydrate => Ok(Hydrated::Stale {
                stored_schema: NonZeroU32::MIN,
            }),
        })
    }

    fn commit(
        &self,
        _id: &impl Id,
        _schema_version: NonZeroU32,
        _position: Version,
        _state: &AccountState,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        ready(Err(SnapshotFailure::CommitUnavailable))
    }
}
