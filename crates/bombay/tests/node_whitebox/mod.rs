//! The network owner keeps SDK driving separate from ordinary actor Work.

#[path = "../../../../examples/remote-counter/src/counter.rs"]
#[expect(
    clippy::duplicate_mod,
    reason = "Node and private Export tests independently compile the same public Counter application"
)]
mod counter;
#[path = "../application_clients/ledger.rs"]
#[expect(
    clippy::duplicate_mod,
    reason = "Node and private Export tests independently compile the same Ledger application"
)]
mod ledger;
#[path = "../application_clients/protocol.rs"]
#[expect(
    clippy::duplicate_mod,
    reason = "Node and private Export tests keep separate nominal fixture types from one owning source"
)]
mod protocol;

use counter::{Counter, CounterMessage};
use ledger::{LedgerCommand, MailLedger, Receipts};

mod identity;
mod replay;

mod json;

#[path = "../protected_counter/requester.rs"]
#[expect(
    dead_code,
    reason = "the shared finite Requester protocol also serves ordinary admission cases in its isolated owner"
)]
mod requester;
use requester::{
    CounterProofPurpose, CounterProtectedMeaning, CounterRequester, CounterRequesterMessage,
    CounterRequesterState, CounterRequests, CounterServiceInput, Permission, Scope,
};

use counter::CounterValue;
#[path = "../protected_counter/providers.rs"]
#[allow(
    dead_code,
    reason = "the shared provider fixture retains causes that only its owning integration suite reads"
)]
mod providers;

mod requests;

mod invocation;

mod constructors;
mod pressure;
mod unwind;

mod retirement;

mod protection;

mod permissions;

mod access;
mod security;
