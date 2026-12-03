use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::actor::AttemptId;
use super::script::{ActionId, BootRef, Link, PacketLabel};

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct Trace {
    pub(super) rows: Vec<TraceRow>,
    pub(super) pending: Vec<PacketLabel>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct TraceRow {
    pub(super) action: ActionId,
    pub(super) observation: Observation,
}

/// One live runtime session of a stable host.
#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(super) struct Boot {
    pub(super) host: u32,
    pub(super) session: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum Observation {
    Started(Boot),
    Crashed(Boot),
    Submission(SubmissionRow),
    Packet(PacketRow),
    Admission(AdmissionRow),
    Effect(EffectRow),
    Publication(SubmissionRow),
    Outcome(OutcomeRow),
    Readback(ReadbackRow),
    Control(ControlRow),
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(super) enum Role {
    Request,
    Reply,
    Denial,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum LinkCause {
    UnknownDestination,
    PacketCapacity,
    PacketIdExhausted,
    ReceiptLost,
}

/// The sender's own result for one authored send or actor publication.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum Disposition {
    Enqueued,
    Refused(LinkCause),
    Uncertain(LinkCause),
    Unprotected(String),
    Withheld(String),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct SubmissionRow {
    pub(super) attempt: AttemptId,
    pub(super) boot: Boot,
    pub(super) role: Role,
    pub(super) disposition: Disposition,
    pub(super) packet: Option<PacketLabel>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum DropCause {
    Scheduled,
    Partitioned,
    DestinationDown,
    StaleDestination,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum PacketEvent {
    Enqueued { marker: Marker },
    Copied { original: PacketLabel },
    Delayed { until: Duration },
    Delivered(Boot),
    Dropped(DropCause),
    Staged { from: Boot },
    InboxFull { from: Boot },
}

/// The fixture marker read from the enqueued protected bytes.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum Marker {
    Request(AttemptId),
    Reply(AttemptId),
    Opaque,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct PacketRow {
    pub(super) packet: PacketLabel,
    pub(super) from: Boot,
    pub(super) to: Boot,
    pub(super) event: PacketEvent,
}

/// The exact request binding a verifier accepted.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct BindingRow {
    pub(super) caller: String,
    pub(super) target: String,
    pub(super) generation: u64,
    pub(super) sequence: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum Refusal {
    Replayed,
    Replay(String),
    GrantRevoked,
    GrantExpired,
    Authority(String),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum Verification {
    KeyRevision,
    Binding,
    Other(String),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum Stage {
    NotStaged,
    Verified(BindingRow),
    VerificationRefused(Verification),
    Target,
    Refused(Refusal),
    Reserved,
    Mailbox(Mailbox),
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum Mailbox {
    Admitted,
    Full,
    Closed,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct AdmissionRow {
    pub(super) attempt: AttemptId,
    pub(super) boot: Boot,
    pub(super) packet: Option<PacketLabel>,
    pub(super) stage: Stage,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct EffectRow {
    pub(super) attempt: AttemptId,
    pub(super) boot: Boot,
    pub(super) generation: u64,
    pub(super) caller: String,
    pub(super) sequence: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum CallerOutcome {
    Verified { role: Role, binding: BindingRow },
    VerificationRefused(Verification),
    Completed,
    Uncertain,
    Denied,
    Refused(LinkCause),
    Authorization(String),
    Payload,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct OutcomeRow {
    pub(super) attempt: AttemptId,
    pub(super) boot: Boot,
    pub(super) outcome: CallerOutcome,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct LedgerRow {
    pub(super) attempt: AttemptId,
    pub(super) caller: String,
    pub(super) sequence: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct ReadbackRow {
    pub(super) boot: Boot,
    pub(super) generation: u64,
    pub(super) ledger: Vec<LedgerRow>,
}

/// Why an authored or horizon action could not apply.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum Inapplicable {
    UnknownBoot(BootRef),
    NotHosted(BootRef),
    StaleCaller(BootRef),
    UnknownAttempt(AttemptId),
    UnknownCopy(PacketLabel),
    NotOutstanding(AttemptId),
    NoReply(AttemptId),
    NoPublication(AttemptId),
    NoEffect,
    EffectPending,
    Rejected(String),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum ControlRow {
    Tick(Duration),
    Authority(u64),
    Link {
        from: u32,
        to: u32,
        state: Link,
    },
    ReceiptLossArmed {
        from: u32,
        to: u32,
    },
    Hosted {
        boot: Boot,
        generation: u64,
        booted_at: Duration,
    },
    Revoked(Boot),
    Rotated(Boot),
    Timer {
        boot: Boot,
        generation: u64,
        at: Duration,
    },
    Inapplicable(Inapplicable),
}
