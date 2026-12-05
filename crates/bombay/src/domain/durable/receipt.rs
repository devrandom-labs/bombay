use super::epoch::StreamVersion;

/// A store-issued cursor within its commit position scope.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct CommitPosition(u64);

impl CommitPosition {
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// A store-confirmed version and observation cursor.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CommitReceipt {
    version: StreamVersion,
    position: CommitPosition,
}

impl CommitReceipt {
    pub const fn new(version: StreamVersion, position: CommitPosition) -> Self {
        Self { version, position }
    }

    pub const fn version(&self) -> StreamVersion {
        self.version
    }

    pub const fn position(&self) -> CommitPosition {
        self.position
    }
}

/// How the command result was retained.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum ResultRetention {
    Transient,
    Recorded(CommitReceipt),
}

/// The business result and its durability.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum CommandResult<Reply, Rejection> {
    Committed {
        reply: Reply,
        receipt: CommitReceipt,
    },
    NoOpAccepted {
        reply: Reply,
        retention: ResultRetention,
    },
    DomainRejected {
        rejection: Rejection,
        retention: ResultRetention,
    },
}
