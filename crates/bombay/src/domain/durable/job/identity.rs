use std::error::Error;
use std::fmt;
use std::num::NonZeroU64;

/// Stable name of one job queue: 1 to 128 bytes of `[a-z0-9._-]`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct JobQueueName(Box<str>);

impl JobQueueName {
    /// The longest accepted name in bytes.
    pub const MAX_LEN: usize = 128;

    /// # Errors
    /// Rejects an empty name, a name longer than [`Self::MAX_LEN`] and any byte
    /// outside `[a-z0-9._-]`.
    pub fn new(name: impl Into<Box<str>>) -> Result<Self, JobNameError> {
        let name = name.into();
        if name.is_empty() {
            return Err(JobNameError::Empty);
        }
        if name.len() > Self::MAX_LEN {
            return Err(JobNameError::TooLong { actual: name.len() });
        }
        match name
            .bytes()
            .position(|byte| !matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'.' | b'_' | b'-'))
        {
            Some(position) => Err(JobNameError::ForbiddenByte { position }),
            None => Ok(Self(name)),
        }
    }

    #[must_use]
    pub const fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for JobQueueName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Why a [`JobQueueName`] was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobNameError {
    Empty,
    TooLong { actual: usize },
    ForbiddenByte { position: usize },
}

// Layer 2a has no dependencies, so its errors cannot derive `thiserror::Error`.
impl fmt::Display for JobNameError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => formatter.write_str("a job queue name must not be empty"),
            Self::TooLong { actual } => write!(
                formatter,
                "a job queue name of {actual} bytes exceeds {}",
                JobQueueName::MAX_LEN
            ),
            Self::ForbiddenByte { position } => write!(
                formatter,
                "a job queue name holds a byte outside `[a-z0-9._-]` at {position}"
            ),
        }
    }
}

impl Error for JobNameError {}

/// Identity of one job: a 32-byte digest of its [`JobOrigin`].
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct JobId([u8; 32]);

impl JobId {
    #[must_use]
    pub const fn from_bytes(digest: [u8; 32]) -> Self {
        Self(digest)
    }

    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// The first eight digest bytes, which seed this job's retry jitter.
    #[must_use]
    pub const fn seed(&self) -> u64 {
        let [b0, b1, b2, b3, b4, b5, b6, b7, ..] = self.0;
        u64::from_be_bytes([b0, b1, b2, b3, b4, b5, b6, b7])
    }
}

impl fmt::Display for JobId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0
            .iter()
            .try_for_each(|byte| write!(formatter, "{byte:02x}"))
    }
}

impl fmt::Debug for JobId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "JobId({self})")
    }
}

/// Where a job was created.
///
/// It is stored in the job's row and carried on every delivery, so a recipient
/// can tell a job it set for itself from any other.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JobOrigin {
    /// Derived from one committed event.
    Event(EventOrigin),
    /// Written together with one revision of a state row.
    StateRow(RowOrigin),
    /// Submitted by a caller.
    Caller(IdempotencyKey),
}

/// The `index`-th change derived from the event at `version` of `stream`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventOrigin {
    stream: Box<[u8]>,
    version: NonZeroU64,
    index: u32,
}

impl EventOrigin {
    #[must_use]
    pub fn new(stream: impl Into<Box<[u8]>>, version: NonZeroU64, index: u32) -> Self {
        Self {
            stream: stream.into(),
            version,
            index,
        }
    }

    #[must_use]
    pub const fn stream(&self) -> &[u8] {
        &self.stream
    }

    #[must_use]
    pub const fn version(&self) -> NonZeroU64 {
        self.version
    }

    #[must_use]
    pub const fn index(&self) -> u32 {
        self.index
    }
}

/// The `index`-th job written together with one change of the row at `key` of `table`.
///
/// `revision` is the revision that change replaced. The store assigns the new revision only
/// when it commits, so a change that replaces no row carries a random number instead, which
/// tells it apart from every other such change of the same row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowOrigin {
    table: Box<[u8]>,
    key: Box<[u8]>,
    revision: NonZeroU64,
    index: u32,
}

impl RowOrigin {
    #[must_use]
    pub fn new(
        table: impl Into<Box<[u8]>>,
        key: impl Into<Box<[u8]>>,
        revision: NonZeroU64,
        index: u32,
    ) -> Self {
        Self {
            table: table.into(),
            key: key.into(),
            revision,
            index,
        }
    }

    #[must_use]
    pub const fn table(&self) -> &[u8] {
        &self.table
    }

    #[must_use]
    pub const fn key(&self) -> &[u8] {
        &self.key
    }

    #[must_use]
    pub const fn revision(&self) -> NonZeroU64 {
        self.revision
    }

    #[must_use]
    pub const fn index(&self) -> u32 {
        self.index
    }
}

const MAX_JOB_KEY_LEN: usize = 512;

fn checked_job_key(bytes: Box<[u8]>) -> Result<Box<[u8]>, JobKeyError> {
    match bytes.len() {
        0 => Err(JobKeyError::Empty),
        actual if actual > MAX_JOB_KEY_LEN => Err(JobKeyError::TooLong { actual }),
        _ => Ok(bytes),
    }
}

/// Names one submission: submitting the same key again creates no second job
/// while the first one's row exists. 1 to 512 bytes.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct IdempotencyKey(Box<[u8]>);

impl IdempotencyKey {
    /// # Errors
    /// Rejects an empty key and a key longer than 512 bytes.
    pub fn new(key: impl Into<Box<[u8]>>) -> Result<Self, JobKeyError> {
        checked_job_key(key.into()).map(Self)
    }

    /// The key of a submission whose caller chose none.
    #[must_use]
    pub fn from_random(bytes: [u8; 16]) -> Self {
        Self(Box::new(bytes))
    }

    #[must_use]
    pub const fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

/// At most one live job per unique key exists in a queue. 1 to 512 bytes.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct UniqueKey(Box<[u8]>);

impl UniqueKey {
    /// # Errors
    /// Rejects an empty key and a key longer than 512 bytes.
    pub fn new(key: impl Into<Box<[u8]>>) -> Result<Self, JobKeyError> {
        checked_job_key(key.into()).map(Self)
    }

    #[must_use]
    pub const fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

/// Why an [`IdempotencyKey`] or a [`UniqueKey`] was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobKeyError {
    Empty,
    TooLong { actual: usize },
}

impl fmt::Display for JobKeyError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => formatter.write_str("a job key must not be empty"),
            Self::TooLong { actual } => write!(
                formatter,
                "a job key of {actual} bytes exceeds {MAX_JOB_KEY_LEN}"
            ),
        }
    }
}

impl Error for JobKeyError {}
