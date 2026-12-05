//! Compatibility for raw versioned snapshots, command bodies and result bodies.

use std::borrow::Cow;
use std::num::NonZeroU32;

/// A validated, positive version of a durable representation.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SchemaVersion(NonZeroU32);

impl SchemaVersion {
    pub const fn new(version: NonZeroU32) -> Self {
        Self(version)
    }

    #[must_use]
    pub const fn get(self) -> NonZeroU32 {
        self.0
    }
}

/// The original storage tag and bytes read from the durable store.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoredRecord<'record> {
    version: u32,
    bytes: &'record [u8],
}

impl<'record> StoredRecord<'record> {
    pub const fn new(version: u32, bytes: &'record [u8]) -> Self {
        Self { version, bytes }
    }

    #[must_use]
    pub const fn version(&self) -> u32 {
        self.version
    }

    #[must_use]
    pub const fn bytes(&self) -> &'record [u8] {
        self.bytes
    }
}

/// One pure, deterministic transformation to the immediate successor schema.
#[must_use]
#[derive(Debug)]
pub struct Upcast<Error> {
    from: SchemaVersion,
    apply: fn(&[u8]) -> Result<Vec<u8>, Error>,
}

impl<Error> Upcast<Error> {
    pub const fn new(from: SchemaVersion, apply: fn(&[u8]) -> Result<Vec<u8>, Error>) -> Self {
        Self { from, apply }
    }

    fn target(&self) -> Result<SchemaVersion, InvalidSchemaChain> {
        self.from
            .get()
            .checked_add(1)
            .map(SchemaVersion)
            .ok_or(InvalidSchemaChain::VersionExhausted { from: self.from })
    }
}

/// A validated migration chain and current decoder for one representation family.
#[must_use]
#[derive(Debug)]
pub struct SchemaUpcaster<'steps, Value, Error> {
    current: SchemaVersion,
    steps: &'steps [Upcast<Error>],
    decode: fn(&[u8]) -> Result<Value, Error>,
}

impl<'steps, Value, Error> SchemaUpcaster<'steps, Value, Error> {
    /// Register a decoder and an ordered chain ending at its declared version.
    ///
    /// # Errors
    /// Returns the first gap, source overflow, or mismatch with the decoder's version.
    pub fn new(
        current: SchemaVersion,
        steps: &'steps [Upcast<Error>],
        decode: fn(&[u8]) -> Result<Value, Error>,
    ) -> Result<Self, InvalidSchemaChain> {
        if let Some((first, rest)) = steps.split_first() {
            let mut next = first.target()?;
            for step in rest {
                if step.from != next {
                    return Err(InvalidSchemaChain::UnexpectedSource {
                        expected: next,
                        actual: step.from,
                    });
                }
                next = step.target()?;
            }
            if next != current {
                return Err(InvalidSchemaChain::WrongTarget {
                    current,
                    actual: next,
                });
            }
        }
        Ok(Self {
            current,
            steps,
            decode,
        })
    }

    pub fn oldest(&self) -> SchemaVersion {
        self.steps.first().map_or(self.current, |step| step.from)
    }

    pub const fn current(&self) -> SchemaVersion {
        self.current
    }

    /// Read a stored representation or quarantine the original with the typed cause.
    pub fn hydrate<'record>(
        &self,
        record: StoredRecord<'record>,
    ) -> HydrationCompatibility<'record, Value, Error> {
        match self.read(record) {
            Ok(compatible) => compatible,
            Err(reason) => HydrationCompatibility::Incompatible(Quarantine {
                record,
                current: self.current,
                reason,
            }),
        }
    }

    fn read<'record>(
        &self,
        record: StoredRecord<'record>,
    ) -> Result<HydrationCompatibility<'record, Value, Error>, Incompatibility<Error>> {
        let from =
            SchemaVersion(NonZeroU32::new(record.version).ok_or(Incompatibility::InvalidVersion)?);
        let oldest = self.oldest();
        if from < oldest {
            return Err(Incompatibility::TooOld { oldest });
        }
        if from > self.current {
            return Err(Incompatibility::FutureVersion);
        }

        let original = Cow::Borrowed(record.bytes);
        let bytes = if from == self.current {
            original
        } else {
            self.steps
                .iter()
                .skip_while(|step| step.from < from)
                .try_fold(original, |bytes, step| {
                    (step.apply)(&bytes).map(Cow::Owned).map_err(|source| {
                        Incompatibility::UpcastFailed {
                            from: step.from,
                            source,
                        }
                    })
                })?
        };
        let value =
            (self.decode)(&bytes).map_err(|source| Incompatibility::DecodeFailed { source })?;
        Ok(if from == self.current {
            HydrationCompatibility::Current(value)
        } else {
            HydrationCompatibility::Upgraded { from, value }
        })
    }
}

/// Why a configured chain cannot reach its declared decoder in single-version steps.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum InvalidSchemaChain {
    VersionExhausted {
        from: SchemaVersion,
    },
    UnexpectedSource {
        expected: SchemaVersion,
        actual: SchemaVersion,
    },
    WrongTarget {
        current: SchemaVersion,
        actual: SchemaVersion,
    },
}

/// The completed hydration decision for one original record.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum HydrationCompatibility<'record, Value, Error> {
    Current(Value),
    Upgraded { from: SchemaVersion, value: Value },
    Incompatible(Quarantine<'record, Error>),
}

/// The original record, intended decoder version, and cause of failed hydration.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub struct Quarantine<'record, Error> {
    record: StoredRecord<'record>,
    current: SchemaVersion,
    reason: Incompatibility<Error>,
}

impl<'record, Error> Quarantine<'record, Error> {
    pub const fn record(&self) -> &StoredRecord<'record> {
        &self.record
    }

    pub const fn current(&self) -> SchemaVersion {
        self.current
    }

    pub const fn reason(&self) -> &Incompatibility<Error> {
        &self.reason
    }

    pub fn into_parts(self) -> (StoredRecord<'record>, SchemaVersion, Incompatibility<Error>) {
        (self.record, self.current, self.reason)
    }
}

/// The first incompatibility observed while reading a record.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub enum Incompatibility<Error> {
    InvalidVersion,
    TooOld { oldest: SchemaVersion },
    FutureVersion,
    UpcastFailed { from: SchemaVersion, source: Error },
    DecodeFailed { source: Error },
}
