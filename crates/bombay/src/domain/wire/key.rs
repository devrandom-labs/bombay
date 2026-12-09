//! Validation for concrete query keys used by remote routes.

use core::fmt;

/// Maximum UTF-8 byte length of a complete, unscoped wire key.
///
/// This matches the pinned transport's 16-bit key suffix length.
pub const MAX_BYTES: usize = u16::MAX as usize;

/// An owned concrete query key that preserves its original UTF-8 bytes.
///
/// A key has one or more nonempty slash-separated segments. Construction
/// checks the byte limit first, then reports the first invalid segment.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub struct QueryKey(Box<str>);

/// The reason a concrete query key was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    /// The full key exceeds [`MAX_BYTES`].
    TooLong,
    /// The key is empty or contains an empty segment.
    EmptySegment,
    /// A segment is exactly `.` or `..`.
    TraversalSegment,
    /// A segment contains `*`.
    Wildcard,
    /// A segment without a wildcard starts with `@` or contains `$`, `?`, `#`, or a control
    /// character.
    ///
    /// The pinned transport treats an `@`-leading segment as a verbatim chunk that only another
    /// verbatim chunk matches, and reserves `@/...` for its admin space.
    ReservedCharacter,
}

impl QueryKey {
    /// Borrows the validated key text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<&str> for QueryKey {
    type Error = Error;

    fn try_from(key: &str) -> Result<Self, Self::Error> {
        validate(key)?;
        Ok(Self(key.into()))
    }
}

impl TryFrom<String> for QueryKey {
    type Error = Error;

    fn try_from(key: String) -> Result<Self, Self::Error> {
        validate(&key)?;
        Ok(Self(key.into_boxed_str()))
    }
}

impl From<QueryKey> for String {
    fn from(key: QueryKey) -> Self {
        key.0.into()
    }
}

impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::TooLong => "query key exceeds its byte limit",
            Self::EmptySegment => "query key contains an empty segment",
            Self::TraversalSegment => "query key contains a traversal segment",
            Self::Wildcard => "query key contains a wildcard",
            Self::ReservedCharacter => "query key contains a reserved character",
        })
    }
}

impl std::error::Error for Error {}

fn validate(key: &str) -> Result<(), Error> {
    if key.len() > MAX_BYTES {
        return Err(Error::TooLong);
    }
    for segment in key.split('/') {
        if segment.is_empty() {
            return Err(Error::EmptySegment);
        }
        if matches!(segment, "." | "..") {
            return Err(Error::TraversalSegment);
        }
        if segment.contains('*') {
            return Err(Error::Wildcard);
        }
        if segment.starts_with('@')
            || segment.contains(['$', '?', '#'])
            || segment.chars().any(char::is_control)
        {
            return Err(Error::ReservedCharacter);
        }
    }
    Ok(())
}
