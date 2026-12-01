//! Exact protected-byte comparisons for replay decisions.

/// Whether two requests protect the same bytes.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PayloadMatch {
    IdenticalBytes,
    ConflictingBytes,
}

/// Compare the complete original and candidate payloads for one request identity.
#[must_use = "handle the replay decision"]
pub fn compare_protected_bytes(original: &[u8], candidate: &[u8]) -> PayloadMatch {
    if original == candidate {
        PayloadMatch::IdenticalBytes
    } else {
        PayloadMatch::ConflictingBytes
    }
}
