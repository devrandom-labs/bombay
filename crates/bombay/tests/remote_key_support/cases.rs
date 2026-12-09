//! One refused spelling for each query-key rule, shared by both route directions.
use super::key;

pub(super) fn refused_keys() -> [(String, key::Error); 6] {
    [
        ("k".repeat(key::MAX_BYTES + 1), key::Error::TooLong),
        (String::new(), key::Error::EmptySegment),
        ("a//b".to_owned(), key::Error::EmptySegment),
        ("a/../b".to_owned(), key::Error::TraversalSegment),
        ("a/*/b".to_owned(), key::Error::Wildcard),
        ("a/b?c".to_owned(), key::Error::ReservedCharacter),
    ]
}
