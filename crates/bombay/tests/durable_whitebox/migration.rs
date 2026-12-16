//! The stream-version bijection between a store head and a recorded quiescence.

use mnesis::Version;
use proptest::prelude::*;

use super::{stream_head, stream_version};
use crate::domain::durable::StreamVersion;

#[test]
fn stream_version_boundaries() {
    assert_eq!(stream_version(None), StreamVersion::EMPTY);
    assert_eq!(
        stream_version(Some(Version::INITIAL)),
        StreamVersion::new(1)
    );
    assert_eq!(
        stream_version(Version::new(u64::MAX)),
        StreamVersion::new(u64::MAX)
    );
    assert_eq!(stream_head(StreamVersion::EMPTY), None);
    assert_eq!(stream_head(StreamVersion::new(1)), Some(Version::INITIAL));
}

proptest! {
    #[test]
    fn prop_stream_version(
        value in prop_oneof![Just(0_u64), Just(1), Just(u64::MAX - 1), Just(u64::MAX), any::<u64>()],
    ) {
        let version = StreamVersion::new(value);
        let head = stream_head(version);
        prop_assert_eq!(head.map_or(0, Version::as_u64), value);
        prop_assert_eq!(stream_version(head), version);
    }
}
