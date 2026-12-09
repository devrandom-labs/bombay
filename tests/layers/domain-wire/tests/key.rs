use bombay_domain_wire::key::{Error, MAX_BYTES, QueryKey};
use std::error::Error as StdError;

const WIRE_BYTES: usize = 65_535;

fn accepts(input: &str) {
    let borrowed = QueryKey::try_from(input).expect("valid borrowed key");
    let owned = QueryKey::try_from(input.to_owned()).expect("valid owned key");
    assert_eq!(borrowed.as_str(), input);
    assert_eq!(owned.as_str(), input);
    let borrowed_text = String::from(borrowed);
    let owned_text = String::from(owned);
    assert_eq!(borrowed_text, input);
    assert_eq!(owned_text, input);
}

fn refuses(input: &str, expected: Error) {
    let borrowed = QueryKey::try_from(input).expect_err("invalid borrowed key");
    let owned = QueryKey::try_from(input.to_owned()).expect_err("invalid owned key");
    assert_eq!(
        borrowed,
        expected,
        "borrowed input of {} bytes",
        input.len()
    );
    assert_eq!(owned, expected, "owned input of {} bytes", input.len());
}

#[test]
fn preserves_literal_keys() {
    for input in [
        "a",
        "bombay/example/remote-counter",
        "bombay/replay/read",
        "Bombay/..literal./日本語",
        "scope@/ [room] /%2F/%2E%2E/%2A",
    ] {
        accepts(input);
    }
}

#[test]
fn refuses_empty_segments() {
    for input in ["", "/", "/route", "route/", "route//tail"] {
        refuses(input, Error::EmptySegment);
    }
}

#[test]
fn refuses_traversal_segments() {
    for input in [".", "..", "route/./tail", "route/../tail"] {
        refuses(input, Error::TraversalSegment);
    }
}

#[test]
fn refuses_wildcards() {
    for input in ["*", "route/**", "route/$*tail", "route/ta*il"] {
        refuses(input, Error::Wildcard);
    }
}

#[test]
fn refuses_reserved_characters() {
    for input in [
        "route/ta$il",
        "route/ta?il",
        "route/ta#il",
        "route/ta\nil",
        "route/ta\0il",
        "route/ta\u{7f}il",
        "route/ta\u{85}il",
        "\troute",
        "@",
        "@/route",
        "@scope/route",
        "route/@verbatim",
    ] {
        refuses(input, Error::ReservedCharacter);
    }
}

#[test]
fn enforces_the_inclusive_byte_limit() {
    assert_eq!(MAX_BYTES, WIRE_BYTES);
    for bytes in [WIRE_BYTES - 1, WIRE_BYTES] {
        accepts(&"a".repeat(bytes));
        accepts(&format!("é/{}", "a".repeat(bytes - "é/".len())));
    }
    refuses(&"a".repeat(WIRE_BYTES + 1), Error::TooLong);
    refuses(
        &format!("é/{}", "a".repeat(WIRE_BYTES + 1 - "é/".len())),
        Error::TooLong,
    );
}

#[test]
fn reports_length_then_the_first_invalid_segment() {
    refuses(&format!("/{}", "a".repeat(WIRE_BYTES)), Error::TooLong);
    refuses("/a*", Error::EmptySegment);
    refuses("../*", Error::TraversalSegment);
    refuses("a?*", Error::Wildcard);
    refuses("a?/b*", Error::ReservedCharacter);
}

#[test]
fn refusals_have_fixed_diagnostics_without_rejected_text() {
    let marker = "rejected-key-marker";
    let cases = [
        (
            format!("{marker}{}", "a".repeat(WIRE_BYTES)),
            "query key exceeds its byte limit",
        ),
        (format!("/{marker}"), "query key contains an empty segment"),
        (
            format!("{marker}/.."),
            "query key contains a traversal segment",
        ),
        (format!("{marker}/*"), "query key contains a wildcard"),
        (
            format!("{marker}#"),
            "query key contains a reserved character",
        ),
    ];
    for (input, message) in cases {
        let error = QueryKey::try_from(input).expect_err("invalid key");
        assert_eq!(error.to_string(), message);
        assert!(!format!("{error:?}").contains(marker));
        assert!(error.source().is_none());
    }
}

#[test]
fn key_and_error_are_send_sync_and_unpin() {
    fn assert_traits<T: Send + Sync + Unpin>() {}
    assert_traits::<QueryKey>();
    assert_traits::<Error>();
}
