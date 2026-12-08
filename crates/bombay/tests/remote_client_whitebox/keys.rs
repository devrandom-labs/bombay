//! A malformed route key is refused by Bombay before any native Querier exists.
use super::super::super::export::Exports;
use super::super::super::{CallbackClientInputs, ExportError, json, key};
use super::super::{Client, ClientLimits};
use crate::MailAddr;
use crate::application::{ApplicationScope, MailboxCapacity};
use behavior::{EstablishedRecipient, MessageProtocol, Never, User};
use std::num::NonZeroUsize;
use std::time::Duration;
use zenoh_config::{Config, ModeDependentValue, WhatAmI};

#[allow(
    clippy::disallowed_methods,
    reason = "exercise the native transport with a directly owned test session"
)]
async fn refused_declaration(route: String) -> Option<Result<(), ExportError>> {
    let mut configuration = Config::default();
    configuration
        .set_mode(Some(WhatAmI::Peer))
        .expect("the private native fixture selects Peer");
    configuration
        .connect
        .set_endpoints(ModeDependentValue::Unique(Vec::new()))
        .expect("no outgoing endpoint");
    configuration
        .listen
        .set_endpoints(ModeDependentValue::Unique(Vec::new()))
        .expect("no listening endpoint");
    configuration
        .scouting
        .multicast
        .set_enabled(Some(false))
        .expect("no multicast scouting");
    configuration
        .scouting
        .gossip
        .set_enabled(Some(false))
        .expect("no gossip scouting");
    let session = zenoh::open(configuration)
        .await
        .expect("the local native Session opens");
    let scope = ApplicationScope::new()
        .client_capacity(MailboxCapacity::new(1).expect("one-slot Source ring"));
    let source = scope
        .external::<MessageProtocol<MailAddr, Box<[u8]>>>()
        .expect("the real Source endpoint allocates");
    let one = NonZeroUsize::new(1).unwrap();
    let mut client = Client::new(
        source,
        CallbackClientInputs {
            key: route,
            limits: ClientLimits {
                concurrent_requests: one,
                retained_requests: one,
                retained_responses: one,
            },
            json_limits: json::Limits {
                input_bytes: NonZeroUsize::new(64).unwrap(),
                proof_bytes: NonZeroUsize::new(64).unwrap(),
                token_bytes: NonZeroUsize::new(64).unwrap(),
                nesting: NonZeroUsize::new(4).unwrap(),
                parser_states: NonZeroUsize::new(16).unwrap(),
            },
            timeout: Duration::from_secs(5),
            encode: |_: &User<MailAddr, Box<[u8]>>, _: &str, _| {
                Ok::<_, &'static str>(None::<Box<[u8]>>)
            },
            protect: async |_: &[u8], _: &User<MailAddr, Box<[u8]>>| Err::<Box<[u8]>, _>("unused"),
            verify: async |_: &[u8], _: &[u8]| Err::<(), _>("unused"),
            decode: |(): &(), _: &[u8], _: &User<MailAddr, Box<[u8]>>| Err::<(), _>("unused"),
            current_request: |_: &User<MailAddr, Box<[u8]>>, _: &str, _| {
                Err::<MailAddr, _>("unused")
            },
            current_reply: |(): &(), _: &User<MailAddr, Box<[u8]>>, _: &str, _: MailAddr| {
                Err::<(), _>("unused")
            },
        },
    );
    let declared = <Client<_, _, _, _, _, _, _, _, _, _> as Exports<
        MessageProtocol<MailAddr, ()>,
        Never,
        (),
        EstablishedRecipient<MessageProtocol<MailAddr, ()>>,
    >>::declare(&mut client, &session)
    .await;
    session.close().await.expect("the native Session closes");
    let (_, _, startup, withdrawal, _, _, rows, _) = client.into_parts();
    assert!(withdrawal.is_none() && rows.is_empty());
    assert_eq!(declared.is_ok(), matches!(startup, Some(Ok(()))));
    startup
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_malformed_key_is_refused_with_its_own_typed_cause() {
    let long = "k".repeat(key::MAX_BYTES + 1);
    let cases = [
        (long, key::Error::TooLong),
        (String::new(), key::Error::EmptySegment),
        ("a//b".to_owned(), key::Error::EmptySegment),
        ("a/../b".to_owned(), key::Error::TraversalSegment),
        ("a/*/b".to_owned(), key::Error::Wildcard),
        ("a/b?c".to_owned(), key::Error::ReservedCharacter),
    ];
    for (route, expected) in cases {
        let Some(Err(error @ ExportError::Declaration { .. })) = refused_declaration(route).await
        else {
            panic!("{expected:?} must be refused as a typed declaration");
        };
        let source = std::error::Error::source(&error).expect("the typed cause remains exposed");
        assert_eq!(source.downcast_ref::<key::Error>(), Some(&expected));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_key_at_the_byte_limit_is_declared() {
    let route = "k".repeat(key::MAX_BYTES);
    assert!(matches!(refused_declaration(route).await, Some(Ok(()))));
}
