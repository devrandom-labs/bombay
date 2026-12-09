//! A malformed route key is refused by Bombay before any native Querier exists.
use super::super::super::export::Exports;
use super::super::super::{CallbackClientInputs, ExportError, json, key, key_cases};
use super::super::{Client, ClientLimits};
use super::routes::configuration;
use crate::MailAddr;
use crate::application::{ApplicationScope, MailboxCapacity};
use behavior::{EstablishedRecipient, MessageProtocol, Never, User};
use std::num::NonZeroUsize;
use std::time::Duration;
use zenoh::Session;

async fn declaration(session: &Session, route: String) -> Option<Result<(), ExportError>> {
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
    >>::declare(&mut client, session)
    .await;
    // A refused route keeps no native owner.
    assert_eq!(client.querier.is_some(), declared.is_ok());
    assert_eq!(client.listener.is_some(), declared.is_ok());
    <Client<_, _, _, _, _, _, _, _, _, _> as Exports<
        MessageProtocol<MailAddr, ()>,
        Never,
        (),
        EstablishedRecipient<MessageProtocol<MailAddr, ()>>,
    >>::withdraw(&mut client)
    .await;
    let (_, _, startup, withdrawal, _, _, rows, _) = client.into_parts();
    assert!(rows.is_empty());
    assert_eq!(declared.is_ok(), matches!(startup, Some(Ok(()))));
    // Only an acquired declaration has a withdrawal to report.
    assert_eq!(declared.is_ok(), matches!(withdrawal, Some(Ok(()))));
    assert_eq!(declared.is_err(), withdrawal.is_none());
    startup
}

#[allow(
    clippy::disallowed_methods,
    reason = "exercise the native transport with a directly owned test session"
)]
async fn open_session() -> Session {
    zenoh::open(configuration())
        .await
        .expect("the local native Session opens")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_malformed_key_is_refused_with_its_own_typed_cause() {
    let session = open_session().await;
    for (route, expected) in key_cases::refused_keys() {
        let Some(Err(error @ ExportError::Declaration { .. })) = declaration(&session, route).await
        else {
            panic!("{expected:?} must be refused as a typed declaration");
        };
        let source = std::error::Error::source(&error).expect("the typed cause remains exposed");
        assert_eq!(source.downcast_ref::<key::Error>(), Some(&expected));
    }
    session.close().await.expect("the native Session closes");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_key_at_the_byte_limit_is_declared() {
    let session = open_session().await;
    let route = "k".repeat(key::MAX_BYTES);
    let outcome = declaration(&session, route).await;
    assert!(matches!(outcome, Some(Ok(()))), "{outcome:?}");
    session.close().await.expect("the native Session closes");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_native_declaration_refusal_keeps_its_own_cause() {
    let session = open_session().await;
    session.close().await.expect("the native Session closes");
    let Err(native) = session.declare_querier("bombay/closed").await else {
        panic!("a closed Session refuses declarations");
    };
    let Some(Err(error @ ExportError::Declaration { .. })) =
        declaration(&session, "bombay/closed".to_owned()).await
    else {
        panic!("the native refusal remains a typed declaration");
    };
    let source = std::error::Error::source(&error).expect("the native cause remains exposed");
    assert_eq!(source.downcast_ref::<key::Error>(), None);
    assert_eq!(source.to_string(), native.to_string());
}
