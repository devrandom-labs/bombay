//! A malformed export key is refused by Bombay before any native Queryable exists.
use super::super::super::{CallbackExportInputs, key, key_cases};
use super::super::query::Exports;
use super::counter::{Counter, CounterMessage};
use super::protocol::{EndpointRole, VerificationError, configuration, limits, recorded};
use super::{Command, Event, Export, ExportError, ExportLimits, RefusalRetention, reply};
use crate::MailAddr;
use behavior::{EstablishedRecipient, Never, User};
use std::error::Error;
use std::num::NonZeroUsize;
use zenoh::Session;

#[allow(
    clippy::disallowed_methods,
    reason = "exercise the native transport with a directly owned test session"
)]
async fn open_session() -> Session {
    zenoh::open(
        configuration("tls/localhost:0", &EndpointRole::Receiver)
            .to_configuration()
            .unwrap(),
    )
    .await
    .unwrap()
}

async fn declaration(session: &Session, path: String) -> Option<Result<(), ExportError>> {
    let one = NonZeroUsize::new(1).unwrap();
    let mut export = Export::new(
        CallbackExportInputs {
            key: path,
            limits: ExportLimits {
                refusals: RefusalRetention::Retain,
                queued_queries: one,
                retained_queries: one,
                retained_requests: one,
                diagnostics: one,
            },
            json_limits: limits(),
            decode: |_: &[u8]| Err::<Command, _>("unused"),
            verify: async |_: &[u8], _: &[u8]| {
                Err::<recorded::Receipt<Command>, _>(VerificationError::Invalid)
            },
            protect: async |_: &[u8], _: &recorded::Receipt<Command>| Err::<Box<[u8]>, _>("unused"),
            same_request: |_, _| false,
            current_request: |_: &recorded::Receipt<Command>, _: &str, _: MailAddr| {
                Err::<(), _>("unused")
            },
            current_reply: |_: &recorded::Receipt<Command>, _: &str, _: MailAddr| {
                Err::<(), _>("unused")
            },
        },
        reply(
            |command| match command {
                Command::Read => Ok(CounterMessage::Read),
                command @ Command::Increment => Err(command),
            },
            |_: &recorded::Receipt<Command>, _: &User<MailAddr, u64>| {
                Ok::<_, Never>(Box::<[u8]>::default())
            },
        ),
    );
    let declared =
        Exports::<Counter, Event, (), EstablishedRecipient<Counter>>::declare(&mut export, session)
            .await;
    // A refused route keeps no native owner.
    assert_eq!(export.declaration.get_mut().is_some(), declared.is_ok());
    assert_eq!(export.active.is_some(), declared.is_ok());
    Exports::<Counter, Event, (), EstablishedRecipient<Counter>>::withdraw(&mut export).await;
    let (_, _, startup, withdrawal, diagnostics, requests) = export.into_parts();
    assert!(diagnostics.is_empty() && requests.is_empty());
    assert_eq!(declared.is_ok(), matches!(startup, Some(Ok(()))));
    // Only an acquired declaration has a withdrawal to report.
    assert_eq!(declared.is_ok(), matches!(withdrawal, Some(Ok(()))));
    assert_eq!(declared.is_err(), withdrawal.is_none());
    startup
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_malformed_export_key_is_refused_with_its_own_typed_cause() {
    let session = open_session().await;
    for (path, expected) in key_cases::refused_keys() {
        let Some(Err(error @ ExportError::Declaration { .. })) = declaration(&session, path).await
        else {
            panic!("{expected:?} must be refused as a typed declaration");
        };
        let source = error.source().expect("the typed cause remains exposed");
        assert_eq!(source.downcast_ref::<key::Error>(), Some(&expected));
    }
    session.close().await.expect("the native Session closes");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_export_key_at_the_byte_limit_is_declared() {
    let session = open_session().await;
    let path = "k".repeat(key::MAX_BYTES);
    let outcome = declaration(&session, path).await;
    assert!(matches!(outcome, Some(Ok(()))), "{outcome:?}");
    session.close().await.expect("the native Session closes");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_native_export_refusal_keeps_its_own_cause() {
    let session = open_session().await;
    session.close().await.expect("the native Session closes");
    let Err(native) = session.declare_queryable("bombay/closed").await else {
        panic!("a closed Session refuses declarations");
    };
    let Some(Err(error @ ExportError::Declaration { .. })) =
        declaration(&session, "bombay/closed".to_owned()).await
    else {
        panic!("the native refusal remains a typed declaration");
    };
    let source = error.source().expect("the native cause remains exposed");
    assert_eq!(source.downcast_ref::<key::Error>(), None);
    assert_eq!(source.to_string(), native.to_string());
}
