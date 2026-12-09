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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(
    clippy::disallowed_methods,
    reason = "exercise the native transport with a directly owned test session"
)]
async fn every_malformed_export_key_is_refused_with_its_own_typed_cause() {
    let session = zenoh::open(
        configuration("tls/localhost:0", &EndpointRole::Receiver)
            .to_configuration()
            .unwrap(),
    )
    .await
    .unwrap();
    let one = NonZeroUsize::new(1).unwrap();
    for (path, expected) in key_cases::refused_keys() {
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
                protect: async |_: &[u8], _: &recorded::Receipt<Command>| {
                    Err::<Box<[u8]>, _>("unused")
                },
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
        let declared = Exports::<Counter, Event, (), EstablishedRecipient<Counter>>::declare(
            &mut export,
            &session,
        )
        .await;
        let (_, _, startup, withdrawal, diagnostics, requests) = export.into_parts();
        assert!(declared.is_err() && withdrawal.is_none());
        assert!(diagnostics.is_empty() && requests.is_empty());
        let Some(Err(error @ ExportError::Declaration { .. })) = startup else {
            panic!("{expected:?} must be refused as a typed declaration");
        };
        let source = error.source().expect("the typed cause remains exposed");
        assert_eq!(source.downcast_ref::<key::Error>(), Some(&expected));
    }
    session.close().await.expect("the native Session closes");
}
