#![allow(
    clippy::unwrap_used,
    reason = "test fixtures assert successful setup and acquired results"
)]
#![cfg(feature = "remote")]

mod application_support;
#[path = "../../../examples/remote-counter/src/counter.rs"]
#[expect(dead_code, reason = "the network caller exercises increment and read")]
mod counter;
mod network_support;

use application_support::retired_clean;
use bombay::actors::ActorExt;
use bombay::prelude::StopOnShutdown;
use bombay::remote::{
    ConnectionEndpoints, CredentialSource, Network, NetworkLayout, NodeOpenError, NodeRun,
    NodeStartupRefusal, NodeWork,
};
use bombay::{
    ActorFailureAssessment, App, FamilyDeclarations, HasActor, RetirementAssessment, RunningApp,
    ShutdownReport,
};
use counter::{Counter, CounterMessage, CounterValue};
use network_support::certificates::Holder;
use network_support::network::listening;
use std::num::{NonZeroU16, NonZeroU32, NonZeroUsize};
use std::rc::Rc;
use std::time::Duration;
use tokio::runtime::RuntimeFlavor;
use tokio::time::timeout;

/// Read the registered Counter through its exported read command.
async fn read<Actors, Families, Index>(application: &RunningApp<Actors, Families>) -> u64
where
    Actors: HasActor<StopOnShutdown<Counter>, Index>,
    Families: FamilyDeclarations,
{
    let counter = application.actor::<StopOnShutdown<Counter>, _>();
    let target = counter
        .recipient()
        .expect("a single Counter has its exact recipient");
    let mut caller = application
        .external::<CounterValue>()
        .expect("the Counter caller");
    caller
        .send(&target, CounterMessage::Read(caller.recipient()))
        .await
        .expect("the Counter read is admitted");
    caller.receive().await.expect("the Counter value").message
}

fn assert_counter_retired(report: &ShutdownReport) {
    let [root] = report.actors() else {
        panic!("the Counter is the application's only actor")
    };
    let retirement = root.retirement();
    assert_eq!(retirement.retirement(), RetirementAssessment::Established);
    assert_eq!(
        retirement.failures(),
        ActorFailureAssessment::NoFailuresFound
    );
    assert!(root.notifications().termination.is_ok());
    assert!(root.notifications().retirement.is_ok());
}

#[tokio::test]
async fn host_refusal_returns_original_network_and_usable_application() {
    let completed = timeout(Duration::from_secs(10), async {
        let network = listening(&Holder::Recipient);
        let NetworkLayout::Peer {
            listen: Some(listener),
            ..
        } = &network.layout
        else {
            panic!("the supplied listening direction");
        };
        let addresses_allocation = listener.addresses.as_ptr();
        let address_allocation = listener.addresses[0].as_ptr();
        let CredentialSource::File(certificate) = &listener.certificate else {
            panic!("the supplied listening certificate file");
        };
        let certificate_allocation = certificate.as_os_str().as_encoded_bytes().as_ptr();
        let original_certificate = certificate.clone();
        let CredentialSource::File(private_key) = &listener.private_key else {
            panic!("the supplied listening private-key file");
        };
        let private_key_allocation = private_key.as_os_str().as_encoded_bytes().as_ptr();
        let original_private_key = private_key.clone();
        let CredentialSource::File(roots) = &network.deployment_roots else {
            panic!("the supplied deployment roots file");
        };
        let roots_allocation = roots.as_os_str().as_encoded_bytes().as_ptr();
        let original_roots = roots.clone();
        let refused = App::new()
            .actor(Counter::new().stop_on_shutdown())
            .open_node(network)
            .await;
        let Err(NodeOpenError {
            application,
            network,
            cause,
        }) = refused
        else {
            panic!("the native network requires a multithreaded host");
        };
        let NetworkLayout::Peer {
            connect: None,
            listen: Some(listener),
        } = &network.layout
        else {
            panic!("the original network layout must survive refusal");
        };
        let CredentialSource::File(roots) = &network.deployment_roots else {
            panic!("the original roots declaration must survive refusal");
        };
        let CredentialSource::File(certificate) = &listener.certificate else {
            panic!("the original certificate declaration must survive refusal");
        };
        let CredentialSource::File(private_key) = &listener.private_key else {
            panic!("the original private-key declaration must survive refusal");
        };
        let application = application
            .start()
            .await
            .expect("the returned application remains startable");
        let value = read(&application).await;
        let report = retired_clean(application).await;
        assert_eq!(listener.addresses.as_ptr(), addresses_allocation);
        assert_eq!(listener.addresses.len(), 1);
        assert_eq!(listener.addresses[0].as_ptr(), address_allocation);
        assert_eq!(listener.addresses[0], "localhost:0");
        assert_eq!(
            roots.as_os_str().as_encoded_bytes().as_ptr(),
            roots_allocation
        );
        assert_eq!(
            certificate.as_os_str().as_encoded_bytes().as_ptr(),
            certificate_allocation
        );
        assert_eq!(
            private_key.as_os_str().as_encoded_bytes().as_ptr(),
            private_key_allocation
        );
        assert_eq!(roots, &original_roots);
        assert_eq!(certificate, &original_certificate);
        assert_eq!(private_key, &original_private_key);
        assert_eq!(network.max_retained_queries.get(), 2);
        assert!(matches!(
            &cause,
            NodeStartupRefusal::HostFlavor {
                flavor: RuntimeFlavor::CurrentThread
            }
        ));
        assert_counter_retired(&report);
        assert_eq!(value, 0);
    })
    .await;
    completed.expect("network startup, work and retirement finish within the watchdog");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn network_opens_actual_node_with_local_work_and_complete_retirement() {
    let completed = timeout(Duration::from_secs(10), async {
        let original = Rc::new(41_u64);
        let acquired = Rc::clone(&original);
        let mut node = App::new()
            .actor(Counter::new().stop_on_shutdown())
            .open_node(listening(&Holder::Recipient))
            .await
            .unwrap_or_else(|NodeOpenError { cause, .. }| {
                panic!("actual private TLS listener: {cause:?}")
            });
        let run = node
            .run_with(async move |application: &RunningApp<_, _>| {
                application
                    .actor::<StopOnShutdown<Counter>, _>()
                    .send(CounterMessage::Increment)
                    .await
                    .expect("increment admitted");
                (read(application).await, acquired)
            })
            .await
            .unwrap_or_else(|_| panic!("the existing Node execution starts"));
        let NodeRun {
            work: NodeWork::Completed((value, acquired)),
            shutdown,
        } = run
        else {
            panic!("actual Node work completes");
        };
        let report = shutdown.expect("the actual Node joins its application shutdown");
        let closed = node.close().await;
        assert_counter_retired(&report);
        assert_eq!(value, 1);
        assert!(Rc::ptr_eq(&acquired, &original));
        assert_eq!(*acquired, 41);
        assert!(closed.is_ok());
    })
    .await;
    completed.expect("network startup, work and retirement finish within the watchdog");
}

#[tokio::test]
async fn endpoint_options_refuse_before_open_with_original_address() {
    let completed = timeout(Duration::from_secs(10), async {
        let mut network = listening(&Holder::Recipient);
        let NetworkLayout::Peer {
            listen: Some(listener),
            ..
        } = &mut network.layout
        else {
            panic!("the supplied listening direction");
        };
        listener.addresses[0] = "localhost:0#use_public_pki=true".to_owned();
        let allocation = listener.addresses[0].as_ptr();
        let refused = App::new()
            .actor(Counter::new().stop_on_shutdown())
            .open_node(network)
            .await;
        let Err(NodeOpenError {
            application: _application,
            network,
            cause,
        }) = refused
        else {
            panic!("endpoint options must not bypass the selected profile");
        };
        let NetworkLayout::Peer {
            listen: Some(listener),
            ..
        } = &network.layout
        else {
            panic!("the original listening direction");
        };
        assert_eq!(listener.addresses[0].as_ptr(), allocation);
        assert_eq!(listener.addresses[0], "localhost:0#use_public_pki=true");
        assert!(matches!(
            cause,
            NodeStartupRefusal::Unsupported {
                field: "listen/endpoints"
            }
        ));
    })
    .await;
    completed.expect("network startup, work and retirement finish within the watchdog");
}

#[test]
fn network_debug_omits_credential_files_and_values() {
    let secrets = [
        "private-deployment-roots.pem",
        "Y29ubmVjdC1zZWNyZXQ=",
        "private-connect-key.pem",
        "private-listen-certificate.pem",
        "bGlzdGVuLXNlY3JldA==",
    ];
    let connect = ConnectionEndpoints {
        addresses: vec!["router.example.test:7447".to_owned()],
        certificate: CredentialSource::Base64(secrets[1].into()),
        private_key: CredentialSource::File(secrets[2].into()),
    };
    let listen = ConnectionEndpoints {
        addresses: vec!["localhost:0".to_owned()],
        certificate: CredentialSource::File(secrets[3].into()),
        private_key: CredentialSource::Base64(secrets[4].into()),
    };
    let network = Network {
        deployment_roots: CredentialSource::File(secrets[0].into()),
        max_retained_queries: NonZeroUsize::new(2).unwrap(),
        max_sessions: NonZeroUsize::new(1_000).unwrap(),
        max_pending_links: NonZeroUsize::new(100).unwrap(),
        max_tls_connections: NonZeroUsize::new(16).unwrap(),
        batch_bytes: NonZeroU16::MAX,
        receive_buffer_bytes: NonZeroU32::new(1 << 20).unwrap(),
        reassembly_bytes: NonZeroUsize::new(1 << 30).unwrap(),
        layout: NetworkLayout::Peer {
            connect: Some(connect),
            listen: Some(listen),
        },
    };
    let NetworkLayout::Peer {
        connect: Some(connect),
        listen: Some(listen),
    } = &network.layout
    else {
        panic!("the supplied diagnostic fixture has both directions");
    };
    let diagnostics = [
        format!("{network:?}"),
        format!("{:?}", network.deployment_roots),
        format!("{connect:?}"),
        format!("{listen:?}"),
        format!("{:?}", connect.certificate),
        format!("{:?}", connect.private_key),
        format!("{:?}", listen.certificate),
        format!("{:?}", listen.private_key),
    ];
    for diagnostic in diagnostics {
        for secret in secrets {
            assert!(
                !diagnostic.contains(secret),
                "credential contents must stay out of ordinary Debug output"
            );
        }
    }
}
