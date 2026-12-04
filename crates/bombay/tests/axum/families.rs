use super::Root;
use super::echoes::{Echo, EchoCounts, EchoRole, Echoes, Reply};
use bombay::entity::{DirectoryConfig, EntityCapacity, EntityId, EntityShutdown};
use bombay::http::{Router, routing::get};
use bombay::prelude::*;
use bombay::{ActorNotificationReceipts, ApplicationParts, Completion, WorkOutcome};
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::num::NonZeroUsize;
use std::sync::{Arc, atomic::Ordering};
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::time::timeout;

bombay::topology! {
    echo_application {
        root: Root {}
        hosts { echoes: Echo; }
    }
}

async fn read_echo(started: oneshot::Receiver<()>, address: SocketAddr) -> Vec<u8> {
    started
        .await
        .expect("the listener is bound and root started");
    tokio::task::spawn_blocking(move || -> io::Result<Vec<u8>> {
        let wait = Duration::from_secs(5);
        let mut connection = TcpStream::connect_timeout(&address, wait)?;
        connection.set_read_timeout(Some(wait))?;
        connection.set_write_timeout(Some(wait))?;
        connection
            .write_all(b"GET /echo HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")?;
        let mut response = Vec::new();
        connection.read_to_end(&mut response)?;
        Ok(response)
    })
    .await
    .expect("the actual HTTP client joins")
    .expect("the actual HTTP request succeeds")
}

#[tokio::test(flavor = "current_thread")]
async fn axum_serves_a_live_entity_and_joins_its_family() {
    // Run the same public journey through the paired and combined entry points.
    for entry in [Entry::Paired, Entry::Combined] {
        let reserved = TcpListener::bind("127.0.0.1:0").expect("loopback port");
        let address = reserved.local_addr().expect("bound address");
        let counts = Arc::new(EchoCounts::default());
        let application =
            Application::with_topology(Root.stop_on_shutdown(), echo_application::Topology::new())
                .entity_family(
                    EchoRole,
                    Echoes::new(&counts),
                    DirectoryConfig::default(),
                    EntityCapacity::new(NonZeroUsize::MIN, NonZeroUsize::MIN)
                        .expect("valid entity capacity"),
                );
        let (started, observed) = oneshot::channel();
        let router = move |application: ApplicationHandle<_, _, _>| {
            started.send(()).expect("the router is invoked once");
            Router::new().route(
                "/echo",
                get(move || async move {
                    let echo = application.entities(EchoRole).entity(137);
                    let mut caller = application
                        .client_to::<_, Reply>(echo)
                        .unwrap_or_else(|_| panic!("the live handle opens an entity client"));
                    caller
                        .send(caller.recipient())
                        .await
                        .expect("the echo accepts the actual message");
                    let reply = caller.receive().await.expect("the entity replies");
                    assert_eq!(reply.message, 137);
                    application.shutdown().expect("root shutdown admitted");
                    format!("echo={}", reply.message)
                }),
            )
        };
        drop(reserved);
        let serving = async move {
            match entry {
                Entry::Paired => {
                    let (execution, receiving) = application.execute_axum(address, router)?;
                    execution.await;
                    Ok(receiving.await)
                }
                Entry::Combined => application.run_axum(address, router).await,
            }
        };
        let (outcome, response) = timeout(Duration::from_secs(10), async {
            tokio::join!(serving, read_echo(observed, address))
        })
        .await
        .expect("request, graceful serving and retirement finish");
        let outcome = outcome.expect("the HTTP caller has an entered host");
        let response = String::from_utf8(response).expect("the HTTP response is text");
        assert!(response.starts_with("HTTP/1.1 200"));
        assert!(response.ends_with("echo=137"));

        let report = outcome
            .family(EchoRole)
            .expect("the selected family retires");
        let EntityShutdown::Settled {
            represented,
            entities,
        } = report.shutdown()
        else {
            panic!("cooperative shutdown joins the actual entity");
        };
        assert_eq!(*represented, 1);
        assert_eq!(entities, &[EntityId::new(137)]);
        assert_eq!(report.metrics().activations, 1);
        assert_eq!(report.metrics().residents, 0);
        assert!(report.disposal_failure().is_none());
        assert_eq!(counts.retired.load(Ordering::Relaxed), 1);
        assert_eq!(counts.dropped.load(Ordering::Relaxed), 1);
        let ApplicationParts {
            disposition,
            root,
            notifications,
            ..
        } = outcome.into_parts();
        assert!(matches!(
            disposition,
            WorkOutcome::Completed {
                output: Ok(()),
                cleanup: Ok(())
            }
        ));
        let RootRetirement { retirement, .. } = root.expect("the original root retires");
        assert_eq!(retirement.completion(), Some(&Completion::Stopped));
        assert!(matches!(
            notifications,
            Ok(ActorNotificationReceipts {
                termination: Ok(()),
                retirement: Ok(())
            })
        ));
    }
}

enum Entry {
    Paired,
    Combined,
}
