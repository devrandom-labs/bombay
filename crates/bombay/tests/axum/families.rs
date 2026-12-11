use super::application_support::{retired_clean, within};
use super::echoes::{EchoCounts, Echoes, Reply};
use super::{Root, free_loopback_address};
use bombay::entity::{DirectoryConfig, EntityId, EntityShutdown};
use bombay::http::{Router, bind_listener, routing::get, serve_until_shutdown};
use bombay::prelude::*;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::num::NonZeroUsize;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;
use tokio::sync::{Mutex, oneshot};

const ECHO_ID: u64 = 137;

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

/// One route that reaches the live echo entity, then requests the stop.
///
/// The router only borrows the running application, so the route owns the
/// reply mailbox it established while the router was built.
fn echo_router<Actors, Families, Index>(app: &RunningApp<Actors, Families>) -> Router
where
    Actors: Registrations,
    Families: HasFamily<Echoes, Index>,
{
    let echoes = app.entities::<Echoes, _>();
    let caller = Arc::new(Mutex::new(
        app.external::<Reply>()
            .expect("the route's reply mailbox opens"),
    ));
    let stop = app.stop_handle();
    Router::new().route(
        "/echo",
        get(move || async move {
            let mut caller = caller.lock().await;
            caller
                .send(&echoes.entity(ECHO_ID), caller.recipient())
                .await
                .expect("the echo accepts the actual message");
            let reply = caller.receive().await.expect("the entity replies");
            assert_eq!(reply.message, ECHO_ID);
            stop.stop();
            format!("echo={}", reply.message)
        }),
    )
}

fn assert_echo_family_joined(report: &ShutdownReport) {
    let [root] = report.actors() else {
        panic!("the application retires exactly its registered root");
    };
    assert_eq!(root.actor(), core::any::type_name::<StopOnShutdown<Root>>());
    let [family] = report.families() else {
        panic!("the application retires exactly its one declared family");
    };
    assert_eq!(family.family(), core::any::type_name::<Echoes>());
    let evidence = family
        .evidence::<Echoes>()
        .expect("the family evidence is typed by its definition");
    let EntityShutdown::Settled {
        represented,
        entities,
    } = evidence.shutdown()
    else {
        panic!("cooperative shutdown joins the actual entity");
    };
    assert_eq!(*represented, 1);
    assert_eq!(entities, &[EntityId::new(ECHO_ID)]);
    assert_eq!(evidence.metrics().activations, 1);
    assert_eq!(evidence.metrics().residents, 0);
    assert!(evidence.disposal_failure().is_none());
}

#[tokio::test]
async fn axum_serves_a_live_entity_and_joins_its_family() {
    // Run the same public journey through the composed and combined entry points.
    for entry in [Entry::Composed, Entry::Combined] {
        let address = free_loopback_address();
        let counts = Arc::new(EchoCounts::default());
        let initialized = Arc::new(AtomicUsize::new(0));
        let application = App::new()
            .actor(Root::counting(&initialized).stop_on_shutdown())
            .entity_family(
                Echoes::new(&counts),
                DirectoryConfig::default(),
                EntityCapacity::new(NonZeroUsize::MIN, NonZeroUsize::MIN)
                    .expect("valid entity capacity"),
            );
        let (started, observed) = oneshot::channel();
        let router = move |app: &RunningApp<_, _>| {
            started.send(()).expect("the router is invoked once");
            echo_router(app)
        };
        let serving = async move {
            match entry {
                Entry::Composed => {
                    let listener = bind_listener(address)
                        .await
                        .expect("the free address binds");
                    let app = application.start().await.expect("the application starts");
                    let router = router(&app);
                    serve_until_shutdown(listener, router, app.stopped())
                        .await
                        .expect("serving drains after the stop request");
                    Some(retired_clean(app).await)
                }
                Entry::Combined => {
                    application
                        .serve(address, router)
                        .await
                        .expect("serving ends and the application retires clean");
                    None
                }
            }
        };
        let (report, response) =
            within(async { tokio::join!(serving, read_echo(observed, address)) }).await;
        let response = String::from_utf8(response).expect("the HTTP response is text");
        assert!(response.starts_with("HTTP/1.1 200"));
        assert!(response.ends_with("echo=137"));

        // `App::serve` returns no report; the composed journey keeps the
        // family's joined evidence.
        if let Some(report) = report {
            assert_echo_family_joined(&report);
        }
        assert_eq!(initialized.load(Ordering::SeqCst), 1);
        assert_eq!(counts.retired.load(Ordering::SeqCst), 1);
        assert_eq!(counts.dropped.load(Ordering::SeqCst), 1);
    }
}

#[derive(Clone, Copy)]
enum Entry {
    Composed,
    Combined,
}
