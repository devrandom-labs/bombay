//! The order-book example: its actor methods without a runtime, its routes
//! over a running application, and one live HTTP journey.

#![cfg(feature = "axum")]

mod application_support;
#[path = "../../../examples/axum/src/orders.rs"]
mod orders;

use application_support::{retired_clean, within};
use bombay::http::Router;
use bombay::http::axum::body::Body;
use bombay::http::types::{Request, StatusCode, header};
use bombay::prelude::*;
use futures_util::FutureExt;
use http_body_util::BodyExt;
use orders::{OrderBook, PlaceOrder, router};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::task::spawn_blocking;
use tower::ServiceExt;

fn order(order_id: u64, customer_id: u64, sku: &str, quantity: u32) -> PlaceOrder {
    PlaceOrder {
        order_id,
        customer_id,
        sku: sku.into(),
        quantity,
    }
}

async fn started() -> RunningApp<(OrderBook, ())> {
    within(App::new().actor(OrderBook::default()).start())
        .await
        .expect("the order application starts")
}

/// The status and JSON body one request to `routes` produces.
async fn answered(routes: &Router, request: Request<Body>) -> (StatusCode, Vec<u8>) {
    let response = routes
        .clone()
        .oneshot(request)
        .await
        .expect("router is infallible");
    let status = response.status();
    let body = response
        .into_body()
        .collect()
        .await
        .expect("response body collects")
        .to_bytes();
    (status, body.to_vec())
}

async fn placed(routes: &Router, order: &PlaceOrder) -> (StatusCode, PlaceOrder) {
    let body = serde_json::to_vec(order).expect("request serializes");
    let (status, echoed) = answered(
        routes,
        Request::post("/orders")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body))
            .expect("request builds"),
    )
    .await;
    let echoed = serde_json::from_slice(&echoed).expect("the echoed order deserializes");
    (status, echoed)
}

async fn read(routes: &Router, order_id: u64) -> (StatusCode, Vec<u8>) {
    answered(
        routes,
        Request::get(format!("/orders/{order_id}"))
            .body(Body::empty())
            .expect("read request builds"),
    )
    .await
}

async fn stop_requested(routes: &Router) -> StatusCode {
    let (status, _body) = answered(
        routes,
        Request::delete("/admin/shutdown")
            .body(Body::empty())
            .expect("shutdown request builds"),
    )
    .await;
    status
}

#[test]
fn placing_an_order_changes_only_that_order() {
    let mut book = OrderBook::default();
    let coffee = order(41, 7, "COFFEE-1KG", 2);
    let tea = order(42, 7, "TEA-EARL-GREY", 1);

    assert_eq!(book.place(coffee.clone()), 1);
    assert_eq!(book.order(41), Some(coffee.clone()));
    assert_eq!(book.order(42), None);

    assert_eq!(book.place(tea.clone()), 2);
    let more_coffee = PlaceOrder {
        quantity: 5,
        ..coffee
    };
    assert_eq!(book.place(more_coffee.clone()), 2);
    assert_eq!(book.order(41), Some(more_coffee));
    assert_eq!(book.order(42), Some(tea));
}

#[tokio::test]
async fn order_route_admits_one_domain_command() {
    let app = started().await;
    let book = app.actor::<OrderBook, _>();
    let routes = router(book.clone(), app.stop_handle());
    let request = order(41, 7, "COFFEE-1KG", 2);

    assert_eq!(
        placed(&routes, &request).await,
        (StatusCode::ACCEPTED, request.clone())
    );
    let held = book.order(41).await.expect("the running book answers");
    assert_eq!(held, Some(request.clone()));
    let absent = book.order(42).await.expect("the running book answers");
    assert_eq!(absent, None);

    let (status, body) = read(&routes, 41).await;
    assert_eq!(status, StatusCode::OK);
    let read_back: PlaceOrder = serde_json::from_slice(&body).expect("the order deserializes");
    assert_eq!(read_back, request);
    assert_eq!(read(&routes, 42).await, (StatusCode::NOT_FOUND, Vec::new()));

    let report = retired_clean(app).await;
    assert_eq!(report.actors().len(), 1);
}

#[tokio::test]
async fn order_admission_and_shutdown_use_separate_capabilities() {
    let app = started().await;
    let book = app.actor::<OrderBook, _>();
    let routes = router(book.clone(), app.stop_handle());
    let request = order(53, 11, "HTTP-CAPABILITIES", 3);

    assert_eq!(
        placed(&routes, &request).await,
        (StatusCode::ACCEPTED, request.clone())
    );
    assert!(
        app.stopped().now_or_never().is_none(),
        "admitting an order requests no stop"
    );

    assert_eq!(stop_requested(&routes).await, StatusCode::ACCEPTED);
    within(app.stopped()).await;
    // A stop request ends serving; the book keeps running until its owner
    // shuts the application down.
    let held = book.order(53).await.expect("the running book answers");
    assert_eq!(held, Some(request));

    let report = retired_clean(app).await;
    assert_eq!(report.actors().len(), 1);
    assert_eq!(
        report.actors()[0].actor(),
        core::any::type_name::<OrderBook>()
    );
}

#[tokio::test]
async fn rejected_admission_returns_the_exact_order() {
    let app = started().await;
    let book = app.actor::<OrderBook, _>();
    let routes = router(book.clone(), app.stop_handle());
    let report = retired_clean(app).await;
    assert_eq!(report.actors().len(), 1);
    let request = order(73, 12, "TEA-EARL-GREY", 1);

    assert_eq!(
        placed(&routes, &request).await,
        (StatusCode::SERVICE_UNAVAILABLE, request)
    );
    assert_eq!(
        read(&routes, 73).await,
        (StatusCode::SERVICE_UNAVAILABLE, Vec::new())
    );
    assert!(matches!(book.order(73).await, Err(LocalCallError::Closed)));
    // A stop request has no refusal: it only wakes the application's owner.
    assert_eq!(stop_requested(&routes).await, StatusCode::ACCEPTED);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_http_flow_reaches_the_order_book_and_stops_serving() {
    let address = TcpListener::bind("127.0.0.1:0")
        .expect("a free test port is available")
        .local_addr()
        .expect("the test port has an address");
    let (ready, started) = oneshot::channel();
    let serving = tokio::spawn(
        App::new()
            .actor(OrderBook::default())
            .serve(address, move |app| {
                ready
                    .send(())
                    .expect("the test awaits the router construction");
                let book = app.actor::<OrderBook, _>();
                router(book, app.stop_handle())
            }),
    );
    within(started)
        .await
        .expect("the application starts and builds its router");

    let request = order(101, 8, "COFFEE-FLOW", 1);
    let body = serde_json::to_string(&request).expect("order serializes");
    let exchanges = within(spawn_blocking(move || {
        [
            raw_http(address, "POST", "/orders", &body),
            raw_http(address, "GET", "/orders/101", ""),
            raw_http(address, "DELETE", "/admin/shutdown", ""),
        ]
    }))
    .await
    .expect("the blocking HTTP client finishes");
    let [accepted, read_back, stopped] = exchanges;
    assert!(accepted.starts_with("HTTP/1.1 202 Accepted"));
    assert!(read_back.starts_with("HTTP/1.1 200 OK"));
    let read_body = read_back
        .rsplit("\r\n\r\n")
        .next()
        .expect("the response has a body");
    let read_order: PlaceOrder =
        serde_json::from_str(read_body).expect("the read order deserializes");
    assert_eq!(read_order, request);
    assert!(stopped.starts_with("HTTP/1.1 202 Accepted"));

    within(serving)
        .await
        .expect("the serving task joins")
        .expect("serving ends and the application retires clean");
}

fn raw_http(address: SocketAddr, method: &str, path: &str, body: &str) -> String {
    let mut stream = TcpStream::connect(address).expect("the live Axum listener accepts");
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .expect("the response timeout is configured");
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .expect("the HTTP request writes");
    let mut response = Vec::new();
    stream
        .read_to_end(&mut response)
        .expect("the HTTP response reads");
    String::from_utf8(response).expect("the HTTP response is UTF-8")
}
