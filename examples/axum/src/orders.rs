//! The order book actor and the HTTP routes that reach it.

use std::collections::BTreeMap;

use bombay::StopHandle;
use bombay::http::{
    Json, Router,
    extract::{Path, State},
    routing::{delete, get, post},
    types::StatusCode,
};
use bombay::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub(crate) struct PlaceOrder {
    pub(crate) order_id: u64,
    pub(crate) customer_id: u64,
    pub(crate) sku: String,
    pub(crate) quantity: u32,
}

/// Every placed order by its id.
#[derive(Debug, Default)]
pub(crate) struct OrderBook {
    orders: BTreeMap<u64, PlaceOrder>,
}

#[bombay::actor]
impl OrderBook {
    /// Hold `order` under its id, replacing an earlier order with that id,
    /// and return how many orders the book holds.
    pub(crate) fn place(&mut self, order: PlaceOrder) -> usize {
        self.orders.insert(order.order_id, order);
        self.orders.len()
    }

    /// The order held under `order_id`.
    pub(crate) fn order(&self, order_id: u64) -> Option<PlaceOrder> {
        self.orders.get(&order_id).cloned()
    }
}

/// `POST /orders` places one order, `GET /orders/{order_id}` reads it back,
/// and `DELETE /admin/shutdown` stops serving.
pub(crate) fn router(orders: ActorRef<OrderBook>, stop: StopHandle) -> Router {
    Router::new()
        .route("/orders", post(place_order))
        .route("/orders/{order_id}", get(read_order))
        .with_state(orders)
        .route(
            "/admin/shutdown",
            delete(move || {
                stop.stop();
                core::future::ready(StatusCode::ACCEPTED)
            }),
        )
}

async fn place_order(
    State(orders): State<ActorRef<OrderBook>>,
    Json(order): Json<PlaceOrder>,
) -> (StatusCode, Json<PlaceOrder>) {
    match orders.place(order.clone()).await {
        Ok(_held) => (StatusCode::ACCEPTED, Json(order)),
        Err(_refused) => (StatusCode::SERVICE_UNAVAILABLE, Json(order)),
    }
}

async fn read_order(
    State(orders): State<ActorRef<OrderBook>>,
    Path(order_id): Path<u64>,
) -> Result<Json<PlaceOrder>, StatusCode> {
    match orders.order(order_id).await {
        Ok(Some(order)) => Ok(Json(order)),
        Ok(None) => Err(StatusCode::NOT_FOUND),
        Err(_refused) => Err(StatusCode::SERVICE_UNAVAILABLE),
    }
}
