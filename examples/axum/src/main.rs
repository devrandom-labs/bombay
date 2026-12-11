//! Serve a typed order book through Axum. Bombay owns actor execution and cleanup.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use bombay::prelude::*;

mod orders;

use orders::OrderBook;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn core::error::Error>> {
    let address = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 3000);
    println!("orders: http://{address}/orders; shutdown: DELETE /admin/shutdown");
    App::new()
        .actor(OrderBook::default())
        .serve(address, |app| {
            orders::router(app.actor(), app.stop_handle())
        })
        .await?;
    println!("server stopped");
    Ok(())
}
