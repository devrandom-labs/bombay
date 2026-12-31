//! Serve a typed order book through Axum. Bombay owns actor execution and cleanup.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use bombay::prelude::*;

mod orders;

use orders::OrderBook;

#[bombay::main(current_thread)]
async fn main() -> Result<(), Box<dyn core::error::Error>> {
    let address = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 3000);
    println!("orders: http://{address}/orders; shutdown: DELETE /admin/shutdown");
    let mut app = App::begin().open().await?;
    let orders = app.actor(OrderBook::default()).await?;
    let routes = orders::router(orders, app.stop_handle());
    app.ready().await?.serve(address, routes).await?;
    println!("server stopped");
    Ok(())
}
