use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use bombay::http::Router;
use bombay::prelude::*;
use bombay::testing::SimulatedMeshIdentity;

fn serve_meshed(identity: SimulatedMeshIdentity, test_identity: SimulatedMeshIdentity) {
    let address = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    drop(
        App::new()
            .identity(identity)
            .serve(address, |_app| Router::new()),
    );
    drop(
        App::new()
            .test_identity(test_identity)
            .serve(address, |_app| Router::new()),
    );
}

fn main() {
    drop(serve_meshed);
}
