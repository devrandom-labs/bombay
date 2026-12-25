//! [`FramedUnixIpcClient`] as an actor's external service.

use behavior::{Never, OwnedItem};
use bytes::Bytes;

use super::ipc::{FramedIpcCallError, FramedIpcError, FramedUnixIpcClient};
use crate::actors::external::{Outcome, Service};

/// One request frame an actor sends through its [`FramedUnixIpcClient`] interpreter.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FramedIpcRequest {
    /// The request frame's bytes.
    pub frame: Bytes,
}

impl OwnedItem for FramedIpcRequest {
    type Accepted = Bytes;
    type Rejection = FramedIpcError;
    type Prerequisite = Never;
}

/// A call that failed before its first byte was sent is rejected; one that failed later
/// is uncertain, because the server may have acted on it.
impl Service<FramedIpcRequest, FramedIpcError> for FramedUnixIpcClient {
    type Runner = Self;

    fn prepare(&mut self) -> Self {
        self.clone()
    }

    async fn run(
        client: Self,
        operation: FramedIpcRequest,
    ) -> Outcome<FramedIpcRequest, FramedIpcError> {
        match client.call(operation.frame.clone()).await {
            Ok(reply) => Outcome::Completed(reply),
            Err(FramedIpcCallError::Rejected(reason)) => Outcome::Rejected { operation, reason },
            Err(FramedIpcCallError::Uncertain(reason)) => Outcome::Uncertain { operation, reason },
        }
    }
}
