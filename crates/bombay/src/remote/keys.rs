//! The key space of one mesh node.
//!
//! Every key that a node serves or publishes on holds the chunk `node` or `discover`
//! followed by the node's own AID. The link authorizer of each receiving node reads that
//! AID and refuses a cluster member that claims another node's key.

use super::key::{self, QueryKey};
use crate::ports::identity::{NodeAid, RuntimeSessionId};

const CLUSTER_PREFIX: &str = "bombay/v1/mesh";
const PUSH_PREFIX: &str = "bombay/v1-disc/discover";
const FEDERATED_PREFIX: &str = "bombay/v1/federated";

/// Where cluster peers pull the signed advertisement of `node`.
pub(crate) fn node_key(node: &NodeAid) -> Result<QueryKey, key::Error> {
    QueryKey::try_from(format!("{CLUSTER_PREFIX}/discover/{}", node.to_qb64()))
}

/// Where `node` pushes its advertisements and withdrawals to subscribed peers.
pub(crate) fn discovery_push_key(node: &NodeAid) -> Result<QueryKey, key::Error> {
    QueryKey::try_from(format!("{PUSH_PREFIX}/{}", node.to_qb64()))
}

/// Where cluster peers call the actor `protocol` on `node`.
pub(crate) fn actor_key(node: &NodeAid, protocol: &str) -> Result<QueryKey, key::Error> {
    protocol_key(
        &format!("{CLUSTER_PREFIX}/node/{}", node.to_qb64()),
        protocol,
    )
}

/// Runtime-scoped complete actor route for `QueryTarget::AllComplete` fan-out reads (`QUERY-02`).
///
/// The [`RuntimeSessionId`] keeps two hosts that share a [`NodeAid`] during failover from
/// colliding under Zenoh's `BestMatching` selection of one complete queryable. It also avoids
/// the stale `Noop` route a broker keeps after an undeclare, while `QueryTarget::AllComplete`
/// still reaches only live `.complete(true)` actors.
pub(crate) fn actor_complete_key(
    node: &NodeAid,
    protocol: &str,
    runtime: &RuntimeSessionId,
) -> Result<QueryKey, key::Error> {
    // The protocol comes last: an actor may be called `node` or `discover`.
    let owner = format!(
        "{CLUSTER_PREFIX}/node/{}/{}",
        node.to_qb64(),
        runtime.as_str()
    );
    protocol_key(&owner, protocol)
}

/// Where a node that dialed `node` calls its federated actor `protocol`.
pub(crate) fn federated_actor_key(node: &NodeAid, protocol: &str) -> Result<QueryKey, key::Error> {
    protocol_key(
        &format!("{FEDERATED_PREFIX}/node/{}", node.to_qb64()),
        protocol,
    )
}

/// Where a node that dialed `node` pulls the signed advertisement of one federated actor.
///
/// The key names the protocol, so a node outside the mesh learns only about actors it
/// already knows.
pub(crate) fn federated_discovery_key(
    node: &NodeAid,
    protocol: &str,
) -> Result<QueryKey, key::Error> {
    protocol_key(
        &format!("{FEDERATED_PREFIX}/discover/{}", node.to_qb64()),
        protocol,
    )
}

fn protocol_key(owner: &str, protocol: &str) -> Result<QueryKey, key::Error> {
    let key = QueryKey::try_from(format!("{owner}/{protocol}"))?;
    if protocol.contains('/') {
        return Err(key::Error::ReservedCharacter);
    }
    Ok(key)
}
