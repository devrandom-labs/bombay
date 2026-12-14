# Remote Topic

One program subscribes to the `sensors/readings` topic; another publishes
numbered readings to it over Bombay's mTLS mesh. Both register a `TopicNode`
actor and open their topic handle through it:
`app.topic_subscriber::<TopicNode, Reading, _>(..)` and
`app.topic_publisher::<TopicNode, Reading, _>(..)`. A handle lives no longer
than its actor.

Every publication is signed by the publisher's node identity. The subscriber
verifies the proof, the deployment, the topic and the publisher's sequence
before it delivers a reading, and reports each reading's provenance:
`Initial` for the first sequence it sees from a publisher, `InOrder` for the
next one.

This example proves with `SimulatedMeshIdentity`: a keyed SHA-256 digest of
one shared secret that only tests and examples may use. It joins with
`.test_identity(...)`, the explicit opt-in to simulated proofs.

## Run

```sh
nix develop -c cargo test --locked -p bombay-example-remote-topic --test processes
```

To run the roles yourself, start the subscriber, then the publisher:

```sh
nix develop -c cargo run --locked -p bombay-example-remote-topic -- \
  subscribe 3 30000 localhost:7447 tests/transport-custody/certificates 1337
nix develop -c cargo run --locked -p bombay-example-remote-topic -- \
  publish 3 5000 localhost:7447 tests/transport-custody/certificates 1337
```

The command line is `(subscribe | publish) COUNT WAIT_MS HOST:PORT
CERTIFICATES SECRET`. The certificate directory supplies `root-ca.pem` and the
`recipient-` (subscriber) or `caller-` (publisher) `certificate.pem` and
`private-key.pem`. The subscriber listens on `HOST:PORT`, prints
`topic subscribed` once its subscription is declared, and exits after `COUNT`
readings or `WAIT_MS` milliseconds. The publisher waits up to `WAIT_MS` for a
matching subscriber, then publishes readings `1..=COUNT`.

## Results

| Program and outcome | Output | Exit |
| --- | --- | --- |
| Subscriber received `COUNT` verified readings | `reading N from <AID> as <provenance>, total T` | 0 |
| Publisher published every reading | `published reading N as sequence S` | 0 |
| Refused: startup, TLS, authority, no matching subscriber, or a stopped subscription | `topic refused: ...` | 1 |
| Uncertain: the subscriber's wait elapsed, or a publication may not have left | `topic uncertain: ...` | 2 |
| The run finished, but local shutdown failed | `topic shutdown refused: ...` | 3 |

A failed shutdown is always printed. It sets exit 3 only when the run itself
succeeded; a refused or uncertain run keeps its exit 1 or 2.

A publisher with a foreign certificate never joins the mesh, so it finds no
matching subscriber and publishes nothing. A publisher proving with the wrong
secret does publish, and exits 0, because a publication has no reply. The
subscriber drops its readings unverified, so they are never delivered and
never move the subscriber's sequence tracking.
