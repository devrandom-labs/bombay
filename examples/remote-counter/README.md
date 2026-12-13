# Remote Counter

One program serves a `Counter`; another calls it over Bombay's mTLS mesh.
The whole remote surface is `.identity(...)`, `#[bombay::actor(remote)]`,
`.expose()` and `app.remote::<Counter>(server_aid)`.

This example proves with `SimulatedMeshIdentity`: a keyed SHA-256 digest of
one shared secret that only tests and examples may use. It joins with
`.test_identity(...)`, the explicit opt-in to simulated proofs; `.identity(...)`
runs a `Production` deployment, which refuses to start with it.

## Run

```sh
nix develop -c cargo test --locked -p bombay-example-remote-counter --test processes
```

To run the roles yourself, start the server, then the customer:

```sh
nix develop -c cargo run --locked -p bombay-example-remote-counter -- \
  serve localhost:7447 tests/transport-custody/certificates 1337
nix develop -c cargo run --locked -p bombay-example-remote-counter -- \
  call 3000 localhost:7447 tests/transport-custody/certificates 1337
```

The certificate directory supplies `root-ca.pem` and the `recipient-` (server)
or `caller-` (customer) `certificate.pem` and `private-key.pem`. The server
prints `counter serving` once its route is declared and serves until its
standard input closes.

## Results

| Customer outcome | Output | Exit |
| --- | --- | --- |
| The call ran and replied | `counter value: N` | 0 |
| Provably not run: startup, TLS, discovery or denial refused | `counter refused: ...` | 1 |
| May have run: no verified reply within `WAIT_MS` | `counter uncertain: ...` | 2 |
| The call ran and replied, but local shutdown failed | `counter value: N` / `counter shutdown refused: ...` | 3 |

A customer with a foreign certificate is refused before anything is sent. A
customer proving with the wrong secret is dropped unanswered by the server and
reports uncertainty: it never claims the call did not run.
