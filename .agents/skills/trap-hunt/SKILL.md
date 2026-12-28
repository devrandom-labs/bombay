---
name: trap-hunt
description: Cross-stack production trap hunt. Judges the operational physics of coupled repositories together - fault escalation, row TTL and CAS, projected-read freshness, actor turns and pool slots, blocking sidecars, deadline chains, storage growth, and pass-through wrappers - against three deployment envelopes, starting from the signals of architecture/trap-signals.sh. The deterministic signal report runs on every step that touches those surfaces; the two-judge hunt runs before approving a cross-crate or cross-repository `## Design` or R3 Council, and before freezing or releasing a cross-repository storage/runtime wave. Not for code or type purity of one scope (design-review) or spec conformance of one diff (council).
---

# Trap hunt

[design-review](../design-review/SKILL.md) asks whether one scope is designed
right. A [Council](../council/SKILL.md) asks whether one diff meets its spec.
Neither asks what the coupled system does in production: under a degraded
store, a rolling deploy, a full disk, or a deadline that one repository sets
and another outlives. A trap hunt asks that question across every coupled
repository at once: the storage adapter, the Bombay runtime, and the consumer
service.

## When it runs

Two tiers, so the Fable sub-budget (`HARNESS_FABLE_DAILY_LIMIT=15`) pays only
for the hunts that need two judges:

- **Signal report (deterministic, 0 LLM tokens):** every PR or step that
  touches storage, durability, state tables, projections, sagas, actor
  turns/pools, blocking sidecars, timeouts, or wrappers runs
  `bash architecture/trap-signals.sh <repo-root>...` over the changed
  repository and the roots it couples to. The step's normal R2 or R3 review
  dispositions every `[SIGNAL ...]` line in the changed and coupled modules
  (see [the signal report](#mandatory-input-the-signal-report)) before
  readiness.
- **Two-judge trap hunt (`CLAUDE_FABLE_RO` + `gemini-4-neon-high`):** per
  the Trap hunt row of [project.md](../../project.md#steps), before the
  `## Design` approval or R3 Council of a durability, state-table, projection,
  saga, pool/concurrency, or deadline change that spans crates or
  repositories, and before a cross-repository storage/runtime wave is frozen
  or released. Also when Joel asks for one.

Neither tier changes code. Accepted findings become cards for the owning lane
or repository.

## Judges

Two fresh read-only sessions that wrote none of the code, per
[Models](../../project.md#models):

- Claude Fable (`CLAUDE_FABLE_RO`, after
  `bash architecture/budget.sh reserve claude trap-hunt fable`).
- `gemini-4-neon-high` in `agy` with `AGY_RO`, after
  `bash architecture/budget.sh reserve agy trap-hunt gemini-4-neon-high`.

Every refusal exits `75`; its stderr line says which one it is
([Quota Pacing](../../project.md#quota-pacing--hard-circuit-breakers-architecturebudgetsh)):

```sh
status=0
bash architecture/budget.sh reserve claude trap-hunt fable 2> .cache/trap-hunt-budget.err || status=$?
if [ "$status" != 0 ]; then
  if grep -q '^budget: .* refused: pinned to ' .cache/trap-hunt-budget.err; then
    echo 'STEP later 720 claude refused by provider pin'
  elif grep -q '^budget: claude (fable) ' .cache/trap-hunt-budget.err; then
    bash architecture/budget.sh reserve claude trap-hunt opus # then run CLAUDE_RO
  else
    echo 'STEP later 120 claude budget/cooldown active'
  fi
fi
```

The `agy` reservation reads its refusal the same way, without the Fable
branch.

- A provider pin (`budget: <q> refused: pinned to <p>`) is no cap: the hunt
  stays cross-family and ends with `STEP later 720 <q> refused by provider pin`.
- The Fable sub-cap or Fable cooldown (`budget: claude (fable) ...`) costs
  only Fable: reserve Opus with
  `bash architecture/budget.sh reserve claude trap-hunt opus`, run the
  Claude judge as `CLAUDE_RO`, and record the substitution in the report.
- Any other refusal (a provider's daily cap or cooldown) sets the hunt aside
  with `STEP later 120 <provider> budget/cooldown active`; the opposite family
  is mandatory, so the hunt never runs with one judge.

Each judge gets the same brief: this skill, the card and its `## Design`, the
repository roots and commits, the signal report file, and the owner documents.
Neither sees the other's findings. Agreement follows the
[Council](../council/SKILL.md) rounds: a blocking finding needs evidence that
the other judge confirms or cannot refute.

## Mandatory input: the signal report

```sh
bash architecture/trap-signals.sh <storage-repo> <bombay-repo> <service-repo> > .cache/trap-signals.txt
```

It scans production `.rs` and `.sql` files only (no `tests/`, `benches/`,
`fuzz/`, `examples/`, `target/`, `*_test.rs`, or items under `#[cfg(test)]`,
`#[cfg(any(test, ...))]` or `#[cfg(all(..., test))]`), reads Rust code with
comments and string contents removed, reads SQL from `.sql` files and Rust
string literals, and prints one section per lens below, each site as
`[repo] path:line: snippet`. Deadlines and SQL table events are correlated
across every root: a table created in one repository and churned by another
still signals.
Every `[SIGNAL <category>:<name>]` line gets exactly one disposition in the
report of the hunt:

- `MITIGATED at <repo>:<file>:<line>` with `[OBSERVED]` (the code or config
  that removes the hazard, quoted) or `[EXECUTED]` (the test or command that
  proves it, with its output), or
- `TRAP`: a finding in the form below.

A signal points where to read; it is not a finding. A signal with no
disposition makes the hunt incomplete. A hazard that no signal shows is a gap
of the tool: report it as a finding and name the signal that
`trap-signals.sh` lacks.

## Cross-repository read rule

This skill **lifts** the single-crate read limit of
[design-review](../design-review/SKILL.md#scope). Judges must trace each call
chain end to end: from the service's handler or job, through the Bombay
actor, pool, projection, or saga, into the storage adapter's SQL or LSM call,
and back up the error path. A judgment that stops at a crate boundary is
`REASONED` at best.

## Deployment envelopes

Judge every signal in all three envelopes. A trap in any one is a finding.

1. **Constrained single node / shared database:** 2 GiB RAM, 10 GiB disk,
   10 Postgres connections shared by every pool, projection, saga, and
   migration of the process.
2. **Multi-replica active-active:** 2 or more replicas share one Postgres
   database; rolling `N -> N+1` deploys run old and new code side by side
   against one schema and one checkpoint table.
3. **Embedded / edge flash:** a Fjall LSM store on mobile or desktop flash;
   power loss at any instruction, bounded write amplification, and a disk
   that the user can fill.

## Lenses

Apply every lens. For a lens with no finding, write "none" and what you read.
Growth claims show their arithmetic; a figure without its inputs is an opinion.

1. **`[fault-domain]` Fault escalation.** `StoreFaultEscalation` is set on
   `StoreConfig::fault_escalation` (default `ReturnErrorOnly`; the other
   variant is `FailClosedShutdown`, `crates/bombay/src/durable/fault_escalation.rs`)
   for the store family and can be overridden per operational table via
   `StateTableHosting::fault_escalation` (bombay-rs 0.27.2). A
   `default-escalation` signal marks a `StateTableHosting::new()` or
   `::default()` (with or without `::<T>`) whose builder chain states no
   `.fault_escalation(...)`; an `unbounded-ram-projection` signal marks a
   `ProjectionHosting::new(...)` or `ProjectionHosting::<P>::new(...)` with
   no `.max_state_bytes(...)`. For each `default-escalation` signal:
   which escalation reaches this table, can a transient or `Uncertain` fault
   on an ephemeral table shut down the node that also hosts durable
   aggregates (requiring `.fault_escalation(StoreFaultEscalation::ReturnErrorOnly)`
   on ephemeral tables), and does the blast radius match the data's value? For each
   `unbounded-ram-projection` signal: the peak state bytes after 90 days
   (`keys x bytes per key`) against envelope 1's 2 GiB, and what
   `ProjectionHosting::max_state_bytes` (`crates/bombay/src/durable/projection.rs`)
   should be. Check `ProjectionOwner` (`SingleProcess` vs `Replica`) on
   `ProjectionHosting` and `ProjectionSinkHosting`, `TableProjectionOwner`
   (`SharedSingleCheckpoint` vs `ReplicaScoped`) on `TableProjectionHosting`,
   and `ProjectionSchemaPolicy` (`FailClosed` vs
   `RebuildOnMismatch`) under envelope 2: who owns the checkpoint while `N` and
   `N+1` both run, and what a rebuild costs on the full 90-day log.
2. **`[ttl-and-cas]` Row TTL and CAS.** An expired row stays physical until a
   sweep removes it. For each `absent-on-ttl-module` signal: can an expired but
   unswept row make `ExpectedEntry::Absent` fail forever (a permanent
   `Conflict` lockout for that key), and can a reader return a row past its
   `expires_at`? Name the sweep, its cadence, and the read-side expiry check,
   or the `ExpectedEntry::Revision` / `Present` form that replaces `Absent`.
   Compute unswept rows at steady state: `insert rate x (TTL + sweep interval)`.
3. **`[read-side-security]` Projected reads.**
   `app.projected_table::<T, _>()` returns a `ReadOnlyStateTable<T>` that a
   `TableProjection` fills, so a read is only as fresh as that projection
   (`crates/bombay/src/application/table_projection.rs`).
   `app.state_table_read_only::<T, _>()` reads an ordinary authoritative
   `StateTable<T>` (`crates/bombay/src/application/state_table.rs`) and has
   no projection lag. The `unverified-projected-table-read` signal marks each
   `.get(` / `.scan(` call (also when rustfmt wraps its arguments onto later
   lines) in a file that acquires a projected table (`.projected_table`) or
   declares one (`TableProjection` beside a `ReadOnlyStateTable`) and shows no
   status check: `ProjectionStatus::Live`, `.status()`, or `.catch_up(`.
   Importing `ProjectionStatus` is no check. For each signal: can the read run
   while the projection is `CatchingUp`, `Reloading`, or `Failed`
   (`ProjectionStatus`) and so authorize from stale state (for example a
   revoked peer still admitted)? Name the `ProjectionStatus::Live` check or
   `catch_up` watermark that fails the read closed, and what the service
   returns meanwhile.
4. **`[turn-and-pool]` Turns and slots.** `Answer::then`, a chained
   `ActorAnswer::then`, and `ReplyHandle::respond_async` keep the actor's
   state unavailable to other calls until the future and its fold settle
   (`crates/bombay/src/application/answer.rs`,
   `crates/bombay/src/application/answer/reply.rs`);
   `Answer::pipe(limit, future, |actor, outcome| ...)` and a chained
   `ActorAnswer::pipe` release the turn at once and deliver `PipeRefusal`
   without polling the future when `limit` is full
   (`crates/bombay/src/application/answer/pipe.rs`). In a file that builds
   answers, a chained `.then(` or `.pipe(` whose first argument is no closure
   counts as the chained form (`bool::then` and `FutureExt::then` take a
   closure first). On a `.workers(n)` or `.keyed_workers::<K>(n)` pool a
   worker slot stays assigned until every piped continuation of that call
   settles; `piped-slot-lease` marks each pipe in a crate that declares such
   a pool. For each signal: the worst future
   latency, the mailbox depth it builds at peak rate
   (`rate x latency`), whether `.backlog(n)` / `.shed_on_full()` bound it, and
   whether one slow dependency can occupy all `n` slots.
5. **`[blocking-sidecar]` Blocking sidecars.** Synchronous work (an HSM or
   PKCS#11 session, a Fjall scan or compaction worker, a `rustix::event::poll`
   loop) runs off the actor threads through `blocking::run`,
   `spawn_blocking`, or a dedicated OS thread. Three hazards:
   - **Head-of-line queueing:** a device or store worker that serves one
     request at a time (one PKCS#11 session, one Fjall worker thread) makes
     every caller wait behind the slowest request; queue depth is
     `arrival rate x service time`, and a full queue blocks or grows memory
     unless the queue is bounded.
   - **Abandoned work keeps running:** a caller whose timeout fires drops the
     future of `blocking::run`, but "started work cannot be interrupted:
     dropping the returned future abandons the output, never the work"
     (`crates/bombay/src/application/blocking.rs`). The closure keeps its
     thread, its session, and its `BlockingLimiter` slot until it returns, so
     retries after timeouts stack up live work.
   - **No admission cap:** without a `BlockingLimiter` the only bound is the
     Tokio blocking pool (default `max_blocking_threads` 512, tokio
     `src/runtime/builder.rs`), far above what one device or one
     store can serve. Every blocking path needs a `BlockingLimiter` sized to
     what the device or store serves; an OS thread needs a bounded queue
     (`sync_channel`, `MailboxCapacity`, `NonZeroUsize`, `BlockingConfig`).

   The `unbounded-blocking-work` signal marks a `blocking::run(` or
   `spawn_blocking(` call in a file with no `BlockingLimiter`, and a
   `thread::spawn(` or `thread::Builder` in a file with no bounded queue
   capacity. The check is per file, so a listed site in a file that holds a
   limiter still needs reading. For each signal: the service time per call,
   the arrival rate at peak, the queue depth, what a caller timeout leaves
   running, and the limiter or queue bound that stops it (`BlockingConfig`
   `max_open_scans`, `scan_batch_rows`, `scan_batch_bytes` on the storage
   side).
6. **`[timeout-chain]` Deadline chains.** Lay the `[deadline]` ladder of the
   report out per request path, outermost first. Each inner deadline
   (`statement_timeout`, `lock_timeout`, `idle_in_transaction_session_timeout`,
   pool `acquire_timeout`) must end before the outer one (`call_timeout`,
   `request_timeout`) that waits on it; otherwise the caller gives up while the
   database still holds the connection and its locks. Postgres disables
   `statement_timeout`, `lock_timeout`, and
   `idle_in_transaction_session_timeout` by default (PostgreSQL documentation,
   *Client Connection Defaults*), so a path with no explicit setting has no
   inner deadline at all (`deadlock_timeout` is a lock-wait check interval, not
   a deadline). The `deadline-inversion` signal marks an inner deadline equal
   to or longer than the shortest outer deadline of any root: an inner deadline
   must end strictly before the outer one. For each `deadline-inversion`
   signal, and each path with no inner deadline: how many of envelope 1's 10
   connections can orphaned work hold, and for how long.
7. **`[storage-physics]` Storage growth.** The `table-missing-autovacuum`
   signal marks a `CREATE TABLE` (in any root) whose table has an
   `expires_at` column or is churned in any root by `DELETE FROM`, `UPDATE`,
   or `INSERT ... ON CONFLICT ... DO UPDATE`, in `.sql` files or Rust string
   literals, and that no `CREATE TABLE ... WITH (...)` or
   `ALTER TABLE ... SET (...)` tunes with `autovacuum_vacuum_scale_factor`
   (a statement that sets `autovacuum_enabled = false` tunes nothing). For
   each `table-missing-autovacuum` signal: autovacuum starts on a table only when
   its dead tuples exceed `autovacuum_vacuum_threshold +
   autovacuum_vacuum_scale_factor x reltuples` (defaults `50` and `0.2`,
   PostgreSQL documentation, *Routine Vacuuming*, The Autovacuum Daemon).
   Compute the dead tuples and bytes a TTL or `DELETE` table holds before its
   first vacuum, its 90-day size, and the share of envelope 1's 10 GiB disk.
   Check that long-running snapshots (`pg_current_snapshot`, export sessions)
   cannot hold back the vacuum horizon, and that `pg_advisory_xact_lock` keys
   cannot collide across services. For Fjall keyspaces (`max_memtable_size`,
   `filter_policy`, compaction strategy): memtable RAM per keyspace times the
   keyspace count against envelope 1, write amplification of the compaction
   strategy on flash (envelope 3; O'Neil et al., *The Log-Structured
   Merge-Tree*, Acta Informatica 33, 1996), and the state after power loss
   mid-compaction.
8. **`[anti-wrapper]` Replace in place, never wrap.** `first-party-wrapper`
   marks a tuple struct whose first field, or a brace struct whose only field,
   is a first-party handle or store (`Entities`, `ReadOnlyEntities`,
   `StateTable`, `ReadOnlyStateTable`, `ProjectionRef`, `SinkRef`, `SagaRef`,
   `ActorRef`, `RemoteRef`, `FjallStore`, `PostgresStore`, `InMemoryStore`),
   on one line or wrapped by rustfmt; `dyn-port-shim` marks `Arc<dyn ...>` /
   `Box<dyn ...>` other than an `Error` cause. For every
   `first-party-wrapper`, `deref-delegation`, and `dyn-port-shim` signal:
   reject as a **High** blocker any pass-through wrapper, adapter shim,
   `Deref` delegation, or `Arc<dyn *>` / `Box<dyn *>` erasure around internal
   types or first-party crates (`bombay*`, `mnesis*`, `cesr*`, `keri*`).
   Always replace superseded types in place and fix missing capabilities
   directly in the upstream crate; thin newtypes or narrow Port traits are
   permitted only on the extremely rare occasion where genuine domain isolation
   or [ADR 0001](../../../docs/adr/0001-layer-bombay-crates.md) layer
   segregation requires them.

## Finding form

```text
<lens>: <trap in one line>
Where:     <repo>:<file>:<line>, and every other site of the chain
Envelope:  1 | 2 | 3 (each one it breaks in)
Trigger:   the concrete sequence of events that springs it
Blast:     what fails, for whom, for how long; the arithmetic
Fix:       the change, its owning repo and lane
Signal:    the [SIGNAL ...] line it dispositions, or the signal the tool lacks
Evidence:  EXECUTED | OBSERVED | REASONED
```

- `EXECUTED`: a test, query, or command was run; quote its output.
- `OBSERVED`: the code or config was read at the cited lines; quote them.
- `REASONED`: inferred. A `REASONED` finding cannot block or clear readiness
  by itself ([Council](../council/SKILL.md#round-2-cross-examination)).
- A finding that changes a product rule, a context boundary, or the stack is
  a decision for Joel.

## Result

The hunt's report holds: the commits of every root, the hash of
`.cache/trap-signals.txt`, one disposition per signal, the findings by
severity, the judges and their models, and the cards made. Unresolved `TRAP`
findings of severity High block the `## Design` approval or the wave release.
