#!/usr/bin/env bash
# Self-test of architecture/trap-signals.sh: CLI errors, a run on this
# repository, and a three-repository fixture in which every signal fires and
# then disappears once its mitigation is applied.
set -euo pipefail
export LC_ALL=C CDPATH=

tool=${1:-$PWD/architecture/trap-signals.sh}

work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
out=$work/out

has() {
  grep -Fxq -- "$1" "$out" || {
    printf 'trap-signals-test: missing line: %s\n' "$1" >&2
    exit 1
  }
}
lacks() {
  if grep -Fq -- "$1" "$out"; then
    printf 'trap-signals-test: unexpected text: %s\n' "$1" >&2
    exit 1
  fi
}
signals() { grep -c '^\[SIGNAL ' "$out" || true; }
expect_signals() {
  local count
  count=$(signals)
  [ "$count" -eq "$1" ] || {
    printf 'trap-signals-test: %s signals, expected %s\n' "$count" "$1" >&2
    exit 1
  }
}
expect_exit() {
  local want=$1 status=0
  shift
  bash "$tool" "$@" > "$out" 2> "$work/err" || status=$?
  [ "$status" -eq "$want" ] || {
    printf 'trap-signals-test: exit %s for %s, expected %s\n' "$status" "$*" "$want" >&2
    cat "$work/err" >&2
    exit 1
  }
}

# CLI errors exit 2 with a usage or root message.
expect_exit 2 --unknown
grep -Fxq 'trap-signals: unknown option: --unknown' "$work/err"
grep -Fxq 'Usage: trap-signals.sh [--strict] [repo-root]...' "$work/err"
expect_exit 2 --help
grep -Fxq 'Usage: trap-signals.sh [--strict] [repo-root]...' "$work/err"
expect_exit 2 "$work/missing"
grep -Fxq "trap-signals: absent repository root: $work/missing" "$work/err"
expect_exit 2 . "$work/missing"

# This repository scans clean of errors and prints all eight sections.
expect_exit 0 .
for section in \
  '== [fault-domain] Store, Table, Projection & Saga Fault-Escalation Matrix ==' \
  '== [ttl-and-cas] Physical-Row TTL, Lazy-Expiry & CAS Precondition Surface ==' \
  '== [read-side-security] Projection Watermark, Rebuild & Fail-Closed Reader Surface ==' \
  '== [turn-and-pool] Actor Turn Blocking, Piped Continuations & Worker-Slot Leases ==' \
  '== [blocking-sidecar] Blocking Sidecars, OS Threads & Admission Caps ==' \
  '== [timeout-chain] Cross-Boundary Deadline & Session Guard Inventory ==' \
  '== [storage-physics] SQL Migrations, MVCC Cutoffs & LSM Keyspace Compaction Surface ==' \
  '== [anti-wrapper] Pass-Through Wrappers, Deref Delegation & Dynamic Port Shims ==' \
  '== [fact-conservation] Law-2 Authoritative-Fact & Monotonic-Uncertainty Conservation ==' \
  '== [api-ergonomics] Public Trait Lifetimes, Macro Projections & Abstraction Cliffs =='; do
  has "$section"
done

storage=$work/storage runtime=$work/runtime service=$work/service
mkdir -p "$storage/migrations" "$storage/src" "$storage/tests" "$storage/target/debug" \
  "$runtime/crates/hub/src/flow" "$runtime/crates/edge/src" "$runtime/examples" "$runtime/benches" \
  "$service/src" "$service/fuzz"

# storage: SQL tables, inner deadlines, an upsert in a raw Rust string, and an
# LSM keyspace. The tables churn from the service root, not from here.
cat > "$storage/migrations/0001_tables.sql" <<'SQL'
-- CREATE TABLE app.commented_DECOY (expires_at timestamptz);
CREATE TABLE IF NOT EXISTS app.replay_nonces (
    nonce bytea PRIMARY KEY,
    expires_at timestamptz NOT NULL
);
CREATE TABLE app.session_grants (
    grant_id bigint PRIMARY KEY, -- DELETE FROM app.DECOYTrailing
    revoked boolean NOT NULL DEFAULT false
);
CREATE TABLE app.audit_marks (
    mark_id bigint PRIMARY KEY,
    seen boolean NOT NULL
) WITH (autovacuum_enabled = false);
CREATE TABLE app.peer_cursors (peer bytea PRIMARY KEY, position bigint NOT NULL);
CREATE INDEX replay_nonces_expiry ON app.replay_nonces (expires_at);
SELECT set_config('statement_timeout', '30s', false);
SELECT set_config('deadlock_timeout', '60s', false);
SET lock_timeout TO '500us';
SET idle_in_transaction_session_timeout = '1h';
SQL
# Turning autovacuum off is no tuning, even beside a scale factor.
cat > "$storage/migrations/0002_marks.sql" <<'SQL'
ALTER TABLE app.audit_marks SET (autovacuum_vacuum_scale_factor = 0.01, autovacuum_enabled = off);
SQL
cat > "$storage/src/cursor.rs" <<'RUST'
pub const SAVE_CURSOR: &str = r#"
    INSERT INTO "app"."peer_cursors" (peer, position) VALUES ($1, $2)
    ON CONFLICT (peer) DO UPDATE SET position = excluded.position
"#;
RUST
cat > "$storage/src/lib.rs" <<'RUST'
pub mod cursor;

pub fn open_orders(db: &Database) -> Result<Keyspace, Error> {
    db.keyspace("orders", KeyspaceCreateOptions::default().max_memtable_size(8 << 20))
}

pub fn pool() -> PoolOptions {
    PoolOptions::new().acquire_timeout(Duration::from_secs(
        30
    ))
}

pub fn scans() -> BlockingConfig {
    BlockingConfig::default().max_open_scans(8)
}

pub fn detector() -> LockConfig {
    LockConfig::default().deadlock_timeout(Duration::from_secs(60))
}

#[cfg(test)]
mod tests {
    fn decoy() {
        let _ = StateTableHosting::<DECOYTestModule>::new();
        let _ = Answer::then(ready(()), |_, ()| Answer::none());
    }
}
RUST
decoy='pub fn decoy() { let _ = StateTableHosting::<DECOYPath>::new(); Answer::then(f, g); }'
for path in tests/decoy.rs target/debug/decoy.rs src/store_test.rs src/test.rs src/tests.rs; do
  printf '%s\n' "$decoy" > "$storage/$path"
done
printf '%s\n' "$decoy" > "$runtime/examples/decoy.rs"
printf '%s\n' "$decoy" > "$runtime/benches/decoy.rs"
printf '%s\n' "$decoy" > "$service/fuzz/decoy.rs"

# runtime: hosting registrations, a TTL table CAS, a keyed pool with a piped
# turn, turns that hold the actor until a future settles, and blocking work.
cat > "$runtime/crates/hub/src/app.rs" <<'RUST'
use bombay::{App, ProjectionHosting, StateTableHosting, StoreConfig};

// StateTableHosting::<DECOYComment>::new()
pub fn build(store: Store) -> App {
    App::new()
        .store(StoreConfig::new(store))
        .state_table(StateTableHosting::<ReplayNonceTable>::new())
        .projection(ProjectionHosting::new(name("revoked-peers"), SINGLE, RevokedPeerProjector))
        .projection(ProjectionHosting::<PeerCountProjector>::new(name("peer-count"), SINGLE, PeerCountProjector))
        .table_projection(TableProjectionHosting::new(name("grants"), TableProjectionOwner::SharedSingleCheckpoint, GrantProjector))
}
RUST
cat > "$runtime/crates/hub/src/nonce.rs" <<'RUST'
#[cfg(test)]
mod tests {
    const DECOY: ExpectedEntry = ExpectedEntry::Absent;
}

pub struct ReplayNonceTable;

impl StateTableSchema for ReplayNonceTable {
    const NAME: &'static str = "replay-nonces";
}

pub fn claim(table: &StateTable<ReplayNonceTable>, key: Key, now: ExpiryTick) -> TableBatch {
    table.batch().expect(key, ExpectedEntry::Absent).put(key, now)
}
RUST
# A create-only CAS in a module without TTL is no signal; production code after
# a one-line #[cfg(test)] item, and a #[cfg(all(not(test), ...))] item, are
# still scanned.
cat > "$runtime/crates/hub/src/orders.rs" <<'RUST'
#[cfg(test)]
mod fixtures;

pub fn insert(table: &StateTable<OrderTable>, key: Key, order: OrderEntity) -> TableBatch {
    table.batch().expect(key, ExpectedEntry::Absent).put(key, order)
}

#[cfg(any(test, feature = "testing"))]
pub fn decoy_any() -> StateTableHosting<DECOYAny> { StateTableHosting::<DECOYAny>::new() }

#[cfg(all(not(test), feature = "durable"))]
pub fn hosted() -> StateTableHosting<OrderTable> {
    StateTableHosting::<OrderTable>::new()
        .fault_escalation(StoreFaultEscalation::ReturnErrorOnly)
}
RUST
# The piped turn lives in another module of the crate that declares the pool.
cat > "$runtime/crates/hub/src/pool.rs" <<'RUST'
pub fn pool(ledger: LedgerWorker) -> KeyedPooled<LedgerWorker, AccountKey> {
    ledger.keyed_workers::<AccountKey>(4)
}
RUST
cat > "$runtime/crates/hub/src/flow/forward.rs" <<'RUST'
pub fn forward(work: Work) -> ActorAnswer<LedgerWorker> {
    Answer::pipe(LIMIT, work.run(), |w: &mut LedgerWorker, out| w.record(out))
}
RUST
# API names inside string literals, block comments and trailing comments are
# no sites; code after a string that holds `//` still is.
cat > "$runtime/crates/edge/src/hint.rs" <<'RUST'
pub const HINT: &str = "stage the awaited work with Answer::then(DECOYString)";
/* StateTableHosting::<DECOYBlock>::new()
   Answer::then(DECOYBlock) */
pub fn idle() {} // StateTableHosting::<DECOYTrailing>::new()
pub const DOCS: &str = "http://example.invalid/tables"; pub fn grants() -> GrantHosting { StateTableHosting::default() }
RUST
cat > "$runtime/crates/edge/src/turn.rs" <<'RUST'
const QUOTE: char = '"';

pub fn lookup(reply: ReplyHandle<PeerLookup>, client: Client) -> Answer {
    reply.respond_async(client.fetch())
}

pub fn refresh(client: Client) -> ActorAnswer<ConsumerHub> {
    Answer::then(client.refresh(), |hub: &mut ConsumerHub, out| hub.store(out))
}

pub fn audit(client: Client, due: bool) -> ActorAnswer<ConsumerHub> {
    let _ = due.then(|| client.mark());
    ActorAnswer::effect(client.log()).then(client.audit(), |hub: &mut ConsumerHub, out| hub.store(out))
}
RUST
cat > "$runtime/crates/edge/src/hsm.rs" <<'RUST'
use std::thread::Builder as ThreadBuilder;

pub async fn sign(session: Session, payload: Payload) -> Result<Signature, BlockingError> {
    blocking::run(move || session.sign(&payload)).await
}

pub fn start_worker(queue: Receiver<Job>) -> JoinHandle<()> {
    thread::Builder::new().name("fjall-worker".into()).spawn(move || drain(queue)).expect("spawn")
}
RUST

# service: the churn of the storage root's tables, projected and authoritative
# table reads, the outer call deadline, and pass-through wrappers.
cat > "$service/src/sweep.rs" <<'RUST'
pub const SWEEP_GRANTS: &str = "DELETE FROM
    app.session_grants WHERE revoked"; // DELETE FROM app.DECOYComment
pub const MARK_SEEN: &str = "UPDATE app.audit_marks\n    SET seen = true WHERE mark_id = $1";
RUST
cat > "$service/src/read.rs" <<'RUST'
use bombay::durable::ProjectionStatus;
use bombay::durable::ProjectionStatus::Live;

pub type GrantStatus = ProjectionStatus;

pub async fn grant(app: &RunningApp, key: Key) -> Result<Option<SessionGrant>, ReadError> {
    let grants: ReadOnlyStateTable<SessionGrantTable> = app.projected_table::<SessionGrantTable, _>();
    grants.get(
        &key,
    )
    .await
}
RUST
cat > "$service/src/ledger.rs" <<'RUST'
pub async fn balance(app: &RunningApp, key: Key) -> Result<Option<Balance>, ReadError> {
    let ledger: ReadOnlyStateTable<LedgerTable> = app.state_table_read_only::<LedgerTable, _>();
    ledger.get(&key).await
}
RUST
cat > "$service/src/client.rs" <<'RUST'
pub fn client() -> ClientConfig {
    ClientConfig::default().call_timeout(Duration::from_secs(5))
}

#[cfg(all(test, feature = "live"))]
mod live {
    const DECOY: ClientConfig = ClientConfig::default().call_timeout(Duration::from_millis(1));
}

#[cfg(all(feature = "live", test))]
const DECOY_LATE: ClientConfig = ClientConfig::default().call_timeout(Duration::from_millis(2));
RUST
cat > "$service/src/wrappers.rs" <<'RUST'
pub struct HostedLedgerWrap(pub Entities<OrderEntity>);

impl core::ops::Deref for HostedLedgerWrap {
    type Target = Entities<OrderEntity>;
    fn deref(&self) -> &Self::Target { &self.0 }
}

pub struct LegacyClockShim {
    pub port: Arc<dyn ClockPort>,
    pub cause: Box<dyn core::error::Error + Send + Sync>,
    pub root: Box<dyn ::std::error::Error + Send + Sync>,
}

pub struct GrantTableWrap(
    pub StateTable<SessionGrantTable>,
);

pub struct PeerRefWrap {
    inner: ActorRef<PeerActor>,
}

pub struct RemotePeer {
    peer: RemoteRef<PeerActor>,
    since: Instant,
}
RUST

run_fixture() {
  expect_exit 0 "$storage" "$runtime" "$service"
  lacks DECOY
}

unfixed_default_escalation='[SIGNAL fault-domain:default-escalation] [runtime] crates/hub/src/app.rs:7: .state_table(StateTableHosting::<ReplayNonceTable>::new())'
unfixed_default_hosting='[SIGNAL fault-domain:default-escalation] [runtime] crates/edge/src/hint.rs:5: pub const DOCS: &str = "http://example.invalid/tables"; pub fn grants() -> GrantHosting { StateTableHosting::default() }'
unfixed_projection='[SIGNAL fault-domain:unbounded-ram-projection] [runtime] crates/hub/src/app.rs:8: .projection(ProjectionHosting::new(name("revoked-peers"), SINGLE, RevokedPeerProjector))'
unfixed_typed_projection='[SIGNAL fault-domain:unbounded-ram-projection] [runtime] crates/hub/src/app.rs:9: .projection(ProjectionHosting::<PeerCountProjector>::new(name("peer-count"), SINGLE, PeerCountProjector))'
unfixed_absent='[SIGNAL ttl-and-cas:absent-on-ttl-module] [runtime] crates/hub/src/nonce.rs:13: table.batch().expect(key, ExpectedEntry::Absent).put(key, now)'
unfixed_read='[SIGNAL read-side-security:unverified-projected-table-read] [service] src/read.rs:8: grants.get('
unfixed_respond='[SIGNAL turn-and-pool:non-reentrant-async-turn] [runtime] crates/edge/src/turn.rs:4: reply.respond_async(client.fetch())'
unfixed_then='[SIGNAL turn-and-pool:non-reentrant-async-turn] [runtime] crates/edge/src/turn.rs:8: Answer::then(client.refresh(), |hub: &mut ConsumerHub, out| hub.store(out))'
unfixed_chained_then='[SIGNAL turn-and-pool:non-reentrant-async-turn] [runtime] crates/edge/src/turn.rs:13: ActorAnswer::effect(client.log()).then(client.audit(), |hub: &mut ConsumerHub, out| hub.store(out))'
unfixed_lease='[SIGNAL turn-and-pool:piped-slot-lease] [runtime] crates/hub/src/flow/forward.rs:2: Answer::pipe(LIMIT, work.run(), |w: &mut LedgerWorker, out| w.record(out)) (same crate declares a worker pool at crates/hub/src/pool.rs:2)'
unfixed_blocking_run='[SIGNAL blocking-sidecar:unbounded-blocking-work] [runtime] crates/edge/src/hsm.rs:4: blocking::run(move || session.sign(&payload)).await'
unfixed_thread='[SIGNAL blocking-sidecar:unbounded-blocking-work] [runtime] crates/edge/src/hsm.rs:8: thread::Builder::new().name("fjall-worker".into()).spawn(move || drain(queue)).expect("spawn")'
unfixed_statement="[SIGNAL timeout-chain:deadline-inversion] [storage] migrations/0001_tables.sql:16: SELECT set_config('statement_timeout', '30s', false); (30000ms >= shortest outer deadline 5000ms at [service] src/client.rs:2)"
unfixed_acquire='[SIGNAL timeout-chain:deadline-inversion] [storage] src/lib.rs:8: PoolOptions::new().acquire_timeout(Duration::from_secs( 30 (30000ms >= shortest outer deadline 5000ms at [service] src/client.rs:2)'
unfixed_idle="[SIGNAL timeout-chain:deadline-inversion] [storage] migrations/0001_tables.sql:19: SET idle_in_transaction_session_timeout = '1h'; (3600000ms >= shortest outer deadline 5000ms at [service] src/client.rs:2)"
unfixed_serial_sum='[SIGNAL timeout-chain:serial-deadline-sum-inversion] [storage] src/lib.rs:8 + [storage] migrations/0001_tables.sql:16: acquire_timeout (30000ms) + statement_timeout (30000ms) = 60000ms >= shortest outer deadline 5000ms at [service] src/client.rs:2'
unfixed_nonces='[SIGNAL storage-physics:table-missing-autovacuum] [storage] migrations/0001_tables.sql:2: CREATE TABLE IF NOT EXISTS app.replay_nonces ( (expires_at column; no autovacuum_vacuum_scale_factor)'
unfixed_grants='[SIGNAL storage-physics:table-missing-autovacuum] [storage] migrations/0001_tables.sql:6: CREATE TABLE app.session_grants ( (DELETE FROM at [service] src/sweep.rs:1; no autovacuum_vacuum_scale_factor)'
unfixed_marks='[SIGNAL storage-physics:table-missing-autovacuum] [storage] migrations/0001_tables.sql:10: CREATE TABLE app.audit_marks ( (UPDATE at [service] src/sweep.rs:3; no autovacuum_vacuum_scale_factor)'
unfixed_cursors='[SIGNAL storage-physics:table-missing-autovacuum] [storage] migrations/0001_tables.sql:14: CREATE TABLE app.peer_cursors (peer bytea PRIMARY KEY, position bigint NOT NULL); (INSERT ... ON CONFLICT DO UPDATE at [storage] src/cursor.rs:2; no autovacuum_vacuum_scale_factor)'
unfixed_wrap='[SIGNAL anti-wrapper:first-party-wrapper] [service] src/wrappers.rs:1: pub struct HostedLedgerWrap(pub Entities<OrderEntity>);'
unfixed_deref='[SIGNAL anti-wrapper:deref-delegation] [service] src/wrappers.rs:3: impl core::ops::Deref for HostedLedgerWrap {'
unfixed_dyn='[SIGNAL anti-wrapper:dyn-port-shim] [service] src/wrappers.rs:9: pub port: Arc<dyn ClockPort>,'
unfixed_tuple_wrap='[SIGNAL anti-wrapper:first-party-wrapper] [service] src/wrappers.rs:14: pub struct GrantTableWrap('
unfixed_brace_wrap='[SIGNAL anti-wrapper:first-party-wrapper] [service] src/wrappers.rs:18: pub struct PeerRefWrap {'

run_fixture
cp "$out" "$work/first"
for line in "$unfixed_default_escalation" "$unfixed_default_hosting" "$unfixed_projection" "$unfixed_typed_projection" \
  "$unfixed_absent" "$unfixed_read" "$unfixed_respond" "$unfixed_then" "$unfixed_chained_then" "$unfixed_lease" \
  "$unfixed_blocking_run" "$unfixed_thread" "$unfixed_statement" "$unfixed_acquire" "$unfixed_idle" "$unfixed_serial_sum" \
  "$unfixed_nonces" "$unfixed_grants" "$unfixed_marks" "$unfixed_cursors" \
  "$unfixed_wrap" "$unfixed_deref" "$unfixed_dyn" "$unfixed_tuple_wrap" "$unfixed_brace_wrap"; do
  has "$line"
done
expect_signals 25
# An error cause is no port shim, a two-field struct is no wrapper, and an
# authoritative (unprojected) table read is no projected read.
lacks 'Box<dyn core::error::Error'
lacks 'Box<dyn ::std::error::Error'
lacks 'struct RemotePeer'
lacks '[SIGNAL read-side-security:unverified-projected-table-read] [service] src/ledger.rs'
# A closure-taking bool::then is no chained turn; deadlock_timeout is no deadline.
lacks 'due.then'
has '[storage] src/lib.rs:18: LockConfig::default().deadlock_timeout(Duration::from_secs(60))'
lacks '[deadline] 60000ms'
has 'trap-signals: 3 root(s)'
has "  [storage] $(cd "$storage" && pwd -P) (4 production files)"
has "  [runtime] $(cd "$runtime" && pwd -P) (8 production files)"
has "  [service] $(cd "$service" && pwd -P) (5 production files)"
has '[runtime] crates/hub/src/app.rs:6: .store(StoreConfig::new(store))'
has '[runtime] crates/hub/src/app.rs:10: .table_projection(TableProjectionHosting::new(name("grants"), TableProjectionOwner::SharedSingleCheckpoint, GrantProjector))'
has '[runtime] crates/hub/src/orders.rs:13: StateTableHosting::<OrderTable>::new()'
has '[runtime] crates/hub/src/nonce.rs:8: impl StateTableSchema for ReplayNonceTable {'
has '[runtime] crates/hub/src/orders.rs:5: table.batch().expect(key, ExpectedEntry::Absent).put(key, order)'
lacks '[SIGNAL ttl-and-cas:absent-on-ttl-module] [runtime] crates/hub/src/orders.rs'
has '[service] src/ledger.rs:2: let ledger: ReadOnlyStateTable<LedgerTable> = app.state_table_read_only::<LedgerTable, _>();'
has '[runtime] crates/hub/src/pool.rs:2: ledger.keyed_workers::<AccountKey>(4)'
has '[runtime] crates/edge/src/hsm.rs:1: use std::thread::Builder as ThreadBuilder;'
has '[storage] src/lib.rs:14: BlockingConfig::default().max_open_scans(8)'
has '[storage] src/lib.rs:4: db.keyspace("orders", KeyspaceCreateOptions::default().max_memtable_size(8 << 20))'
has '[storage] migrations/0001_tables.sql:15: CREATE INDEX replay_nonces_expiry ON app.replay_nonces (expires_at);'
has '[storage] src/cursor.rs:3: ON CONFLICT (peer) DO UPDATE SET position = excluded.position'
has '[service] src/sweep.rs:1: pub const SWEEP_GRANTS: &str = "DELETE FROM'
has '[deadline] 0.5ms inner [storage] migrations/0001_tables.sql:18: SET lock_timeout TO '"'500us'"';'
has '[deadline] 5000ms outer [service] src/client.rs:2: ClientConfig::default().call_timeout(Duration::from_secs(5))'
has "[deadline] 30000ms inner [storage] migrations/0001_tables.sql:16: SELECT set_config('statement_timeout', '30s', false);"
has '[deadline] 30000ms inner [storage] src/lib.rs:8: PoolOptions::new().acquire_timeout(Duration::from_secs( 30'
has "[deadline] 3600000ms inner [storage] migrations/0001_tables.sql:19: SET idle_in_transaction_session_timeout = '1h';"
has '-- [fault-domain] 10 sites, 4 signals'
has '-- [ttl-and-cas] 8 sites, 1 signals'
has '-- [read-side-security] 4 sites, 1 signals'
has '-- [turn-and-pool] 5 sites, 4 signals'
has '-- [blocking-sidecar] 5 sites, 2 signals'
has '-- [timeout-chain] 6 sites, 4 signals'
has '-- [storage-physics] 12 sites, 4 signals'
has '-- [anti-wrapper] 5 sites, 5 signals'
has 'trap-signals: 25 signals across 3 root(s); disposition every [SIGNAL ...] line (.agents/skills/trap-hunt/SKILL.md)'

# The report is deterministic.
run_fixture
cmp -s "$out" "$work/first"

# Table churn correlates across roots: the storage root alone sees no DELETE
# FROM or UPDATE of its tables.
expect_exit 0 "$storage"
lacks 'app.session_grants ( (DELETE FROM'
lacks 'app.audit_marks ( (UPDATE'
has '[SIGNAL storage-physics:table-missing-autovacuum] [storage] migrations/0001_tables.sql:2: CREATE TABLE IF NOT EXISTS app.replay_nonces ( (expires_at column; no autovacuum_vacuum_scale_factor)'

# Replace-in-place deletion of wrappers/shims removes all 5 anti-wrapper signals.
rm -f "$service/src/wrappers.rs"
run_fixture
lacks '[SIGNAL anti-wrapper:'
expect_signals 20

# Setting StoreConfig::fault_escalation alone does NOT clear per-table default-escalation;
# StateTableHosting::<T>::new().fault_escalation(...) must state the table's policy explicitly.
cat > "$runtime/crates/hub/src/app.rs" <<'RUST'
use bombay::{App, ProjectionHosting, StateTableHosting, StoreConfig, StoreFaultEscalation};

// StateTableHosting::<DECOYComment>::new()
pub fn build(store: Store) -> App {
    App::new()
        .store(StoreConfig::new(store).fault_escalation(StoreFaultEscalation::FailClosedShutdown))
        .state_table(StateTableHosting::<ReplayNonceTable>::new())
        .projection(ProjectionHosting::new(name("revoked-peers"), SINGLE, RevokedPeerProjector))
        .projection(ProjectionHosting::<PeerCountProjector>::new(name("peer-count"), SINGLE, PeerCountProjector))
}
RUST
run_fixture
has "$unfixed_default_escalation"
expect_signals 20

# A rustfmt-wrapped builder chain states the table's escalation on its own line.
cat > "$runtime/crates/hub/src/app.rs" <<'RUST'
use bombay::{App, ProjectionHosting, StateTableHosting, StoreConfig, StoreFaultEscalation};

// StateTableHosting::<DECOYComment>::new()
pub fn build(store: Store) -> App {
    App::new()
        .store(StoreConfig::new(store).fault_escalation(StoreFaultEscalation::FailClosedShutdown))
        .state_table(
            StateTableHosting::<ReplayNonceTable>::new()
                .fault_escalation(StoreFaultEscalation::ReturnErrorOnly),
        )
        .projection(ProjectionHosting::new(name("revoked-peers"), SINGLE, RevokedPeerProjector))
        .projection(ProjectionHosting::<PeerCountProjector>::new(name("peer-count"), SINGLE, PeerCountProjector))
}
RUST
sed 's|StateTableHosting::default() }$|StateTableHosting::default().fault_escalation(RETURN_ERROR) }|' \
  "$runtime/crates/edge/src/hint.rs" > "$work/hint.rs"
mv "$work/hint.rs" "$runtime/crates/edge/src/hint.rs"
run_fixture
lacks '[SIGNAL fault-domain:default-escalation]'
has '[SIGNAL fault-domain:unbounded-ram-projection] [runtime] crates/hub/src/app.rs:11: .projection(ProjectionHosting::new(name("revoked-peers"), SINGLE, RevokedPeerProjector))'
expect_signals 18

sed -e 's|RevokedPeerProjector))$|RevokedPeerProjector).max_state_bytes(LIMIT))|' \
  -e 's|PeerCountProjector))$|PeerCountProjector).max_state_bytes(LIMIT))|' \
  "$runtime/crates/hub/src/app.rs" > "$work/app.rs"
mv "$work/app.rs" "$runtime/crates/hub/src/app.rs"
run_fixture
lacks '[SIGNAL fault-domain:'
expect_signals 16

sed 's|ExpectedEntry::Absent).put|ExpectedEntry::Revision(seen)).put|' \
  "$runtime/crates/hub/src/nonce.rs" > "$work/nonce.rs"
mv "$work/nonce.rs" "$runtime/crates/hub/src/nonce.rs"
run_fixture
lacks '[SIGNAL ttl-and-cas:absent-on-ttl-module]'
expect_signals 15

# Importing or naming ProjectionStatus is no check; comparing the projection's
# status is.
cat > "$service/src/read.rs" <<'RUST'
use bombay::durable::ProjectionStatus;
use bombay::durable::ProjectionStatus::Live;

pub type GrantStatus = ProjectionStatus;

pub async fn grant(app: &RunningApp, key: Key) -> Result<Option<SessionGrant>, ReadError> {
    let grants: ReadOnlyStateTable<SessionGrantTable> = app.projected_table::<SessionGrantTable, _>();
    if app.projection::<SessionGrantProjector>().status() != ProjectionStatus::Live {
        return Err(ReadError::NotLive);
    }
    grants.get(
        &key,
    )
    .await
}
RUST
run_fixture
lacks '[SIGNAL read-side-security:unverified-projected-table-read]'
expect_signals 14

cat > "$runtime/crates/edge/src/turn.rs" <<'RUST'
const QUOTE: char = '"';

pub fn lookup(client: Client) -> ActorAnswer<ConsumerHub> {
    Answer::pipe(LIMIT, client.fetch(), |hub: &mut ConsumerHub, out| hub.answer(out))
}

pub fn refresh(client: Client) -> ActorAnswer<ConsumerHub> {
    Answer::pipe(LIMIT, client.refresh(), |hub: &mut ConsumerHub, out| hub.store(out))
}

pub fn audit(client: Client, due: bool) -> ActorAnswer<ConsumerHub> {
    let _ = due.then(|| client.mark());
    ActorAnswer::effect(client.log()).pipe(LIMIT, client.audit(), |hub: &mut ConsumerHub, out| hub.store(out))
}
RUST
run_fixture
lacks '[SIGNAL turn-and-pool:non-reentrant-async-turn]'
has "$unfixed_lease"
expect_signals 11

# The slot-lease reminder is scoped to the crate that declares the pool.
mkdir -p "$runtime/crates/edge/src/flow"
mv "$runtime/crates/hub/src/flow/forward.rs" "$runtime/crates/edge/src/flow/forward.rs"
run_fixture
lacks '[SIGNAL turn-and-pool:piped-slot-lease]'
expect_signals 10

# A BlockingLimiter in the file admits its blocking work (the rule is
# file-scoped, and the site stays listed); a bounded queue feeds an OS thread.
cat > "$runtime/crates/edge/src/hsm.rs" <<'RUST'
use std::thread::Builder as ThreadBuilder;

pub async fn sign(limiter: &BlockingLimiter, session: Session, payload: Payload) -> Result<Signature, BlockingError> {
    limiter.run(move || session.sign(&payload)).await
}

pub async fn digest(payload: Payload) -> Result<Digest, BlockingError> {
    blocking::run(move || payload.digest()).await
}

pub fn start_worker(queue: Receiver<Job>) -> JoinHandle<()> {
    thread::Builder::new().name("fjall-worker".into()).spawn(move || drain(queue)).expect("spawn")
}
RUST
run_fixture
lacks '[SIGNAL blocking-sidecar:unbounded-blocking-work] [runtime] crates/edge/src/hsm.rs:8'
has '[runtime] crates/edge/src/hsm.rs:8: blocking::run(move || payload.digest()).await'
has '[SIGNAL blocking-sidecar:unbounded-blocking-work] [runtime] crates/edge/src/hsm.rs:12: thread::Builder::new().name("fjall-worker".into()).spawn(move || drain(queue)).expect("spawn")'
expect_signals 9

cat > "$runtime/crates/edge/src/hsm.rs" <<'RUST'
pub fn start_worker(capacity: MailboxCapacity) -> WorkerQueue {
    let (jobs, queue) = sync_channel(capacity.get());
    let handle = thread::Builder::new().name("fjall-worker".into()).spawn(move || drain(queue)).expect("spawn");
    WorkerQueue { jobs, handle }
}
RUST
run_fixture
lacks '[SIGNAL blocking-sidecar:'
expect_signals 8

# An inner deadline equal to the outer one is still an inversion.
sed "s|'30s'|'5s'|" "$storage/migrations/0001_tables.sql" > "$work/tables.sql"
mv "$work/tables.sql" "$storage/migrations/0001_tables.sql"
run_fixture
has "[SIGNAL timeout-chain:deadline-inversion] [storage] migrations/0001_tables.sql:16: SELECT set_config('statement_timeout', '5s', false); (5000ms >= shortest outer deadline 5000ms at [service] src/client.rs:2)"
expect_signals 8

sed -e "s|'5s'|'2s'|" -e "s|'1h'|'4s'|" "$storage/migrations/0001_tables.sql" > "$work/tables.sql"
mv "$work/tables.sql" "$storage/migrations/0001_tables.sql"
sed 's|^        30$|        3|' "$storage/src/lib.rs" > "$work/lib.rs"
mv "$work/lib.rs" "$storage/src/lib.rs"
run_fixture
lacks '[SIGNAL timeout-chain:deadline-inversion]'
has '[SIGNAL timeout-chain:serial-deadline-sum-inversion] [storage] src/lib.rs:8 + [storage] migrations/0001_tables.sql:16: acquire_timeout (3000ms) + statement_timeout (2000ms) = 5000ms >= shortest outer deadline 5000ms at [service] src/client.rs:2'
expect_signals 5

# Lowering acquire_timeout to 2s makes acquire (2000ms) + statement (2000ms) = 4000ms < 5000ms.
sed 's|^        3$|        2|' "$storage/src/lib.rs" > "$work/lib.rs"
mv "$work/lib.rs" "$storage/src/lib.rs"
run_fixture
lacks '[SIGNAL timeout-chain:serial-deadline-sum-inversion]'
has "[deadline] 2000ms inner [storage] migrations/0001_tables.sql:16: SELECT set_config('statement_timeout', '2s', false);"
has '[deadline] 2000ms inner [storage] src/lib.rs:8: PoolOptions::new().acquire_timeout(Duration::from_secs( 2'
expect_signals 4

cat > "$storage/migrations/0003_vacuum.sql" <<'SQL'
ALTER TABLE app.replay_nonces
    SET (autovacuum_vacuum_scale_factor = 0.01, autovacuum_vacuum_threshold = 1000);
ALTER TABLE app.audit_marks SET (autovacuum_vacuum_scale_factor = 0.02, autovacuum_enabled = true);
SQL
run_fixture
lacks 'app.replay_nonces ( (expires_at column'
lacks 'app.audit_marks ( (UPDATE'
has "$unfixed_grants"
expect_signals 2

sed -e '9s|^);$|) WITH (autovacuum_vacuum_scale_factor = 0.02);|' \
  -e '14s|NOT NULL);$|NOT NULL) WITH (autovacuum_vacuum_scale_factor = 0.05);|' \
  "$storage/migrations/0001_tables.sql" > "$work/tables.sql"
mv "$work/tables.sql" "$storage/migrations/0001_tables.sql"
run_fixture
lacks '[SIGNAL storage-physics:table-missing-autovacuum]'
expect_signals 0
has 'trap-signals: 0 signals across 3 root(s); disposition every [SIGNAL ...] line (.agents/skills/trap-hunt/SKILL.md)'

# No argument scans the current directory; equal directory names get distinct labels.
(cd "$service" && bash "$tool") > "$out"
has "  [service] $(cd "$service" && pwd -P) (4 production files)"

# A file that only a #[cfg(test)] mod includes is a test file; so is *_tests.rs.
printf '%s\n' '#[cfg(test)]' '#[path = "doubles.rs"]' 'mod fakes;' > "$service/src/holder.rs"
printf '%s\n' 'struct Fake;' > "$service/src/doubles.rs"
printf '%s\n' 'struct Fake;' > "$service/src/holder_tests.rs"
(cd "$service" && bash "$tool") > "$out"
has "  [service] $(cd "$service" && pwd -P) (5 production files)"
mkdir -p "$work/a/service"
expect_exit 0 "$service" "$work/a/service"
has "  [service#2] $(cd "$work/a/service" && pwd -P) (0 production files)"

# Framework & --strict defect-inversion fixture: every framework trap fails --strict
# and passes --strict once replaced/fixed in place.
fw=$work/framework
mkdir -p "$fw/src/durable/job"
cat > "$fw/src/durable/job/keys.rs" <<'RUST'
pub fn keys(name: &ProtocolName, streams: &Streams<Authority>) -> StreamKey {
    let _cp = store_scoped_key(PREFIX, streams);
    projected_table_key(name, streams, None).unwrap()
}
RUST
cat > "$fw/src/durable/job/digest.rs" <<'RUST'
pub fn job_id(_queue: &JobQueueName, origin: &JobOrigin) -> JobId {
    let mut digest = Sha256::new();
    match origin {
        JobOrigin::Event(e) => digest.update(e.stream()),
        JobOrigin::Caller(k) => digest.update(k.as_bytes()),
    }
    JobId::from_bytes(digest.finalize().into())
}
RUST
cat > "$fw/src/machine.rs" <<'RUST'
impl JobRow {
    pub fn on_end(&self, end: &AttemptEnd) -> JobStep {
        match end {
            AttemptEnd::Reported(JobOutcome::Retry) | AttemptEnd::Failed => {
                self.retry(PriorAttempt::Resolved)
            }
            AttemptEnd::Reported(JobOutcome::Discard(r)) => {
                self.settled(JobPhase::Discarded(r), PriorAttempt::Resolved, now)
            }
            _ => self.finish(),
        }
    }
}
pub fn map_wire(w: WireJobReplyOutcome) -> JobOutcome {
    match w {
        WireJobReplyOutcome::Uncertain => JobOutcome::Retry,
        _ => JobOutcome::Done,
    }
}
RUST
cat > "$fw/src/macro_attrs.rs" <<'RUST'
pub(crate) enum StashRole {
    Release,
    Hold,
}
pub(crate) fn validate_stash(calls: &[CallMethod<'_>]) -> Result<()> {
    let _ = calls;
    Ok(())
}
RUST
cat > "$fw/src/batch.rs" <<'RUST'
pub fn batch_signature(method: &ImplItemFn) -> bool {
    if method.sig.asyncness.is_some()
        || is_shared_receiver(method)
    {
        return false;
    }
    true
}
RUST
cat > "$fw/src/traits.rs" <<'RUST'
pub trait JobWorker<Q> {
    fn run<'job>(
        &'job self,
        attempt: &'job JobAttempt<'job, Q>,
    ) -> impl Future<Output = ()> + Send + 'job;
}
impl<A> Pooled<A> {
    pub const fn fair_by<F, S>(self, flow: S) -> Self
    where
        S: Fn(&MessageOf<A>) -> F,
    {
        let _ = flow;
        self
    }
}
RUST
expect_exit 1 --strict "$fw"
has '[SIGNAL storage-physics:default-family-in-queue-key] [framework] src/durable/job/keys.rs:2: let _cp = store_scoped_key(PREFIX, streams);'
has '[SIGNAL fact-conservation:queue-omitted-from-job-id] [framework] src/durable/job/digest.rs:1: pub fn job_id(_queue: &JobQueueName, origin: &JobOrigin) -> JobId {'
has '[SIGNAL fact-conservation:prior-uncertainty-cleared] [framework] src/machine.rs:4: AttemptEnd::Reported(JobOutcome::Retry) | AttemptEnd::Failed => {'
has '[SIGNAL fact-conservation:prior-uncertainty-cleared] [framework] src/machine.rs:7: AttemptEnd::Reported(JobOutcome::Discard(r)) => {'
has '[SIGNAL fact-conservation:prior-uncertainty-cleared] [framework] src/machine.rs:16: WireJobReplyOutcome::Uncertain => JobOutcome::Retry,'
has '[SIGNAL api-ergonomics:stash-without-bypass] [framework] src/macro_attrs.rs:1: pub(crate) enum StashRole {'
has '[SIGNAL turn-and-pool:unstash-allows-async] [framework] src/macro_attrs.rs:5: pub(crate) fn validate_stash(calls: &[CallMethod<'"'"'_>]) -> Result<()> {'
has '[SIGNAL turn-and-pool:sync-only-batch] [framework] src/batch.rs:2: if method.sig.asyncness.is_some()'
has '[SIGNAL api-ergonomics:viral-trait-lifetime] [framework] src/traits.rs:2: fn run<'"'"'job>('
has '[SIGNAL api-ergonomics:opaque-message-closure] [framework] src/traits.rs:10: S: Fn(&MessageOf<A>) -> F,'

# Fixing all 7 framework traps makes --strict exit 0.
cat > "$fw/src/durable/job/keys.rs" <<'RUST'
pub fn keys(name: &ProtocolName, streams: &Streams<Authority>, ns: Option<&Namespace>) -> Vec<u8> {
    store_scoped_key_with_namespace(PREFIX, streams, ns)
}
RUST
cat > "$fw/src/durable/job/digest.rs" <<'RUST'
pub fn job_id(queue: &JobQueueName, origin: &JobOrigin) -> JobId {
    let mut digest = Sha256::new();
    digest.update(queue.as_str().as_bytes());
    match origin {
        JobOrigin::Event(e) => digest.update(e.stream()),
        JobOrigin::Caller(k) => digest.update(k.as_bytes()),
    }
    JobId::from_bytes(digest.finalize().into())
}
RUST
cat > "$fw/src/machine.rs" <<'RUST'
impl JobRow {
    pub fn on_end(&self, end: &AttemptEnd) -> JobStep {
        match end {
            AttemptEnd::Reported(JobOutcome::Retry) => self.retry(self.0.prior),
            AttemptEnd::Reported(JobOutcome::Discard(r)) => {
                self.settled(JobPhase::Discarded(r), self.0.prior, now)
            }
            AttemptEnd::Failed => self.retry(PriorAttempt::Unresolved),
            _ => self.finish(),
        }
    }
}
RUST
cat > "$fw/src/macro_attrs.rs" <<'RUST'
pub(crate) enum StashRole {
    Release,
    Bypass,
    Hold,
}
pub(crate) fn validate_stash(calls: &[CallMethod<'_>]) -> Result<()> {
    let _ = AnswerShape::Immediate;
    let _ = calls;
    Ok(())
}
RUST
cat > "$fw/src/batch.rs" <<'RUST'
pub fn batch_signature(method: &ImplItemFn) -> bool {
    method.sig.inputs.len() == 2
}
RUST
cat > "$fw/src/traits.rs" <<'RUST'
pub trait JobWorker<Q> {
    fn run(&self, attempt: JobAttempt<Q>) -> impl Future<Output = ()> + Send;
}
impl<A> Pooled<A> {
    pub fn fair(self) -> Self where A: FlowCalls { self.fair_by(A::flow) }
    pub const fn fair_by<F, S>(self, flow: S) -> Self
    where
        S: Fn(&MessageOf<A>) -> F,
    {
        let _ = flow;
        self
    }
}
RUST
expect_exit 0 --strict "$fw"

echo 'trap-signals-test: CLI errors, repository scan, fixture signals, decoys, and mitigations pass'
