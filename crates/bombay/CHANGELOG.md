# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.28.0](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.27.1...bombay-rs-v0.28.0) - 2026-12-30

### Added

- feat!(application,durable,remote,http,local): phased `App::begin() -> OpenApp<Store, Identity> -> RunningApp` boot, CA-free KERI self-certifying TLS 1.3 (`TransportBindingProof` + `MeshAdmission::AcdcIssuedBy` + `OpenApp::dialer` / `RunningApp::dial`), deterministic actor turn-lease `OpenApp::transactions` / `RunningApp::transaction`, lease-fenced `Sharded` & `ShardedEntities`, store-format header guard, turnkey `BreakerHosting` / `BreakerPermit`, `UnixSocketEndpoint` / `PeerCredentialPolicy`, and `FramedProcessPort` ([#1071](https://github.com/devrandom-labs/bombay/pull/1071))

## [0.27.1](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.27.0...bombay-rs-v0.27.1) - 2026-12-27

### Added

- feat!(durable,application): add StateTable, App::table_projection, App::projection_sink, and max_state_bytes ([#1068](https://github.com/devrandom-labs/bombay/pull/1068))
- *(application,local)* add bounded non-blocking Answer::pipe and ActorAnswer::pipe ([#1067](https://github.com/devrandom-labs/bombay/pull/1067))
- *(durable,application)* add App::saga process managers and DurableStoreBackend ([#1065](https://github.com/devrandom-labs/bombay/pull/1065))

## [0.27.0](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.26.0...bombay-rs-v0.27.0) - 2026-12-27

### Added

- *(durable,application)* add App::projection checkpointed read-side event processors ([#1063](https://github.com/devrandom-labs/bombay/pull/1063))
- *(durable,application)* [**breaking**] erase storage, codec, authority and snapshot generics from Entities and EntityRef ([#1061](https://github.com/devrandom-labs/bombay/pull/1061))

## [0.26.0](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.25.0...bombay-rs-v0.26.0) - 2026-12-26

### Added

- *(application,local)* [**breaking**] supervisor groups, supervision-tree snapshots and linear actor_with ([#1059](https://github.com/devrandom-labs/bombay/pull/1059))
- *(application,remote,macros)* [**breaking**] actor answers, overload shedding, supervised topic actors and installable subsystems ([#1058](https://github.com/devrandom-labs/bombay/pull/1058))

## [0.25.0](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.24.1...bombay-rs-v0.25.0) - 2026-12-26

### Added

- *(application,macros)* [**breaking**] host applications without a tokio dependency ([#1057](https://github.com/devrandom-labs/bombay/pull/1057))

### Other

- *(remote)* judge live durable evidence from the stored artifact (#486 Step 3g) ([#1055](https://github.com/devrandom-labs/bombay/pull/1055))

## [0.24.1](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.24.0...bombay-rs-v0.24.1) - 2026-12-26

### Added

- feat!(application,macros): generic and async method actors, RemoteProtocol, PeriodicActor, and supervised-by-default pools ([#1052](https://github.com/devrandom-labs/bombay/pull/1052))

### Fixed

- *(remote)* port the C-06 ledger host to RemoteProtocol ([#486](https://github.com/devrandom-labs/bombay/pull/486)) ([#1054](https://github.com/devrandom-labs/bombay/pull/1054))
- *(remote)* keep a full query budget from failing node startup ([#1036](https://github.com/devrandom-labs/bombay/pull/1036)) ([#1040](https://github.com/devrandom-labs/bombay/pull/1040))

### Other

- *(remote)* live C-06 quarantine and missed wake on Fjall (#486 Step 3f) ([#1053](https://github.com/devrandom-labs/bombay/pull/1053))
- *(entity)* count only the test thread's allocations (#889 Step 2) ([#1050](https://github.com/devrandom-labs/bombay/pull/1050))
- *(sim)* point the architecture and user guide at bombay::testing::sim (#965 Step 3) ([#1051](https://github.com/devrandom-labs/bombay/pull/1051))
- *(remote)* live C-05 crash between commit and relay on Fjall (#486 Step 3e) ([#1049](https://github.com/devrandom-labs/bombay/pull/1049))
- *(deps)* add allocation-counter dev-dependency (#889 Step 1) ([#1046](https://github.com/devrandom-labs/bombay/pull/1046))
- *(remote)* SIM C-06 incompatible state and missed wake (#486 Step 3c) ([#1044](https://github.com/devrandom-labs/bombay/pull/1044))

## [0.24.0](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.23.0...bombay-rs-v0.24.0) - 2026-12-25

### Other

- [**breaking**] remove non-Axum framed Unix IPC and unconditional tokio/net from core bombay ([#1035](https://github.com/devrandom-labs/bombay/pull/1035))
- *(remote)* close the live campaign runner's open Lows (#486 Step 3d) ([#1034](https://github.com/devrandom-labs/bombay/pull/1034))

## [0.23.0](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.22.0...bombay-rs-v0.23.0) - 2026-12-25

### Added

- [**breaking**] add non-Axum framed Unix IPC, ShutdownSignal, 0ms scouting readiness, and open_timeout ([#1030](https://github.com/devrandom-labs/bombay/pull/1030))
- *(testing)* document seeded replay in bombay::testing::sim (#965 Step 2) ([#1029](https://github.com/devrandom-labs/bombay/pull/1029))

### Other

- *(remote)* SIM C-05 crash between commit and relay (#486 Step 3b) ([#1031](https://github.com/devrandom-labs/bombay/pull/1031))
- *(remote)* share the campaign SIM topology (#486 Step 3a) ([#1028](https://github.com/devrandom-labs/bombay/pull/1028))
- *(bombay-rs)* make the default-feature rustdoc links valid ([#1023](https://github.com/devrandom-labs/bombay/pull/1023)) ([#1027](https://github.com/devrandom-labs/bombay/pull/1027))
- *(testing)* [**breaking**] publish the cluster simulator as bombay::testing::sim (#965 Step 1) ([#1024](https://github.com/devrandom-labs/bombay/pull/1024))
- *(process)* run the descriptor-scrub test in a forked child ([#1020](https://github.com/devrandom-labs/bombay/pull/1020)) ([#1021](https://github.com/devrandom-labs/bombay/pull/1021))
- *(remote)* live C-03, C-04 and C-08 combined-failure campaigns (#486 Step 2b) ([#1019](https://github.com/devrandom-labs/bombay/pull/1019))

## [0.22.0](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.21.0...bombay-rs-v0.22.0) - 2026-12-24

### Added

- [**breaking**] Wave 4 runtime primitives (AppLifecycle, PreparedApp, declarative topic_publisher, AuthorityFloor, protocol-scoped grants) ([#1012](https://github.com/devrandom-labs/bombay/pull/1012))

## [0.21.0](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.20.0...bombay-rs-v0.21.0) - 2026-12-24

### Added

- [**breaking**] Bombay 0.21.0 Wave 3 runtime hardening (B16–B19), try_tell/try_send, WireProfile ([#1009](https://github.com/devrandom-labs/bombay/pull/1009)), GrantAuthority ([#1008](https://github.com/devrandom-labs/bombay/pull/1008)), and bombay-zenoh 1.13.0 ([#1010](https://github.com/devrandom-labs/bombay/pull/1010))

## [0.20.0](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.18.2...bombay-rs-v0.20.0) - 2026-12-21

### Added

- [**breaking**] holistic v0.20.0 pure-actor runtime remediation, upstream 0.8/0.35/1.12 upgrades, and wrapper deletions ([#1004](https://github.com/devrandom-labs/bombay/pull/1004))

### Fixed

- *(runtime)* mark FramedProcessPort child finished before emitting Exited or SpawnFailed ([#1006](https://github.com/devrandom-labs/bombay/pull/1006))

### Other

- *(process)* keep oversize child alive until Terminate(ForceKill) ([#1007](https://github.com/devrandom-labs/bombay/pull/1007))

## [0.18.2](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.18.1...bombay-rs-v0.18.2) - 2026-12-20

### Added

- *(remote)* re-export ConnectStrategy, LinkKeepAlive, and LinkKeepAliveError ([#971](https://github.com/devrandom-labs/bombay/pull/971)) ([#993](https://github.com/devrandom-labs/bombay/pull/993))

### Other

- *(remote)* restore Network intra-doc links, drop temp allow, and add mobile_client App witnesses (#964 Step 2) ([#995](https://github.com/devrandom-labs/bombay/pull/995))
- *(remote)* await two-hop gateway routes before gateway calls in query02/03 whitebox witnesses (#986 Step 1) ([#987](https://github.com/devrandom-labs/bombay/pull/987))
- *(remote)* witness App wiring that fences placed sessions on shutdown, drop, and refused start (#913 Step 2) ([#981](https://github.com/devrandom-labs/bombay/pull/981))
- *(remote)* await route withdrawal before same-key re-exposure in whitebox witnesses (#988 Step 1) ([#989](https://github.com/devrandom-labs/bombay/pull/989))
- *(remote)* live mTLS Zenoh campaign runner, router ACLs and live C-10 (#486 Step 2a) ([#985](https://github.com/devrandom-labs/bombay/pull/985))
- *(remote)* await owner retirement before the refused publish in the retirement witness (#982 Step 1) ([#983](https://github.com/devrandom-labs/bombay/pull/983))

## [0.18.1](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.18.0...bombay-rs-v0.18.1) - 2026-12-18

### Added

- *(remote)* re-export PlacedSessionEnd from bombay::remote ([#959](https://github.com/devrandom-labs/bombay/pull/959)) ([#978](https://github.com/devrandom-labs/bombay/pull/978))

## [0.18.0](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.17.0...bombay-rs-v0.18.0) - 2026-12-18

### Added

- *(remote)* [**breaking**] add ConnectStrategy::PriorityFailover, LinkKeepAlive, and unconditional SHM disablement (#964 Step 1) ([#975](https://github.com/devrandom-labs/bombay/pull/975))

### Other

- *(remote)* implement SIM C-03, C-04, C-08 campaigns and replay-window inversion (#486 Step 1b) ([#976](https://github.com/devrandom-labs/bombay/pull/976))
- *(remote)* witness that standing() classifies a forwarded route without redirect hops as indirect (#920 Step 2) ([#970](https://github.com/devrandom-labs/bombay/pull/970))
- *(remote)* add C-01..C-10 campaign vocabulary, FaultPlan, oracle, replay artifacts, and SIM C-10 (#486 Step 1a) ([#969](https://github.com/devrandom-labs/bombay/pull/969))

## [0.17.0](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.16.0...bombay-rs-v0.17.0) - 2026-12-17

### Fixed

- *(remote)* [**breaking**] end a placed session so control acquisitions are fenced after abandon or close (#913 Step 1) ([#962](https://github.com/devrandom-labs/bombay/pull/962))

### Other

- *(remote)* witness that the fan-out read re-pulls a wrong-host direct route once (#920 Step 1) ([#947](https://github.com/devrandom-labs/bombay/pull/947))

## [0.16.0](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.15.1...bombay-rs-v0.16.0) - 2026-12-16

### Added

- *(durable)* quiesce a frozen source through an ordered barrier and seed the adopted writer's floor (#511 Step 3) ([#955](https://github.com/devrandom-labs/bombay/pull/955))
- *(placement)* [**breaking**] gate the target on quiescence, bind the planned handoff and fence the source (#511 Step 2) ([#952](https://github.com/devrandom-labs/bombay/pull/952))
- *(placement)* [**breaking**] add the attempt-bound planned-migration slot and port (#511 Step 1) ([#950](https://github.com/devrandom-labs/bombay/pull/950))

### Other

- *(durable)* witness late handover callbacks and cross-host reminders after a planned cutover (#511 Step 4) ([#956](https://github.com/devrandom-labs/bombay/pull/956))

## [0.15.1](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.15.0...bombay-rs-v0.15.1) - 2026-12-16

### Added

- *(placement)* gate a restore on retained authority and fence restored scopes (#485 Step 6) ([#946](https://github.com/devrandom-labs/bombay/pull/946))

### Other

- *(remote)* name the whole cause chain when a forwarding/fan-out node fails to start (#936 Step 2) ([#940](https://github.com/devrandom-labs/bombay/pull/940))

## [0.15.0](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.14.0...bombay-rs-v0.15.0) - 2026-12-15

### Added

- *(placement)* [**breaking**] rebuild an accepted volatile failover through an application recovery source (#485 Step 4) ([#933](https://github.com/devrandom-labs/bombay/pull/933))
- *(placement)* [**breaking**] require an explicit volatile failover policy and report every issued grant (#485 Step 3) ([#932](https://github.com/devrandom-labs/bombay/pull/932))
- *(placement)* [**breaking**] retire the exact incarnation when its placement claim ends (#485 Step 2) ([#929](https://github.com/devrandom-labs/bombay/pull/929))

### Fixed

- *(remote)* keep PlacedMeshIdentity discovery_epoch monotonic across the first grant ([#910](https://github.com/devrandom-labs/bombay/pull/910)) ([#931](https://github.com/devrandom-labs/bombay/pull/931))
- *(remote)* keep placed-node topic publications in the inner identity's epoch ([#904](https://github.com/devrandom-labs/bombay/pull/904)) ([#919](https://github.com/devrandom-labs/bombay/pull/919))

### Other

- *(remote)* reserve each forwarding/fan-out topology's ports together (#936 Step 1) ([#939](https://github.com/devrandom-labs/bombay/pull/939))
- *(durable)* two-host relocation witnesses for FAIL-03 and FAIL-05 (#485 Step 5) ([#937](https://github.com/devrandom-labs/bombay/pull/937))
- *(remote)* bound each supervised-recovery phase so a hang names its phase ([#922](https://github.com/devrandom-labs/bombay/pull/922)) ([#927](https://github.com/devrandom-labs/bombay/pull/927))

## [0.14.0](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.13.5...bombay-rs-v0.14.0) - 2026-12-15

### Added

- *(placement)* classify and bind the volatile prior before failover (#485 Step 1) ([#916](https://github.com/devrandom-labs/bombay/pull/916))

### Fixed

- *(remote)* re-pull a direct route a placed grant does not name once, not on every call ([#905](https://github.com/devrandom-labs/bombay/pull/905)) ([#921](https://github.com/devrandom-labs/bombay/pull/921))
- *(remote)* [**breaking**] roll back AcquireOnStart grants when a later startup stage fails (#903 Step 1) ([#918](https://github.com/devrandom-labs/bombay/pull/918))
- *(remote)* advertise outbox routes on placed nodes without a placement grant ([#902](https://github.com/devrandom-labs/bombay/pull/902)) ([#912](https://github.com/devrandom-labs/bombay/pull/912))

### Other

- *(remote)* hold the cancelled listening peer's opening on one poll (#914 Step 1) ([#925](https://github.com/devrandom-labs/bombay/pull/925))
- *(remote)* pin OutboxPeerResolver to placement authority, not discovery (#911 Step 1) ([#923](https://github.com/devrandom-labs/bombay/pull/923))

## [0.13.5](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.13.4...bombay-rs-v0.13.5) - 2026-12-14

### Added

- *(remote)* placement-fenced PlacedMeshIdentity, discovery republish, and redirect-chain RouteCache invalidation (#483 Step 2) ([#906](https://github.com/devrandom-labs/bombay/pull/906))

## [0.13.4](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.13.3...bombay-rs-v0.13.4) - 2026-12-14

### Added

- *(placement)* add PlacementAuthorityPort, GrantGatedEntityRuntime, durable Assignments, and portable conformance (#483 Step 1) ([#891](https://github.com/devrandom-labs/bombay/pull/891))
- *(remote)* wire Zenoh topic adapter, RunningApp DX, and TopicCapabilityService (#477 Step 2) ([#890](https://github.com/devrandom-labs/bombay/pull/890))

## [0.13.3](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.13.2...bombay-rs-v0.13.3) - 2026-12-14

### Added

- *(remote)* wire ZenohOutboxTransport, Mesh::expose_outbox, and two-process mTLS tests ([#868](https://github.com/devrandom-labs/bombay/pull/868)) ([#887](https://github.com/devrandom-labs/bombay/pull/887))
- *(durable)* export fault-injected negative stores and 15-fault defect-inversion matrix (#510 Step 2) ([#888](https://github.com/devrandom-labs/bombay/pull/888))
- feat!(domain,ports): add sans-IO topic contracts, wire codec, checkpoint port, and fail-closed RPC permissions (#477 Step 1) ([#883](https://github.com/devrandom-labs/bombay/pull/883))
- *(durable)* export portable testing::conformance::durable suite for all 12 laws (#510 Step 1) ([#886](https://github.com/devrandom-labs/bombay/pull/886))
- *(durable)* implement MnesisReminders, REM-02/03/05/06 EntityRef integration, and race suites ([#509](https://github.com/devrandom-labs/bombay/pull/509)) ([#885](https://github.com/devrandom-labs/bombay/pull/885))
- *(remote)* wire distributed query modes, milestones, fan-out reads, and grant-bound replies ([#476](https://github.com/devrandom-labs/bombay/pull/476)) ([#884](https://github.com/devrandom-labs/bombay/pull/884))
- *(runtime)* add Layer 2b reminder ports and bounded ReminderDispatcher ([#509](https://github.com/devrandom-labs/bombay/pull/509)) ([#882](https://github.com/devrandom-labs/bombay/pull/882))
- *(domain)* add sans-IO query modes, collectors, responder-grant checks, and wire codecs (#476 Step 1) ([#881](https://github.com/devrandom-labs/bombay/pull/881))
- *(durable)* implement MnesisOutbox, OUT-01 atomic outbox commits, and OUT-05 recipient dedup ([#481](https://github.com/devrandom-labs/bombay/pull/481)) ([#880](https://github.com/devrandom-labs/bombay/pull/880))
- feat!(remote): wire authenticated discovery, RouteCache, redirects, and gateway bundle ([#475](https://github.com/devrandom-labs/bombay/pull/475)) ([#877](https://github.com/devrandom-labs/bombay/pull/877))
- *(runtime)* add Layer 2b outbox ports and bounded Semaphore OutboxRelay ([#481](https://github.com/devrandom-labs/bombay/pull/481)) ([#876](https://github.com/devrandom-labs/bombay/pull/876))

## [0.13.2](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.13.1...bombay-rs-v0.13.2) - 2026-12-13

### Added

- feat!(domain): add sans-IO discovery RouteCache, ProofSubject, and wire codec ([#475](https://github.com/devrandom-labs/bombay/pull/475)) ([#873](https://github.com/devrandom-labs/bombay/pull/873))

### Other

- refactor!(remote): distill bombay::remote exports and remote-counter polish ([#860](https://github.com/devrandom-labs/bombay/pull/860)) ([#867](https://github.com/devrandom-labs/bombay/pull/867))

## [0.13.1](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.13.0...bombay-rs-v0.13.1) - 2026-12-13

### Other

- *(durable)* enable serde and serde_json under bombay-rs durable feature ([#481](https://github.com/devrandom-labs/bombay/pull/481)) ([#870](https://github.com/devrandom-labs/bombay/pull/870))
- *(remote)* update user-facing-api.md for Stop/Administer permissions and two-hop gateway forwarding ([#856](https://github.com/devrandom-labs/bombay/pull/856)) ([#866](https://github.com/devrandom-labs/bombay/pull/866))
- *(runtime)* support BOMBAY_SIM_CASES and BOMBAY_SIM_ARTIFACT_DIR JSON artifacts ([#855](https://github.com/devrandom-labs/bombay/pull/855)) ([#864](https://github.com/devrandom-labs/bombay/pull/864))

## [0.13.0](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.12.2...bombay-rs-v0.13.0) - 2026-12-13

### Added

- *(remote)* implement two-hop authenticated gateway forwarding and per-operation permissions ([#472](https://github.com/devrandom-labs/bombay/pull/472)) ([#853](https://github.com/devrandom-labs/bombay/pull/853))
- *(examples)* add supervised worker-pool recovery and keyed-pool example ([#468](https://github.com/devrandom-labs/bombay/pull/468)) ([#852](https://github.com/devrandom-labs/bombay/pull/852))
- *(runtime)* [**breaking**] add Pooled worker recovery and App KeyedPooled registration ([#468](https://github.com/devrandom-labs/bombay/pull/468)) ([#846](https://github.com/devrandom-labs/bombay/pull/846))
- *(auth,macros,remote)* [**breaking**] add ForwardingProvenance, ProofPurpose::Forward, injective proofs, and per-operation macro permissions ([#472](https://github.com/devrandom-labs/bombay/pull/472)) ([#847](https://github.com/devrandom-labs/bombay/pull/847))
- *(remote,http)* [**breaking**] add Zenoh Client/Peer/Router layouts and restrict App::serve to local HTTP ([#831](https://github.com/devrandom-labs/bombay/pull/831)) ([#845](https://github.com/devrandom-labs/bombay/pull/845))

### Fixed

- *(remote)* harden RemoteCaller runtime discovery/cache and verify turnover, router drop, and NodeAid collision ([#836](https://github.com/devrandom-labs/bombay/pull/836)) ([#854](https://github.com/devrandom-labs/bombay/pull/854))

### Other

- *(remote)* add shared SIM-09 parity runner and complete NET1 audit ([#474](https://github.com/devrandom-labs/bombay/pull/474)) ([#861](https://github.com/devrandom-labs/bombay/pull/861))
- *(remote)* verify crossfire, reentrancy cycles, wire limits, schema skew, and shutdown races ([#836](https://github.com/devrandom-labs/bombay/pull/836)) ([#859](https://github.com/devrandom-labs/bombay/pull/859))
- refactor!(remote): conserve coexisting MeshCloseError failures and close Step 1 NET1 witnesses ([#474](https://github.com/devrandom-labs/bombay/pull/474)) ([#858](https://github.com/devrandom-labs/bombay/pull/858))
- *(remote)* add actor shape, pool, supervision, isolation, and durable co-hosting matrix ([#835](https://github.com/devrandom-labs/bombay/pull/835)) ([#851](https://github.com/devrandom-labs/bombay/pull/851))
- *(entity)* [**breaking**] replace hidden DTO tuples and type_complexity suppressions with named domain types ([#734](https://github.com/devrandom-labs/bombay/pull/734)) ([#850](https://github.com/devrandom-labs/bombay/pull/850))
- *(remote)* add 6-topology and 3-role self-call matrix suite ([#835](https://github.com/devrandom-labs/bombay/pull/835)) ([#849](https://github.com/devrandom-labs/bombay/pull/849))
- *(runtime)* extract launch, local/environment, and durable inline tests ([#733](https://github.com/devrandom-labs/bombay/pull/733)) ([#848](https://github.com/devrandom-labs/bombay/pull/848))
- *(runtime)* extract capabilities, worker_preparation, and actor_execution inline tests ([#733](https://github.com/devrandom-labs/bombay/pull/733)) ([#838](https://github.com/devrandom-labs/bombay/pull/838))
- *(runtime)* add local App combinatorial edge suite and fix supervised restart defects ([#837](https://github.com/devrandom-labs/bombay/pull/837)) ([#842](https://github.com/devrandom-labs/bombay/pull/842))
- *(remote)* prove R14 whole-deployment memory ceiling on App and Mesh ([#471](https://github.com/devrandom-labs/bombay/pull/471)) ([#830](https://github.com/devrandom-labs/bombay/pull/830))

## [0.12.2](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.12.1...bombay-rs-v0.12.2) - 2026-12-13

### Fixed

- *(adapters)* pre-warm parking_lot table and run forgotten-opening control through batches ([#833](https://github.com/devrandom-labs/bombay/pull/833)) ([#839](https://github.com/devrandom-labs/bombay/pull/839))

### Other

- *(runtime)* add live KeyedPool adversarial runtime witnesses ([#468](https://github.com/devrandom-labs/bombay/pull/468)) ([#834](https://github.com/devrandom-labs/bombay/pull/834))

## [0.12.1](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.12.0...bombay-rs-v0.12.1) - 2026-12-13

### Added

- rewrite README, reconcile the API guide and govern the Fable budget ([#621](https://github.com/devrandom-labs/bombay/pull/621)) ([#820](https://github.com/devrandom-labs/bombay/pull/820))

### Fixed

- *(remote)* restore cancellable session startup and App::start baseline ([#471](https://github.com/devrandom-labs/bombay/pull/471)) ([#827](https://github.com/devrandom-labs/bombay/pull/827))
- *(runtime)* close opened mesh on App::start actor-startup refusal ([#821](https://github.com/devrandom-labs/bombay/pull/821)) ([#824](https://github.com/devrandom-labs/bombay/pull/824))

### Other

- *(runtime)* add live FifoPool and CustomerDelivery adversarial witnesses ([#468](https://github.com/devrandom-labs/bombay/pull/468)) ([#829](https://github.com/devrandom-labs/bombay/pull/829))
- *(tests)* document trybuild snapshot feature sets and tighten feature ignores ([#779](https://github.com/devrandom-labs/bombay/pull/779)) ([#819](https://github.com/devrandom-labs/bombay/pull/819))

## [0.12.0](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.11.0...bombay-rs-v0.12.0) - 2026-12-12

### Added

- *(remote)* [**breaking**] automatic mTLS mesh via App::identity, #[bombay::actor(remote)], expose and app.remote ([#621](https://github.com/devrandom-labs/bombay/pull/621)) ([#815](https://github.com/devrandom-labs/bombay/pull/815))

## [0.11.0](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.10.0...bombay-rs-v0.11.0) - 2026-12-12

### Added

- *(durable)* [**breaking**] host #[mnesis::aggregate] directly on bombay::App ([#621](https://github.com/devrandom-labs/bombay/pull/621)) ([#809](https://github.com/devrandom-labs/bombay/pull/809))
- *(application)* [**breaking**] replace Application and topology! with static App and method #[bombay::actor] ([#621](https://github.com/devrandom-labs/bombay/pull/621)) ([#802](https://github.com/devrandom-labs/bombay/pull/802))

## [0.10.0](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.9.4...bombay-rs-v0.10.0) - 2026-12-10

### Other

- Merge pull request #788 from devrandom-labs/runtime/467-step6-supervision-example
- *(runtime)* live witness for the phased shutdown barrier (#747 step 1) ([#789](https://github.com/devrandom-labs/bombay/pull/789))
- *(remote)* [**breaking**] name the retained remote export records ([#743](https://github.com/devrandom-labs/bombay/pull/743)) ([#778](https://github.com/devrandom-labs/bombay/pull/778))

## [0.9.4](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.9.3...bombay-rs-v0.9.4) - 2026-12-10

### Fixed

- *(remote)* start the native Session cancellably and prove startup leaks nothing ([#471](https://github.com/devrandom-labs/bombay/pull/471)) ([#767](https://github.com/devrandom-labs/bombay/pull/767))

### Other

- *(runtime)* live DynamicSupervisor replacement, cancellation and shutdown witnesses (#467 step 5) ([#763](https://github.com/devrandom-labs/bombay/pull/763))
- *(runtime)* live FixedSupervisor backoff, failed replacement and shutdown witnesses (#467 step 4) ([#760](https://github.com/devrandom-labs/bombay/pull/760))

## [0.9.3](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.9.2...bombay-rs-v0.9.3) - 2026-12-09

### Other

- *(runtime)* live FixedSupervisor recovery, reaction and limit witnesses (#467 step 3) ([#756](https://github.com/devrandom-labs/bombay/pull/756))
- *(runtime)* live Task, peer observation and peer propagation witnesses (#467 step 2) ([#753](https://github.com/devrandom-labs/bombay/pull/753))

## [0.9.2](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.9.1...bombay-rs-v0.9.2) - 2026-12-09

### Other

- *(runtime)* witness the repeated ShutdownChild rejection at its call site ([#723](https://github.com/devrandom-labs/bombay/pull/723)) ([#751](https://github.com/devrandom-labs/bombay/pull/751))
- *(runtime)* live coordinator and PropagateTermination witnesses (#467 step 1) ([#748](https://github.com/devrandom-labs/bombay/pull/748))
- *(remote)* type the runtime id and name the export binding ([#735](https://github.com/devrandom-labs/bombay/pull/735)) ([#745](https://github.com/devrandom-labs/bombay/pull/745))

## [0.9.1](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.9.0...bombay-rs-v0.9.1) - 2026-12-09

### Fixed

- *(wire)* refuse segments starting with @ in QueryKey ([#704](https://github.com/devrandom-labs/bombay/pull/704)) ([#741](https://github.com/devrandom-labs/bombay/pull/741))
- *(runtime)* accept ShutdownChild for an already stopped child ([#723](https://github.com/devrandom-labs/bombay/pull/723)) ([#740](https://github.com/devrandom-labs/bombay/pull/740))

## [0.9.0](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.8.4...bombay-rs-v0.9.0) - 2026-12-09

### Added

- *(remote)* [**breaking**] validate query keys before declaring Export and Client routes ([#471](https://github.com/devrandom-labs/bombay/pull/471))

### Fixed

- *(wire)* refuse control characters in QueryKey ([#704](https://github.com/devrandom-labs/bombay/pull/704)) ([#737](https://github.com/devrandom-labs/bombay/pull/737))

### Other

- *(node)* accept either drain-expiry order in the campaign retirement test ([#712](https://github.com/devrandom-labs/bombay/pull/712)) ([#738](https://github.com/devrandom-labs/bombay/pull/738))
- *(node)* drop live delegation copies now covered by DelegationChain tests ([#707](https://github.com/devrandom-labs/bombay/pull/707)) ([#731](https://github.com/devrandom-labs/bombay/pull/731))
- *(supervisor)* cover both startup arrival orders live ([#594](https://github.com/devrandom-labs/bombay/pull/594)) ([#718](https://github.com/devrandom-labs/bombay/pull/718))

## [0.8.4](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.8.3...bombay-rs-v0.8.4) - 2026-12-08

### Other

- *(remote)* finish moving TLS fixtures to network_support ([#685](https://github.com/devrandom-labs/bombay/pull/685)) ([#705](https://github.com/devrandom-labs/bombay/pull/705))

## [0.8.3](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.8.2...bombay-rs-v0.8.3) - 2026-12-08

### Added

- *(remote)* export remote::key from the facade ([#697](https://github.com/devrandom-labs/bombay/pull/697)) ([#703](https://github.com/devrandom-labs/bombay/pull/703))

### Other

- *(remote)* share one TLS fixture across Adapters tests ([#685](https://github.com/devrandom-labs/bombay/pull/685)) ([#698](https://github.com/devrandom-labs/bombay/pull/698))

## [0.8.2](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.8.1...bombay-rs-v0.8.2) - 2026-12-08

### Other

- *(remote)* compose the remote facade in Layer 4 ([#693](https://github.com/devrandom-labs/bombay/pull/693))

## [0.8.1](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.8.0...bombay-rs-v0.8.1) - 2026-12-08

### Fixed

- *(deps)* register cancellable Zenoh session startup ([#675](https://github.com/devrandom-labs/bombay/pull/675))

### Other

- *(runtime)* share one current-thread host helper across runtime suites ([#684](https://github.com/devrandom-labs/bombay/pull/684)) ([#688](https://github.com/devrandom-labs/bombay/pull/688))

## [0.8.0](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.7.0...bombay-rs-v0.8.0) - 2026-12-05

### Fixed

- *(deps)* [**breaking**] register Behavior 0.34 for early startup reports ([#674](https://github.com/devrandom-labs/bombay/pull/674))
- *(deps)* [**breaking**] register Behavior 0.33 for cancellation during worker startup ([#672](https://github.com/devrandom-labs/bombay/pull/672))

### Other

- Host durable Bombay Entities with the native Mnesis command inbox ([#677](https://github.com/devrandom-labs/bombay/pull/677))
- *(deps)* register Mnesis 0.7 for policy-guarded durable commands ([#676](https://github.com/devrandom-labs/bombay/pull/676))

### Changed

- **Breaking:** Bombay now exposes Behavior and Actors 0.34. Update direct
  dependencies to 0.34. Add an arm for
  `bombay::proxy::InitialWorkerOutcome::RetainedByProxy { .. }` to exhaustive
  matches. This outcome means the stopped proxy retains the original startup
  request. It can also appear in the initial outcome returned by dynamic
  cancellation or an interrupted worker change. [Actors 0.34 migration notes](https://github.com/devrandom-labs/bombay-behavior/blob/bombay-behavior-actors-v0.34.0/crates/actors/CHANGELOG.md)
- The Actors 0.33 migration still applies. Use `replies_by_address()`,
  `status_by_address()` and `capabilities_by_address()` for address-based
  replies. Owners of a proxy receive its initial settlement when shutdown
  interrupts startup. Handle the `shutdown` field in
  `ProxyDrain::StartupCompleted`. FIFO job IDs are scoped to their issuing
  pool. Borrow or clone shared IDs and handle queued
  cancellation in exhaustive matches. [Actors migration notes](https://github.com/devrandom-labs/bombay-behavior/blob/bombay-behavior-actors-v0.33.0/crates/actors/CHANGELOG.md)

### Fixed

- Fixed and dynamic supervisors accept the original proxy startup receipt and
  the matching worker startup report in either order. They publish readiness
  once both have settled successfully. ([#597](https://github.com/devrandom-labs/bombay/issues/597))

## [0.7.0](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.6.3...bombay-rs-v0.7.0) - 2026-12-02

### Other

- *(deps)* register cesr-rs, keri-events, and mnesis workspace dependencies ([#631](https://github.com/devrandom-labs/bombay/pull/631))
- Add a deterministic multi-host simulator and transport port ([#630](https://github.com/devrandom-labs/bombay/pull/630))
- Add pure writer placement leases and candidate admission ([#628](https://github.com/devrandom-labs/bombay/pull/628))
- *(remote)* [**breaking**] Name the owned Node parts ([#622](https://github.com/devrandom-labs/bombay/pull/622))

## [0.6.3](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.6.2...bombay-rs-v0.6.3) - 2026-12-02

### Other

- Add durable reminder scheduling and consumption ([#617](https://github.com/devrandom-labs/bombay/pull/617))
- *(application,terminal)* extract named custody DTOs for work, outcome, and actor retention ([#616](https://github.com/devrandom-labs/bombay/pull/616))
- Apply identity authorization to native Bombay endpoints ([#593](https://github.com/devrandom-labs/bombay/pull/593))
- Name the capability test host endpoints ([#615](https://github.com/devrandom-labs/bombay/pull/615))
- Add the durable outbox relay state machine ([#614](https://github.com/devrandom-labs/bombay/pull/614))
- Exercise native runner backpressure and startup custody ([#581](https://github.com/devrandom-labs/bombay/pull/581))
- Add a deterministic external capability test host ([#611](https://github.com/devrandom-labs/bombay/pull/611))
- Name inline Observe slots ([#605](https://github.com/devrandom-labs/bombay/pull/605))
- Preserve durable command identity and schema compatibility ([#598](https://github.com/devrandom-labs/bombay/pull/598))
- Give remote producer panic receipts one owner ([#604](https://github.com/devrandom-labs/bombay/pull/604))
- Keep shared outcome clones inside Loom cell reads ([#603](https://github.com/devrandom-labs/bombay/pull/603))
- Release Observe wakers by their registration ID ([#572](https://github.com/devrandom-labs/bombay/pull/572))
- Bind async external work to the requesting actor ([#575](https://github.com/devrandom-labs/bombay/pull/575))
- Order worker readiness after campaign binding starts ([#596](https://github.com/devrandom-labs/bombay/pull/596))
- Give published addresses ownership of their lease ([#600](https://github.com/devrandom-labs/bombay/pull/600))
- Share cleanup resources across local retirement phases ([#599](https://github.com/devrandom-labs/bombay/pull/599))
- Release the admission mutex before waking mailbox waiters ([#589](https://github.com/devrandom-labs/bombay/pull/589))
- Exercise the remaining actor templates in live Applications ([#588](https://github.com/devrandom-labs/bombay/pull/588))
- Validate concrete query keys in the wire domain ([#545](https://github.com/devrandom-labs/bombay/pull/545))
- Cover Axum startup refusal and closed ingress ([#580](https://github.com/devrandom-labs/bombay/pull/580))
- Return named remote export request parts ([#574](https://github.com/devrandom-labs/bombay/pull/574))
- Share Observe’s blocking waiter registration ([#566](https://github.com/devrandom-labs/bombay/pull/566))
- Model durable command execution in the pure domain ([#565](https://github.com/devrandom-labs/bombay/pull/565))
- Declare the opt-in Bombay conformance feature ([#563](https://github.com/devrandom-labs/bombay/pull/563))
- Share export mailbox admission retries ([#564](https://github.com/devrandom-labs/bombay/pull/564))
- Share exported Node startup and unwind polling ([#562](https://github.com/devrandom-labs/bombay/pull/562))
- Keep native export withdrawal results through cleanup ([#560](https://github.com/devrandom-labs/bombay/pull/560))
- Preserve the startup rejection when cleanup unwinds ([#559](https://github.com/devrandom-labs/bombay/pull/559))
- Model identity authorization in the pure domain ([#558](https://github.com/devrandom-labs/bombay/pull/558))
- Keep retiring child rows consistent across conversion panics ([#553](https://github.com/devrandom-labs/bombay/pull/553))

## [0.6.2](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.6.1...bombay-rs-v0.6.2) - 2026-12-01

### Added

- *(remote)* configure native transport limits

### Other

- Release the Observe namespace before pooled slot disposal ([#543](https://github.com/devrandom-labs/bombay/pull/543))
- Route domain mutation baselines and scaffold layer roots ([#530](https://github.com/devrandom-labs/bombay/pull/530))
- Enforce workspace Rust lints and scan all Bombay production code ([#522](https://github.com/devrandom-labs/bombay/pull/522))
- *(remote)* isolate Zenoh in the remote adapter ([#521](https://github.com/devrandom-labs/bombay/pull/521))
- *(domain)* isolate wire validation and replay comparison ([#520](https://github.com/devrandom-labs/bombay/pull/520))
- *(http)* isolate Layer 3 bombay::http adapter and enforce via Clippy + cargo-deny ([#519](https://github.com/devrandom-labs/bombay/pull/519))
- *(runtime)* isolate Layer 2b DAG (Stages 0-8) and verify with bombay-runtime ([#517](https://github.com/devrandom-labs/bombay/pull/517))
- *(repo)* segregate pure crates/, prune legacy docs, evict inline tests, and harden observe ([#515](https://github.com/devrandom-labs/bombay/pull/515))
- adopt the bounded matching SDK
- verify TLS query limits at capacity
- verify source custody at Client capacity
- bound TLS credential file reads
- adopt SDK listener retirement
- keep room for fragmented reply completion
- adopt SDK transmit retirement lifetime
- configure TLS connection slots
- adopt published TLS connection limit SDK
- bound session receive buffers
- adopt published SDK receive budget
- verify TLS session capacity after client close
- Merge pull request #450 from devrandom-labs/codex/remote-actor-resource-budget

## [0.6.1](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.6.0...bombay-rs-v0.6.1) - 2026-11-26

### Other

- *(remote)* account for retained TLS batches
- verify recovery and drain expiry on one Node
- verify bounded reply loss and recovery
- verify saturated shutdown and SDK cleanup
- verify rotation through provider loss
- verify Stop permissions
- verify initialization before export
- verify process pressure and diagnostics
- verify deployment and nesting boundaries
- verify retained payload bytes
- verify compatibility and reply pressure
- verify bounded TLS query progress
- verify reconnect and request custody
- preserve joined remote startup failures
- verify remote admission and joined retirement
- integrate current release metadata
- *(remote)* verify withdrawal and server trust
- integrate delivered Core replies
- retain concurrent Node retirement during close
- observe ACL while native close is pending
- witness absent-grant ACL during held callbacks
- witness ACL progress during held callbacks
- trace native access and callback progress
- nest native close alternatives
- preserve outcomes through native close timeouts
- Merge remote-tracking branch 'origin/main' into codex/remote-actors-continuation
- Exercise native close timeout

## [0.6.0](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.5.0...bombay-rs-v0.6.0) - 2026-11-20

### Changed

- **Breaking:** use Bombay Behavior and Behavior Actors 0.31.0, with exact
  directory replies as the default. Pass `client.recipient()` directly; ordinary
  exact-reply applications no longer need logical hosts or identity conversions.
- Choose `.logical_replies()` when replies need logical routing. Advanced callers
  that explicitly name `DynamicSupervisor`, its `Command`, or its `Event` include
  the existing `ExactReplies` or `MixedReplies` family in those type arguments.

## [0.5.0](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.4.0...bombay-rs-v0.5.0) - 2026-11-19

### Fixed

- *(remote)* [**breaking**] preserve close-poll causes and outcomes

### Other

- *(remote)* integrate Entity retirement interface

## [0.4.0](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.3.1...bombay-rs-v0.4.0) - 2026-11-18

### Fixed

- *(remote)* [**breaking**] preserve withdrawal panics through Node retirement

### Other

- integrate Runtime 0.3.1 release
- *(remote)* integrate HTTP capability delivery
- *(remote)* expose withdrawal finalization loss

## [0.3.1](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.3.0...bombay-rs-v0.3.1) - 2026-11-18

### Other

- separate order and shutdown capabilities
- *(remote)* cover declared-prefix rollback
- *(remote)* adopt reviewed runtime correction

## [0.3.0](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.2.0...bombay-rs-v0.3.0) - 2026-11-16

### Added

- `Node::listen_addresses()` returns actual bound listener addresses, including
  assigned ports when configured with port zero. These addresses describe the
  network listeners; they do not prove actor readiness or ingress acceptance.

### Changed

- **Breaking:** use `Application::run_with` and `Application::execute_with` for
  applications with Entity families too. Replace `run_with_entities` and
  `execute_with_entities` with those names; the work, root, family and cleanup
  results retain their existing ownership and meaning.
- Retain additional startup and listener custody regression coverage.

## [0.2.0](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.1.3...bombay-rs-v0.2.0) - 2026-11-15

### Changed

- **Breaking:** use Behavior/Actors 0.30, Engine 0.3 and macros 0.2 together.
- **Breaking:** joined application results retain the root report between work
  and native retirement. Update destructuring to
  `(work, root_report, native, notifications, families)`.
- **Breaking:** Node work callbacks receive typed actor capabilities; native
  sessions, queries and SDK configuration stay inside the runtime.
- **Breaking:** runner methods infer the actor and its staging and child failure
  types. Remove those redundant generic arguments; only actual work, futures and
  delivery routers remain caller type inputs.
- **Breaking:** export withdrawal failures use shared `ExportError` values;
  `Error::source` retains the original native cause for live and final consumers.
- Compose supervisors and pools through owning Config values and inferred startup.
- Use wrapper-owned timer targets, `stash.take()` and explicit Stash/Machine
  holding policies with complete refused-input custody.
- Name application shutdown `shutdown()` while retaining typed admission and
  independent joined retirement.

### Added

- Use one Application for named actor topologies, configured interpreters,
  clients, HTTP and Entity families with complete recursive retirement custody.
- Compose typed remote requests and replies through Node Client/Export interfaces
  while retaining isolated actor requests and verified provider results.
- Withdraw one export through its single-use operation while preserving its
  target actor, sibling exports and shared connection.

### Fixed

- Use Communication 0.1.7 notifications for mailbox publication and released capacity.
- Publish Entity retirement completion only after queued routing removal, so
  reactivation cannot consume the preceding incarnation's retirement.

- Reject unsupported native mailbox capacities before allocation.
- Preserve complete reply, refusal, effect and retirement custody through the
  selected policy compositions; borrow the primary outcome before consuming it.
- Bound remote declaration diagnostics.

## [0.1.3](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.1.2...bombay-rs-v0.1.3) - 2026-10-15

### Added

- *(remote)* certify application actor clients ([#370](https://github.com/devrandom-labs/bombay/pull/370))
- *(remote)* check protected JSON before typed admission ([#368](https://github.com/devrandom-labs/bombay/pull/368))

## [0.1.2](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.1.1...bombay-rs-v0.1.2) - 2026-10-15

### Fixed

- *(local)* bound event service without reordering child results ([#366](https://github.com/devrandom-labs/bombay/pull/366))

### Other

- prove hosted child capability isolation ([#365](https://github.com/devrandom-labs/bombay/pull/365))

## [0.1.1](https://github.com/devrandom-labs/bombay/compare/bombay-rs-v0.1.0...bombay-rs-v0.1.1) - 2026-09-15

### Other

- adopt atomic behavior composition

## [0.1.0](https://github.com/devrandom-labs/bombay/releases/tag/bombay-rs-v0.1.0) - 2026-08-13

### Other

- establish Bombay actor runtime
