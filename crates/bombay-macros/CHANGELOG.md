# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.11.0](https://github.com/devrandom-labs/bombay/compare/bombay-macros-v0.10.0...bombay-macros-v0.11.0) - 2026-12-30

### Added

- feat!(macros): direct `ActorRef<A>` generated client surface (zero `Deref` polymorphism), erased `RemoteRef<A>` / `RemoteFanOutRef<A>`, `#[bombay(priority = "high")]`, and `#[bombay::main]` / `#[bombay::test]` phased `OpenApp` / `RunningApp` alignment ([#1071](https://github.com/devrandom-labs/bombay/pull/1071))

## [0.10.0](https://github.com/devrandom-labs/bombay/compare/bombay-macros-v0.9.0...bombay-macros-v0.10.0) - 2026-12-26

### Added

- *(application,remote,macros)* [**breaking**] actor answers, overload shedding, supervised topic actors and installable subsystems ([#1058](https://github.com/devrandom-labs/bombay/pull/1058))

## [0.9.0](https://github.com/devrandom-labs/bombay/compare/bombay-macros-v0.8.1...bombay-macros-v0.9.0) - 2026-12-26

### Added

- *(application,macros)* [**breaking**] host applications without a tokio dependency ([#1057](https://github.com/devrandom-labs/bombay/pull/1057))

## [0.8.1](https://github.com/devrandom-labs/bombay/compare/bombay-macros-v0.8.0...bombay-macros-v0.8.1) - 2026-12-26

### Added

- feat!(application,macros): generic and async method actors, RemoteProtocol, PeriodicActor, and supervised-by-default pools ([#1052](https://github.com/devrandom-labs/bombay/pull/1052))

## [0.8.0](https://github.com/devrandom-labs/bombay/compare/bombay-macros-v0.7.0...bombay-macros-v0.8.0) - 2026-12-24

### Added

- [**breaking**] Bombay 0.21.0 Wave 3 runtime hardening (B16–B19), try_tell/try_send, WireProfile ([#1009](https://github.com/devrandom-labs/bombay/pull/1009)), GrantAuthority ([#1008](https://github.com/devrandom-labs/bombay/pull/1008)), and bombay-zenoh 1.13.0 ([#1010](https://github.com/devrandom-labs/bombay/pull/1010))

## [0.7.0](https://github.com/devrandom-labs/bombay/compare/bombay-macros-v0.6.1...bombay-macros-v0.7.0) - 2026-12-21

### Added

- [**breaking**] holistic v0.20.0 pure-actor runtime remediation, upstream 0.8/0.35/1.12 upgrades, and wrapper deletions ([#1004](https://github.com/devrandom-labs/bombay/pull/1004))

## [0.6.1](https://github.com/devrandom-labs/bombay/compare/bombay-macros-v0.6.0...bombay-macros-v0.6.1) - 2026-12-14

### Added

- *(remote)* wire distributed query modes, milestones, fan-out reads, and grant-bound replies ([#476](https://github.com/devrandom-labs/bombay/pull/476)) ([#884](https://github.com/devrandom-labs/bombay/pull/884))

## [0.6.0](https://github.com/devrandom-labs/bombay/compare/bombay-macros-v0.5.0...bombay-macros-v0.6.0) - 2026-12-13

### Added

- *(auth,macros,remote)* [**breaking**] add ForwardingProvenance, ProofPurpose::Forward, injective proofs, and per-operation macro permissions ([#472](https://github.com/devrandom-labs/bombay/pull/472)) ([#847](https://github.com/devrandom-labs/bombay/pull/847))

## [0.5.0](https://github.com/devrandom-labs/bombay/compare/bombay-macros-v0.4.0...bombay-macros-v0.5.0) - 2026-12-12

### Added

- *(remote)* [**breaking**] automatic mTLS mesh via App::identity, #[bombay::actor(remote)], expose and app.remote ([#621](https://github.com/devrandom-labs/bombay/pull/621)) ([#815](https://github.com/devrandom-labs/bombay/pull/815))

## [0.4.0](https://github.com/devrandom-labs/bombay/compare/bombay-macros-v0.3.0...bombay-macros-v0.4.0) - 2026-12-12

### Added

- *(application)* [**breaking**] replace Application and topology! with static App and method #[bombay::actor] ([#621](https://github.com/devrandom-labs/bombay/pull/621)) ([#802](https://github.com/devrandom-labs/bombay/pull/802))

## [0.3.0](https://github.com/devrandom-labs/bombay/compare/bombay-macros-v0.2.1...bombay-macros-v0.3.0) - 2026-12-04

### Added

- *(runtime)* [**breaking**] correlated local calls, hosted Entity applications and named results ([#624](https://github.com/devrandom-labs/bombay/pull/624)) ([#658](https://github.com/devrandom-labs/bombay/pull/658))

## [0.2.1](https://github.com/devrandom-labs/bombay/compare/bombay-macros-v0.2.0...bombay-macros-v0.2.1) - 2026-12-01

### Other

- Enforce workspace Rust lints and scan all Bombay production code ([#522](https://github.com/devrandom-labs/bombay/pull/522))
- *(remote)* isolate Zenoh in the remote adapter ([#521](https://github.com/devrandom-labs/bombay/pull/521))
- *(runtime)* isolate Layer 2b DAG (Stages 0-8) and verify with bombay-runtime ([#517](https://github.com/devrandom-labs/bombay/pull/517))

## [0.2.0](https://github.com/devrandom-labs/bombay/compare/bombay-macros-v0.1.3...bombay-macros-v0.2.0) - 2026-11-15

### Changed

- **Breaking:** topology generation requires the Bombay 0.2 Runtime and NativeHost
  contracts; keep older runtime consumers on macros 0.1.

### Added

- Derive runtime ownership and complete custody for named application topologies,
  including configured interpreters and finite descendants of cold members.

## [0.1.3](https://github.com/devrandom-labs/bombay/compare/bombay-macros-v0.1.2...bombay-macros-v0.1.3) - 2026-10-14

### Other

- integrate DevX and preserve remote custody ([#359](https://github.com/devrandom-labs/bombay/pull/359))

## [0.1.2](https://github.com/devrandom-labs/bombay/compare/bombay-macros-v0.1.1...bombay-macros-v0.1.2) - 2026-10-08

### Other

- Retain actor results across cancellation and joining

## [0.1.1](https://github.com/devrandom-labs/bombay/compare/bombay-macros-v0.1.0...bombay-macros-v0.1.1) - 2026-10-02

### Other

- reconcile released main with runtime audit
- distill Bombay ownership and verification

## [0.1.0](https://github.com/devrandom-labs/bombay/releases/tag/bombay-macros-v0.1.0) - 2026-09-15

### Other

- adopt atomic behavior composition
