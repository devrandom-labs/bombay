# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.6.0](https://github.com/devrandom-labs/bombay/compare/bombay-engine-v0.5.2...bombay-engine-v0.6.0) - 2026-12-30

### Changed

- **Breaking:** upgrade public `Driver` and `Environment` contracts to `bombay-behavior 0.37` and `bombay-communication 0.2.1` ([#1071](https://github.com/devrandom-labs/bombay/pull/1071))

## [0.5.2](https://github.com/devrandom-labs/bombay/compare/bombay-engine-v0.5.1...bombay-engine-v0.5.2) - 2026-12-26

### Other

- update Cargo.toml dependencies

## [0.5.1](https://github.com/devrandom-labs/bombay/compare/bombay-engine-v0.5.0...bombay-engine-v0.5.1) - 2026-12-21

### Other

- update Cargo.toml dependencies

## [0.5.0](https://github.com/devrandom-labs/bombay/compare/bombay-engine-v0.4.1...bombay-engine-v0.5.0) - 2026-12-05

### Fixed

- *(deps)* [**breaking**] register Behavior 0.34 for early startup reports ([#674](https://github.com/devrandom-labs/bombay/pull/674))
- *(deps)* [**breaking**] register Behavior 0.33 for cancellation during worker startup ([#672](https://github.com/devrandom-labs/bombay/pull/672))

### Other

- Host durable Bombay Entities with the native Mnesis command inbox ([#677](https://github.com/devrandom-labs/bombay/pull/677))

### Changed

- **Breaking:** The public `Driver` contract uses Behavior 0.34.
  Update direct dependencies on `bombay-behavior` to 0.34 so the driver and
  actors share the same traits and types.

## [0.4.1](https://github.com/devrandom-labs/bombay/compare/bombay-engine-v0.4.0...bombay-engine-v0.4.1) - 2026-12-01

### Other

- Enforce workspace Rust lints and scan all Bombay production code ([#522](https://github.com/devrandom-labs/bombay/pull/522))
- *(repo)* segregate pure crates/, prune legacy docs, evict inline tests, and harden observe ([#515](https://github.com/devrandom-labs/bombay/pull/515))

## [0.4.0](https://github.com/devrandom-labs/bombay/compare/bombay-engine-v0.3.0...bombay-engine-v0.4.0) - 2026-11-20

### Changed

- **Breaking:** use Bombay Behavior 0.31.0 in the public Driver contract.

## [0.3.0](https://github.com/devrandom-labs/bombay/compare/bombay-engine-v0.2.3...bombay-engine-v0.3.0) - 2026-11-15

### Changed

- **Breaking:** use Behavior 0.30 in the public Driver and Environment contracts.
  Callers must use the same Behavior release; this cannot ship as Engine 0.2.4.

## [0.2.3](https://github.com/devrandom-labs/bombay/compare/bombay-engine-v0.2.2...bombay-engine-v0.2.3) - 2026-10-14

### Other

- integrate DevX and preserve remote custody ([#359](https://github.com/devrandom-labs/bombay/pull/359))

## [0.2.2](https://github.com/devrandom-labs/bombay/compare/bombay-engine-v0.2.1...bombay-engine-v0.2.2) - 2026-10-08

### Fixed

- *(exec)* select and verify the published contract
- *(exec)* Restore clean integrated verification

### Other

- *(exec)* Preserve complete failure outcomes
- *(engine)* Verify Driver laws in optimized builds
- Preserve causal retirement and exact terminal custody
- select reviewed FIFO recovery release
- keep Driver law actors pure
- isolate Driver allocations from other threads
- pin Rust 1.99 and published Behavior patches
- select reviewed Behavior failure cause release
- Retire audit ledger and adopt PRD workflow

## [0.2.1](https://github.com/devrandom-labs/bombay/compare/bombay-engine-v0.2.0...bombay-engine-v0.2.1) - 2026-10-02

### Other

- reconcile released main with runtime audit
- distill Bombay ownership and verification
- adopt Behavior 0.16 settlement custody
- retain exact driver custody failures
- name driver panic injection stage
- store exact driver allocation input

## [0.2.0](https://github.com/devrandom-labs/bombay/compare/bombay-engine-v0.1.0...bombay-engine-v0.2.0) - 2026-09-15

### Other

- adopt atomic behavior composition

## [0.1.0](https://github.com/devrandom-labs/bombay/releases/tag/bombay-engine-v0.1.0) - 2026-08-13

### Other

- establish Bombay actor runtime
