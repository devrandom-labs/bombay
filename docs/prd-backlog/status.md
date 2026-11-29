Remote Actors TLS retirement (2026-11-29). SDK PR #16 merged as
`a0ed5ec9` and the six registry packages are verified. Bombay PR #496
merged as `31f2aa0f` after all eight checks passed. The
[delivery record](../prds/static-remote-actors.md#bombay-adoption-scope)
records the TLS mapping, native refusal and separate-process Counter.
The [transmit lifetime change](../prds/static-remote-actors.md#transmit-storage-through-tls-retirement--proposed-change-record)
has passed local debug and release on signed SDK `15f94188`.
SDK [PR #17](https://github.com/devrandom-labs/bombay-zenoh/pull/17)
merged as `012e0293` after required hosted CI.
SDK [release PR #18](https://github.com/devrandom-labs/bombay-zenoh/pull/18)
merged as `8553439e`; transport `1.10.7` and SDK `1.10.13` are published
and verified. Bombay [PR #497](https://github.com/devrandom-labs/bombay/pull/497)
merged the pins as `76d25afb` after all eight checks passed.
The [outbound comparison](../prds/static-remote-actors.md#counter-progress-across-a-transmit-batch)
recorded uncertain Read on valid larger messages and an ordinary-size control
pass. The held-consumer test verified five native slots for the larger
reply shape with an older batch held, including overflow and refill.
The five-slot Network mapping merged in
[PR #498](https://github.com/devrandom-labs/bombay/pull/498) as `eb57ed90`
after all eight checks passed. The [TLS listener repair](../prds/static-remote-actors.md#close-the-registered-tls-listener-by-its-bound-socket)
merged in SDK PR #19 as `f0abe8f0`. SDK `1.10.14` and its four exact-pinned
dependencies are verified on crates.io. Bombay's locked graphs and
public Node test pass in both profiles. [PR #499](https://github.com/devrandom-labs/bombay/pull/499)
merged as `009ff54c` after all eight checks passed. All five post-merge
jobs also passed. The
[current setup and TLS accounting](../prds/static-remote-actors.md#native-setup-buffers-and-tls-state)
counts raw setup, wire-buffer, plaintext receive, ordinary encoded output
and session-cache payload capacities. Handshake assembly reuses the wire
buffer and reserves up to 3.75 MiB for its separate descriptors including
growth. Current registered reassembly reserves up to 96 MiB for
descriptor arrays including growth on both verified targets. The
assignment record also accounts for the parsing lists and retained
provider collections across both roles.
The initial Counter credential limit is held as draft PR #500 after
the inline credential review. [SDK PR #20](https://github.com/devrandom-labs/bombay-zenoh/pull/20)
keeps the file inputs and applies the limit in the native reader. It
merged as `aad997e2`. Both TLS owner profiles, hosted archive checks,
Rust 1.88 and Miri passed on the exact SDK main. The
[guarded publisher](https://github.com/devrandom-labs/bombay-zenoh/actions/runs/46201520569)
published SDK 1.10.15 and its five pinned dependencies. All six
registry checksums and source archives match the verified SDK main.
The Bombay pins and native credential limit merged as `e66b1f23` after all
eight hosted checks passed. The separate Counter passed its exact-limit
and oversized-file cases in both profiles. The whole deployment memory
bound and combined capacity case remain open, along with NET1.
[PR #501](https://github.com/devrandom-labs/bombay/pull/501)

Remote Actors capacity tests merged as `a68b89c6` on November 29. All
eight hosted checks passed. The Linux debug and optimized Counter
programs both passed the two-process pressure cases. The exact Apple
Silicon and Linux builds account for the selected Client, Export and Node
allocations. Post-merge main CI passed both pressure cases again and matched
the 1,075 workspace and coverage test outcomes per profile. The aggregate
deployment memory bound and NET1 remain open.
[PR #502](https://github.com/devrandom-labs/bombay/pull/502)

SDK [PR #21](https://github.com/devrandom-labs/bombay-zenoh/pull/21) limits
matching updates to one pending refresh per listener. It merged as
`602b5a51` after required Linux CI passed. [SDK release PR #22](https://github.com/devrandom-labs/bombay-zenoh/pull/22)
merged as `1293cf7c` with both matching regressions passing in both Linux
profiles. Main CI passed on `1293cf7c`. The guarded release published
[SDK 1.10.16](https://crates.io/crates/bombay-zenoh/1.10.16), and the
download matches the verified archive. Bombay's pins are updated on the
adoption branch. Deployment checks and merge remain open.

Remote Actors receive limit (2026-11-27). PR #495 merged as `494f8f6e` after
all eight checks passed, following SDK adoption in PR #494. The
[current memory record](../prds/static-remote-actors.md#counter-memory-with-the-session-limit)
counts the two session limits and the remaining deployment allowances.
Full R14 and NET1 remain open.

Remote Actors delivery (2026-11-26). PR #449 auto-merged as `525157fa` after
all eight checks passed. The
[delivery record](../prds/static-remote-actors.md#retained-tls-receive-batches-2026-11-26)
records the Client receive-buffer test and passing Linux workspace. The full
R14 deployment memory limit and NET1 remain open.

Remote Actors delivery (2026-11-25). PR #447 auto-merged as `2128d83f` after
all eight GitHub checks passed. The [delivery record](../prds/static-remote-actors.md#combined-remote-acceptance-delivery-2026-11-25)
lists what shipped. Local AUTH1 is delivered and NET1 remains blocked.

Remote Actors delivery (2026-11-24). PR #445 merged as `1dfb22d7` after all
eight checks passed. Full R01–R25, AUTH1, and NET1 acceptance remains open.
See the [delivery record](../prds/static-remote-actors.md#admission-pressure-and-retirement-delivery-2026-11-24).

Remote Actors C-03 verification (2026-11-24). The concrete rotation,
provider-loss, revocation and recovery case passes debug and release, formatting
and strict Clippy. Both defect checks expose the additional revoked native
reply and both restored controls pass. See the
[qualification record](../prds/static-remote-actors.md#rotation-provider-loss-and-current-revocation--verified-2026-11-24).
The 47-file limit includes two separately approved SDK verification files.

Remote Actors C03 pre-edit2026-11-21: one charged permissions.rs composition
will combine actual evidence rotation, provider transfer loss, known Broker
revocation, delayed receipt release and fresh recovery. Model3cf accepts existing
owners/same-actor progress; no newtype/service or stopped-task equivalent.
Source-only authoring is not execution; Root remains sole compiler. Scope45/45,
SDK47 separately pending; full clauses/current gates/CI/reviewed delivery open.
Requirement states and reciprocal dependency edges remain unchanged.

Remote Actors Stop qualification2026-11-21: actual source4f47 passes exact
send-only/ownerStop case EACH build, format and strict Clippy bothdenies0.
Membership-only source fault fails first complete native-effect aggregate in
EACH build; fullsource restores and original-artifact controls pass. Independent
f397667b/dfbeaaf4 and third1d2667b3 accepted; production/API/deps0, tests+569/-3,
scope45/45. The [owning record](../prds/static-remote-actors.md#send-only-stop-qualification-2026-11-21)
retains zero-test compiler epochs, negative-tail and source/executable scopes.
C03 source is isolated/unexecuted; SDK47 approval pending. Remaining full-goal
clauses/current combined gates/CI/reviewed delivery and reciprocal edges unchanged.

Remote Actors current2026-11-21: actual failed initialization now leaves zero
ready native exports; genuine initialized protectedRead control passes EACH
build. Early-declaration source fault fails intended finite first aggregate in
EACH build, exact whole-owner/source restoration and four original-artifact
controls pass; independent2d2297bc/5fe3a793 accepted. Production/API/dependencies0,
tests+411/-1/net410, fully charged45/45. Current support reconciliation maps
selected Query/Reply pressure, explicit availability facts, complete real-process
semantic traces and command-scoped uncertainty without duplicate runtime/tests.
The [owning record](../prds/static-remote-actors.md#initialization-to-export-qualification-and-support-reconciliation-2026-11-21)
preserves source/negative/structural-evidence limits. R11 send-only composition,
R18 extra-owner/profile approval, original stopped candidates and full combined
checks/distillation/CI/reviewed delivery remain open. Scope47 is pending, not
approved. No requirement-state or reciprocal dependency-edge changes.

# Backlog status and dependencies

Historical pre-edit readiness2026-11-21: planc918 selected one missing failed-INIT/no-
native-export Node composition and its real ready/Read control. Existing
StartupCounter MAX Overflow supplies the failure without a new actor/type/API;
only charged retirement.rs and records are selected. Production/dependencies0,
scope45/45. No replacement/restart/advertisement work; execution/full R16 and
original dependency edges remain open.

Remote Actors process/diagnostic qualification2026-11-21: actual source6f30/731
passes all four selected cases EACH debug/optimized, format and strict Clippy.
Capacity omission exposes actual native Read3/no Full versus2/Full despite
unchanged shippingRead4; main Err-disposition cut exposes exit0versus1 with
the same natural assignment refusal. Both cuts fail intended first parent
equalities in both profiles, whole source/shipping binaries restore and saved
healthy controls pass. Independent532281b2/5d56f0a4 retain original source scopes
and unexecuted-negative-tail limits in the owning
[qualification](../prds/static-remote-actors.md#process-pressure-and-diagnostic-qualification-2026-11-21).
Selected post-join finite inspection also survives actual standard WriteZero;
retention ends at owner disposal, unavailable/unknown afterward. Permission
refusal is not uncertain delivery. Tests add754net lines; production/API/deps0,
scope45/45. Completed copies gzip-only,801325064B logical file reduction.
Full R23/R25, support/remaining clauses and combined CI/delivery remain open. R07's
read-only forwarding proposal was stopped by automatic review before code;
preserve without retry/relocation, alongside existing held candidates. This
does not alter independent work or original requirement/dependency edges.

Existing response pressure, Stop and lost-reply witnesses remain separate from
the new actor-mailbox/native-pressure-plus-remote-continuation scope. No public
example controls/new actor/crash-restart work or dependency-edge change occurs.

Remote Actors deployment/nesting2026-11-21: sourceed106/731 passes deployment1
and nesting3 cases EACH debug/optimized, format and strict all-target Clippy.
Actual separate placement-guard and Query-nesting cuts fail the intended native
state oracles in both profiles; whole-source restorations and original healthy
artifact controls pass. Independent reviews6e796162/5a1a231c retain the exact
source, zero-selection/compiler refusals and unexecuted-negative-tail limits in
the owning [qualification](../prds/static-remote-actors.md#deployment-and-nesting-qualification-2026-11-21).
Tests add550net lines; production/API/dependencies/new source paths0, scope45/45.
R15 reconciliationa509 maps the approved no-global-FIFO profile to existing
finite traces; no new ordering mechanism. Full R02/R21/remaining requirements,
combined gates/distillation/CI/reviewed merge and existing dependency edges
remain open. Stopped obligations and original source/execution epochs remain
separate.

Remote Actors retained-payload checkpoint2026-11-21: new finite byte witness
and the two existing cold cancellation cases pass current0.6/Core031 debug
and optimized execution; format and strict optimized all-target Clippy pass.
The actual R1-to2 Client cut produces the intended extra wire/receipt/User
bytes in both profiles; exact restoration and original healthy controls pass.
Independent reviewse9bfcd1d/a132d69c retain byte units, source custody and
unexecuted-negative-tail limits in the owning
[qualification record](../prds/static-remote-actors.md#scoped-byte-and-cancellation-qualification).
Production library/API/dependencies remain unchanged, scope45/45. Full R14,
remaining R01–R25/AUTH1/NET1 and combined gates/distillation/CI/reviewed delivery
remain open; no requirement state or reciprocal dependency edge changes.

Remote Actors current2026-11-21: selected R05 local compatibility passes all
four actual Runtime0.5/0.6 caller/receiver pairs and five configured refusal
cases per debug/optimized profile. Actual guard omissions detect forbidden
native Read activity; exact restorations and original healthy controls pass,
independently reviewedd3ba1993. The valid TLS Reply burst also passes both
profiles and detects an actual R1-to2 callback-budget cut through an extra User
and original response; source restoration and healthy controls pass, with final
independent reviewaef93e57 accepted. The owning
[qualification record](../prds/static-remote-actors.md#current-compatibility-and-reply-pressure-qualification-2026-11-21)
retains the source and negative-assertion limits. Scope45 is fully charged.
Private example policy adds63 net lines; production library/API/dependencies
stay unchanged. Full R01–R25/AUTH1/NET1 and remaining resource/fault/diagnostic
evidence, final combined gates/minimization/CI/reviewed delivery remain active.
Requirement states and reciprocal dependency edges are unchanged.

Earlier scoped record2026-11-20: actual0.6 verifier-capacity, configured
compatibility and held-startup Stop witnesses have scoped six-run independent
reviews6345/6141/bf68. Bounded delegation healthy/inverse/restored D/R and
independent reviewd2e53 now pass. R09 local semantic acceptance465654d1 closes
for declared profiles, pending current-source CI/reviewed merge; Discharge
recovery differs from exhausted Retain custody. Full R05/R11 and AUTH1/NET1
remain open; production/API/dependencies0 and dependency edges stay unchanged.
R11's additional genuine joined-startup failure now has healthy, intended
parent-report erasure and restored debug/optimized controls independently
acceptedf2f6957d; the original native cause and separate failure assessment
survive cleanup. R08 reconciliation3da63c40 requires no new provider algorithm:
current-source combined qualification and reviewed delivery remain open.
Actual same-Session automatic Router reconnection now preserves acknowledged
replay, actor progress and one startup notice; compound sensitivity/restored
controls are independently accepted16f64ed9 at their explicit source epochs.
The distinct valid-identity retention pair also passes four healthy/restored
cases per profile and the intended guard-only full-budget failure beside a
successful room control (74d3e1ec). These are local R12/R18 clause proofs;
the full rows, combined gates and delivery remain open. No production/API/
dependency change, prerequisite completion or reciprocal-edge change is inferred.
R19 now also has a real TLS Query-pressure witness: three excess queries while
two verifiers stay held, independent same-receiver health reply before release,
and retained native actor facts. Healthy/inverse/restored D/R and independent
review34807f9f close that selected clause; reply flooding, full R19 and combined
delivery remain open. No new production/API/dependency or requirement-edge change.

Remote Actors actual-main integration2026-11-20: local scoped checkpoint59550a1b
preserves its0.5 proofs; actualPR444/maind98 metadata is imported separately,
Engine0.4/Runtime0.6 with all Rust/SDK/Nix unchanged. Keep the upstream DX1 row
and this goal's own records/edges. No old outcome is relabelled combined-source
acceptance; fresh final qualification and full original scope remain open.

Remote Actors resumed by explicit user action2026-11-20: actual Goal ACTIVE,
original full scope/dependency edges unchanged. Retained withdrawal/server-root
tests have healthy+intended-negative D/R and restored original-binary positive
executions; independent execution review4eda962c and focused strict Clippy0.
These are scoped local proofs, not full rows/native/CI/merge. Two stopped tasks
remain archived/unaccepted, without safeguard changes or retries. Preserve the
qualified0.5 graph, then integrate actual Runtime mainPR444/d98 metadata separately.
The blocked checkpoint below is historical at its stated time.

Remote Actors checkpoint 2026-11-20T12:45:33Z: actual Goal controller reports
`blocked` after automatic safety review stopped two delegated tasks. Full original
scope/requirement states/dependency edges are unchanged. Two retained test edits
have healthy D/R and intended D/R fault outcomes; both temporary production cuts
are restored. Restoration positives/full combined gates remain open. Correlation
and crash/restart candidates are preserved outside the tree and unaccepted source
restored, not delivered. No Root builder live; unfinished cache/source/evidence
are protected in the existing Remote Actors handoff.

## Current implementation batching (2026-11-20)

Joel selected coherent remaining implementation batches with focused regressions,
then full verification on the combined result. The premature a813 native run was
intentionally stopped after five successful commands; two scopes are independently
accepted, without full-native credit or a semantic failure from cancellation.
The [current batch record](../prds/static-remote-actors.md#current-implementation-batch--remaining-acceptance-2026-11-20)
separates delivered R01/R10/fixed-profile R17 from real gaps and explicit deferrals.
The first missing R18 law is whole started withdrawal-observer surrender with
actual owner completion and sibling progress, reusing existing native owners.
Fresh Git census proves the selected test owners are already charged in the
prior37-path scope; two planned temporary owner inversions bring this batch to
at most39-of-approved40. Production/API0. No requirement status or dependency
edge changes from preparation.

## Current Remote Actors qualification (2026-11-20)

The existing full goal was explicitly resumed. Actual PR443/main3057b955 is
imported locally by signed69db401f; Behavior/Actors0.31.0 at3a4e1eeb is now
selected with unchanged Macros0.16/Address0.3/Communication0.1.7/Timers0.2/
private Observe/SDK1.10.10/Tokio1.53.3/rustix1.1.6, without patch overrides.
The [owning current record](../prds/static-remote-actors.md#current-qualification--core-031-integration-2026-11-20)
records fresh contract/ownership verification and source review196ef910. All17
upstream paths and both status histories are preserved; original retained tests
and Node production are unchanged. Existing exact replies need no R18 adapter.
Only this PRD/status reconciliation follows integration: production/API0,
tests+476/-2/net474, three retained paths/cumulative37-of-approved40.

Before integration, bf49/source0cf passed six focused commands/pairede3602060
and the unchanged normal remote-debug owner:564passes/12harnesses/32fixtures/
sixguards/configuredClippy+docs0, independent0df237c8/author7d2eb7db. Those
outcomes stay source-specific, not combined-Core0.31 acceptance. Old processes
are retired; removed executables stay removed, unfinished dependencies/evidence
protected. Original05ec failed await/cause remains UNKNOWN; no fix is claimed.
Fresh combined-source focused D/R precedes full native/flake/Nextest/hosted/
minimization/delivery. R18/AUTH1/NET1 and wider requirements remain unfinished
at their existing statuses and reciprocal dependency edges; no full completion inferred.

## Prior native-close source boundaries (historical)

The full Remote Actors goal is active. Signed local integrationb8366977 imports
actual PR442/main6d0c5fae with Runtime self-version0.5.0 and unchanged selected
Behavior/Actors0.30.0/Macros0.16.0/SDK1.10.10. The current
[Node native-error regression](../prds/static-remote-actors.md#current-continuation--native-node-close-error-2026-11-19)
now preserves useful acquired Counter/Application results beside a genuine
default native close timeout in both profiles. Isolated source7823 custody
inverses/restorations remain source-specific at490ea2de.

The fixture's shared-worker defect is also resolved in focused execution:
rawbf7521cd fails the independent concurrent-retirement law in both profiles;
correctedbd053789 passes component and actual Node controls debug/optimized.
All six normal Cargo commands0, independent paired3c3f8f96/model04064e23/
surfacebd44095c close that earlier bounded correction. Its two supported blocking
handoffs and equivalent explicit test runtimes remain; existing test bodies,
watchdogs, native defaults and custody oracles stay intact. The current retained
draft restores its original refusal-panic peer and adds actual pending-close
concurrency on the adverse path. Temporary access tracing/test visibility and ten
close progress messages are removed. Production/API0, tests+476/-2/net474 across
three retained paths and cumulative37-of-approved40. Fresh focused controls,
current wider gates, independent Nextest and reviewed delivery
remain open. Full R18/R01–R25/AUTH1/NET1 and SDK joining/resource baselines remain
unfinished; requirement states and reciprocal dependencies are unchanged.

The current normal native batch failed in two existing native Allow cases at
their unchanged15-second watchdog. The failed await is not yet known. Independent
failure/source plans permit only test progress diagnostics before another normal
concurrent gate; no production change, deadline increase or serialization is
selected. Scope becomes37-of-approved40 if the access diagnostics are retained.
Reported coverage floors lack a physical output and receive no owner credit.

The marked remote-debug diagnostic passed564 cases/12 harnesses/32 fixtures,
but all four access journeys finished before the new callbacks entered. It
does not explain the original timeout. The owning PRD now selects one test-only
Allow-plus-grant overlap cohort using the existing peer thread and unchanged
deadlines/oracles, followed unconditionally by its ordinary unheld control.
No production repair, dependency change or wider acceptance is selected.
The first Allow-plus-grant pair passed with actual witnessed overlap in both
native close controls, independently auditeddd6ab499. A separate unchanged
Allow-without-grant journey is now selected for the same bounded comparison;
original failure cause and full native qualification remain open.
The absent-grant pair also passed with witnessed overlap, audit47c9ad0e. Both
are bounded debug observations; no repair or full native acceptance is inferred.
The next recorded diagnostic tests actual pending native close beside that same
access journey. Completed package cleanup removed0.396629GiB net owned allocation;
exact inputs/evidence and unfinished dependencies remain preserved.
The active-close cohort also passes with witnessed progress before close
completion (e4d84d10). Temporary TLS probes are now being removed; the permanent
fixture restores its original concurrent refusal-panic peer and retains the
stronger pending-close exercise. Original05ec cause remains unknown. Exact
minimized-source debug/optimized tests and normal failed-owner qualification
remain required; no wider gate or full R18 acceptance is inferred.

R18's [Node outcome during Session close](../prds/static-remote-actors.md#session-close--current-main-qualification-2026-11-19)
merged through [PR441](https://github.com/devrandom-labs/bombay/pull/441) as
feae6524 at2026-11-19T18:07:26Z, tree8d1aa1ec equal to accepted609e. API and
physical Git parents07f233e3+609eebac match; fresh no-hold acknowledgment and
immediate normal guards preceded merge. Full R18 remains active. PR440's
transparent Entity retirement result and derived
native failures are imported without a dependency/SDK or Node-law change.
The earlier Runtime0.4.0 publication contains Node7 but excludes this later close-error repair.
The bounded repair preserves the acquired real Counter/Application outcome and
exact native/poll-panic originals through one typed NodeCloseError and one reused
close policy, without new lifecycle state or extraction position. Three scoped
audits resolved the sole consuming-assertion issue by borrowing the binding.
Final expansion inspection also found a generated inline import in the new
thiserror source implementation. The bounded correction reuses the repository's
manual Display/Error pattern with identical variants, payloads and messages;
its source/policy review and fresh source25d9/Node81d eight cases per profile
now pass. Source12ce's causal inverse/restoration evidence retains its own
identity; unchanged Node operations/tests are not relabeled as new executions.
Fresh current-main8-case debug/optimized runs and both actual loss/custody
inverse/restoration pairs pass author and independent review on source12ce.
Earlier f040 native28/standalone1034 proofs remain on their original98885 base;
they are not current-main acceptance. Selected dependency/archive/feature
contracts remain unchanged. Original signedac046/base030 qualification is closed:
native28/flake0, standalone1034 ordinaryPASS/zeroLEAK/same6, all8 hosted and28
bounded Linux scopes,8 officialZIPs/506 payload files and16 original seed bytes.
Original source/ref/bundle/evidence remain preserved; those outcomes and peer
cf913 outcomes are not combined-source proof. Fresh combined731-source
native28/flake0, all8 hosted/scopedLinux28 and
separate Nextest1035/123binaries/1041names/same6/zeroLEAK now pass. Coverage and
optimized workspace independently reconcile1035/123/154fixtures/3bench targets.
All8 official ZIPs/526 payload files/16original seeds and bounded Driver2048/
fourObserve1024 are verified; Miri is skipped. Linux hidden-artifact/NAR/JSON,
CodeQL and selected-minimum/finite-campaign limits remain in the owning PRD.
Acceptance7351f794 and delivery2d1d5730 bind source, checks, reviews and merge.
The old merged worktree was preserved and normally removed; one clean source-only
continuation remains. The earlier7.12249GiB Cargo cache removal is not counted again.
Native close errors/timeouts, disposal/cancellation, SDK joining, resource/
reconnect guarantees, full R18 and full AUTH1/NET1 remain open.

The next [native close-timeout component](../prds/static-remote-actors.md#native-close-timeout--prerequisites-and-probe-2026-11-19)
has fresh locked-owner verification on mainfeae. Its real SDK component now
passes one named case/two semantic controls per current debug/optimized profile:
healthy close succeeds; the held actual query-timeout callback yields the
unchanged native ten-second close error. Source/binary/raw bindings and both
reviews close at e237ee58, without SDK joining or Node-outcome credit. Completed
package cleanup reclaimed0.47713GiB net after1,991 generated inputs; unfinished
dependency artifacts remain for the genuine Node proof. No Node repair, SDK
feature or dependency change is selected; whole-operation withdrawal surrender
remains a separate pending cut.

R18's [withdrawal notification during finalization](../prds/static-remote-actors.md#withdrawal-notification-during-finalization--prerequisites-and-change-record-2026-11-17)
merged through [PR438](https://github.com/devrandom-labs/bombay/pull/438) as
98885bd1/tree0b470fa2, with API/physical Git parents0350+9e0c verified.
The repair preserves the original execution and
withdrawal panic causes and still attempts joined Node finalization. Its
breaking five-to-seven-value consuming API covers49 calls; public witnesses,
source inversions, three scoped audits and both test reviews retain their
explicit source scopes in the PRD. Current integrated9e0c passes all28 native
owners/the actual flake0, separate Nextest1031 and all eight hosted checks.
Detailed Linux28 acceptance reconciles optimized/coverage1031/123/same6/
154fixtures, all four reported floors, remote559/32 per profile and bounded
Driver2048/four Observe1024/all16 original seeds. The eight official ZIPs contain
520 verified files; explicit Linux NAR/JSON/negative-artifact/static/Miri limits
remain in the owning records.

Published Runtime0.4.0 now includes this seven-value repair: its archive/VCS/tag
and owning Node8c77 match the accepted source. Runtime0.3.1 remains the former
five-value API. The later close-error and Entity candidates are excluded from
0.4.0; no compiler/consumer qualification is adopted from its publication notice.
CI succeeded before the repository merge; the final detailed
Linux/source audit closed afterward. No own merge command or fresh premerge ACK
is claimed retrospectively. Full R18 cancellation/native-close/resource/reconnect
guarantees and
full AUTH1/NET1 acceptance remain open. Requirement states, reciprocal dependency
edges and the approved repair scope are unchanged.

R18's [declared-prefix rollback](../prds/static-remote-actors.md#declared-prefix-rollback--delivery-2026-11-17)
merged through PR435/2280a36a after all28 current native Nix owners, the actual
flake, all28 Linux owners and all eight exact-head hosted checks passed.
The accepted abbf04d0 and actual merged trees match. Current Nextest, optimized
workspace and coverage each pass1028, with the same six parent-owned controlled
children; selected Rust1.96 gates and all four coverage floors pass.
Both tuple associations reject omitted rollback and retained diagnostic ownership
through intended source inversions, with exact restored positives and the
unchanged public Node refusal consumer. Three scoped audits, both test reviews
and minimization close this bounded test slice. Original1042, combined784 and
the separate DevX1026/HTTP1027/1029 results retain their own source scopes.
The PRD records exact delivery receipts, fuzz/artifact limits and skipped Miri.

The [bounded maintenance policy](../prds/static-remote-actors.md#timestamp-maintenance-gate--change-record-2026-11-17)
retains one constrained exception and seven native guards. Current hosted Deny
passes; the earlier784 failure remains historical. No SDK/parser/dependency
change or publication is selected. Finite declaration/diagnostic observations
do not establish task/Session resource baselines. Full R18/AUTH1/NET1 and their
reciprocal dependency edges and step order remain unchanged.

R18's [whole Node-owner drop](../prds/static-remote-actors.md#whole-node-owner-drop--delivery-2026-11-17)
passes all28 normal native Nix gates on frozen d0b36548 after integrating
reviewed PR431/main9d34155c. Independent final review verifies exact source,
derivers, isolated outcomes and controls. Optimized workspace cases pass1026/0;
six child registrations are exercised by passing parents. Both remote profiles
pass555/0/0, and all three Node binding cases plus listener cardinality pass.
Normal whole-workspace Clippy actually denies both mandatory named lints;
the shared blocker is closed. Five paired source controls retain actual1f
execution plus reviewed07 equivalence. Production/API/dependencies are unchanged
by this test slice. Nextest passes1026 with six parent-owned skipped registrations;
the ordinary Entity main preserves its exact business and retirement outcomes.
Required evidence is preserved and the completed standalone cache is removed.
Runtime0.3 publication, tag/package VCS and checksum are verified in the PRD;
the release's caller matrices do not replace this branch's qualification.
This bounded slice merged through PR432/7882c8d3 after three scoped reviews,
all 28 Linux owners and all eight exact-head hosted checks passed. Reviewed,
actual CI and merged trees match. The PRD records actual fuzz/artifact and Miri
scope. Its archived merged worktree was removed with three other obsolete
trees after exact preservation and fresh idle-shell/job/liveness checks. Later R18 cuts/baselines/reconnect,
AUTH1/NET1 and example error/cleanup distillation remain open; dependency edges
and step order are unchanged. Coordinate before the next main advance.

R18's [pending Node binding](../prds/static-remote-actors.md#pending-node-binding--delivery-2026-11-16)
test slice merged through PR430/ae2d36cf after all28 local Nix gates, all28
Linux owners, all eight hosted checks and the scoped reviews passed. Reviewed,
actual CI and merged trees match. The two public Node tests distinguish
cancellation of a borrowed wait from surrender of the complete run operation
while retaining Node. Three intended defects fail their outcome assertions in
both profiles; original production source is restored. Workspace release passes
1024 cases and remote profiles553 each; existing parent-owned child registrations
retain their documented scope. Current fuzz artifact counts match their recorded
outcomes, within the owning record's compiler/source limits. The clean merged
worktree and branch are removed. Production/API/dependencies are unchanged.
Full whole-Node resource coverage and R18's later cuts, resource baselines and reconnect,
AUTH1/NET1 and final example distillation remain open. Existing dependency edges
are unchanged; R18 remains active.

R18's [export resource retirement](../prds/static-remote-actors.md#export-resource-retirement-delivery--2026-11-15)
test slice merged through PR427/274c5e71 after all 28 native Nix gates, all eight
hosted checks and three scoped code audits passed. Reviewed, actual CI and
merged trees match; the clean worktree and local/remote branches are removed.
The tests couple pending-provider surrender and exact original custody with
release of the actual query allocation, plus a completed-provider control.
Production/API/dependencies are unchanged. Paired leak and occupied-port
controls, minimum-compiler and bounded-fuzz scopes remain in the owning record;
the original discarded startup refusal remains unattributed. Full R18's
startup/drop/rollback/task-baseline/reconnect matrix, AUTH1/NET1 and final
example distillation remain open.

R18's [public withdrawal slice](../prds/static-remote-actors.md#public-export-withdrawal-delivery--2026-11-15)
merged through PR425/d41c3739 after all eight checks and final independent
reviews passed. Reviewed, actual CI and merged trees match; the clean worktree
and branch are removed. Linux qualifies all28 Bombay Nix owners, remote549 per
profile and workspace1020 with six parent-owned child registrations. Exact
minimum-compiler, bounded schedule/fuzz and source scopes remain in the owning
record, including the unexplained one-file Observe ops retention difference.
The public capability adds no nominal type. Complete R18/AUTH1/NET1 and example
distillation remain open. PR381 was independently held at that checkpoint;
its later merge is recorded in the linked PRD. Neither historical
watchdog cause is established by these successful runs or Communication0.1.7's
publication. This delivered tree retains its qualified0.1.6 lock.

R18's [withdrawal-isolation experiment](../prds/static-remote-actors.md#export-withdrawal-isolation--prerequisites-and-change-record-2026-11-14)
has fresh prerequisites and local debug/optimized healthy, shared-close and
undeclaration-omission evidence with exact restoration. Branch4489f1af,
integrated with main2e328cd4, passes all28 native Nix checks and1011 workspace
Nextest cases; source epochs and minimum-compiler scope remain explicit in the
owning record. Independent withdrawal remains distinct from actor retirement/
cache lifetime. No production/API change; public Node authority, resource
baselines and complete R18 remain open. PR422 merged as `63c50988` after all
eight hosted checks and final independent reviews passed. Qualified and delivered
trees match; the clean merged worktree is removed. The owning record preserves
actual Linux execution, minimum-compiler limits and skipped Miri separately.

Published Behavior/Actors0.30 qualification merged through PR413/814c96d1
after all six checks and independent reviews passed. The
[owning record](../prds/static-remote-actors.md#delivery-of-behavior-qualification--2026-11-11)
preserves the paired registry adoption, three locks, local custody falsifiers,
actual Linux runtime/minimum compiler/campaign scopes, matching delivery tree
and normal worktree removal. R24's
[bounded campaign delivery](../prds/network-schedule.md#delivery-of-the-bounded-campaign--2026-11-12)
is now PR414/f09303c8 after passing routine/manual CI, independent reviews,
matching delivery trees and normal worktree removal. Finite/generated orders,
persisted and literal replay, independent falsifiers, Nix seed inclusion and
the empty-filter guard retain their scoped evidence. Broader Query/Client fault schedules,
arbitrary overlap, crash/restart and complete R24 retain their own open gates.
The [fixed public Client overlap delivery](../prds/network-schedule.md#delivery-of-the-fixed-public-client-overlap--2026-11-13)
is PR416/b3833e50 after all eight checks and independent reviews pass. Both
overlap tests execute in four current Linux cohorts; delivered and qualified
trees match. Complete evidence is sealed and the clean worktree is removed.
Earlier omission/restoration controls retain their exact source limits.
This fixed witness does not close complete R24/R07, AUTH1 or NET1.
The [bounded public Client campaign](../prds/network-schedule.md#delivery-of-the-public-client-campaign--2026-11-13)
is now PR420/6ee3e676 after all eight checks and final reviews pass. Its32-word
suite, generated/shrunk words, standard saved cases, falsifiers and restorations
retain their source scopes. Current routine and long-manual evidence is sealed;
qualified/delivered trees match and the merged worktree is removed. One Nix
diagnostic is Cargo-split with original fragments retained; the earlier native
close failure remains unexplained. Broader fault/restart, resource/security,
example simplification and complete R24/R07/AUTH1/NET1 remain open.

The [native access/grant crossing](../prds/remote-access.md#delivery-of-the-access-crossing--2026-11-11)
merged through PR412 after all six checks and independent reviews passed.
Four actual TLS Router/Counter cases pass in both profiles with independent
effect oracles, exact policy omissions and restored controls. Gateway
provenance and other R07/AUTH1/NET1 obligations remain open.

The [R01 protocol record](../prds/remote-protocols.md) assembles the separate-
program Counter, complete Actions, unrelated local protocol and actual static
denials. PR410 delivers the literal R01 witness after all six checks,
independent reviews and actual retained minimum-remote execution pass.
This closes literal R01, not its entire mapped inventory families, AUTH1,
NET1 or the other incomplete remote rows.

The narrow Loom correction408, obsolete transport retirement407 and ordinary
minimum-compiler gate409 have
merged after all six checks and independent reviews passed. Actual commits,
matching delivered trees, CI/artifacts and worktree cleanup are recorded in
the [remote PRD](../prds/static-remote-actors.md#current-delivery--2026-11-11).
The [fixed incoming schedule](../prds/network-schedule.md#delivery-of-the-fixed-schedule--2026-11-11)
merged through PR411 after all six checks and independent reviews passed.
Independent network campaigns, replay beyond the bounded incoming campaign,
restart and full R24 remain open.

Updated: 2026-11-14 UTC. This delivery snapshot uses main `011e7ad0`. The
original remote PRD goal is resumed with the user's approved choices, parallel
work and removed implementation budgets. The scoped legacy transport-research retirement is
delivered; its conservation map and exact deletion scope live in the
[remote PRD](../prds/static-remote-actors.md#resumed-delivery--2026-11-11).
The runtime, separate-program Counter, R09 recovery and PR405/406 witnesses
are delivered. R01/R10/R17 retain complete scoped semantic records; full remote
acceptance, AUTH1/NET1, simulation, diagnostics and final distillation remain open.

The [original request byte witness](../prds/request-bytes.md) merged through
PR406 as `937fecc3` after all six checks and fresh independent reviews passed.
Real native protected bytes/proof and Ledger processing pass; normalization
and proof forwarding fail their separate intended post-cleanup oracles in
both profiles, followed by exact restoration and paired healthy controls.
Final owning50-case suites, formatting and strict Clippy pass. Production/API0;
reviewed, tested and merged trees match. Cancellation stays historical without borrowed-wait
equivalence or full R13/R02/remote closure; controller retirement is separate.

The [cold command ownership witness](../prds/cold-overlap.md) merged through
PR405 as `e6d43a63`. Two current public Nodes receive
one overlapping command; real receptions and independent post-cleanup counts
prove that only the statically assigned Counter executes it. Source
proposal and independent review pass; healthy and restored debug/optimized
leaves pass, and the deliberate grant omission fails only unselected User1
versus0 after cleanup in both profiles. Final owning49-case suites, formatting
and strict Clippy pass. All six submitted-head checks and fresh independent
reviews pass; reviewed, tested and merged trees match. Full R22 remains open.

The [request recovery regression](../prds/request-recovery.md) merged through
PR404 as `9f542c18`. Original debug and optimized runs
each pass the matched limit2 control and fail limit1 only at the final local
Read0 versus required1, after complete cleanup. Invalid traffic therefore
exhausts the same live Export's lifetime custody and blocks a later genuinely
valid increment. The original paired failure remains frozen. The reviewed
explicit Retain/Discharge policy now passes five recovery/key controls,13
original refusal controls and one Node destructor-panic control in each build
profile. Private live-custody also passes both. All five source cuts reproduce
their intended post-cleanup failures in both profiles; healthy source is
restored. Final shared workspace tests pass in both profiles, with strict
Clippy and formatting. All six submitted-head checks passed before actual merge.
Cache/delegation/full R09 and the complete remote PRD remain open.

The [observation disposal regression](../prds/observation-disposal.md) is merged
through PR403/50e0de42 after all six exact-head checks passed.
Original-source debug and optimized runs reproduce repeated destruction after
a destructor panic. The minimal repair passes the exact regression,427 owning
library cases in each profile, formatting, strict Clippy,28 Loom cases, four
Miri seeds and all four1024-run Observe fuzz targets. Two-pass independent
minimization passes; actual tested/submitted/reviewed merge and delivered trees
match. CI's conditional Miri was skipped; local Miri remains separate. Keyed
Observe retains its existing capability contract; production+20/-18/net2,
tests+51/-0, public types+0/-0.

An earlier delivery checkpoint at main937fecc3 includes PR397=9ea5defe,398=e50f6e1c,
399=8a7201b6,400=a1b470f8,401=422a0e6f,402=af59674c,403=50e0de42,
404=9f542c18,405=e6d43a63 and406=937fecc3. Each passed
all six exact-head checks, independent readiness and normal protected merge;
submitted, CI-tested and actual merge trees match.
These scoped deliveries do not close the remote PRD. Three frozen-baseline
body scans and all three full32-body current-source reviews are sealed; final
gates and their separate audit findings remain open.

### Inherited qualification and delivery checkpoints

The following checkpoints preserve their stated source and delivery epochs;
their pending-PR descriptions are historical where superseded above.

R20's listening-client regression is locally qualified on securityea0f5e70:
426 library cases pass in each profile, along with formatting, strict workspace/
all-target/all-feature Clippy and all14 selected input hashes. The same public
Counter refuses the foreign client and serves valid Read0 then fresh-Session
Read1, with complete cleanup. Actual listening-only mTLS inversions on6f0497
fail only the final foreign-Session oracle after all controls; production is
restored exactly. One concrete Node wait box suffices; production/public API0.
Required new-head CI/review/main delivery and the other R20 clauses remain open.
The inherited PRs retain their separate exact-head delivery gates.

PR401's proposed public held-reply integration inherits immutable400/cfd72a95,
including397/a84c0dbf,398/1e70671d and399/404acb36 on actual main321.
Deliver397→398→399→400 before401, solely temporary source/delivery ordering;
none is a new semantic prerequisite or additional public-pressure evidence.
Those four drafts are not claimed merged. Actual394=b45 and396=321 remain
delivered after six successful checks and matching verified/tested/merge trees.

Publica205/parent6e7/lost-replyf41 remain the only new software in this stage.
All inherited source, R10/R17 records, normative rows, nativee78/workflow471,
limits810, UI/Stop, locks and production stay exact. The candidate has three
Python files after the two inherited selected retirements; their delivery
remains pending. Production/API0; no new runtime or application mechanism.

The original local result below keeps its079/main321 source scope, separate
from e660/eb8 negatives. New integrated-head CI/review and normal main delivery
remain required. Public/private pressure, support and maintenance scopes stay
independent; NET-14, exits/scenario mapping and full R23/remote remain open.

### Original public pressure qualification

Public held-reply pressure is locally qualified on actual main32145c3f.
Current shared sourcea20580e4 passes its focused parent and complete eleven-
outer-test package in both profiles; four named subprocess registrations are
exercised by their parents. Formatting, strict workspace/all-target/all-feature
Clippy and all six retained input checks pass. The earlier e660 native-send
omission fails its intended reply vector after cleanup in both profiles;
production is restored exactly. Its later unreached assertions receive no
negative credit. Mechanical shared imports preserve the tested operations.

This five-path stage adds verification+1014/-6/net1008, production/API0.
The two-pass final review4eeebbaa accepts local outcomes and containment.
New-head CI/review/main delivery, private399's separate permit boundary,
NET-14 mailbox Full, exit/scenario mapping and full R23 remain open.

PR400's unused fairness Python reproducer retirement now inherits immutable
PR399/404acb361a2c24ffcde946c51fea19e7f330fe07, including PR398/1e70671d,
PR397/a84c0dbf and actual delivered main321. Deliver397, then398, then399,
before this stacked400. This is temporary overlapping-source delivery order,
not a new semantic dependency between fairness, R17 or request capacity.
No pending prerequisite is described as merged. Fresh exact-head CI,
independent conservation review and normal main delivery remain required.

The unused144-line fairness reproducer is deleted locally; its13 owning
library cases and one public actor case pass in both profiles on the stated
unchanged owners. Production/API0; verification0/-144; three existing paths
for this retirement alone. The event-fairness PRD preserves the complete
qualified history, independent reviews and archive2185580. Actual425-case
library execution remains on3e1a5ab7; the separate public one-case/profile
execution and277 input scope are unchanged. Source equivalence is not a fresh
execution on this combined head. Old ten-plus-two inversions remain historical.
This maintenance slice does not reopen merged FAIR1 or close PERF-07/remote
acceptance and introduces no replacement runner or gate change.

Actual main321 contains five Python files. Immutable399/404acb contains four
after the protected-counter controller retirement. This combined candidate
contains three: docs/prds/static-remote-actors/transport-custody/verify_transport_custody.py,
tools/diagnostics.py and tools/diagnostics_test.py. These counts are source
inventories, not claims that either pending retirement is delivered.

The earlier fairness/provider-main checkpoint also retains PR394's actual
required Nix job120714234734, completed01:24:23Z with the full flake and
Driver/Observe fuzz. Independent readiness273236ab checked server rules and
local reviews; actual mainb45 followed the normal protected merge. Its exact
head/tree/delivery record remains in the inherited provider records below.

### Inherited remote delivery and qualification records at399/404acb

PR399's private held-native-request test remains locally qualified on exact
limits810 and unchanged production45282. Its proposed integration inherits
immutable398/1e70671d, including397/a84c0dbf and actual delivered main321.
Deliver397, then398, before this stacked399; this is temporary source delivery
ordering, not a new semantic PRD dependency or additional capacity witness.
Those two prerequisite deliveries are not claimed merged. Fresh exact-head
CI, conservation review and normal main delivery remain required for each.

Actual394=b45 and396=321 are delivered after six successful checks and matching
verified/tested/delivered source trees. Complete provider/R10, Stop, native
shell-correction and R17 histories are retained. R10 and R17 keep their distinct
populated records; full R23/remote acceptance stays open. PR399 selects only
the existing limits test and its two records, production/API0. Inherited
nativee78/workflow471, main UI/Stop/acceptance, locks and production stay exact.

### Original held-request qualification and pre-edit checkpoints

The held-native-request capacity test is locally qualified: the intended
early-permit source cut fails its saved Get oracle after cleanup in both
profiles, exact production restoration is verified, and final limits3/3 plus
full library425/425 pass. Formatting and strict all-target/all-feature Clippy
pass. The retained change is tests+489/-4/net485, production/API0, three
existing paths. Required CI, reviewed main delivery and the public two-process
pressure/cancellation/exit/scenario acceptance remain open. Full R23 is active.

### Held-request pre-edit checkpoint

The private held-native-request capacity regression is selected before the
larger public R23 pressure application. It directly polls the same B request
while A's actual native Query is held; saved Get phase distinguishes permit
waiting from waiting on B's own reply. Expected test-only+279/-4 beforefmt,
production/API0, three existing paths including records. The intended inverse
releases A's permit before native reply EOF; all cleanup must precede its
saved-phase failure. Corrected source review preserves B protection facts and
manual poll/resume wording. Execution, final checks and main delivery remain
pending; public two-program pressure and full R23 stay open.

PR395 delivered the patched locks as36b5c1f and PR393 delivered child Python
retirement as277e6dfe after all six checks passed on their exact heads;
verified/merge trees match. This stage starts from that actual main277e6dfe
and patched root lock83f01ca3. The earlier advisory checkpoint below is
historical. Other remote acceptance and pending PR deliveries stay separate.

R17's literal support witness is locally satisfied for the
[recorded fixed TLS profile](../prds/static-remote-actors/acceptance.md#current-r17-support-record--fixed-tls-profile-2026-10-24).
This is existing patched-lock main277 evidence: public two-program Peer,
native RouterClient, mapped alternatives and typed absent-configuration/native
startup refusals retain their distinct scopes. R10's populated record and
every other row retain their independent states. Broader ZEN-04 certification,
R21, remaining R23 and full remote acceptance remain open.

This proposal reconciles PR398's existing R17 record with immutable PR397
integration `a84c0dbf624be09c1740361b24be75416a2ddafa`, based on delivered
main `32145c3f09986da75c6cf332080d81813764fb8e`. PR397 is delivered first only
to order the overlapping documentation updates; its native-controller change
is not an R17 semantic prerequisite or additional R17 evidence. Neither
proposal is described here as merged. Required exact-head CI, independent
review and normal main delivery remain separate.

PR394 normally merged asb45c756625b8b3d1a25ca37f507344b9a76559e4 at
2026-10-24T01:31:45Z after all six checks passed on exacted72df92; verified,
tested and delivered trees match20b77b9122f8ec36daa2e8b4e20472d134f12523.
PR396 normally merged as32145c3f09986da75c6cf332080d81813764fb8e at01:51:48Z
after all six checks passed on exact881e606f; submitted, tested and delivered
trees matchc40dc2697578f4529a9a6474b0e093896c186578. Provider/R10 and denied-Stop
delivery retain their distinct scopes; full remote/R23 acceptance remains open.

The proposed PR397 integration uses actual main321. It conserves both complete
provider/Stop and native shell-correction histories, all delivered software,
patched locks and UI fixtures. Nativee78fb162 and corrected workflow471698cd
remain its only selected software changes, plus deletion of the protected
152-line Python controller. Production/API0; five existing paths including
the two records. Actual main321 has five Python files; this candidate leaves
four. Independent fairness retirement is not counted as delivered.

Actual48d5f798 has five successful checks with Nix still running at the last
bounded readback. Its integrated successor requires fresh exact-head CI,
independent conservation review and normal main delivery. No passing result
is transferred between source heads. The dated checkpoints below retain
their original source/CI scope; old PR394/396 pending language is historical.

### Earlier native local qualification and CI checkpoints

The scoped PR397 shell correction now passes actual fresh Nix entry in both
profiles, preserving every artifact and native execution guard. Each profile
completes32 configurations/80 invocations/80 native passes and2/2/1 follow-up
cases; all source/certificate/binary/matrix checksums and actual optimization
metadata pass. Replaying the original downloaded CI JSON still refuses5.
The correction changes only workflow shell composition and these records;
fresh exact-head CI and normal reviewed main delivery remain required.

PR397 head67978dc6 has a newly proved CI blocker: the Nix welcome banner enters
Cargo JSON, and strict jq rejects the debug artifact before protected native
execution. Both native steps fail; only the debug raw cause is acquired.
The feature PRD records a scoped whole-step pinned-shell correction. Preserve
all artifact/native guards and require fresh exact-head CI before delivery.
Prior local extracted-step qualification did not exercise this shell boundary.

Protected native transport retirement is active on actual main277e6dfe.
The pre-edit record in the remote PRD selects the existing isolated Cargo owner
for all32 native configurations and80 OS roles/profile, preserving the original
native source. Outside debug/optimized controls, three intended controller
inversions, exact restoration and actual artifact/source selection pass their
stated gates. Three unchanged native commands retain exact name/summary guards;
actual zero/extra selections refuse in both profiles. The retained tests are
+607/-152, workflow+74/-63, production/API0, five paths including records.
CI/main delivery and the other four Python files remain open. The retained
full native target now passes69/0/1/0 per
profile, strict selected-target Clippy and formatting pass, and the complete
protected workflow step passes in both profiles with actual Cargo optimization
and source/certificate/binary/log readbacks. The temporary duplicate-debug
qualification error was rejected and corrected before optimized credit.
This migration closes no full remote acceptance row.

Final independent retained-source review6a3528fb finds no scoped veto.
Archive3698d6ef preserves source/raw results/reviews; independent extracted
checks and base-plus-patch reconstruction pass. Required submitted-head CI and
normal reviewed main merge remain pending.

### Historical advisory and child integration checkpoints

Earlier prerequisite: required Deny jobs on PR393/a84ec103 and PR394/19c6c4ea
reject Tokio1.53.1 under RUSTSEC-2026-0386. The focused patch stage selects
upstream-patched1.53.3 in the root and isolated transport locks and changes
the isolated exact pin at its owner. No advisory exception, runtime/API change
or full remote acceptance is claimed. Its compatibility checks, independent
review and fresh required CI/main delivery remain open; previous green heads
do not qualify these current PR heads.

The child-retirement branch now integrates pushed Tokio fixbe200b25. Independent
review216925c9 confirms the fresh21-command native run on former head a84ec103
and lockaf4406db, including both intended native failures and exact restored
passes. That result remains scoped to the former lock. The integrated root
lock is83f01ca3 with Tokio1.53.3; fresh compatibility/native execution and
submitted-head CI must qualify it before PR393 delivery. No earlier green
check or original Nix receipt is transferred to this lock epoch.

### Earlier provider and denied-Stop integration checkpoint

Denied-Stop follow-up integrates actual main277e6dfe and provider headed72df92.
Its test source8f7427dd is unchanged: both real-program controls pass D/R,
the intended proof inverse fails the actual child verification oracle after
cleanup, the restored package passes ten outer tests/profile and final lint,
formatting and independent reviews pass. Production/API delta0; verification
+469/-1. Focused CI/main delivery, pressure, exit/scenario mapping and full R23
remain pending. Both complete provider/child and Stop records are conserved.

PR395 merged patched Tokio as36b5c1f9 at2026-10-23T23:26:42Z after six green
checks on be200b25; verified/merge trees match7f8c9218. PR393 merged child
Python retirement as277e6dfe at23:44:22Z after six green checks on90ecb176;
verified/merge trees match3e062d6a. Its actual patched-lock Nix gate runs all21
commands; independent raw-job review79e171a1 retains the evidence. The clean,
pushed task worktree is safely archived and removed. Five Python files remain.

Actual main277e6dfe is now integrated into the provider/R10 follow-up. Only
PRD/status records conflicted; qualified UI/runtime sources and patched locks
are unchanged. Earlier e68d521f's six-green CI remains historical. Fresh
submitted-head checks/review and normal PR394 merge remain required.

Latest user direction removes all implementation budgets and preapproves their
expansion: “there is no budget.” Do not request line/path/type/verification
budget approval again. Historical numbers below retain their source scope;
ownership, minimization, observable checks, CI/review and main delivery still
govern completion. The complete remote PRD remains active.

### Earlier application and feature checkpoints

PR392 merged the finite-test application at2026-10-23T19:21:29Z as632bf184,
after all six checks passed on95c1105a; verified and merge trees match.
Actual main is integrated into this provider-interface/R10 evidence follow-up.
Its own required CI/main delivery remains open.

[PR389](https://github.com/devrandom-labs/bombay/pull/389) merged coverage Python
retirement at2026-10-22T23:56:24Z as427329dff5660fdf29ae38b2998f4148285e5dfc.
All six checks pass on dc988108; its tree equals the merge tree. This delivers
only the existing coverage reducer replacement. Six Python files and inline
workflow blocks remain. PR390 merged its named-child prerequisite at
2026-10-23T00:49:10Z as a88dbe83 after all six checks passed on79d49080;
required Nix completed00:44:25Z and the verified/merge trees match. Actual main
a88dbe83 is fetched and integrated into route PR391. Diagnostic Python and its
current+MSRV matrix remain open.

The initial-route follow-up is locally verified by four native controls in both
profiles, three intended owning-source falsifiers and exact restorations. Its
public Counter Increment/Read/Stop comparison also passes both profiles; a real
wrong-value cut fails its intended native oracle and restores cleanly. Public
consumers/guides and strict lint are reconciled. The retained remote matrix
passes505 tests/profile; formatting and rustdoc pass. PR391 merged at
2026-10-23T07:51:23Z asfcaf7430 after all six checks passed on e32fa62a;
verified and merge trees match. Actual main is integrated into PR392. The ordinary
finite-test application in `examples/remote-counter` now runs in two OS processes:
success, provider refusal, wrong-proof handling and processing-before-publication
loss pass both profiles. Full workspace debug/optimized tests and strict lint
pass. The smaller private directory owner passes all eight application cases in
both profiles under the previously failing long parent. The dedicated
aarch64-darwin Nix check passes; application submitted-head CI and delivery are
recorded above.
Its first required Nix CI run hit the two-hour job guard during optimized
workspace compilation. The existing guard is raised to three hours with the
same complete commands and required checks, which now all pass on95c1105a.
The complete pressure/denied-stop/scenario matrix remains open;
the PRD retains the precise remaining acceptance clauses.

The complete selected R10 witness is locally satisfied by explicit finite-test
selection, early production refusal, the genuine Test journey, its intended
guard inverse/restoration and both deterministic provider implementations.
The [complete evidence](../prds/static-remote-actors/acceptance.md#r10--explicit-test-identity-and-production-refusal-2026-10-23)
records distinct source/lock epochs and both source/evidence reviews. All other
full rows remain open; this follow-up's required CI/delivery, Selo and broader release
obligations are separate. No completion percentage is inferred.

PR387 merged2026-10-22T10:33:49Z as3625efe86f8613e13b3a3bc6cf180dc5de57edc7,
with all six required checks passing on e1eab601. Its source tree is identical
to that verified head. Repository-owner merge and independent local reviews are
recorded; no GitHub review submission is recorded. Main is integrated and the
outgoing Client is now delivered through PR388. This is delivery of
the scoped cold Export/resource implementation, not full remote acceptance.

The public Client slice is committed as f863b7cd and carries actual
outbound requests through the existing Node lifecycle. Its named count inputs
and distinct-count verification are committed as66fa106a, followed by current
guidance in fa6717f3. [PR388](https://github.com/devrandom-labs/bombay/pull/388)
merged2026-10-22T21:05:52Z as8557f0d80bae833e2484988749aed4d29d53842c,
with all six checks passing on exact8157bba1. The merge tree equals that
verified head; main is fetched and integrated into the coverage retirement
branch. Independent source/results reviews are recorded; no GitHub approval
submission is claimed. An external public read
passes, and the three public
Ready/disposal provider cases pass in both profiles while preserving acquired
results and exact panic causes. Native response handoff and bounded outer
diagnostics pass; the early-release inverse fails as intended in both profiles.
Repository-native tests replace the temporary mounts. A deterministic capacity
wake rejects the acquired-prefix selection race in both profiles, after all
original-message and cleanup checks. The two-site repair passes418 library and
43 external tests in both profiles. Final source passes498 tests across12
remote targets in EACH profile, with no failures, ignored or filtered cases;
strict workspace/all-feature/all-target lint, formatting and remote rustdoc
pass. Audit2 identifies current onboarding/EOF guidance and gate/Python
retirement obligations; onboarding/EOF guidance is now reconciled, while audit3
and distillation remain open. Remaining work includes the ordinary application's
pressure/denied-stop scenarios and full acceptance matrices. No full R01–R25/AUTH1/NET1 row is
closed here; the remaining slices still require their own review, CI and merge.

Named ClientLimits and its distinct P1/N2/R3, P1/N4/R2 controls now qualify
the full selected remote matrix501/501 in each profile,12 targets/no skips or
filters. Required-field E0063 is compiler-produced and paired with a compiling
complete product. All three individual count substitutions now fail ONLY
their intended post-cleanup count oracles in BOTH profiles; exact healthy
restoration and fresh four-case Client controls pass in each profile. Final
strict workspace/all-feature/all-target lint, fmt and remote rustdoc pass.
Current guidance is reconciled and passes8 affected compiler tests plus final
strict lint, fmt and rustdoc. PR388's Nix, native TLS debug/optimized, Deny and
both CodeQL checks passed before its merge. No full
resource/security or remote-counter row closes from these count controls.

PR387's TLS advisory correction d9a5a092 selects rustls-webpki0.103.16 and
webpki-roots1.0.10 in both existing locks, with fresh Deny CI passing. Four real
TLS request cases and three isolated native custody cases pass in each profile.
All required CI checks pass on that exact earlier pushed head. The subsequent
outbound implementation is delivered separately in PR388; this dependency
correction closes no full remote acceptance row.

The merged resource correction rejects oversized borrowed payload/proof lengths
before materializing either. Separate payload/proof copy inversions each fail
only their intended largest-allocation oracle in debug and optimized execution;
the other two cases pass. The independent measurement control also rejects
recording an old realloc size as the new request. All healthy owners are restored;
final whole-library debug/optimized each pass416/416, with strict workspace
all-feature/all-target lint and formatting passing. All exact-head required CI
checks pass for this resource correction, now merged through PR387.
These narrow results do not close aggregate resource, missing-proof, outbound
or full remote acceptance requirements.

### Earlier expiry, binding and approval checkpoints

The following source epochs and numerical approvals are historical; the current
unbounded execution and PR388 delivery are described above.

Earlier remote expiry comparison: committed d4d69e63 proves two first-attempt
permission-expiry defects in both profiles. The committed0852abcd borrowed native
call retains constructed originals and lets Query acquire final permission.
Complete library runs pass406/406 in both profiles after fixing the
fixture's IPv4-listener/IPv6-localhost mismatch. All original ingress oracles
execute without changing limits or certificate verification. Production Clippy
passes. The final restored library includes three new private controls and
passes409/409 in both profiles; five intended source inversions reject their
faults in both profiles and every production owner is restored.
Two receiving targets pass43 tests in both profiles plus strict target lint.
Scoped public application clients39 and Node outcomes5 pass both profiles.
Following explicit approval, the superseded refusal/pressure modules and parent
registrations are removed. Canonical39+5 pass both profiles without exclusions;
the redundant temporary harness is removed after all21 shared control names
match both passing canonical inventories. All-feature/all-target strict Clippy
and formatting now pass. Required Nix/CI/review and main delivery remain open.
The corrected native-ingress privacy denial has positive/counterexample/exact-
restoration evidence and local strict checks; both required remote profiles now
select that target. This scoped Config/Query denial is not full privacy or Nix
acceptance. The explicit path grant is now260; other budgets remain unchanged.
Current result-preservation blocker: the original Node binder loses Ready Err
if producer disposal panics, confirmed by intended final public-extraction
failures in both profiles after cleanup. The17-net-line body/documentation
repair preserves Ready Err with supplied Work and Ready Ok with genuine
absence. Both original-code replays reject only their intended final extraction;
the final restored library passes412/412 debug/optimized plus strict lint/fmt.
No remote acceptance
row closes from this scoped result. Full Nix continues on the preceding source.
Separate minimization removes the two unproduced ExportError variants;
live NodeExecutionRefusal::SessionClosed still retains original Work. Existing
native-refusal, closed-Node and privacy controls pass both profiles, plus strict
lint/docs/fmt. Production is now2615; two public enum variants are removed,
with no new type, test or path. This is not full remote acceptance or delivery.
The user explicitly approved2700 conservative production lines
from the same e3 baseline and255 changed paths on2026-10-21. Before this repair,
production totals2606; its body and documentation currently add17net.
Journal reconciliation proves the earlier6500 verification
allowance exceeded; the user explicitly approved12000 total from the same
checkpoint, carrying all costs. Subsequent explicit approvals raise paths to257
for parent retirement and the reviewed wire-fixture lint correction; five public
types remains the limit. Earlier
ingress diagnostics/failures remain separate from the fixed passing source.
Full R01–R25/AUTH1/NET1, distillation, required CI/review and
main delivery remain open; the [feature record](../prds/static-remote-actors.md#first-attempt-expiry--owning-representation-and-repair-plan)
retains actual outcomes, rejected comparisons, native consumers and budgets.

Current identity prerequisite: Node runtime text and checked actor addresses
project their existing owners through two methods, with no new public type or
state. Owning389 tests and public clients22 pass in both profiles, including
actual child address origins and intended source inversions. Strict lint,
formatting and no-default checking pass. This is locally verified prerequisite
work; full service/privacy, CI/review and main delivery remain open. The
[identity record](../prds/static-remote-actors.md#runtime-and-actor-identity--local-verification-and-minimization)
retains the exact scopes, costs and remaining gates.

Earlier application planning checkpoint, before PR392: the separate remote-counter application through the
existing Node-owned Client and Export. The actual external two-Application read
trace now exercises that SDK-free public path, including pure actor Actions.
Advanced native requester tests remain scoped mechanism consumers. Trusted
cross-process test-identity provisioning, the full Increment/Read/Stop journey
and security/resource/fault acceptance still need their actual witnesses.
All full rows remained open at that checkpoint; current acceptance is recorded above.

Earlier cold-path preparation checkpoint (2026-10-17):
The bounded ownership comparison passes4/0 in both profiles, its intended
whole-cell failures and corrected clone denials, with two reviews. Six draft
extractions now explicitly refuse outstanding loans; all eight drafts
(4268 lines) remain unmounted and no cold service build/runtime is credited.
The [complete change and size checkpoint](../prds/static-remote-actors.md#cold-service--complete-next-change-and-size-checkpoint)
forecasts950 net production lines over known retained1947, exceeding the
earlier2500 ceiling. The user explicitly approved the bounded1000-net-line,
five-type, forty-path,4000-verification-line stage on2026-10-17. The [duplicate source audit](../prds/static-remote-actors.md#duplicate-progress--current-source-coverage-limit)
also requires a causal canonical-inspection witness before protector release;
queueing duplicate queries alone does not prove that progress. Earlier7509
missing-contract checks and their scoped reviewb8c7880d remain historical
evidence, before the identity prerequisite.

The source covers original sibling facts through separate producer disposal,
borrowed waits, duplicate/foreign startup targets, actual current guard construction,
row/factory quota and distinct native factory/poll/disposal payloads. Total retained
request custody is now explicitly selected instead of the old distinct-entry count.
The rejected third-query permit check races native destructor completion; owning
permit discharge and permission through admission/publication/revocation remain
open. Exact source gates, limits and cumulative charges are in the
[remote PRD](../prds/static-remote-actors.md#concurrent-node-consumer--final-source-and-verification-record).

Earlier private verifier acquisition608c2326 remains locally verified with12 net
production lines and no public type. Its original-result, poll/disposal and intended
inversion controls, public verification,22 clients and strict checks retain their
scoped evidence. Private asynchronous startup3b77de09 and its recovery archivec17
remain separate prerequisites. Current5c5910ec selected lock/13 archives/18 manifests
remain unchanged. Full cold service, SDK privacy and all R01–R25/AUTH1/NET1,
distillation, required CI/review and normal main delivery remain open.

Earlier integration: user-requested main49cc8971 (PR385) selected
Behavior/Actors0.26.0 and the complete Application/Work outcomes. Superseded
0.25 remote-entry research is retired; historical evidence below retains
its original source scope. Full service, SDK privacy and all full remote rows
remain open. This main-history integration changes no Rust source; full-service
consumer verification is still required.

The superseded0.25 connection-entry prototype has been removed from active
source, including its unused runtime and public configuration types. Distinct
qualified laws remain in archived source/evidence and require current-owner
witnesses before shipping credit. Replay research with a concrete `Native` value
is parked outside active source; Export retains the existing fixed-client
prerequisite.

The current input-privacy stage attaches the four selected Network input types
to the existing Node opener, with no alternate connection runtime. Focused
Counter startup/work/retirement tests pass debug and optimized; a concrete native
Config is now denied. Native lowering, credential diagnostics, original-input
custody and migrated callers pass their focused controls and intended source
inversions. Default workspace tests and strict all-feature lint pass. Full-feature
execution passes847 tests and7 doctests, failing only the kept Query privacy
target. Export Query/Session exposure and full service/privacy
acceptance remain open. PR382's test-only startup compatibility repair merged
after all six CI checks and final independent review; it closes no full remote row.

The input stage is committed/pushed asc1eed5e with immutable evidence; the broad
results above describe that checkpoint. The following family-composition checkpoint1cd40a9
reuses the existing family invocation and complete receiving through the same
Node path. Its real nonempty-family witness and50-case original-Work consumer
cohorts pass both profiles; the deliberate report-loss check and exact restored
controls are qualified. Default workspace passes773/0/2 tests plus7/0/3 doctests;
all-feature workspace passes848 tests and7 doctests, failing only the kept Query
privacy target. Strict lint and formatting pass. The full isolated native fixture
passes68/0/1 per profile; the controlled subprocess remains ignored. Two pure
assertion spelling changes receive independent review and focused reruns in both
profiles. It adds no public type or
second runtime. The remote PRD records the pre-edit comparison, exact output
changes, extra allocation and source budget.

The separate declaration diagnostic correction has fresh owner verification and
an actual pre-edit debug/optimized regression. It preserves the original cause
while bounding outer Display/Debug. Healthy focused and all21 Application-client
controls pass in both profiles; strict lint and formatting pass. Service ownership
and Query privacy remain open. The focused diagnostic correction merged through
PR384 asf25e4a0c after all six CI checks and independent source/local/native/
required-log reviews passed. That delivery closes no full remote row.

The test-only invocation-attachment comparison passes both controls in debug
and optimized builds using existing invocation and independent receiving owners.
The rejected asynchronous wrapper fails at the intended Ready-result check in
both profiles; this is comparison evidence, not a defect found in main. No
public service API is selected. Production and public types are unchanged;
actual service lifecycle, privacy and all full remote gates stay open.

Fresh full-service comparisons identify the shared mixed-operation replay row
and genuine absent-Work attachment as open ownership edges. Separately scoped
private native proofs cover handshake pressure, handoff cancellation and the
selected accepted-queue count/recovery law in both approved layouts. Earlier
owning proofs retain their source epochs. SDK PR13 merged as456cf3b8 after
required Linux CI passed71 tests with two existing ignored tests in both
profiles, strict lint, Rust1.88, Miri and archive checks. Its sealed source and
merge evidence are recorded in the remote PRD. Publication and Bombay adoption
remain open. Target-specific declaration keys now pass scoped local static,
native and intended-defect controls; the final remote-library runs pass371
in both profiles with strict all-target lint and formatting. These keys retain
cross-target static denial while removing reply-endpoint identity. Full mixed
operation storage and service lifetime remain open, alongside whole byte/backing/
task limits, universal close, expiry/error discharge, arbitrary drain and privacy.
No production service API or narrowed acceptance is selected.

Updated: 2026-10-17 UTC. This is the implementation index for the
[requirements inventory](README.md). Each selected feature has its specification,
locked-contract verification, decisions, change record and completion evidence
in `docs/prds/`. Recheck the current lock and affected owners when selecting work.
Historical inventory marks and research snapshots are not current eligibility.

Historical delivery and experiment chronology belongs in the
[remote PRD](../prds/static-remote-actors.md), its
[acceptance record](../prds/static-remote-actors/acceptance.md), the
[developer experience PRD](../prds/developer-experience.md), and Git history.
The retired connection-entry and generic replay sources retain their original
revision-bound evidence; they are not current API alternatives. Passing
prerequisite controls does not close full remote requirements or certify this
combined checkout.

The following obligations remain with those owning records and the requirement
tables below:

- Complete private Application-owned remote service lifetime, actor-wide
  Increment/Read/Stop replay, unrelated Ledger replies, outbound Actions,
  full remote Node-owned child association, and the separate
  `examples/remote-counter`.
- Keep native Config, Session, Query, Reply, declarations and transport
  callbacks private in every public API; retain the ordinary session-free
  two-Application witness and the transport privacy denials.
- Preserve original provider outcomes, generated protected reply bytes,
  independent native/query acquisitions, exact payloads and count permits,
  startup/disposal custody, and joined root/family/service retirement.
- Establish capacity-wait retries with fresh permission/time validation and
  production provider freshness. Capacity readiness grants no admission or
  authority; count controls establish no byte, heap or whole-service bound.
- Preserve actual failure and uncertainty records, skipped-gate limits, and
  the supported normal-waker contract. Arbitrary foreign-callback sibling
  progress is not established by the capacity prerequisite.

R01, R05, R08, R09, R10, R13, R15, R17, R19, R20, R21, R22, R23 and R25
have evidence for their [selected acceptance](../prds/static-remote-actors/acceptance.md).
Local AUTH1 is delivered. NET1 and the remaining remote rows stay open.
Release/API delivery remains held by the remote PRD's service and privacy gates.

The previous local-runtime audit is closed: 25 TEST items were verified,
ARC-009 was retained, and the other 19 ARC items were distilled. Its chronological
record remains in Git history. Do not restart that audit as a feature backlog.

## Remaining product work

`candidate` means available for PRD preparation and fresh verification, not
permission to implement an unverified interface. `blocked` names unresolved
prerequisites. A feature becomes `active` only when its PRD records the required
verification and accepted decisions. `merged` records actual reviewed delivery;
other product rows remain incomplete.

The audited static-remote-actor specification and post-EXEC audit merged through
[PR329](https://github.com/devrandom-labs/bombay/pull/329), commit
`a9c5b7d4a1cf2b15504acef43c20c0da9b5e320e`, after final-head review and all four
observed CI checks passed. [Preparation delivery](../prds/static-remote-actors.md#change-record-and-current-checkpoint)
records exact evidence and skipped optional Miri work. This is documentation
delivery; AUTH1 and NET1 keep their implementation statuses below.

| ID | Status | Blocked by | Unblocks | Required outcome and evidence |
| --- | --- | --- | --- | --- |
| EXEC1 | merged (historical record) | — | — | [Recorded delivery](https://github.com/devrandom-labs/bombay/blob/c3afb3011090ac4c9112fd39e4a76980db856df0/docs/prds/execution-ownership.md#277-actual-reviewed-delivery) cites PR326 and commit `81256c8e00b580f37f4a1036ac28ec53b1ea948b`. [Preservation contract](../prds/execution-ownership.md) retains the eight gates and current source witnesses. Historical pass marks do not certify this checkout. |
| DX1 | active | — | — | [Exact reply delivery](../prds/developer-experience.md#exact-reply-delivery-2026-11-20): PR443 normally merged signede3a2648d as3057b955/treead863911 on6d, after actual fresh no-hold ACK and all8 exact hosted/scopedLinux28/native28/actualflake0/fresh standalone1035/123/1041/same6/zeroLEAK. Final acceptanced061bfb1/delivery22469274 retain exact source/tool/CodeQL/LinuxNAR/JSON/hidden-artifact/minimum/finite limits. Seventeen existing paths, Runtime production Rust changes/new owned public types0; existing ExactReplies/MixedReplies and39+2 assertions retained. Core/Actors0.31 are selected on main; registry Runtime0.5.0 still has Core/Actors0.30, so Runtime publication remains separate. Original416/native32c284/minimum51c95/Nextest17717 and earlier LEAK/candidate epochs remain source-specific. Merged-tree cleanup preserves source/evidence and one source-only continuation, no material net disk claim/cache recount. Full terminal/callback/catalogue/configuration/cost/support/workflow/documentation and DX01–DX28 completion stay open; this feature is delivered, the programme remains active. |
| NET1 | blocked | External: verified protocol/security and aggregate resource contracts | PLACE1, DIST1, SELO1 | [Static remote actor PRD](../prds/static-remote-actors.md#combined-remote-acceptance-delivery-2026-11-25): Node-owned inbound Export/outbound Client and the separate-process Counter are delivered. [R14 transport limits](../prds/static-remote-actors.md#transport-limits-delivery-2026-11-26) merged in PR #450 as `47f6888b`. [Registered TLS capacity and slot recovery](../prds/static-remote-actors.md#registered-capacity-after-normal-close) merged in PR #452 as `12c7f008`. Both passed all eight PR checks. The whole-deployment resource bound remains open on [native backing through allocation, transfer and retirement](../prds/static-remote-actors.md#sdk-capacity-boundaries). R01, [R05](../prds/static-remote-actors/acceptance.md#r05-configured-version-and-feature-compatibility), [R08](../prds/static-remote-actors/acceptance.md#r08-current-permission-and-exact-retry), [R09](../prds/static-remote-actors/acceptance.md#r09-verification-capacity-and-delegation), R10, [R13](../prds/static-remote-actors/acceptance.md#r13-delivery-uncertainty-and-original-custody), [R15](../prds/static-remote-actors/acceptance.md#r15-request-ordering-and-reconnect), R17, [R19](../prds/static-remote-actors/acceptance.md#r19-query-and-reply-pressure), [R20](../prds/static-remote-actors/acceptance.md#r20-mutual-tls-and-peer-refusal), [R21](../prds/static-remote-actors/acceptance.md#r21-configured-availability-and-deployment-isolation), [R22](../prds/static-remote-actors/acceptance.md#r22-single-target-commands-and-final-results), [R23](../prds/static-remote-actors/acceptance.md#r23-separate-process-counter) and [R25](../prds/static-remote-actors/acceptance.md#r25-bounded-post-join-inspection) have complete scoped evidence. PR411/412 deliver the fixed incoming schedule and native access/grant crossing. R07 forwarding, R24 network simulation and replay, other incomplete network rows, the remaining combined cases and final distillation are open. |
| AUTH1 | merged | — | — | [Local delivery](../prds/static-remote-actors.md#local-auth1-delivery-2026-11-25): configured assignment, finite verification, typed permission and local replay with two deterministic providers. The review maps each local ID and AUTH requirement to its existing owner. PR #447 merged as `2128d83f` with current combined checks passing. End-to-end forwarding and restart evidence belong to NET1. Production identity belongs to SELO1. |
| PLACE1 | blocked | NET1, MNE1; external: authoritative placement/fencing contract | DIST1 | [Placement](identity-and-placement.md): competing activation and partition recovery deny a stale owner's durable effects. Static routing in NET1 does not wait for this automatic-placement milestone. |
| MNE1 | blocked | External: Mnesis-Bombay release and dependency-graph alignment | PLACE1, DIST1, SELO1 | [Durability](durability-and-operations.md): select current Bombay and compatible Behavior; hydrate before routability and retain exact admission, decision, conflict, uncertain commit and durable completion outcomes. Local migration can proceed independently of NET1; complete distributed writer fencing with PLACE1. |
| DIST1 | blocked | NET1, PLACE1, MNE1 | OPS1 | [Distributed composition](durability-and-operations.md): supervised, durable, authenticated actors recover across host failure. |
| OPS1 | blocked | DIST1 | — | [Operations](durability-and-operations.md): equivalent semantics on self-hosted and Kubernetes deployments, bounded telemetry, drain and compatible upgrades. |
| SELO1 | blocked | NET1, MNE1; external: Selo KERI runtime | — | [Downstream identity](identity-and-placement.md): run the admission contract suite against Selo, then prove rotation, delegation, revocation and deployment scenarios. |


Earlier source-bound resource comparison (before PR13 delivery): the then-private SDK candidate
passes full native Peer/Peer and Router/Client pressure, live traffic, actual
timeout, same-owner fresh retry and cleanup in debug and optimized builds.
Full-channel producer cancellation also passes while preserving bidirectional
use of the queued original and natively closing the untransferred rejection.
Actual prior-source comparisons fail only their intended final checks. Owning
TLS20/0 per profile and focused lint/format pass. Full SDK test lint remains
blocked by unchanged stale feature consumers. Whole bytes/close/drain,
SDK delivery and all full remote acceptance remain open. The private candidate
now bounds the existing accepted queue with the validated configured limit;
only unsupported usize::MAX is rejected. The same actual regressions fail only
the final bound on the original constructor and pass all six cases after the
change in both profiles. Zero admission, both approved layouts, live delivery,
same-owner recovery, owning library/native controls and scoped lint/docs/format
pass. Whole bytes/close/drain, all-target SDK lint/CI and adoption remain open.
This is private queue-count verification, not full remote acceptance. Exact scopes
and source-bound evidence belong in the
[owning change record](../prds/static-remote-actors.md#accepted-link-handoff--cancellation-before-receiver-release).

Latest research prerequisite delivery: [PR335](https://github.com/devrandom-labs/bombay/pull/335)
merged `8cb82e5b785fcd04b0d991c51758fba6c75096f6` after review and all six
checks passed, including both native TLS campaigns. Its typed local verification
service and exact payload/proof custody tests preserve the full remote acceptance
obligations. The controlled Unicode correction and successor release preparation
also merged through [PR4](https://github.com/devrandom-labs/bombay-zenoh/pull/4)
and [PR5](https://github.com/devrandom-labs/bombay-zenoh/pull/5). Successor1.10.2
published through exact-main release38089508115; all nine actual registry archives
and normal/maintainer registry-only consumer checks pass. Endpoint-waker witness
[PR336](https://github.com/devrandom-labs/bombay/pull/336) merged
2104559072b4321ab55beaea50dfa3a805a6723e after independent review and all six
checks passed. Actual two-Application Counter integration
[PR337](https://github.com/devrandom-labs/bombay/pull/337) merged
65bb88456aeee13570b706b629b25de0341abb0b after independent review and all six
checks passed, including its actual Linux debug/optimized TLS artifacts.
Its restored 24-case matrix and scoped inversions retain their limits. The
ordinary Rust two-provider admission comparison passes local debug/optimized
controls and intended revocation/expiry and static inversions. PR338 merged7139409ac7d98f222008153e3917689773ae759e on2026-10-11
after exact-head review and all six CI checks passed. Its stalled-verifier
follow-up PR339 merged44a4e3961bb444f5c26afc31f42d03248f60248e after review
and all six checks passed. Exact-target overlap PR340 subsequently merged
1f8673350dcd30ad45015c62f65524a2e005fadb after review and all six checks.
Their scoped controls/inversions and actual Linux artifacts retain their limits. Controlled resource-interest
PR6 merged3e45ba6b1098b3589b242935284610d0113e13a8 after review and required
CI; exact-main verification38098545513 also passes. Publication38099991563
actually released1.10.3; all nine registry archives and all seven clean consumer
checks pass. Fixture adoption PR341 merged10f734eeb829f3ad35ec57a2795299c87edb9da1
after exact-head review and all six checks. Replay PR342 merged
2c264c705d2fb07eccb1a86f3a5852bc0d598ef5 with the same delivery gates.
Configured assignment/deadline PR343 merged01683e86bbe0f74536f6f94c49d94211e117f115
at2026-10-11T03:07:40Z after scoped review and all six checks passed.
Bounded JSON PR344 merged244efe414da85d51fb616e22379da5a660a63cb1
at2026-10-11T03:24:42Z after scoped review and all six checks passed.
Corrected resource PR345 merged1aad2616a1bdf529290d72d98c823172fc322bd2
at2026-10-11T04:37:23Z after scoped exact-head review and all six checks passed.
Declaration PR346 merged15fc7aa6be9348fef4ac2be6ac48be657fd6dc41
at2026-10-11T05:19:25Z after scoped exact-head review and all six checks passed.
These contributions do not close full AUTH1/NET1 acceptance.
[Counter PR347](https://github.com/devrandom-labs/bombay/pull/347) now has focused Full/retry and
component-allocation controls plus intended debug/optimized inversions.
Both concrete providers now preserve accepted/invalid/stale/unavailable results
through actual public Application consumers, with all sixteen focused tests passing in
debug and optimized builds. Fresh finite refusal allocations fit the existing
256-byte allowance. Same-owner finite proof rotation preserves live replay
eligibility; actual retention/proof-check inversions fail both profiles.
Actual native-Closed custody and original allocation-error-source controls also
pass, with intended inversions in both profiles and scoped independent reviews.
Payload-free requester diagnostics retain the complete original message. Owning
strict checks and scoped ownership minimization pass. Eight final combined
checks pass; the serialized full Nix retry passes all21 local checks after the
disk-only failure. Counter PR347 merged04b89f7a3a5fe59ce66d0119658b3082413662ed
at2026-10-11T09:44:33Z after scoped exact-head technical review and all six
checks passed. Actual Linux CI executes all16 tests in debug, coverage and release;
both native TLS profiles and required Driver/Observe fuzz campaigns pass. Miri
was skipped. This contribution does not close any full remote acceptance row.
The native Session query-ID correction merged through controlled Zenoh PR7
(9cc83867dce5804a172d7b582fd3b4c2550257fe), after exact-head review and
passing required CI, including two executed Miri tests. Controlled1.10.4
publication run38136194227 passes after exact-main CI; actual all-nine registry
archives and the clean public consumer are verified. Standalone published-source
unit compilation exposed an implicit unstable-feature dependency in its test;
the owning configuration import correction passes both profiles with only TLS
enabled. Controlled PRs8–9, exact-main CI and actual1.10.6 publication now pass;
all-nine registry archives, seven consumer checks and six individual owning tests
are verified (receiptcbaca303). Narrow fixture-only PR352 mergedabdc779fc84c3c72a4dcbabc5bb8a4d4bd34465c
at2026-10-11T19:03:30Z after exact-head technical review and all six CI checks
passed, including both actual native layouts/profiles and required Nix38162857886.
Main now selects1.10.6 in the fixture; all317 other lock records and root Behavior
0.23 remain unchanged. Exact-main CI38166406725 was cancelled and has no pass
credit. Further Behavior merges remained outside that historical boundary; the
user's current steering authorizes a read-only seven-hour watch of the active
Devx worktree and later verified integration. Selected0.23 stays fixed here.

Controlled PR10 merged4820 after review and required CI. Exact-main38196442019,
publication38199669832 and all-nine registry checksum/source proof pass;
top1.10.7 archive30d30143 keeps the eight support packages unchanged. Seven clean
consumer checks pass, with independent installed-source reviewf82865b5.
The prepared fixture adoption preserves317 other complete lock records; it is
now rebased on actualmain36c00d5. Combined verification, reviewed PR and actual
merge remain open. Main still selects1.10.6 until those gates pass. Native resource
quotas, protected real-network witnesses and every fullR01–R25 remain incomplete.

The next Counter contribution proves actor-processing receipts, native Overflow
and intended debug/optimized inversions. All four required workspace commands
pass through pinned Nix; focused PR348 merged reviewed2b97d9df with all six CI
checks passing. Actual guarded merge101cfb8ff03635d00f991ecaa3224f9971f01eb9 occurred
at2026-10-11T12:19:08Z after independent final CI inspection. Fresh Read
ownership and runtime-assignment controls pass both profiles and independent
scoped review. Read PR349 merged12d9c8493261badf0b14b364b2b71d5dcf19f927
at2026-10-11T13:15:08Z after exact-head technical review and all six checks passed.
Linux CI executed its fifth Read test in debug, coverage and optimized builds;
required Driver/Observe fuzz passed, Miri was skipped. Complete configured Scope
merged through PR350 as20fb999dfe57f72d85afb1a2ccd07d42942cc6c8 after exact-head
review and all six checks; its21 tests passed debug, coverage and optimized.
Fixture adoption PR352 and child-owned preparation PR351 are merged after scoped
review and all six checks passed; actual mergesabdc779/c66c42c are recorded above.
Combined main CI38166674058 passed at c66c42c; Miri was skipped. Protected
postpublication custody and native router exhaustion remain active; no full
remote acceptance row is closed.
Protected Counter combined43-test controls pass both profiles, with scoped
publication defects/restores and strict/fmt passing; postpublication custody,
final minimization and delivery remain. Later Behavior merges are excluded
by user steering; current frozen stages retain0.23 until the audited049c candidate
has its own narrow verified migration.
The selected PRD retains identity, replay, bounds and protected actor-network gates.
AUTH1 and NET1 retain their statuses above.

Original child-report refusal merged through reviewed
[PR353](https://github.com/devrandom-labs/bombay/pull/353) as9932792924c0bb05c0ab7b644a0886dae98c96d0
at2026-10-12T00:01:26Z after all six CI checks passed. Communication0.1.5 preserves the original request
before conversion, and the existing rejected settlement retains it after early
parent stop. Primary/control/inversion laws pass in both profiles; all four
combined local workspace commands pass611/0/1; Linux executes the new witness
in coverage debug and optimized builds, with610/0/1 visible release results;
the separate plain-debug invocation ran zero tests. Miri was skipped.
New exact-main CI38186444808 passes all three jobs, independently reviewed.
The selected requester-custody correction passes51 tests in both profiles,
all four combined workspace commands (641/0/1 tests), and14 intended custody
failures with14 restored controls. The router checked-ID correction passes28
forwarding tests in both profiles; actual archive compilation exposed a test-only
feature dependency now corrected for fresh verification. Reviewed delivery of
both corrections remains open. Full remote
requirements retain their states above.

Every internal `Blocked by` edge has its reciprocal `Unblocks` edge here.
The [post-EXEC audit](../prds/execution-ownership/post-delivery-audit.md) records
fresh delivery/source checks and the corrected AUTH1 → NET1 and MNE1 → PLACE1
edges. The [next PRD's parallel plan](../prds/static-remote-actors.md#parallel-execution-and-critical-path)
separates concurrent contract research, independent implementation and shared
integration gates. Neither research eligibility nor this plan completes a row.
ARC-006 activation, ARC-010 capability interpretation and TEST-025 executable
supervisor/pool evidence are completed local prerequisites, so they do not
remain unresolved edges into PLACE1 or DIST1. Broader template-policy coverage
still belongs to the requirement inventory and must be selected explicitly.
Selo is a separate downstream milestone; DIST1 and OPS1 may use explicit test
identity for evidence, while production security claims require a verified
configured provider. Bombay depends on neither Selo nor Mnesis. Mnesis owns
persistence and `mnesis-bombay` owns its Bombay integration; mailbox admission
never proves a durable commit. Production failover requires resource-enforced
fencing in addition to durability. No provider registry, second actor algebra,
Bombay cryptographic identity implementation or new consensus algorithm is
selected by this index.

Automatic topology-owned actor-space materialization also remains an explicit
inventory requirement; it is not supplied by named topology declarations.
DX1 now selects its owning contracts and acceptance witnesses; implementation
remains subject to the paired PRD’s staged proofs. The product table groups the remaining programme work;
it does not remove the inventory's finer requirements or optional decisions.

## Local event fairness

| Item | State | Blocked by | Unblocks | Evidence |
| --- | --- | --- | --- | --- |
| FAIR1: PERF-07 local selection prerequisite | merged | none | none | [Event fairness](../prds/event-fairness.md); reviewed PR366 merged `b652cd7` after all required CI passed. Deterministic source service only; full overload/latency work remains open. |

## Retained local evidence

These pointers preserve the completed prerequisites used by the backlog and
EXEC research. They are evidence locations, not a fresh test certification.

| Former audit item | Selected outcome | Current evidence |
| --- | --- | --- |
| ARC-001, ARC-002 | Typed weak application lifecycle authority; exact child/Entity control; external interfaces own admission and origin without an unobservable private Address lease. | [Capability contract](../runtime-capability-interfaces.md), [public API audit](../public-api-audit.md), [application lifecycle](../../crates/bombay/src/application/interface.rs), [local shutdown admission](../../crates/bombay/src/local/environment.rs). |
| ARC-006, TEST-023 | Invisible Address reservation through initialization commitment; failed commitment never publishes an endpoint. | `address_is_absent_until_accepted_initialization_commit_completes`, `rejected_initialization_never_becomes_addressable`, `corrupt_initialization_never_becomes_addressable` in [local Environment tests](../../crates/bombay/src/local/environment.rs). |
| ARC-011 | Dropped startup/finish waiters retain cleanup authority; actor task settles activation work; root and owned launches share setup; typed origin projection remains. | `dropped_root_activation_waiter_releases_its_reservation`, `dropped_finish_waiter_retains_actor_cleanup`, `dropped_finish_waiter_settles_actor_owned_activation_task`, and `owner_retirement_preserves_later_activation_task_panic` in [local Environment tests](../../crates/bombay/src/local/environment.rs); `owned_outcome_preserves_activation_panic_and_cancellation` in [native launch tests](../../crates/bombay/src/launch.rs). The former `activation_task_panic_still_unwinds_the_joining_owner` locator is historical; current tests retain the complete typed failure. |
| ARC-012 | Affine activation publication and terminal-report handoff; owner cancellation has a distinct typed residual. | [Actor execution](../../crates/bombay/src/actor_execution.rs), [local Environment](../../crates/bombay/src/local/environment.rs), [local action settlement](../../crates/bombay/src/local/effects/mod.rs), [native launch](../../crates/bombay/src/launch.rs), [terminal publication tests](../../crates/bombay/tests/run_with.rs). |
| ARC-010, TEST-025 | All 19 inventoried actor-owned capabilities interpreted against Behavior Actors 0.20.0; executable supervisor and FIFO recovery/shutdown witnesses. | [Template manifest](../driver-template-manifest.json), [supervisor recovery](../../crates/bombay/tests/fixed_supervisor_recovery.rs), [FIFO recovery](../../crates/bombay/tests/fifo_pool_recovery.rs), [template applications](../../crates/bombay/tests/template_application.rs). |
| ARC-020, TEST-008 | Minimal retained module ownership and separate revision-bound actor-template inventory. | [Module map](../module-boundaries.md), [public API audit](../public-api-audit.md), [template manifest](../driver-template-manifest.json). |
| TEST-020 | Corrected Linux fuzz shell and unconditional artifact-upload failures; CI run 36985076274 passed both bounded campaigns and uploads. | [CI workflow](../../.github/workflows/checks.yml), [Driver campaign](../../crates/bombay-engine/fuzz/verify-causal-turns.sh); exact historical receipt remains in Git. |

Historical release pointers (not the current selection): Behavior Core/Actors
0.21.2 revision is
`edc2d466a50df7cd396f891e3da31fc9e3747bbd`; Macros 0.13.1 revision is
`5ca96444f0a66e9a013b6989e3e53d345cbabf65`. The Driver and template
manifests retain revision-bound evidence. Earlier EXEC notes selected 0.17.0:
their hashes, source inventories and open representation experiments are
historical; at that checkpoint EXEC's published selection and manifests used
Core/Actors 0.23.0 and Macros 0.14.0 at
`d69f992b371c12ab34e73b18e45b8112c90a1508`.

## Historical audit evidence

The previous audit's change counts, commands and pass marks remain in the
[pinned status record](https://github.com/devrandom-labs/bombay/blob/c3afb3011090ac4c9112fd39e4a76980db856df0/docs/prd-backlog/status.md#retirement-change-record).
They describe that earlier change, not this workspace. Current feature checks
belong beside the selected PRD. Documentation cleanup is recorded in
[DX1](../prds/developer-experience.md#documentation-change-record).

Historical static-remote prerequisite delivery at the PR350 preparation checkpoint: complete configured Scope
[PR350](https://github.com/devrandom-labs/bombay/pull/350) merged20fb999dfe57f72d85afb1a2ccd07d42942cc6c8
at2026-10-11T14:23:31Z after independent exact-head review and all six passing
checks, including required Nix38143604929. Its21-test authorized suites include
19 owning tests and2 imported Counter laws; native fixture campaigns remain
separate registry1.10.3 evidence. Controlled [PR8](https://github.com/devrandom-labs/bombay-zenoh/pull/8)
merged4f5e7be at14:03:46Z; exact-main CI38145659859 and actual1.10.5
publication38149136515 pass, with registry receipt/checksum948780fd inspected.
All-nine registry/clean-consumer/source verification passes (proof10b9e1ec);
Bombay adoption remains pending. Native-retirement successor
[PR9](https://github.com/devrandom-labs/bombay-zenoh/pull/9) merged
e902c6e3877d6602ba69c79a20bdb795e6a45e4b at2026-10-11T15:56:55Z
after independent review and required CI38149485937 passed. Exact-main
CI38153406874 and publication38158907672 passed; full registry-consumer proof
and Bombay adoption remain open.
Protected JSON Application integration and genuine child-owned preparation
verification run independently under the PRD's selected contracts. All full R01–R25, AUTH1/NET1 states and reciprocal dependencies stay open.

Persistent private-request ownership now passes the independent32-case replay/
custody campaign and12-case cancellation campaign with exact intended failures
and restored controls. Combined Application clients pass22/0/0 per profile,
strict scoped lint and formatting. Actual Node-associated shipping export,
current mutable authority and full R01–R25/AUTH1/NET1 remain open.
### Historical release0.1.3 preparation checkpoints

Release0.1.3 now tracks successor PR371 on merged main8d809b3d; PR369 was
closed without merging by the release bot. Its initial required check stopped
on the isolated fixture path-package version mismatch before protected Counter tests.
The one-record correction and fresh combined checks are pending delivery; old
PR369 checks do not qualify the successor. All full remote acceptance stays open.

The successor lock correction now passes fresh pinned locked metadata, the
intended stale-lock failure and exact restored control, plus protected Counter
68/0/1 in each profile. Exact-head CI/review/merge/publication remain pending.

Fresh PR371 corrected-head required CI reaches the optimized allocation test
and fails its exact comparison-byte equality (925 versus781), despite debug
passing55 cases. Preserve that failure; release delivery remains blocked.
Owning DHAT stack/window diagnostics are selected before any assertion, bound
or measurement-owner change. No passing retry can substitute for diagnosis.


PR371 diagnostic headbfa passes its actual Nix flake check, but required job
116290114414 is cancelled by the configured90-minute timeout. Driver's cancelled
step and absent artifacts, skipped Observe and Miri receive no completion credit.
The original925-versus781 allocation failure remains unattributed. A separately
calibrated caller-thread measurement correction now applies locally, with one
isolated test dependency and323 unchanged existing package records. Only the
required job's time allowance is selected to increase90→120; campaign scope and
all original test assertions remain intact. Corrected-head execution, review,
CI, merge and publication remain pending; all full remote rows remain open.


The selected local correction passes all eight actual pinned commands: focused
allocation1 per profile, plain55 per profile, protected68/0/1 per profile, strict
isolated all-target/all-feature Clippy and format. Independent source5474865f /
execution6dcc69da reviews pass twice. This qualifies submission of a corrected
PR371 head, not required CI, TLS campaigns, merge or publication. The earlier
144-byte excess remains unattributed and all full remote acceptance stays open.


Earlier checkpoint, before CI and Config restoration: supported-target cleanup
retired seven obsolete test targets
and preserves every genuine TLS case. It removes net 3712 test lines; the full
private SDK test delta is now net -1924, with production still net +43. All 19
listed current-host TLS cases are preserved. Both full debug and optimized
cohorts pass 69/0/2, with strict all-target lint and formatting passing. Actual
old/new queue regressions and both source reviews are qualified. Recurring CI
still omits these queue/pressure executions and most owning test lint; its
separate correction, full SDK release/adoption and all remote rows remain open.


At that pre-authoring checkpoint, a separate CI-only correction selected: explicitly
preserve TLS doctests and the exact mTLS case, then execute/lint all supported
owning targets in both existing profiles. The concrete 27-path repository
checkpoint introduces no production, public type, dependency or feature change.
Actual target-list evidence, source reviews and required CI remain gates.


Earlier submitted checkpoint: the supported-target CI correction was locally qualified in SDK
[PR13](https://github.com/devrandom-labs/bombay-zenoh/pull/13). Actual old/new
selectors demonstrate the missing eight regressions and complete new selection.
A separate exact-archive check exposed a comment-only Config custody mismatch;
restoring that immutable source passes its owning check while Transport retains
the full limit contract. Current SDK production is net +40, tests net -1924,
24 SDK paths plus these two records. Required CI must qualify the amended head;
merge, publication, Bombay adoption and every full remote row remain open.


A separate service-key prerequisite is selected before authoring: replace the
reply-dependent key with RequestKey<Target>, preserving the PRD's cross-target
static denial and exact per-declaration row ownership. Fresh59-input source
verification and the seven-root-path change forecast are in the remote PRD.
No code is implemented or verified at selection. Mixed-operation dispatch,
service lifetime, SDK privacy and all full remote acceptance remain open.


SDK [PR13](https://github.com/devrandom-labs/bombay-zenoh/pull/13) is now merged
as456cf3b8 with required exact-head CI38919549507 passing. Publication of the
successor four-owner release and registry-only Bombay adoption remain open.
The service-key prerequisite is locally verified with the Target protocol and
per-declaration identity; current production grows10 lines and adds no public
type. The remote PRD records static denial, real native D/R, intended source
inversions, minimization and final complete tracked/untracked census. This does
not change AUTH1, NET1, or any full R01–R25 state.


The next SDK release is selected under the standing delegated choice: exactly
four incoming-TLS successor packages, with five immutable existing owners.
Its22-path/86-historical-path forecast, retained budgets, listener retirement,
actual-ledger baseline and fresh prerequisite gates are recorded in the remote
PRD. No source implementation or new package publication is credited here.
Full remote requirement states and reciprocal dependency edges are unchanged.

Incoming TLS successor preparation now has the intended actual old-ledger failure
(Ran1/failures1/noerrors), independently reviewed before edits. Its selected
20SDK paths add29 net release-automation lines and remove32 metadata lines; Rust
source/public types unchanged. Local verifier tests6/0, historical cohort4/0 and
locked offline metadata pass. Archive/native/CI/publication/adoption gates remain
open, as do the full remote-service and privacy requirements.

SDK final-source local native debug/optimized pass69/0/2 each; independent review
confirms all69actual names. PR14 requiredCI remains pending. A bounded compile-
only Counter/Ledger composition comparison is selected after fresh49-scope owner
verification; it changes no production/API or constructor-refusal policy.

The bounded corrected328-line ordinary-Rust comparison compiles after exactly
two source-known constructor-bound corrections; independent execution review
passes. Temporary mount removed; no production/API or runtime acceptance added.

Cold declaration comparison proves only public caller type composition and the
wrong-reply encoder denial; exact source/mount restoration independently reviewed.
No service API or full requirement state changes; SDK PR14 CI is still pending.

SDK PR14 merged asc34eb350; exact-main38943726658 and publication38952470805
passed. Four successors and registry-only consumers verify; Bombay adoption is open.
Latest Bombay mainf4aa/PR383 integrates
with remote371+timer2 passing in both profiles, source laws11 and strict checks.
These prerequisite deliveries do not change any full AUTH1/NET1 requirement state.

After fresh six-owner/Entity verification, private invocation drives genuine
absent Work and independent Counter/Ledger operations through the existing kernel.
Final library375 and ordinary Application/HTTP/Entity/Node90 pass each profile;
strict lint/format/source laws11 pass. Intended runtime inversions fail both
profiles with exact restoration. The remote PRD retains forecasts, exact source
epochs and production+91/public0 totals. Node no-Work/service/privacy and all
full remote requirements remain open.

SDK adoption passes407 library/public and68 native TLS tests per profile, with
one controlled subprocess still ignored. Exact graph conservation, locked metadata,
strict lint/format/source laws pass after fresh84-input owner verification. Six
metadata/record paths change no Rust/API; focused main delivery remains pending.


The existing family invocation now supports genuine Absent. Both selected runtime
profiles pass471 cases; intended omission inversions, strict lint, format and
source laws pass with exact restoration. Eleven paths add70 production lines and
no public type. Next: Node-owned cold Export/replay, provider and close custody;
all full remote/service/privacy acceptance remains open.
Published TLS dependency adoption is selected as a focused six-path main update.
Fresh exact-main owner verification and the pre-edit scope are recorded in the
remote PRD; main-specific execution, review, CI and merge remain pending.
No research-only runtime or full remote acceptance is transferred.

Main dependency candidate passes422 public/library and68 native TLS tests per
profile, with one existing subprocess skipped. Locked graphs, strict lint,
formatting and source laws pass; six paths change no Rust/API. Exact-head CI,
review and focused PR merge remain pending. Full remote requirements stay open.


Focused published TLS dependency adoption merged through PR385 at49cc8971.
All six contexts pass; required/native logs and artifacts were independently
reviewed. Research integrates that actual main merge without Rust or lock drift.
Full service, privacy and all remote acceptance gates retain their own scope.


The private query profile passes10 owning and473 related cases per profile,
strict lint/format and11 source laws; its retained production delta is net36.
Named pure declaration products pass the separate-crate privacy comparison;
the public supertrait form is rejected. Public service integration remains open.

The private service comparison passes six cases in debug and optimized builds:
Counter/Ledger operations, exact endpoint-refusal originals, both pending providers,
complete native reply prefix/disposal/EOF, and an original nonempty Entity family.
The family consumer preserves cold refusal/retry, original root/family messages,
full native receiving and Session close. Its original empty-family signature has
an actual intended compiler denial in both profiles. A finite native message-loss
fault fails only the intended post-cleanup conservation assertion; exact restoration
returns six healthy cases in both profiles. The earlier Node-field privacy mistake
is setup-only, without law credit. This is Application+native Session compatibility;
the five existing Node controls remain separate. Independent restored-cohort
review f3df7f35 accepts the exact six-case pair;
no shipping Rust/API is retained by this comparison.

The separate-crate report comparison compiles useful Counter/two-reply/Stop and
move-only Ledger outcomes without naming private routing. Its two intended static
cuts (private interpreters and incompatible report output) fail, and exact restoration
compiles. Independent outcome reviewdb15d5fc verifies all ten actual commands;
no runtime or public API selection.
Next, prove the ordinary Node-owned public consumer and complete receiving/refusal
custody. A single export axis on the existing Node remains a comparison hypothesis.
Keep SDK owners private, preserve default Node outcomes/refusal originals, and
publish originals outside producers before disposal. All full remote acceptance,
public privacy, distillation, CI and reviewed delivery remain open. Known retained
production1865/public reservations12 carry all2500/18/125/20000 and historical,
external, rejected and unknown costs. External authored forecast is3700, including
394 new report-comparison Rust lines; no certified headroom or allowance reset.


The scoped native TLS Query refusal/discharge proof now passes11 Network tests
in debug and optimized builds, strict workspace/all-feature/all-target lint and
formatting. The owning capacity bypass fails its intended typed oracle in both
profiles, with exact restoration. Final source changes only test code; retained
production0/tests+377/-1/public0. Four finite Peer/RouterClient traces do not close
full R19: stalled egress/flood/bytes remain open. Next is the public Node ownership
and SDK-private service contract. Forecast verification4200 and all prior report,
copied/rejected/historical/unknown costs carry; retained production/public
reservations stay1865/12, with no reset or certified headroom. All full rows stay open.


The public Node integration next resolves its existing owning Invoke refusal
lane: preserve original unused Work after binding refusal, then request existing
owner cancellation and join unchanged cleanup. Fresh95dde994 contracts and the
pre-edit production+60/-20/public0/test250 forecast are in the PRD. Model review
must accept this exact contract before production edits; no second Work/runtime
owner or full AUTH1/NET1 acceptance follows. All previous caps/costs carry.

The private invocation refusal blocker now passes: preserve exact unused Work,
request existing cancellation and join root, notifications and families. The
selected source also repairs its debug stack regression through supplied Work
heap pinning; a non-zero-sized Work future generally gains one allocation.
All467 library/public-consumer tests pass in debug and optimized builds under
the same2MiB stack; strict all-feature workspace lint, formatting and the
default-feature check pass. Retained production+62/-41/net21, tests+168/-19/net149,
public types+0/-0 across11 paths. Known retained1886/public reservations12 and
all2500/18/125/20000 prior, rejected, external, historical and unknown charges
carry. Public Node service ownership, SDK privacy, all full remote rows and
reviewed main delivery remain active; this research checkpoint closes no full row.

The disposable target/control comparison passes its actual debug and optimized
controls and intended static/lifecycle-authority and namespace-refusal cuts;
independent568cbc19 reviews all9 commands/670 versions. The owner mount is
removed exactly; retained software/API0. No full remote row closes. The next
public service blocker is real asynchronous child binding before bare Work;
separate mutable Export captures and provider destruction on cancellation need
the ownership comparisons recorded in the PRD. All cumulative costs carry.


Earlier asynchronous-startup checkpoint: the candidate passed four focused
debug/optimized controls: real binding waits before bare Work, absence needs no callback, and
Ready/pending binding producer disposal preserves original unused Work after
actual cleanup. Source revieweffde73f retains production+208/-184/net24 and
public0 only as an unaccepted candidate. At that checkpoint, finite owning
inverses, restoration, full controls and strict checks remained required. Public Node/child/provider/SDK
integration and every full remote row remain open; prior caps/costs carry.


The private asynchronous binding prerequisite is locally verified: all471
library/public-consumer cases pass in both profiles at2MiB; eager-invocation
and lost-publication inverses fail their intended post-cleanup assertions in
both profiles with exact restoration. Strict lint, formatting and the no-default-features
crate check pass. Production+209/-184/net25, tests+491/-166/net325, public0,
13 paths; known retained1911/public reservations12 and every cumulative cost
carry. This research retention is not reviewed main delivery or full remote
acceptance. Next is the SDK-free cold Export/Node consumer and integration;
all R01–R25/AUTH1/NET1 remain open.


The integrated cold Export/Node stage is explicitly authorized up to1000 net
production lines frome3daad58, five gross public additions, forty paths and4000
additional verification lines. Its first formatted draft measures+1811/-721/net1090
across nine production and two record paths; tests are unchanged. Further
production edits stop at the required size checkpoint. The draft fails its
library check on two borrow errors, and independent source review rejects a
retirement race that can discard Stop/terminal Read replies plus an unproved
whole-service unwind cleanup path. Node ownership/close and cold integration
are incomplete. The PRD records the exact remaining files and a pending
replacement stage ceiling of2000 from the same baseline; other limits and all
prior costs carry. This unaccepted draft closes no R01–R25/AUTH1/NET1 row and
is neither a buildable delivery nor reviewed main acceptance.

Read-only continuation verifies recovery of the unaccepted draft and narrows its
retirement veto: early target/root retirement is distinct from Work permission
release and final Application/family cleanup. Stop needs the former report to
publish its response; pending provider cancellation needs the actual owning
boundary. No new lifecycle/observation framework is selected. Production1090,
tests0 and the pending replacement2000 size decision are unchanged; only the
current records are updated. Full remote acceptance remains open.

Explicit user approval now raises the integrated stage TOTAL ceiling to2000 net
frome3daad58; five gross public types/forty paths/4000 verification lines and all
prior charges carry. Pending-size blocker is resolved. The recorded actual-join
shutdown correction and cold Node integration resume; full acceptance remains open.


Cold Node integration now has twenty focused service controls passing in both
profiles and a finite, post-cleanup retirement inverse failing as intended in
both profiles, with exact restoration. The latest private remote-only completion
observation restores the local-only nine-client suite; fresh remote controls on
that source epoch remain pending. Complete candidate census: production
+2411/-721/net1690, tests+169/-75/net94, public types+5/-2,21 paths. The approved
replacement total2000/five/forty/4000 limits carry all prior costs. This remains
an uncommitted, unaccepted candidate; whole-service unwind, causal canonical
inspection, EOF/permit/staging inversions, caller migration and full remote
acceptance/CI/reviewed delivery remain open. See the PRD's current status.


The cold candidate passes21 focused service cases and owning EOF/constructor
controls in debug and optimized builds. Constructor outcomes independently
verifye1a0ffb1. A new owning canonical-comparison case proves real receipt
inspection during Pending protection under its explicit unit host; the finite
serialized-serving inverse fails only after native cleanup in both profiles,
and exact restoration passes. Independent outcome reviewea2f887d verifies
18 command/log pairs and1219 frozen versions. This
establishes no Node completion-signal integration or general fairness law.
All temporary legacy-test exclusions are byte-restored; old callers remain
unmigrated. Census: production+2411/-721/net1690,tests+551/-93/net458,
public+5/-2,23 current/24 touched paths. Approved replacement
total2000/five/forty/4000 and all earlier costs carry, without headroom/reset.
Fresh origin/main remains49cc8971 and is included; local main points there.
Whole-service unwind, late duplicates, staging/permit/publication gates, original
caller migration and full remote acceptance/CI/reviewed delivery remain open.
The single-decoder-panic model remains unselected, with no double-fault claim.

The user's Counter-example review prioritizes ordinary remote authoring before
further constructor migration. Both temporary public mounts are restored;
construction/refusal/pressure sources retain their original laws. The PRD's
new ordinary-Rust comparison isolates mandatory terminal-presentation callbacks
from real wire/security policy. No production change, new public type, remote
example delivery or full acceptance is credited. All existing approvals and
cumulative costs carry without reset.

The optional terminal-inspection candidate passes the same21 focused service
cases in debug and optimized builds. Two source/test reviews preserve original
native results and all existing assertions; operation startup no longer needs
a terminal presentation callback. Whole current stage is1612 net production,
318 net tests, five gross public additions and24 current paths. Owning focused
regressions/inversions, old caller migration and all full remote acceptance,
distillation, required CI/review and main delivery remain open. Earlier costs
and the approved total2000/five/forty/4000 limits carry without reset.

Nonterminal native Full is the next active R08 blocker. The cold path retains
the rejected message but never retries; selected Communication already supplies
capacity observation. The PRD records fresh exact prerequisites, bounded owner
changes and a real Node/MailLedger regression before production. Original
Counter/Ledger pressure laws remain required. This selects no new public type
or framework and closes no full acceptance row; all existing limits/costs carry.

The owning Ledger Full regressions now pass2/0 in debug/optimized after their
intended prior-source failures. The existing21 service cases also pass both
profiles. Capacity waiting and fresh-authority retry add82 net production lines
within the existing three owners; stage production1694/public+5/-2,29 current
and30 touched paths. Temporary owning mount is restored; all earlier costs and
approved total2000/five/forty/4000 limits carry without reset. Next owning Counter
Reply regression covers that distinct native branch. Broader R08, original
caller migration, full remote gates, distillation, required CI/review and main
merges remain open; no complete requirement is claimed from these filtered laws.

The Counter's owning native Reply retry now passes with its actual original
endpoint, single constructor/canonical callback and one reply/EOF-only tail.
Both-profile original-body cuts fail only the intended post-cleanup assertion;
exact restoration passes the three owning controls in both profiles. Two source
and outcome reviews pass and formatting passes; the temporary mount is restored.
Stage production1694, tests952, public+5/-2,29 current/30 touched paths. Original
remote pressure/retirement/replay laws and the full PRD remain open. Existing
approved limits and all cumulative costs carry without reset or headroom claim.

Next scoped blocker is one nonprovider decoder unwind through cold Node.
Fresh exact prerequisites and the owning pre-edit regression are recorded in
the remote PRD. Existing Application cleanup publication and native receiving
remain the owners; no new runtime or observer is selected. Prove the original
finite post-cleanup failure in both profiles before production. All accepted
limits, deferred requirements and existing full PRD/CI/review/merge gates carry.

On2026-10-21 the interrupted decoder prior-source test is confirmed to fail the
same intended post-cleanup oracle in both profiles. No unwind production edit
exists. The missing Git link/606 unchanged files were recovered without replacing
existing edits. Fresh main531ded50 now selects Behavior0.29 and new runtime
contracts; integrate that reviewed upstream state and requalify consumers before
further remote lowering. The original stage limits/costs and full PRD scope carry.

The resolved main531ded50 candidate now passes its pinned-Nix, offline/locked
all-feature library check and both independent source reviews. Runtime and
consumer requalification remain open. The combined e3-baseline checkpoint
has237 paths and a conservative2388 net production count including embedded
and owning comparison tests; the inherited2081 split remains unqualified.
This crosses the
approved2000/forty limits. Further production edits stop pending the explicit
surface checkpoint recorded in the remote PRD: proposed total2600/250 paths,
unchanged five remote public additions and4000 further verification lines.
All prior costs carry. Decoder unwind and the full R01–R25/AUTH1/NET1 objective
remain unfinished; the main adoption is only a prerequisite.

Read-only migration inventory now identifies20 original retained tests and
their distinct laws; independent source review confirms the count and adds
explicit stale-key denial after same-path redeclaration. No original test
was removed or migrated by that inventory. Existing Application/advanced Node
outcome controls pass19+5 cases in both debug and optimized builds on the
combined0.29 candidate. Canonical library-test compilation still fails on
retired callers; cold-export unwind acceptance remains open. Production/test
source/API deltas are zero for this continuation; the pending expanded-surface
decision and full R01–R25/AUTH1/NET1 scope carry unchanged.

On2026-10-21 the user explicitly authorized the recorded expansion (“yeah
authorized”): replacement total2600 net production frome3daad58,250 paths,
unchanged five gross remote public types,4000 further verification lines from
that checkpoint. Earlier costs remain charged. The size block is resolved;
resume the scoped decoder cleanup regression/fix and retained caller migration.
Full acceptance, distillation, CI/review and actual main delivery remain open.

Current0.29 scoped decoder cleanup passes debug/optimized positive and intended
original-escape controls, with two independent reviews. Public cold21 and owning7
controls, plus23 report-migration cases, pass both profiles. Canonical mounts
retain every old module; full library compilation still fails on55 retired warm
consumer errors. Next is the retained post-retirement replay law, with a finite
pre-edit regression before any correction. The [current PRD checkpoint](../prds/static-remote-actors.md#decoder-cleanup--final-current-graph-checkpoint)
records the246-path census and approved2600/250 surface. Full R01–R25/AUTH1/NET1,
strict gates, distillation, required review/CI and recorded main delivery stay open.

The retained four Recorded/Scheduled Counter/Ledger replay cases now use the
single cold export path. Both profiles pass; restoring the original serving
cutoff breaks only the two genuinely post-retirement Ledger replays. Restored
28 owning and21 public controls pass each profile with two independent reviews.
Canonical mounts are restored, but compilation still fails44 legacy errors;
16 retained consumer laws remain. The [migration record](../prds/static-remote-actors.md#cold-replay-consumers--completed-scoped-migration)
keeps the exact scopes/costs. Next, move the two provider-only refusal cases
out of the unrelated unported Requester module. No full remote row or delivery
status changes.

Both direct-provider refusal cases now run from the owning Node protection
module:2/0 each profile, unchanged six-input negative matrix, two independent
reviews and only the old duplicate82-line block removed. Six of20 retained
consumer laws are migrated;14 remain. Canonical compilation still fails44
legacy errors, with all original modules restored. Production/public delta0;
this is local test ownership work, not remote acceptance or main delivery.

The opaque diagnostics/native permission cause case now uses the cold Node
and direct typed BorrowError ownership. Debug/optimized positives, intended
error-erasure inverses and exact restored controls qualify with two independent
reviews. Only its obsolete wrapper-specific copy is removed; four permission
matrix cases and child key law remain. Seven of20 laws are migrated;13 remain.
Canonical compilation still fails44 legacy errors, all modules restored.
The249-path current checkpoint adds no production or public types. Full remote
acceptance, minimization/three repository scans, CI/review and main delivery stay
open; the PRD records the remaining accepted and explicitly deferred scope.

The request-key law now preserves actual mixed reply protocols, duplicate
identity and fresh issuers after real same-path withdrawal/redeclaration against
one live target. Both-profile positives, intended issuer-equality inverses and
restored owning controls qualify with two independent reviews. Four permanent
compile denials include a valid concrete Export setup and passing control;
caller-key admission is absent. Only the old448-line key consumer/registration
is removed. Eight of20 laws are migrated;12 remain, including all four permission
cases. Canonical compilation now fails38 legacy errors, with every retained
module restored. Full remote acceptance, minimization, CI/review and actual main
delivery remain open. Complete cumulative scope is250 paths; no new production
semantics or public types are introduced by this verification stage.

The two Counter permission/profile cases now qualify with eight actual cold
queries each, full original/native/wire/cleanup observations, intended early
permission-release failures and exact restored three-case controls in both
profiles. Two source/outcome/deletion reviews preserve the synchronized Ledger
body and shared owners byte-for-byte while removing only the old Counter
counterparts. Ten of20 laws are migrated; ten remain. Every canonical module is
restored; canonical compilation still fails32 legacy errors and executes no
tests. This stage changes no executable production or public types and removes
224 net test lines. Full acceptance, strict gates, minimization, CI/review and
main delivery remain open. Next is the real synchronized Ledger baseline,
including independent request/reply loans and actual post-retirement Closed.

The synchronized Ledger pair now qualifies on the current cold contract.
Actual original-source D/R tests expose false cached-reply Mutex WouldBlock;
a three-line branch-local request-loan release fixes it while preserving both
permission checks. Both-profile positives and exact restored34 scoped controls
per profile pass; native-exclusion inverses fail only the intended guard oracles.
Two source/outcome/deletion reviews verify these results.
Original Append allocation and native post-retirement Closed(Read) remain exact.
Only then is the old940-line Ledger permission owner and its registration removed.
Twelve of20 laws qualify; eight remain (association2, cancellation2, Requester4).
Every remaining module is restored. Canonical compilation still fails23 legacy
errors and executes no tests; strict production-library Clippy separately
fails31 findings. No complete lint/workspace/CI/main delivery follows. Current
stage production+3, tests net-455, public types0; cumulative250 paths and all
approved budgets/costs remain. Full R01–R25/AUTH1/NET1 and final minimization stay
open; next is the retained reply-association pair.

Parallel review finds the two existing live Requester bodies already use the
supported advanced execution/client API. Their unmodified bodies now qualify
in both profiles, with finite forwarding+1 failures at the intended final actor
state and exact restored passes; two independent reviews accept the evidence.
Fourteen of20 retained laws qualify; six remain: association2, cancellation2,
pending-protection2. No retained Rust/public change or full outbound-service
claim follows. All canonical modules are restored; fresh compilation still
fails23 legacy errors, and strict production-library31 findings remain open.
Current remote main531 is already included. The six historical merged worktrees
are now absent; the remaining eight contain active, unique, dirty or recovery
work. No additional safe removal is identified. Full PRD acceptance, ordinary
outbound/remote-counter, minimization, required CI/review and main delivery remain
open. The PRD retains the concrete next-law plans and unresolved budget charges.

The bounded strict-library stage now passes all-feature production-library
Clippy and default workspace/all-target Clippy. Final cold21 and outcome24
controls pass in both profiles; default workspace Nextest reports801 passed,
two skipped with recorded exit0. Existing typed custody remains intact;
two unnecessary declaration borrow spans and redundant extraction checks are
removed, with no public type/test additions. All-feature canonical compilation
still fails23 legacy errors, with every module enabled. Fourteen of20 retained
requirements qualify; association2/cancellation2/pending2 remain. The user
explicitly approved raising only the verification ceiling to6500 total, carrying
all earlier costs. Production2600, paths250, five gross public types and the
same baseline stay fixed. Full remote acceptance, minimization, required CI/
review and main delivery remain open.

The remaining six retained-consumer requirements now qualify with exact native
facts, finite intended inverses and restored debug/optimized controls. All20
inventory requirements qualify; old warm bodies and temporary cuts are removed.
This does not close the PRD. Uncensored all-feature library execution now
compiles403 tests per profile:402pass, one unchanged TLS ingress watchdog fails,
also reproducible alone. All-feature test Clippy reports94 library-test findings
plus two older external-fixture compilation diagnostics; two untouched external
remote files still need existing shutdown/five-part report migration. Production
is unchanged by this test checkpoint. The requested254-path cap (four existing
files for diagnosis/orphan removal/external consumers) remains pending; other
approved caps and all carried costs stay fixed. Full outbound Application,
remote-counter, broader acceptance, minimization, CI/review and main delivery
remain open.

The subsequent existing-owner test lint pass preserves all qualified observations
and changes no runtime behavior or public types. Canonical debug/optimized runs
still report402/1, with the unchanged ingress watchdog as the only failure.
Library-test lint findings fall94to3 in the untouched shared protocol fixture;
the same older external compile diagnostics remain. All250 paths and carried
budgets remain fixed while the separate254-path question is pending. Full remote
acceptance and reviewed main delivery remain open.

The fresh whole-PRD audit keeps every R01–R25/AUTH1/NET1 acceptance gate open.
Required Nix remote recipes still grep four retired test identities; their
current six leaves pass, so this is stale gate wiring rather than lost coverage.
Including flake.nix revises the pending scope question to255 paths for five
existing files; no expansion is approved. The remote privacy harness also needs
current diagnostic/execution qualification, and seven Python scripts remain
to reconcile with standing repository rules. First-attempt expiry during actual
decode and constructor work is selected for two existing-owner failing
regressions only; no production model or repair is selected yet. All caps and
earlier costs carry.

The new matched expiry control passes in both profiles. Both first-attempt
expiry cases (actual decode and FnOnce construction) fail only their intended
Counter1-versus0 oracle after complete cleanup. Unchanged production therefore
has a confirmed freshness defect. Full current library execution is406 cases:
403pass/3fail in each profile, comprising those two defects and the unchanged
ingress watchdog. The constructed-original custody model and repair remain
unselected; this regression checkpoint closes no full acceptance gate. Strict
lint still reports3shared-fixture findings plus legacy external compilation
errors. The revised255-path question remains pending; all existing caps carry.

### Coverage Python retirement experiment (2026-10-22)

Separate chore/owner-coverage work replaces only the existing coverage report
reducer with inline pinned jq and removes its52-line Python script/source input.
The producer, four owner floors and artifacts remain unchanged. Final synthetic
matrix47 invocations passes, with all four reproduced original false passes
rejected; two-pass independent source/outcome review is recorded in the remote
PRD. At that initial checkpoint the actual owning Nix build was still running.
Its completed result follows. Other Python owners, CI and delivery remain pending.
PR388's outbound source is unchanged by this separate experiment.

The scoped coverage experiment now passes its unchanged actual owning Nix
coverage derivation on aarch64-darwin:737/818 Driver,1006/1048 execution,95/97
outcome,502/525 Observe, with the same90/93/90/90 floors. Pinned Nix formatting
and extra max-safe/below-by-one/restored arithmetic controls pass. The retained
verification machinery delta is+47/-56/net-9; no Rust/API change. Final
independent result review passes and the focused implementation is committed
as6e70adad. New-head CI/delivery remain separate from this local acceptance;
the rest of Python retirement stays open.

### Named runtime child prerequisite (2026-10-22)

The existing runtime-construction parent now requires its exact ignored child
once and complete1/0/0 result. The old parent falsely passes with a different
real, qualified test in both profiles; the strengthened parent rejects only
that wrong-child count after successful child cleanup. Restored full run_with
passes22tests/1expectedignored in both profiles, strict target lint passes,
and the formatted final parent passes both profiles plus fmt. Rust production
and public API are unchanged; tests+15/-1/net14. Diagnostic Python/current and
MSRV matrix retirement remains separate and unfulfilled; see the feature PRD.
Named-child draft delivery now integrates the frozen owner-coverage submission
dc988108 while preserving its current guides and the named-child records.
The unchanged fd631426 test retains the qualified paired target/focused evidence
above; no Rust commands were rerun for this integration. Its draft PR depends
on PR389 and remains blocked from readiness/merge pending actual dependency
merge, submitted-head required CI and independent review. Full remote acceptance
and diagnostic Python/current+MSRV retirement remain open.

PR390 is merged2026-10-23T00:49:10Z as a88dbe83 after all six checks passed on
79d49080 (required Nix completed00:44:25Z). The exact named-child prerequisite
is delivered; diagnostic Python/current+MSRV retirement remains open. The route
PR391 integrates that actual main, preserving both feature histories with no
Rust/public-type change; its new submitted head still needs required CI/review.
The full remote PRD remains active.
