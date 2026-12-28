#!/usr/bin/env bash
# Self-test of the step gate, in a temporary repository. Run from the repository root.
set -euo pipefail

gate=${1:-$PWD/architecture/step.sh}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null
mkdir "$work/repo"
cd "$work/repo"
git init --quiet --initial-branch main
git config user.name step-test
git config user.email step-test@example.invalid
mkdir -p app/src app/tests
printf '%s\n' 'fn main() {' '    assert!(true);' '}' > app/src/main.rs
printf '%s\n' '// The score check.' '    assert_eq!(score(), 1);' > app/tests/score.rs
cat > app/tests/multiline.rs <<'RUST'
#[test]
fn score_is_exact() {
    assert_eq!(
        score(),
        1
    );
}
RUST
health=apps/server/tests/requests/health.rs
snapshot=apps/server/tests/requests/snapshots/application__requests__health__openapi.snap
other=apps/server/tests/requests/other.rs
domain_src=crates/bombay/src/domain/placement/mod.rs
zenoh_src=crates/bombay/src/remote/mod.rs
axum_src=crates/bombay/src/http/mod.rs
contract=crates/contracts/src/lib.rs
ponytail_skill=.agents/skills/ponytail/SKILL.md
bombay_only_skill=.agents/skills/rust-best-practices/references/bombay.md
bombay_skill="$ponytail_skill $bombay_only_skill"
adr_doc=docs/adr/0001-layer-bombay-crates.md
sec_skill=.agents/skills/security-threat-model/SKILL.md
axum_skill=.agents/skills/axum/SKILL.md
mkdir -p apps/server/tests/requests/snapshots "${domain_src%/*}" "${zenoh_src%/*}" "${axum_src%/*}" "${contract%/*}" \
  crates/bombay/src/local crates/bombay-runtime/src
printf '%s\n' 'pub const READY: u8 = 0;' > "$domain_src"
printf '%s\n' 'pub const READY: u8 = 0;' > "$zenoh_src"
printf '%s\n' 'pub const READY: u8 = 0;' > "$axum_src"
printf '%s\n' 'pub const READY: u8 = 1;' > "${contract%/*}/state.rs"
: > "$contract"
: > crates/bombay/src/local/mod.rs
for f in session dto inner seq_a seq_b; do : > "crates/bombay-runtime/src/$f.rs"; done
write_count() {
  printf 'assert_eq!(document["paths"].as_object().unwrap().len(), %s);\n' "$2" > "$1"
}
write_snapshot() {
  printf '%s\n' '---' "source: $health" 'expression: document' '---' "$1" > "$snapshot"
}
write_count "$health" 7
write_count "$other" 7
write_snapshot '{"paths": {"/old": {"get": {}}, "/kept": {"get": {}}}}'
printf '%s\n' 'proptest! { fn check() { prop_assert!(value < 10); } }' > app/tests/properties.rs
printf '%s\n' 'macro_rules! check { () => { assert_eq!(value, 1); }; }' > app/tests/macros.rs
git add . && git commit --quiet --message base

lines() { for _ in $(seq "$1"); do echo "// $2 $RANDOM"; done; }
branch() { git checkout --quiet -B step main && mkdir -p app/src app/tests; }
compare_base=main
expect() {
  local want=$1 name=$2 got=0
  local output
  output=$(STEP_BASE="$compare_base" "$BASH" "$gate" 2>&1) || got=$?
  if [ "$got" -ne "$want" ] ||
    { [ -n "${3:-}" ] && ! grep -q "$3" <<< "$output"; } ||
    { [ -n "${4:-}" ] && grep -q "$4" <<< "$output"; }; then
    echo "step-test: FAILED: $name (exit $got, wanted $want)"; echo "$output"; exit 1
  fi
}

expect_exact() {
  local want=$1 name=$2 expected=$3 got=0
  STEP_BASE="$compare_base" "$BASH" "$gate" > "$work/result" 2>&1 || got=$?
  printf '%s\n' "$expected" > "$work/expected"
  if [ "$got" -ne "$want" ] || ! cmp -s "$work/expected" "$work/result"; then
    echo "step-test: FAILED: $name (exit $got, wanted $want)"
    diff -u "$work/expected" "$work/result" || true
    exit 1
  fi
}

oracle_error() {
  printf 'error[oracle-stated]: test assertions in this branch: removed=%s changed=%s: %s\n' "$1" "$2" "$3"
  cat <<'EXPECTED'
note: Source: AGENTS.md, Roles and Rules about rules: a test oracle is not weakened to accept a change.
      Fix: keep the assertions. If they moved, or the expectation is wrong, say so in a commit trailer:
      Oracle: moved to <file>   or   Oracle: <why the old expectation was wrong>
      A change of what a test expects is Joel's decision: put it on the card under needs-joel first.
EXPECTED
}

branch; lines 100 test >> app/tests/small.rs
git add . && git commit --quiet --message small
expect 0 "a small step passes"

branch; lines 2000 test >> app/tests/large.rs
git add . && git commit --quiet --message large
expect 1 "large test addition above threshold without Reuse fails" 'error\[test-reuse-note\]'
git commit --quiet --allow-empty --message $'reuse\n\nReuse: ClusterSimulator'
expect 0 "large test addition with concrete Reuse trailer passes" '^step: 2000 changed Rust lines, 0 added production lines$'

branch
cat > app/tests/heavy.rs <<'RUST'
#[test]
fn live_harness() {
    // tokio::runtime::Builder comment alone does not trigger
    let _ = tokio::runtime::Builder::new_current_thread();
}
RUST
git add . && git commit --quiet --message heavy
expect 1 "rising heavy live-harness call in test fails without TestLayer" 'error\[test-heavy-harness\]'
git commit --quiet --allow-empty --message $'layer\n\nTestLayer: exercises live Tokio multi-thread shutdown'
expect 0 "rising heavy live-harness call in test passes with TestLayer"

branch
cat > app/tests/heavy_comment.rs <<'RUST'
#[test]
fn comment_only() {
    // Prefer ClusterSimulator over tokio::runtime::Builder or zenoh::open
    assert_eq!(1, 1);
}
RUST
git add . && git commit --quiet --message heavy-comment
expect 0 "comment mentioning heavy harness does not trigger test-heavy-harness"

branch
lines 1005 runtime > crates/bombay/src/local/mod.rs
git add . && git commit --quiet --message god-grow --trailer "Skills: $bombay_skill" --trailer "Reuse: bombay-engine"
expect 1 "growing a production file past 1000 non-test lines fails" 'error\[god-file\]'
git commit --quiet --allow-empty --message $'god-design\n\nDesign: temporary staging before submodule split'
expect 1 "Design trailer does NOT bypass god-file" 'error\[god-file\]'
git checkout --quiet -B god-base HEAD
compare_base=god-base
sed -i.bak '1,10d' crates/bombay/src/local/mod.rs && rm -f crates/bombay/src/local/mod.rs.bak
git add . && git commit --quiet --message god-shrink --trailer "Skills: $bombay_skill"
expect 0 "shrinking an existing >1000-line production file passes"
compare_base=main

branch
{
  awk 'BEGIN { for (i = 1; i <= 900; i++) printf "pub fn prod_%d() {}\n", i }'
  echo "#[cfg(test)]"
  echo "mod tests {"
  awk 'BEGIN { for (i = 1; i <= 300; i++) printf "    #[test] fn t_%d() {}\n", i }'
  echo "}"
} > crates/bombay/src/local/mod.rs
git add . && git commit --quiet --message god-inline-tests --trailer "Skills: $bombay_skill" --trailer "Reuse: bombay-engine"
expect 0 "inline #[cfg(test)] lines do not trigger god-file when production lines stay <= 1000"
{
  awk 'BEGIN { for (i = 1; i <= 1010; i++) printf "pub fn prod_%d() {}\n", i }'
  echo "#[cfg(test)]"
  echo "mod tests {"
  awk 'BEGIN { for (i = 1; i <= 300; i++) printf "    #[test] fn t_%d() {}\n", i }'
  echo "}"
} > crates/bombay/src/local/mod.rs
git add . && git commit --quiet --message god-inline-tests-exceed --trailer "Skills: $bombay_skill" --trailer "Reuse: bombay-engine"
expect 1 "production lines > 1000 still trigger god-file even with inline #[cfg(test)]" 'error\[god-file\]'

branch; git mv app/src/main.rs app/src/moved.rs; lines 500 doc >> notes.md
git add . && git commit --quiet --message move
expect 0 "a moved file and a document do not count" '^step: 0 changed Rust lines, 0 added production lines$'

branch; lines 81 production >> app/src/main.rs
git add . && git commit --quiet --message new --trailer "Skills: $bombay_skill"
expect 1 "production addition above threshold without a reuse note fails" 'error\[reuse-note\]'
git commit --quiet --allow-empty --message "Body mentions Reuse" --message "Reuse: cesr-rs" --message "Not a trailer paragraph."
expect 1 "a Reuse line in commit-body prose does not count" 'error\[reuse-note\]'
git commit --quiet --allow-empty --message $'weak1\n\nReuse: borrowed slices and standard integer primitives'
expect 1 "generic std-only reuse filler fails" 'error\[weak-reuse-note\]'
git commit --quiet --allow-empty --message $'weak2\n\nReuse: we used standard integer primitives'
expect 1 "ordinary prose filler fails" 'error\[weak-reuse-note\]'
git commit --quiet --allow-empty --message $'weak3\n\nReuse: not needed for this step'
expect 1 "negation filler fails" 'error\[weak-reuse-note\]'
git commit --quiet --allow-empty --message $'weak4\n\nReuse: only standard-library integer primitives'
expect 1 "hyphenated English prose filler fails" 'error\[weak-reuse-note\]'
git commit --quiet --allow-empty --message $'weak5\n\nReuse: only project-specific integer primitives'
expect 1 "arbitrary hyphenated prose filler fails" 'error\[weak-reuse-note\]'
git commit --quiet --allow-empty --message $'weak6\n\nReuse: tokio-inspired state machine'
expect 1 "allowlist prefix followed by hyphenated suffix fails" 'error\[weak-reuse-note\]'
git commit --quiet --allow-empty --message $'weak7\n\nReuse: mnesis-inspired state machine'
expect 1 "first-party family prefix with an invented suffix fails" 'error\[weak-reuse-note\]'
git commit --quiet --allow-empty --message $'note\n\nReuse: no crate parses this format; checked lib.rs'
expect 0 "a Reuse trailer naming a checked .rs file admits new production code"

branch; lines 5 production > app/src/small_mod.rs
git add . && git commit --quiet --message small_mod --trailer "Skills: $bombay_skill"
expect 1 "a small new production module without a reuse note fails" 'error\[reuse-note\]'
git commit --quiet --allow-empty --message $'crate\n\nReuse: keri-codec'
expect 0 "a published first-party crate name in Reuse admits a new module"

branch; lines 5 production > app/src/ext_mod.rs
printf '[package]\nname = "fixture-pkg"\ndefault-run = "demo"\n[package.metadata.release.dependencies]\nrelease-only = "1"\n[features]\nprotected-transport = []\n[dependencies]\n# package = "comment-only"\n' >> Cargo.toml
printf 'version = 4\n\n[[package]]\nname = "type-map"\nversion = "0.5.0"\n' > Cargo.lock
git add . && git commit --quiet --message ext_mod --trailer "Skills: $bombay_skill" --trailer 'Lanes: fixture manifest and module' --trailer 'Reuse: default-run'
expect 1 "a Cargo.toml package setting key does not count as a crate" 'error\[weak-reuse-note\]'
git commit --quiet --allow-empty --message 'feat_key' --trailer 'Reuse: protected-transport'
expect 1 "a Cargo.toml feature key does not count as a crate" 'error\[weak-reuse-note\]'
git commit --quiet --allow-empty --message 'metadata_key' --trailer 'Reuse: release-only'
expect 1 "a package.metadata dependencies key does not count as a crate" 'error\[weak-reuse-note\]'
git commit --quiet --allow-empty --message 'comment_key' --trailer 'Reuse: comment-only'
expect 1 "a commented package name does not count as a crate" 'error\[weak-reuse-note\]'
git commit --quiet --allow-empty --message 'real_dep' --trailer 'Reuse: type-map'
expect 0 "a hyphenated package resolved in Cargo.lock admits a new module"

branch; lines 5 production > app/src/crate_word.rs
printf 'version = 4\n\n[[package]]\nname = "syn"\nversion = "2.0.0"\n' > Cargo.lock
git add . && git commit --quiet --message crate_word --trailer "Skills: $bombay_skill" --trailer 'Lanes: fixture lockfile and module' --trailer 'Reuse: no crate fits'
expect 1 "crate followed by an unknown word does not count" 'error\[weak-reuse-note\]'
git commit --quiet --allow-empty --message 'whole_dep' --trailer 'Reuse: syn'
expect 0 "a whole Reuse trailer naming a locked crate admits a new module"

branch; lines 5 production > app/src/checked_ext.rs
git add . && git commit --quiet --message checked_ext --trailer "Skills: $bombay_skill" --trailer "Reuse: checked \`type-map\`; requires no-alloc lookup"
expect 0 "an explicit backticked crate reference in Reuse admits a new module"

branch; lines 81 production >> app/src/main.rs
git add . && git commit --quiet --message path_reuse --trailer "Skills: $bombay_skill" --trailer 'Reuse: bytes::Bytes'
expect 0 "a Rust path in Reuse admits production additions"

branch; lines 80 production >> app/src/main.rs
git add . && git commit --quiet --message edge --trailer "Skills: $bombay_skill"
expect 0 "extending an existing module at the 80-line threshold passes"

branch; mkdir -p .cargo
lines 5 domain >> "$domain_src"
printf '%s\n' '{}' > .cargo/domain-mutants-baseline.json
git add . && git commit --quiet --message 'Change domain code and its baseline' \
  --trailer "Skills: $bombay_skill $adr_doc"
expect 0 "domain code and its mutation baseline stay in one lane" '^step: '

branch; mkdir -p .cargo
printf '%s\n' '{}' > .cargo/domain-mutants-baseline.json
touch .cargo/config.toml
git add . && git commit --quiet --message 'Change the domain baseline and Cargo config'
expect 1 "the domain mutation baseline and Cargo config change two lanes" '^error\[one-lane\]'

for cargo_path in .cargo/config.toml .cargo/mutants-baseline.json; do
  branch; mkdir -p .cargo
  lines 5 domain >> "$domain_src"
  touch "$cargo_path"
  git add . && git commit --quiet --message "Change domain code and $cargo_path" \
    --trailer "Skills: $bombay_skill $adr_doc"
  expect 1 "domain code and $cargo_path change two lanes" '^error\[one-lane\]'
done

branch; lines 5 wire >> "$domain_src"; lines 5 zenoh >> "$zenoh_src"
git add . && git commit --quiet --message both --trailer "Skills: $bombay_skill $adr_doc $sec_skill"
expect 1 "a step in two lanes fails" 'error\[one-lane\]'
git commit --quiet --allow-empty --message $'shared\n\nLanes: one contract rename needs both consumers'
expect 0 "a Lanes trailer admits a shared change"

branch; lines 5 wire >> "$domain_src"; lines 5 zenoh >> "$zenoh_src"
git add . && git commit --quiet --message 'Change both lanes' \
  --trailer 'Lanes: one contract rename needs both consumers' --trailer "Skills: $bombay_skill, $adr_doc"
expect 1 "a shared change also needs security skill for zenoh" "^error\\[skills-routed\\].*$sec_skill" '^error\[one-lane\]'
git commit --quiet --allow-empty --message 'Name all three paths' --trailer "Skills: $bombay_skill, $adr_doc, $sec_skill"
expect 0 "one commit with all three Skills paths admits a shared change" '^step: '

branch; mkdir -p crates/bombay/src/local .agents
lines 5 runtime >> crates/bombay/src/local/mod.rs; echo "changed rule" >> AGENTS.md
git add . && git commit --quiet --message rules --trailer "Skills: $bombay_skill"
expect 1 "a step that changes rule files and code fails" 'error\[rules-alone\]'
git commit --quiet --allow-empty --message $'pair\n\nRules: the complexity rule and its last offender change together'
expect 0 "a Rules trailer admits a paired change"

branch; echo "changed rule" >> AGENTS.md; lines 5 doc >> notes.md
git add . && git commit --quiet --message rules-only
expect 0 "a step that changes only rule files passes"

branch; git rm --quiet app/tests/score.rs
git commit --quiet --message 'Delete an assertion'
expect_exact 1 "a deleted assertion needs an Oracle trailer" "$(oracle_error 1 0 app/tests/score.rs)"
git commit --quiet --allow-empty --message $'Mention an oracle in prose\n\nOracle: this line is in the body\n\nEnd of the body.'
expect 1 "a line in the commit body cannot admit the deletion" '^error\[oracle-stated\]'
git commit --quiet --allow-empty --message $'Explain the change\n\nOracle: the old expectation was wrong'
git commit --quiet --allow-empty --message 'Finish the step'
expect_exact 0 "an Oracle trailer admits the deletion" \
  $'step: 2 changed Rust lines, 0 added production lines\nstep: test assertions removed=1 changed=0 (Oracle: the old expectation was wrong)'

branch; git rm --quiet app/tests/score.rs
git commit --quiet --message 'Remove the original test'
printf '%s\n' 'const DESTINATION: bool = true;' '    assert_eq!(score(), 1);' > app/test.rs
git add . && git commit --quiet --message 'Move the assertion into a new test'
expect 0 "an assertion moved across files and commits passes" '^step: ' '[Oo]racle'

branch; printf '%s\n' '// The score check.' '    assert_eq!(score(), 2);' > app/tests/score.rs
git add . && git commit --quiet --message 'Change the expected value'
expect_exact 1 "changing an expected value needs an Oracle trailer" "$(oracle_error 0 1 app/tests/score.rs)"

branch; sed -i 's/^        1$/        2/' app/tests/multiline.rs
git add . && git commit --quiet --message 'Change the expected value on a continuation line'
expect_exact 1 "changing a continuation line needs an Oracle trailer" \
  "$(oracle_error 0 1 app/tests/multiline.rs)"

added_path='{"paths": {"/old": {"get": {}}, "/kept": {"get": {}}, "/new": {"post": {}}}}'
branch; write_count "$health" 8
git add . && git commit --quiet --message 'Raise the OpenAPI path count by one' --trailer "Skills: $bombay_skill"
expect_exact 1 "a rise without a snapshot change needs a trailer" "$(oracle_error 0 1 "$health")"
write_snapshot "$added_path"
git add . && git commit --quiet --message 'Add one path to the snapshot'
expect_exact 0 "one added path in a later commit authorizes the rise on the branch" \
  'step: 2 changed Rust lines, 0 added production lines'

branch; write_count "$health" 9; write_snapshot "$added_path"
git add . && git commit --quiet --message 'Raise the count by two and add one path' --trailer "Skills: $bombay_skill"
expect_exact 1 "a rise greater than the path addition needs a trailer" "$(oracle_error 0 1 "$health")"

branch; write_count "$health" 6; write_snapshot "$added_path"
git add . && git commit --quiet --message 'Lower the count despite adding a path' --trailer "Skills: $bombay_skill"
expect_exact 1 "a fall needs a trailer" "$(oracle_error 0 1 "$health")"

branch; write_count "$other" 8; write_snapshot "$added_path"
git add . && git commit --quiet --message 'Raise the same count in another test' --trailer "Skills: $bombay_skill"
expect_exact 1 "the same assertion in another file needs a trailer" "$(oracle_error 0 1 "$other")"

branch; write_count "$health" 8; write_snapshot '{"paths": {"/kept": {"get": {}}, "/new": {"post": {}}}}'
git add . && git commit --quiet --message 'Raise the count and replace a path' --trailer "Skills: $bombay_skill"
expect_exact 1 "an added and a removed path need a trailer" "$(oracle_error 0 1 "$health")"

branch; write_count "$health" 8; write_snapshot '{"paths":'
git add . && git commit --quiet --message 'Raise the count with an unreadable snapshot' --trailer "Skills: $bombay_skill"
expect_exact 1 "an unreadable snapshot needs a trailer" "$(oracle_error 0 1 "$health")"

branch; sed -i 's/value < 10/value < 9/' app/tests/properties.rs
sed -i 's/value, 1/value, 2/' app/tests/macros.rs
git add . && git commit --quiet --message 'Change assertions inside macro bodies'
expect_exact 0 "unseen bodies print one note and do not require a trailer" \
  $'note: app/tests/macros.rs app/tests/properties.rs hold proptest or macro bodies that this check does not read\nstep: 4 changed Rust lines, 0 added production lines'

branch; printf '%s\n' '    assert_eq!(score(), 2);' > app/tests/new.rs
git add . && git commit --quiet --message 'Add an assertion in a new test file'
expect_exact 0 "a new test passes silently" 'step: 1 changed Rust lines, 0 added production lines'

branch; printf '%s\n' 'fn main() {}' > app/src/main.rs
git add . && git commit --quiet --message 'Change production code only'
mkdir "$work/bin"
printf '#!%s\n' "$BASH" > "$work/bin/jq"
cat >> "$work/bin/jq" <<'BASH'
echo 'step-test: the oracle scan ran' >&2
exit 99
BASH
chmod +x "$work/bin/jq"
PATH="$work/bin:$PATH" \
  expect_exact 0 "production-only changes skip the oracle scan" \
    'step: 4 changed Rust lines, 1 added production lines'

branch; printf '%s\n' 'fn main() {}' > app/src/main.rs
printf '%s\n' '// Check the initial score.' '    assert_eq!(score(), 1);' > app/tests/score.rs
git add . && git commit --quiet --message 'Edit a test comment and remove a production assertion'
expect 0 "only assertions in test files count" '^step: ' '[Oo]racle'

branch; printf '%s\n' '    assert!(another_check());' >> app/tests/score.rs
git add . && git commit --quiet --message 'Advance the base with a new assertion'
git branch advanced
branch; echo "step notes" > notes.md
git add . && git commit --quiet --message 'Change a document on the branch'
compare_base=advanced expect 0 "the branch uses the merge base" '^step: ' '[Oo]racle'

# --- Skills routing self-tests (#1363) ---
branch; printf '%s\n' 'pub mod state;' > "$contract"
git add "$contract" && git commit --quiet --message 'Add one line of shared Rust'
expect 1 "one shared Rust line needs the Bombay code rules" "^error\[skills-routed\].*$bombay_only_skill"
git commit --quiet --allow-empty --message "Mention a skill in prose" --message "Skills: $bombay_skill" --message "End of the body."
expect 1 "a Skills line in the commit body does not count" "^error\[skills-routed\].*$bombay_only_skill"
git commit --quiet --allow-empty --message 'Name a backup path' --trailer "Skills: $ponytail_skill $bombay_only_skill.bak"
expect 1 "a path with a suffix does not count" "^error\[skills-routed\].*$bombay_only_skill"
git commit --quiet --allow-empty --message 'Omit ponytail skill' --trailer "Skills: $bombay_only_skill"
expect 1 "omitting ponytail fails" "^error\[skills-routed\].*$ponytail_skill"
git commit --quiet --allow-empty --message 'Name ponytail and Bombay code rules' --trailer "Skills: $bombay_skill"
expect_exact 0 "a matching Skills trailer admits the shared change" 'step: 1 changed Rust lines, 1 added production lines'

domain_skills_error=$(cat <<EXPECTED
error[skills-routed]: one commit must name all required Skills paths: $bombay_skill $adr_doc
note: Source: AGENTS.md, Workflow and .agents/project.md, Route by the work.
      Fix: read the required paths and add this trailer to one commit:
      Skills: $bombay_skill $adr_doc
EXPECTED
)
branch; printf '%s\n' 'pub const READY: u8 = 1;' > "$domain_src"
git add . && git commit --quiet --message 'Change Domain source'
expect_exact 1 "the diagnostic lists all required paths and the fix" "$domain_skills_error"
git commit --quiet --amend --no-edit --trailer "Skills: ./$ponytail_skill ./$bombay_only_skill"
expect 1 "Domain source also needs ADR 0001" "^error\[skills-routed\].*$adr_doc"
git commit --quiet --allow-empty --message 'Name ADR 0001' --trailer "Skills: ./$adr_doc"
expect 1 "splitting Skills across two commits fails" '^error\[skills-routed\]'
git commit --quiet --allow-empty --message 'Name all Domain paths' --trailer "Skills: ./$ponytail_skill ./$bombay_only_skill ./$adr_doc"
expect_exact 0 "one commit names all Domain paths with ./ prefixes" 'step: 2 changed Rust lines, 1 added production lines'

branch; printf '%s\n' 'pub const READY: u8 = 1;' > "$domain_src"
git add "$domain_src" && git commit --quiet --message 'Edit Domain source without Skills'
git restore --source=main -- "$domain_src"
git add "$domain_src" && git commit --quiet --message 'Restore Domain source'
expect_exact 1 "editing then restoring Domain source needs all Skills paths" "$domain_skills_error"
git commit --quiet --allow-empty --message 'Name all Domain paths' --trailer "Skills: $bombay_skill $adr_doc"
expect_exact 0 "all Skills paths admit an edit followed by a restore" 'step: 0 changed Rust lines, 0 added production lines'

branch; printf '%s\n' 'pub const READY: u8 = 1;' > "$axum_src"
git add . && git commit --quiet --message 'Name Axum paths separated by a comma' --trailer "Skills: $ponytail_skill,$bombay_only_skill,$axum_skill"
expect_exact 0 "commas can separate paths without spaces" 'step: 2 changed Rust lines, 1 added production lines'

# --- Hard AST signature & test-unreachable self-tests (#1346) ---
session=crates/bombay-runtime/src/session.rs
admission=crates/bombay-runtime/tests/session.rs

branch; mkdir -p "$(dirname "$session")"
cat > "$session" <<'RUST'
trait Session {
    fn admit((a, b): (u8, u8));
}
// ast-grep-ignore
fn from((a, b): (u8, u8)) {}
RUST
git add . && git commit --quiet --message 'Pack parameters in a trait and a free function' --trailer "Skills: $bombay_skill"
expect 1 "a trait signature cannot pack tuple parameters" "^error\[signature-design\]: tuple-parameter-packing at $session:2 (admit)$"
expect 1 "a free function named from is still checked" "^error\[signature-design\]: tuple-parameter-packing at $session:5 (from)$"

cat > "$session" <<'RUST'
impl From<(u8, u8)> for Pair {
    fn from(#[allow(unused)] (a, b): (u8, u8)) -> Self { Self { a, b } }
}
impl ::core::convert::/* standard */ TryFrom<(u8, u8)> for OtherPair {
    type Error = Error;
    fn try_from((a, b): (u8, u8)) -> Result<Self, Error> { Ok(Self { a, b }) }
}
impl std::prelude::v1::From::<(u8, u8)> for model::ThirdPair {
    fn from((a, b): (u8, u8)) -> Self { Self { a, b } }
}
impl<Item> ::std::prelude::rust_2021::TryFrom::<(Item, Item)> for FourthPair<Item> {
    type Error = Error;
    fn try_from((a, b): (Item, Item)) -> Result<Self, Error> { Ok(Self { a, b }) }
}
RUST
git add . && git commit --quiet --message 'Destructure tuple input in standard conversions' --trailer "Skills: $bombay_skill"
expect_exact 0 "From and TryFrom can destructure their single argument" 'step: 14 changed Rust lines, 14 added production lines'

cat > "$session" <<'RUST'
fn queued(a: impl FnOnce(), b: impl AsyncFnOnce(), c: &dyn FnMut()) {}
fn bounds<F1, F2, F3>(a: F1, b: &F2, c: Box<F3>)
where F1: FnOnce(), F2: FnMut(), F3: Fn() {}
trait Session {
    fn inline<Open: FnOnce(), Close>(a: Open, b: Close, c: impl Fn())
    where Close: for<'a> Fn(&'a u8);
}
fn packed((a, (b, c)): (impl FnOnce(), (impl FnMut(), impl Fn()))) {}
fn associated<Port: Factory>(a: Port::Callback, b: Port::Callback, c: Port::Callback)
where for<'a> Port::Callback: Fn(&'a str) {}
fn optional(a: Option<(u8, impl Fn())>, b: impl Fn(), c: impl Fn()) {}
fn grouped<Callback>(a: Callback, b: Callback, c: Callback) where (Callback): (Fn()) {}
RUST
git add . && git commit --quiet --message 'Pass three callbacks by several routes' --trailer "Skills: $bombay_skill"
expect 1 "three impl and dyn callbacks fail" "^error\[signature-design\]: callback-soup at $session:1 (queued)$"
expect 1 "three where-bounded callbacks fail" "^error\[signature-design\]: callback-soup at $session:2 (bounds)$"
expect 1 "inline and higher-ranked bounds count in trait signatures" "^error\[signature-design\]: callback-soup at $session:5 (inline)$"
expect 1 "callbacks packed into a nested tuple count separately" "^error\[signature-design\]: callback-soup at $session:8 (packed)$"
expect 1 "a where bound on a named associated type counts" "^error\[signature-design\]: callback-soup at $session:9 (associated)$"
expect 1 "an optional tuple still carries a callback" "^error\[signature-design\]: callback-soup at $session:11 (optional)$"
expect 1 "parentheses do not hide a closure bound" "^error\[signature-design\]: callback-soup at $session:12 (grouped)$"

cat > "$session" <<'RUST'
fn two<F1, F2, Unused>(a: F1, b: F2)
where F1: FnOnce() + Send, F2: FnMut(), Unused: Fn() {}
fn nested(a: impl Fn() -> &'static dyn Fn(), b: &dyn Fn(), c: fn() -> &'static dyn Fn()) {}
fn repeated<Callback: Fn()>(a: Callback, b: Callback) {}
fn marker<Callback: Fn()>(a: Callback, b: Callback, c: &std::marker::PhantomData<Callback>) {}
fn reader<Callback: Fn()>(a: Callback, b: Callback, c: impl AsRef<Callback>) {}
fn grouped_impl<Callback: Fn()>(a: Callback, b: Callback, c: impl (AsRef<Callback>)) {}
fn grouped_dyn<Callback: Fn()>(a: Callback, b: Callback, c: &dyn (AsRef<Callback>)) {}
fn ranked_dyn<Callback: Fn()>(a: Callback, b: Callback, c: &dyn for<'a> AsRef<&'a Callback>) {}
RUST
git add . && git commit --quiet --message 'Pass two callable values' --trailer "Skills: $bombay_skill"
expect_exact 0 "two callbacks pass and unused, nested and fn-pointer types do not count" \
  'step: 9 changed Rust lines, 9 added production lines'

cat > "$session" <<'RUST'
pub fn admit_controls<H, T, S, R, E>() {}
pub async fn start_inputs<'a, S, H, B, P, D, E>() {}
struct Packed<A, B, C>(A, B, C);
enum Reply<D, E, F> { Data(D, E, F) }
trait Request<r#G, r#H, r#I> {}
RUST
git add . && git commit --quiet --message 'Declare single-letter type parameters' --trailer "Skills: $bombay_skill"
expect 1 "admit_controls has too many unnamed types" "^error\[signature-design\]: single-letter-generics at $session:1 (admit_controls)$"
expect 1 "start_inputs has too many unnamed types" "^error\[signature-design\]: single-letter-generics at $session:2 (start_inputs)$"
expect 1 "struct type parameters are checked" "^error\[signature-design\]: single-letter-generics at $session:3 (Packed)$"
expect 1 "enum type parameters are checked" "^error\[signature-design\]: single-letter-generics at $session:4 (Reply)$"
expect 1 "trait type parameters are checked" "^error\[signature-design\]: single-letter-generics at $session:5 (Request)$"

cat > "$session" <<'RUST'
pub fn ordinary<'a, T, E, const X: usize>() {}
pub fn named<HoldProfile, Transition, RestrictionsError>() {}
RUST
git add . && git commit --quiet --message 'Give types domain names' --trailer "Skills: $bombay_skill"
expect_exact 0 "two letters, lifetimes, consts and domain names pass" \
  'step: 2 changed Rust lines, 2 added production lines'

cat > "$session" <<'RUST'
pub fn plain() -> Result<(Option<u32>, u32), Err> { todo!() }
pub async fn qualified() -> std::result::Result</* ok */ (u8, u8), Err> { todo!() }
pub fn parenthesized() -> (Result<((u8, u8) /* group */), Err>) { todo!() }
pub fn turbofish() -> Result::<(u8, u8), Err> { todo!() }
pub fn qualified_turbofish() -> ::core::result::Result::<(u8, u8), Err> { todo!() }
pub fn grouped_turbofish() -> (Result::<(u8, u8), Err>) { todo!() }
pub fn non_execute_pair() -> Result<(impl core::future::Future<Output = ()>, impl core::future::Future<Output = u8>), Err> { Ok((async {}, async { 1 })) }
pub fn execute() -> Result<(impl core::future::Future<Output = ()>, impl core::future::Future<Output = u8>), Err> { todo!() }
impl App {
    pub fn execute() -> Result<(impl Copy, impl Clone), Err> { todo!() }
    pub fn execute_with() -> Result<(u8, u8), Err> { todo!() }
    pub fn execute_axum() -> Result<(impl core::future::Future<Output = ()>, impl core::future::Future<Output = ()>, impl core::future::Future<Output = ()>), Err> { todo!() }
}
impl OtherApp {
    pub fn execute() -> Result<(impl Future<Output = ()>, impl AsRef<dyn Future<Output = u8>>), Err> { todo!() }
    pub fn execute_with() -> Result<(impl app::future::Future<Output = ()> + Send, impl Future<Output = u8>), Err> { todo!() }
    fn start() {
        pub fn execute_axum() -> Result<(impl Future<Output = ()>, impl Future<Output = u8>), Err> { todo!() }
    }
}
use core::iter::Iterator as Future;
impl AliasApp {
    pub fn execute() -> Result<(impl Future<Item = u8>, impl Future<Item = u8>), Err> { Ok((0..1, 0..1)) }
    pub fn execute_with() -> Result<(impl Future<Item: Copy>, impl Future<Item: Copy>), Err> { Ok((0..1, 0..1)) }
}
RUST
git add . && git commit --quiet --message 'Return public result tuples' --trailer "Skills: $bombay_skill"
expect 1 "an Ok tuple fails in a public function" "^error\[signature-design\]: pub-result-tuple at $session:1 (plain)$"
expect 1 "a qualified Result tuple fails in a public async function" "^error\[signature-design\]: pub-result-tuple at $session:2 (qualified)$"
expect 1 "extra parentheses leave the public tuple unchanged" "^error\[signature-design\]: pub-result-tuple at $session:3 (parenthesized)$"
expect 1 "a turbofish leaves the public tuple unchanged" "^error\[signature-design\]: pub-result-tuple at $session:4 (turbofish)$"
expect 1 "a qualified turbofish leaves the public tuple unchanged" "^error\[signature-design\]: pub-result-tuple at $session:5 (qualified_turbofish)$"
expect 1 "parentheses around a turbofish leave the public tuple unchanged" "^error\[signature-design\]: pub-result-tuple at $session:6 (grouped_turbofish)$"
expect 1 "non-execute impl Future tuple still fails" "^error\[signature-design\]: pub-result-tuple at $session:7 (non_execute_pair)$"
expect 1 "a free execute function cannot return an execution pair" "^error\[signature-design\]: pub-result-tuple at $session:8 (execute)$"
expect 1 "opaque non-Future types cannot form an execution pair" "^error\[signature-design\]: pub-result-tuple at $session:10 (execute)$"
expect 1 "concrete types cannot form an execution pair" "^error\[signature-design\]: pub-result-tuple at $session:11 (execute_with)$"
expect 1 "three futures cannot form an execution pair" "^error\[signature-design\]: pub-result-tuple at $session:12 (execute_axum)$"
expect 1 "a Future nested in another trait bound does not count" "^error\[signature-design\]: pub-result-tuple at $session:15 (execute)$"
expect 1 "a qualified Future outside core and std does not count" "^error\[signature-design\]: pub-result-tuple at $session:16 (execute_with)$"
expect 1 "a function nested inside a method is still a free function" "^error\[signature-design\]: pub-result-tuple at $session:18 (execute_axum)$"
expect 1 "an unrelated trait renamed Future does not count" "^error\[signature-design\]: pub-result-tuple at $session:23 (execute)$"
expect 1 "an Item bound does not describe Future's Output" "^error\[signature-design\]: pub-result-tuple at $session:24 (execute_with)$"

cat > "$session" <<'RUST'
pub fn ok_unit() -> Result<(), Err> { todo!() }
pub fn one_field() -> Result<(u8, /* trailing comment */), Err> { todo!() }
pub fn one_tuple_field() -> Result<((u8, u8),), Err> { todo!() }
fn private_tuple() -> Result<(u8, u8), Err> { todo!() }
pub(crate) fn crate_tuple() -> Result<(u8, u8), Err> { todo!() }
pub fn named() -> Result<Admitted, Err> { todo!() }
pub fn error_tuple() -> Result<u8, (u8, u8)> { todo!() }
pub fn turbofish_unit() -> Result::<(), Err> { todo!() }
impl App {
    pub fn execute_axum() -> Result<(impl core::future::Future<Output = ()>, impl Future<Output = u8>), Err> { Ok((async {}, async { 1 })) }
    pub fn execute_with() -> Result<(impl ::std::future::Future<Output = ()> + Send, impl Send + (Future<Output = u8>)), Err> { Ok((async {}, async { 1 })) }
    pub fn execute() -> Result<((impl (Future<Output = ()>) + Send), impl std::future::Future<Output: Copy>), Err> { Ok((async {}, async { 1u8 })) }
}
RUST
git add . && git commit --quiet --message 'Keep named and local results' --trailer "Skills: $bombay_skill"
expect_exact 0 "execution methods may return exactly two Future implementations" \
  'step: 13 changed Rust lines, 13 added production lines'

git checkout --quiet main
mkdir -p "$(dirname "$session")" "$(dirname "$admission")"
cat > "$session" <<'RUST'
pub fn legacy<A, B, C>() {
    keep();
    remove();
}
fn clean() {}
RUST
cat > "$admission" <<'RUST'
fn legacy() { unreachable!("unused"); }
RUST
git add . && git commit --quiet --message 'Keep legacy code and tests on main'

branch; sed -i 's/fn clean() {}/fn clean() { keep(); }/' "$session"
cat >> "$session" <<'RUST'
#[cfg(test)]
#[allow(dead_code)]
mod tests {
    fn helper((a, b): (u8, u8)) {}
}
RUST
git add . && git commit --quiet --message 'Edit a clean function and add an inline test module' --trailer "Skills: $bombay_skill"
expect_exact 0 "untouched legacy functions and inline test modules are skipped" \
  'step: 7 changed Rust lines, 6 added production lines'
{ printf '%s\n' '// Session entry points.'; cat "$session"; } > "$work/preamble"
mv "$work/preamble" "$session"
git add . && git commit --quiet --message 'Add a comment above the legacy function'
git config diff.interHunkContext 50
expect_exact 0 "Git context between hunks does not touch legacy code" \
  'step: 8 changed Rust lines, 7 added production lines'
git config --unset diff.interHunkContext
sed -i 's/^    keep();/    changed();/' "$session"
git add . && git commit --quiet --message 'Edit the body of the legacy function'
expect_exact 1 "a body hunk intersects the whole legacy function" \
  "error[signature-design]: single-letter-generics at $session:2 (legacy)
note: See bombay.md, Signature & Module Integrity. Use concrete domain types or name each type parameter for the role it serves."

branch; sed -i '/^    remove();$/d' "$session"
git add . && git commit --quiet --message 'Delete one line without adding any' --trailer "Skills: $bombay_skill"
expect_exact 0 "pure deletion does not touch a legacy signature" 'step: 1 changed Rust lines, 0 added production lines'

branch; renamed=${session%.rs}-renamed.rs
git mv "$session" "$renamed"
git commit --quiet --message 'Move a legacy source file' --trailer "Skills: $bombay_skill"
expect_exact 0 "pure rename does not touch a legacy signature" 'step: 0 changed Rust lines, 0 added production lines'
sed -i 's/fn clean() {}/fn clean() { keep(); }/' "$renamed"
git add . && git commit --quiet --message 'Edit a clean function in the renamed file'
expect_exact 0 "an edited rename compares the old and new source" 'step: 2 changed Rust lines, 1 added production lines'

branch; cat >> "$admission" <<'RUST'
// ast-grep-ignore
fn new() { std::unreachable!("no check"); }
RUST
git add . && git commit --quiet --message 'Add a dummy callback to tests' --trailer "Skills: $bombay_skill"
expect_exact 1 "unreachable calls cannot rise even with a suppression" \
  $'error[test-unreachable]: test unreachable!() calls rose from 1 to 2 in changed test files\nnote: See bombay.md, Tests. Use a stateful fake or assert the expected variant.'

branch; cat >> "$admission" <<'RUST'
fn nested() {
    assert_eq!(Some(1u8).unwrap_or_else(|| unreachable /* name */ !()), 1);
}
RUST
git add . && git commit --quiet --message 'Add a dummy callback inside an assertion' --trailer "Skills: $bombay_skill"
expect 1 "an outer macro does not hide a nested call" \
  '^error\[test-unreachable\]: test unreachable!() calls rose from 1 to 2 in changed test files$'

branch; cat >> "$admission" <<'RUST'
macro_rules! on_close {
    () => { || unreachable!() };
    (unreachable!()) => { || () };
    ($($name:ident),+) => { $(let $name = || unreachable!();)* };
}
fn example() { let _callback = on_close!(); }
RUST
git add . && git commit --quiet --message 'Add a dummy callback to a macro expansion body' --trailer "Skills: $bombay_skill"
expect 1 "macro expansion calls and repetitions count and a macro pattern does not" \
  '^error\[test-unreachable\]: test unreachable!() calls rose from 1 to 3 in changed test files$'

branch; cat >> "$admission" <<'RUST'
// unreachable!("comment");
/* unreachable!("block comment"); */
const MESSAGE: &str = "unreachable!(\"string\")";
fn nested_text() { assert_eq!(r#"unreachable!()"#, /* unreachable!() */ MESSAGE); }
RUST
git add . && git commit --quiet --message 'Add only text that resembles a macro call' --trailer "Skills: $bombay_skill"
expect_exact 0 "comments and strings do not raise the count" 'step: 4 changed Rust lines, 0 added production lines'
sed -i '/^fn legacy()/d' "$admission"
git add . && git commit --quiet --message 'Remove a dummy callback'
expect_exact 0 "a lower count passes" 'step: 5 changed Rust lines, 0 added production lines'

branch; mkdir -p crates/contracts/tests
git mv "$admission" crates/contracts/tests/moved.rs
git commit --quiet --message 'Move a test between scanned scopes' --trailer "Skills: $bombay_skill"
expect_exact 0 "moving a test preserves the count" 'step: 0 changed Rust lines, 0 added production lines'

branch; cat >> "$session" <<'RUST'
fn bad_atomic(flag: &std::sync::atomic::AtomicUsize) -> usize {
    flag.load(Ordering::SeqCst)
}
RUST
git add . && git commit --quiet --message 'Add SeqCst without justification' --trailer "Skills: $bombay_skill"
expect 1 "fitness ratchet blocks new Ordering::SeqCst in crates/" 'error\[design-ratchet\]'
git commit --quiet --allow-empty --message $'justify\n\nDesign: linearizable hardware fence proof in ADR'
expect 0 "Design trailer admits an explicit fitness exception"

# --- Hidden DTO gates (#570) ---
dto=crates/bombay-runtime/src/dto.rs
inner=crates/bombay-runtime/src/inner.rs
dto_note='note: See bombay.md, Signature & Module Integrity.'

branch; mkdir -p "$(dirname "$dto")"
cat > "$dto" <<'RUST'
#[allow(type_complexity, dead_code)]
#[deny(clippy::type_complexity)]
struct Callbacks {
    unit: (),
    cb: &'static dyn Fn(u8, u16) -> u32,
    ptr: fn(u8, u16) -> u32,
    one: (u8,),
    grouped: (u8),
    marker: PhantomData<(u8, u16)>,
}
fn first_two(t: (u8, u16)) -> u16 { u16::from(t.0) + t.1 }
struct Split(u8, u16);
enum Flat { Split(u8, u16), Call(fn((u8, u16)) -> u8) }
RUST
git add . && git commit --quiet --message 'Add unit, callback and marker fields' --trailer "Skills: $bombay_skill"
expect_exact 0 "unit, callback, one-value, marker and scalar unnamed fields and shallow indexes pass" \
  'step: 13 changed Rust lines, 13 added production lines'

branch; mkdir -p "$(dirname "$dto")"
cat > "$dto" <<'RUST'
pub struct Pair {
    pub pair: (u8, u16),
}
struct Wire {
    id: u8,
    wire: Option<(Vec<u8>, Vec<u8>)>,
}
struct Envelope(u8, Option<(u8, u16)>);
enum Event { Batch(u8, (u8, u16)) }
#[cfg(/* unit */ test)]
mod tests { struct T { p: (u8, u16) } }
RUST
git add . && git commit --quiet --message 'Add positional tuple fields' --trailer "Skills: $bombay_skill"
expect 1 "a tuple field fails" "^error\[signature-design\]: tuple-struct-field at $dto:1 (pair)$"
expect 1 "a tuple inside an Option fails" "^error\[signature-design\]: tuple-struct-field at $dto:4 (wire)$"
expect 1 "the tuple field message names the fix" \
  "^$dto_note Group cohesive values in a named struct instead of a positional tuple field.$"
expect 1 "a later unnamed tuple field fails" "^error\[signature-design\]: tuple-struct-field at $dto:8 (Envelope)$"
expect 1 "a later unnamed tuple field of a variant fails" "^error\[signature-design\]: tuple-struct-field at $dto:9 (Batch)$"
expect 1 "a tuple field in a commented cfg(test) module is skipped" '' 'tuple-struct-field at [^ ]*:11'
expect 1 "tuple fields cannot rise outside a commented cfg(test) module" '^  tuple-struct-field: 0 -> 4 (+4)$'
git commit --quiet --allow-empty --message $'Explain the tuples\n\nDesign: pairs are wire framing'
expect 1 "a Design trailer does not admit a touched tuple field" \
  "^error\[signature-design\]: tuple-struct-field at $dto:1 (pair)$" 'design-ratchet'

branch; mkdir -p "$(dirname "$dto")"
cat > "$dto" <<'RUST'
#[expect(clippy::type_complexity, reason = "legacy")]
fn complex() {}
#[must_use]
#[allow(
    dead_code,
    clippy :: too_many_arguments,
)]
fn wide() {}
#[cfg_attr(test, expect(clippy::type_complexity))]
fn conditional() {}
#[r#allow /* c1 */ (r#clippy /* c2 */ :: /* c3 */ r#type_complexity)]
fn commented() {}
RUST
printf '%s\n' '#![allow(clippy::too_many_arguments)]' 'fn module() {}' > "$inner"
git add . && git commit --quiet --message 'Suppress hidden DTO lints' --trailer "Skills: $bombay_skill"
expect 1 "an expect of type_complexity fails" "^error\[signature-design\]: suppressed-dto-lint at $dto:1 (type_complexity)$"
expect 1 "an allow of too_many_arguments below another attribute fails" \
  "^error\[signature-design\]: suppressed-dto-lint at $dto:4 (too_many_arguments)$"
expect 1 "a cfg_attr suppression fails" "^error\[signature-design\]: suppressed-dto-lint at $dto:9 (type_complexity)$"
expect 1 "a commented raw-identifier suppression fails" "^error\[signature-design\]: suppressed-dto-lint at $dto:11 (type_complexity)$"
expect 1 "an inner attribute suppression fails" "^error\[signature-design\]: suppressed-dto-lint at $inner:1 (too_many_arguments)$"
expect 1 "the suppression message names the fix" \
  "^$dto_note Extract a named domain struct or type instead of suppressing clippy::type_complexity or clippy::too_many_arguments.$"
expect 1 "type_complexity suppressions cannot rise" '^  type-complexity-suppression: 0 -> 3 (+3)$'
expect 1 "too_many_arguments suppressions cannot rise" '^  too-many-arguments-suppression: 0 -> 2 (+2)$'

branch; mkdir -p "$(dirname "$dto")"
printf 'const NUL: &str = "a\0b";\n// ast-grep-ignore: dto-tuple-index\nfn third(t: (u8, u8, u8)) -> u8 { t.2 }\n' > "$dto"
git add . && git commit --quiet --message 'Index a third tuple value' --trailer "Skills: $bombay_skill"
expect 1 "deep tuple indexes cannot rise even under ast-grep-ignore and NUL bytes" '^  deep-tuple-index: 0 -> 1 (+1)$'
git commit --quiet --allow-empty --message $'Explain the index\n\nDesign: fixed-width frame header'
expect 0 "a Design trailer admits a deep tuple index"

branch; mkdir -p "$(dirname "$dto")"
cat > "$dto" <<'RUST'
#[doc = stringify!(allow(clippy::type_complexity))]
#[cfg_attr(test, doc = stringify!(expect(clippy::too_many_arguments)))]
pub fn word() -> [u8; size_of::<(u16, u16)>()] {
    [0; 4]
}
struct Word(
    [u8; size_of::<(u16, u16)>()],
    std::marker:: /* marker */ PhantomData<(u8, u16)>,
);
RUST
git add . && git commit --quiet --message 'Document lint names and size constant arrays' --trailer "Skills: $bombay_skill"
expect_exact 0 "doc stringify macros, array lengths and commented PhantomData pass" \
  'step: 9 changed Rust lines, 9 added production lines'

branch; mkdir -p "$(dirname "$dto")"
printf 'fn outer() {\n    note!(#r#"""#);\342\200\250r#"""#;\n    // ast-grep-ignore: tuple-struct-field\n    struct Local((u8, u16));\n}\n' > "$dto"
git add . && git commit --quiet --message 'Add a local tuple struct after #r#"""# and U+2028 r#"""#' --trailer "Skills: $bombay_skill"
expect 1 "a local tuple struct after #r#\"\"\"#, U+2028 r#\"\"\"# and ast-grep-ignore fails" \
  "^error\[signature-design\]: tuple-struct-field at $dto:4 (Local)$"
expect 1 "local tuple struct increments the fitness counter" '^  tuple-struct-field: 0 -> 1 (+1)$'

branch; mkdir -p "$(dirname "$dto")"
printf 'fn main() {\n    let _ = (\047\303\251\047,\047"\047);\n    // ast-grep-ignore: tuple-struct-field\n    struct Local((u8, u16));\n}\n' > "$dto"
git add . && git commit --quiet --message 'Add a local tuple struct after an isolated UTF-8 char literal' --trailer "Skills: $bombay_skill"
expect 1 "an isolated UTF-8 char literal before '\"' does not hide ast-grep-ignore" \
  "^error\[signature-design\]: tuple-struct-field at $dto:4 (Local)$"

branch; mkdir -p "$(dirname "$dto")"
printf 'fn main() {\n    let _ = (\047\\u{4____________1}\047,\047"\047);\n    // ast-grep-ignore: tuple-struct-field\n    struct Local((u8, u16));\n}\n' > "$dto"
git add . && git commit --quiet --message 'Add a local tuple struct after a long Unicode escape char literal' --trailer "Skills: $bombay_skill"
expect 1 "a long \\u{...} char literal before '\"' does not hide ast-grep-ignore" \
  "^error\[signature-design\]: tuple-struct-field at $dto:4 (Local)$"

branch; mkdir -p "$(dirname "$dto")"
printf '#!/usr/bin/env -S rust-script # "\n// ast-grep-ignore: tuple-struct-field\nstruct Local((u8, u16));\n' > "$dto"
git add . && git commit --quiet --message 'Add a local tuple struct below a Rust shebang with a quote' --trailer "Skills: $bombay_skill"
expect 1 "a quote in a Rust shebang does not hide ast-grep-ignore" \
  "^error\[signature-design\]: tuple-struct-field at $dto:3 (Local)$"

branch; mkdir -p "$(dirname "$dto")"
printf '// note\0 /*\nstruct Example { pair: (u8, u16) }\nconst MARKER: &str = "ast-grep-ignore */";\n' > "$dto"
git add . && git commit --quiet --message 'Add a tuple struct after a NUL inside a line comment' --trailer "Skills: $bombay_skill"
expect 1 "a NUL inside a line comment does not hide the following struct from the gate" \
  "^error\[signature-design\]: tuple-struct-field at $dto:2 (pair)$"
expect 1 "a NUL inside a line comment does not hide the following struct from fitness" \
  '^  tuple-struct-field: 0 -> 1 (+1)$'

git checkout --quiet main
mkdir -p "$(dirname "$dto")"
cat > "$dto" <<'RUST'
struct Legacy {
    id: u8,
    pair: (u8, u16),
}
#[expect(clippy::type_complexity, reason = "legacy")]
fn complex() {
    keep();
}
fn clean() {}
RUST
git add . && git commit --quiet --message 'Keep legacy hidden DTOs on main'

branch; sed -i 's/fn clean() {}/fn clean() { keep(); }/' "$dto"
git add . && git commit --quiet --message 'Edit a clean function beside legacy DTOs' --trailer "Skills: $bombay_skill"
expect_exact 0 "untouched legacy tuple fields and suppressions are skipped" \
  'step: 2 changed Rust lines, 1 added production lines'
sed -i 's/^    id: u8,/    id: u16,/' "$dto"
git add . && git commit --quiet --message 'Edit another field of the legacy struct'
expect 1 "editing any field touches the struct with a tuple field" \
  "^error\[signature-design\]: tuple-struct-field at $dto:1 (pair)$" 'suppressed-dto-lint'
branch; sed -i 's/^    keep();/    changed();/' "$dto"
git add . && git commit --quiet --message 'Edit the body of a suppressed function' --trailer "Skills: $bombay_skill"
expect 1 "a body hunk touches the suppression of its function" \
  "^error\[signature-design\]: suppressed-dto-lint at $dto:5 (type_complexity)$" 'tuple-struct-field'

git checkout --quiet main
legacy=crates/bombay-runtime/src/legacy.rs
cat > "$legacy" <<'RUST'
#[cfg_attr(
    feature = "legacy",
    allow(clippy::type_complexity)
)]
fn gated() {}
mod framing {
    #![allow(clippy::too_many_arguments)]
    fn encode() {
        encode_frame();
    }
}
struct Bad {
    removed: u8,
    kept: (u8, u16),
}
fn doomed() {
    gone();
}
struct Good {
    pair: (u8, u16),
}
fn assemble(
    first: u8,
) {
    #![allow(clippy::too_many_arguments)]
}
RUST
git add . && git commit --quiet --message 'Keep gated, framed and tuple-field legacy items on main'
lint_note="$dto_note Extract a named domain struct or type instead of suppressing clippy::type_complexity or clippy::too_many_arguments."
field_note="$dto_note Group cohesive values in a named struct instead of a positional tuple field."

branch; sed -i 's/feature = "legacy"/feature = "archive"/' "$legacy"
git add . && git commit --quiet --message 'Edit a cfg_attr predicate' --trailer "Skills: $bombay_skill"
expect_exact 1 "editing a cfg_attr predicate touches its suppression" \
  "error[signature-design]: suppressed-dto-lint at $legacy:1 (type_complexity)
$lint_note"

branch; sed -i 's/encode_frame();/encode_header();/' "$legacy"
git add . && git commit --quiet --message 'Edit a function under an inner suppression' --trailer "Skills: $bombay_skill"
expect_exact 1 "editing a function in a module with an inner suppression touches it" \
  "error[signature-design]: suppressed-dto-lint at $legacy:6 (too_many_arguments)
$lint_note"

branch; sed -i '/^        encode_frame();$/d' "$legacy"
git add . && git commit --quiet --message 'Delete a line under an inner suppression' --trailer "Skills: $bombay_skill"
expect_exact 1 "deleting a line in a module with an inner suppression touches it" \
  "error[signature-design]: suppressed-dto-lint at $legacy:6 (too_many_arguments)
$lint_note"

branch; sed -i '/^    removed: u8,$/d' "$legacy"
git add . && git commit --quiet --message 'Delete a field beside a tuple field' --trailer "Skills: $bombay_skill"
expect_exact 1 "deleting a field touches the struct that keeps a tuple field" \
  "error[signature-design]: tuple-struct-field at $legacy:12 (kept)
$field_note"

branch; sed -i '/^fn doomed() {$/,/^}$/d' "$legacy"
git add . && git commit --quiet --message 'Delete a function between tuple-field structs' --trailer "Skills: $bombay_skill"
expect_exact 0 "deleting a whole item touches neither neighbour" \
  'step: 3 changed Rust lines, 0 added production lines'

branch; sed -i 's/^    first: u8,$/    first: u16,/' "$legacy"
git add . && git commit --quiet --message 'Edit a parameter of a function with an inner suppression' --trailer "Skills: $bombay_skill"
expect_exact 1 "editing the signature of a function with an inner suppression touches it" \
  "error[signature-design]: suppressed-dto-lint at $legacy:22 (too_many_arguments)
$lint_note"

git checkout --quiet main
pub_field=crates/bombay-runtime/src/pub_field.rs
file_wide=crates/bombay-runtime/src/file_wide.rs
cat > "$pub_field" <<'RUST'
struct PubField(
    #[allow(clippy::type_complexity)]
    pub Vec<
        Option<u8>,
    >,
);
RUST
cat > "$file_wide" <<'RUST'
#![allow(clippy::too_many_arguments)]
fn retained() {}
fn eof_gone() {}
RUST
git add . && git commit --quiet --message 'Keep suppressed public tuple-struct field and file-wide suppression on main'

branch; sed -i 's/Option<u8>/Option<u16>/' "$pub_field"
git add . && git commit --quiet --message 'Edit the type of a suppressed public unnamed field' --trailer "Skills: $bombay_skill"
expect_exact 1 "editing a suppressed public unnamed field type touches its suppression" \
  "error[signature-design]: suppressed-dto-lint at $pub_field:2 (type_complexity)
$lint_note"

branch; sed -i '/^fn eof_gone() {}$/d' "$file_wide"
git add . && git commit --quiet --message 'Delete the trailing function under a file-wide suppression' --trailer "Skills: $bombay_skill"
expect_exact 1 "deleting at EOF under a file-wide suppression touches it" \
  "error[signature-design]: suppressed-dto-lint at $file_wide:1 (too_many_arguments)
$lint_note"

git checkout --quiet main
outer_len=crates/bombay-runtime/src/outer_len.rs
cat > "$outer_len" <<'RUST'
struct OuterLen {
    id: u8,
    bytes: [u8; {
        struct Length((u8, u16));
        4
    }],
}
RUST
git add . && git commit --quiet --message 'Keep nested tuple struct inside array length on main'

branch; sed -i 's/^    id: u8,$/    id: u16,/' "$outer_len"
git add . && git commit --quiet --message 'Edit OuterLen without touching Length' --trailer "Skills: $bombay_skill"
expect_exact 0 "editing the outer struct does not blame its array-length inner struct" \
  'step: 2 changed Rust lines, 1 added production lines'

git checkout --quiet main
nul_legacy=crates/bombay-runtime/src/nul_legacy.rs
printf 'const NUL: &str = "a\0b";\nstruct NulLegacy {\n    id: u8,\n    pair: (u8, u16),\n}\n' > "$nul_legacy"
git add . && git commit --quiet --message 'Keep legacy tuple struct in a NUL-containing file on main'

branch; printf 'const NUL: &str = "a\0b";\nstruct NulLegacy {\n    id: u16,\n    pair: (u8, u16),\n}\n' > "$nul_legacy"
git add . && git commit --quiet --message 'Edit a sibling field in a NUL-containing file' --trailer "Skills: $bombay_skill"
expect_exact 1 "editing a NUL-containing file still runs the touched-item gate" \
  "error[signature-design]: tuple-struct-field at $nul_legacy:2 (pair)
$field_note"

branch; printf 'const NUL: &str = "a\0b";\nstatic A: Ordering = Ordering::SeqCst;' > crates/bombay-runtime/src/seq_a.rs
printf '%s\n' 'static B: Ordering = Ordering::SeqCst;' > crates/bombay-runtime/src/seq_b.rs
git add . && git commit --quiet --message 'Add fences in NUL and non-newline files' --trailer "Skills: $bombay_skill"
expect 1 "a NUL-containing file without a final newline still counts both fences" '^  seqcst-ordering: 0 -> 2 (+2)$'

git checkout --quiet main
paired=crates/bombay-runtime/src/paired_exec.rs
cat > "$paired" <<'RUST'
pub struct Runner;

impl Runner {
    #[expect(clippy::type_complexity)]
    pub fn execute_with(
        self,
    ) -> ::core::result::Result<
        (
            impl ::core::future::Future<Output = ()>,
            impl ::core::future::Future<Output = u8>,
        ),
        u8,
    > {
        Ok((async {}, async { 1 }))
    }

    #[expect(clippy::type_complexity)]
    pub(crate) fn execute_with_entities_invocation(
        self,
    ) -> ::core::result::Result<
        (
            impl ::core::future::Future<Output = ()>,
            (
                impl ::core::future::Future<Output = u8>,
                impl ::core::future::Future<Output = u16>,
            ),
        ),
        u8,
    > {
        Ok((async {}, (async { 1 }, async { 2 })))
    }
}
RUST
git add . && git commit --quiet --message 'Keep rooted paired execution methods on main'

branch; sed -i 's/async { 1 }/async { 3 }/g' "$paired"
git add . && git commit --quiet --message 'Edit paired execution method bodies' --trailer "Skills: $bombay_skill"
expect_exact 0 "rooted paired execution methods keep pre-existing type_complexity suppressions" \
  'step: 4 changed Rust lines, 2 added production lines'

branch; sed -i '0,/#\[expect(clippy::type_complexity)\]/s//#[expect(clippy::type_complexity, clippy::too_many_arguments)]/' "$paired"
git add . && git commit --quiet --message 'Add too_many_arguments alongside type_complexity on execute_with' --trailer "Skills: $bombay_skill"
expect_exact 1 "too_many_arguments in the same attribute on execute_with is still rejected" \
  "error[signature-design]: suppressed-dto-lint at $paired:4 (too_many_arguments)
$lint_note
error[design-ratchet]: book-grounded AST fitness regressions detected in crates/:
  too-many-arguments-suppression: 3 -> 4 (+1)
note: Source: AGENTS.md & bombay.md (Ford & Richards, Software Architecture: The Hard Parts, ch. 1).
      Fix: eliminate the structural anti-pattern, or justify an intentional exception with:
      Design: <reason>"

branch; sed -i '0,/#\[expect(clippy::type_complexity)\]/s//#[cfg_attr(test, expect(clippy::type_complexity, clippy::too_many_arguments))]/' "$paired"
git add . && git commit --quiet --message 'Add cfg_attr mixed lints on execute_with' --trailer "Skills: $bombay_skill" --trailer 'Design: test mixed cfg_attr'
expect_exact 1 "cfg_attr mixed lints on execute_with still reject too_many_arguments" \
  "error[signature-design]: suppressed-dto-lint at $paired:4 (too_many_arguments)
$lint_note"

branch; sed -i 's/::core::future::Future/core::future::Future/g' "$paired"
git add . && git commit --quiet --message 'Drop leading :: from core::future::Future on paired methods' --trailer "Skills: $bombay_skill"
expect 1 "unrooted core::future::Future on execute_with rejects type_complexity suppression" \
  "^error\\[signature-design\\]: suppressed-dto-lint at $paired:4 (type_complexity)$"

branch; sed -i 's/pub(crate) fn execute_with_entities_invocation/pub fn execute_with_entities_invocation/' "$paired"
git add . && git commit --quiet --message 'Expose nested receiving tuple on public method' --trailer "Skills: $bombay_skill"
expect 1 "exposing nested receiving futures on a public method rejects type_complexity suppression" \
  "^error\\[signature-design\\]: suppressed-dto-lint at $paired:17 (type_complexity)$"

branch; cat >> "$paired" <<'RUST'

impl Runner {
    #[expect(clippy::type_complexity)]
    pub fn execute_with_entities_invocation_flat(
        self,
    ) -> ::core::result::Result<
        (
            impl ::core::future::Future<Output = ()>,
            impl ::core::future::Future<Output = u8>,
        ),
        u8,
    > {
        Ok((async {}, async { 1 }))
    }
}
RUST
sed -i 's/execute_with_entities_invocation_flat/execute_with_entities_invocation/; s/pub(crate) fn execute_with_entities_invocation/pub(crate) fn other_helper/' "$paired"
git add . && git commit --quiet --message 'Expose flat paired futures on public execute_with_entities_invocation' --trailer "Skills: $bombay_skill" --trailer 'Design: test public helper rejection'
expect 1 "public execute_with_entities_invocation with flat pair still rejects type_complexity suppression" \
  "^error\\[signature-design\\]: suppressed-dto-lint at $paired:35 (type_complexity)$"

branch; cat >> "$paired" <<'RUST'

pub trait TurboLaunch<T> {
    fn execute_with_entities_invocation(
        self,
    ) -> ::core::result::Result<
        (
            impl ::core::future::Future<Output = ()>,
            impl ::core::future::Future<Output = T>,
        ),
        u8,
    >;
}

impl TurboLaunch::<u8> for Runner {
    #[expect(clippy::type_complexity)]
    fn execute_with_entities_invocation(
        self,
    ) -> ::core::result::Result<
        (
            impl ::core::future::Future<Output = ()>,
            impl ::core::future::Future<Output = u8>,
        ),
        u8,
    > {
        Ok((async {}, async { 1 }))
    }
}

impl TurboLaunch::<u8> for &Runner {
    #[expect(clippy::type_complexity)]
    fn execute_with_entities_invocation(
        self,
    ) -> ::core::result::Result<
        (
            impl ::core::future::Future<Output = ()>,
            impl ::core::future::Future<Output = u8>,
        ),
        u8,
    > {
        Ok((async {}, async { 1 }))
    }
}
RUST
git add . && git commit --quiet --message 'Add turbofish trait impls on Runner and &Runner' --trailer "Skills: $bombay_skill" --trailer 'Design: test turbofish trait impl rejection'
expect_exact 1 "turbofish trait impls on Runner and &Runner reject type_complexity suppression" \
  "error[signature-design]: suppressed-dto-lint at $paired:47 (type_complexity)
$lint_note
error[signature-design]: suppressed-dto-lint at $paired:62 (type_complexity)
$lint_note"

branch; sed -i 's/pub fn execute_with/pub fn launch_with/' "$paired"
git add . && git commit --quiet --message 'Rename execute_with outside paired execution contract' --trailer "Skills: $bombay_skill"
expect 1 "non-execute method returning paired futures still rejects type_complexity suppression" \
  "^error\\[signature-design\\]: suppressed-dto-lint at $paired:4 (type_complexity)$"

branch; sed -i 's/pub fn execute_with/pub async fn execute_with/' "$paired"
git add . && git commit --quiet --message 'Make execute_with async while keeping type_complexity suppression' --trailer "Skills: $bombay_skill"
expect 1 "async execute_with returning paired futures still rejects type_complexity suppression" \
  "^error\\[signature-design\\]: suppressed-dto-lint at $paired:4 (type_complexity)$"

branch; cat > "$paired" <<'RUST'
pub struct Runner;

pub trait Run {
    fn execute(
        self,
    ) -> ::std::result::Result<
        (
            impl ::std::future::Future<Output = ()>,
            impl ::std::future::Future<Output = u8>,
        ),
        u8,
    >;
}

impl Run for Runner {
    #[expect(clippy::type_complexity)]
    fn execute(
        self,
    ) -> ::std::result::Result<
        (
            impl ::std::future::Future<Output = ()>,
            impl ::std::future::Future<Output = u8>,
        ),
        u8,
    > {
        Ok((async {}, async { 1 }))
    }
}

impl Runner {
    #[expect(clippy::type_complexity)]
    pub fn execute_axum(
        self,
    ) -> ::core::result::Result<
        (
            impl ::core::future::Future<Output = ()>,
            impl ::core::future::Future<Output = u8>,
        ),
        u8,
    > {
        Ok((async {}, async { 1 }))
    }

    #[expect(clippy::type_complexity)]
    fn execute_with_entities_invocation(
        self,
    ) -> (::core::result::Result<
        (
            impl ::core::future::Future<Output = ()>,
            impl ::core::future::Future<Output = u8>,
        ),
        u8,
    >) {
        Ok((async {}, async { 1 }))
    }
}
RUST
git add . && git commit --quiet --message 'Allow trait execute, parenthesized Result, and flat private helper' --trailer "Skills: $bombay_skill" --trailer 'Design: test valid paired execution shapes'
expect_exact 0 "trait execute, parenthesized Result, and flat private helper allow type_complexity" \
  'step: 42 changed Rust lines, 33 added production lines'

branch; cat >> "$paired" <<'RUST'

mod array_and_turbofish {
    pub struct ArrayWrap;

    impl ArrayWrap {
        #[expect(clippy::type_complexity)]
        pub fn execute(
            self,
        ) -> [::core::result::Result<
            (
                impl ::core::future::Future<Output = ()>,
                impl ::core::future::Future<Output = ()>,
            ),
            (),
        >; 1] {
            [Ok((async {}, async {}))]
        }

        #[expect(clippy::type_complexity)]
        pub fn execute_with(
            self,
        ) -> ::core::result::Result<
            (
                impl ::core::future::Future::<Output = ()>,
                impl ::core::future::Future::<Output = u8>,
            ),
            (),
        > {
            Ok((async {}, async { 1 }))
        }

        #[expect(clippy::type_complexity)]
        pub fn execute_axum(
            self,
        ) -> ::core::result::Result<
            (
                impl ::core::future::Future<Output = bool>,
                impl ::core::future::Future<Output = u8>,
            ),
            (),
        > {
            Ok((async { true }, async { 1 }))
        }
    }

    pub struct ResultTurbofish;

    impl ResultTurbofish {
        #[expect(clippy::type_complexity)]
        pub fn execute(
            self,
        ) -> ::core::result::Result::<
            (
                impl ::core::future::Future<Output = ()>,
                impl ::core::future::Future<Output = ()>,
            ),
            (),
        > {
            Ok((async {}, async {}))
        }
    }

    pub struct BoundSlot;

    impl BoundSlot {
        #[expect(clippy::type_complexity)]
        pub fn execute(
            self,
        ) -> ::core::result::Result<
            (
                impl ::core::future::Future<Output = ()>,
                impl ::core::future::Future<Output: Copy>,
            ),
            (),
        > {
            Ok((async {}, async { 1u8 }))
        }
    }
}
RUST
git add . && git commit --quiet --message 'Reject array return type, bare turbofish Result, turbofish Future, non-unit slot 1, and non-equality Output' --trailer "Skills: $bombay_skill" --trailer 'Design: test array, turbofish, and Output slot rejections'
expect_exact 1 "array return type, bare turbofish Result, turbofish Future, non-unit execution slot, and Output trait bound reject type_complexity suppression" \
  "error[signature-design]: suppressed-dto-lint at $paired:38 (type_complexity)
$lint_note
error[signature-design]: suppressed-dto-lint at $paired:51 (type_complexity)
$lint_note
error[signature-design]: suppressed-dto-lint at $paired:64 (type_complexity)
$lint_note
error[signature-design]: suppressed-dto-lint at $paired:81 (type_complexity)
$lint_note
error[signature-design]: suppressed-dto-lint at $paired:98 (type_complexity)
$lint_note"

git checkout --quiet main
paired_header=crates/bombay-runtime/src/paired_header.rs
cat > "$paired_header" <<'RUST'
pub struct HeaderRunner;

pub trait HeaderLaunch<T> {
    fn execute_with_entities_invocation(
        self,
    ) -> ::core::result::Result<
        (
            impl ::core::future::Future<Output = ()>,
            impl ::core::future::Future<Output = T>,
        ),
        u8,
    >;
}

impl HeaderRunner {
    #[expect(clippy::type_complexity)]
    fn execute_with_entities_invocation(
        self,
    ) -> ::core::result::Result<
        (
            impl ::core::future::Future<Output = ()>,
            impl ::core::future::Future<Output = u8>,
        ),
        u8,
    > {
        Ok((async {}, async { 1 }))
    }
}
RUST
git add . && git commit --quiet --message 'Seed inherent helper for header-only edit checks'

branch; sed -i 's/^impl HeaderRunner {$/impl HeaderLaunch<u8> for HeaderRunner {/' "$paired_header"
git add . && git commit --quiet --message 'Turn inherent impl into trait impl without touching attribute' --trailer "Skills: $bombay_skill"
expect_exact 1 "editing only the impl header from inherent to trait impl revokes helper exemption" \
  "error[signature-design]: suppressed-dto-lint at $paired_header:16 (type_complexity)
$lint_note"

branch; sed -i 's/^impl HeaderRunner {$/impl HeaderLaunch::<u8> for \&HeaderRunner {/' "$paired_header"
git add . && git commit --quiet --message 'Turn inherent impl into turbofish reference trait impl without touching attribute' --trailer "Skills: $bombay_skill"
expect_exact 1 "editing only the impl header to a turbofish reference trait impl revokes helper exemption" \
  "error[signature-design]: suppressed-dto-lint at $paired_header:16 (type_complexity)
$lint_note"

branch; sed -i 's/^        self,$/        value: u8,/' "$paired_header"
git add . && git commit --quiet --message 'Drop self receiver from paired execution helper' --trailer "Skills: $bombay_skill"
expect_exact 1 "associated function without self receiver rejects paired execution type_complexity suppression" \
  "error[signature-design]: suppressed-dto-lint at $paired_header:16 (type_complexity)
$lint_note"

git checkout --quiet main
adjacent_impl=crates/bombay-runtime/src/adjacent_impl.rs
cat > "$adjacent_impl" <<'RUST'
pub struct AdjacentRunner;

pub trait AdjacentLaunch {
    fn ping(&self) {}
    fn execute_with_entities_invocation(
        self,
    ) -> ::std::result::Result<
        (
            impl ::core::future::Future<Output = ()>,
            impl ::core::future::Future<Output = ()>,
        ),
        Vec<u8>,
    > {
        Ok((async {}, async {}))
    }
}

impl AdjacentLaunch for AdjacentRunner {
    fn ping(&self) {}
}
impl AdjacentRunner {
    #[expect(clippy::type_complexity)]
    fn execute_with_entities_invocation(
        self,
    ) -> ::std::result::Result<
        (
            impl ::core::future::Future<Output = ()>,
            impl ::core::future::Future<Output = ()>,
        ),
        Vec<u8>,
    > {
        Ok((async {}, async {}))
    }
}

pub mod alias_mod {
    #[allow(clippy::type_complexity)]
    pub type execute = (u16, u16);
}
RUST
git add . && git commit --quiet --message 'Seed adjacent impl and type alias fixtures'

branch; sed -i '20,21d' "$adjacent_impl"
git add . && git commit --quiet --message 'Delete inherent impl boundary into preceding trait impl' --trailer "Skills: $bombay_skill"
expect_exact 1 "deleting closing brace and inherent impl header into a trait impl revokes helper exemption" \
  "error[signature-design]: suppressed-dto-lint at $adjacent_impl:20 (type_complexity)
$lint_note"

branch; sed -i '20d; 21s|^.*$|    // Keep the default entry points together.|' "$adjacent_impl"
git add . && git commit --quiet --message 'Replace inherent impl boundary with comment into preceding trait impl' --trailer "Skills: $bombay_skill"
expect_exact 1 "replacing closing brace and inherent impl header with a comment revokes helper exemption" \
  "error[signature-design]: suppressed-dto-lint at $adjacent_impl:21 (type_complexity)
$lint_note"

branch; sed -i '30s/Vec<u8>/Vec::<u8>/' "$adjacent_impl"
git add . && git commit --quiet --message 'Use turbofish in Result error type on paired helper' --trailer "Skills: $bombay_skill"
expect_exact 1 "turbofish in the Result error type rejects paired execution type_complexity suppression" \
  "error[signature-design]: suppressed-dto-lint at $adjacent_impl:22 (type_complexity)
$lint_note"

branch; cat >> "$adjacent_impl" <<'RUST'

impl AdjacentRunner {
    pub fn r#execute() -> Result<
        (
            impl ::core::future::Future<Output = u8>,
            impl ::core::future::Future<Output = u8>,
        ),
        (),
    > {
        Ok((async { 1 }, async { 2 }))
    }
}
RUST
git add . && git commit --quiet --message 'Add raw-identifier static r#execute returning future pair' --trailer "Skills: $bombay_skill" --trailer 'Design: test pub-result-tuple on r#execute'
expect 1 "pub-result-tuple still flags raw-identifier r#execute returning unnamed future tuple" \
  "^error\\[signature-design\\]: pub-result-tuple at $adjacent_impl:42 (execute)$"

branch; sed -i 's/^pub mod alias_mod {$/pub mod renamed_alias_mod {/' "$adjacent_impl"
git add . && git commit --quiet --message 'Rename module above untouched type alias named execute' --trailer "Skills: $bombay_skill"
expect_exact 0 "renaming a module above an untouched type alias named execute passes" \
  'step: 2 changed Rust lines, 1 added production lines'

git checkout --quiet main
sibling_delete=crates/bombay-runtime/src/sibling_delete.rs
cat > "$sibling_delete" <<'RUST'
pub struct LegacyTraitRunner;

pub trait LegacyLaunch {
    fn ping(&self);
    fn execute_with_entities_invocation(
        self,
    ) -> ::std::result::Result<
        (
            impl ::core::future::Future<Output = ()>,
            impl ::core::future::Future<Output = ()>,
        ),
        (),
    >;
}

impl LegacyLaunch for LegacyTraitRunner {
    fn ping(&self) {
        let _unused = 1u8;
    }

    #[allow(clippy::type_complexity)]
    fn execute_with_entities_invocation(
        self,
    ) -> ::std::result::Result<
        (
            impl ::core::future::Future<Output = ()>,
            impl ::core::future::Future<Output = ()>,
        ),
        (),
    > {
        Ok((async {}, async {}))
    }
}
RUST
git add . && git commit --quiet --message 'Seed legacy trait impl with sibling method statement'

branch; sed -i '/let _unused = 1u8;/d' "$sibling_delete"
git add . && git commit --quiet --message 'Delete statement in sibling method before untouched legacy helper' --trailer "Skills: $bombay_skill"
expect_exact 0 "deleting a statement in a sibling method does not report an untouched legacy helper" \
  'step: 1 changed Rust lines, 0 added production lines'

git checkout --quiet main
mixed_and_macro=crates/bombay-runtime/src/mixed_and_macro.rs
cat > "$mixed_and_macro" <<'RUST'
macro_rules! ty {
    ($inner:ty) => { $inner };
}

pub struct MixedFirst;
pub struct MixedSecond;
pub struct SameLineRunner;

pub trait MixedLaunch {
    fn ping(&self) {}
    fn execute_with_entities_invocation(
        self,
    ) -> ::std::result::Result<
        (
            impl ::core::future::Future<Output = ()>,
            impl ::core::future::Future<Output = ()>,
        ),
        (),
    >;
}

impl MixedFirst {
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    fn execute_with_entities_invocation(
        self,
    ) -> ::std::result::Result<
        (
            impl ::core::future::Future<Output = ()>,
            impl ::core::future::Future<Output = ()>,
        ),
        (),
    > {
        Ok((async {}, async {}))
    }
}

impl MixedSecond {
    #[allow(clippy::type_complexity, clippy::too_many_arguments)]
    fn execute_with_entities_invocation(
        self,
    ) -> ::std::result::Result<
        (
            impl ::core::future::Future<Output = ()>,
            impl ::core::future::Future<Output = ()>,
        ),
        (),
    > {
        Ok((async {}, async {}))
    }
}

impl SameLineRunner {
    #[allow(clippy::type_complexity)] fn ping(&self) {} #[allow(clippy::type_complexity)] fn execute_with_entities_invocation(self) -> ::std::result::Result<(impl ::core::future::Future<Output = ()>, impl ::core::future::Future<Output = ()>), ()> { Ok((async {}, async {})) }
}
RUST
git add . && git commit --quiet --message 'Seed mixed-lint, same-line, and macro-return fixtures'

branch; sed -i 's/^impl MixedFirst {$/impl MixedLaunch for MixedFirst {/; s/^impl MixedSecond {$/impl MixedLaunch for MixedSecond {/' "$mixed_and_macro"
git add . && git commit --quiet --message 'Revoke type_complexity on both mixed-attribute lint orders' --trailer "Skills: $bombay_skill"
expect_exact 1 "header-only edits report newly unexempted type_complexity regardless of lint order in mixed attributes" \
  "error[signature-design]: suppressed-dto-lint at $mixed_and_macro:23 (type_complexity)
$lint_note
error[signature-design]: suppressed-dto-lint at $mixed_and_macro:38 (type_complexity)
$lint_note"

branch; sed -i 's/^impl SameLineRunner {$/impl MixedLaunch for SameLineRunner {/' "$mixed_and_macro"
git add . && git commit --quiet --message 'Revoke helper exemption sharing a line with a legacy suppression' --trailer "Skills: $bombay_skill"
expect_exact 1 "header-only edit reports newly unexempted helper sharing a line with a legacy suppression" \
  "error[signature-design]: suppressed-dto-lint at $mixed_and_macro:53 (type_complexity)
$lint_note"

branch; cat >> "$mixed_and_macro" <<'RUST'

pub struct MacroOk;

impl MacroOk {
    #[expect(clippy::type_complexity)]
    pub fn execute(
        self,
    ) -> ::core::result::Result<
        (
            impl ::core::future::Future<Output = ()>,
            impl ::core::future::Future<Output = u8>,
        ),
        ty!(Vec<u8>),
    > {
        Ok((async {}, async { 1 }))
    }
}
RUST
git add . && git commit --quiet --message 'Allow non-turbofish macro-forwarded error type' --trailer "Skills: $bombay_skill" --trailer 'Design: test macro error control'
expect_exact 0 "macro-forwarded Vec<u8> error type without turbofish keeps paired execution exemption" \
  'step: 17 changed Rust lines, 17 added production lines'

branch; cat >> "$mixed_and_macro" <<'RUST'

pub struct MacroBad;

impl MacroBad {
    #[expect(clippy::type_complexity)]
    pub fn execute(
        self,
    ) -> ::core::result::Result<
        (
            impl ::core::future::Future<Output = ()>,
            impl ::core::future::Future<Output = u8>,
        ),
        ty!(Vec::<u8>),
    > {
        Ok((async {}, async { 1 }))
    }
}
RUST
git add . && git commit --quiet --message 'Reject turbofish inside macro-forwarded error type' --trailer "Skills: $bombay_skill" --trailer 'Design: test macro turbofish rejection'
expect_exact 1 "turbofish inside macro-forwarded error type rejects paired execution type_complexity suppression" \
  "error[signature-design]: suppressed-dto-lint at $mixed_and_macro:59 (type_complexity)
$lint_note"

git checkout --quiet main
mask_cols=crates/bombay-runtime/src/mask_cols.rs
cat > "$mask_cols" <<'RUST'
#[cfg(test)]
mod tests { fn é() {} } #[allow(clippy::type_complexity)] fn legacy() {}
RUST
mask_collide=crates/bombay-runtime/src/mask_collide.rs
cat > "$mask_collide" <<'RUST'
#[cfg(test)]
mod tests {  #[allow(clippy::type_complexity)] fn exposed() {} } #[allow(clippy::type_complexity)] fn legacy() {}
RUST
incomplete_hdr=crates/bombay-runtime/src/incomplete_hdr.rs
cat > "$incomplete_hdr" <<'RUST'
pub struct Incomplete<T>(core::marker::PhantomData<T>);

impl<T> Incomplete<T> {
    #[expect(clippy::type_complexity)]
    fn execute_with_entities_invocation(
        self,
    ) -> ::core::result::Result<
        (
            impl ::core::future::Future<Output = ()>,
            impl ::core::future::Future<Output = u8>,
        ),
        (),
    > {
        Ok((async {}, async { 1 }))
    }
}
RUST
git add . && git commit --quiet --message 'Seed column-preserving test-module mask and incomplete header fixtures'

branch; sed -i '1d' "$mask_cols"
git add . && git commit --quiet --message 'Remove cfg(test) before UTF-8 inline test module sharing line with legacy suppression' --trailer "Skills: $bombay_skill"
expect_exact 0 "removing cfg(test) does not falsely report an untouched same-line legacy suppression after UTF-8 test module" \
  'step: 1 changed Rust lines, 0 added production lines'

branch; sed -i '1d' "$mask_collide"
git add . && git commit --quiet --message 'Remove cfg(test) exposing test-module suppression at former collapsed column' --trailer "Skills: $bombay_skill" --trailer 'Design: test newly exposed cfg(test) suppression'
expect_exact 1 "removing cfg(test) reports newly exposed suppression inside test module without reporting trailing legacy suppression" \
  "error[signature-design]: suppressed-dto-lint at $mask_collide:1 (type_complexity)
$lint_note"

branch; sed -i 's/^impl<T> Incomplete<T> {$/impl<T Incomplete<T> {/' "$incomplete_hdr"
git add . && git commit --quiet --message 'Delete closing angle bracket in inherent impl header' --trailer "Skills: $bombay_skill"
expect_exact 1 "incomplete impl header with missing angle bracket revokes paired helper exemption" \
  "error[signature-design]: suppressed-dto-lint at $incomplete_hdr:4 (type_complexity)
$lint_note"

branch; cat >> "$incomplete_hdr" <<'RUST'

pub struct RawStringArrayLen;

impl RawStringArrayLen {
    #[expect(clippy::type_complexity)]
    pub fn execute(
        self,
    ) -> ::core::result::Result<
        (
            impl ::core::future::Future<Output = ()>,
            impl ::core::future::Future<Output = u8>,
        ),
        [u8; r"".len()],
    > {
        Ok((async {}, async { 1 }))
    }
}
RUST
git add . && git commit --quiet --message 'Allow empty raw string literal inside return-type array length' --trailer "Skills: $bombay_skill" --trailer 'Design: test empty raw string array length'
expect_exact 0 "empty raw string literal inside return-type array length keeps paired execution exemption" \
  'step: 17 changed Rust lines, 17 added production lines'

branch; cat >> "$incomplete_hdr" <<'RUST'

pub struct MalformedOutputBindings;

impl MalformedOutputBindings {
    #[expect(clippy::type_complexity)]
    pub fn execute(
        self,
    ) -> ::core::result::Result<
        (
            impl ::core::future::Future<Output<'static> = ()>,
            impl ::core::future::Future<Output = u8>,
        ),
        (),
    > {
        Ok((async {}, async { 1 }))
    }

    #[expect(clippy::type_complexity)]
    pub fn execute_with(
        self,
    ) -> ::core::result::Result<
        (
            impl ::core::future::Future<Output = (), Output = u8>,
            impl ::core::future::Future<Output = u8>,
        ),
        (),
    > {
        Ok((async {}, async { 1 }))
    }
}
RUST
git add . && git commit --quiet --message 'Reject parameterized Output GAT and duplicate Output bindings' --trailer "Skills: $bombay_skill" --trailer 'Design: test malformed Output bindings'
expect_exact 1 "parameterized Output GAT and duplicate Output bindings reject paired execution type_complexity suppression" \
  "error[signature-design]: suppressed-dto-lint at $incomplete_hdr:21 (type_complexity)
$lint_note
error[signature-design]: suppressed-dto-lint at $incomplete_hdr:34 (type_complexity)
$lint_note"

branch; sed -i 's/^impl MixedFirst {$/impl MixedLaunch for MixedFirst {/; 33s/async {}/async { () }/' "$mixed_and_macro"
git add . && git commit --quiet --message 'Edit both header and body on mixed-attribute helper' --trailer "Skills: $bombay_skill"
expect_exact 1 "editing both header and body on a mixed-attribute helper reports both too_many_arguments and newly unexempted type_complexity" \
  "error[signature-design]: suppressed-dto-lint at $mixed_and_macro:23 (too_many_arguments)
$lint_note
error[signature-design]: suppressed-dto-lint at $mixed_and_macro:23 (type_complexity)
$lint_note"

branch; cat >> "$incomplete_hdr" <<'RUST'

pub struct NonTypeResultArg;

impl NonTypeResultArg {
    #[expect(clippy::type_complexity)]
    pub fn execute(
        self,
    ) -> ::core::result::Result<
        (
            impl ::core::future::Future<Output = ()>,
            impl ::core::future::Future<Output = u8>,
        ),
        3,
    > {
        Ok((async {}, async { 1 }))
    }

    #[expect(clippy::type_complexity)]
    fn execute_with_entities_invocation(
        self,
    ) -> ::core::result::Result<
        (
            impl ::core::future::Future<Output = ()>,
            (
                impl ::core::future::Future<Output = u8>,
                impl ::core::future::Future<Output = u16>,
            ),
        ),
        3,
    > {
        Ok((async {}, (async { 1 }, async { 2 })))
    }
}
RUST
git add . && git commit --quiet --message 'Reject non-type literal Result error arguments' --trailer "Skills: $bombay_skill" --trailer 'Design: test non-type Result error slot'
expect_exact 1 "non-type Result error argument rejects paired execution type_complexity suppression on public and helper shapes" \
  "error[signature-design]: suppressed-dto-lint at $incomplete_hdr:21 (type_complexity)
$lint_note
error[signature-design]: suppressed-dto-lint at $incomplete_hdr:34 (type_complexity)
$lint_note"

branch; cat >> "$mixed_and_macro" <<'RUST'

macro_rules! tilde_error_type {
    (~) => { u8 };
}

pub struct TildeMacroOk;

impl TildeMacroOk {
    #[expect(clippy::type_complexity)]
    pub fn execute(
        self,
    ) -> ::core::result::Result<
        (
            impl ::core::future::Future<Output = ()>,
            impl ::core::future::Future<Output = u8>,
        ),
        tilde_error_type!(~),
    > {
        Ok((async {}, async { 1 }))
    }
}
RUST
git add . && git commit --quiet --message 'Allow non-expression punctuation tokens inside return-type macro' --trailer "Skills: $bombay_skill" --trailer 'Design: test tilde macro error type'
expect_exact 0 "macro with non-expression punctuation token (~) in Result error type keeps paired execution exemption" \
  'step: 21 changed Rust lines, 21 added production lines'

branch; lines 10 test >> app/tests/attributed.rs
git add . && git commit --quiet --message $'attributed\n\nCo-Authored-By: Claude Sonnet 5.5 <noreply@anthropic.com>'
trailer=$(git rev-parse --short HEAD)
git commit --quiet --allow-empty --message $'human\n\nCo-Authored-By: Ann Example <ann@example.invalid>'
git commit --quiet --allow-empty --message $'generated\n\n🤖 Generated with [Claude Code](https://claude.com/claude-code)'
generated=$(git rev-parse --short HEAD)
expect 1 "commits with a Claude co-author or generated-by line fail and are named" \
  "^error\[claude-attribution\]: commit(s) carry a Claude co-author or generated-by line: $generated $trailer$"
branch; lines 10 test >> app/tests/attributed.rs
git add . && git commit --quiet --message $'human\n\nCo-Authored-By: Ann Example <ann@example.invalid>'
expect 0 "a human co-author passes" '' 'claude-attribution'
# Commits already on main stay as they are; only the branch's own commits are checked.
git checkout --quiet main
git commit --quiet --allow-empty --message $'on main\n\nCo-Authored-By: Claude Sonnet 5.5 <noreply@anthropic.com>'
branch; lines 10 test >> app/tests/attributed.rs
git add . && git commit --quiet --message clean
expect 0 "a Claude trailer already on main does not fail a clean branch" '' 'claude-attribution'
# An attribution check that cannot run is a failure, never a clean branch.
mkdir "$work/grep-bin"
printf '#!/bin/sh\ncase "$*" in *"claude code"*) exit 3 ;; esac\nexec %s "$@"\n' "$(type -P grep)" > "$work/grep-bin/grep"
chmod +x "$work/grep-bin/grep"
PATH="$work/grep-bin:$PATH" expect 1 "an attribution check that cannot run fails the gate" \
  '^error\[claude-attribution\]: architecture/attribution.sh could not check main..HEAD (exit 3)$'

# Unbypassable actor-purity & thin-ports ratchets (Replace, Don't Wrap).
branch
mkdir -p crates/bombay/src/ports
cat > crates/bombay/src/local/escape.rs <<'RUST'
use std::sync::{Arc, Mutex};
trait EscapePort: Send + Sync {}
pub struct Wrapper {
    inner: Arc<dyn EscapePort>,
    lock: Mutex<u8>,
}
RUST
cat > crates/bombay/src/ports/fat_engine.rs <<'RUST'
pub fn engine_step() -> u8 { 1 }
RUST
git add . && git commit --quiet --message 'Attempt actor escape and fat port' \
  --trailer "Skills: $bombay_skill" --trailer "Reuse: bombay-engine" --trailer "Design: attempted bypass"
expect 1 "Design trailer cannot bypass dyn-erasure, raw-lock, or ports-impl-lines ratchets" \
  'error\[actor-purity-ratchet\]'

branch
cat > crates/bombay/src/local/clean_err.rs <<'RUST'
pub struct CleanError {
    source: Box<dyn std::error::Error + Send + Sync + 'static>,
}
#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    fn helper() { let _m = Mutex::new(1u8); }
}
RUST
git add . && git commit --quiet --message 'Standard Error source and cfg(test) Mutex pass' \
  --trailer "Skills: $bombay_skill" --trailer "Reuse: bombay-engine"
expect 0 "Box<dyn std::error::Error> and #[cfg(test)] Mutex do not trigger actor-purity-ratchet" '' 'actor-purity-ratchet'

# Each stricter counter names what it caught, so a case fails when its pattern goes.
ratchet() {
  git add . && git commit --quiet --message "$1" --trailer "Skills: $bombay_skill" --trailer "Reuse: bombay-engine"
}
branch
cat > crates/bombay/src/local/aliased.rs <<'RUST'
use parking_lot::Mutex as ParkingMutex;
pub struct Aliased { lock: ParkingMutex<u8> }
RUST
ratchet 'Lock behind an alias'
expect 1 "an aliased lock type counts as a raw lock" '^  raw-lock: 0 -> 1 (+1)$'

branch
cat > crates/bombay/src/local/spawning.rs <<'RUST'
pub fn start(tasks: &mut JoinSet<()>, runtime: &Handle) {
    tasks.spawn(async {});
    runtime.spawn_blocking(|| ());
    let _child = command.spawn();
}
RUST
ratchet 'Tasks beside the driver'
expect 1 "JoinSet and blocking tasks count as raw spawns, a process does not" '^  raw-tokio-spawn: 0 -> 2 (+2)$'

branch
mkdir -p crates/bombay/src/local/holder
cat > crates/bombay/src/local/holder.rs <<'RUST'
pub struct Failure { source: Box<dyn Error + Send + Sync>, other: Arc<dyn Error> }
#[cfg(all(test, not(layer_check)))]
#[path = "holder/fakes.rs"]
mod fakes;
#[cfg(test)]
pub(crate) mod doubles;
RUST
for file in fakes doubles lock_tests; do
  printf '%s\n' 'struct Held { port: Box<dyn Port>, lock: Mutex<u8> }' > "crates/bombay/src/local/holder/$file.rs"
done
ratchet 'Bare Error causes and test-only files'
expect 0 "a bare dyn Error and files only test builds include are not production" '' 'actor-purity-ratchet'
printf '%s\n' '#[cfg(any(test, feature = "testing"))]' 'mod doubles;' >> crates/bombay/src/local/mod.rs
printf '%s\n' '#[path = "holder/doubles.rs"]' 'mod shipped;' >> crates/bombay/src/local/mod.rs
ratchet 'A test double also ships'
expect 1 "a file that a production module also includes counts" '^  raw-lock: 0 -> 1 (+1)$'

branch
mkdir -p crates/bombay/src/ports
cat > crates/bombay/src/ports/mod.rs <<'RUST'
//! Never tokio::spawn or Mutex<u8> here.
mod clock;
pub use clock::Clock;
pub use crate::domain::placement::READY;
RUST
cat > crates/bombay/src/ports/clock.rs <<'RUST'
pub trait Clock { async fn now(&self) -> u64; }
#[cfg(test)]
mod tests {
    fn fake() { let _clock = tokio::sync::Mutex::new(1); }
}
RUST
ratchet 'A thin port'
expect 1 "a port of contracts passes the thin-ports checks" 'ports-impl-lines' 'error\[thin-ports'
for broken in \
  'pub struct Held { lock: AsyncRwLock<u8> }|holds a lock' \
  'pub type Ticks = tokio::time::Interval;|names tokio' \
  'pub async fn wait() {}|has an async fn with a body' \
  'pub use crate::local::Engine;|re-exports a path outside ports/ and domain/' \
  'pub use super::super::local::Engine;|re-exports a path outside ports/ and domain/'; do
  branch
  mkdir -p crates/bombay/src/ports
  printf '%s\n' "${broken%|*}" > crates/bombay/src/ports/clock.rs
  ratchet 'A thick port'
  expect 1 "a port that ${broken#*|} fails" "^  crates/bombay/src/ports/clock.rs:1: ${broken#*|}$"
done

echo "step-test: all cases pass"
