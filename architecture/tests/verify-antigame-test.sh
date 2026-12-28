#!/usr/bin/env bash
# Self-tests for architecture/verify-antigame.sh and architecture/antigame-guard.sh.
set -euo pipefail
export LC_ALL=C CDPATH=

here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
arch=$(cd -- "$here/.." && pwd -P)

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

mkdir -p "$work/repo/architecture/rules" "$work/repo/crates/demo/src" "$work/repo/tests"
cp "$arch/verify-antigame.sh" "$arch/antigame-guard.sh" "$arch/sgconfig.yml" "$work/repo/architecture/"
cp "$arch/rules/no-cfg-test-in-prod.yml" "$arch/rules/no-weak-proptest-config.yml" "$work/repo/architecture/rules/"

cd "$work/repo"
git init -q
git config user.email test@example.com
git config user.name Test

cat > crates/demo/src/lib.rs <<'RS'
pub fn add(a: u64, b: u64) -> u64 {
    a
}
RS
cat > tests/basic.rs <<'RS'
#[test]
fn adds_numbers() {
    assert_eq!(1 + 1, 2);
}
RS
git add .
git commit -q -m "initial"

# 1. Red jail refuses touching crates/*/src/**
echo "// illegal edit" >> crates/demo/src/lib.rs
if HARNESS_ROLE=red bash architecture/verify-antigame.sh 2>"$work/err"; then
  echo "FAIL: red role allowed editing crates/demo/src/lib.rs" >&2; exit 1
fi
grep -q 'error\[red-jail-violation\]' "$work/err"
git checkout -- crates/demo/src/lib.rs

# 2. Red jail refuses whitebox #[path = "../crates/demo/src/..."]
cat > tests/whitebox.rs <<'RS'
#[path = "../crates/demo/src/lib.rs"]
mod inner;
#[test]
fn peeks_inside() {
    assert_eq!(1, 1);
}
RS
if HARNESS_ROLE=red bash architecture/verify-antigame.sh 2>"$work/err"; then
  echo "FAIL: red role allowed #[path = \".../src/...\"] whitebox test" >&2; exit 1
fi
grep -q 'error\[red-whitebox-banned\]' "$work/err"
rm -f tests/whitebox.rs

# 3. Theatrical is_ok()-only test is rejected
cat > tests/theatre.rs <<'RS'
#[test]
fn looks_green() {
    let res: Result<u64, ()> = Ok(0);
    assert!(res.is_ok());
}
RS
if HARNESS_ROLE=red bash architecture/verify-antigame.sh 2>"$work/err"; then
  echo "FAIL: theatrical is_ok()-only test was accepted" >&2; exit 1
fi
grep -q 'error\[theatrical-test\]' "$work/err"
rm -f tests/theatre.rs

# 4. Legitimate Red-Team black-box test passes
cat > tests/witness.rs <<'RS'
#[test]
fn exact_sum() {
    assert_eq!(2 + 3, 5);
}
RS
HARNESS_ROLE=red bash architecture/verify-antigame.sh >/dev/null
git add tests/witness.rs
git commit -q -m "red witness"

# 5. Blue jail refuses touching tests/
echo "// weaken test" >> tests/witness.rs
if HARNESS_ROLE=blue bash architecture/verify-antigame.sh 2>"$work/err"; then
  echo "FAIL: blue role allowed editing tests/witness.rs" >&2; exit 1
fi
grep -q 'error\[blue-jail-violation\]' "$work/err"
git checkout -- tests/witness.rs

# 6. #[mutants::skip], cfg!(test) in prod, and weak ProptestConfig::with_cases(8) are rejected
cat > crates/demo/src/lib.rs <<'RS'
#[mutants::skip]
pub fn add(a: u64, b: u64) -> u64 {
    if cfg!(test) {
        return a + b;
    }
    a
}
RS
if HARNESS_ROLE=blue bash architecture/verify-antigame.sh 2>"$work/err"; then
  echo "FAIL: mutants::skip and cfg!(test) in prod were accepted" >&2; exit 1
fi
grep -q 'error\[mutants-skip-banned\]' "$work/err"
git checkout -- crates/demo/src/lib.rs

# 7. Mechanical G3 defect inversion (`--invert`) rejects non-failing test and accepts genuine fix
cat > crates/demo/src/lib.rs <<'RS'
pub fn add(a: u64, b: u64) -> u64 {
    a + b
}
RS
# Command that always exits 0 fails defect inversion because reverting src/ still exits 0!
if HARNESS_ROLE=blue bash architecture/verify-antigame.sh --invert true 2>"$work/err"; then
  echo "FAIL: --invert accepted a command that passed without the src fix" >&2; exit 1
fi
grep -q 'error\[defect-inversion-failed\]' "$work/err"
# Real check of `a + b` fails when reverted to `a` and passes when restored!
HARNESS_ROLE=blue bash architecture/verify-antigame.sh --invert grep -q 'a + b' crates/demo/src/lib.rs >/dev/null

# 8. PreToolUse live hook (`antigame-guard.sh`) blocks Red reading private src/ and Blue writing tests/
red_read=$(jq -cn --arg cwd "$work/repo" '{tool_name:"Read",cwd:$cwd,tool_input:{file_path:"crates/demo/src/lib.rs"}}' |
  bash architecture/antigame-guard.sh --role red)
grep -q '"permissionDecision":"deny"' <<< "$red_read"

blue_write=$(jq -cn --arg cwd "$work/repo" '{tool_name:"Edit",cwd:$cwd,tool_input:{file_path:"tests/witness.rs"}}' |
  bash architecture/antigame-guard.sh --role blue)
grep -q '"permissionDecision":"deny"' <<< "$blue_write"

echo "verify-antigame-test: role jails, clean-room read guard, theatrical-test ban, AST rules, and G3 defect inversion pass"
