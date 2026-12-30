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

# 3. Theatrical is_ok()-only test is rejected (including proptest!, single-line #[test],
#    multi-line #[tokio::test(...)], char/raw-string/comment braces, and unclosed delimiters),
#    while valid turbofish + char/raw-string tests pass.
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

# Valid Rust with turbofish `Result::<...>`, char & byte-char braces (`b'{'` / `b'}'`), raw strings, and comments passes
cat > tests/valid_complex.rs <<'RS'
#[tokio::test(
    flavor = "current_thread"
)]
async fn good_with_char_brace_and_turbofish() {
    let ch = '{';
    let b_open = b'{';
    let b_close = b'}';
    let b_quote = b'"';
    let raw = r#"{"unbalanced": "#;
    /* nested /* { */ block comment */
    let res = Result::<u64, ()>::Ok(7);
    assert!(res.is_ok());
    assert_eq!((ch, b_open, b_close, b_quote, raw.len(), res), ('{', b'{', b'}', b'"', 15, Ok(7)));
}

#[test]
fn test_with_array_return_type() -> Result<[u8; 4], ()> {
    assert_eq!(1 + 1, 2);
    Ok([1, 2, 3, 4])
}
RS
HARNESS_ROLE=red bash architecture/verify-antigame.sh >/dev/null
rm -f tests/valid_complex.rs

# Byte-char `b'}'`, commented-out assert_eq!, or string literal "assert_eq!(" cannot rescue a theatrical test
cat > tests/theatre.rs <<'RS'
#[tokio::test(
    flavor = "current_thread"
)]
async fn good_before_bad() {
    let ch = '{';
    let raw = r#"{"unbalanced": "#;
    let res = Result::<u64, ()>::Ok(7);
    assert!(res.is_ok());
    assert_eq!((ch, raw.len(), res), ('{', 15, Ok(7)));
}

#[test] fn byte_char_theatre() { let q = ['\'','}']; let b = b'}'; let r: Result<u8, ()> = Ok(b); let _ = q; assert!(r.is_ok()); }
#[test] fn single_line_theatre() { let msg = "assert_eq!(1, 1)"; let r: Result<u8, ()> = Ok(1); /* assert_eq!(1, 1) */ assert!(r.is_ok()); let _ = msg; }
RS
if HARNESS_ROLE=red bash architecture/verify-antigame.sh 2>"$work/err"; then
  echo "FAIL: single-line/byte-char theatrical test was accepted" >&2; exit 1
fi
grep -q 'fn byte_char_theatre' "$work/err"
grep -q 'fn single_line_theatre' "$work/err"
if grep -q 'fn good_before_bad' "$work/err"; then
  echo "FAIL: good_before_bad was falsely flagged as theatrical" >&2; exit 1
fi

# Theatrical test inside proptest! { ... } macro block is rejected
cat > tests/theatre.rs <<'RS'
proptest! {
    #[test]
    fn prop_theatre(n in 0u8..4) {
        let r: Result<u8, ()> = Ok(n);
        prop_assert!(r.is_ok());
    }
}
RS
if HARNESS_ROLE=red bash architecture/verify-antigame.sh 2>"$work/err"; then
  echo "FAIL: theatrical proptest! macro test was accepted" >&2; exit 1
fi
grep -q 'fn prop_theatre' "$work/err"

# Unclosed function body, string, raw string, block comment, and attribute all fail closed
for broken_case in \
  $'#[test]\nfn broken_body() {\n    let x = 1;' \
  $'#[test]\nfn broken_str() { let s = "unclosed; }' \
  $'#[test]\nfn broken_raw() { let s = r#"unclosed; }' \
  $'#[test]\nfn broken_comment() { /* unclosed }' \
  $'#[test(\nfn broken_attr() { assert_eq!(1, 1); }'
do
  printf '%s\n' "$broken_case" > tests/theatre.rs
  if HARNESS_ROLE=red bash architecture/verify-antigame.sh 2>"$work/err"; then
    echo "FAIL: syntax-broken test file was accepted: $broken_case" >&2; exit 1
  fi
  grep -q 'error\[theatrical-test\]' "$work/err"
done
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

# 8. PreToolUse live hook (`antigame-guard.sh`) enforces allow + deny controls (with exact reasons)
#    across both GNU `realpath -m` and the forced Bash `readlink` fallback, including symlinks,
#    dangling symlinks, `..` after symlinked directories, subdirectory `cwd`, search roots, and Bash commands.
mkdir -p crates/demo/src/inner crates/bombay/src
echo "pub struct App;" > crates/bombay/src/lib.rs
echo "fn secret() {}" > crates/demo/src/inner/secret.rs
ln -s ../crates/demo/src/lib.rs tests/sym_file.rs
ln -s ../../tests/witness.rs crates/demo/sym_test.rs
ln -s ../crates/demo/src/missing_new.rs tests/dangling_src.rs
ln -s ../crates/demo/src/inner tests/sym_dir

assert_denied() {
  local role=$1 reason_sub=$2 payload=$3 out
  out=$(ANTIGAME_FORCE_BASH_REALPATH=${FORCE_FALLBACK:-0} bash architecture/antigame-guard.sh --role "$role" <<< "$payload")
  grep -q '"permissionDecision":"deny"' <<< "$out"
  grep -q "$reason_sub" <<< "$out"
}

assert_allowed() {
  local role=$1 payload=$2 out
  out=$(ANTIGAME_FORCE_BASH_REALPATH=${FORCE_FALLBACK:-0} bash architecture/antigame-guard.sh --role "$role" <<< "$payload")
  [ -z "$out" ]
}

for FORCE_FALLBACK in 0 1; do
  # Positive allow controls (including 2>&1, 2>/dev/null, sed -n, and --agy format)
  assert_allowed red "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Read",cwd:$cwd,tool_input:{file_path:"tests/witness.rs"}}')"
  assert_allowed red "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Read",cwd:$cwd,tool_input:{file_path:"crates/bombay/src/lib.rs"}}')"
  assert_allowed red "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Grep",cwd:$cwd,tool_input:{path:"tests"}}')"
  assert_allowed red "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"cargo test --test witness 2>&1"}}')"
  assert_allowed red "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"sed -n 1,5p tests/witness.rs 2>/dev/null"}}')"
  assert_allowed blue "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Edit",cwd:$cwd,tool_input:{file_path:"crates/demo/src/lib.rs"}}')"
  assert_allowed blue "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"cargo test --manifest-path tests/witness.rs 2>&1"}}')"
  assert_allowed blue "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"sed -n 1,5p tests/witness.rs | grep -i exact"}}')"
  assert_allowed red "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"grep test-runner tests/witness.rs"}}')"

  agy_allow=$(ANTIGAME_FORCE_BASH_REALPATH=$FORCE_FALLBACK bash architecture/antigame-guard.sh --agy --role red <<< \
    "$(jq -cn --arg cwd "$work/repo" '{cwd:$cwd,toolCall:{name:"read_file",args:{Path:"tests/witness.rs"}}}')")
  grep -q '"decision":"allow"' <<< "$agy_allow"

  agy_deny=$(ANTIGAME_FORCE_BASH_REALPATH=$FORCE_FALLBACK bash architecture/antigame-guard.sh --agy --role red <<< \
    "$(jq -cn --arg cwd "$work/repo" '{cwd:$cwd,toolCall:{name:"read_file",args:{Path:"crates/demo/src/lib.rs"}}}')")
  grep -q '"decision":"deny"' <<< "$agy_deny"

  # Path tool denials (direct, symlinked file, dangling symlink, `..` after symlink dir, subdirectory cwd, broad Grep root)
  assert_denied red "forbids reading private source" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Read",cwd:$cwd,tool_input:{file_path:"crates/demo/src/lib.rs"}}')"
  assert_denied blue "forbids touching test/oracle/harness path" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Edit",cwd:$cwd,tool_input:{file_path:"tests/witness.rs"}}')"
  assert_denied red "forbids reading private source" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Read",cwd:$cwd,tool_input:{file_path:"tests/sym_file.rs"}}')"
  assert_denied blue "forbids touching test/oracle/harness path" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Edit",cwd:$cwd,tool_input:{file_path:"crates/demo/sym_test.rs"}}')"
  assert_denied red "allows edits ONLY under tests" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Write",cwd:$cwd,tool_input:{file_path:"tests/dangling_src.rs"}}')"
  assert_denied red "forbids reading private source" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Read",cwd:$cwd,tool_input:{file_path:"tests/sym_dir/../lib.rs"}}')"
  assert_denied red "forbids reading private source" \
    "$(jq -cn --arg cwd "$work/repo/tests" '{tool_name:"Read",cwd:$cwd,tool_input:{file_path:"../crates/demo/src/lib.rs"}}')"
  assert_denied red "scope searches to docs/ or tests/" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Grep",cwd:$cwd,tool_input:{path:"crates"}}')"

  # Bash command denials (F1/F2/F5/F7: git show HEAD:..., $PWD/..., brace group, globs, bash -c, /bin/rm, git reset, Red mutation, root scan)
  assert_denied red "shell access to private" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"cat crates/bombay/src/lib.rs crates/demo/src/lib.rs"}}')"
  assert_denied red "shell access to private" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"git show HEAD:crates/demo/src/lib.rs"}}')"
  assert_denied red "unexpanded variable, tilde, or escape" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"cat \"$PWD/crates/demo/src/lib.rs\""}}')"
  brace_cmd='cat {tests/witness.rs,crates/demo/src/lib.rs}'
  assert_denied red "shell access to private" \
    "$(jq -cn --arg cwd "$work/repo" --arg cmd "$brace_cmd" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:$cmd}}')"
  assert_denied red "shell access to private" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"cat crates/demo/s*/lib.rs"}}')"
  assert_denied red "shell access to private" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"cat tests/sym_file.rs"}}')"
  assert_denied red "shell access to private" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"grep -r fn crates/demo/src"}}')"
  assert_denied red "broad shell scan of repository root" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"grep -r fn ."}}')"
  assert_denied red "shell mutation outside tests/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"cp tests/witness.rs Cargo.toml"}}')"
  assert_denied red "shell mutation outside tests/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"sed -i.bak \"s/a/b/\" Cargo.toml"}}')"
  assert_denied red "shell mutation outside tests/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"sed -i'\'''\'' \"s/a/b/\" architecture/verify-antigame.sh"}}')"
  assert_denied red "shell mutation outside tests/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"sed --in-place \"s/a/b/\" Cargo.toml"}}')"
  assert_denied red "shell mutation outside tests/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"sed -E -i \"s/a/b/\" Cargo.toml"}}')"
  assert_denied red "shell mutation outside tests/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"sed -e \"s/a/b/\" -i Cargo.toml"}}')"
  assert_denied red "shell mutation outside tests/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"sed -E -i.bak \"s/a/b/\" Cargo.toml"}}')"
  assert_denied red "shell mutation outside tests/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"sed -E --in-place=.bak \"s/a/b/\" Cargo.toml"}}')"
  assert_denied red "shell mutation outside tests/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"sed -E '\''s/a/b/;s/c/d/'\'' -i Cargo.toml"}}')"
  assert_denied red "shell mutation outside tests/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"sed -e '\''s|a|b|'\'' -i Cargo.toml"}}')"
  assert_denied red "shell mutation outside tests/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"sed -e '\''s/a/&/'\'' -i Cargo.toml"}}')"
  assert_denied red "shell mutation outside tests/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"find architecture -name \"*.sh\" -delete"}}')"
  assert_denied red "recursive search or git content inspection" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"git grep fn"}}')"
  assert_denied red "recursive search or git content inspection" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"grep --recursive fn"}}')"
  assert_denied red "recursive search or git content inspection" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"grep fn -r"}}')"
  assert_denied red "recursive search or git content inspection" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"grep -A 3 --color=never -r fn"}}')"
  assert_denied red "recursive search or git content inspection" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"false ||git grep fn"}}')"
  assert_denied red "recursive search or git content inspection" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"true |git show HEAD"}}')"
  assert_denied red "recursive search or git content inspection" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"grep \"fn\\|struct\" -r"}}')"
  assert_denied red "recursive search or git content inspection" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"grep fn \\\n  -r"}}')"
  assert_denied red "recursive search or git content inspection" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"grep --directories=recurse fn"}}')"
  assert_denied red "recursive search or git content inspection" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"grep \"-r\" fn"}}')"
  assert_denied red "recursive search or git content inspection" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"grep -rne^fn"}}')"
  assert_denied red "recursive search or git content inspection" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"grep -d recurse fn"}}')"
  assert_denied red "recursive search or git content inspection" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"grep -\\\nr fn"}}')"
  assert_denied red "recursive search or git content inspection" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"grep --directories recurse fn"}}')"
  assert_denied red "recursive search or git content inspection" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"grep --directories=\"recurse\" fn"}}')"
  assert_denied red "recursive search or git content inspection" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"grep -nd recurse fn"}}')"
  assert_denied blue "shell mutation of tests/ or architecture/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"rm -f tests/witness.rs"}}')"
  assert_denied blue "shell mutation of tests/ or architecture/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"sed -i.bak \"s/a/b/\" tests/witness.rs"}}')"
  assert_denied blue "shell mutation of tests/ or architecture/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"sed -i'\'''\'' \"s/a/b/\" tests/witness.rs"}}')"
  assert_denied blue "shell mutation of tests/ or architecture/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"sed --in-place \"s/a/b/\" tests/witness.rs"}}')"
  assert_denied blue "shell mutation of tests/ or architecture/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"sed -E -i \"s/a/b/\" tests/witness.rs"}}')"
  assert_denied blue "shell mutation of tests/ or architecture/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"sed -e \"s/a/b/\" -i tests/witness.rs"}}')"
  assert_denied blue "shell mutation of tests/ or architecture/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"sed -E -i.bak \"s/a/b/\" tests/witness.rs"}}')"
  assert_denied blue "shell mutation of tests/ or architecture/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"sed -E --in-place=.bak \"s/a/b/\" tests/witness.rs"}}')"
  assert_denied blue "shell mutation of tests/ or architecture/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"sed -e '\''s|a|b|'\'' -i tests/witness.rs"}}')"
  assert_denied blue "shell mutation of tests/ or architecture/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"sed -E '\''s/a/b/;s/c/d/'\'' -i tests/witness.rs"}}')"
  assert_denied blue "shell mutation of tests/ or architecture/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"sed -e '\''s/a/&/'\'' -i tests/witness.rs"}}')"
  assert_denied blue "shell mutation of tests/ or architecture/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"sed -e \"s#a\\|b#c#\" -i tests/witness.rs"}}')"
  assert_denied blue "shell mutation of tests/ or architecture/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"sed -E -e '\''s/a/b/'\'' \\\n  -i tests/witness.rs"}}')"
  assert_denied blue "shell mutation of tests/ or architecture/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"find tests -name \"*.rs\" -exec echo {} \\; -delete"}}')"
  assert_denied blue "shell mutation of tests/ or architecture/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"sed -\\\ni '\''s/a/b/'\'' tests/witness.rs"}}')"
  assert_denied blue "shell mutation of tests/ or architecture/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"sed -e '\''s/a/b/\ns/c/d/'\'' -i tests/witness.rs"}}')"
  assert_denied blue "shell mutation of tests/ or architecture/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"# don'\''t mutate\nsed -e '\''s|a|b|'\'' -i tests/witness.rs"}}')"
  assert_denied blue "shell mutation of tests/ or architecture/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"find tests -name \"*.rs\" -delete"}}')"
  assert_denied blue "shell mutation of tests/ or architecture/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"bash -c '\''rm tests/witness.rs'\''"}}')"
  assert_denied blue "shell mutation of tests/ or architecture/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"/bin/rm tests/witness.rs"}}')"
  assert_denied blue "globbed shell mutation reaching tests/ or architecture/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"rm crates/*/tests/x.rs"}}')"
  assert_denied blue "workspace-wide git stash/reset/clean is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"git reset --hard"}}')"
  assert_denied blue "shell mutation of tests/ or architecture/ is forbidden" \
    "$(jq -cn --arg cwd "$work/repo" '{tool_name:"Bash",cwd:$cwd,tool_input:{command:"sed -i \"s/a/b/\" tests/witness.rs"}}')"
done

echo "verify-antigame-test: role jails, clean-room read guard, theatrical-test ban, AST rules, and G3 defect inversion pass"
