#!/usr/bin/env bash
# Run from the repository root.
set -euo pipefail

guard=$PWD/architecture/trybuild-group.sh
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
root=$work/repo
mkdir -p "$root/crates/demo/tests" "$root/tests/probe/tests" "$root/examples" "$root/.config"
printf '[workspace]\nmembers = ["crates/demo", "tests/probe"]\n' > "$root/Cargo.toml"
printf '[package]\nname = "demo-rs"\n' > "$root/crates/demo/Cargo.toml"
printf '[package]\nname = "probe"\n' > "$root/tests/probe/Cargo.toml"
cat > "$root/crates/demo/tests/surface.rs" <<'RUST'
#[test]
fn surface_compile_contract() {
    let cases = trybuild::TestCases::new();
    cases.pass("tests/ui/pass.rs");
}

#[tokio::test]
async fn runtime_behavior_stays_parallel() {}
RUST
cat > "$root/tests/probe/tests/imported.rs" <<'RUST'
#[test]
// A comment between the attributes and the function keeps the test.
#[cfg_attr(miri, ignore)]
fn imported_cases_are_found() {
    trybuild::TestCases::new().compile_fail("tests/ui/fail.rs");
}
RUST

group='[test-groups]
trybuild = { max-threads = 1 }
'
profiles='[profile.mutants]
inherits = "default"

[profile.domain-mutants]
inherits = "default"'
write_config() {
  printf '%s\n[[profile.default.overrides]]\ntest-group = "trybuild"\nfilter = """\n%s\n"""\n\n%s\n' \
    "$1" "$2" "${3:-$profiles}" > "$root/.config/nextest.toml"
}
both='(binary_id(=demo-rs::surface) & test(=surface_compile_contract))
| (binary_id(=probe::imported) & test(=imported_cases_are_found))'

invoke() {
  local want=$1 code=0
  actual=$(bash "$guard" "$root" 2>&1) || code=$?
  if [ "$code" != "$want" ]; then
    printf 'trybuild-group-test: expected exit %s, got %s:\n%s\n' "$want" "$code" "$actual" >&2
    exit 1
  fi
}
expect_line() {
  grep -Fxq -- "$1" <<< "$actual" ||
    { printf 'trybuild-group-test: missing line <%s> in:\n%s\n' "$1" "$actual" >&2; exit 1; }
}

write_config "$group" "$both"
invoke 0
[ "$actual" = 'trybuild-group: 2 trybuild tests are serialized' ]

# A Trybuild caller missing from the group.
write_config "$group" '(binary_id(=demo-rs::surface) & test(=surface_compile_contract))'
invoke 1
expect_line '-(binary_id(=probe::imported) & test(=imported_cases_are_found))'

# A group entry that names no Trybuild caller takes parallelism from a test.
write_config "$group" "$both
| (binary_id(=demo-rs::surface) & test(=runtime_behavior_stays_parallel))"
invoke 1
expect_line '+(binary_id(=demo-rs::surface) & test(=runtime_behavior_stays_parallel))'

# The group must hold one test at a time.
write_config '[test-groups]
trybuild = { max-threads = 2 }
' "$both"
invoke 1
expect_line 'trybuild-group: .config/nextest.toml must define trybuild = { max-threads = 1 } under [test-groups]'

# Filters of another override do not count as group members.
printf '%s\n[[profile.default.overrides]]\ntest-group = "other"\nfilter = """\n%s\n"""\n\n%s\n' "$group" "$both" "$profiles" \
  > "$root/.config/nextest.toml"
invoke 1
expect_line 'trybuild-group: .config/nextest.toml holds 0 [[profile.default.overrides]] with test-group = "trybuild"; keep exactly one'

# A trybuild override of another profile leaves the default profile parallel.
write_config "$group" "$both"
sed 's/^\[\[profile\.default\.overrides\]\]$/[[profile.mutants.overrides]]/' "$root/.config/nextest.toml" > "$work/nextest.toml"
mv "$work/nextest.toml" "$root/.config/nextest.toml"
grep -Fxq '[[profile.mutants.overrides]]' "$root/.config/nextest.toml"
invoke 1
expect_line 'trybuild-group: only [[profile.default.overrides]] of .config/nextest.toml may set test-group; found in profile mutants'

# A child profile's overrides come first, so any test-group there would shadow
# the inherited trybuild assignment.
write_config "$group" "$both" "$profiles

[[profile.mutants.overrides]]
filter = \"all()\"
test-group = \"other\""
invoke 1
expect_line 'trybuild-group: only [[profile.default.overrides]] of .config/nextest.toml may set test-group; found in profile mutants'

# Any further profile must inherit default too.
write_config "$group" "$both" "$profiles

[profile.ci]
slow-timeout = \"60s\""
invoke 1
expect_line 'trybuild-group: [profile.ci] of .config/nextest.toml must hold inherits = "default" to keep the trybuild group'

# An earlier override of default that sets test-group takes the tests first.
printf '%s\n[[profile.default.overrides]]\nfilter = "all()"\ntest-group = "other"\n\n[[profile.default.overrides]]\ntest-group = "trybuild"\nfilter = """\n%s\n"""\n\n%s\n' \
  "$group" "$both" "$profiles" > "$root/.config/nextest.toml"
invoke 1
expect_line 'trybuild-group: the trybuild override must be the first [[profile.default.overrides]] of .config/nextest.toml'

# Both mutation profiles must exist.
for profile in mutants domain-mutants; do
  write_config "$group" "$both" "${profiles/"[profile.$profile]
inherits = \"default\""/}"
  invoke 1
  expect_line "trybuild-group: .config/nextest.toml must define [profile.$profile]"
done

# Each mutation profile must inherit the default overrides.
for profile in mutants domain-mutants; do
  write_config "$group" "$both" "${profiles/"[profile.$profile]
inherits = \"default\""/"[profile.$profile]"}"
  invoke 1
  expect_line "trybuild-group: [profile.$profile] of .config/nextest.toml must hold inherits = \"default\" to keep the trybuild group"
done

# Nextest names a test inside a module by its path, so the guard rejects it.
write_config "$group" "$both"
cat > "$root/crates/demo/tests/nested.rs" <<'RUST'
mod compile {
    #[test]
    fn nested_contract() {
        trybuild::TestCases::new().pass("tests/ui/pass.rs");
    }
}
RUST
invoke 1
expect_line 'trybuild-group: crates/demo/tests/nested.rs builds trybuild::TestCases inside a mod; keep it at file scope'
rm "$root/crates/demo/tests/nested.rs"

mkdir "$root/crates/demo/tests/split"
cat > "$root/crates/demo/tests/split/cases.rs" <<'RUST'
#[test]
fn split_contract() {
    trybuild::TestCases::new().pass("tests/ui/pass.rs");
}
RUST
invoke 1
expect_line 'trybuild-group: crates/demo/tests/split/cases.rs:split_contract is in a test submodule; move it to a top-level test file'
rm -r "$root/crates/demo/tests/split"

# A helper builds the cases outside the grouped test that calls it.
cat > "$root/crates/demo/tests/helper.rs" <<'RUST'
#[test]
fn calls_helper() {
    run_cases();
}

fn run_cases() {
    let _ = trybuild::TestCases::new();
}
RUST
invoke 1
expect_line 'trybuild-group: crates/demo/tests/helper.rs:7 builds trybuild::TestCases outside a file-scope #[test] function'
rm "$root/crates/demo/tests/helper.rs"

# An alias hides the call from the caller rule.
cat > "$root/crates/demo/tests/alias.rs" <<'RUST'
use trybuild::TestCases as Cases;
#[test]
fn t() {
    let _ = Cases::new();
}
RUST
invoke 1
expect_line 'trybuild-group: crates/demo/tests/alias.rs:1 names trybuild other than in a direct trybuild::TestCases::new() call: use trybuild::TestCases as Cases;'
rm "$root/crates/demo/tests/alias.rs"

# A raw identifier names the crate without matching the direct-call pattern.
cat > "$root/crates/demo/tests/raw.rs" <<'RUST'
#[test]
fn raw_contract() {
    let _ = r#trybuild::TestCases::new();
}
RUST
invoke 1
expect_line 'trybuild-group: crates/demo/tests/raw.rs:3 names trybuild other than in a direct trybuild::TestCases::new() call:     let _ = r#trybuild::TestCases::new();'
rm "$root/crates/demo/tests/raw.rs"

# tools/ holds workspace members too.
mkdir -p "$root/tools/sample/tests"
printf '[package]\nname = "sample"\n' > "$root/tools/sample/Cargo.toml"
cat > "$root/tools/sample/tests/compile.rs" <<'RUST'
#[test]
fn tool_compile_contract() {
    trybuild::TestCases::new().pass("tests/ui/pass.rs");
}
RUST
invoke 1
expect_line '-(binary_id(=sample::compile) & test(=tool_compile_contract))'
write_config "$group" "$both
| (binary_id(=sample::compile) & test(=tool_compile_contract))"
invoke 0
[ "$actual" = 'trybuild-group: 3 trybuild tests are serialized' ]
rm -r "$root/tools"
write_config "$group" "$both"

# A single-line filter counts as the group filter, in either string form and on
# either side of test-group.
one_line="${both//$'\n'/ }"
for form in "filter = \"$one_line\"
test-group = \"trybuild\"" "test-group = 'trybuild'
filter = '$one_line'"; do
  printf '%s\n[[profile.default.overrides]]\n%s\n\n%s\n' "$group" "$form" "$profiles" > "$root/.config/nextest.toml"
  invoke 0
  [ "$actual" = 'trybuild-group: 2 trybuild tests are serialized' ]
done
printf '%s\n[[profile.default.overrides]]\ntest-group = "trybuild"\nfilter = "all()"\n\n%s\n' "$group" "$profiles" \
  > "$root/.config/nextest.toml"
invoke 1
expect_line '+all()'

# A second trybuild override would serialize what its filter names.
write_config "$group" "$both"
printf '\n[[profile.default.overrides]]\ntest-group = "trybuild"\nfilter = "all()"\n' >> "$root/.config/nextest.toml"
invoke 1
expect_line 'trybuild-group: .config/nextest.toml holds 2 [[profile.default.overrides]] with test-group = "trybuild"; keep exactly one'
printf '\n[[profile.default.overrides]]\nfilter = """\nall()\n"""\ntest-group = "trybuild"\n' >> "$root/.config/nextest.toml"
invoke 1
expect_line 'trybuild-group: .config/nextest.toml holds 3 [[profile.default.overrides]] with test-group = "trybuild"; keep exactly one'

# An inline comment after the group name still assigns the group.
write_config "$group" "$both"
printf '\n[[profile.default.overrides]]\nfilter = "all()"\ntest-group = "trybuild" # comment\n' >> "$root/.config/nextest.toml"
invoke 1
expect_line 'trybuild-group: .config/nextest.toml holds 2 [[profile.default.overrides]] with test-group = "trybuild"; keep exactly one'

# A platform, default-filter or any other key narrows or widens the group.
for extra in 'platform = "cfg(windows)"|filter, platform, test-group' \
  'default-filter = "all()"|default-filter, filter, test-group'; do
  keys=${extra#*|} extra=${extra%%|*}
  write_config "$group" "$both"
  sed "s/^test-group = \"trybuild\"\$/&\\
$extra/" "$root/.config/nextest.toml" > "$work/nextest.toml"
  mv "$work/nextest.toml" "$root/.config/nextest.toml"
  grep -Fxq "$extra" "$root/.config/nextest.toml"
  invoke 1
  expect_line "trybuild-group: the trybuild override in .config/nextest.toml may set only filter and test-group; it sets $keys"
done

# An empty term between two separators is refused, not dropped.
write_config "$group" "$both
|"
invoke 1
expect_line 'trybuild-group: the filter of the trybuild override in .config/nextest.toml holds an empty term'

# rustc names fn r#raw_name() raw_name but fn r#type() r#type, so the guard
# refuses raw identifiers on Trybuild test names.
write_config "$group" "$both"
for name in raw_name type; do
  cat > "$root/crates/demo/tests/rawname.rs" <<RUST
#[test]
fn r#$name() { let _ = trybuild::TestCases::new(); }
RUST
  invoke 1
  expect_line "trybuild-group: crates/demo/tests/rawname.rs:r#$name uses a raw identifier; name the test without r#"
done
rm "$root/crates/demo/tests/rawname.rs"

# A renamed dependency hides trybuild from the source rules.
cp "$root/crates/demo/Cargo.toml" "$work/Cargo.toml"
printf '\n[dev-dependencies]\nui = { package = "trybuild", version = "1" }\n' >> "$root/crates/demo/Cargo.toml"
invoke 1
expect_line 'trybuild-group: crates/demo/Cargo.toml renames the trybuild dependency; depend on it as trybuild'
cp "$work/Cargo.toml" "$root/crates/demo/Cargo.toml"
printf '[workspace.dependencies]\nui = { package = "trybuild", version = "1" }\n' > "$root/Cargo.toml"
invoke 1
expect_line 'trybuild-group: Cargo.toml renames the trybuild dependency; depend on it as trybuild'
printf '[workspace.dependencies]\ntrybuild = { version = "1" }\n' > "$root/Cargo.toml"
invoke 0
rm "$root/Cargo.toml"
invoke 1
expect_line 'trybuild-group: Cargo.toml is missing'
printf '[workspace]\nmembers = ["crates/demo", "tests/probe"]\n' > "$root/Cargo.toml"

# A [[test]] target renaming or aliasing tests/surface.rs (including ./ or .. paths
# that Cargo 2024 keeps alongside autodiscovered surface) is refused outright.
cp "$root/crates/demo/Cargo.toml" "$work/Cargo.toml"
write_config "$group" "$both"
for spec in 'contract|tests/surface.rs' 'contract|tests/./surface.rs' 'surface|./tests/../tests/surface.rs' "contract|$root/crates/demo/tests/surface.rs"; do
  tname=${spec%%|*} rel_path=${spec#*|}
  cp "$work/Cargo.toml" "$root/crates/demo/Cargo.toml"
  printf '\n[[test]]\nname = "%s"\npath = "%s"\n' "$tname" "$rel_path" >> "$root/crates/demo/Cargo.toml"
  invoke 1
  expect_line "[[test]] must not rename or alias tests/surface.rs (got name = $tname, path = $rel_path)"
done
cp "$work/Cargo.toml" "$root/crates/demo/Cargo.toml"
printf '\n[[test]]\nname = "surface"\npath = "tests/surface.rs"\n' >> "$root/crates/demo/Cargo.toml"
invoke 0
cp "$work/Cargo.toml" "$root/crates/demo/Cargo.toml"

# Another package pointing a [[test]] at crates/demo/tests/surface.rs is refused too,
# including when that member's Cargo.toml is a symlink. Same-package non-test targets
# (e.g. [[example]] with test = true) are refused as well.
cp "$root/crates/demo/Cargo.toml" "$work/Cargo.toml"
printf '\n[[example]]\nname = "second_suite"\npath = "tests/surface.rs"\ntest = true\n' >> "$root/crates/demo/Cargo.toml"
invoke 1
expect_line 'trybuild-group: crates/demo/Cargo.toml maps trybuild source crates/demo/tests/surface.rs as [example] (second_suite)'
cp "$work/Cargo.toml" "$root/crates/demo/Cargo.toml"

cp "$root/tests/probe/Cargo.toml" "$work/probe-Cargo.toml"
printf '\n[[test]]\nname = "borrowed_surface"\npath = "../../crates/demo/tests/surface.rs"\n' >> "$work/symlinked-Cargo.toml"
cat "$work/probe-Cargo.toml" "$work/symlinked-Cargo.toml" > "$work/linked-manifest.toml"
rm "$root/tests/probe/Cargo.toml"
ln -s "$work/linked-manifest.toml" "$root/tests/probe/Cargo.toml"
invoke 1
expect_line 'trybuild-group: tests/probe/Cargo.toml maps trybuild source crates/demo/tests/surface.rs from another package'
rm "$root/tests/probe/Cargo.toml"
cp "$work/probe-Cargo.toml" "$root/tests/probe/Cargo.toml"
write_config "$group" "$both"

# Tool failures inside profile enumeration or nested-module scanning must fail closed.
mkdir -p "$work/stub-bin"
real_jq=$(command -v jq)
real_ag=$(command -v ast-grep)
cat > "$work/stub-bin/jq" <<EOF
#!/usr/bin/env bash
if [[ "\$*" == *'keys[] | select(. != "default")'* ]]; then exit 5; fi
exec "$real_jq" "\$@"
EOF
chmod +x "$work/stub-bin/jq"
if PATH="$work/stub-bin:$PATH" bash "$guard" "$root" > /dev/null 2>&1; then
  echo 'trybuild-group-test: profile enumeration jq failure exited 0' >&2
  exit 1
fi
rm "$work/stub-bin/jq"

cat > "$work/stub-bin/ast-grep" <<EOF
#!/usr/bin/env bash
if [[ "\$*" == *'kind: mod_item'* ]]; then exit 5; fi
exec "$real_ag" "\$@"
EOF
chmod +x "$work/stub-bin/ast-grep"
if PATH="$work/stub-bin:$PATH" bash "$guard" "$root" > /dev/null 2>&1; then
  echo 'trybuild-group-test: nested mod_item ast-grep failure exited 0' >&2
  exit 1
fi
rm -rf "$work/stub-bin"

# extern crate can rename the crate as well.
echo 'extern crate trybuild as ui;' > "$root/crates/demo/tests/extern.rs"
invoke 1
expect_line 'trybuild-group: crates/demo/tests/extern.rs:1 names trybuild other than in a direct trybuild::TestCases::new() call: extern crate trybuild as ui;'
rm "$root/crates/demo/tests/extern.rs"

write_config "$group" "$both"
invoke 0
echo 'trybuild-group-test: group membership, filter forms, override keys, override order, raw names, renamed dependencies, profiles, stale entries, thread limit, call forms, scopes, and test placement pass'
