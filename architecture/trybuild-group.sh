#!/usr/bin/env bash
# Usage: trybuild-group.sh [repository root]
# Trybuild suites of one package share target/tests/trybuild/<package>. Two of
# them running at once can substitute each other's fixtures (#555), so every
# test function that builds trybuild::TestCases must belong to the trybuild
# test group of .config/nextest.toml, and that group must name nothing else.
set -euo pipefail
cd -- "${1:-.}"
config=.config/nextest.toml
# Every workspace member sits in one of these folders. A fixture tree may lack some.
scopes=()
for scope in crates tests tools examples; do
  [ -d "$scope" ] && scopes+=("$scope")
done
[ "${#scopes[@]}" -gt 0 ] ||
  { echo 'trybuild-group: none of crates, tests, tools or examples is a folder' >&2; exit 1; }

# shellcheck disable=SC2016 # $NAME is an ast-grep metavariable.
callers_rule='
id: trybuild-caller
language: rust
rule:
  kind: function_item
  all:
    - has:
        field: name
        pattern: $NAME
    - has:
        stopBy: end
        pattern: trybuild::TestCases::new()
'
# A use, an alias or a glob import would let a call escape the caller rule.
indirect_rule='
id: trybuild-indirect
language: rust
rule:
  kind: identifier
  regex: ^(r#)?trybuild$
  not:
    inside:
      stopBy: end
      pattern: trybuild::TestCases::new()
'
# In tree-sitter-rust, #[test] is an attribute_item that precedes its
# function_item as a sibling. The nearest enclosing function must carry it and
# sit at file scope, so a helper or a nested function never builds the cases.
untested_rule='
id: trybuild-untested
language: rust
rule:
  pattern: trybuild::TestCases::new()
  not:
    inside:
      kind: function_item
      stopBy:
        kind: function_item
      follows:
        pattern: "#[test]"
        stopBy:
          not:
            any: [{ kind: attribute_item }, { kind: line_comment }, { kind: block_comment }]
      not:
        inside:
          kind: function_item
          stopBy: end
'

package_name() {
  taplo get -f "$1/Cargo.toml" -o json | jq -er '.package.name | select(type == "string" and length > 0)'
}

resolve_manifest_path() {
  case "$2" in
    /*) printf '%s\n' "$2" ;;
    *) printf '%s/%s\n' "$1" "$2" ;;
  esac
}

binary_name() {
  local package=$1 stem=$2 default_bin=${2%.rs} parsed target=$1/tests/$2
  local matched=0 tname tpath resolved rows autotests_off
  parsed=$(taplo get -f "$package/Cargo.toml" -o json) || return 1
  rows=$(jq -r '(.test // [])[] | [.name, (.path // ("tests/" + .name + ".rs"))] | @tsv' <<< "$parsed") || return 1
  autotests_off=$(jq -r '.package.autotests == false' <<< "$parsed") || return 1
  while IFS=$'\t' read -r tname tpath; do
    [ -n "$tname" ] || continue
    resolved=$(resolve_manifest_path "$package" "$tpath")
    if [ "$resolved" -ef "$target" ]; then
      if [ "$tname" != "$default_bin" ] || [ "$tpath" != "tests/$stem" ]; then
        echo "[[test]] must not rename or alias tests/$stem (got name = $tname, path = $tpath)" >&2
        return 1
      fi
      matched=$((matched + 1))
    elif [ "$tname" = "$default_bin" ]; then
      echo "[[test]] name = $default_bin points away from tests/$stem" >&2
      return 1
    fi
  done <<< "$rows"
  if [ "$matched" -gt 1 ]; then
    echo "multiple [[test]] targets map tests/$stem" >&2
    return 1
  elif [ "$matched" -eq 0 ] && [ "$autotests_off" = true ]; then
    echo "autotests = false hides tests/$stem without a [[test]] entry" >&2
    return 1
  fi
  printf '%s\n' "$default_bin"
}

# A renamed dependency (ui = { package = "trybuild" }) names the crate under
# another identifier, so no source rule could see its calls. Another package or
# non-test target pointing at a Trybuild file would schedule an ungrouped copy.
manifests() {
  local manifest list parsed pkg_dir cfile tkind tname tpath resolved raw_callers raw_manifests target_rows
  local caller_files=()
  [ -f Cargo.toml ] || { echo 'trybuild-group: Cargo.toml is missing' >&2; return 1; }
  raw_callers=$(ast-grep scan --inline-rules "$callers_rule" --json=stream "${scopes[@]}" | jq -r '.file' | env LC_ALL=C sort -u) || return 1
  while IFS= read -r cfile; do
    [ -n "$cfile" ] && caller_files+=("$cfile")
  done <<< "$raw_callers"
  raw_manifests=$(find -L "${scopes[@]}" -name Cargo.toml -type f) || return 1
  list=$(printf 'Cargo.toml\n%s\n' "$raw_manifests" | sed '/^$/d' | env LC_ALL=C sort -u)
  while IFS= read -r manifest; do
    [ -n "$manifest" ] || continue
    parsed=$(taplo get -f "$manifest" -o json) || return 1
    jq -e '([.. | objects | to_entries[] | select((.value | type == "object") and .value.package == "trybuild" and .key != "trybuild")] | length) == 0' <<< "$parsed" > /dev/null ||
      { echo "trybuild-group: $manifest renames the trybuild dependency; depend on it as trybuild" >&2; return 1; }
    [ "${#caller_files[@]}" -gt 0 ] || continue
    pkg_dir=$(dirname -- "$manifest")
    target_rows=$(jq -r '
      ((.test // [])[] | ["test", (.name // ""), (.path // ("tests/" + (.name // "") + ".rs"))]),
      ((.bench // [])[] | ["bench", (.name // ""), (.path // ("benches/" + (.name // "") + ".rs"))]),
      ((.example // [])[] | ["example", (.name // ""), (.path // ("examples/" + (.name // "") + ".rs"))]),
      ((.bin // [])[] | ["bin", (.name // ""), (.path // ("src/bin/" + (.name // "") + ".rs"))]),
      (if (.lib | type) == "object" then ["lib", (.lib.name // "lib"), (.lib.path // "src/lib.rs")] else empty end)
      | @tsv
    ' <<< "$parsed") || return 1
    while IFS=$'\t' read -r tkind tname tpath; do
      [ -n "$tkind" ] || continue
      resolved=$(resolve_manifest_path "$pkg_dir" "$tpath")
      for cfile in "${caller_files[@]}"; do
        [ "$resolved" -ef "$cfile" ] || continue
        if [ ! "$pkg_dir" -ef "${cfile%/tests/*}" ]; then
          echo "trybuild-group: $manifest maps trybuild source $cfile from another package" >&2
          return 1
        elif [ "$tkind" != test ]; then
          echo "trybuild-group: $manifest maps trybuild source $cfile as [$tkind] ($tname)" >&2
          return 1
        fi
      done
    done <<< "$target_rows"
  done <<< "$list"
}

# Fail unless every mention of trybuild is a direct trybuild::TestCases::new()
# in a file-scope #[test] function.
forms() {
  local found
  found=$(ast-grep scan --inline-rules "$indirect_rule" --json=stream "${scopes[@]}" |
    jq -r '"trybuild-group: \(.file):\(.range.start.line + 1) names trybuild other than in a direct trybuild::TestCases::new() call: \(.lines)"')
  if [ -n "$found" ]; then printf '%s\n' "$found" >&2; return 1; fi
  found=$(ast-grep scan --inline-rules "$untested_rule" --json=stream "${scopes[@]}" |
    jq -r '"trybuild-group: \(.file):\(.range.start.line + 1) builds trybuild::TestCases outside a file-scope #[test] function"')
  if [ -n "$found" ]; then printf '%s\n' "$found" >&2; return 1; fi
}

# Print one exact Nextest filter per caller, or fail when the caller sits where
# the function name alone does not name the test.
callers() {
  local file name nested package stem bin pkg_name rows
  rows=$(ast-grep scan --inline-rules "$callers_rule" --json=stream "${scopes[@]}" |
    jq -r '[.file, .metaVariables.single.NAME.text] | @tsv') || return 1
  while IFS=$'\t' read -r file name; do
    [ -n "$file" ] || continue
    case "$name" in r\#*)
      echo "trybuild-group: $file:$name uses a raw identifier; name the test without r#" >&2
      return 1 ;;
    esac
    package=${file%/tests/*}
    stem=${file#"$package"/tests/}
    case "$file" in */tests/*) ;; *)
      echo "trybuild-group: $file:$name builds trybuild::TestCases outside an integration test" >&2
      return 1 ;;
    esac
    case "$stem" in */*)
      echo "trybuild-group: $file:$name is in a test submodule; move it to a top-level test file" >&2
      return 1 ;;
    esac
    [ -f "$package/Cargo.toml" ] ||
      { echo "trybuild-group: no Cargo.toml for $file" >&2; return 1; }
    if ! pkg_name=$(package_name "$package"); then
      echo "trybuild-group: $package/Cargo.toml has no package.name for $file" >&2
      return 1
    fi
    if ! bin=$(binary_name "$package" "$stem"); then
      echo "trybuild-group: $package/Cargo.toml cannot resolve binary for $file" >&2
      return 1
    fi
    printf '(binary_id(=%s::%s) & test(=%s))\n' "$pkg_name" "$bin" "$name"
  done <<< "$rows"
  nested=$(ast-grep scan --inline-rules "$callers_rule
  inside:
    kind: mod_item
    stopBy: end" --json=stream "${scopes[@]}" | jq -r '.file') || return 1
  if [ -n "$nested" ]; then
    while IFS= read -r file; do
      echo "trybuild-group: $file builds trybuild::TestCases inside a mod; keep it at file scope" >&2
    done <<< "$nested"
    return 1
  fi
}

fail() {
  echo "trybuild-group: $*" >&2
  exit 1
}

[ -f "$config" ] || fail "$config is missing"
toml=$(taplo get -f "$config" -o json) || fail "taplo cannot parse $config"
query() {
  jq "$@" <<< "$toml"
}
query -e '."test-groups".trybuild == {"max-threads": 1}' > /dev/null ||
  fail "$config must define trybuild = { max-threads = 1 } under [test-groups]"
# Nextest assigns a test to the group of the first matching override that sets
# test-group, and a profile's own overrides come before the ones it inherits.
# So every other profile inherits default and sets no test-group, and the
# trybuild override is the first override of default.
for profile in mutants domain-mutants; do
  # shellcheck disable=SC2016 # $p is a jq variable.
  query -e --arg p "$profile" '.profile | has($p)' > /dev/null ||
    fail "$config must define [profile.$profile]"
done
other_profiles=$(query -r '(.profile // {}) | keys[] | select(. != "default")')
while IFS= read -r profile; do
  [ -n "$profile" ] || continue
  # shellcheck disable=SC2016 # $p is a jq variable.
  query -e --arg p "$profile" '.profile[$p].inherits == "default"' > /dev/null ||
    fail "[profile.$profile] of $config must hold inherits = \"default\" to keep the trybuild group"
done <<< "$other_profiles"
# shellcheck disable=SC2016 # $p is a jq variable.
others=$(query -r '[(.profile // {}) | to_entries[] | select(.key != "default") | .key as $p
  | (.value.overrides // [])[] | select(has("test-group")) | $p] | unique | join(", ")')
[ -z "$others" ] ||
  fail "only [[profile.default.overrides]] of $config may set test-group; found in profile $others"
override=$(query -c '[(.profile.default.overrides // [])[] | select(."test-group" == "trybuild")]')
count=$(jq 'length' <<< "$override")
[ "$count" = 1 ] ||
  fail "$config holds $count [[profile.default.overrides]] with test-group = \"trybuild\"; keep exactly one"
query -e '.profile.default.overrides[0]."test-group" == "trybuild"' > /dev/null ||
  fail "the trybuild override must be the first [[profile.default.overrides]] of $config"
override=$(jq -c '.[0]' <<< "$override")
jq -e 'keys == ["filter", "test-group"]' <<< "$override" > /dev/null ||
  fail "the trybuild override in $config may set only filter and test-group; it sets $(jq -r 'keys | join(", ")' <<< "$override")"
jq -e '.filter | type == "string"' <<< "$override" > /dev/null ||
  fail "the filter of the trybuild override in $config must be a string"
jq -e '.filter | split("|") | all(test("\\S"))' <<< "$override" > /dev/null ||
  fail "the filter of the trybuild override in $config holds an empty term"
manifests
forms
raw_expected=$(callers)
expected=$(printf '%s\n' "$raw_expected" | sed '/^$/d' | env LC_ALL=C sort)
actual=$(jq -r '.filter | split("|")[] | gsub("^\\s+|\\s+$"; "")' <<< "$override" | env LC_ALL=C sort)
if [ "$expected" != "$actual" ]; then
  echo "trybuild-group: the trybuild group of $config differs from the trybuild callers" >&2
  diff -u <(printf '%s\n' "$expected") <(printf '%s\n' "$actual") \
    --label 'callers (expected)' --label "$config (declared)" >&2 || true
  exit 1
fi
echo "trybuild-group: $(printf '%s\n' "$expected" | sed '/^$/d' | wc -l | tr -d ' ') trybuild tests are serialized"
