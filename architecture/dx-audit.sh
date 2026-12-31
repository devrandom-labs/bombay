#!/usr/bin/env bash
# Usage: dx-audit.sh [repository root]
# Enforce example ceremony ceilings, public Config/Limits/Capacity preset
# ratchets, and zero hand-rolled storage/identifier substitutes via ast-grep.
set -euo pipefail
export LC_ALL=C CDPATH=

if [ "$#" -gt 1 ]; then
  echo 'Usage: dx-audit.sh [repository root]' >&2
  exit 2
fi
here=$(cd -- "$(dirname -- "$0")" && pwd)
rules="$here/step-rules/dx-audit.yml"
root=${1:-.}
if [ ! -d "$root" ]; then
  printf 'dx-audit: absent repository root: %s\n' "$root" >&2
  exit 2
fi
cd -- "$root"

failed=0

# 1. Example ceremony ceilings & zero raw-tokio leakage (every example runs on #[bombay::main]).
example_count=0
raw_tokio_hits=""
if [ -d examples ]; then
  for dir in examples/*; do
    [ -d "$dir/src" ] || continue
    example_count=$((example_count + 1))
    name=${dir#examples/}
    lines=$(find "$dir/src" -type f -name '*.rs' -exec cat {} + | wc -l | tr -d '[:space:]')
    limit=160
    if [ "$lines" -gt "$limit" ]; then
      printf 'error[example-ceremony]: examples/%s/src has %s lines (ceiling %s).\n' "$name" "$lines" "$limit"
      echo 'note: Keep user-facing examples concise (~50-150 lines) via presets and Application traits/modes.'
      failed=1
    fi
    if [ -f "$dir/Cargo.toml" ]; then
      toml_hits=$(grep -nE '^[[:space:]]*tokio[[:space:]]*=' "$dir/Cargo.toml" || true)
      if [ -n "$toml_hits" ]; then
        while IFS= read -r line; do
          raw_tokio_hits+="$dir/Cargo.toml:$line"$'\n'
        done <<< "$toml_hits"
      fi
    fi
    rs_hits=$(grep -rnE '#\[tokio::main|(^|[^A-Za-z0-9_])tokio::' "$dir/src" || true)
    if [ -n "$rs_hits" ]; then
      raw_tokio_hits+="$rs_hits"$'\n'
    fi
    alias_hits=$(
      ast-grep scan --inline-rules '
id: example-type-alias
language: Rust
rule:
  kind: type_item
  not:
    inside:
      any:
        - kind: impl_item
        - kind: trait_item
      stopBy: end
' --json=stream -- "$dir/src" 2>/dev/null |
        jq -r '"\(.file):\(.range.start.line + 1): \(.text)"' || true
    )
    if [ -n "$alias_hits" ]; then
      printf 'error[example-type-alias]: examples/%s/src declares type alias(es) (RunningApp must be concrete, 0 aliases):\n%s\n' "$name" "$alias_hits"
      failed=1
    fi
  done
fi
if [ -n "$raw_tokio_hits" ] && [ "${DX_AUDIT_ALLOW_RAW_TOKIO:-0}" != "1" ]; then
  echo 'error[example-raw-tokio]: user-facing examples must use #[bombay::main] / bombay::time / bombay::yield_now, never direct tokio:'
  printf '%s' "$raw_tokio_hits"
  failed=1
fi

# 2 & 3. Rust AST scan over production crates/*/src/**/*.rs (excluding #[cfg(test)] items).
missing_presets=0
missing_list=""
journal_hits=""
string_aid_count=0

if [ -d crates ]; then
  src_files=()
  while IFS= read -r file; do
    [ -n "$file" ] && src_files+=("$file")
  done < <(find crates -path '*/src/*.rs' -type f | sort)

  if [ "${#src_files[@]}" -gt 0 ]; then
    work=$(mktemp -d)
    trap 'rm -rf -- "$work"' EXIT
    scan_status=0
    ast-grep scan --rule "$rules" --json=stream -- "${src_files[@]}" > "$work/matches.jsonl" || scan_status=$?
    if [ "$scan_status" -gt 1 ]; then
      echo 'dx-audit: ast-grep scan failed' >&2
      exit "$scan_status"
    fi

    summary=$(jq -rs '
      def clean_ident($s): ($s // "") | ltrimstr("r#");
      # Rust module path of a source file: crates/<crate>/src/a/b.rs -> [a, b];
      # lib.rs, main.rs and a/mod.rs map to their directory module.
      def file_module($f):
        ($f | sub("^.*?/src/"; "") | sub("\\.rs$"; "") | split("/")) as $parts
        | if ($parts | length) == 1 and ($parts[0] == "lib" or $parts[0] == "main") then []
          elif ($parts[-1] == "mod") then $parts[0:-1]
          else $parts
          end;
      def mod_chain($mods; $pos):
        [ $mods[] | select(.start <= $pos and $pos <= .end) | .name ];
      def resolve_scope($base; $raw_scope):
        if ($raw_scope // "") == "" then $base
        else
          reduce (
            $raw_scope
            | gsub("[[:space:]]+"; "")
            | split("::")
            | map(select(. != "") | ltrimstr("r#"))[]
          ) as $seg ($base;
            if $seg == "self" then .
            elif $seg == "crate" then []
            elif $seg == "super" then (if length > 0 then .[0:-1] else [] end)
            else . + [$seg]
            end
          )
        end;
      def base_path($mods):
        file_module(.file) + mod_chain($mods; .range.byteOffset.start);
      def qualified_name($mods):
        clean_ident(.metaVariables.single.NAME.text) as $name
        | resolve_scope(base_path($mods); .metaVariables.single.SCOPE_PATH.text // "") as $scope
        | ($scope + [$name]) | join("::");
      def crate_key($mods):
        (.file | sub("/src/.*$"; "")) + "\u0000" + qualified_name($mods);
      # standard() must construct its own impl target: `Self`, the same
      # unqualified name, or a path resolving to the same qualified type.
      def valid_standard_return($mods):
        if .ruleId != "impl-standard" then true
        else
          clean_ident(.metaVariables.single.NAME.text) as $name
          | clean_ident(.metaVariables.single.RET_NAME.text) as $ret
          | (.metaVariables.single.RET_SCOPE.text // "") as $ret_scope
          | if $ret == "Self" then true
            else
              ((resolve_scope(base_path($mods); $ret_scope) + [$ret]) | join("::")) == qualified_name($mods)
            end
        end;

      (
        reduce (.[] | select(.ruleId == "mod-scope")) as $m
          ({}; .[$m.file] += [{
            name: clean_ident($m.metaVariables.single.NAME.text),
            start: $m.range.byteOffset.start,
            end: $m.range.byteOffset.end
          }])
        | with_entries(.value |= sort_by(.start))
      ) as $mods_by_file
      | (
        reduce (
          .[]
          | select(.ruleId == "derive-default-struct" or .ruleId == "impl-default" or .ruleId == "impl-standard")
        ) as $m ({};
          ($mods_by_file[$m.file] // []) as $mods
          | if ($m | valid_standard_return($mods)) then
              .[($m | crate_key($mods))] = true
            else . end
        )
      ) as $presets
      | (
        [ .[] | select(.ruleId == "config-struct")
          | ($mods_by_file[.file] // []) as $mods
          | qualified_name($mods) as $qname
          | select(($presets[crate_key($mods)] // false) | not)
          | "\(.file):\($qname)"
        ] | unique
      ) as $missing
      | (
        group_by(.file)
        | map(
            .[0].file as $f
            | (any(.[]; .ruleId == "explicit-file-journal")) as $explicit
            | (any(.[]; .ruleId == "storage-type")) as $storage
            | (any(.[]; .ruleId == "fs-io")) as $fs
            | select($explicit or ($storage and $fs) or (($f | contains("/durable/")) and $fs))
            | (map(select(.ruleId == "explicit-file-journal" or .ruleId == "storage-type" or .ruleId == "fs-io")) | .[0].range.start.line + 1) as $line
            | "\($f):\($line)"
          )
      ) as $journals
      | (
        [ .[] | select(.ruleId == "names-macro-aid" or .ruleId == "tuple-string-aid") ] | length
      ) as $aids
      | {
          missing_count: ($missing | length),
          missing_joined: ($missing | join(" ")),
          journals: $journals,
          aid_count: $aids
        }
    ' "$work/matches.jsonl")

    missing_presets=$(jq -r '.missing_count' <<< "$summary")
    missing_list=$(jq -r '.missing_joined' <<< "$summary")
    journal_hits=$(jq -r '.journals[]' <<< "$summary")
    string_aid_count=$(jq -r '.aid_count' <<< "$summary")
  fi
fi

preset_ceiling=${DX_AUDIT_PRESET_CEILING:-2}
if [ "$missing_presets" -gt "$preset_ceiling" ]; then
  printf 'error[missing-preset]: %s public Config/Limits/Capacity structs lack Default or fn standard() (ceiling %s): %s\n' \
    "$missing_presets" "$preset_ceiling" "$missing_list"
  echo 'note: Provide validated Default or ::standard() presets so callers avoid NonZeroUsize/field boilerplate.'
  failed=1
fi

if [ -n "$journal_hits" ]; then
  echo 'error[handrolled-storage]: hand-rolled file/WAL journal storage implementation detected in production crates:'
  printf '%s\n' "$journal_hits"
  echo 'note: Use mnesis / mnesis-store / mnesis-fjall / mnesis-postgres instead of custom disk journals.'
  failed=1
fi

aid_ceiling=${DX_AUDIT_STRING_AID_CEILING:-0}
if [ "$string_aid_count" -gt "$aid_ceiling" ]; then
  printf 'error[handrolled-aid]: %s string-backed Aid/Said definitions exceed ceiling %s.\n' "$string_aid_count" "$aid_ceiling"
  echo 'note: Use keri_events::{Identifier, Said} and cesr-rs primitives (#626) instead of String/Box<str> wrappers.'
  failed=1
fi

if [ "$failed" -ne 0 ]; then
  exit 1
fi
printf 'dx-audit: %s examples within ceiling; %s/%s legacy preset gaps; zero hand-rolled storage/AID regressions\n' \
  "$example_count" "$missing_presets" "$preset_ceiling"
