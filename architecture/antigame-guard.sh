#!/usr/bin/env bash
# PreToolUse live tool-call jail for Dual-AI Red/Blue adversarial verification.
# Usage: antigame-guard.sh [--agy] --role red|blue
# - `--role red` (Red-Team Breaker):
#   * Read jail: blocks reading private implementation modules (`crates/*/src/**`
#     except public contract facades `lib.rs`, `durable.rs`, `prelude.rs`, and
#     `ports/**`) so tests cannot mirror private implementation bugs or bloat.
#   * Write jail: blocks writing anything outside `tests/**` and `crates/*/tests/**`.
# - `--role blue` (Blue-Team Fixer):
#   * Write jail: blocks modifying `tests/**`, `crates/*/tests/**`, `architecture/**`,
#     `.cargo/**`, or `deny.toml` so a failing test oracle can never be weakened.
set -euo pipefail
export LC_ALL=C CDPATH=

hook_format=claude
role=''
while [ "$#" -gt 0 ]; do
  case "$1" in
    --agy) hook_format=agy; shift ;;
    --role) role=${2:-}; shift 2 ;;
    *) echo "Usage: antigame-guard.sh [--agy] --role red|blue" >&2; exit 2 ;;
  esac
done
case "$role" in
  red|blue) ;;
  *) echo "antigame-guard: --role must be red or blue" >&2; exit 2 ;;
esac

allow() {
  if [ "$hook_format" = agy ]; then printf '{"decision":"allow"}\n'; fi
  exit 0
}

deny_reason() {
  jq -cn --arg reason "$1" --arg format "$hook_format" '
    if $format == "agy" then {decision: "deny", reason: $reason}
    else {hookSpecificOutput: {hookEventName: "PreToolUse", permissionDecision: "deny",
                               permissionDecisionReason: $reason}} end
  '
  exit 0
}

payload=$(cat)
if [ -z "$payload" ]; then
  deny_reason "antigame-guard ($role): empty hook payload"
fi

parsed=$(jq -r --arg fmt "$hook_format" '
  if $fmt == "agy" then
    [(.toolCall.name // ""), (.cwd // .workspacePaths[0] // ""),
     (.toolCall.args.Path // .toolCall.args.TargetFile // .toolCall.args.SearchPath // ""),
     (.toolCall.args.CommandLine // "")]
  else
    [(.tool_name // ""), (.cwd // ""),
     (.tool_input.file_path // .tool_input.path // ""),
     (.tool_input.command // "")]
  end | @tsv
' <<< "$payload" 2>/dev/null) || deny_reason "antigame-guard ($role): malformed hook JSON"

IFS=$'\t' read -r tool cwd target cmd <<< "$parsed"

# Normalize target relative to repository root if cwd is known.
rel_path() {
  local p=$1 base=$2
  if [[ -z "$p" ]]; then printf ''; return; fi
  if [[ "$p" != /* && -n "$base" ]]; then p="$base/$p"; fi
  python3 -c 'import os,sys
p=os.path.realpath(sys.argv[1])
b=os.path.realpath(sys.argv[2]) if sys.argv[2] else ""
if b and (p == b or p.startswith(b + os.sep)):
    print(os.path.relpath(p, b))
else:
    print(p)' "$p" "$base"
}

root=$cwd
if [ -n "$cwd" ] && git -C "$cwd" rev-parse --show-toplevel >/dev/null 2>&1; then
  root=$(git -C "$cwd" rev-parse --show-toplevel)
fi
rel=$(rel_path "$target" "$root")

is_allowed_red_read() {
  local r=$1
  [[ -z "$r" ]] && return 0
  # Block private crates/*/src/** except public contract facades.
  if [[ "$r" =~ ^crates/[^/]+/src/ ]]; then
    case "$r" in
      crates/bombay/src/lib.rs|crates/bombay/src/durable.rs|crates/bombay/src/ports/*|crates/bombay-engine/src/lib.rs)
        return 0 ;;
      *)
        return 1 ;;
    esac
  fi
  return 0
}

is_allowed_red_write() {
  local r=$1
  [[ "$r" =~ ^(tests/|crates/[^/]+/tests/) ]]
}

is_forbidden_blue_write() {
  local r=$1
  [[ "$r" =~ ^(tests/|crates/[^/]+/tests/|architecture/|\.cargo/|deny\.toml$) ]]
}

case "$tool" in
  Read|read_file|Grep|grep_search|Glob|find_by_name)
    if [ "$role" = red ]; then
      if [ -z "$rel" ] && [[ "$tool" =~ ^(Grep|grep_search|Glob|find_by_name)$ ]]; then
        deny_reason "antigame-guard (red): scope searches to docs/ or tests/ instead of scanning private crates/*/src/**"
      fi
      if ! is_allowed_red_read "$rel"; then
        deny_reason "antigame-guard (red): clean-room black-box rule forbids reading private source '$rel'; test strictly through public APIs and docs/user-facing-api.md"
      fi
    fi
    allow
    ;;
  Write|Edit|MultiEdit|write_file|write_to_file|edit_file|replace_file_content|multi_replace_file_content)
    if [ "$role" = red ]; then
      if ! is_allowed_red_write "$rel"; then
        deny_reason "antigame-guard (red): Red-Team write jail allows edits ONLY under tests/** or crates/*/tests/** (refused '$rel')"
      fi
    elif [ "$role" = blue ]; then
      if is_forbidden_blue_write "$rel"; then
        deny_reason "antigame-guard (blue): Blue-Team write jail forbids touching test/oracle/harness path '$rel'"
      fi
    fi
    allow
    ;;
  Bash|run_command)
    if [ "$role" = red ]; then
      # Refuse shell commands reading private crates/*/src internals or mutating src.
      if grep -Eq 'crates/[^[:space:]/]+/src/([a-z_]+/|([a-z_]+)\.rs)' <<< "$cmd" &&
         ! grep -Eq 'crates/(bombay/src/(lib|durable)\.rs|bombay/src/ports/|bombay-engine/src/lib\.rs)' <<< "$cmd"; then
        deny_reason "antigame-guard (red): shell access to private crates/*/src/** internals is forbidden in clean-room Red-Team mode"
      fi
      if grep -Eq '(git[[:space:]]+(checkout|restore|reset|clean)|rm[[:space:]]|mv[[:space:]]|cp[[:space:]]|sed[[:space:]]+-i|perl[[:space:]]+-i|>[[:space:]]*crates/[^/]+/src/)' <<< "$cmd" &&
         grep -Eq 'crates/[^/]+/src/|Cargo\.toml|architecture/' <<< "$cmd"; then
        deny_reason "antigame-guard (red): shell mutation outside tests/ is forbidden"
      fi
    elif [ "$role" = blue ]; then
      # Refuse shell commands mutating tests/ or architecture/.
      if grep -Eq '(>[[:space:]]*|sed[[:space:]]+-i|perl[[:space:]]+-i|rm[[:space:]]+|mv[[:space:]]+|cp[[:space:]]+|git[[:space:]]+(checkout|restore)[[:space:]].*(--[[:space:]]*)?)(tests/|crates/[^/]+/tests/|architecture/|deny\.toml)' <<< "$cmd"; then
        deny_reason "antigame-guard (blue): shell mutation of tests/ or architecture/ is forbidden"
      fi
    fi
    allow
    ;;
  *)
    allow
    ;;
esac
