#!/usr/bin/env bash
# PreToolUse live tool-call jail for Dual-AI Red/Blue adversarial verification.
# Usage: antigame-guard.sh [--agy] --role red|blue
# - `--role red` (Red-Team Breaker):
#   * Read jail: blocks reading private implementation modules (`crates/*/src/**`
#     except public contract facades `lib.rs`, `durable.rs`, and `ports/**`)
#     so tests cannot mirror private implementation bugs or bloat.
#   * Write jail: blocks writing anything outside `tests/**` and `crates/*/tests/**`.
# - `--role blue` (Blue-Team Fixer):
#   * Write jail: blocks modifying `tests/**`, `crates/*/tests/**`, `architecture/**`,
#     `.cargo/**`, or `deny.toml` so a failing test oracle can never be weakened.
# - Scope & boundary: this PreToolUse hook is a best-effort lexical fast-fail guard
#   over ordinary shell commands and tool arguments. Arbitrary shell metaprogramming
#   or intra-word quote splitting (e.g. `r""m`, `grep -"r"`, `eval`) is out of scope
#   for lexical shell regexes; authoritative write-jail enforcement lives in
#   `architecture/verify-antigame.sh` (`git diff` + untracked scan).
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

{
  IFS= read -r -d '' tool &&
  IFS= read -r -d '' cwd &&
  IFS= read -r -d '' target &&
  IFS= read -r -d '' cmd
} < <(jq -j --arg fmt "$hook_format" '
  (if $fmt == "agy" then
    [(.toolCall.name // ""), (.cwd // .workspacePaths[0] // ""),
     (.toolCall.args.Path // .toolCall.args.TargetFile // .toolCall.args.SearchPath // ""),
     (.toolCall.args.CommandLine // "")]
  else
    [(.tool_name // ""), (.cwd // ""),
     (.tool_input.file_path // .tool_input.path // ""),
     (.tool_input.command // "")]
  end) | map(tostring | gsub("\u0000"; "")) | .[] | ., "\u0000"
' <<< "$payload" 2>/dev/null) || deny_reason "antigame-guard ($role): malformed hook JSON"

# Resolve symlinks (including symlinked files, dangling symlinks, and `..` after
# symlinked directories) without requiring Python.
canon_abs_path() {
  local raw=$1
  [[ "$raw" == /* ]] || return 1
  if [ "${ANTIGAME_FORCE_BASH_REALPATH:-0}" != 1 ] && realpath -m -- / >/dev/null 2>&1; then
    realpath -m -- "$raw"
    return $?
  fi
  local cur="" rem=${raw#/} hops=0 seg cand link
  while [ -n "$rem" ]; do
    if [[ "$rem" == */* ]]; then
      seg=${rem%%/*}
      rem=${rem#*/}
    else
      seg=$rem
      rem=""
    fi
    case "$seg" in
      ""|".") continue ;;
      "..")
        cur=${cur%/*}
        continue
        ;;
    esac
    cand="$cur/$seg"
    if [ -L "$cand" ]; then
      hops=$((hops + 1))
      (( hops <= 40 )) || return 1
      link=$(readlink "$cand") || return 1
      if [[ "$link" == /* ]]; then
        cur=""
        rem="${link#/}${rem:+/$rem}"
      else
        rem="${link}${rem:+/$rem}"
      fi
    elif [ -d "$cand" ]; then
      cur=$(cd -- "$cand" 2>/dev/null && pwd -P) || return 1
    else
      cur="$cand"
    fi
  done
  printf '%s\n' "${cur:-/}"
}

rel_path() {
  local p=$1 anchor=$2 repo_root=$3 cp cb
  if [[ -z "$p" ]]; then printf ''; return 0; fi
  if [[ "$p" != /* ]]; then
    [[ -n "$anchor" ]] || return 1
    p="$anchor/$p"
  fi
  cp=$(canon_abs_path "$p") || return 1
  [[ -n "$cp" ]] || return 1
  if [[ -n "$repo_root" ]]; then
    [[ "$repo_root" == /* ]] || repo_root="$PWD/$repo_root"
    cb=$(canon_abs_path "$repo_root") || return 1
    [[ -n "$cb" ]] || return 1
    if [[ "$cp" == "$cb" ]]; then
      printf '.'
      return 0
    elif [[ "$cp" == "$cb/"* ]]; then
      printf '%s' "${cp#"$cb"/}"
      return 0
    fi
  fi
  printf '%s' "$cp"
}

root=$cwd
if [ -n "$cwd" ] && git -C "$cwd" rev-parse --show-toplevel >/dev/null 2>&1; then
  root=$(git -C "$cwd" rev-parse --show-toplevel)
fi
anchor=${cwd:-$root}
if [ -n "$target" ]; then
  rel=$(rel_path "$target" "$anchor" "$root") || deny_reason "antigame-guard ($role): unable to canonicalize path '$target'"
  [ -n "$rel" ] || deny_reason "antigame-guard ($role): empty canonical path for '$target'"
else
  rel=""
fi

is_allowed_red_read() {
  local r=$1
  [[ -z "$r" ]] && return 0
  # Block private crates/*/src/** (relative or absolute across worktrees/sub-repos) except public contract facades.
  case "$r" in
    crates/bombay/src/lib.rs|crates/bombay/src/durable.rs|crates/bombay/src/ports|crates/bombay/src/ports/*|crates/bombay-engine/src/lib.rs)
      return 0 ;;
  esac
  if [[ "$r" == "." || "$r" == "crates" || "$r" =~ (^|/)crates/[^/]+$ || "$r" =~ (^|/)crates/[^/]+/src(/.*)?$ ]]; then
    return 1
  fi
  return 0
}

is_allowed_red_search_root() {
  local r=$1
  [[ -n "$r" ]] || return 1
  if ! is_allowed_red_read "$r"; then
    return 1
  fi
  [[ "$r" =~ ^(docs(/.*)?|tests(/.*)?|crates/[^/]+/tests(/.*)?|crates/bombay/src/(lib\.rs|durable\.rs|ports(/.*)?)|crates/bombay-engine/src/lib\.rs)$ ]]
}

is_allowed_red_write() {
  local r=$1
  [[ "$r" =~ ^(tests(/.*)?|crates/[^/]+/tests(/.*)?)$ ]]
}

is_forbidden_blue_write() {
  local r=$1
  [[ "$r" =~ ^(tests(/.*)?|crates/[^/]+/tests(/.*)?|architecture(/.*)?|\.cargo(/.*)?|deny\.toml)$ ]]
}

is_forbidden_blue_glob_parent() {
  local r=$1
  [[ "$r" == "." || "$r" == "crates" || "$r" =~ ^crates/[^/]+$ ]] || is_forbidden_blue_write "$r"
}

extract_cmd_tokens() {
  tr ';|&<>()"`\047\t\n=:{},' ' ' <<< "$1"
}

strip_safe_redirections() {
  sed -E '
    s/[0-9]*<&[0-9-]+/ /g
    s/[0-9]*>&[0-9-]+/ /g
    s/&>>?[[:space:]]*\/dev\/null([^A-Za-z0-9_\/.-]|$)/ \1/g
    s/[0-9]*>>?[[:space:]]*\/dev\/null([^A-Za-z0-9_\/.-]|$)/ \1/g
  ' <<< "$1"
}

cmd_has_workspace_wide_git_mutation() {
  local sep='[;|&()/"'\''`[:space:]]'
  grep -Eq "(^|${sep})git([[:space:]]+-C[[:space:]]+[^[:space:]]+)*[[:space:]]+(stash|reset|clean)(${sep}|$)" <<< "$1"
}

neutralize_quoted_seps() {
  awk -v sq="'" '
    { s = s $0 "\n" }
    END {
      n = length(s); out = ""; q = ""; esc = 0
      for (i = 1; i <= n; i++) {
        c = substr(s, i, 1)
        if (q == sq) {
          if (c == sq) { q = ""; out = out c }
          else if (c == "\n") { out = out " " }
          else if (c == ";" || c == "|" || c == "&") { out = out "_" }
          else { out = out c }
        } else if (q == "\"") {
          if (esc) {
            esc = 0
            if (c == "\n") { out = substr(out, 1, length(out) - 1) }
            else if (c == ";" || c == "|" || c == "&") { out = out "_" }
            else { out = out c }
          } else if (c == "\\") { esc = 1; out = out c }
          else if (c == "\"") { q = ""; out = out c }
          else if (c == "\n") { out = out " " }
          else if (c == ";" || c == "|" || c == "&") { out = out "_" }
          else { out = out c }
        } else {
          prev_u = (i > 1) ? substr(s, i - 1, 1) : ""
          if (esc) {
            esc = 0
            if (c == "\n") { out = substr(out, 1, length(out) - 1) }
            else if (c == ";" || c == "|" || c == "&") { out = out "_" }
            else { out = out c }
          } else if (c == "\\") { esc = 1; out = out c }
          else if (c == "#" && (i == 1 || prev_u ~ /[[:space:];|&()]/)) {
            while (i <= n && substr(s, i, 1) != "\n") i++
            if (i <= n) out = out "\n"
          } else if (c == sq || c == "\"") { q = c; out = out c }
          else { out = out c }
        }
      }
      printf "%s", out
    }
  ' <<< "$1"
}

sed_has_inplace_flag() {
  local sep='[;|&()/"'\''`[:space:]]'
  grep -Eq "(^|${sep})sed[[:space:]]([^;|&]*([[:space:]]|['\"]))?(-[A-Za-z0-9]*i[^[:space:];|&]*|--in-place(=[^[:space:];|&]*)?)(${sep}|$)" <<< "$1"
}

cmd_looks_mutating() {
  local stripped neutralized sep='[;|&()/"'\''`[:space:]]'
  stripped=$(strip_safe_redirections "$1")
  neutralized=$(neutralize_quoted_seps "$stripped")
  grep -Eq "(^|${sep})(rm|mv|cp|ln|touch|truncate|tee|dd|chmod|chown|install|patch|perl|python[0-9.]*|ruby)[[:space:]]" <<< "$stripped" ||
    grep -Eq "(^|${sep})(rm|mv|cp|ln|touch|truncate|tee|dd|chmod|chown|install|patch|perl|python[0-9.]*|ruby)[[:space:]]" <<< "$neutralized" ||
    sed_has_inplace_flag "$stripped" ||
    sed_has_inplace_flag "$neutralized" ||
    grep -Eq "(^|${sep})find[[:space:]][^;|&]*[[:space:]]-delete(${sep}|$)" <<< "$stripped" ||
    grep -Eq "(^|${sep})find[[:space:]][^;|&]*[[:space:]]-delete(${sep}|$)" <<< "$neutralized" ||
    grep -Eq "(^|${sep})git([[:space:]]+-C[[:space:]]+[^[:space:]]+)*[[:space:]]+(checkout|restore|reset|clean|apply|am|mv|rm|stash)(${sep}|$)" <<< "$stripped" ||
    grep -Eq "(^|${sep})git([[:space:]]+-C[[:space:]]+[^[:space:]]+)*[[:space:]]+(checkout|restore|reset|clean|apply|am|mv|rm|stash)(${sep}|$)" <<< "$neutralized" ||
    grep -Eq '(^|[^-=])>>?' <<< "$stripped"
}

scan_segment_is_recursive_or_git_content() {
  local sep='[;|&()/"'\''`[:space:]]'
  grep -Eq "(^|${sep})(rg|ag|ack)[[:space:]]" <<< "$1" ||
    grep -Eq "(^|${sep})grep[[:space:]]([^;|&]*([[:space:]]|['\"]))?(-[A-Za-z0-9]*[rR][^[:space:];|&]*|--(dereference-)?recursive|--directories(=|[[:space:]]+)['\"]?recurse|-[A-Za-z0-9]*d[[:space:]]*['\"]?recurse)(${sep}|$)" <<< "$1" ||
    grep -Eq "(^|${sep})git([[:space:]]+(-C[[:space:]]+[^[:space:]]+|--no-pager))*[[:space:]]+(grep|show)([[:space:];|&\"'\''\`)]|$)" <<< "$1" ||
    grep -Eq "(^|${sep})git([[:space:]]+(-C[[:space:]]+[^[:space:]]+|--no-pager))*[[:space:]]+log[[:space:]][^;|&]*(-p|--patch)([[:space:];|&\"'\''\`)]|$)" <<< "$1"
}

cmd_has_pathless_red_content_scan() {
  local neutralized
  neutralized=$(neutralize_quoted_seps "$1")
  scan_segment_is_recursive_or_git_content "$1" ||
    scan_segment_is_recursive_or_git_content "$neutralized"
}

case "$tool" in
  Read|read_file)
    if [ "$role" = red ] && ! is_allowed_red_read "$rel"; then
      deny_reason "antigame-guard (red): clean-room black-box rule forbids reading private source '$rel'; test strictly through public APIs and docs/user-facing-api.md"
    fi
    allow
    ;;
  Grep|grep_search|Glob|find_by_name)
    if [ "$role" = red ]; then
      if ! is_allowed_red_search_root "$rel"; then
        deny_reason "antigame-guard (red): scope searches to docs/ or tests/ instead of scanning private crates/*/src/** (refused '$rel')"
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
    if [ -z "$anchor" ]; then
      deny_reason "antigame-guard ($role): missing working directory for shell command verification"
    fi
    if cmd_has_workspace_wide_git_mutation "$cmd"; then
      deny_reason "antigame-guard ($role): workspace-wide git stash/reset/clean is forbidden inside Red/Blue jails"
    fi
    cmd_for_tokens=$(strip_safe_redirections "$cmd")
    mutating=0
    if cmd_looks_mutating "$cmd"; then
      mutating=1
    fi
    saw_explicit_red_scope=0
    set -f
    for raw_tok in $(extract_cmd_tokens "$cmd_for_tokens"); do
      case "$raw_tok" in
        ""|-*|/dev/null) continue ;;
      esac
      # Fail closed on variable/tilde/backslash obfuscation inside path-like tokens.
      if [[ "$raw_tok" == *'$'* || "$raw_tok" == '~'* || "$raw_tok" == *'\'* ]]; then
        if [[ "$raw_tok" == */* || "$raw_tok" == *crates* || "$raw_tok" == *src* ||
              "$raw_tok" == *tests* || "$raw_tok" == *architecture* || "$raw_tok" == *deny.toml* ]]; then
          deny_reason "antigame-guard ($role): unexpanded variable, tilde, or escape in path token '$raw_tok' is forbidden"
        fi
        continue
      fi
      # Direct raw check for embedded crates/<pkg>/src references (e.g. rev:path or custom syntax).
      if [ "$role" = red ] && [[ "$raw_tok" =~ crates/[^/]+/src(/|$) ]]; then
        if [[ ! "$raw_tok" =~ ^(\./)?crates/(bombay/src/(lib\.rs|durable\.rs|ports(/.*)?)|bombay-engine/src/lib\.rs)$ ]]; then
          deny_reason "antigame-guard (red): shell access to private crates/*/src/** internals is forbidden ('$raw_tok')"
        fi
      fi
      # Only inspect tokens that look like paths/files or directory roots.
      if [[ "$raw_tok" != */* && "$raw_tok" != "." && "$raw_tok" != ".." &&
            "$raw_tok" != "crates" && "$raw_tok" != "tests" &&
            "$raw_tok" != "architecture" && "$raw_tok" != ".cargo" &&
            "$raw_tok" != "deny.toml" && "$raw_tok" != *.rs &&
            "$raw_tok" != *.toml && "$raw_tok" != *.sh && "$raw_tok" != *.yml ]]; then
        continue
      fi
      has_glob=0
      tok_prefix=$raw_tok
      if [[ "$raw_tok" == *[\*\?\[]* ]]; then
        has_glob=1
        tok_prefix=${raw_tok%%[\*\?\[]*}
        if [[ "$tok_prefix" == */* ]]; then
          tok_prefix=${tok_prefix%/*}
          tok_prefix=${tok_prefix:-/}
        else
          tok_prefix="."
        fi
      fi
      tok_rel=$(rel_path "$tok_prefix" "$anchor" "$root" 2>/dev/null) ||
        deny_reason "antigame-guard ($role): unable to canonicalize command path '$raw_tok'"
      if [ "$role" = red ]; then
        if [[ "$tok_rel" != "." ]] && ! is_allowed_red_read "$tok_rel"; then
          deny_reason "antigame-guard (red): shell access to private crates/*/src/** internals is forbidden ('$raw_tok' -> '$tok_rel')"
        fi
        if [[ "$tok_rel" == "." ]] && ( (( has_glob == 1 )) || grep -Eq '(^|[;|&()/"'\''`[:space:]])(cat|head|tail|less|more|grep|rg|ag|ack|find|fd|sed|awk|perl)[[:space:]]' <<< "$cmd" ); then
          deny_reason "antigame-guard (red): broad shell scan of repository root '.' is forbidden; target tests/ or docs/ explicitly"
        fi
        if [[ "$tok_rel" != "." ]] && is_allowed_red_search_root "$tok_rel"; then
          saw_explicit_red_scope=1
        fi
        if (( mutating == 1 )) && ! is_allowed_red_write "$tok_rel"; then
          deny_reason "antigame-guard (red): shell mutation outside tests/ is forbidden ('$raw_tok' -> '$tok_rel')"
        fi
      elif [ "$role" = blue ]; then
        if (( mutating == 1 )); then
          if (( has_glob == 1 )) && is_forbidden_blue_glob_parent "$tok_rel"; then
            deny_reason "antigame-guard (blue): globbed shell mutation reaching tests/ or architecture/ is forbidden ('$raw_tok' -> '$tok_rel')"
          elif [[ "$tok_rel" == "." ]] || is_forbidden_blue_write "$tok_rel"; then
            deny_reason "antigame-guard (blue): shell mutation of tests/ or architecture/ is forbidden ('$raw_tok' -> '$tok_rel')"
          fi
        fi
      fi
    done
    set +f
    if [ "$role" = red ] && (( saw_explicit_red_scope == 0 )) && cmd_has_pathless_red_content_scan "$cmd_for_tokens"; then
      deny_reason "antigame-guard (red): recursive search or git content inspection must name an explicit tests/ or docs/ path"
    fi
    allow
    ;;
  *)
    allow
    ;;
esac
