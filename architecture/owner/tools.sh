#!/usr/bin/env bash
# Usage: tools.sh check|list [<state folder> <worktree parent>]
# List the registry or run each check in order. The worktree parent holds the
# lane worktrees. Checks write snapshots and a derived store in the state
# folder. See facts-snapshot.sh and graph/build.sh for how to undo those writes.
# One check writes the board; see cards/set-merged.sh.
# Each check has OWNER_TOOL_TIMEOUT seconds to finish (default 300).
set -uo pipefail
export CDPATH=

case "${1:-}:$#" in
  check:1|list:1) ;;
  check:3|list:3) [ -n "$2" ] && [ -d "$3" ] || set -- ;;
  *) set -- ;;
esac
if [ "$#" = 0 ]; then
  echo 'Usage: tools.sh check|list [<state folder> <worktree parent>]' >&2
  exit 2
fi
architecture=$(cd -- "$(dirname -- "$0")/.." && pwd) || exit 1
# shellcheck disable=SC2034 # The registry passes root when checks run.
root=$(cd -- "$architecture/.." && pwd) || exit 1
# shellcheck source=architecture/project.env
source "$architecture/project.env"
if [ "$#" = 1 ]; then
  # shellcheck source=architecture/owner/where.sh
  source "$architecture/owner/where.sh" || exit 1
  state=$harness_state worktrees=$harness_worktrees
else
  # shellcheck disable=SC2034 # The registry reads worktrees when a check runs.
  state=$2 worktrees=$3
fi

registry() {
  local workflow workflows
  cat <<'REGISTRY'
facts|check|Design and quality facts of HEAD: totals, and what changed since the last check|tool owner/facts-snapshot.sh "$state"
set-merged|check|Closed cards that are not Merged: set Merged when a merged pull request closed the card, list the others|tool cards/set-merged.sh
graph|check|Build the graph from the board, the pull requests and both facts outputs|tool graph/build.sh "$state"
loops|check|Open cards that wait for each other (none is the good state)|tool graph/q.sh "$state" loops | tail -n +2
blockers|check|Open cards by the number of open cards that wait for them, through other cards too|tool graph/q.sh "$state" blockers 8 | tail -n +2
oracle|check|Removed and added assertions by card (which work touched the tests the wrong way round)|tool graph/q.sh "$state" oracle | tail -n +2
hot-design|check|Files with a design signal, by the number of cards that changed them|tool graph/q.sh "$state" hot-design | tail -n +2
merged-open|check|Cards that are Merged with an open issue|tool cards/close-merged.sh
open-prs|check|Open pull requests that are conflicting, failing checks, missing auto-merge or past the merge age limit|tool open-prs.sh --check
dx-audit|check|Example ceremony, missing config presets, and hand-rolled primitive drift|tool dx-audit.sh "$root"
recorders|check|The host recorder and the gate time recorder are alive|status=0; tool host-series.sh status "$state" || status=$?; tool gate-times.sh status "$state" "$worktrees" || status=$?; exit "$status"
doctor|check|The machine can start the harness|HARNESS_STATE="$state" HARNESS_WORKTREES="$worktrees" tool harness.sh doctor
owner-loop|check|The owner check loop is running|HARNESS_STATE="$state" HARNESS_WORKTREES="$worktrees" tool owner/session.sh loop status
releases|on-demand|What an answer or a merge releases|architecture/graph/q.sh <state folder> releases <card>
ready|on-demand|What a lane can take, in its order|architecture/graph/q.sh <state folder> ready <workstream>
touched|on-demand|Merged changes that touched a path since a time|architecture/graph/q.sh <state folder> touched <path> <since>
overlap|on-demand|Cards whose changes touched the same files|architecture/graph/q.sh <state folder> overlap <card>
lookup|on-demand|Symbols, similar names and applicable gate rules on origin/main|architecture/lookup.sh {exists|like|rules} <name or path>
design-facts|on-demand|The design signals of one scope with every place|architecture/design/facts.sh <scope>
test-files|on-demand|Print the test-only files among production-looking Rust files|architecture/design/test-files.sh < <nul-files>
fitness|on-demand|Book-grounded AST fitness counts for a revision|architecture/design/fitness.sh <rev> [scope...]
quality-facts|on-demand|Test honesty and rework of one scope|architecture/quality/facts.sh [--commits r] [--window a b] <scope>
trybuild-group|on-demand|Every Trybuild test is in the one-at-a-time Nextest group, and nothing else is|architecture/trybuild-group.sh [repository root]
trap-signals|on-demand|Cross-stack trap-hunt signals of coupled repository roots (.agents/skills/trap-hunt/SKILL.md)|architecture/trap-signals.sh [--strict] [repo-root]...
verify-antigame|on-demand|Mechanical zero-gaming, Red/Blue write-jail, strict-dyn, and defect-inversion gate|architecture/verify-antigame.sh [--role red|blue] [--base <rev>] [--strict-dyn] [--strict-traps] [--invert <cmd...>]
antigame-guard|on-demand|PreToolUse live tool-call jail for Dual-AI Red/Blue adversarial verification|architecture/antigame-guard.sh [--agy] --role red|blue
release-dep|on-demand|A card stops waiting for the whole of another card|architecture/cards/release-dep.sh <card> <dependency> <new text line> <note file>
new-card|on-demand|Make a card with the board fields that make it selectable|architecture/cards/new.sh <title> <body file> <workstream> <sequence> [--phase <phase>]
harness|on-demand|Check the machine and start or show the harness|architecture/harness.sh up|status|doctor
budget|on-demand|Report or reserve rolling 24h Claude and Antigravity session budgets|architecture/budget.sh status|reserve|cooldown|detect-quota|clear|runtime-status
lane|on-demand|Start, stop or show a lane|architecture/lane.sh start|stop <lane>|status
session|on-demand|Run the owner session or control its check loop|architecture/owner/session.sh talk|check|loop start|status|stop
land|on-demand|Land an accepted harness step under the merge turn|architecture/land.sh [--dry-run] <clone> <branch> <title> <body file>
turns|on-demand|Report gate time and merge-turn waits|architecture/turns.sh <worktree parent> [hours]
watch-parks|on-demand|Wait for a park on a named card or a park without a dependency|architecture/watch-parks.sh <worktree parent> [card ...]
sequence|on-demand|Change the place of a card in its lane|architecture/cards/sequence.sh <card> <sequence> [--dry-run]
status|on-demand|Change a card's board status|architecture/cards/status.sh <card> <status> [--dry-run]
guard|on-demand|Claude pre-tool hook for the owner session. Claude runs it|architecture/owner/guard.sh
owner-check|on-demand|Measure the lanes and run the registered checks|architecture/owner/check.sh [hours]
measure|on-demand|Report lane activity, board progress and host state|architecture/measure.sh <worktree parent> <card assignee> [hours]
tools|on-demand|List the tools or run the checks|architecture/owner/tools.sh list|check [<state folder> <worktree parent>]
REGISTRY
  read -ra workflows <<< "$HARNESS_OWNER_WORKFLOWS"
  for workflow in "${workflows[@]}"; do
    printf 'workflow-%s|on-demand|Start an owner workflow by hand|gh workflow run %q -R %q --ref %q\n' \
      "$workflow" "$workflow" "$HARNESS_REPO" "$HARNESS_MAIN"
  done
}

tool() {
  local path=$1
  shift
  if [ -f "$architecture/$path" ]; then
    bash "$architecture/$path" "$@"
  else
    : > "$work/absent"
    printf 'not in this tree (architecture/%s)\n' "$path" >&2
    return 1
  fi
}

if [ "$1" = list ]; then
  registry
  exit
fi
if [ "$#" = 1 ]; then (umask 077; mkdir -p -- "$state") || exit 1; fi
limit=${OWNER_TOOL_TIMEOUT:-300}
if ! [[ $limit =~ ^[1-9][0-9]*$ ]]; then
  echo 'tools: OWNER_TOOL_TIMEOUT must be a positive integer' >&2
  exit 2
fi
work=$(mktemp -d) || exit 1
trap 'rm -rf -- "$work"' EXIT

# Print the direct children of a process, with whichever lister the host has.
children() {
  if command -v pgrep >/dev/null; then
    pgrep -P "$1" 2>/dev/null
  elif command -v ps >/dev/null; then
    ps -A -o pid= -o ppid= 2>/dev/null | awk -v parent="$1" '$2 == parent { print $1 }'
  fi
  return 0
}

# Kill the process group a job leads. When the job could not lead one, stop the
# job so it forks no more, kill its tree through the child lists, then kill it.
stop_tree() {
  local child
  kill -KILL -- "-$1" 2>/dev/null && return
  kill -STOP "$1" 2>/dev/null || return 0
  while IFS= read -r child; do
    [ -n "$child" ] && stop_tree "$child"
  done < <(children "$1")
  kill -KILL "$1" 2>/dev/null
  return 0
}

terminate_tree() {
  local child descendants
  kill -TERM -- "-$1" 2>/dev/null && return
  descendants=$(children "$1")
  # Signal the parent before its children so it can stop instead of starting
  # more work after the command it was waiting for exits.
  kill -TERM "$1" 2>/dev/null || true
  while IFS= read -r child; do
    [ -n "$child" ] && terminate_tree "$child"
  done <<< "$descendants"
  return 0
}
interrupted=0
trap 'interrupted=129' HUP
trap 'interrupted=130' INT
trap 'interrupted=143' TERM

run_check() {
  local job watch result=0
  [ "$interrupted" = 0 ] || exit "$interrupted"
  rm -f -- "$work/absent" "$work/timeout" || return 1
  # Bash job control puts each job and its children in a separate process group.
  # A forked job reports a refused setpgid (the macOS build sandbox refuses some)
  # on the stderr it inherits, so the forks inherit a file instead of ours.
  set -m
  {
    # Cover a hard timeout too: the check's scratch files belong to this
    # directory even when the child cannot run its own EXIT trap.
    (
      export TMPDIR="$work"
      trap 'exit 143' TERM
      eval "$command"
    ) </dev/null > "$work/out" 2>&1 &
    job=$!
    (
      sleep "$limit"
      : > "$work/timeout"
      stop_tree "$job"
    ) &
    watch=$!
  } 2> "$work/spawn"
  set +m
  if [ "$interrupted" = 0 ]; then wait "$job" 2>/dev/null || result=$?; fi
  if [ "$interrupted" != 0 ]; then
    trap '' HUP INT TERM
    # The facts scan handles TERM. Let other tools finish under their existing
    # deadline so an interrupted check does not cut a graph publication short.
    if [ "$id" = facts ]; then terminate_tree "$job"; fi
    wait "$job" 2>/dev/null
  fi
  stop_tree "$watch"
  wait "$watch" 2>/dev/null || true
  [ "$interrupted" = 0 ] || exit "$interrupted"
  return "$result"
}

passed=0 failed_count=0 absent_count=0
failed='' absent=''
while IFS='|' read -r id when purpose command; do
  [ "$when" = check ] || continue
  printf '== tool: %s — %s ==\n' "$id" "$purpose"
  result=0
  run_check || result=$?
  if [ -f "$work/timeout" ] || { [ "$result" != 0 ] && [ ! -f "$work/absent" ]; }; then
    if [ -f "$work/timeout" ]; then echo '  timeout'; fi
    if [ "$id" = doctor ]; then sed 's/^/  /' "$work/out"; else tail -n 5 "$work/out" | sed 's/^/  /'; fi
    failed="$failed $id"
    failed_count=$((failed_count + 1))
  elif [ -f "$work/absent" ]; then
    sed -n '1,40s/^/  /p' "$work/out"
    absent="$absent $id"
    absent_count=$((absent_count + 1))
  else
    if [ -s "$work/out" ]; then sed -n '1,40s/^/  /p' "$work/out"; else echo '  none'; fi
    passed=$((passed + 1))
  fi
done < <(registry)
total=$(registry | awk -F '|' '$2 == "check" { n++ } END { print n+0 }')
printf '== tools run: %s of %s; passed: %s; failed: %s%s; absent: %s%s ==\n' \
  "$((passed + failed_count))" "$total" "$passed" "$failed_count" "${failed:+ (${failed# })}" \
  "$absent_count" "${absent:+ (${absent# })}"
[ "$passed" -eq "$total" ] && [ "$failed_count" -eq 0 ] && [ "$absent_count" -eq 0 ]
