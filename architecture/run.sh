#!/usr/bin/env bash
# Supervisor of the automatic run of one lane (.agents/project.md, Automatic run).
#
#   bash architecture/run.sh <lane>                  work a bounded batch (3 steps)
#   bash architecture/run.sh <lane> --once           one session, then stop
#   bash architecture/run.sh <lane> --max-steps <N>  stop after N merged/planned steps (0 = unbounded)
#   bash architecture/run.sh <lane> --for <duration> end after 90m, 2h or 1h30m; --until <HH:MM> ends then
#   bash architecture/run.sh <lane> --daily <duration> cap the lead sessions of one local day; 0 ends the cap
#   bash architecture/run.sh <lane> --provider agy   start only this provider (claude, agy); auto ends the pin
#
# --for and --until set the one deadline of every lane and the owner loop
# (controls.sh); --for 0 and --until - clear it. A run that a person starts
# without them clears a deadline that is over. The run reads the deadline again
# before each session and at least every ten minutes of a wait. It bounds each
# session by the time left and ends when no more than RUN_MIN_SESSION is left.
# A gate that has started and its landing run on: the most a run can pass the
# deadline is RUN_GATE_LIMIT plus the landing calls.
# --daily caps the time of the lead sessions of all lanes of this repository in
# one local day (controls.sh). budget.sh keeps the ledger: every launch opens a
# row there, also without a cap, and gets at most what the cap leaves. While
# open sessions of other lanes hold the rest, the run waits for them. When the
# cap is spent, no session starts before the next local midnight or a higher
# cap; requested gates, landings and set-aside cards go on.
# --provider claude or agy pins every lane and the owner loop to that provider
# (controls.sh); auto ends the pin. The run reads the pin before each launch. A
# STEP_LEAD of the other provider gives way to HARNESS_LEAD or HARNESS_AGY_LEAD
# while the pin holds. budget.sh, programs in front of PATH and a hook of the lead
# (owner/guard.sh --pin) refuse the other provider inside a session.
# It selects a ready open-change owner before the first ready card of the backlog.
# It brings main in, starts a fresh lead with a time limit and acts on the lead's
# last line. A card that cannot move is parked for this run, or held by its
# needs-joel label; the next ready card starts.
# A park with `blocked #N` returns when card N is done. The number follows
# `blocked` and a space, with a space, the end or punctuation after the number.
# A full disk never stops it: it makes space (architecture/space.sh), waits
# for space and tells Joel. It waits while a card is set aside or waits for
# Joel. It stops when no card is ready, none is set aside and none waits for
# Joel, or when the lead or GitHub stays unusable for RUN_RETRIES tries.
# A claude lead that ends at the Fable limit goes on with Opus at once (#800).
# STEP gate [reason] asks the run to run the full gate and, after a pass, land the step.
# A session that reaches its limit on the clean, pushed head of its card's open
# PR while the checks are pending is set aside on that PR, as
# `STEP later 10 ... PR #N` is; any other limit fails.
# A restart with main keeps parked cards, card counts and the set-aside cards.
# History, status and the weekly design review file stay in place.
# The run follows the supervisor copy in its worktree.
# A merge turn covers bringing main in, the requested gate and the landing.
# No lead session holds the turn.
# bash architecture/run.sh turn <command> [arguments...] holds the same turn
# for a command, without starting a lane.
# Redirect stdin, stdout and stderr; a terminal on any stream is refused.
# A first command word containing = is refused rather than passed to env.
# Use bash [<path>/]architecture/run.sh turn; another known command line is refused.
# Children moved to another group or session are the command's own to stop.
# KILL of this process leaves its command running; the next taker removes its turn folder.
# Calling run.sh turn inside a process holding the same turn waits for that holder.
# A command that reads /dev/tty can stop its group.
# A stopped command that traps TERM keeps the turn until it is continued or killed.
# Untested limit: changing user so kill -0 gets EPERM can release the turn before the command ends.
# Started with & without job control, ignored INT and QUIT cannot be trapped or forwarded, as in gate.sh.
#
# STEP_LEAD     lead command; you set it, this script names no access level
# STEP_LIMIT    minutes that one session may run            (120)
# RUN_GATE_LIMIT minutes that the full gate may run         (360)
# RUN_LAND_LIMIT seconds for each landing call or held notice (300)
# RUN_LAND_KILL seconds after TERM before a landing, fetch or notice gets KILL (10)
# RUN_TURN     merge turn folder (per-user Labcast cache/turn.lock)
# RUN_TURN_POLL seconds between tries for the merge turn    (20)
# RUN_TURN_TELL seconds before one notice of a turn wait    (7200)
# RUN_TURN_FETCH seconds allowed for fetch while holding the turn (300)
# RUN_TURN_PS  command that reads holder and waiter process details (ps)
# RUN_TURN_RESUME passes a queue entry to a replacement supervisor.
# RUN_MIN_SESSION minutes that a session needs; a window with no more left is over (15)
# STEP_FREE     free GiB that a session needs               (15)
# RUN_FULL      free GiB below which the disk counts as full after a session (2)
# RUN_RETRY_WAIT seconds between tries when the lead, GitHub or the disk is unusable (600)
# RUN_RETRIES   such tries in a row before the run stops for the lead or GitHub (2)
# RUN_MAX_STEPS merged or planned steps before the run exits cleanly; 0 = unbounded (3)
# RUN_MAX_CHECKS_WAITS consecutive STEP later checks waits per card before parking; 0 = unbounded (2)
# RUN_REVIEW    1 enables the weekly design review; 0 turns it off; the Nix lane has none (0)
# HARNESS_MAX_ACTIVE_LANES max concurrent active lead sessions across lanes; 0 disables (2)
# HARNESS_GLOBAL_STATE folder of the slots and the budget that every checkout on the host shares
#               (~/.local/state/harness/global; HARNESS_STATE when only that is set)
# RUN_SLOT_POLL seconds between active-lane slot polls      (5)
# RUN_WINDOW_POLL most seconds of a wait between two reads of the time window (600)
# RUN_NOTIFY    command that tells Joel one line; a macOS notification by default
# The test also sets RUN_ITEMS, RUN_SYNC, RUN_QUICK, RUN_CLOCK, RUN_CLEAN,
# RUN_FREE, RUN_OPEN, RUN_BRANCH, RUN_NOW, RUN_CHECKS, RUN_WEEK, RUN_GATE,
# RUN_PUSH (git) and RUN_GH (gh).
set -uo pipefail

lane=${1:?usage: run.sh <lane> [--once | --max-steps <count>] [--for <duration> | --until <HH:MM>] [--daily <duration>] [--provider auto|claude|agy]}
once=""
cli_max_steps=""
window_flag="" window_value="" daily_value="" provider_value=""
gate_turn=0
if [ "$lane" = gate ]; then
  # Private entry from gate.sh. Keep its PID, streams and foreground group.
  gate_turn=1 lane=turn
fi
if [ "$lane" = turn ] && [ "$#" -lt 2 ]; then
  echo 'usage: run.sh turn <command> [arguments...]'; exit 2
fi
if [ "$lane" != turn ]; then
  shift
  while [ "$#" -gt 0 ]; do
    case "$1" in
      '') ;;
      --once) once=--once ;;
      --max-steps)
        [ "$#" -ge 2 ] && [[ $2 =~ ^(0|[1-9][0-9]{0,5})$ ]] || {
          echo 'usage: run.sh <lane> [--once | --max-steps <count>] [--for <duration> | --until <HH:MM>] [--daily <duration>] [--provider auto|claude|agy]'; exit 2
        }
        cli_max_steps=$2
        shift
        ;;
      --for|--until)
        [ -z "$window_flag" ] && [ -n "${2:-}" ] || {
          echo 'usage: run.sh <lane> [--once | --max-steps <count>] [--for <duration> | --until <HH:MM>] [--daily <duration>] [--provider auto|claude|agy]'; exit 2
        }
        window_flag=$1 window_value=$2
        shift
        ;;
      --daily)
        [ -z "$daily_value" ] && [ -n "${2:-}" ] || {
          echo 'usage: run.sh <lane> [--once | --max-steps <count>] [--for <duration> | --until <HH:MM>] [--daily <duration>] [--provider auto|claude|agy]'; exit 2
        }
        daily_value=$2
        shift
        ;;
      --provider)
        [ -z "$provider_value" ] && [ -n "${2:-}" ] || {
          echo 'usage: run.sh <lane> [--once | --max-steps <count>] [--for <duration> | --until <HH:MM>] [--daily <duration>] [--provider auto|claude|agy]'; exit 2
        }
        provider_value=$2
        shift
        ;;
      *) echo 'usage: run.sh <lane> [--once | --max-steps <count>] [--for <duration> | --until <HH:MM>] [--daily <duration>] [--provider auto|claude|agy]'; exit 2 ;;
    esac
    shift
  done
fi
supervisor_sum=$(cksum < "$0") rejected_sums="|"
# The run works the lanes of HARNESS_LANE_STREAMS in project.env. The weekly
# design review is off by default in unattended runs (RUN_REVIEW=0), runs only
# when explicitly enabled, and never in a lane of HARNESS_NO_REVIEW_LANES.
root=$(cd "$(dirname "$0")/.." && pwd)
supervisor_path=$(cd "$(dirname "$0")" && pwd -P)/$(basename "$0")
if [ -f "$root/architecture/project.env" ]; then . "$root/architecture/project.env"; fi
streams=${HARNESS_LANE_STREAMS:-}
if [ "$lane" != turn ]; then
  # Entries and lanes are separated by spaces, tabs or newlines, as backlog.jq reads them.
  IFS=$' \t\n' read -r -d '' -a stream_entries <<< "$streams" || true
  known_lanes="" lane_known=""
  for entry in ${stream_entries[@]+"${stream_entries[@]}"}; do
    if ! [[ $entry =~ ^[^=,]+=[^=,]+(,[^=,]+)*$ ]]; then
      echo "run: $entry in HARNESS_LANE_STREAMS is not <lane>=<workstream>[,<workstream>...]"
      exit 2
    fi
    case " $known_lanes " in
      *" ${entry%%=*} "*) echo "run: the lane ${entry%%=*} is named twice in HARNESS_LANE_STREAMS"; exit 2 ;;
    esac
    known_lanes="${known_lanes:+$known_lanes }${entry%%=*}"
    if [ "${entry%%=*}" = "$lane" ]; then lane_known=$lane; fi
  done
  if [ -z "$lane_known" ]; then
    echo "run: unknown lane $lane; choose from the lanes of HARNESS_LANE_STREAMS: ${known_lanes:-none is set}"
    exit 2
  fi
  review=${RUN_REVIEW:-0}
  IFS=$' \t\n' read -r -d '' -a no_review_lanes <<< "${HARNESS_NO_REVIEW_LANES:-}" || true
  for entry in ${no_review_lanes[@]+"${no_review_lanes[@]}"}; do
    if [ "$entry" = "$lane" ]; then review=0; fi
  done
fi
repo=${HARNESS_REPO:-devrandom-labs/bombay}
assignee=${HARNESS_ASSIGNEE:-}
ready_label=ready-again
limit=${STEP_LIMIT:-120} gate_limit=${RUN_GATE_LIMIT:-360} free=${STEP_FREE:-15}
checks_limit=2160
retries=${RUN_RETRIES:-2}
if [ -n "$cli_max_steps" ]; then max_steps=$cli_max_steps
else max_steps=${RUN_MAX_STEPS:-3}; fi
if ! [[ $max_steps =~ ^(0|[1-9][0-9]{0,5})$ ]]; then
  echo 'run: RUN_MAX_STEPS must be a nonnegative integer'
  exit 2
fi
max_checks_waits=${RUN_MAX_CHECKS_WAITS:-2}
if ! [[ $max_checks_waits =~ ^(0|[1-9][0-9]{0,5})$ ]]; then
  echo 'run: RUN_MAX_CHECKS_WAITS must be a nonnegative integer'
  exit 2
fi
max_active_lanes=${HARNESS_MAX_ACTIVE_LANES:-2}
if ! [[ $max_active_lanes =~ ^[0-9]$ ]]; then
  echo 'run: HARNESS_MAX_ACTIVE_LANES must be an integer between 0 and 9'
  exit 2
fi
slot_poll=${RUN_SLOT_POLL:-5}
if ! [[ $slot_poll =~ ^[1-9][0-9]{0,3}$ ]]; then
  echo 'run: RUN_SLOT_POLL must be a positive integer between 1 and 9999'
  exit 2
fi
window_poll=${RUN_WINDOW_POLL:-600}
if ! [[ $window_poll =~ ^[1-9][0-9]{0,5}$ ]]; then
  echo 'run: RUN_WINDOW_POLL must be a positive integer between 1 and 999999'
  exit 2
fi
# Cap Cargo/rustc linker parallelism, test runtime threads, and debuginfo size so
# lane sessions cannot exhaust unified memory or starve macOS swap on disk.
export CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS:-${HARNESS_CARGO_JOBS:-2}}
export RUST_TEST_THREADS=${RUST_TEST_THREADS:-${HARNESS_RUST_TEST_THREADS:-2}}
export CARGO_PROFILE_DEV_DEBUG=${CARGO_PROFILE_DEV_DEBUG:-0}
export CARGO_INCREMENTAL=${CARGO_INCREMENTAL:-0}
# The active-lane slots and the budget are shared by every checkout on this
# host (#862); owner/where.sh names both folders. Without it, a run given
# HARNESS_STATE alone keeps them in that folder.
if [ "$lane" != turn ] && { [ -z "${HARNESS_STATE:-}" ] || [ -z "${HARNESS_GLOBAL_STATE:-}" ]; } &&
   [ -f "$root/architecture/owner/where.sh" ] &&
   harness_resolved=$(architecture="$root/architecture"; . "$root/architecture/owner/where.sh" 2>/dev/null &&
     printf '%s\n%s' "$harness_state" "$harness_global_state"); then
  HARNESS_STATE=${HARNESS_STATE:-${harness_resolved%%$'\n'*}}
  HARNESS_GLOBAL_STATE=${HARNESS_GLOBAL_STATE:-${harness_resolved#*$'\n'}}
fi
HARNESS_GLOBAL_STATE=${HARNESS_GLOBAL_STATE:-${HARNESS_STATE:-}}
retry_wait=${RUN_RETRY_WAIT:-600} full_at=${RUN_FULL:-2}
quick=${RUN_QUICK:-120} sync=${RUN_SYNC:-1} unit=${RUN_CLOCK:-60}
turn=${RUN_TURN:-${XDG_CACHE_HOME:-$HOME/.cache}/${HARNESS_CACHE_NAME:-bombay}/turn.lock}
while [[ $turn == */ && $turn != / ]]; do turn=${turn%/}; done
turn_queue=$turn.wait turn_waiter="" turn_pass_reported=""
turn_poll=${RUN_TURN_POLL:-20} turn_tell=${RUN_TURN_TELL:-7200} turn_fetch=${RUN_TURN_FETCH:-300}
if [ "$gate_turn" = 1 ]; then turn_enabled=1
else turn_enabled=$(command -v timeout) || echo 'run: timeout is not on PATH; taking no merge turn'; fi
if [ "$lane" != turn ]; then
  mkdir -p .cache
  history=.cache/run.history status=.cache/run.status
  # shellcheck source=architecture/controls.sh
  . "$root/architecture/controls.sh" || exit 2
  # lane.sh and harness.sh read here which run controls this process follows.
  printf '%s\n%s\n%s\n' "$$" "$(process_started "$$")" "$controls_keys" > .cache/run.controls-pid
  min_s=$(controls_min_seconds) || exit 2
  controls_plan "$window_flag" "$window_value" "$daily_value" "$provider_value" || exit 2
fi

say() { echo "run: $*"; }
note() { printf '%s\t%s\n' "$(date '+%Y-%m-%d %H:%M')" "$*" >> "$history"; echo "$*" > "$status"; }
# One line for Joel when the run needs him or ends.
notify() {
  local cap=()
  if [ "${turn_held:-0}" = 1 ]; then
    cap=(timeout --signal=TERM --kill-after="${RUN_LAND_KILL:-10}" "${RUN_LAND_LIMIT:-300}")
  fi
  if [ -n "${RUN_NOTIFY:-}" ]; then ${cap[@]+"${cap[@]}"} $RUN_NOTIFY "$lane: $1" || true
  elif command -v osascript > /dev/null; then
    ${cap[@]+"${cap[@]}"} osascript -e 'on run a' -e 'display notification (item 1 of a) with title (item 2 of a)' -e 'end run' \
      "$1" "${HARNESS_CACHE_NAME:-Bombay} run: $lane" > /dev/null 2>&1 || true
  fi
}
stop() { say "$1"; note "stopped: $1"; notify "stopped: $1"; summary; exit "${2:-1}"; }

if [ "$lane" != turn ]; then
  if [ -z "$assignee" ]; then
    say "HARNESS_ASSIGNEE is not set"
    exit 2
  fi
  # The lead has to suit the pin that this command is about to write.
  controls_read ${controls_changes[@]+"${controls_changes[@]}"} && lead_var=$(controls_lead_var) || exit 2
  if [ -z "${STEP_LEAD:-}" ]; then export STEP_LEAD=${!lead_var:-}; fi
  if [ -z "${STEP_LEAD:-}" ]; then
    say "STEP_LEAD is not set. Set the lead command first, for example:"
    say '  export STEP_LEAD="claude -p --model opus --effort high --strict-mcp-config --permission-mode auto"'
    exit 2
  fi
  if [ -z "$window_flag" ] && [ -z "${RUN_STATE:-}" ] && [ -z "${HARNESS_FROM_LANE:-}" ]; then
    controls_clear_expired "$min_s" || exit 2
  fi
  if [ "${#controls_changes[@]}" -gt 0 ]; then
    controls_save "${controls_changes[@]}" && controls_report || exit 2
  fi
  # A run that the lead starts for itself is not a start by lane.sh.
  unset HARNESS_FROM_LANE
  if [ -z "${RUN_ITEMS:-}" ]; then
    export GH_TOKEN=${GH_TOKEN:-$(gh auth token --user "$assignee")}
    export GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=credential.https://github.com.helper GIT_CONFIG_VALUE_0='!gh auth git-credential'
  fi
fi

parked="" parked_lines="" done_steps=0
saved_counts=() aside_ends=() aside_runs=() aside_prs=() checks_waits=() parked_behind=() parked_text=()
blocker_pattern='blocked[[:space:]]+#([1-9][0-9]*)([[:space:][:punct:]]|$)'
summary() {
  say "steps merged or planned in this run: $done_steps"
  [ -z "$parked_lines" ] || { say "parked in this run:"; printf '%b' "$parked_lines"; }
}

# Use the same GitHub items for selection and the owner check on a wait.
# The branch is read again: a lead may switch it during its session.
choice() {
  local branch=""
  if open_change; then branch=$(${RUN_BRANCH:-git branch --show-current} 2> /dev/null) || branch=""; fi
  jq -r --arg assignee "$assignee" --arg repository "$repo" --arg streams "$streams" --arg lane "$lane" --arg mode next --arg skip "$1" --arg branch "$branch" \
    -f "$root/architecture/backlog.jq" <<< "$items"
}

card_state() {
  jq -r --arg assignee "$assignee" --arg repository "$repo" --arg streams "$streams" --arg lane "$lane" --arg mode state --arg skip "" --arg number "$1" \
    -f "$root/architecture/backlog.jq" <<< "$items"
}

# Ends the park of a card in this run and starts it with fresh counts.
# An entry of parked_lines starts at the start or after a literal backslash-n; a title or a
# reason that holds a literal backslash-n makes a false entry start (accepted limit).
return_card() { # number, message
  local number=$1 newline='\n' text prefix kept="" rest=$parked_lines
  text=${parked_text[number]:-}
  parked=,$parked,; parked=${parked/,$number,/,}; parked=${parked#,}; parked=${parked%,}
  # A state saved by an older supervisor has no text for a park that was not behind a blocker.
  prefix="  #$number "; [ -z "$text" ] || prefix=$text
  while [ -n "$rest" ]; do
    if [[ $rest == "$prefix"* ]]; then
      if [ -n "$text" ]; then rest=${rest#"$prefix"}
      elif [[ $rest == *"$newline"* ]]; then rest=${rest#*"$newline"}
      else rest=""; fi
      break
    fi
    if [[ $rest == *"$newline"* ]]; then
      kept=$kept${rest%%"$newline"*}$newline; rest=${rest#*"$newline"}
    else kept=$kept$rest; rest=""; fi
  done
  parked_lines=$kept$rest
  unset 'parked_behind[number]' 'parked_text[number]'
  unset 'saved_counts[number]' 'last_passed_requests[number]' 'cuts[number]'
  # Do not save or reuse the old counts when this was the last session.
  if [ "${last%%$'\t'*}" = "#$number" ]; then last=""; fi
  say "$2"; note "$2"
}

# Sets card to "#number<TAB>task id<TAB>title", empty when none is ready.
# A ready open-change owner comes first. Also sets owner and first for its notice.
# Returns 1 when GitHub cannot be read.
select_card() {
  local number selection state parked_state message skip returned=() labelled=""
  if [ -n "${RUN_ITEMS:-}" ]; then items=$(cat "$RUN_ITEMS" 2> /dev/null) || return 1
  else items=$(bash "$root/architecture/board.sh" 2> /dev/null) || return 1; fi
  # The label is removed before any later read, so a failure after it keeps the return.
  if [ -n "$parked" ]; then
    # The board also holds issues of other repositories, and GitHub compares repository names without case.
    labelled=$(jq -r --arg label "$ready_label" --arg repo "$repo" '
      .items[] | select((.labels // []) | index($label))
      | select(((.content.repository // $repo) | ascii_downcase) == ($repo | ascii_downcase))
      | .content.number' <<< "$items") || return 1
  fi
  for number in ${parked//,/ }; do
    [[ $'\n'$labelled$'\n' == *$'\n'"$number"$'\n'* ]] || continue
    # shellcheck disable=SC2086
    if ${RUN_GH:-gh} issue edit "$number" -R "$repo" --remove-label "$ready_label" > /dev/null 2>&1; then
      return_card "$number" "returned #$number: the label $ready_label"
    else
      say "no return of #$number by the label $ready_label: the label could not be removed"
    fi
  done
  skip=,$parked,
  for number in "${!parked_behind[@]}"; do
    [ -n "${parked_behind[number]}" ] || continue
    state=$(card_state "${parked_behind[number]}") || return 1
    if [ -n "$state" ] && [ "$state" != pending ]; then
      # The parked card may have merged while its blocker was outstanding.
      parked_state=$(card_state "$number") || return 1
      [ "$parked_state" != merged ] || continue
      returned[number]=$state
      skip=${skip/,$number,/,}
    fi
  done
  skip=${skip#,}; skip=${skip%,}
  for number in "${!aside_ends[@]}"; do skip="${skip:+$skip,}$number"; done
  selection=$(choice "$skip") || return 1
  IFS=$'\t' read -r owner first card <<< "$selection"
  if [ -z "$card" ]; then
    for_joel=$(jq -r --arg assignee "$assignee" --arg repository "$repo" --arg streams "$streams" --arg lane "$lane" --arg mode joel --arg skip "$skip" \
      -f "$root/architecture/backlog.jq" <<< "$items") || return 1
  fi
  # Commit returns only after every board read for this selection succeeded.
  for number in "${!returned[@]}"; do
    message="returned #$number: #${parked_behind[number]} is ${returned[number]}"
    if [ "${returned[number]}" = linux-owed ]; then
      message="returned #$number: #${parked_behind[number]} only owes its Linux check"
    fi
    return_card "$number" "$message"
  done
}

# The last Checks run of main that ended with a result. A nightly run and a
# manual run both count, so a green manual run clears a failed night. A
# cancelled or skipped run decides nothing, and neither does a run of the
# earlier push and pull request checks.
# It reads the last 100 finished runs, which is one page of the GitHub API and
# more than three months of nightly runs. RUN_CHECKS replaces `gh` in the test.
checks_run() {
  # Keep both the answer and a failed read for this pass, including an empty answer.
  if [ "$checks_read" = 0 ]; then
    checks_read=1 checks_ok=0 checks_latest=""
    if [ -z "${RUN_ITEMS:-}" ] || [ -n "${RUN_CHECKS:-}" ]; then
      # shellcheck disable=SC2086
      if checks_latest=$(${RUN_CHECKS:-gh} run list -R "$repo" --workflow checks.yml --branch main --status completed --limit 100 \
        --json databaseId,conclusion,event \
        -q 'map(select((.event == "schedule" or .event == "workflow_dispatch") and .conclusion != "cancelled" and .conclusion != "skipped"))[0] // empty | [.databaseId, .conclusion] | @tsv' \
        2> /dev/null); then checks_ok=1; fi
    fi
  fi
  [ "$checks_ok" = 1 ]
}

checks_failed() {
  red=""
  checks_run || return 0
  if [[ "$checks_latest" != *$'\t'success ]]; then red=${checks_latest%%$'\t'*}; fi
}

# 0-token GitHub check for an open PR whose card was set aside awaiting CI.
pr_checks_state() {
  local pr=$1 json
  json=$(${RUN_GH:-gh} pr view "$pr" --repo "$repo" --json state,statusCheckRollup 2> /dev/null) || return 1
  jq -r '
    if .state == "MERGED" then "merged"
    elif .state != "OPEN" then "closed"
    else
      ([.statusCheckRollup[]? | select(.conclusion == "FAILURE" or .conclusion == "TIMED_OUT" or .conclusion == "ACTION_REQUIRED" or .conclusion == "STARTUP_FAILURE")] | length) as $fail |
      ([.statusCheckRollup[]? | select((.status // "") != "COMPLETED" or .conclusion == null or .conclusion == "")] | length) as $pending |
      if $fail > 0 then "failed"
      elif $pending > 0 then "pending"
      else "ready"
      end
    end
  ' <<< "$json" 2> /dev/null
}

# Keep deadlines numeric so an older supervisor can read them as timed waits.
# End an eligible wait once, including its run id and any deadline note.
aside_over() {
  local number=$1 message pr pr_state
  if [ "${aside_runs[number]+set}" = set ] && checks_run \
    && [ "${checks_latest%%$'\t'*}" != "${aside_runs[number]}" ]; then
    : # A new run ends the wait without a deadline note.
  elif [ "$(now)" -lt "${aside_ends[number]}" ]; then
    return 1
  elif [ "${aside_prs[number]+set}" = set ]; then
    pr=${aside_prs[number]}
    pr_state=$(pr_checks_state "$pr") || pr_state=""
    if [ "$pr_state" = pending ]; then
      aside_ends[number]=$(($(now) + 10 * unit))
      message="#$number PR #$pr CI still pending; waiting 10 more minutes (0 tokens)"
      say "$message"; note "$message"
      return 1
    elif [ "$pr_state" = merged ]; then
      message="#$number PR #$pr already merged (0 tokens)"
      say "$message"; note "$message"
    fi
  elif [ "${aside_runs[number]+set}" = set ]; then
    message="#$number waited $checks_limit minutes for a Checks run; none ended"
    say "$message"; note "$message"
  fi
  unset 'aside_ends[number]' 'aside_runs[number]' 'aside_prs[number]'
}

free_gib() {
  if [ -n "${RUN_FREE:-}" ]; then $RUN_FREE; else df -Pk . | awk 'NR == 2 { print int($4 / 1048576) }'; fi
}

now() {
  if [ -n "${RUN_NOW:-}" ]; then $RUN_NOW; else date +%s; fi
}

remove_turn_entry() {
  rm -f "$1/held" && rmdir "$1" 2> /dev/null || true
}

leave_turn_queue() {
  [ -z "$turn_waiter" ] || remove_turn_entry "$turn_waiter"
  turn_waiter=""
}

release_turn_lock() {
  [ "$(cat "$turn/pid" 2> /dev/null)" != "$$" ] || rm -rf "$turn"
  turn_held=0
}

release_turn() {
  leave_turn_queue
  release_turn_lock
}

# Defined before the merge turn, whose waits release the slot (#777); a run of
# the turn command never holds it.
active_lane_held=0 slot_waited=0
release_active_lane() {
  if [ "${active_lane_held:-0}" = 1 ]; then
    exec 7>&-
    active_lane_held=0
  fi
}
# The open row of this run in the runtime ledger. A run that lane.sh stops ends
# it here, so the day is charged with the time that was used.
runtime_start=""
close_runtime() {
  [ -n "$runtime_start" ] || return 0
  runtime_call runtime-close "$lane" "$runtime_start" "$$" || say "$(tail -n 1 .cache/budget.err 2> /dev/null)"
  runtime_start=""
}
runtime_call() {
  HARNESS_STATE="${HARNESS_STATE:-}" bash "$root/architecture/budget.sh" "$@" 2> .cache/budget.err 7>&-
}
end_run() { close_runtime; release_turn; }
trap end_run EXIT

# Sets window_left to the seconds until the deadline, empty without one.
read_window() {
  window_left=""
  controls_read || stop "the run controls could not be read" 2
  [ -z "$controls_deadline" ] || window_left=$((controls_deadline - $(now)))
}

# Ends the run at the deadline. Nothing clears the deadline here, so every lane
# ends on the same one.
window_end_check() {
  local message
  read_window
  if [ -z "$window_left" ] || [ "$window_left" -gt "$min_s" ]; then return 0; fi
  release_active_lane
  release_turn
  summary
  message="ended: time window reached at $(format_epoch "$controls_deadline" '+%Y-%m-%d %H:%M')"
  note "$message"; notify "$message"; say "$message"
  exit 0
}

# Every idle wait of a lane. It wakes at the deadline, and at least every ten
# minutes to read a deadline that a flag has set or moved in the meantime.
window_sleep() { # seconds
  local rest=$1 chunk
  if [ "$lane" = turn ]; then sleep "$rest"; return; fi
  while :; do
    window_end_check
    # A poll below a second, as a test sets, needs no parts.
    if ! [[ $rest =~ ^(0|[1-9][0-9]*)$ ]]; then sleep "$rest"; break; fi
    chunk=$rest
    if [ "$chunk" -gt "$window_poll" ]; then chunk=$window_poll; fi
    if [ -n "$window_left" ] && [ "$chunk" -gt "$((window_left - min_s))" ]; then chunk=$((window_left - min_s)); fi
    sleep "$chunk"
    rest=$((rest - chunk))
    [ "$rest" -gt 0 ] || break
  done
  window_end_check
}

is_run() {
  [[ $1 =~ ^([^[:space:]]*/)?bash[[:space:]]+([^[:space:]]*/)?architecture/run[.]sh([[:space:]]|$) ||
     $1 =~ ^([^[:space:]]*/)?bash[[:space:]]+/.*/architecture/run[.]sh[[:space:]]+gate[[:space:]] ]]
}

# A missing lookup is unknown. A zombie still has a PID but has stopped waiting.
turn_birth() {
  local info checksum
  info=$(env LC_ALL=C TZ=UTC ${RUN_TURN_PS:-ps} -ww -p "$1" -o state= -o lstart= 2> /dev/null) || return 1
  [[ $info =~ ^[[:space:]]*([^[:space:]]+)[[:space:]]+(.+)$ ]] || return 1
  [[ ${BASH_REMATCH[1]} != Z* ]] || return 2
  checksum=$(cksum <<< "${BASH_REMATCH[2]}") || return 1
  printf '%s\n' "${checksum%% *}"
}

lock_turn_queue() {
  if [[ $OSTYPE == darwin* ]]; then /usr/bin/lockf -s 9
  else flock -x 9; fi
}

# Serialize ticket publication with the final claim of a turn. A process
# exit closes its descriptor and releases the queue lock.
record_turn_waiter() (
  local entry ticket last=0 birth suffix=XXXXXXXX
  lock_turn_queue || return 1
  birth=$(turn_birth "$$") || birth=unknown
  for entry in "$turn_queue"/*; do
    ticket=${entry##*/}; ticket=${ticket%%.*}
    if [[ $ticket =~ ^[1-9][0-9]*$ ]] && [ "$ticket" -gt "$last" ]; then last=$ticket; fi
  done
  # Card tickets use ticket.pid.birth.p<count>c<card>xXXXXXXXX. A FIFO
  # supervisor still recognizes the alphanumeric suffix.
  if [ -n "$2" ]; then suffix=p${1}c${2}x$suffix; fi
  mktemp -d "$turn_queue/$((last + 1)).$$.$birth.$suffix"
) 9>> "$turn_queue/lock"

parse_turn_card() {
  [[ ${1##*.} =~ ^p(0|[1-9][0-9]*)c([1-9][0-9]*)x[[:alnum:]]{8}$ ]]
}

parse_turn_entry() {
  [[ ${1##*/} =~ ^([1-9][0-9]*)\.([1-9][0-9]*)\.([0-9]+|unknown)\.[[:alnum:]]+$ ]]
}

read_turn_passes() {
  turn_passes=""
  [ ! -e "$turn_queue/passed" ] || turn_passes=$'\n'$(cat "$turn_queue/passed")
}

find_turn_pass() {
  local prefix=$'\n'${1##*/}$'\t'
  [[ $turn_passes == *"$prefix"* ]] || return 1
  turn_pass=${turn_passes#*"$prefix"}
  turn_pass=${turn_pass%%$'\n'*}
}

turn_waiter_live() {
  local pid=$1 birth=$2 current="" read_status=0 command
  kill -0 "$pid" 2> /dev/null || return 1
  current=$(turn_birth "$pid") || read_status=$?
  case "$read_status" in
    2) return 1 ;;
    1) return 0 ;; # A failed process read does not show that it exited.
  esac
  if [ "$birth" != unknown ]; then [ "$birth" = "$current" ]; return; fi
  command=$(${RUN_TURN_PS:-ps} -ww -p "$pid" -o args= 2> /dev/null) || command=""
  [ -z "$command" ] || is_run "$command"
}

first_turn_waiter() {
  local entry ticket pid birth other_count passed=0
  read_turn_passes || return 1
  if find_turn_pass "$turn_waiter"; then passed=1; fi
  for entry in "$turn_queue"/*; do
    [ "$entry" != "$turn_waiter" ] || continue
    parse_turn_entry "$entry" || continue
    ticket=${BASH_REMATCH[1]} pid=${BASH_REMATCH[2]} birth=${BASH_REMATCH[3]}
    # An unreadable resume can leave another ticket for this process.
    if [ "$pid" = "$$" ]; then remove_turn_entry "$entry"; continue; fi
    if find_turn_pass "$entry"; then
      if (( passed && ticket >= turn_ticket )); then continue; fi
    else
      other_count=0
      if parse_turn_card "$entry"; then other_count=${BASH_REMATCH[1]}; fi
      if (( passed || other_count < count || (other_count == count && ticket >= turn_ticket) )); then continue; fi
    fi
    if turn_waiter_live "$pid" "$birth"; then
      # A holder reserves its ticket for a restart but is not a waiter.
      [ -f "$entry/held" ] && continue
      ahead=$pid; return 1
    fi
    remove_turn_entry "$entry"
  done
  return 0
}

# Store passes outside the ticket folders so an older run can still remove
# its ticket. Replace the whole record before releasing the queue lock.
write_turn_passes() {
  local entry ticket pid birth passed_at=""
  for entry in "$turn_queue"/*; do
    parse_turn_entry "$entry" || continue
    ticket=${BASH_REMATCH[1]} pid=${BASH_REMATCH[2]} birth=${BASH_REMATCH[3]}
    if ! find_turn_pass "$entry"; then
      if (( ticket >= turn_ticket )) || [ -f "$entry/held" ] || ! turn_waiter_live "$pid" "$birth"; then continue; fi
      if [ -z "$passed_at" ]; then passed_at=$(date '+%Y-%m-%d %H:%M:%S %z') || return 1; fi
      turn_pass="$passed_at by $passer"
    fi
    printf '%s\t%s\n' "${entry##*/}" "$turn_pass" || return 1
  done
}

claim_turn() {
  # A higher-ranked waiter can join or resume while mkdir is in progress.
  if ! lock_turn_queue || ! first_turn_waiter; then rmdir "$turn"; return; fi
  if echo $$ > "$turn/pid"; then
    if : > "$turn_waiter/held" && write_turn_passes > "$turn_queue/passed.next" &&
      mv -f "$turn_queue/passed.next" "$turn_queue/passed"; then
      turn_held=1
    else
      rm -f "$turn_waiter/held" "$turn_queue/passed.next"
      release_turn_lock
    fi
  fi
}

report_turn_pass() {
  [ "$lane" != turn ] && [ "$turn_pass_reported" != "$turn_waiter" ] || return 0
  if read_turn_passes && find_turn_pass "$turn_waiter"; then
    note "merge turn request for #$1 was passed at $turn_pass"
    turn_pass_reported=$turn_waiter
  fi
}

turn_unavailable() {
  local message="the folder of the merge turn cannot be made; the run takes no merge turn"
  turn_enabled=""
  leave_turn_queue
  # A standalone CI gate can have no writable home or cache. It still has the
  # machine lock, just as a lane does when it cannot create the turn folder.
  [ "$gate_turn" = 0 ] || { say "$message"; return 0; }
  [ "$lane" != turn ] || { say "$message"; return 1; }
  note "$message"; notify "$message"
}

clear_stale_turn() {
  local holder=$1 command
  if [ -n "$holder" ] && { [ "$holder" = "$$" ] || ! kill -0 "$holder" 2> /dev/null || {
    command=$(${RUN_TURN_PS:-ps} -ww -p "$holder" -o args= 2> /dev/null) || command=""
    # just run, a launcher and the restart all use bash <path>/architecture/run.sh.
    [ -n "$command" ] && ! is_run "$command"
  }; }; then
    [ "$(cat "$turn/pid" 2> /dev/null)" != "$holder" ] || rm -rf "$turn"
  # As in gate.sh, allow a new holder a minute to write its process id.
  elif [ -z "$holder" ] && [ -n "$(find "$turn" -maxdepth 0 -mmin +1 2> /dev/null)" ]; then
    [ "$(cat "$turn/pid" 2> /dev/null)" != "$holder" ] || rm -rf "$turn"
  fi
}

wait_for_turn_queue() {
  local mkdir_error message told=0
  while [ -z "$turn_waiter" ]; do
    if mkdir -p "$turn_queue" 2> /dev/null; then
      if turn_waiter=$(record_turn_waiter "$1" "$2" 2> /dev/null); then return 0; fi
      message="waiting to join the merge turn queue"
    else
      # Keep the old fallback only when the turn folder itself cannot be made.
      if mkdir_error=$(env LC_ALL=C mkdir "$turn" 2>&1); then
        rmdir "$turn"
      elif [[ $mkdir_error != *": File exists" ]]; then
        turn_unavailable; return $?
      fi
      message="waiting for the merge turn queue to open"
    fi
    [ "$lane" != turn ] || { say "$message"; return 1; }
    if [ "$told" = 0 ]; then say "$message"; note "$message"; notify "$message"; told=1; fi
    release_active_lane
    window_sleep "$turn_poll"
  done
}

take_turn() {
  local count=${1:-0} holder started minutes mkdir_error turn_ticket ahead="" told=0 previous='?'
  local turn_passes turn_pass passer
  if [ "$lane" = turn ]; then printf -v passer 'command %q (PID %s)' "$3" "$$"
  else passer="#$2"; fi
  started=$(now)
  wait_for_turn_queue "$count" "${2:-}" || return $?
  [ -n "$turn_enabled" ] || return 0
  turn_ticket=${turn_waiter##*/}; turn_ticket=${turn_ticket%%.*}
  while [ "$turn_held" = 0 ]; do
    if first_turn_waiter; then
      # Use mkdir's error because a holder may remove the folder after it fails.
      if mkdir_error=$(env LC_ALL=C mkdir "$turn" 2>&1); then
        claim_turn 9>> "$turn_queue/lock"
      elif [[ $mkdir_error != *": File exists" ]]; then
        turn_unavailable; return $?
      fi
      [ "$turn_held" = 0 ] || break
      holder=$(cat "$turn/pid" 2> /dev/null)
      clear_stale_turn "$holder"
    else
      holder=$(cat "$turn/pid" 2> /dev/null)
      holder=${holder:-$ahead}
    fi
    report_turn_pass "${2:-}"
    if [ "$lane" = turn ]; then
      [ "$holder" = "$previous" ] || say "waiting for the merge turn of process ${holder:-that starts now}"
      previous=$holder
    else
      echo "waiting for the merge turn of process ${holder:-that starts now}" > "$status"
      if [ "$told" = 0 ] && [ "$(($(now) - started))" -ge "$turn_tell" ]; then
        notify "waiting for the merge turn of process ${holder:-that starts now}"
        told=1
      fi
    fi
    release_active_lane
    window_sleep "$turn_poll"
  done
  report_turn_pass "${2:-}"
  minutes=$((($(now) - started) / 60))
  if [ "$lane" != turn ] && [ "$minutes" -ge 1 ]; then note "waited $minutes minutes for the merge turn"; fi
}

take_card_turn() {
  local number=$1 count
  if parse_turn_card "$turn_waiter" && [ "${BASH_REMATCH[2]}" = "$number" ]; then
    count=${BASH_REMATCH[1]}
  else
    # A compatible restart can select a different card from the fresh board.
    leave_turn_queue
    if ! count=$(jq -r --arg assignee "$assignee" --arg repository "$repo" --arg streams "$streams" --arg lane "$lane" --arg mode dependents --arg skip "" --arg number "$number" \
      -f "$root/architecture/backlog.jq" <<< "$items" 2> /dev/null) \
      || ! [[ $count =~ ^(0|[1-9][0-9]*)$ ]]; then
      note "merge turn for #$number: dependency count unavailable; using zero"
      count=0
    fi
  fi
  take_turn "$count" "$number"
}

if [ "$lane" = turn ]; then
  if [ "$gate_turn" = 0 ] && [[ -t 0 || -t 1 || -t 2 ]]; then
    say 'turn refuses a terminal; redirect all three streams: run.sh turn <command> [arguments...] < /dev/null > output.log 2>&1'
    exit 2
  fi
  if [ "$gate_turn" = 0 ] && [[ $2 = *=* ]]; then
    printf 'run: turn refuses command word containing =: %q\n' "$2"
    exit 2
  fi
  [ -n "$turn_enabled" ] || exit 1
  command_line=$(${RUN_TURN_PS:-ps} -ww -p $$ -o args= 2> /dev/null) || command_line=""
  # Keep failed or empty reads, as a waiter does for its holder.
  if [ -n "$command_line" ] && ! is_run "$command_line"; then
    say 'turn requires bash [<path>/]architecture/run.sh turn <command> ...; another form would not keep the turn'
    exit 2
  fi
  turn_held=0
  trap 'exit 130' INT; trap 'exit 143' TERM
  trap 'exit 129' HUP; trap 'exit 131' QUIT
  take_turn 0 "" "$2" || exit 1
  shift
  if [ "$gate_turn" = 1 ]; then
    trap - INT TERM HUP QUIT
    . "$root/architecture/gate.sh"
    exit $?
  fi
  command_pid='' pending_signal=''
  forward_signal() {
    if [ -n "$command_pid" ]; then
      kill -"$1" -- "-$command_pid" 2> /dev/null || true
    else pending_signal=$1; fi
  }
  trap 'forward_signal INT' INT; trap 'forward_signal TERM' TERM
  trap 'forward_signal HUP' HUP; trap 'forward_signal QUIT' QUIT
  set -m
  # The job start gets no stderr of ours (#710); the command takes ours back.
  # A closed stderr of the caller gives the command /dev/null. The text of a
  # refused fork is dropped with the start.
  exec {saved_stderr}>&2 || exec {saved_stderr}> /dev/null || { set +m; echo 'run.sh: no descriptor for the command' >&2; exit 1; }
  start_status=0
  { RUN_TURN_OWNER=$$ env -- "$@" 2>&"$saved_stderr" {saved_stderr}>&- & } 2> /dev/null || start_status=$?
  [ "$start_status" -ne 0 ] || command_pid=$!
  exec {saved_stderr}>&-
  set +m
  [ "$start_status" -eq 0 ] && [ -n "$command_pid" ] || { echo 'run.sh: the command did not start' >&2; exit 1; }
  [ -z "$pending_signal" ] || forward_signal "$pending_signal"
  while :; do
    wait "$command_pid" || true
    # A signal interrupts wait before the command has finished its cleanup.
    kill -0 "$command_pid" 2> /dev/null || break
  done
  trap - INT TERM HUP QUIT
  trap 'exit 131' QUIT
  status=0
  wait "$command_pid" || status=$?
  exit "$status"
fi

open_change() {
  if [ -n "${RUN_OPEN:-}" ]; then $RUN_OPEN; return $?; fi
  local changes merged main
  changes=$(git status --porcelain 2> /dev/null) || return 0
  [ -z "$changes" ] || return 0
  # A squash-merged branch holds nothing open.
  merged=$(git merge-tree --write-tree origin/main HEAD 2> /dev/null)
  main=$(git rev-parse --verify 'origin/main^{tree}' 2> /dev/null)
  [ -z "$main" ] || [ "$merged" != "$main" ]
}

park() { # card line, reason
  release_turn
  local number=${1%%$'\t'*}; number=${number#\#}
  local held dependency line
  if [ "$once" != --once ] && held=$(${RUN_GH:-gh} issue view "$number" -R "$repo" --json labels \
    -q 'any(.labels[]; .name == "needs-joel")' 2> /dev/null) && [ "$held" = true ]; then
    unset 'saved_counts[number]' 'gate_requests[number]' 'gate_branches[number]' 'last_passed_requests[number]' 'cuts[number]'
    # Do not save the counts of the session that just ended on the next card.
    last=""
  else
    parked="${parked:+$parked,}$number"
    line="  ${1//$'\t'/ }: $2\n"
    parked_lines="$parked_lines$line"
    parked_text[number]=$line
    # An empty entry records a park that needs no blocker recovery on restart.
    parked_behind[number]=""
    if [ "$once" != --once ] && [[ $2 =~ ^$blocker_pattern ]]; then
      dependency=${BASH_REMATCH[1]}
      if [ "$dependency" != "$number" ]; then
        case "$(card_state "$dependency")" in
          merged | linux-owed) ;;
          *) parked_behind[number]=$dependency ;;
        esac
      fi
    fi
  fi
  say "parked ${1%%$'\t'*}: $2"
  note "parked ${1%%$'\t'*}: $2"
  notify "parked ${1%%$'\t'*}: $2"
}

# lead_var names the variable that holds the lead command of the session.
lead_var=STEP_LEAD pin_noted=auto
lead_provider() { lead_provider_of "${!lead_var}"; }

# Chooses the lead command for the pin that the last read found. STEP_LEAD keeps
# the lead of this run, so the run goes back to it when the pin ends.
choose_lead() {
  lead_var=$(controls_lead_var 2>&1) || stop "${lead_var#controls: }" 2
  if [ "$pin_noted" != "$controls_provider" ] && [ "$lead_var" != STEP_LEAD ]; then
    say "pinned to $controls_provider: the lead goes on as ${!lead_var}"
    note "pinned to $controls_provider: the lead goes on as ${!lead_var}"
  fi
  pin_noted=$controls_provider
}

try_lock_active_slot() {
  local slot=$1 rc=0
  exec 7>> "$HARNESS_GLOBAL_STATE/active-lane.$slot.control" 2>/dev/null || return 2
  if [[ ${OSTYPE:-} == darwin* ]]; then
    /usr/bin/lockf -s -t 0 7 2>/dev/null || rc=$?
    if [ "$rc" = 0 ]; then
      active_lane_held=1
      return 0
    fi
    exec 7>&-
    # EX_TEMPFAIL (75) means another process holds the slot; anything else fails open.
    [ "$rc" = 75 ] && return 1
    return 2
  else
    flock -n -x 7 2>/dev/null || rc=$?
    if [ "$rc" = 0 ]; then
      active_lane_held=1
      return 0
    fi
    exec 7>&-
    [ "$rc" = 1 ] && return 1
    return 2
  fi
}

# Sets slot_waited to 1 when the slot was not free at once. A held slot is kept.
acquire_active_lane() {
  local slot rc waited=0
  [ "${active_lane_held:-0}" = 0 ] || return 0
  [ "${max_active_lanes:-0}" -gt 0 ] || return 0
  [ -n "${HARNESS_GLOBAL_STATE:-}" ] || return 0
  (umask 077; mkdir -p -- "$HARNESS_GLOBAL_STATE") 2>/dev/null || return 0
  while true; do
    for ((slot = 1; slot <= max_active_lanes; slot++)); do
      rc=0
      try_lock_active_slot "$slot" || rc=$?
      if [ "$rc" = 0 ]; then
        return 0
      elif [ "$rc" = 2 ]; then
        slot_waited=0
        say "active-lane lock unavailable; continuing unlocked"
        return 0
      fi
    done
    if [ "$waited" = 0 ]; then
      waited=1 slot_waited=1
      say "waiting for the active-lane slot"
      echo "waiting for the active-lane slot" > "$status"
    fi
    window_sleep "$slot_poll"
  done
}

# A wait for the slot can outlast the selection: a set-aside ends, a card
# merges, the order changes (#777). After a wait the run keeps the slot and
# selects again, so no other lane takes it between the selection and the session.
# Until the session, the slot is released only before a wait (the merge turn,
# the gate), and the reads of the loop run with 7>&-: bash keeps the lock on a
# close-on-exec copy of fd 7, so no child (a detached git gc, an fsmonitor
# daemon) can hold the slot. A function that may release the slot runs without
# 7>&-: bash would restore fd 7, and the lock with it, when the function returns.
slot_ready() {
  slot_waited=0
  acquire_active_lane
  [ "$slot_waited" = 1 ] || return 0
  say "selecting again after the wait for the active-lane slot"
  return 1
}

# Sets cap_state: empty when a session may start, reached when the daily cap is
# spent and held while open sessions hold the rest of it. Then cap_used holds the
# seconds and cap_until the time at which that can change.
read_cap() {
  local answer code=0
  cap_state=""
  read_window
  [ "$controls_daily_s" -gt 0 ] || return 0
  answer=$(runtime_call runtime-check "$controls_daily_s" "$min_s") || code=$?
  [ "$code" -ne 0 ] || return 0
  if [ "$code" -ne 75 ] || ! IFS=$'\t' read -r cap_state cap_used cap_until <<< "$answer"; then
    stop "the runtime of today could not be read: $(tail -n 1 .cache/budget.err 2> /dev/null)" 2
  fi
}

# Waits, with no active-lane slot, until the daily cap leaves time for a session.
# Like slot_ready it fails after a wait, so that the run selects again (#777).
# Only the wait for open sessions stays in here, because it can end each minute
# and must not read GitHub that often. When the cap is spent the caller goes on
# with its loop at most every RUN_RETRY_WAIT seconds, for gates and set-aside cards.
daily_noted=""
runtime_ready() {
  local rest number end waited=0 message
  while :; do
    read_cap
    [ -n "$cap_state" ] || return "$waited"
    release_active_lane
    rest=$((cap_until - $(now)))
    # The time came between the two reads of the clock.
    [ "$rest" -gt 0 ] || continue
    if [ "$cap_state" = reached ]; then
      message="paused: daily runtime cap reached ($cap_used/${controls_daily_s}s); resumes at $(format_epoch "$cap_until" '+%Y-%m-%d %H:%M')"
      if [ "$daily_noted" != "$cap_until/$controls_daily_s" ]; then
        say "$message"; note "$message"; notify "$message"
        daily_noted=$cap_until/$controls_daily_s
      fi
      [ "$once" != --once ] || { summary; exit 0; }
      echo "$message" > "$status"
      for number in "${!aside_ends[@]}"; do
        end=$((aside_ends[number] - $(now)))
        if [ "$end" -gt 0 ] && [ "$end" -lt "$rest" ]; then rest=$end; fi
      done
      [ "$rest" -le "$retry_wait" ] || rest=$retry_wait
      window_sleep "$rest"
      return 1
    fi
    echo "waiting for the daily runtime cap: open sessions hold ${cap_used}s" > "$status"
    [ "$rest" -le 60 ] || rest=60
    waited=1
    window_sleep "$rest"
  done
}

post_merge_cleanup() {
  local target_mib cap_mib=${HARNESS_MAX_TARGET_MIB:-4096}
  if [ -d target ] && [ ! -L target ] && [ -f target/.rustc_info.json ]; then
    target_mib=$(du -sm target 2> /dev/null | awk 'NR == 1 { print $1 + 0 }') || target_mib=0
    if [ "${target_mib:-0}" -gt "$cap_mib" ]; then
      rm -rf target/debug/incremental target/release/incremental 2> /dev/null || true
      find target/debug/deps target/release/deps -maxdepth 1 -name '*.o' -delete 2> /dev/null || true
      find target/debug/deps target/release/deps -maxdepth 1 -type d -name '*.dSYM' -exec rm -rf {} + 2> /dev/null || true
      find target/debug/deps target/release/deps -maxdepth 1 -type f -perm -111 \
        ! -name '*.so' ! -name '*.dylib' ! -name '*.dll' -delete 2> /dev/null || true
      target_mib=$(du -sm target 2> /dev/null | awk 'NR == 1 { print $1 + 0 }') || target_mib=0
      if [ "${target_mib:-0}" -gt "$((cap_mib * 2))" ]; then
        rm -rf target/debug target/release 2> /dev/null || true
      fi
    fi
  fi
}

check_batch_limit() {
  local message
  if [ "$max_steps" -gt 0 ] && [ "$done_steps" -ge "$max_steps" ]; then
    release_active_lane
    summary
    message="ended: completed bounded batch of $done_steps steps (limit $max_steps)"
    note "$message"; notify "$message"; say "$message"
    exit 0
  fi
}

# Prints the open PR of card $1 whose head is this clean branch while its checks
# are pending, after leaving the branch for origin/main as a lead does after it
# arms the PR (.agents/project.md, Automatic run). The session limit then hands
# the wait for the PR's checks to the run (#768). The branch names the card by
# the rule of backlog.jq. A change in the worktree, a HEAD that is not the head
# of an open PR of this repository into main, or checks that already ended keep
# the limit a failure.
limit_pr() { # card number
  local card=$1 branch owner head changes json pr
  branch=$(${RUN_BRANCH:-git branch --show-current} 2> /dev/null) && [ -n "$branch" ] || return 1
  owner=$(jq -rn --arg branch "$branch" '[$branch | splits("[/_.-]") | select(test("^[0-9]+$")) | tonumber][0] // empty' 2> /dev/null) || return 1
  [ "$owner" = "$card" ] || return 1
  head=$(git rev-parse --verify HEAD 2> /dev/null) || return 1
  changes=$(git status --porcelain 2> /dev/null) && [ -z "$changes" ] || return 1
  json=$(${RUN_GH:-gh} pr list --repo "$repo" --head "$branch" --state open \
    --json number,baseRefName,headRefName,headRefOid,isCrossRepository 2> /dev/null) || return 1
  pr=$(jq -r --arg head "$head" --arg branch "$branch" '
    [.[] | select(.headRefOid == $head and .headRefName == $branch and .baseRefName == "main" and .isCrossRepository == false)][0].number
    // empty' <<< "$json" 2> /dev/null) || return 1
  [[ $pr =~ ^[1-9][0-9]{0,8}$ ]] || return 1
  [ "$(pr_checks_state "$pr")" = pending ] || return 1
  git switch -q --detach origin/main > /dev/null 2>&1 || return 1
  echo "$pr"
}

# The model that the lead command names with `--model <name>` or `--model=<name>`, in
# lower case, or `-` when it names none. budget.sh counts Fable by this name.
lead_model() {
  local IFS=$' \t\n' words=() index=0 model=-
  read -ra words <<< "${!lead_var}"
  while [ "$index" -lt "${#words[@]}" ]; do
    case "${words[index]}" in
      --model) model=${words[index + 1]:--} index=$((index + 2)) ;;
      --model=*) model=${words[index]#--model=} index=$((index + 1)) ;;
      *) index=$((index + 1)) ;;
    esac
  done
  printf '%s\n' "$model" | env LC_ALL=C tr '[:upper:]' '[:lower:]'
}

# A Fable lead whose own pool is spent, while the Claude account still serves
# other models, goes on with Opus for the rest of this run (#800). The ended
# launch is not a lead that cannot start, and it records no claude cooldown;
# budget.sh records the Fable cooldown that later reservations read.
fable_fallback() {
  local model
  [ -f "$root/architecture/budget.sh" ] || return 1
  model=$(HARNESS_STATE="${HARNESS_STATE:-}" bash "$root/architecture/budget.sh" detect-model-limit claude .cache/step.log 2> /dev/null 7>&-) || return 1
  [ "$model" = fable ] || return 1
  lead_as_opus || return 1
  say "the Fable limit is reached; the lead goes on as: ${!lead_var}"
  note "the Fable limit is reached; the lead goes on with Opus" || true
}

# Rewrites a lead command that names Fable to `--model opus --effort high`, for
# the rest of this run. Fails, leaving the command as it was, for any other lead.
lead_as_opus() {
  local IFS=$' \t\n' words=() lead=() index=0 fable=0 lowered=''
  read -ra words <<< "${!lead_var}"
  while [ "$index" -lt "${#words[@]}" ]; do
    lowered=$(printf '%s' "${words[index]}" | env LC_ALL=C tr '[:upper:]' '[:lower:]')
    case "$lowered" in
      --model)
        lowered=$(printf '%s' "${words[index + 1]:-}" | env LC_ALL=C tr '[:upper:]' '[:lower:]')
        case "$lowered" in fable|claude-fable*) ;; *) return 1 ;; esac
        fable=1 lead+=(--model opus --effort high) index=$((index + 2)) ;;
      --model=fable|--model=claude-fable*) fable=1 lead+=(--model opus --effort high) index=$((index + 1)) ;;
      --model=*) return 1 ;;
      --effort) index=$((index + 2)) ;;
      --effort=*) index=$((index + 1)) ;;
      *) lead+=("${words[index]}") index=$((index + 1)) ;;
    esac
  done
  [ "$fable" = 1 ] || return 1
  printf -v "$lead_var" '%s' "${lead[*]}"
}

# Reserves the lead's budget slot under the model it names. A Fable lead that
# only the Fable sub-cap or Fable cooldown refuses goes on with Opus for the
# rest of this run and reserves again; any other refusal stands.
reserve_lead() { # provider, card
  local code=0 refusal
  HARNESS_STATE="${HARNESS_STATE:-}" bash "$root/architecture/budget.sh" reserve "$1" "lane:$lane:$2" "$(lead_model)" 2> .cache/budget.err 7>&- || code=$?
  refusal=$(tail -n 1 .cache/budget.err 2> /dev/null) || true
  if [ "$code" -eq 75 ] && [ "$1" = claude ] && [[ $refusal == 'budget: claude (fable) '* ]] && lead_as_opus; then
    say "${refusal#budget: }; the lead goes on as: ${!lead_var}"
    note "the Fable budget is spent; the lead goes on with Opus" || true
    code=0
    HARNESS_STATE="${HARNESS_STATE:-}" bash "$root/architecture/budget.sh" reserve "$1" "lane:$lane:$2" "$(lead_model)" 2> .cache/budget.err 7>&- || code=$?
  fi
  return "$code"
}

# Takes the time of one launch: the shortest of the session limit, the time left
# in the window and what the daily cap leaves. Opens its row in the ledger, also
# without a cap, so that a cap set later in the day counts it. Sets `allowed`, 0
# for no limit, and `bound`, what shortened it. Fails when no launch may start,
# also when a pin set in the meantime refuses the provider of this session.
grant_launch() { # session limit in seconds, 0 for none
  local answer code=0 granted most
  allowed=$1
  read_window
  if ! controls_pin_allows "$(lead_provider)"; then bound='the provider pin'; return 1; fi
  if [ -n "$window_left" ] && { [ "$1" = 0 ] || [ "$window_left" -lt "$1" ]; }; then
    bound='the time window'
    [ "$window_left" -gt "$min_s" ] || return 1
    allowed=$window_left
  fi
  [ "$controls_daily_s" -gt 0 ] || [ -f "$root/architecture/budget.sh" ] || return 0
  # A session without a limit is planned for a day.
  most=$allowed; [ "$most" -gt 0 ] || most=86400
  answer=$(runtime_call runtime-open "$lane" "$controls_daily_s" "$most" "$min_s" "$$") || code=$?
  if [ "$code" -eq 75 ]; then bound='the daily cap'; return 1; fi
  if [ "$code" -ne 0 ] || ! IFS=$'\t' read -r granted runtime_start <<< "$answer"; then
    answer="the runtime of this session could not be recorded: $(tail -n 1 .cache/budget.err 2> /dev/null)"
    [ "$controls_daily_s" = 0 ] || stop "$answer" 2
    say "$answer"
    return 0
  fi
  if [ "$controls_daily_s" -gt 0 ] && [ "$granted" != "$allowed" ]; then allowed=$granted bound='the daily cap'; fi
}

# One session of the lead on a card. Sets `result`, `seconds` and
# `session_outcome`: cut when the time window or the daily cap ended it or left
# no time to launch it again, or a new pin refused that launch, and held when one
# of them kept it from starting. A held
# session launched no lead and spent no budget slot; the caller selects again.
# The prompt is the next step of the card, unless a third argument gives another.
# A launch that ends at the Fable limit is started again with Opus inside the
# same session: one budget slot and one active-lane slot.
session() { # card line or a label, note for the lead, prompt
  local number=${1%%$'\t'*} started=$SECONDS cap=() provider quota_reason code pr
  local full=$((limit * unit)) allowed bound="" prompt lead_path lead_settings pin_guard
  local request=${3:-"Lead the next step of card $number in the $lane lane. Follow the automatic run in .agents/project.md.$2"}
  session_outcome="done"
  window_end_check
  acquire_active_lane
  window_end_check
  choose_lead
  provider=$(lead_provider)
  # Another lane can take the time between runtime_ready and here.
  if ! grant_launch "$full"; then
    release_active_lane
    session_outcome="held"
    return
  fi
  if [ "$provider" != custom ] && [ -f "$root/architecture/budget.sh" ]; then
    code=0
    reserve_lead "$provider" "$number" || code=$?
    if [ "$code" -ne 0 ]; then
      release_active_lane
      # A pin that came after the grant: the caller selects again, with another lead.
      if [ "$code" -eq 75 ] && grep -q ' refused: pinned to ' .cache/budget.err; then
        close_runtime
        session_outcome="held"
        return
      fi
      stop "$(tail -n 1 .cache/budget.err 2> /dev/null || echo "daily $provider budget or cooldown active")" "$([ "$code" -eq 75 ] && echo 0 || echo "$code")"
    fi
  fi
  say "session on ${1//$'\t'/ }"
  note "session on $number"
  while :; do
    prompt=$request
    if [ "$allowed" != "$full" ]; then
      prompt="$prompt This session has $((allowed / unit)) minutes; stop at a clean point."
    fi
    if command -v timeout > /dev/null; then cap=(timeout --signal=TERM "$allowed"); fi
    lead_path=$(controls_path) || stop "the provider pin could not be put in place" 2
    lead_settings=$root/architecture/lead-settings.json pin_guard=
    if [ "$controls_provider" != auto ]; then pin_guard=$root/architecture/owner/guard.sh; fi
    if [ "$controls_provider" = claude ]; then lead_settings=$root/architecture/pin-lead-settings.json; fi
    rm -f .cache/step
    started=$SECONDS
    case "$provider" in
      claude)
        # Print mode stops background tasks 10 minutes after the last turn, and
        # the card then parks with its change not committed. STEP_LIMIT bounds it.
        # The lead settings stop the Claude co-author trailer and PR line (#785).
        # shellcheck disable=SC2086
        PATH=$lead_path HARNESS_PIN_GUARD=$pin_guard CLAUDE_CODE_PRINT_BG_WAIT_CEILING_MS=0 \
          ${cap[@]+"${cap[@]}"} ${!lead_var} --settings "$lead_settings" -- "$prompt" < /dev/null > .cache/step.log 2>&1 7>&-
        code=$?
        cp .cache/step.log .cache/step 2> /dev/null || true
        ;;
      agy)
        # shellcheck disable=SC2086
        PATH=$lead_path HARNESS_PIN_GUARD=$pin_guard ${cap[@]+"${cap[@]}"} ${!lead_var} -p "$prompt" < /dev/null > .cache/step.log 2>&1 7>&-
        code=$?
        cp .cache/step.log .cache/step 2> /dev/null || true
        ;;
      *)
        # shellcheck disable=SC2086
        PATH=$lead_path ${cap[@]+"${cap[@]}"} ${!lead_var} -C . -o .cache/step "$prompt" < /dev/null > .cache/step.log 2>&1 7>&-
        code=$?
        ;;
    esac
    close_runtime
    result=$(tail -n 15 .cache/step 2> /dev/null | grep -E '^STEP (merged|planned|waiting|later|blocked|failed|reviewed|gate)' | tail -n 1)
    # A session cut by its limit keeps the limit's own handling.
    if [ -n "$result" ] || [ "$provider" != claude ] || [ "$code" -eq 124 ] || ! fable_fallback; then break; fi
    # The launch after a Fable limit gets the time that is left now, and its own row.
    if ! grant_launch "$full"; then session_outcome='cut' code=0 result=""; break; fi
  done
  release_active_lane
  post_merge_cleanup
  seconds=$((SECONDS - started))
  wrote=1
  if [ -z "$result" ]; then
    wrote=0
    if [ "$session_outcome" != cut ] && [ "$provider" != custom ] && [ -f "$root/architecture/budget.sh" ] &&
       quota_reason=$(HARNESS_STATE="${HARNESS_STATE:-}" bash "$root/architecture/budget.sh" detect-quota "$provider" .cache/step.log 2> /dev/null); then
      stop "$provider $quota_reason (cooldown recorded)" 2
    fi
    if [ "$code" -eq 124 ] && [[ $number =~ ^#[1-9][0-9]*$ ]] && pr=$(limit_pr "${number#\#}"); then
      wrote=1
      result="STEP later 10 the session reached its limit of $((allowed / unit)) minutes at the head of PR #$pr; the run watches the PR"
    elif [ "$session_outcome" = cut ] || { [ "$code" -eq 124 ] && [ "$allowed" != "$full" ]; }; then
      session_outcome='cut'
      result="STEP cut by $bound"
    elif [ "$code" -eq 124 ]; then result="STEP failed the session reached its limit of $limit minutes"
    else result="STEP failed the lead wrote no result line"; fi
  fi
  say "$result"
  note "$number $result"
}

# The gate belongs to the run, with no lead alive. Sets `gate_note`.
full_gate() {
  local request=${gate_requests[number]} commit changes started minutes code outcome progress saved=${gate_results[number]:-} cap=()
  local timing=.cache/gate.timing label="full gate for #$number" ended event timestamp waiting= held= wait_minutes
  commit=$(git rev-parse --verify HEAD 2> /dev/null)
  if [ -z "$request" ] || { [ "$commit" != "$request" ] && {
    ! git merge-base --is-ancestor "$request" "$commit" 2> /dev/null \
      || [ "$(git rev-parse "$commit^{tree}" 2> /dev/null)" != "$(git merge-tree --write-tree origin/main "$request" 2> /dev/null)" ]
  }; }; then
    gate_note=" The run did not run the full gate: HEAD changed after the request (${request:-unknown}) by more than a merge of main. Make sure that the step is checked out and committed, then end with STEP gate."
    gate_note="$gate_note ${saved#* }"
    return
  fi
  if [ -n "${gate_results[number]:-}" ]; then
    gate_note=" ${gate_results[number]#* }"
    if [[ ${gate_results[number]} != "$commit "* ]]; then
      gate_note="$gate_note Main came in after that gate: HEAD is now $commit, and the gate did not run for it. End with STEP gate."
    fi
    return
  fi
  if [ "$sync" = 1 ] && git rev-parse --verify origin/main > /dev/null 2>&1 \
    && ! git merge-base --is-ancestor origin/main HEAD 2> /dev/null; then
    gate_note=" The run did not run the full gate: main is not in the step. It does not merge cleanly, or files that are not tracked stopped the run from merging it. Integrate main, remove or commit those files, then end with STEP gate."
    return
  fi
  if ! changes=$(git status --porcelain --untracked-files=no 2> /dev/null 7>&-) || [ -n "$changes" ]; then
    gate_note=" The run did not run the full gate: the worktree holds tracked changes that are not committed. Commit the step, then end with STEP gate."
    return
  fi
  if command -v timeout > /dev/null; then cap=(timeout --signal=TERM "$((gate_limit * unit))"); fi
  release_active_lane
  echo "$label" > "$status"
  : > "$timing"
  started=$(now)
  # shellcheck disable=SC2086
  GATE_RUN_LABEL=$label GATE_RUN_STATUS=$status GATE_RUN_TIMING=$timing GATE_RUN_NOW=${RUN_NOW:-} \
    ${cap[@]+"${cap[@]}"} ${RUN_GATE:-bash architecture/gate.sh} > .cache/gate.log 2>&1
  code=$?
  ended=$(now)
  # An old gate, a cached pass, or a failure before the lock may report no time.
  while read -r event timestamp; do
    [[ $timestamp =~ ^(0|[1-9][0-9]{0,11})$ ]] || continue
    case "$event" in
      waiting) waiting=$timestamp ;;
      held) held=$timestamp ;;
    esac
  done < "$timing"
  minutes=$(((ended - ${held:-started} + unit - 1) / unit))
  [ "$minutes" -ge 1 ] || minutes=1
  if [ -n "$waiting" ]; then
    [ -n "$held" ] || minutes=0
    wait_minutes=$(((${held:-ended} - waiting) / unit))
    if [ "$wait_minutes" -ge 1 ]; then note "waited $wait_minutes minutes for the gate lock"; fi
  fi
  if [ "$code" -eq 0 ]; then
    land_head=$commit
    if [ -z "${last_passed_requests[number]:-}" ] \
      || ! progress=$(git rev-list --no-merges "${last_passed_requests[number]:-}..$request" --not origin/main 2> /dev/null) \
      || [ -n "$progress" ]; then
      waits=0
    fi
    last_passed_requests[number]=$request
    outcome="passed in $minutes minutes"
    gate_note=" The run ran the full gate on commit $commit: it passed."
  else
    if [ "$code" -eq 124 ]; then outcome="did not end in $gate_limit minutes"
    else outcome="failed in $minutes minutes"; fi
    gate_note=" The run ran the full gate on commit $commit: it failed. Read the end of .cache/gate.log first."
    [ "$code" -ne 124 ] || gate_note=" The run ran the full gate on commit $commit: it did not end in $gate_limit minutes. Read the end of .cache/gate.log first."
  fi
  gate_results[number]="$commit$gate_note"
  say "full gate for #$number $outcome"
  note "full gate for #$number $outcome"
}

# Keep stdout separate: a diagnostic must never become a pull request number.
land_call() {
  local call=$1 code detail cap=(); shift
  if command -v timeout > /dev/null; then cap=(timeout --signal=TERM --kill-after="${RUN_LAND_KILL:-10}" "${RUN_LAND_LIMIT:-300}"); fi
  ${cap[@]+"${cap[@]}"} "$@" > .cache/land.out 2> .cache/land.log
  code=$?
  if [ "$code" -ne 0 ]; then
    detail=$(tail -n 1 .cache/land.log)
    [ -n "$detail" ] || detail=$(tail -n 1 .cache/land.out)
    land_reason="$call failed ($detail)"
    case "$code" in 124 | 137) land_reason="$call reached its limit ($detail)" ;; esac
    return 1
  fi
}
merged_step() { down=0 done_steps=$((done_steps + 1)) last_result="" repeats=0 waits=0 disk_fails=0; if [ -n "${number:-}" ]; then unset 'checks_waits[number]' 'aside_prs[number]' 'cuts[number]'; fi; }
pr_number() { [[ "$1" =~ ^[1-9][0-9]*$ ]]; }
# Both distances allow only clean merges of main after the reviewed commit.
main_merges() {
  local commits commit parents first second tree last=$1
  [ "$1" = "$2" ] && return 0
  commits=$(git rev-list --first-parent --reverse "$1..$2" 2> /dev/null) || return 1
  [ -n "$commits" ] || return 1
  for commit in $commits; do
    parents=$(git show -s --format=%P "$commit" 2> /dev/null) || return 1
    set -- $parents
    [ "$#" -eq 2 ] || return 1
    first=$1 second=$2
    [ "$first" = "$last" ] || return 1
    git merge-base --is-ancestor "$second" origin/main 2> /dev/null || return 1
    tree=$(git merge-tree --write-tree "$first" "$second" 2> /dev/null) || return 1
    [ "$(git rev-parse "$commit^{tree}" 2> /dev/null)" = "$tree" ] || return 1
    last=$commit
  done
}
list_prs() {
  # shellcheck disable=SC2086
  land_call "the pull request list" ${RUN_GH:-gh} pr list -R "$repo" --head "$land_branch" --state open \
    --json number,baseRefName,headRefName,headRefOid,isCrossRepository,state,mergeCommit || return 1
  pr_list=$(cat .cache/land.out)
  land_reason="the pull request list has an invalid number or answer"
  jq -e 'type == "array" and all(.[]; (.number | type == "number") and (.number | tostring | test("^[1-9][0-9]*$")))' <<< "$pr_list" > /dev/null 2>&1
}
read_pr() {
  # shellcheck disable=SC2086
  land_call "the pull request state read" ${RUN_GH:-gh} pr view "$land_pr" -R "$repo" \
    --json number,baseRefName,headRefName,headRefOid,isCrossRepository,state,mergeCommit || return 1
  pr_json=$(cat .cache/land.out)
  land_reason="the pull request state read has an invalid number or answer"
  jq -e --arg pr "$land_pr" '(.number | type == "number") and (.number | tostring) == $pr' <<< "$pr_json" > /dev/null 2>&1
}
pr_target() {
  land_reason="pull request $land_pr does not have base main, this branch, this repository and the gated head"
  jq -e --arg branch "$land_branch" \
    '.baseRefName == "main" and .headRefName == $branch and .isCrossRepository == false
     and (.headRefOid | test("^[0-9a-f]{40}$"))' <<< "$pr_json" > /dev/null 2>&1
}
pr_head() { jq -e --arg head "$land_head" '.headRefOid == $head' <<< "$pr_json" > /dev/null 2>&1; }
pr_identity() { pr_target && pr_head; }
pr_open() {
  jq -e '.state == "OPEN"' <<< "$pr_json" > /dev/null 2>&1 && return 0
  land_reason="pull request $land_pr is not OPEN"
  return 1
}
confirm_listed_head() {
  local delay
  pr_target && pr_open || return 1
  # The saved reads in #1159 had caught up within seconds and by the next minute.
  for delay in 0 7 55; do
    pr_head && return 0
    if [ "$delay" -gt 0 ]; then sleep "$delay" || return 1; fi
    read_pr && pr_target && pr_open || return 1
  done
  pr_head
}
confirm_merge() {
  local merge_commit
  read_pr && pr_identity || return 1
  land_reason="pull request $land_pr has no confirmed merge commit in origin/main"
  [ "$(jq -r .state <<< "$pr_json")" = MERGED ] || return 1
  merge_commit=$(jq -r '.mergeCommit.oid // empty' <<< "$pr_json")
  # shellcheck disable=SC2086
  [[ "$merge_commit" =~ ^[0-9a-f]{40}$ ]] && land_call "the merged main fetch" ${RUN_PUSH:-git} fetch -q origin main \
    && git merge-base --is-ancestor "$merge_commit" origin/main 2> /dev/null
}
fresh_main() {
  # shellcheck disable=SC2086
  if ! land_call "the main fetch" ${RUN_PUSH:-git} fetch -q origin main; then
    land_reason="main could not be read after the gate; end with STEP gate. $land_reason"; return 1
  elif ! git merge-base --is-ancestor origin/main HEAD 2> /dev/null; then
    unset 'gate_results[number]'
    note "main advanced during the gate for #$number; the gate runs again"
    gate_wait 'main advanced during the gate'; gate_again=1; return 1
  fi
}
land_sequence() {
  local count issue=""
  # shellcheck disable=SC2086
  land_call "the push" ${RUN_PUSH:-git} push -q origin "HEAD:refs/heads/$land_branch" || return 1
  list_prs || return 1
  count=$(jq length <<< "$pr_list")
  if [ "$count" -gt 1 ]; then land_reason="several open pull requests of this branch: $(jq -r 'map(.number | tostring) | join(", ")' <<< "$pr_list")"; return 1; fi
  pr_json=$(jq '.[0] // null' <<< "$pr_list"); land_pr=$(jq -r '.number // empty' <<< "$pr_json")
  if [ -z "$land_pr" ]; then
    # shellcheck disable=SC2086
    land_call "the pull request create" ${RUN_GH:-gh} pr create -R "$repo" --base main --head "$land_branch" --title "$title" --body-file .cache/land-body.md || return 1
    land_pr=$(cat .cache/land.out); land_pr=${land_pr#https://github.com/$repo/pull/}
    if ! pr_number "$land_pr"; then land_reason="the pull request create returned an invalid number"; return 1; fi
  else
    confirm_listed_head || return 1
    # shellcheck disable=SC2086
    land_call "the pull request edit" ${RUN_GH:-gh} pr edit "$land_pr" -R "$repo" --title "$title" --body-file .cache/land-body.md || return 1
  fi
  read_pr && pr_identity && pr_open || return 1
  if [ "$(git rev-parse HEAD)" != "$land_head" ] || [ "$(git branch --show-current)" != "$land_branch" ]; then land_reason="the head or branch changed after the gate"; return 1; fi
  fresh_main || return 2
  # shellcheck disable=SC2086
  land_call "the pull request merge" ${RUN_GH:-gh} pr merge "$land_pr" -R "$repo" --squash --match-head-commit "$land_head" || issue=$land_reason
  confirm_merge && return 0
  [ -z "$issue" ] || land_reason=$issue
  return 1
}
gate_wait() {
  down=0 waits=$((waits + 1))
  if [ "$waits" -gt 6 ]; then park "$card" "waited six times: $1"
  else slept=1; fi
}
# Only a fresh gate pass starts a landing; a failed act is left for the lead.
land_step() {
  local reviewed title body land_branch land_pr="" pr_json pr_list changes code attributed
  land_reason=""
  land_branch=$(git branch --show-current 2> /dev/null) || land_branch=""
  if [ ! -f .cache/pr.md ]; then land_reason=".cache/pr.md is missing"
  else
    reviewed=$(sed -n '1p' .cache/pr.md); title=$(sed -n '2p' .cache/pr.md); body=$(sed -n '4,$p' .cache/pr.md)
    attributed=0; bash "$root/architecture/attribution.sh" <<< "$body" > /dev/null 2>&1 7>&- || attributed=$?
    if ! [[ "$reviewed" =~ ^Reviewed-head:\ ([0-9a-f]{40})$ ]] || ! main_merges "${BASH_REMATCH[1]:-}" "${gate_requests[number]}"; then land_reason=".cache/pr.md does not name a reviewed ancestor with only clean merges of main"
    elif ! [[ "$title" =~ [^[:space:]] ]]; then land_reason=".cache/pr.md has no title"
    elif [ -n "$(sed -n '3p' .cache/pr.md)" ]; then land_reason=".cache/pr.md needs an empty third line"
    elif ! [[ "$body" =~ [^[:space:]] ]]; then land_reason=".cache/pr.md has no text"
    elif [ "$attributed" = 1 ]; then land_reason=".cache/pr.md carries a Claude attribution line"
    elif [ "$attributed" != 0 ]; then land_reason="architecture/attribution.sh could not read .cache/pr.md (exit $attributed)"
    elif [ -z "$land_branch" ]; then land_reason="the branch has no readable name"
    elif [ "$land_branch" = main ]; then land_reason="the branch is main"
    elif [ "$land_branch" != "${gate_branches[number]:-}" ]; then land_reason="the branch changed after the request"
    elif ! main_merges "${gate_requests[number]}" "$land_head"; then land_reason="commits follow the reviewed head"
    elif [ "$(git rev-parse HEAD)" != "$land_head" ] || ! changes=$(git status --porcelain --untracked-files=no 2> /dev/null) || [ -n "$changes" ]; then land_reason="the head or worktree changed after the gate"
    else { sed -n '4,$p' .cache/pr.md && printf '\nFull gate: passed on %s in the automatic run.\n' "$land_head"; } > .cache/land-body.md || land_reason="the text of the pull request could not be written"
    fi
  fi
  if [ -z "$land_reason" ]; then
    fresh_main
    [ "$gate_again" = 0 ] || return 1
  fi
  if [ -z "$land_reason" ]; then
    if land_sequence; then
      merged_notes[number]=" The run merged this step as pull request $land_pr after the full gate passed on $land_head. Tick the step and go on."
      unset 'gate_requests[number]' 'gate_branches[number]' 'gate_results[number]'
      say "#$number STEP merged $land_pr (the run)"; note "#$number STEP merged $land_pr (the run)"
      merged_step; rm -f .cache/pr.md; return 0
    else code=$?; fi
    [ "$gate_again" = 0 ] || return 1
    if [ "$code" = 2 ]; then gate_note="$gate_note The run did not merge: $land_reason."
    else gate_note="$gate_note The landing by the run started; $land_reason. The state on GitHub is not known from that call: read the branch and the pull request before any act."; fi
  else gate_note="$gate_note The run did not merge: $land_reason."; fi
  gate_results[number]="$land_head$gate_note"
  return 1
}
# The lead ended at once without a result: a usage limit, a login or the
# network. The run tries again and stops after RUN_RETRIES such tries in a row.
lead_down() {
  down=$((down + 1))
  if [ "$down" -ge "$retries" ]; then
    say "last lines of the lead:"; tail -n 5 .cache/step.log 2> /dev/null
    stop "the lead could not start $retries times in a row" 2
  fi
  say "the lead ended within $seconds seconds; next try in $retry_wait seconds"; window_sleep "$retry_wait"
}

# A set-aside polling pass also follows main, without starting a lead.
sync_main() {
  if [ "$sync" = 1 ]; then
    local cap=()
    if [ "$turn_held" = 1 ]; then cap=(timeout --signal=TERM --kill-after="${RUN_LAND_KILL:-10}" "$turn_fetch"); fi
    ${cap[@]+"${cap[@]}"} git fetch -q origin main || say "main could not be fetched"
    if [ -z "$(git status --porcelain)" ] && ! git merge-base --is-ancestor origin/main HEAD 2> /dev/null; then
      git merge -q --no-edit origin/main || { git merge --abort; say "main does not merge cleanly; the lead integrates it"; }
    fi
  fi

  # A merged supervisor must take over before a lead reads main's instructions,
  # but never one that ignores a control which this one follows.
  if [ "$once" != --once ] && [ -f architecture/run.sh ]; then
    checksum=$(cksum < architecture/run.sh)
    # shellcheck disable=SC2086 # One word for each control.
    if { [ "$checksum" != "$supervisor_sum" ] || [ "$supervisor_path" != "$(pwd -P)/architecture/run.sh" ]; } \
      && git diff --quiet origin/main -- architecture/run.sh architecture/controls.sh 2> /dev/null \
      && controls_read_by architecture/run.sh $controls_keys; then
      if bash -n architecture/run.sh 2> /dev/null && bash -n architecture/controls.sh 2> /dev/null; then
        # github_down and full are 0 here after their successful checks.
        # Configuration and script identity are rebuilt; pass values are
        # recomputed, pending gates follow their cards, and weekly review
        # state stays in .cache/design-review.
        if declare -p parked parked_lines parked_behind parked_text done_steps max_steps aside_ends aside_runs aside_prs checks_waits cuts saved_counts last last_result repeats waits disk_fails slept down rejected_sums gate_requests gate_results last_passed_requests gate_branches merged_notes daily_noted \
          > .cache/run.state; then
          say "started again with the supervisor of main"
          note "started again with the supervisor of main"
          # A compatible restart releases the turn but keeps its place in
          # the queue. An older supervisor would leave that entry in place.
          if [ -n "$turn_waiter" ] && grep -q '^# RUN_TURN_RESUME ' architecture/run.sh && rm -f "$turn_waiter/held"; then
            release_turn_lock
          else
            release_turn
          fi
          release_active_lane
          RUN_TURN_RESUME=$turn_waiter RUN_TURN_REPORTED=$turn_pass_reported \
            RUN_STATE=.cache/run.state exec bash architecture/run.sh "$lane"
        fi
        say "the run state could not be saved; the run keeps its supervisor"
      else
        case "$rejected_sums" in
          *"|$checksum|"*) ;;
          *)
            message="the supervisor of main does not parse; the run keeps its supervisor"
            say "$message"; note "$message"; notify "$message"
            rejected_sums="$rejected_sums$checksum|" ;;
        esac
      fi
    fi
  fi
}

down=0 github_down=0 full=0 last="" last_result="" repeats=0 waits=0 disk_fails=0 slept=0
waiting=0
# A result is its commit followed by the note. Only the last request that passed
# survives a lead's result line; an empty request still needs a refusal.
gate_requests=() gate_results=() last_passed_requests=() gate_branches=() merged_notes=()
cuts=()
# Read at top level: declare inside a function would restore local variables.
# Missing variables keep their defaults; extra variables from a later version
# are harmless. Only the exec hands state to the next run.
if [ -n "${RUN_STATE:-}" ]; then
  resumed=${RUN_TURN_RESUME:-}
  if [[ $resumed == "$turn_queue"/[0-9]*."$$".* && ${resumed#"$turn_queue"/} != */* && -d $resumed ]]; then
    turn_waiter=$resumed
    if [ "${RUN_TURN_REPORTED:-}" = "$resumed" ]; then turn_pass_reported=$resumed; fi
  fi
  if bash -n "$RUN_STATE" 2> /dev/null; then
    . "$RUN_STATE"
    # Legacy text cannot distinguish an unboarded blocker from one already done,
    # or a blocked marker in the reason from one quoted in the title.
    for number in ${parked//,/ }; do
      [ "${parked_behind[number]+set}" != set ] || continue
      if [[ ${parked_text[number]:-} =~ :[[:space:]]$blocker_pattern ]] && [ "${BASH_REMATCH[1]}" != "$number" ]; then
        parked_behind[number]=${BASH_REMATCH[1]}
      fi
    done
  else
    leave_turn_queue
    say "saved run state could not be read; starting with empty state"
  fi
  rm -f "$RUN_STATE"
  unset RUN_STATE
else
  rm -f .cache/run.state
fi
unset RUN_TURN_RESUME RUN_TURN_REPORTED
# Import the single set-aside card saved by supervisors before aside_ends.
if [ -n "${aside:-}" ]; then aside_ends[aside]=${aside_until:-0}; fi
unset aside aside_until
# An older state can name a turn; no turn survives a restart.
turn_held=0
while true; do
  window_end_check
  checks_read=0
  for number in "${!aside_ends[@]}"; do
    if [ "$slept" = 0 ] && ! open_change 7>&-; then aside_over "$number" 7>&-; fi
  done
  card=""
  if ! select_card 7>&-; then
    release_active_lane
    leave_turn_queue
    github_down=$((github_down + 1))
    [ "$github_down" -lt "$retries" ] || stop "GitHub could not be read $retries times in a row" 2
    say "GitHub could not be read; next try in $retry_wait seconds"; window_sleep "$retry_wait"; continue
  fi
  github_down=0
  # Once in a calendar week the lane gets its design review before the next
  # card, also when no card is ready. The file holds the week and the tries,
  # or "done". A review that does not end with "STEP reviewed" is tried once
  # more that week, after the next session on a card: a judge that did not
  # answer needs time, not a second try at once. The word "pause" in the file
  # holds that wait, also over a restart of the run.
  due=0
  if [ "$review" = 1 ]; then
    week=${RUN_WEEK:-$(date +%G-%V)}
    state_week="" tries="" pause=""
    [ ! -f .cache/design-review ] || read -r state_week tries pause < .cache/design-review || true
    [ "$state_week" = "$week" ] || { tries=0 pause=""; }
    [ "$tries" = done ] || [[ "$tries" =~ ^[0-9]+$ ]] || tries=0
    if [ "$tries" != done ] && [ "$tries" -lt 2 ] && [ "$pause" != pause ]; then due=1; fi
    # A review that waits for the next day must not hold back the requested gate
    # of a card. Without a card the lane pauses for its review and does not end.
    if [ "$due" = 1 ] && [ -n "$card" ]; then read_cap; [ "$cap_state" != reached ] || due=0; fi
  fi
  if [ -z "$card" ] && [ "$due" = 0 ]; then
    release_active_lane
    leave_turn_queue
    if [ "$once" != --once ] && { [ "${#aside_ends[@]}" -gt 0 ] \
      || [ "$for_joel" -gt 0 ]; }; then sync_main; fi
    next_end="" expired=0 checks_count=0
    for number in "${!aside_ends[@]}"; do
      if aside_over "$number"; then
        expired=1
      else
        if [ "${aside_runs[number]+set}" = set ]; then checks_count=$((checks_count + 1)); fi
        if [ -z "$next_end" ] || [ "${aside_ends[number]}" -lt "$next_end" ]; then next_end=${aside_ends[number]}; fi
      fi
    done
    [ "$expired" = 0 ] || continue
    if [ "${#aside_ends[@]}" -gt 0 ]; then
      remaining=$((next_end - $(now)))
      [ "$remaining" -gt 0 ] || continue
      [ "$remaining" -le "$retry_wait" ] || remaining=$retry_wait
      # Checks waits poll at most every ten minutes, even with a longer retry setting.
      if [ "$checks_count" -gt 0 ] && [ "$remaining" -gt 600 ]; then remaining=600; fi
      message="${#aside_ends[@]} cards set aside; next end at $next_end"
      if [ "$checks_count" -gt 0 ]; then message="$message; $checks_count of them until the next Checks run"; fi
      echo "$message" > "$status"
      window_sleep "$remaining"; continue
    fi
    if [ "$once" != --once ] && { [ "$for_joel" -gt 0 ]; }; then
      parked_count=0
      for number in ${parked//,/ }; do parked_count=$((parked_count + 1)); done
      message="waiting: no ready card; for Joel $for_joel, parked in this run $parked_count"
      if [ "$waiting" = 0 ]; then
        say "$message"; note "$message"; notify "$message"
        waiting=1
      fi
      echo "$message" > "$status"
      window_sleep "$retry_wait"; continue
    fi
    summary
    if [ -n "$parked" ]; then
      note "ended: no other card is ready"; notify "ended: no other card is ready"; say "no other card is ready in $lane"; exit 1
    fi
    note "ended: no ready card"; notify "ended: no ready card"; say "no ready card in $lane"; exit 0
  fi
  if [ -n "$card" ] && [ "$card" != "$last" ]; then
    if [ -n "$last" ]; then
      number=${last%%$'\t'*}; number=${number#\#}
      saved_counts[number]="$waits $repeats $disk_fails $last_result"
    fi
    last=$card
    number=${card%%$'\t'*}; number=${number#\#}
    read -r waits repeats disk_fails last_result <<< "${saved_counts[$number]:-0 0 0}"
  fi

  if [ "$(free_gib)" -lt "$free" ]; then
    release_active_lane
    leave_turn_queue
    say "less than $free GiB free; making space"
    if [ -n "${RUN_CLEAN:-}" ]; then $RUN_CLEAN --own-target "$free" || true
    else bash "$root/architecture/space.sh" --own-target "$free" || true; fi
    if [ "$(free_gib)" -lt "$free" ]; then
      # The run does not stop here: a wait costs no session. It tells Joel at
      # the first wait and then at every sixth, which is once an hour.
      full=$((full + 1))
      [ $(((full - 1) % 6)) -ne 0 ] || notify "waiting for disk space: $(free_gib) GiB free, $free needed"
      echo "waiting for disk space: $(free_gib) GiB free, $free needed" > "$status"
      say "waiting for disk space; next try in $retry_wait seconds"; window_sleep "$retry_wait"; continue
    fi
  fi
  full=0
  if [ "$due" = 0 ]; then checks_failed 7>&-; fi
  number=${card%%$'\t'*}; number=${number#\#}
  if [ -n "$turn_enabled" ] && [ "$once" != --once ] && [ "$due" = 0 ] \
    && [ "${gate_requests[number]+set}" = set ] && [ -z "${gate_results[number]:-}" ]; then
    take_card_turn "$number"
  else
    leave_turn_queue
  fi
  sync_main 7>&-

  waiting=0
  if [ "$due" = 1 ]; then
    runtime_ready || continue
    slot_ready || continue
    session "the weekly design review" "" \
      "Run the weekly design review of the $lane lane for week $week. Follow the weekly review in .agents/skills/design-review/SKILL.md."
    [ "$session_outcome" != held ] || continue
    # The window or the cap ended the review, so it is no try of this week.
    if [ "$session_outcome" = cut ]; then
      [ "$once" != --once ] || { summary; exit 0; }
      continue
    fi
    if [[ "$result" == "STEP reviewed"* ]]; then down=0; echo "$week done" > .cache/design-review
    elif [ "$wrote" = 0 ] && [ "$seconds" -lt "$quick" ]; then lead_down # no try of the review
    else
      down=0
      echo "$week $((tries + 1)) pause" > .cache/design-review
      [ "$tries" -lt 1 ] || notify "the weekly design review failed twice (${result#STEP }); it is left for this week"
    fi
    [ "$once" != --once ] || { summary; exit 0; }
    continue
  fi

  number=${card%%$'\t'*}; number=${number#\#}
  slept=0
  gate_note=""
  land_head="" gate_again=0
  if [ "$once" != --once ] && [ "${gate_requests[number]+set}" = set ]; then window_end_check; full_gate; fi
  if [ -n "$land_head" ] && land_step; then
    release_turn
    post_merge_cleanup
    check_batch_limit
    continue
  fi
  release_turn
  [ "$gate_again" = 0 ] || continue
  runtime_ready || continue
  slot_ready || continue
  if [ "${card%%$'\t'*}" != "#$first" ]; then
    say "taking #$owner with its open change before first ready card #$first"
  fi
  session "$card" "${red:+ The last Checks run of main failed: run $red.}$gate_note${merged_notes[number]:-}"
  [ "$session_outcome" != held ] || continue
  # The window or the cap ended the session, so it counts as no wait and no failure of the card.
  if [ "$session_outcome" = cut ]; then
    cuts[number]=$((${cuts[number]:-0} + 1))
    [ "${cuts[number]}" -lt 6 ] || park "$card" "the time window or the daily cap cut six sessions"
    [ "$once" != --once ] || { summary; exit 0; }
    continue
  fi
  request_commit=$(git rev-parse HEAD 2> /dev/null) || request_commit=""
  request_branch=$(git branch --show-current 2> /dev/null) || request_branch=""
  if [ "$wrote" = 1 ]; then
    unset 'gate_requests[number]' 'gate_branches[number]' 'gate_results[number]' 'merged_notes[number]'
  fi
  # A session on a card ends the pause of a failed design review.
  if [ -f .cache/design-review ] && read -r state_week tries pause < .cache/design-review && [ "$pause" = pause ]; then
    echo "$state_week $tries" > .cache/design-review
  fi
  case "$result" in
    "STEP merged"*)
      merged_step
      post_merge_cleanup ;;
    "STEP planned"*)
      down=0
      if [ "$last_result" = planned ]; then park "$card" "planned twice without a step"
      else done_steps=$((done_steps + 1)); last_result=planned; fi ;;
    # Nothing in this run answers a review that the pin refuses.
    "STEP "*"refused by provider pin"*)
      down=0; park "$card" "${result#STEP }" ;;
    "STEP gate"*)
      if [ "$once" = --once ]; then
        say "with --once the run runs no gate; run just gate"
      else
        gate_requests[number]=$request_commit
        gate_branches[number]=$request_branch
        gate_wait "${result#STEP }"
      fi ;;
    "STEP waiting"* | "STEP later"*)
      down=0
      read -r _ wait_action kind rest <<< "$result"
      wait_limit=120
      set_aside=0
      if [[ "$wait_action" == later* || "$kind" =~ ^[0-9]+$ ]]; then
        change_owner=$(choice "") || change_owner=0
        change_owner=${change_owner%%$'\t'*}
        if ! open_change || { [ "$change_owner" != 0 ] && [ "$change_owner" != "$number" ]; }; then
          set_aside=1
          if [[ "$wait_action" == later* ]]; then wait_limit=720; fi
        fi
      fi
      # Reuse this pass's read: a Checks run ending during the session returns the card next pass.
      if [ "$set_aside" = 1 ] && [ "$kind" = checks ] && checks_run; then
        checks_waits[number]=$((${checks_waits[number]:-0} + 1))
        if [ "$max_checks_waits" -gt 0 ] && [ "${checks_waits[number]}" -gt "$max_checks_waits" ]; then
          park "$card" "waited $max_checks_waits times for a Checks run without reproduction: $rest"
        else
          aside_ends[number]=$(($(now) + checks_limit * unit))
          aside_runs[number]=${checks_latest%%$'\t'*}
          say "set aside #$number until the next Checks run: $rest"
          note "set aside #$number until the next Checks run: $rest"
        fi
      else
        if [ "$set_aside" = 1 ] && [ "$kind" = checks ]; then
          say "the Checks runs could not be read; using STEP later 120 $rest"
          kind=120
          result="STEP later 120 $rest"
        fi
        waits=$((waits + 1))
        [[ "$kind" =~ ^[0-9]+$ ]] || kind=30
        [ "${#kind}" -le 4 ] || kind=$wait_limit
        kind=$((10#$kind))
        [ "$kind" -le "$wait_limit" ] || kind=$wait_limit
        if [ "$waits" -gt 6 ]; then park "$card" "waited six times: ${result#STEP * }"
        elif [ "$set_aside" = 1 ]; then
          aside_ends[number]=$(($(now) + kind * unit))
          if [[ "$rest" =~ PR[[:space:]]+#([0-9]+) ]]; then
            aside_prs[number]=${BASH_REMATCH[1]}
          fi
          say "set aside #$number for $kind minutes: $rest"
          note "set aside #$number for $kind minutes: $rest"
        else
          say "waiting $kind minutes: $rest"
          # A sleep holds expired set-aside cards back for the next selection;
          # a ready owner of the open change still comes first.
          slept=1
          window_sleep "$((kind * unit))"
        fi
      fi ;;
    "STEP blocked"*)
      down=0; park "$card" "${result#STEP }" ;;
    *)
      if [ "$(free_gib)" -lt "$full_at" ] \
        || grep -qE "^gate: not enough free disk space|No space left on device( \(os error 28\))?\$" .cache/step.log 2> /dev/null; then
        # The disk ran out during the session: that is not the card's failure,
        # and it is not a lead that cannot start.
        down=0 disk_fails=$((disk_fails + 1))
        say "the disk filled during the session; this failure does not count against the card"
        [ "$disk_fails" -lt 3 ] || park "$card" "the disk filled during three sessions: ${result#STEP }"
      elif [ "$wrote" = 0 ] && [ "$seconds" -lt "$quick" ]; then lead_down
      else
        down=0 repeats=$((repeats + 1))
        [ "$repeats" -lt 2 ] || park "$card" "${result#STEP }"
      fi ;;
  esac
  [ "$once" != --once ] || { summary; exit 0; }
  check_batch_limit
done
