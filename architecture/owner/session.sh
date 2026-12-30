#!/usr/bin/env bash
# Usage: session.sh talk [runner arguments ...], session.sh check,
#        session.sh loop start [--keep-window]|status|stop, session.sh --where
# Run one harness owner at a time. Writes owner.lock, owner.history,
# owner-checks/*.{log,report,starts}, and the loop's PID, next check time and log in the state
# folder. Stop the loop and end any talk before removing the saved records.
# The loop ends at the deadline of the time window (controls.sh), and no check
# runs past it. A start of the loop or a check by a person clears one that is over.
# A check starts only the provider that the runs are pinned to (--provider), and
# measures without a model when that one cannot run. A talk is not pinned.
set -euo pipefail
unset CDPATH
architecture=$(cd -- "$(dirname -- "$0")/.." && pwd -P)
# shellcheck source=architecture/start-common.sh
. "$architecture/start-common.sh"

script=$architecture/owner/session.sh
settings=$harness_main/architecture/owner/settings.json
agy_settings=$harness_main/architecture/owner/agy-settings.json
owner_cli=${HARNESS_OWNER_CLI:-on-change}
owner_model=${HARNESS_OWNER_MODEL:-gemini-4-neon-high}
lock=$harness_state/owner.lock
history=$harness_state/owner.history
logs=$harness_state/owner-checks
loop_file=$harness_state/owner-loop.pid
next_file=$harness_state/owner-loop.next
reservation=$harness_state/owner-agy.last
fingerprint_file=$harness_state/owner-check.fingerprint
child='' child_signal=KILL watch='' timeout_note='' active_log='' check_started=''
claim_dir=$harness_state/owner.claim
held_signal=''
candidate='' claim_token='' claimed=0

clear_lock() {
  mv -- "$lock" "$candidate/old-owner.lock"
}

# Atomically move a nonempty directory into place. A competing move cannot
# replace it. Removing a stale claim's unique marker never removes a new one.
claim_control() {
  local marker pid started identity
  started=$(process_started "$$") && [ -n "$started" ] || return 1
  printf -v identity '%q' "$started"
  candidate=$(mktemp -d "$harness_state/.claim.XXXXXX") || return 1
  claim_token=$$.${candidate##*.}.$identity
  mkdir -p -- "$candidate/owner.claim/$claim_token" || return 1
  until mv -f -- "$candidate/owner.claim" "$harness_state/" 2>/dev/null; do
    if [ ! -d "$claim_dir" ]; then
      # The holder can release between the failed move and this check.
      mv -f -- "$candidate/owner.claim" "$harness_state/" 2>/dev/null && break
      [ -d "$claim_dir" ] || return 1
    fi
    for marker in "$claim_dir"/*; do
      [ -d "$marker" ] || continue
      identity=${marker##*/}
      pid=${identity%%.*}
      if ! process_alive "$pid" || ! started=$(process_started "$pid") ||
          [ "$(printf '%q' "$started")" != "${identity#*.*.}" ]; then
        rmdir -- "$marker" 2>/dev/null || true
      fi
    done
    sleep 0.05
  done
}

release_control() {
  if [ -n "$claim_token" ]; then
    rmdir -- "$claim_dir/$claim_token" "$claim_dir" 2>/dev/null || true
    claim_token=''
  fi
  if [ -n "$candidate" ]; then
    rm -rf -- "$candidate"
    candidate=''
  fi
}

# Serialize changes to the holder record and release this short claim before
# starting the runner. The record stays in place while the session runs.
claim_once() {
  local started record
  claim_control || return 1
  if ! owner_holder; then
    if [ -d "$lock" ]; then clear_lock || return 1; fi
    started=$(process_started "$$") && [ -n "$started" ] || return 1
    record=$candidate/owner.lock
    mkdir -- "$record" || return 1
    printf '%s\n' "$$" > "$record/pid" && printf '%s\n' "$kind" > "$record/kind" &&
      printf '%s\n' "$started" > "$record/started" &&
      mv -f -- "$record" "$harness_state/" || return 1
    claimed=1
    holder_pid=
  fi
  release_control
}

# A check stage leads its own group. A talk runner, or the sleep of a waiting
# talk, shares the group of the session, so signal its tree. If a check stage's
# group signal misses (e.g. not yet in its group, #720 / #790), fall back to
# signalling its tree directly.
signal_child() { # signal
  if [ -n "$active_log" ]; then
    if ! kill -s "$1" -- "-$child" 2>/dev/null && process_alive "$child"; then
      if [ "$1" = KILL ]; then kill -STOP "$child" 2>/dev/null || true; fi
      kill_tree "$child" "$1"
    fi
  else
    kill_tree "$child" "$1"
  fi
}

# Descendants of a pid, deepest first, each followed by the members of the
# group it leads: a check tool runs in a group of its own, and its members
# outlive it once reparented.
tree_pids() { # pid
  local child list
  list=$(pgrep -P "$1" 2>/dev/null) || true
  while IFS= read -r child; do
    [ -n "$child" ] || continue
    tree_pids "$child"
    printf '%s\n' "$child"
    pgrep -g "$child" 2>/dev/null || true
  done <<< "$list"
}

# Remember each process of the tree of the child once, with its start time.
record_descendants() {
  local pid started list
  list=$(tree_pids "$child") || true
  while IFS= read -r pid; do
    [ -n "$pid" ] || continue
    case $'\n'$descendants in *$'\n'"$pid|"*) continue ;; esac
    started=$(process_started "$pid") && [ -n "$started" ] || continue
    descendants+="$pid|$started"$'\n'
  done <<< "$list"
}

# KILL a child that outlives its first signal by 100 polls. loop_stop gives
# the loop, which waits for its check, 200 of them. Once the child has ended,
# KILL what still runs of its tree: the descendants seen while it ended,
# matched by start time, with their own later children, and the group of a
# check stage, which survives its leader (#716).
end_child() {
  local attempt first=TERM descendants='' entry pid started
  if [ -n "$active_log" ]; then first=$child_signal; fi
  record_descendants
  signal_child "$first"
  for ((attempt = 0; attempt < 100; attempt++)); do
    process_alive "$child" || break
    # Every 200 ms: each record costs a pgrep per descendant.
    if (((attempt + 1) % 4 == 0)); then record_descendants; fi
    sleep 0.05
  done
  if process_alive "$child"; then
    record_descendants
    signal_child KILL
  fi
  # Before the wait, which frees the pid that names the group.
  if [ -n "$active_log" ]; then
    if ! kill -s KILL -- "-$child" 2>/dev/null && process_alive "$child"; then
      kill -STOP "$child" 2>/dev/null || true
      kill_tree "$child" KILL
    fi
  fi
  wait "$child" 2>/dev/null || true
  while IFS= read -r entry; do
    [ -n "$entry" ] || continue
    pid=${entry%%|*}
    started=$(process_started "$pid") && [ -n "$started" ] &&
      [ "$started" = "${entry#*|}" ] && kill_tree "$pid" KILL || true
  done <<< "$descendants"
  return 0
}

# Run the watchdog as a fresh process with stdin/stdout redirected to /dev/null
# (keeping stderr on $starts) so it never inherits session.sh's EXIT trap or
# job table, never holds a caller's command-substitution pipe, and retries ALRM
# in case a single signal races with wait (#790).
start_watch() { # seconds
  "$BASH" -c '
    sleep "$1" || exit 1
    : > "$2"
    for _ in 1 2 3 4 5 6 7 8 9 10; do
      kill -ALRM "$3" 2>/dev/null || exit 0
      sleep 0.2 || exit 0
    done
  ' watch "$1" "$timeout_note" "$$" </dev/null >/dev/null &
  watch=$!
}

# A group KILL fails while the watchdog is not yet in its group (#720); end
# its tree instead, or the wait lasts until its deadline. Stopping it first
# keeps it from forking a sleep while its children are listed.
end_watch() {
  if ! kill -KILL -- "-$watch" 2>/dev/null && process_alive "$watch"; then
    kill -STOP "$watch" 2>/dev/null || true
    kill_tree "$watch" KILL
  fi
  wait "$watch" 2>/dev/null || true
  watch=''
}

end_session() {
  local code=$? outcome
  outcome="failed $code"
  trap '' HUP INT TERM ALRM
  if [ -n "$timeout_note" ] && [ -f "$timeout_note" ]; then outcome=timeout; fi
  if [ -n "$watch" ]; then
    end_watch
  fi
  if [ -n "$child" ]; then end_child; fi
  if [ -n "$active_log" ]; then record_check "$outcome" "$code" || true; fi
  if [ -n "$timeout_note" ]; then rm -f -- "$timeout_note" || true; fi
  if [ "$claimed" = 1 ]; then
    # Serialize release with the readers that can replace a stale record.
    if [ -z "$claim_token" ]; then claim_control || return 1; fi
    clear_lock || true
  fi
  release_control
}

write_history() {
  local result=$1 minutes=$2 line=$3
  line=${line//$'\t'/ }
  printf '%s\tcheck\t%s\t%s\t%s\n' "$(date '+%Y-%m-%d %H:%M:%S')" \
    "$result" "$minutes" "${line:0:200}" >> "$history"
}

record_check() {
  local result=$1 code=$2 log=$active_log elapsed line
  if { grep -iq 'sign-in' "$log" && grep -iEq 'ends|expired' "$log"; } ||
    { [ "$code" != 0 ] && grep -iEq 'not logged in|please run /login|authentication (failed|required)' "$log"; }; then
    result="$result SIGN-IN"
  fi
  elapsed=$(( ($(date +%s) - check_started) / 60 ))
  if [ "$elapsed" -lt 0 ]; then elapsed=0; fi
  if ! line=$(awk '/^owner check / { last = $0 } END { print last }' "$log") || [ -z "$line" ]; then
    line=$(last_line < "$log") || true
  fi
  write_history "$result" "$elapsed" "$line"
}

skip_check() {
  printf '%s\n' "$1"
  write_history skipped 0 "$1"
}

fail_start() {
  printf '%s\n' "$2" >&2
  if [ "$kind" = check ]; then write_history failed 0 "$2" || true; fi
  return "$1"
}

take_session() {
  local announced='' message
  while :; do
    claim_once || { fail_start 1 'owner: could not take the owner lock'; return; }
    [ -n "$holder_pid" ] || return 0
    if [ "$kind" = check ]; then
      case "$holder_kind" in
        talk) message="owner: a session with a terminal is alive (process $holder_pid); it makes its own checks" ;;
        check) message="owner: a check already runs (process $holder_pid)" ;;
      esac
      skip_check "$message"
      exit 0
    fi
    if [ "$announced" != "$holder_kind $holder_pid" ]; then
      case "$holder_kind" in
        talk) message='a session with a terminal is alive' ;;
        check) message='a check runs' ;;
      esac
      printf 'owner: %s (process %s); waiting for it to end\n' "$message" "$holder_pid"
      announced="$holder_kind $holder_pid"
    fi
    sleep 1 & child=$!
    wait "$child"
    child=
  done
}

known_runner() {
  case "$owner_cli" in bash|on-change|auto|agy|claude) return 0 ;; *) return 1 ;; esac
}

valid_runner() {
  known_runner || fail_start 2 'owner: HARNESS_OWNER_CLI must be bash, on-change, auto, agy or claude'
}

valid_limits() { # check minutes, log limit
  [[ $1 =~ ^[0-9]+([.][0-9]+)?$ && $1 =~ [1-9] && $2 =~ ^[1-9][0-9]*$ ]]
}

agy_files_available() {
  local file hooks=$harness_main/.agents/hooks.json
  for file in "$harness_main/.agents/agents/harness-owner.md" "$hooks" "$agy_settings"; do
    [ -f "$file" ] && [ -r "$file" ] || return 1
  done
  grep -Fq 'architecture/owner/guard.sh' "$hooks"
}

check_agy_files() {
  agy_files_available ||
    fail_start 1 'owner: harness-owner or owner settings missing'
}

# The Claude agent must not name Antigravity tools: Claude Code would grant
# no tool that it knows, and the owner would start without Read or Bash.
check_claude_files() {
  local file agent=$harness_main/.claude/agents/harness-owner.md
  for file in "$agent" "$settings"; do
    [ -f "$file" ] && [ -r "$file" ] ||
      { fail_start 1 'owner: harness-owner or owner settings missing'; return; }
  done
  grep -Fq 'architecture/owner/guard.sh' "$settings" ||
    { fail_start 1 'owner: harness-owner or owner settings missing'; return; }
  if awk 'NR == 1 && /^---$/ { fm = 1; next } fm && /^---$/ { exit } fm { print }' "$agent" |
    grep -Ewq 'run_command|read_file'; then
    fail_start 1 'owner: .claude/agents/harness-owner.md names Antigravity tools (run_command, read_file)'
  fi
}

# A signal between the start of a runner and child=$! (or watch=$! in check)
# would leave end_session without a process to stop, so defer the signals until
# both are set. A caught signal resets to the default in the runner; an ignored
# one ('') would stay ignored across exec and keep the runner from stopping.
hold_signals() {
  held_signal=''
  trap 'held_signal=130' INT
  trap 'held_signal=143' TERM
  trap 'held_signal=129' HUP
  if [ -n "$active_log" ]; then trap 'held_signal=124' ALRM; fi
}

release_signals() {
  trap 'exit 130' INT
  trap 'exit 143' TERM
  trap 'exit 129' HUP
  if [ -n "$active_log" ]; then trap 'trap "" ALRM; exit 124' ALRM; fi
  if [ -n "$held_signal" ]; then exit "$held_signal"; fi
}

# Keep the terminal available to the runner while wait lets this shell handle
# signals. Bash otherwise supplies /dev/null to an asynchronous command.
talk() {
  local code=0 arg skip_value=false model=() permission=()
  valid_runner || return
  if [ "$owner_cli" = auto ] || [ "$owner_cli" = on-change ] || [ "$owner_cli" = bash ]; then owner_cli=claude; fi
  if [ "$owner_cli" = agy ]; then
    command -v agy >/dev/null || { fail_start 127 'owner: agy is not on PATH'; return; }
    check_agy_files || return
    model=(--model "$owner_model")
    permission=(--dangerously-skip-permissions)
    for arg in "$@"; do
      if "$skip_value"; then
        skip_value=false
        continue
      fi
      case "$arg" in
        --) break ;;
        -model|--model) model=(); skip_value=true ;;
        -model=*|--model=*) model=() ;;
        -mode|--mode) permission=(); skip_value=true ;;
        -mode=*|--mode=*|-dangerously-skip-permissions|--dangerously-skip-permissions|-dangerously-skip-permissions=*|--dangerously-skip-permissions=*)
          permission=() ;;
        -add-dir|--add-dir|-agent|--agent|-conversation|--conversation|-r|--r|-resume|--resume|-effort|--effort|-i|--i|-input-format|--input-format|-json-schema|--json-schema|-log-file|--log-file|-output-format|--output-format|-p|--p|-print|--print|-print-timeout|--print-timeout|-project|--project|-prompt|--prompt|-prompt-interactive|--prompt-interactive|-settings|--settings)
          skip_value=true ;;
        -?*) ;;
        *) break ;;
      esac
    done
    hold_signals
    HARNESS_OWNER_SESSION=1 CLAUDE_PROJECT_DIR=$harness_main \
      agy --agent harness-owner ${model[@]+"${model[@]}"} --settings "$agy_settings" \
      ${permission[@]+"${permission[@]}"} "$@" <&3 3<&- &
  else
    command -v claude >/dev/null || { fail_start 127 'owner: claude is not on PATH'; return; }
    check_claude_files || return
    hold_signals
    HARNESS_OWNER_SESSION=1 CLAUDE_PROJECT_DIR=$harness_main \
      claude --agent harness-owner --settings "$settings" "$@" <&3 3<&- &
  fi
  child=$!
  release_signals
  wait "$child" || code=$?
  child=
  return "$code"
}

automatic_check() {
  local last
  owner_cli=claude
  controls_pin_allows agy || return 0
  # 2026-12-06 00:00 UTC.
  [ "$check_started" -ge 1796515200 ] || return 0
  if ! command -v agy >/dev/null; then
    echo 'owner: agy is not on PATH; using Claude' >&2
    return 0
  fi
  case "${OWNER_PERMISSION_MODE:-}" in
    ''|auto|plan) ;;
    *) echo 'owner: using Claude for the configured permission mode' >&2; return 0 ;;
  esac
  if ! agy_files_available; then
    echo 'owner: Gemini settings unavailable; using Claude' >&2
    return 0
  fi
  if [ -e "$reservation" ]; then
    if [ ! -f "$reservation" ] || ! IFS= read -r last < "$reservation" ||
       ! [[ $last =~ ^[1-9][0-9]{0,10}$ ]]; then
      echo 'owner: invalid Gemini reservation; using Claude' >&2
      if [ -f "$reservation" ]; then reserve_gemini || true; fi
      return 0
    fi
    [ "$((check_started - last))" -ge 86400 ] || return 0
  fi
  owner_cli=agy
  owner_model=gemini-4-carbon-medium
}

# The owner lock covers the reservation and the run. Save the attempt before
# launching Gemini so provider errors and process restarts also cost a slot.
reserve_gemini() {
  local temporary granted
  granted=$(date +%s) || return 1
  temporary=$(mktemp "$harness_state/.agy.XXXXXX") || return 1
  if printf '%s\n' "$granted" > "$temporary" && mv -f -- "$temporary" "$reservation"; then
    return 0
  fi
  rm -f -- "$temporary"
  return 1
}

# A runner that the pin refuses gives way to a check without a model.
check_runner() {
  if ! controls_pin_allows "$owner_cli"; then owner_cli=bash; return; fi
  command -v "$owner_cli" >/dev/null || { fail_start 127 "owner: $owner_cli is not on PATH"; return; }
  if [ "$owner_cli" = agy ]; then check_agy_files; else check_claude_files; fi
}

report_fingerprint() {
  awk '
    /^== host ==$/ { skip = 1; next }
    /^== tool: owner-loop / { skip = 1; next }
    /^== / { skip = 0; print; next }
    skip { next }
    /^window: / { next }
    /^[[:space:]]*age: / { next }
    /MISSING  state:/ { print "MISSING state"; next }
    /ok       state:/ { print "ok state"; next }
    {
      line = $0
      sub(/\r$/, "", line)
      gsub(/[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9]{2}:[0-9]{2}(:[0-9]{2})?Z?/, "<time>", line)
      gsub(/age [0-9]+m( > [0-9]+m)?/, "age <m>", line)
      gsub(/\] [0-9]+m /, "] <m> ", line)
      gsub(/[0-9]+(\.[0-9]+)? GiB free/, "<gib> GiB free", line)
      gsub(/[0-9]+h( [0-9]+m)?( ago)?/, "<age>", line)
      gsub(/[0-9]+m ago/, "<age>", line)
      gsub(/process [0-9]+/, "process <pid>", line)
      print line
    }
  ' | { sha256sum 2>/dev/null || shasum -a 256; } | awk '{ print $1 }'
}

save_fingerprint() {
  local tmp
  tmp=$(mktemp "$harness_state/.fp.XXXXXX") || return 0
  if printf '%s\n' "$1" > "$tmp" && mv -f -- "$tmp" "$fingerprint_file"; then
    return 0
  fi
  rm -f -- "$tmp"
}

prepare_agy_permission() {
  if ! [[ $owner_model =~ [^[:space:]] ]]; then
    fail_start 2 'owner: HARNESS_OWNER_MODEL must be non-empty'
    return
  fi
  permission=(--dangerously-skip-permissions)
  if [ -n "${OWNER_PERMISSION_MODE:-}" ]; then
    if ! [[ $OWNER_PERMISSION_MODE =~ [^[:space:]] ]]; then
      fail_start 2 'owner: OWNER_PERMISSION_MODE must be non-empty'
      return
    fi
    permission=(--mode "$OWNER_PERMISSION_MODE")
  fi
}

# Prints <seconds>, or the time left in the window when that is shorter. A check
# by a person with less than a minute left still measures, which costs no session.
within_window() { # seconds
  local left
  if [ -z "$controls_deadline" ]; then printf '%s\n' "$1"; return; fi
  left=$((controls_deadline - $(date +%s)))
  if [ "$left" -lt 60 ]; then left=60; fi
  env LC_ALL=C awk -v seconds="$1" -v left="$left" 'BEGIN { print (left < seconds + 0 ? left : seconds) }'
}

# Ends a window that is over, for a check by a person that will start. It runs
# before the owner lock: no watchdog bounds the wait for a kernel lock, and a
# session that waits there would keep every other one out. The lock of the loop,
# taken in the order of loop_start, keeps a new loop from starting in between.
# The session itself reports a window or a setting that it cannot use.
clear_window() {
  known_runner && valid_limits "${OWNER_CHECK_MINUTES:-60}" "${OWNER_CHECK_LOG_LIMIT:-50}" &&
    controls_read 2>/dev/null && controls_expired 0 || return 0
  (
    control_lock 8 || exit 1
    if loop_pid >/dev/null || owner_holder; then exit 0; fi
    controls_clear_expired 0
  ) 8>> "$harness_state/owner-loop.control"
}

window_closes() {
  ! controls_read || controls_expired 59
}

# Gives the provider its own watchdog: when it has a limit of its own, or when a
# flag set or shortened the window while the measurement ran.
watch_provider() { # own limit in seconds or empty, epoch end of the present watchdog, stderr file
  local left=$1
  if [ -z "$left" ]; then
    [ -n "$controls_deadline" ] && [ "$controls_deadline" -lt "$2" ] || return 0
    left=$(($2 - $(date +%s)))
  fi
  left=$(within_window "$left") || return
  end_watch
  set -m
  hold_signals
  { start_watch "$left"; } 2>> "$3"
  release_signals
  set +m
}

check() {
  local stamp log limit=${OWNER_CHECK_LOG_LIMIT:-50} permission=()
  local minutes=${OWNER_CHECK_MINUTES:-60} seconds code=0 result mode loop fp prev_fp='' runner_path pin_guard reason='' checked=''
  local prompt='Run one harness check and stop.'
  valid_runner || return
  # A loop started on an older revision can still export agy. Apply the
  # budget in its check process as well as in newly started harnesses.
  if [ "$owner_cli" = agy ] && [ "$PPID" = "$(loop_pid)" ]; then owner_cli=auto; fi
  mode=$owner_cli
  if ! valid_limits "$minutes" "$limit"; then
    fail_start 2 'owner: the check minutes and log limit must be positive'
    return
  fi
  check_started=$(date +%s) || { fail_start 1 'owner: cannot read the clock'; return; }
  controls_read || { fail_start 2 'owner: cannot read the time window'; return; }
  if loop=$(loop_pid) && [ "$PPID" = "$loop" ] && controls_expired 59; then
    skip_check 'owner: the time window ends; no check starts'
    return 0
  fi
  if [ "$mode" = auto ]; then automatic_check; fi
  if [ "$mode" = on-change ]; then
    owner_cli=claude
    if ! controls_pin_allows claude; then owner_cli=agy; fi
    check_runner || return
    checked=$owner_cli owner_cli=bash
  elif [ "$mode" != bash ]; then
    if [ "$owner_cli" = agy ]; then prepare_agy_permission || return; fi
    check_runner || return
  fi
  mkdir -p -- "$logs" || { fail_start 1 "owner: cannot create $logs"; return; }
  stamp=$check_started
  while :; do
    log=$(format_epoch "$stamp" '+%Y%m%d-%H%M%S') ||
      { fail_start 1 'owner: cannot format the check time'; return; }
    log=$logs/$log.log
    [ -e "$log" ] || break
    stamp=$((stamp + 1))
  done
  : > "$log" || { fail_start 1 "owner: cannot write $log"; return; }
  local files=("$logs"/*.log) index
  for ((index = 0; index < ${#files[@]} - limit; index++)); do
    rm -f -- "${files[index]}" "${files[index]%.log}".{report,starts} ||
      { fail_start 1 "owner: cannot remove ${files[index]}"; return; }
  done
  seconds=$(env LC_ALL=C awk -v minutes="$minutes" 'BEGIN { printf "%.9f", minutes * 60 }') ||
    { fail_start 1 'owner: cannot calculate the check deadline'; return; }
  if [ "$mode/$owner_cli" = auto/agy ]; then
    if reserve_gemini; then
      if env LC_ALL=C awk -v minutes="$minutes" 'BEGIN { exit !(minutes >= 15) }'; then seconds=900; fi
      prompt='Run one harness check and stop within 15 minutes. Record any long repair, full gate, or merge on its card for a separate session.'
    else
      echo 'owner: cannot reserve Gemini usage; using Claude' >&2
      owner_cli=claude
      check_runner || return
    fi
  fi
  seconds=$(within_window "$seconds") || { fail_start 1 'owner: cannot calculate the check deadline'; return; }
  active_log=$log
  timeout_note=$log.timeout
  if [ "$mode" = auto ]; then printf 'owner: runner %s\n' "$owner_cli" >> "$log"; fi
  # One watchdog covers measurement and the provider. Each stage owns a
  # process group. check.sh handles TERM by reaping its registered tools.
  local measured=0 summary own_limit='' watch_end=$((check_started + ${seconds%.*}))
  export HARNESS_OWNER_REPORT=${log%.log}.report
  # Under job control the shell and its new job both set the job's process
  # group. On macOS one of the two calls can be refused while the other holds,
  # and a refused job says so on the stderr it inherits, before its own
  # redirections (#710). So each job start below inherits a file beside the log.
  local starts=${log%.log}.starts
  set -m
  hold_signals
  child_signal=TERM
  {
    "$BASH" "$harness_main/architecture/owner/check.sh" </dev/null > "$HARNESS_OWNER_REPORT" 2>&1 &
    child=$!
    start_watch "$seconds"
  } 2>> "$starts"
  release_signals
  set +m
  wait "$child" 2>/dev/null || measured=$?
  child=''
  summary=$(last_line < "$HARNESS_OWNER_REPORT") || summary=''
  # A registered tool either ran or was explicitly reported absent.
  local counts='^check: measure (ok|failed); tools == tools run: ([0-9]+) of ([0-9]+); passed: ([0-9]+); failed: ([0-9]+)( [(][^)]*[)])?; absent: ([0-9]+)( [(][^)]*[)])? ==$'
  if [[ $summary =~ $counts ]] &&
    (( BASH_REMATCH[2] == BASH_REMATCH[4] + BASH_REMATCH[5] &&
       BASH_REMATCH[3] == BASH_REMATCH[2] + BASH_REMATCH[7] )); then
    fp=$(report_fingerprint < "$HARNESS_OWNER_REPORT") || fp=''
    if [ -r "$fingerprint_file" ]; then IFS= read -r prev_fp < "$fingerprint_file" || prev_fp=''; fi
    if [ "$mode" = bash ]; then
      if [ -n "$fp" ]; then save_fingerprint "$fp"; fi
      printf 'owner: runner bash\nowner check (0-token bash): %s\n' "$summary" >> "$log"
    elif [ "$mode" = on-change ] && grep -Fq 'MISSING  state:' "$HARNESS_OWNER_REPORT"; then
      if [ -n "$fp" ]; then save_fingerprint "$fp"; fi
      printf 'owner: runner bash\nowner check (0-token bash, disk below floor): %s\n' "$summary" >> "$log"
    elif [ "$mode" = on-change ] && [ -n "$fp" ] && [ "$fp" = "$prev_fp" ]; then
      printf 'owner: runner bash\nowner check (0-token bash, unchanged): %s\n' "$summary" >> "$log"
    elif window_closes; then
      printf 'owner: runner bash\nowner check (0-token bash, time window ends): %s\n' "$summary" >> "$log"
    else
      if [ "$mode" = on-change ]; then
        automatic_check
        if [ "$owner_cli" = agy ]; then
          if { [ ! -f "$architecture/budget.sh" ] ||
               HARNESS_STATE="$harness_state" "$BASH" "$architecture/budget.sh" reserve agy owner-check "$owner_model" 2>> "$log"; } &&
             reserve_gemini && prepare_agy_permission; then
            prompt='Run one harness check and stop within 15 minutes. Record any long repair, full gate, or merge on its card for a separate session.'
            if env LC_ALL=C awk -v minutes="$minutes" 'BEGIN { exit !(minutes >= 15) }'; then own_limit=900; fi
          else
            owner_cli=claude
          fi
        fi
        # The pin on agy ended while the check measured, so nothing has looked for Claude.
        if [ "$owner_cli/$checked" = claude/agy ] && controls_pin_allows claude; then owner_cli=bash reason='the pin changed'; fi
        if [ "$owner_cli" = claude ] && [ -f "$architecture/budget.sh" ] &&
           ! HARNESS_STATE="$harness_state" "$BASH" "$architecture/budget.sh" reserve claude owner-check sonnet 2>> "$log"; then
          owner_cli=bash
        fi
        printf 'owner: runner %s\n' "$owner_cli" >> "$log"
      fi
      # window_closes has read the pin again: a flag can set it while the check measures.
      if ! controls_pin_allows "$owner_cli" || ! runner_path=$(controls_path); then owner_cli=bash; fi
      if [ "$owner_cli" = bash ]; then
        if [ -z "$reason" ]; then
          reason='budget cap'
          if [ "$controls_provider" != auto ]; then reason="pinned to $controls_provider"; fi
        fi
        printf 'owner check (0-token bash, %s): %s\n' "$reason" "$summary" >> "$log"
      else
        pin_guard=''
        if [ "$controls_provider" != auto ]; then pin_guard=$architecture/owner/guard.sh; fi
        watch_provider "$own_limit" "$watch_end" "$starts" || return
        set -m
        hold_signals
        child_signal=KILL
        {
          if [ "$owner_cli" = agy ]; then
            PATH=$runner_path HARNESS_PIN_GUARD=$pin_guard HARNESS_OWNER_SESSION=1 CLAUDE_PROJECT_DIR=$harness_main \
              agy --agent harness-owner --model "$owner_model" --settings "$agy_settings" \
              "${permission[@]}" -p "$prompt" </dev/null >> "$log" 2>&1 &
          else
            PATH=$runner_path HARNESS_OWNER_SESSION=1 CLAUDE_PROJECT_DIR=$harness_main \
              claude -p --model sonnet --strict-mcp-config --agent harness-owner --settings "$settings" \
              --permission-mode "${OWNER_PERMISSION_MODE:-auto}" 'Run one harness check and stop.' \
              </dev/null >> "$log" 2>&1 &
          fi
          child=$!
        } 2>> "$starts"
        release_signals
        set +m
        wait "$child" 2>/dev/null || code=$?
        child=''
        if [ "$code" = 0 ] && [ "$mode" = on-change ] && [ ! -f "$timeout_note" ] && [ -n "$fp" ]; then
          save_fingerprint "$fp"
        elif [ "$code" != 0 ] && [ -f "$architecture/budget.sh" ]; then
          HARNESS_STATE="$harness_state" "$BASH" "$architecture/budget.sh" detect-quota "$owner_cli" "$log" >/dev/null 2>&1 || true
        fi
      fi
    fi
  else
    printf 'owner: measurement incomplete (exit %s); see %s\n' "$measured" "$HARNESS_OWNER_REPORT" >> "$log"
    code=1
  fi
  end_watch
  if [ -f "$timeout_note" ]; then
    result=timeout
    code=124
  elif [ "$code" = 0 ]; then
    result=ok
  else
    result="failed $code"
  fi
  record_check "$result" "$code"
  active_log=
  return "$code"
}

loop_pid() {
  local pid command suffix
  [ -r "$loop_file" ] && IFS= read -r pid < "$loop_file" || return 1
  command=$(process_command "$pid") || return 1
  # Every worktree uses the same state folder. Match that folder even if
  # another copy of this script started the loop.
  suffix="/architecture/owner/session.sh loop run $harness_state"
  case "$command" in
    bash\ *"$suffix"|*/bash\ *"$suffix") printf '%s\n' "$pid" ;;
    *) return 1 ;;
  esac
}

end_loop() {
  local pid
  if [ -n "$child" ]; then
    kill -TERM "$child" 2>/dev/null || true
    wait "$child" 2>/dev/null || true
  fi
  if [ -r "$loop_file" ] && IFS= read -r pid < "$loop_file" && [ "$pid" = "$$" ]; then
    rm -f -- "$next_file" "$next_file.tmp.$$" "$loop_file"
  fi
}

loop_run() {
  local due now delay pid='' attempt state_arg
  state_arg=$(harness_path_hash "$harness_state") || return
  trap end_loop EXIT
  # Start publishes the PID before the loop writes its next deadline.
  for ((attempt = 0; attempt < 100; attempt++)); do
    if [ -r "$loop_file" ] && IFS= read -r pid < "$loop_file" && [ "$pid" = "$$" ]; then break; fi
    sleep 0.05
  done
  [ "$pid" = "$$" ] || return 1
  due=$(date +%s)
  while :; do
    now=$(date +%s)
    controls_read || return
    if [ -n "$controls_deadline" ] && [ "$now" -ge "$controls_deadline" ]; then
      echo 'owner loop ended: time window reached'
      printf '%s\tloop\tended\t0\ttime window reached\n' "$(date '+%Y-%m-%d %H:%M:%S')" >> "$history"
      return 0
    fi
    if [ "$now" -ge "$due" ]; then
      # Keep the original cadence and do at most one check after a clock jump.
      due=$((due + ((now - due) / period + 1) * period))
      printf '%s\n' "$due" > "$next_file.tmp.$$"
      mv -f "$next_file.tmp.$$" "$next_file"
      # The session itself: clear_window is for a person's check, and it would
      # wait for the lock that loop_stop holds while it ends this loop.
      "$BASH" "$script" run check "$state_arg" & child=$!
      wait "$child" || true
      child=
    else
      if [ "$((due - now))" -gt "$period" ]; then
        due=$((now + period))
        printf '%s\n' "$due" > "$next_file.tmp.$$"
        mv -f "$next_file.tmp.$$" "$next_file"
      fi
      delay=$((due - now))
      if [ "$delay" -gt "$poll" ]; then delay=$poll; fi
      if [ -n "$controls_deadline" ] && [ "$delay" -gt "$((controls_deadline - now))" ]; then
        delay=$((controls_deadline - now))
      fi
      sleep "$delay" & child=$!
      wait "$child"
      child=
    fi
  done
}

# With --keep-window a deadline that is over stays, and no loop starts. harness.sh
# up uses it, because it has set or cleared the window itself: a slow start must
# not turn the deadline of its flag into no deadline.
loop_start() {
  local pid attempt
  control_lock 8
  if loop_pid >/dev/null; then echo 'owner loop already runs'; return 0; fi
  if [ "$keep_window" = 1 ]; then
    controls_read || return
    if controls_expired 0; then
      printf 'owner-loop: the time window ended at %s\n' "$(format_epoch "$controls_deadline" '+%Y-%m-%d %H:%M')"
      return 0
    fi
  else controls_clear_expired 0 || return
  fi
  rm -f -- "$next_file"
  exec 3> "$loop_file"
  nohup "$BASH" "$script" loop run "$harness_state" </dev/null >> "$harness_state/owner-loop.log" 2>&1 3>&- 8>&- &
  pid=$!
  if ! printf '%s\n' "$pid" >&3; then
    kill -TERM "$pid" 2>/dev/null || true
    return 1
  fi
  exec 3>&-
  for ((attempt = 0; attempt < 100; attempt++)); do
    if loop_pid >/dev/null; then
      printf 'owner loop started (process %s)\n' "$pid"
      return 0
    fi
    process_alive "$pid" || break
    sleep 0.05
  done
  kill -TERM "$pid" 2>/dev/null || true
  rm -f -- "$loop_file"
  echo 'owner loop did not start' >&2
  return 1
}

loop_stop() {
  local pid attempt
  control_lock 8
  if pid=$(loop_pid); then
    kill -TERM "$pid" 2>/dev/null || true
    for ((attempt = 0; attempt < 200; attempt++)); do
      process_alive "$pid" || break
      sleep 0.05
    done
    if process_alive "$pid"; then echo 'owner loop did not stop' >&2; return 1; fi
    echo 'owner loop stopped'
  else
    echo 'owner loop is not running'
  fi
  rm -f -- "$next_file" "$loop_file"
}

loop_status() {
  local pid next result=0
  if pid=$(loop_pid); then
    printf 'owner loop is running (process %s)\n' "$pid"
    if [ -r "$next_file" ] && IFS= read -r next < "$next_file"; then
      printf 'next check: %s\n' "$(format_epoch "$next" '+%Y-%m-%d %H:%M:%S')"
    fi
  else
    echo 'owner loop is not running'
    result=1
  fi
  # The unattended report measures this loop now. Previous answers stay in
  # owner.history and in the ordinary status shown to a person.
  if [ -z "${HARNESS_OWNER_REPORT:-}" ] && [ -f "$history" ]; then tail -n 3 "$history"; fi
  return "$result"
}

usage() {
  echo 'usage: session.sh talk [arguments ...], check, loop start [--keep-window]|status|stop, or --where' >&2
  exit 2
}

umask 077
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP
case "${1:-}" in
  --where) [ "$#" = 1 ] || usage; show_paths ;;
  talk|check)
    [ "$1" = talk ] || [ "$#" = 1 ] || usage
    kind=$1
    state_arg=$(harness_path_hash "$harness_state") ||
      { fail_start 1 'owner: cannot identify the state folder'; exit $?; }
    if [ "$1" = check ]; then
      clear_window || { fail_start 2 'owner: cannot clear the time window'; exit $?; }
    fi
    exec "$BASH" "$script" run "$1" "$state_arg" "${@:2}"
    ;;
  run)
    state_arg=$(harness_path_hash "$harness_state") || exit 1
    [ "$#" -ge 3 ] && [ "$3" = "$state_arg" ] || usage
    shift
    kind=$1
    shift 2
    case "$kind:$#" in talk:*|check:0) ;; *) usage ;; esac
    create_state || { fail_start 1 "owner: cannot create $harness_state"; exit $?; }
    trap end_session EXIT
    take_session
    cd -- "$harness_main" || { fail_start 1 "owner: cannot enter $harness_main"; exit $?; }
    if [ "$kind" = talk ]; then
      talk "$@" 3<&0
    else
      check
    fi
    ;;
  loop)
    keep_window=0
    if [ "${2:-}" = run ]; then
      [ "$#" = 3 ] && [ "$3" = "$harness_state" ] || usage
    elif [ "$#:${2:-}:${3:-}" = 3:start:--keep-window ]; then keep_window=1
    else
      [ "$#" = 2 ] || usage
    fi
    case "$2" in
      start|run)
        kind=loop
        valid_runner || exit $?
        hours=${OWNER_CHECK_HOURS:-2}
        poll=${OWNER_POLL_SECONDS:-30}
        if ! [[ $hours =~ ^[1-9][0-9]*$ ]]; then
          echo 'owner loop: hours must be a positive integer' >&2
          exit 2
        fi
        period=${OWNER_CHECK_SECONDS:-$((hours * 3600))}
        if ! [[ $period =~ ^[1-9][0-9]*$ && $poll =~ ^[1-9][0-9]*$ ]]; then
          echo 'owner loop: period and poll seconds must be positive integers' >&2
          exit 2
        fi
        create_state
        if [ "$2" = start ]; then loop_start 8>> "$harness_state/owner-loop.control"; else loop_run; fi
        ;;
      stop)
        if [ -d "$harness_state" ]; then loop_stop 8>> "$harness_state/owner-loop.control"; else echo 'owner loop is not running'; fi
        ;;
      status) loop_status ;;
      *) usage ;;
    esac
    ;;
  *) usage ;;
esac
