#!/usr/bin/env bash
# Usage: lane.sh start <lane> [--unless-stopped] [--require-ancestor <commit>] [--for <duration> | --until <HH:MM>] [--daily <duration>] [--provider auto|claude|agy],
#        lane.sh stop <lane>, lane.sh status|sweep|--where
# Start or stop a lane's background supervisor. Start can fetch main, fast-forward
# clean checkouts and create a missing worktree. Writes .cache/run.{pid,log} in
# the lane. Stop ends the run, removes its PID and marks it stopped. A manual
# start clears the mark after the supervisor starts. Sweep deletes ended Nix builds
# only with a terminal on stdin. Worktrees and run logs stay available after stop.
# --for and --until set one deadline for every lane and the owner loop, at which
# they end (controls.sh); --for 0 and --until - clear it. A start without them
# clears a deadline that is over, except with --unless-stopped: that starts nothing.
# --daily caps the time of all lead sessions of this repository in one local day,
# summed over its lanes; --daily 0 ends the cap. HARNESS_DAILY_RUNTIME is the cap
# of a host where no --daily was given yet.
# --provider claude or agy pins every session of the lanes and of the owner loop,
# and every reservation, to that provider; --provider auto ends the pin.
set -euo pipefail
unset CDPATH
architecture=$(cd -- "$(dirname -- "$0")" && pwd -P)
# shellcheck source=architecture/start-common.sh
. "$architecture/start-common.sh"

builds=${HARNESS_BUILDS:-/nix/var/nix/builds}

resolve_commit_oid() {
  local matches
  matches=$(git -C "$1" rev-parse --disambiguate="$2" 2>/dev/null) || return 1
  [[ $matches =~ ^[[:xdigit:]]{40}$ ]] || return 1
  [ "$(git -C "$1" cat-file -t "$matches" 2>/dev/null)" = commit ] || return 1
  printf '%s\n' "$matches"
}

leftover() {
  local dir table line
  local dirs=("$builds"/nix-*)
  # A missing or incomplete process list cannot tell us which builds ended.
  table=$(ps -A -o pid=,comm= 2>/dev/null) || return 0
  grep -qE "^ *$$ " <<< "$table" || return 0
  for dir in "${dirs[@]}"; do
    [ -d "$dir" ] && [ ! -L "$dir" ] || continue
    [[ ${dir##*/} =~ ^nix-([0-9]+)-[0-9]+$ ]] || continue
    line=$(grep -E "^ *${BASH_REMATCH[1]} " <<< "$table" || true)
    [[ $line == *nix* ]] || printf '%s\n' "$dir"
  done
}

sweep() {
  local list before dir
  local dirs=()
  list=$(leftover)
  [ -n "$list" ] || { echo 'lane: no leftover Nix build folders'; return 0; }
  while IFS= read -r dir; do dirs+=("$dir"); done <<< "$list"
  if [ ! -t 0 ]; then
    printf 'lane: %s leftover Nix build folders; run in a terminal: bash %q sweep\n' "${#dirs[@]}" "$architecture/lane.sh"
    return 0
  fi
  before=$(free_gib "$harness_main")
  printf 'lane: removing %s leftover Nix build folders; this needs your password\n' "${#dirs[@]}"
  if sudo rm -rf -- "${dirs[@]}"; then
    printf 'lane: %s GiB are free now (before: %s GiB)\n' "$(free_gib "$harness_main")" "$before"
  else
    echo 'lane: the leftover folders stay; the run starts anyway'
  fi
}

status() {
  local name cache list stopped
  for name in "${lanes[@]}"; do
    cache=$harness_worktrees/$name/.cache
    if stopped=$(stopped_on "$name"); then
      printf '%s: stopped by a person on %s\n' "$name" "$stopped"
    elif supervisor_pid "$name" >/dev/null; then echo "$name: RUNNING"
    else echo "$name: not running"; fi
    [ -d "$harness_worktrees/$name" ] || echo '  no worktree yet'
    if [ -f "$cache/run.status" ]; then printf '  now: %s\n' "$(cat "$cache/run.status")"; fi
    if [ -f "$cache/run.history" ]; then
      echo '  last sessions:'
      tail -n 8 "$cache/run.history" | sed 's/^/    /'
    fi
  done
  printf 'disk: %s GiB free; a session needs %s\n' "$(free_gib "$harness_main")" "${STEP_FREE:-15}"
  list=$(leftover)
  if [ -n "$list" ]; then
    printf 'disk: %s leftover Nix build folders; remove them with: bash %q sweep\n' \
      "$(awk 'END { print NR }' <<< "$list")" "$architecture/lane.sh"
  fi
}

start() {
  local pid branch runner attempt stopped name resolved_ancestor remote_tip least running=0 clear=0
  local -a needed=()
  local -a launcher
  local -a environment=(
    PATH HOME USER LOGNAME SHELL TMPDIR LANG LC_ALL LC_CTYPE TZ
    XDG_CACHE_HOME XDG_CONFIG_HOME XDG_DATA_HOME XDG_STATE_HOME
    GH_TOKEN GH_CONFIG_DIR SSH_AUTH_SOCK CLAUDE_CONFIG_DIR
    GIT_NO_REPLACE_OBJECTS GIT_ALLOW_PROTOCOL GIT_PROTOCOL_FROM_USER GIT_TERMINAL_PROMPT
    NIX_PATH NIX_CONFIG NIX_REMOTE NIX_SSL_CERT_FILE SSL_CERT_FILE
    HARNESS_STATE HARNESS_GLOBAL_STATE HARNESS_WORKTREES HARNESS_MAX_ACTIVE_LANES HARNESS_MAX_TARGET_MIB
    HARNESS_CARGO_JOBS HARNESS_RUST_TEST_THREADS
    CARGO_BUILD_JOBS RUST_TEST_THREADS CARGO_PROFILE_DEV_DEBUG CARGO_INCREMENTAL
    HARNESS_CLAUDE_DAILY_LIMIT HARNESS_AGY_DAILY_LIMIT HARNESS_FABLE_DAILY_LIMIT HARNESS_FABLE_COOLDOWN_SECONDS
    HARNESS_QUOTA_COOLDOWN_SECONDS HARNESS_AUTH_COOLDOWN_SECONDS
    STEP_LEAD HARNESS_LEAD HARNESS_AGY_LEAD STEP_LIMIT STEP_FREE RUN_MAX_STEPS RUN_MIN_SESSION HARNESS_FROM_LANE
    RUN_GATE_LIMIT RUN_LAND_LIMIT RUN_LAND_KILL RUN_TURN RUN_TURN_POLL
    RUN_TURN_TELL RUN_TURN_FETCH RUN_FULL RUN_RETRY_WAIT RUN_RETRIES RUN_REVIEW RUN_NOTIFY
    GATE_KEEP GATE_PASSED GATE_FREE GATE_AGAIN
  )
  if [ -L "$dir" ] || { [ -e "$dir" ] && ! registered_worktree "$dir"; }; then
    printf 'lane: %s is not a registered worktree of %s (%s)\n' "$lane" "$harness_main" "$dir" >&2
    return 1
  fi
  if supervisor_pid "$lane" >/dev/null; then
    running=1
    if [ -n "$required_ancestor" ] && {
      ! resolved_ancestor=$(resolve_commit_oid "$dir" "$required_ancestor") ||
      ! git -C "$dir" merge-base --is-ancestor "$resolved_ancestor" HEAD 2>/dev/null
    }; then
      printf 'lane: %s already runs without %s in %s\n' "$lane" "$required_ancestor" "$dir" >&2
      return 1
    fi
  fi
  if [ "$unless_stopped" = 1 ] && stopped=$(stopped_on "$lane"); then
    printf '%s: stopped by a person on %s; start it with: bash architecture/lane.sh start %s%s\n' \
      "$lane" "$stopped" "$lane" "${required_ancestor:+ --require-ancestor $required_ancestor}"
    return 0
  fi
  least=$(controls_min_seconds) || return
  if [ -z "$window_flag" ] && [ "$unless_stopped" = 0 ]; then clear=1; fi
  write_controls lane "$clear" || return
  controls_read || return
  if [ "$running" = 1 ]; then
    rm -f -- "$dir/.cache/run.stopped"
    echo "$lane already runs."
    status
    return 0
  fi
  if controls_expired "$least"; then
    printf '%s: the time window ended at %s\n' "$lane" "$(format_epoch "$controls_deadline" '+%Y-%m-%d %H:%M')"
    return 0
  fi
  export STEP_LEAD=${STEP_LEAD-$HARNESS_LEAD} HARNESS_FROM_LANE=1
  export HARNESS_STATE=$harness_state HARNESS_WORKTREES=$harness_worktrees
  if pid=$(agent_in_checkout "$dir" '^([^[:space:]]*/)?(codex|claude|agy|antigravity)([[:space:]]|$)'); then
    echo "$lane: process $pid already works in $dir:"
    ps -ww -o etime=,command= -p "$pid" | cut -c1-110 || true
    echo 'Let it finish and close it, then run this again.'
    return 1
  fi

  sweep
  # Pass the active login explicitly so an older supervisor does not choose
  # its own account. A supplied token takes precedence.
  if [ -z "${GH_TOKEN:-}" ]; then
    GH_TOKEN=$(gh auth token) && [ -n "$GH_TOKEN" ] || {
      echo 'lane: sign in with gh auth login or set GH_TOKEN' >&2
      return 1
    }
  fi
  export GH_TOKEN
  if fetch_main; then
    branch=$(checkout_branch)
    if [ "$branch" = "$HARNESS_MAIN" ] && clean_checkout "$harness_main"; then
      fast_forward "$harness_main" || echo 'lane: the main checkout did not update'
    fi
  else
    echo "lane: could not fetch $HARNESS_MAIN; using the local copy"
  fi

  if [ ! -e "$dir" ] && [ ! -L "$dir" ]; then
    remote_tip=$(remote_main_tip "$harness_main" 2>/dev/null) || remote_tip=''
    if [ -n "$required_ancestor" ] && {
      [ -z "$remote_tip" ] || ! resolved_ancestor=$(resolve_commit_oid "$harness_main" "$required_ancestor") ||
      ! git -C "$harness_main" merge-base --is-ancestor "$resolved_ancestor" "$remote_tip" 2>/dev/null
    }; then
      printf 'lane: origin/%s does not hold %s; fetch %s before creating %s\n' \
        "$HARNESS_MAIN" "$required_ancestor" "$HARNESS_MAIN" "$dir" >&2
      return 1
    fi
    if [ -z "$remote_tip" ]; then
      printf 'lane: origin/%s is missing; fetch %s before creating %s\n' "$HARNESS_MAIN" "$HARNESS_MAIN" "$dir" >&2
      return 1
    fi
    echo "lane: making the worktree of the $lane lane at $dir"
    git -C "$harness_main" worktree add -q --detach "$dir" "$remote_tip" || return 1
  fi
  if ! registered_worktree "$dir"; then
    printf 'lane: %s is not a registered worktree of %s (%s)\n' "$lane" "$harness_main" "$dir" >&2
    return 1
  fi
  cd -- "$dir"
  mkdir -p .cache
  if clean_checkout "$dir"; then fast_forward "$dir" 2>/dev/null || true; fi
  if [ -n "$required_ancestor" ] && {
    ! resolved_ancestor=$(resolve_commit_oid "$dir" "$required_ancestor") ||
    ! git -C "$dir" merge-base --is-ancestor "$resolved_ancestor" HEAD 2>/dev/null
  }; then
    printf 'lane: %s does not hold %s; preserve or reset %s first\n' "$lane" "$required_ancestor" "$dir" >&2
    return 1
  fi
  runner=$dir/architecture/run.sh
  # A dirty or diverged worktree can still predate the self-updating supervisor.
  grep -q 'started again with the supervisor of main' "$runner" 2>/dev/null ||
    runner=$harness_main/architecture/run.sh
  if [ -n "$controls_deadline" ]; then needed+=(deadline); fi
  if [ "$controls_daily_s" -gt 0 ]; then needed+=(daily); fi
  if [ "$controls_provider" != auto ]; then needed+=(provider); fi
  if [ "${#needed[@]}" -gt 0 ] && ! controls_read_by "$runner" "${needed[@]}"; then
    runner=$harness_main/architecture/run.sh
    if ! controls_read_by "$runner" "${needed[@]}"; then
      printf 'lane: no supervisor here follows the run controls (%s); update the main checkout\n' "${needed[*]}" >&2
      return 2
    fi
  fi
  launcher=("$BASH" "$runner" "$lane")
  if command -v caffeinate >/dev/null; then launcher=(caffeinate -i "${launcher[@]}"); fi
  if [ -f .envrc ] && command -v direnv >/dev/null; then
    direnv allow . >/dev/null 2>&1 || true
    launcher=(direnv exec . "${launcher[@]}")
  fi
  # Open the PID file first so a failed write cannot leave an untracked run.
  exec 3> .cache/run.pid
  rm -f -- .cache/run.controls-pid
  printf '%s\n' "--- started $(date '+%Y-%m-%d %H:%M') ---" >> .cache/run.log
  # Pass values on a pipe to keep the token off the command line.
  # shellcheck disable=SC2016 # The clean shell reads and expands these values.
  nohup env -i "$BASH" -c '
    while IFS= read -r -d "" setting; do
      export "$setting"
    done <&3
    exec 3<&-
    exec "$@"
  ' lane "${launcher[@]}" >> .cache/run.log 2>&1 </dev/null 8>&- 3< <(
    for name in "${environment[@]}"; do
      if [ -n "${!name+x}" ]; then printf '%s=%s\0' "$name" "${!name}"; fi
    done
  ) &
  pid=$!
  if ! printf '%s\n' "$pid" >&3; then
    kill_tree "$pid"
    return 1
  fi
  exec 3>&-
  for ((attempt = 0; attempt < 100; attempt++)); do
    if supervisor_pid "$lane" >/dev/null; then
      rm -f -- .cache/run.stopped
      printf '%s: started in the background.\n' "$lane"
      printf '  status:  bash %q status\n' "$architecture/lane.sh"
      printf '  follow:  tail -f %q\n' "$dir/.cache/run.log"
      printf '  stop:    bash %q stop %s\n' "$architecture/lane.sh" "$lane"
      if controls_read_by "$runner"; then confirm_controls "$pid"; fi
      return 0
    fi
    process_alive "$pid" || break
    sleep 0.05
  done
  kill_tree "$pid"
  rm -f .cache/run.pid
  printf '%s: supervisor did not start; see %s\n' "$lane" "$dir/.cache/run.log" >&2
  return 1
}

# A flag of the next command needs the record of this supervisor. The wait never
# ends the run: a cold direnv shell or a slow host only delays the record.
confirm_controls() { # pid
  local attempt
  if supervisor_waits_for_shell "$1"; then return 0; fi
  for ((attempt = 0; attempt < 100; attempt++)); do
    if supervisor_reads_controls "$lane"; then return 0; fi
    process_alive "$1" || return 0
    sleep 0.05
  done
  printf '%s: started; controls not yet confirmed\n' "$lane"
}

stop() {
  local pid stamp
  [ -d "$dir" ] || { printf '%s: no worktree yet\n' "$lane" >&2; return 1; }
  mkdir -p -- "$dir/.cache"
  stamp=$(date '+%Y-%m-%d %H:%M')
  printf '%s\n' "$stamp" > "$dir/.cache/run.stopped"
  if pid=$(supervisor_pid "$lane"); then
    kill_tree "$pid"
    echo "$lane: stopped"
  else
    echo "$lane: was not running"
  fi
  rm -f "$dir/.cache/run.pid"
}

usage() {
  echo 'usage: lane.sh start <lane> [--unless-stopped] [--require-ancestor <commit>] [--for <duration> | --until <HH:MM>] [--daily <duration>] [--provider auto|claude|agy], lane.sh stop <lane>, lane.sh status|sweep|--where' >&2
  exit 2
}

action=${1:-}
lane=${2:-}
unless_stopped=0
required_ancestor=''
window_flag='' window_value='' daily_value='' provider_value=''
case "$action" in
  --where) [ "$#" -eq 1 ] || usage; show_paths; exit ;;
  sweep) [ "$#" -eq 1 ] || usage; sweep; exit ;;
  status) [ "$#" -eq 1 ] || usage ;;
  stop) [ "$#" -eq 2 ] || usage ;;
  start)
    [ "$#" -ge 2 ] || usage
    shift 2
    while [ "$#" -gt 0 ]; do
      case "$1" in
        --unless-stopped)
          [ "$unless_stopped" = 0 ] || usage
          unless_stopped=1
          ;;
        --require-ancestor)
          [ -z "$required_ancestor" ] && [[ ${2:-} =~ ^[[:xdigit:]]{7,40}$ ]] || usage
          required_ancestor=$2
          shift
          ;;
        --for|--until)
          [ -z "$window_flag" ] && [ -n "${2:-}" ] || usage
          window_flag=$1 window_value=$2
          shift
          ;;
        --daily)
          [ -z "$daily_value" ] && [ -n "${2:-}" ] || usage
          daily_value=$2
          shift
          ;;
        --provider)
          [ -z "$provider_value" ] && [ -n "${2:-}" ] || usage
          provider_value=$2
          shift
          ;;
        *) usage ;;
      esac
      shift
    done
    ;;
  *) usage ;;
esac
IFS=' ' read -r -a lanes <<< "$HARNESS_LANES"
if [ "$action" = status ]; then status; exit; fi
case "$lane" in
  ''|.|..|*[!a-zA-Z0-9_-]*) usage ;;
esac
case " ${lanes[*]} " in
  *" $lane "*) ;;
  *) echo "lane: unknown lane $lane (choose from $HARNESS_LANES)" >&2; exit 2 ;;
esac
dir=$harness_worktrees/$lane
controls_plan "$window_flag" "$window_value" "$daily_value" "$provider_value" || exit
create_state
exec 8>> "$harness_state/lane-$lane.control"
control_lock 8
"$action"
