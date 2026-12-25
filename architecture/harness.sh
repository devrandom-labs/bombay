#!/usr/bin/env bash
# Usage: harness.sh up [--for <duration> | --until <HH:MM>] [--daily <duration>] [--provider auto|claude|agy]|status|doctor|--where
# Check the machine, then start the lanes, both recorders and the owner loop.
# Up makes the missing lane worktrees and starts their supervisors. With --for or
# --until every lane and the owner loop end at that one deadline (controls.sh);
# --for 0 and --until - clear it. Without them, up clears a deadline that is over.
# --daily caps the lead sessions of a local day (lane.sh); --daily 0 ends the cap.
# --provider pins the lanes and the owner loop to one provider (lane.sh); auto ends
# the pin. Under a pin the doctor checks only what that provider needs.
# Use the Nix shell for the recorders' tools.
# The individual commands own the logs and PID files. Use their stop commands
# to end an individual run. Status also reports who holds the owner lock.
set -euo pipefail
unset CDPATH
architecture=$(cd -- "$(dirname -- "$0")" && pwd -P)
# shellcheck source=architecture/start-common.sh
. "$architecture/start-common.sh"
# shellcheck source=architecture/read-retry.sh
. "$architecture/read-retry.sh"

role_line() {
  case "$harness_role" in
    owner) printf 'ok       role: owner (the main checkout %s)\n' "$harness_main" ;;
    lane\ *) printf 'note     role: not the owner here (this is the worktree of the lane %s)\n' "${harness_role#lane }" ;;
    *) printf 'note     role: not the owner here (this checkout is not the main checkout %s)\n' "$harness_main" ;;
  esac
}

missing_part() {
  printf 'MISSING  %s: %s -> %s\n' "$1" "$2" "$3"
  missing=$((missing + 1))
}

check_tool() {
  local name=$1 path hint version
  case "$name" in
    claude|agy) hint='install the program and sign in' ;;
    *) hint='run this from the Nix shell of the repository (nix develop, or direnv allow)' ;;
  esac
  if ! path=$(command -v "$name"); then
    missing_part "tools $name" 'not on PATH' "$hint"
  elif [ "$name" = jq ]; then
    version=$(jq --version 2>/dev/null) || version=
    if [[ $version =~ ^jq-([0-9]+)\.([0-9]+) ]] &&
        (( 10#${BASH_REMATCH[1]} > 1 || (10#${BASH_REMATCH[1]} == 1 && 10#${BASH_REMATCH[2]} >= 8) )); then
      printf 'ok       tools jq: %s (%s)\n' "$version" "$path"
    else
      missing_part 'tools jq' "${version:-version unavailable}; need jq 1.8 or newer" "$hint"
    fi
  else
    printf 'ok       tools %s: %s\n' "$name" "$path"
  fi
}

# github_part <part> <target> <login hint> <command...>: read one value into
# github_value. A failure to reach GitHub is reported as unreachable, any other
# failure with the login hint.
github_part() {
  local part=$1 target=$2 hint=$3 errors
  shift 3
  if ! errors=$(mktemp); then
    missing_part "$part" "cannot read $target" "$hint"
    return 1
  fi
  if github_value=$(read_retry "$@" 2> "$errors") &&
      [ -n "$github_value" ] && [ "$github_value" != null ]; then
    rm -f -- "$errors"
    return 0
  fi
  if read_failure_is_transport "$errors"; then
    missing_part "$part" "cannot reach GitHub to read $target" 'retry later; the network or GitHub failed, not the login'
  else
    missing_part "$part" "cannot read $target" "$hint"
  fi
  rm -f -- "$errors"
  return 1
}

check_github() {
  local github_value query
  if github_part github "$HARNESS_REPO" 'gh auth login, or set GH_TOKEN for an account with access' \
      gh api "repos/$HARNESS_REPO" -q .full_name; then
    printf 'ok       github: %s\n' "$github_value"
  fi
  # shellcheck disable=SC2016 # GraphQL variables are bound by gh.
  query='query($login: String!, $number: Int!) {
    organization(login: $login) { projectV2(number: $number) { title } }
  }'
  if github_part board "$HARNESS_PROJECT_OWNER/$HARNESS_PROJECT_NUMBER" 'gh auth refresh -s project' \
      gh api graphql -f "query=$query" -f "login=$HARNESS_PROJECT_OWNER" \
      -F "number=$HARNESS_PROJECT_NUMBER" -q '.data.organization.projectV2.title'; then
    printf 'ok       board: %s/%s (%s)\n' "$HARNESS_PROJECT_OWNER" "$HARNESS_PROJECT_NUMBER" "$github_value"
  fi
}

check_lead() {
  local first command=${STEP_LEAD-$HARNESS_LEAD} source=architecture/project.env var
  if [ "${STEP_LEAD+x}" = x ]; then source=STEP_LEAD; fi
  if [ "$controls_provider" != auto ]; then
    if ! var=$(controls_lead_var 2>&1); then
      missing_part lead "${var#controls: }" 'unset STEP_LEAD, or end the pin with --provider auto'
      return
    fi
    if [ "$var" != STEP_LEAD ]; then command=${!var} source="$var, pinned to $controls_provider"; fi
  fi
  read -r first _ <<< "$command"
  if [ -n "$first" ] && command -v -- "$first" >/dev/null 2>&1; then
    printf 'ok       lead: %s (from %s)\n' "$command" "$source"
  else
    missing_part lead "${first:-no command} not on PATH (from $source)" 'install the program and sign in'
  fi
}

check_state() {
  local free minimum=${HARNESS_MIN_FREE_GIB:-15}
  if ! [[ $minimum =~ ^(0|[1-9][0-9]{0,8})$ ]]; then
    missing_part state 'HARNESS_MIN_FREE_GIB must be a nonnegative integer' 'export HARNESS_MIN_FREE_GIB=15'
  elif ! create_state 2>/dev/null; then
    missing_part state "cannot create $harness_state" 'set HARNESS_STATE to a writable folder outside the checkout'
  elif ! free=$(free_gib "$harness_state" 2>/dev/null) || [ -z "$free" ]; then
    missing_part state "cannot read free disk space at $harness_state" 'check the filesystem or set HARNESS_STATE to a writable folder outside the checkout'
  elif [ "$free" -lt "$minimum" ]; then
    missing_part state "$harness_state ($free GiB free)" "make space; a session needs $minimum GiB"
  else
    printf 'ok       state: %s (%s GiB free)\n' "$harness_state" "$free"
  fi
}

check_owner_files() {
  local file
  for file in "$@"; do
    if [ ! -f "$harness_here/$file" ]; then
      missing_part agent 'harness-owner or owner settings missing' "git restore -- $*"
      return
    fi
  done
  echo 'ok       agent: harness-owner and owner settings exist'
}

doctor() {
  local missing=0 name stopped lanes
  role_line
  [ "$harness_role" = owner ] || return 0
  for name in git gh jq ast-grep nix just oxigraph; do check_tool "$name"; done
  # up checks the machine for the pin that it is about to write.
  controls_read ${controls_changes[@]+"${controls_changes[@]}"} ||
    missing_part controls "cannot read $controls_file" 'set the control again, or remove the file'
  case "$controls_provider/$HARNESS_OWNER_CLI" in
    claude/agy|agy/claude)
      missing_part owner "HARNESS_OWNER_CLI is $HARNESS_OWNER_CLI, but the runs are pinned to $controls_provider" \
        'export HARNESS_OWNER_CLI=on-change, or end the pin with --provider auto' ;;
    claude/auto|claude/on-change|claude/claude|claude/bash)
      check_tool claude
      echo 'note     tools agy: not needed (pinned to claude)' ;;
    agy/auto|agy/on-change|agy/agy|agy/bash)
      check_tool agy
      echo 'note     tools claude: not needed (pinned to agy)' ;;
    auto/agy) check_tool claude; check_tool agy ;;
    auto/auto|auto/on-change|auto/claude|auto/bash) check_tool claude ;;
    *) missing_part owner "HARNESS_OWNER_CLI must be bash, on-change, auto, agy or claude (got $HARNESS_OWNER_CLI)" \
         'export HARNESS_OWNER_CLI=on-change' ;;
  esac
  check_github
  check_lead
  if [ "$controls_provider" = agy ] || [ "$controls_provider/$HARNESS_OWNER_CLI" = auto/agy ]; then
    check_owner_files .agents/agents/harness-owner.md .agents/hooks.json architecture/owner/agy-settings.json
  fi
  if [ "$controls_provider" != agy ]; then
    check_owner_files .claude/agents/harness-owner.md architecture/owner/settings.json
  fi
  IFS=' ' read -r -a lanes <<< "$HARNESS_LANES"
  for name in "${lanes[@]}"; do
    if stopped=$(stopped_on "$name"); then
      printf 'note     lane %s: stopped by a person on %s\n' "$name" "$stopped"
    elif supervisor_pid "$name" >/dev/null; then
      printf 'ok       lane %s: running\n' "$name"
    elif [ -d "$harness_worktrees/$name" ]; then
      printf 'note     lane %s: not running\n' "$name"
    else
      printf 'note     lane %s: no worktree yet; up makes it\n' "$name"
    fi
  done
  check_state
  if [ "$missing" -gt 0 ]; then
    printf 'doctor: %s missing\n' "$missing"
    return 1
  fi
  echo 'doctor: ready'
}

up_part() {
  local name=$1 tool=$2 output code=0
  shift 2
  output=$("$BASH" "$architecture/$tool" "$@" 2>&1) || code=$?
  if [ "$tool" = lane.sh ]; then
    sed -n '/^lane: [0-9][0-9]* leftover Nix build folders; /p' <<< "$output"
  fi
  if [ "$code" = 0 ]; then
    case "${output%%$'\n'*}" in
      "$name already runs."|'host-series already runs'|'gate-times is running'|'owner loop already runs')
        printf '%s: already runs\n' "$name" ;;
      "$name: stopped by a person on "*|"$name: the time window ended at "*) printf '%s\n' "$output" ;;
      *) printf '%s: started\n' "$name" ;;
    esac
  else
    printf '%s: FAILED: %s\n' "$name" "$(last_line <<< "$output")"
    result=1
  fi
}

usage() {
  echo 'usage: harness.sh up [--for <duration> | --until <HH:MM>] [--daily <duration>] [--provider auto|claude|agy]|status|doctor|--where' >&2
  exit 2
}

result=0 window_flag='' window_value='' daily_value='' provider_value=''
if [ "${1:-}" = up ]; then
  shift
  while [ "$#" -gt 0 ]; do
    [ -n "${2:-}" ] || usage
    case "$1" in
      --for|--until) [ -z "$window_flag" ] || usage; window_flag=$1 window_value=$2 ;;
      --daily) [ -z "$daily_value" ] || usage; daily_value=$2 ;;
      --provider) [ -z "$provider_value" ] || usage; provider_value=$2 ;;
      *) usage ;;
    esac
    shift 2
  done
  set -- up
fi
case "${1:-}:$#" in
  --where:1) show_paths ;;
  doctor:1) doctor ;;
  up:1)
    if [ "$harness_role" = owner ]; then controls_plan "$window_flag" "$window_value" "$daily_value" "$provider_value" || exit; fi
    doctor || exit 1
    [ "$harness_role" = owner ] || exit 0
    clear=0; [ -n "$window_flag" ] || clear=1
    write_controls harness "$clear" || exit
    mkdir -p -- "$harness_worktrees"
    IFS=' ' read -r -a lanes <<< "$HARNESS_LANES"
    for lane in "${lanes[@]}"; do
      up_part "$lane" lane.sh start "$lane" --unless-stopped
    done
    up_part host-series host-series.sh start "$harness_state" "$harness_worktrees"
    up_part gate-times gate-times.sh start "$harness_state" "$harness_worktrees"
    up_part owner-loop owner/session.sh loop start --keep-window
    ;;
  status:1)
    "$BASH" "$architecture/lane.sh" status || result=1
    "$BASH" "$architecture/host-series.sh" status "$harness_state" || result=1
    "$BASH" "$architecture/gate-times.sh" status "$harness_state" "$harness_worktrees" || result=1
    "$BASH" "$architecture/owner/session.sh" loop status || result=1
    if owner_holder; then
      printf 'owner: %s holds the lock (process %s)\n' "$holder_kind" "$holder_pid"
    else
      echo 'owner: no lock holder'
    fi
    ;;
  *) usage ;;
esac
exit "$result"
