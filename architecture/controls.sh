# shellcheck shell=bash
# The time window and the daily cap of this repository's runs (#968). One file
# holds both: $harness_state/run.controls. Only an explicit --for, --until or
# --daily writes it, and every lane and the owner loop read it again at each
# decision. No process keeps a copy or passes one on, so a restart from any shell
# and a running supervisor always see the same controls. A start by lane.sh or
# harness.sh writes HARNESS_DAILY_RUNTIME once, when the file has no cap yet.
# start-common.sh and run.sh source this file once the state folder is known.
# It writes nothing on load. Lines of other keys in the file stay as they are.
controls_state=${harness_state:-${HARNESS_STATE:-}}
controls_file=$controls_state/run.controls
controls_deadline='' controls_daily='' controls_daily_s=0 controls_changes=()
# The controls that a supervisor with this file follows. It records them, and
# controls_read_by reads this line, so it stays one literal.
# shellcheck disable=SC2034 # run.sh records it.
controls_keys='deadline daily'

# The kernel drops the lock with its holder, so no stale lock can stay behind.
control_lock() {
  if [[ $OSTYPE == darwin* ]]; then /usr/bin/lockf -s "$1"
  else flock -x "$1"; fi
}

process_started() {
  [[ $1 =~ ^[1-9][0-9]*$ ]] && env LC_ALL=C TZ=UTC ps -p "$1" -o lstart= 2>/dev/null
}

format_epoch() {
  date -d "@$1" "$2" 2>/dev/null || date -r "$1" "$2"
}

controls_fail() {
  printf 'controls: %s\n' "$*" >&2
  return 2
}

# RUN_NOW and BUDGET_NOW are the test clocks of run.sh and budget.sh.
controls_now() {
  if [ -n "${RUN_NOW:-}" ]; then $RUN_NOW
  elif [ -n "${BUDGET_NOW:-}" ]; then printf '%s\n' "$BUDGET_NOW"
  else date +%s; fi
}

# Prints the seconds of <hours>h, <minutes>m or <hours>h<minutes>m, from one minute to 999h.
controls_duration() {
  local seconds=0
  if [ -n "$1" ] && [[ $1 =~ ^(([1-9][0-9]{0,2})h)?(([1-9][0-9]{0,3})m)?$ ]]; then
    seconds=$((${BASH_REMATCH[2]:-0} * 3600 + ${BASH_REMATCH[4]:-0} * 60))
  fi
  if [ "$seconds" -lt 60 ] || [ "$seconds" -gt 3596400 ]; then
    controls_fail "$1 is not a duration from 1m to 999h, such as 90m or 1h30m"
    return
  fi
  printf '%s\n' "$seconds"
}

# Prints the start of the local day of <now>. It counts back in seconds, so on
# the day of a clock change it is off by that hour (accepted limit).
controls_midnight() { # now
  local clock
  clock=$(format_epoch "$1" '+%H:%M:%S') || return
  printf '%s\n' "$(($1 - 10#${clock:0:2} * 3600 - 10#${clock:3:2} * 60 - 10#${clock:6:2}))"
}

# Prints the next local <HH:MM> strictly after <now>.
controls_clock() { # HH:MM, now
  local midnight epoch
  if ! [[ $1 =~ ^([01][0-9]|2[0-3]):([0-5][0-9])$ ]]; then
    controls_fail "$1 is not a time from 00:00 to 23:59"
    return
  fi
  midnight=$(controls_midnight "$2") || return
  epoch=$((midnight + 10#${1:0:2} * 3600 + 10#${1:3:2} * 60))
  if [ "$epoch" -le "$2" ]; then epoch=$((epoch + 86400)); fi
  printf '%s\n' "$epoch"
}

# The seconds a lead session needs. A window with no more than this left is over.
controls_min_seconds() {
  local minutes=${RUN_MIN_SESSION:-15} limit=${STEP_LIMIT:-120}
  if ! [[ $minutes =~ ^[1-9][0-9]{0,3}$ && $limit =~ ^(0|[1-9][0-9]{0,5})$ ]]; then
    controls_fail 'RUN_MIN_SESSION and STEP_LIMIT must be whole numbers of minutes'
    return
  fi
  # timeout reads 0 as no limit.
  if [ "$limit" -gt 0 ] && [ "$limit" -lt "$minutes" ]; then minutes=$limit; fi
  printf '%s\n' "$((minutes * ${RUN_CLOCK:-60}))"
}

# Prints the deadline of a flag, or an empty line for --for 0 and --until -,
# which clear it. Writes nothing.
controls_resolve() { # --for|--until, value
  local now seconds deadline least
  case "$1 $2" in '--for 0' | '--until -') echo; return ;; esac
  now=$(controls_now) || return 2
  if [ "$1" = --for ]; then
    seconds=$(controls_duration "$2") || return
    deadline=$((now + seconds))
  else
    deadline=$(controls_clock "$2" "$now") || return
  fi
  least=$(controls_min_seconds) || return
  if [ "$((deadline - now))" -le "$least" ]; then
    controls_fail "the window is already over: $1 $2 leaves no time for a session"
    return
  fi
  printf '%s\n' "$deadline"
}

# Checks a daily cap and prints it as the file holds it. 0 is no cap.
controls_resolve_daily() { # duration, or 0
  local seconds least
  if [ "$1" != 0 ]; then
    seconds=$(controls_duration "$1") && least=$(controls_min_seconds) || return
    if [ "$seconds" -lt "$least" ]; then
      controls_fail "a daily cap of $1 leaves no time for a session"
      return
    fi
  fi
  printf '%s\n' "$1"
}

# Sets controls_changes to the lines that the flags of one command write. It
# checks every flag before the command writes anything.
controls_plan() { # --for|--until or empty, its value, value of --daily or empty
  local value
  controls_changes=()
  if [ -n "$1" ]; then
    value=$(controls_resolve "$1" "$2") || return
    controls_changes+=("deadline=$value")
  fi
  if [ -n "$3" ]; then
    value=$(controls_resolve_daily "$3") || return
    controls_changes+=("daily=$value")
  fi
  # A control that no flag replaces has to be readable.
  if [ "${#controls_changes[@]}" -eq 0 ] || [ "${controls_changes[*]%%=*}" = "$controls_keys" ]; then return 0; fi
  controls_read
}

# Sets controls_deadline and controls_daily, empty without one, and
# controls_daily_s, 0 without a cap. A control that cannot be read is an error
# and never an open end: it bounds what the runs may spend.
controls_read() {
  local text
  controls_deadline='' controls_daily='' controls_daily_s=0
  if [ -z "$controls_state" ] || [ ! -e "$controls_file" ]; then return 0; fi
  text=$(cat -- "$controls_file") || { controls_fail "cannot read $controls_file"; return; }
  # No here-string: bash can put it in a temporary file, and on a full disk the
  # loop over it would then read nothing, which looks like no deadline.
  text=$'\n'$text$'\n'
  case "$text" in
    *$'\n'deadline=*) controls_deadline=${text##*$'\n'deadline=} controls_deadline=${controls_deadline%%$'\n'*} ;;
  esac
  if ! [[ $controls_deadline =~ ^([1-9][0-9]{0,11})?$ ]]; then
    controls_fail "$controls_file holds an invalid deadline: $controls_deadline"
    return
  fi
  case "$text" in
    *$'\n'daily=*) controls_daily=${text##*$'\n'daily=} controls_daily=${controls_daily%%$'\n'*} ;;
  esac
  case "$controls_daily" in
    ''|0) ;;
    *) controls_daily_s=$(controls_duration "$controls_daily" 2>/dev/null) || {
         controls_daily_s=0
         controls_fail "$controls_file holds an invalid daily cap: $controls_daily"
       } ;;
  esac
}

# Whether the deadline of the last read is <seconds> away or less.
controls_expired() {
  local now
  [ -n "$controls_deadline" ] && now=$(controls_now) && [ "$((controls_deadline - now))" -le "$1" ]
}

# Call with controls.control locked. A reader sees the old or the new file.
controls_replace() { # <key>=<value>...
  local next change drop=()
  for change in "$@"; do drop+=(-e "/^${change%%=*}=/d"); done
  next=$(mktemp "$controls_file.XXXXXX") || return 1
  if { [ ! -e "$controls_file" ] || sed "${drop[@]}" "$controls_file"; } > "$next" &&
    printf '%s\n' "$@" >> "$next" && mv -f -- "$next" "$controls_file"; then return 0; fi
  rm -f -- "$next"
  return 1
}

controls_save() { # <key>=<value>...
  if [ -z "$controls_state" ]; then controls_fail 'set HARNESS_STATE to keep run controls'; return; fi
  if (umask 077; mkdir -p -- "$controls_state") &&
    (control_lock 6 && controls_replace "$@") 6>> "$controls_state/controls.control"; then return 0; fi
  controls_fail "cannot write $controls_file"
}

# Ends a window that is over, for a start by a person. The second read, under
# the lock, keeps a window that another command has set in the meantime.
controls_clear_expired() { # seconds
  controls_read || return
  controls_expired "$1" || return 0
  if (
    control_lock 6 && controls_read || exit 1
    ! controls_expired "$1" || controls_replace deadline=
  ) 6>> "$controls_state/controls.control"; then controls_read; return; fi
  controls_fail "cannot write $controls_file"
}

# Prints HARNESS_DAILY_RUNTIME, the default of the host, while the file has no
# cap. --daily 0 is a cap of its own, so the default does not come back after it.
controls_seed() {
  [ -n "${HARNESS_DAILY_RUNTIME:-}" ] || return 0
  controls_read || return
  [ -n "$controls_daily" ] || controls_resolve_daily "$HARNESS_DAILY_RUNTIME"
}

controls_seed_daily() {
  local value
  value=$(controls_seed) || return
  [ -n "$value" ] || return 0
  if (umask 077; mkdir -p -- "$controls_state") && (
    control_lock 6 && controls_read || exit 1
    [ -n "$controls_daily" ] || controls_replace "daily=$value"
  ) 6>> "$controls_state/controls.control"; then return 0; fi
  controls_fail "cannot write $controls_file"
}

controls_report() {
  local at=none
  controls_read || return
  if [ -n "$controls_deadline" ]; then at=$(format_epoch "$controls_deadline" '+%Y-%m-%d %H:%M') || return; fi
  [ "$controls_daily_s" -gt 0 ] || controls_daily=none
  printf 'controls: deadline=%s daily=%s; running lanes and the owner loop take them at their next pass\n' \
    "$at" "$controls_daily"
}

# Whether the supervisor file <run.sh> follows every named control. The first
# one with a controls.sh had no controls_keys and followed the deadline alone.
controls_read_by() { # run.sh, key...
  local runner=$1 key keys
  shift
  grep -q 'controls\.sh' "$runner" 2>/dev/null || return 1
  keys=$(sed -n "s/^controls_keys='\(.*\)'\$/\1/p" "${runner%/*}/controls.sh" 2>/dev/null) || keys=''
  for key in "$@"; do
    case " deadline $keys " in *" $key "*) ;; *) return 1 ;; esac
  done
}
