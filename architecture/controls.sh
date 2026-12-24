# shellcheck shell=bash
# The time window of this repository's runs (#968). One file holds the
# deadline: $harness_state/run.controls. Only an explicit --for or --until
# writes it, and every lane and the owner loop read it again at each decision.
# No process keeps a copy or passes one on, so a restart from any shell and a
# running supervisor always see the same window.
# start-common.sh and run.sh source this file once the state folder is known.
# It writes nothing on load. Lines of other keys in the file stay as they are.
controls_state=${harness_state:-${HARNESS_STATE:-}}
controls_file=$controls_state/run.controls
controls_deadline=''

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

# Prints the next local <HH:MM> strictly after <now>. It counts from midnight in
# seconds, so a clock change in between moves it by that hour (accepted limit).
controls_clock() { # HH:MM, now
  local clock epoch
  if ! [[ $1 =~ ^([01][0-9]|2[0-3]):([0-5][0-9])$ ]]; then
    controls_fail "$1 is not a time from 00:00 to 23:59"
    return
  fi
  clock=$(format_epoch "$2" '+%H:%M:%S') || return
  epoch=$(($2 - 10#${clock:0:2} * 3600 - 10#${clock:3:2} * 60 - 10#${clock:6:2} +
    10#${1:0:2} * 3600 + 10#${1:3:2} * 60))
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

# Sets controls_deadline, empty without one. A window that cannot be read is an
# error and never an open end: it bounds what the runs may spend.
controls_read() {
  local text
  controls_deadline=''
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
  fi
}

# Whether the deadline of the last read is <seconds> away or less.
controls_expired() {
  local now
  [ -n "$controls_deadline" ] && now=$(controls_now) && [ "$((controls_deadline - now))" -le "$1" ]
}

# Call with controls.control locked. A reader sees the old or the new file.
controls_replace() { # deadline, or empty
  local next
  next=$(mktemp "$controls_file.XXXXXX") || return 1
  if { [ ! -e "$controls_file" ] || sed '/^deadline=/d' "$controls_file"; } > "$next" &&
    printf 'deadline=%s\n' "$1" >> "$next" && mv -f -- "$next" "$controls_file"; then return 0; fi
  rm -f -- "$next"
  return 1
}

controls_save() { # deadline, or empty
  if [ -z "$controls_state" ]; then controls_fail 'set HARNESS_STATE to keep a time window'; return; fi
  if (umask 077; mkdir -p -- "$controls_state") &&
    (control_lock 6 && controls_replace "$1") 6>> "$controls_state/controls.control"; then return 0; fi
  controls_fail "cannot write $controls_file"
}

# Ends a window that is over, for a start by a person. The second read, under
# the lock, keeps a window that another command has set in the meantime.
controls_clear_expired() { # seconds
  controls_read || return
  controls_expired "$1" || return 0
  if (
    control_lock 6 && controls_read || exit 1
    ! controls_expired "$1" || controls_replace ''
  ) 6>> "$controls_state/controls.control"; then controls_read; return; fi
  controls_fail "cannot write $controls_file"
}

controls_report() { # deadline, or empty
  local at=none
  if [ -n "$1" ]; then at=$(format_epoch "$1" '+%Y-%m-%d %H:%M') || return; fi
  printf 'controls: deadline=%s; running lanes and the owner loop take it at their next pass\n' "$at"
}
