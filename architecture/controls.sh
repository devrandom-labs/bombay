# shellcheck shell=bash
# The time window, the daily cap and the provider pin of this repository's runs
# (#968). One file holds them: $harness_state/run.controls. Only an explicit --for,
# --until, --daily or --provider writes it, and every lane, the owner loop and
# budget.sh read it again at each decision. No process keeps a copy or passes one on, so a restart from any shell
# and a running supervisor always see the same controls. A start by lane.sh or
# harness.sh writes HARNESS_DAILY_RUNTIME once, when the file has no cap yet.
# start-common.sh and run.sh source this file once the state folder is known.
# It writes nothing on load. Lines of other keys in the file stay as they are.
controls_state=${harness_state:-${HARNESS_STATE:-}}
controls_file=$controls_state/run.controls
controls_deadline='' controls_daily='' controls_daily_s=0 controls_provider=auto controls_changes=()
# The controls that a supervisor with this file follows. It records them, and
# controls_read_by reads this line, so it stays one literal.
# shellcheck disable=SC2034 # run.sh records it.
controls_keys='deadline daily provider'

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

# Checks a provider pin and prints it. auto is no pin.
controls_resolve_provider() {
  case "$1" in
    auto|claude|agy) printf '%s\n' "$1" ;;
    *) controls_fail "$1 is not a provider; use auto, claude or agy" ;;
  esac
}

# Sets controls_changes to the lines that the flags of one command write. It
# checks every flag before the command writes anything.
controls_plan() { # --for|--until or empty, its value, value of --daily or empty, of --provider or empty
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
  if [ -n "${4:-}" ]; then
    value=$(controls_resolve_provider "$4") || return
    controls_changes+=("provider=$value")
  fi
  # A control that no flag replaces has to be readable.
  if [ "${#controls_changes[@]}" -gt 0 ]; then controls_read "${controls_changes[@]}"; fi
}

# Sets controls_deadline and controls_daily, empty without one, controls_daily_s,
# 0 without a cap, and controls_provider, auto without a pin. A control that
# cannot be read is an error and never an open end: it bounds what the runs may spend.
# With the lines that a command is about to write, it reads the file as they will leave it.
controls_read() { # <key>=<value>...
  local text='' pin=''
  controls_deadline='' controls_daily='' controls_daily_s=0 controls_provider=auto
  if [ -n "$controls_state" ] && [ -e "$controls_file" ]; then
    text=$(cat -- "$controls_file") || { controls_fail "cannot read $controls_file"; return; }
  fi
  if [ "$#" -gt 0 ]; then text=$text$'\n'$(printf '%s\n' "$@"); fi
  # No here-string: bash can put it in a temporary file, and on a full disk the
  # loop over it would then read nothing, which looks like no deadline.
  # The last line of a key counts.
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
         return
       } ;;
  esac
  case "$text" in
    *$'\n'provider=*) pin=${text##*$'\n'provider=} pin=${pin%%$'\n'*} ;;
  esac
  case "$pin" in
    ''|auto) ;;
    claude|agy) controls_provider=$pin ;;
    *) controls_fail "$controls_file holds an invalid provider: $pin" ;;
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
  printf 'controls: deadline=%s daily=%s provider=%s; running lanes and the owner loop take them at their next pass\n' \
    "$at" "$controls_daily" "$controls_provider"
}

# Prints the provider whose program the first word of a lead command names.
lead_provider_of() { # command
  local first
  read -r first _ <<< "$1"
  case "${first##*/}" in
    claude) echo claude ;;
    agy|antigravity) echo agy ;;
    *) echo custom ;;
  esac
}

# Whether the pin of the last read lets a session of <provider> start.
controls_pin_allows() { # provider
  [ "$controls_provider" = auto ] || [ "$controls_provider" = "$1" ]
}

# Prints the name of the variable with the lead command under the pin of the last
# read: STEP_LEAD while the pin allows it, else the lead of this project for the
# pinned provider. It never replaces a command of neither provider.
controls_lead_var() {
  local own var=STEP_LEAD
  own=$(lead_provider_of "${STEP_LEAD:-}")
  if ! controls_pin_allows "$own"; then
    if [ -n "${STEP_LEAD:-}" ] && [ "$own" = custom ]; then
      controls_fail "pinned to $controls_provider; STEP_LEAD is not a claude or agy command"
      return
    fi
    if [ "$controls_provider" = claude ]; then var=HARNESS_LEAD; else var=HARNESS_AGY_LEAD; fi
    own=${!var:-}
    if [ "$(lead_provider_of "$own")" != "$controls_provider" ]; then
      controls_fail "pinned to $controls_provider; $var does not start $controls_provider"
      return
    fi
  fi
  printf '%s\n' "$var"
}

# Writes programs that refuse in place of the other provider, and prints their folder.
controls_shims() {
  local folder=$controls_state/pin-bin/$controls_provider other=claude name text next names=(claude)
  if [ "$controls_provider" = claude ]; then other=agy names=(agy antigravity); fi
  # The words of the refusal by budget.sh, on which a lead ends its step.
  text="#!/bin/sh
echo 'budget: $other refused: pinned to $controls_provider' >&2
exit 75"
  if [ -n "$controls_state" ] && (umask 077; mkdir -p -- "$folder"); then
    for name in "${names[@]}"; do
      if [ -x "$folder/$name" ] && [ "$(cat -- "$folder/$name")" = "$text" ]; then continue; fi
      if ! { next=$(mktemp "$folder/.$name.XXXXXX") && printf '%s\n' "$text" > "$next" &&
        chmod 755 "$next" && mv -f -- "$next" "$folder/$name"; }; then
        controls_fail "cannot write $folder/$name"
        return
      fi
    done
    printf '%s\n' "$folder"
    return
  fi
  controls_fail "cannot write the provider pin in ${controls_state:-the missing state folder}"
}

# Prints PATH without the programs of a pin, which a pinned session leaves to all it starts.
controls_clean_path() {
  local rest=$PATH: entry path=''
  while [ -n "$rest" ]; do
    entry=${rest%%:*} rest=${rest#*:}
    case "$entry" in "$controls_state"/pin-bin/*) ;; *) path=$path:$entry ;; esac
  done
  printf '%s\n' "${path#:}"
}

# Prints the PATH of a session that the harness starts under the pin of the last read.
controls_path() {
  local path folder
  path=$(controls_clean_path)
  if [ "$controls_provider" != auto ]; then
    folder=$(controls_shims) || return
    path=$folder:$path
  fi
  printf '%s\n' "$path"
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
