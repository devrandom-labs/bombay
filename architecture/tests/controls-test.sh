#!/usr/bin/env bash
# Self-test of the run controls: durations, clock times, the daily cap and the file.
set -euo pipefail
architecture=$(cd -- "$(dirname -- "$0")/.." && pwd -P)
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
unset HARNESS_DAILY_RUNTIME RUN_NOW RUN_CLOCK RUN_MIN_SESSION STEP_LIMIT HARNESS_STATE harness_state
export TZ=UTC LC_ALL=C
harness_state="$work/state folder"
# shellcheck source=architecture/controls.sh
. "$architecture/controls.sh"

fail() { printf 'controls-test: %s\n' "$*" >&2; exit 1; }
expect() { [ "$2" = "$1" ] || fail "$3: got <$2>, wanted <$1>"; }
refused() { # message, command...
  local message=$1 code=0 output
  shift
  output=$("$@" 2>&1) || code=$?
  expect 2 "$code" "exit of $*"
  expect "controls: $message" "$output" "$*"
}

for pair in 1m=60 90m=5400 1h=3600 1h30m=5400 9999m=599940 999h=3596400; do
  expect "${pair#*=}" "$(controls_duration "${pair%=*}")" "duration ${pair%=*}"
done
for bad in '' 0 0m 0h 01m 90 h m 1h1h 1m1h 1000h 10000m 999h1m 999h9999m -1h ' 1h' 1.5h; do
  refused "$bad is not a duration from 1m to 999h, such as 90m or 1h30m" controls_duration "$bad"
done

# 2026-11-20 12:59:00 UTC.
noon=1795179540
expect "$((noon + 60))" "$(controls_clock 13:00 "$noon")" 'a time later today'
expect "$((noon + 60 + 86400))" "$(controls_clock 13:00 "$((noon + 60))")" 'the present minute is tomorrow'
expect "$((noon + 59 + 1))" "$(controls_clock 13:00 "$((noon + 59))")" 'one second before'
expect "$((noon - 12 * 3600 - 59 * 60 + 86400))" "$(controls_clock 00:00 "$noon")" 'midnight'
expect "$((noon - 4 * 3600 - 50 * 60 + 86400))" "$(controls_clock 08:09 "$noon")" 'digits 8 and 9 after a zero'
expect "$((noon + 60))" "$(TZ=LOCAL-1 controls_clock 14:00 "$noon")" 'local time'
for bad in '' 24:00 12:60 1:00 0100 12:00:00 noon; do
  refused "$bad is not a time from 00:00 to 23:59" controls_clock "$bad" "$noon"
done

expect 900 "$(controls_min_seconds)" 'the default session'
expect 60 "$(STEP_LIMIT=1 controls_min_seconds)" 'a session limit below it'
expect 900 "$(STEP_LIMIT=0 controls_min_seconds)" 'no session limit'
expect 15 "$(RUN_CLOCK=1 controls_min_seconds)" 'the test unit'
for bad in 0 x; do
  RUN_MIN_SESSION=$bad refused 'RUN_MIN_SESSION and STEP_LIMIT must be whole numbers of minutes' controls_min_seconds
done

export BUDGET_NOW=$noon
expect "$((noon + 7200))" "$(controls_resolve --for 2h)" 'resolve --for'
expect "$((noon + 3660))" "$(controls_resolve --until 14:00)" 'resolve --until'
expect "$((noon + 960))" "$(controls_resolve --for 16m)" 'just over one session'
expect '' "$(controls_resolve --for 0)" 'clear with --for'
expect '' "$(controls_resolve --until -)" 'clear with --until'
refused 'the window is already over: --for 15m leaves no time for a session' controls_resolve --for 15m
refused 'the window is already over: --until 13:00 leaves no time for a session' controls_resolve --until 13:00
[ ! -e "$harness_state" ] || fail 'resolving wrote the state folder'

controls_read
expect '' "$controls_deadline" 'no file'
controls_clear_expired 0
[ ! -e "$harness_state" ] || fail 'a read wrote the state folder'
controls_save "deadline=$((noon + 7200))"
controls_read
expect "$((noon + 7200))" "$controls_deadline" 'saved deadline'
report() { printf 'controls: deadline=%s daily=%s provider=auto; running lanes and the owner loop take them at their next pass' "$@"; }
expect "$(report '2026-11-20 14:59' none)" "$(controls_report)" 'report of a deadline'
controls_save deadline= daily=90m
expect "$(report none 90m)" "$(controls_report)" 'report of a cap'
controls_save daily=0
expect "$(report none none)" "$(controls_report)" 'empty report'
rm "$controls_file"
controls_state='' refused 'set HARNESS_STATE to keep run controls' controls_save "deadline=$noon"

# The threshold is inclusive, and a clear leaves a longer window alone.
controls_save "deadline=$((noon + 900))"
controls_clear_expired 899
expect "$((noon + 900))" "$controls_deadline" 'a window above the threshold'
controls_clear_expired 900
expect '' "$controls_deadline" 'a window at the threshold'

# Lines of other keys stay, also when several writers overlap.
printf 'provider=agy\ndeadline=%s\ndaily=2h\n' "$noon" > "$controls_file"
writers=()
for offset in 1 2 3 4 5 6 7 8; do controls_save "deadline=$((noon + offset))" & writers+=("$!"); done
for writer in "${writers[@]}"; do wait "$writer" || fail 'a concurrent save failed'; done
expect $'provider=agy\ndaily=2h' "$(sed '$d' "$controls_file")" 'other keys'
controls_read
[ "$controls_deadline" -gt "$noon" ] && [ "$controls_deadline" -le "$((noon + 8))" ] || fail "torn deadline $controls_deadline"
expect $'controls.control\nrun.controls' "$(ls "$harness_state")" 'leftover files'

# A save waits for a writer that has read the file and not yet written it. The
# pause gives a save without the lock the time to finish, and so to be lost.
(
  control_lock 6
  text=$(sed 's/^daily=.*/daily=4h/' "$controls_file")
  : > "$work/read"
  sleep 0.5
  printf '%s\n' "$text" > "$controls_file"
) 6>> "$harness_state/controls.control" &
holder=$!
until [ -e "$work/read" ]; do sleep 0.01; done
controls_save "deadline=$((noon + 60))"
wait "$holder"
expect $'provider=agy\ndaily=4h\ndeadline='"$((noon + 60))" "$(cat "$controls_file")" 'a save during another write'

# A clear that waits for the lock must keep the window that the holder sets.
controls_save "deadline=$noon"
mkfifo "$work/release"
(
  control_lock 6
  : > "$work/locked"
  read -r _ < "$work/release"
  controls_replace "deadline=$((noon + 7200))"
) 6>> "$harness_state/controls.control" &
holder=$!
until [ -e "$work/locked" ]; do sleep 0.01; done
(
  controls_now() { : > "$work/compared"; printf '%s\n' "$noon"; }
  controls_clear_expired 0
) &
clearer=$!
until [ -e "$work/compared" ]; do sleep 0.01; done
# The pause gives a clear without the lock the time to finish.
sleep 0.3
controls_read
expect "$noon" "$controls_deadline" 'a clear before the lock is free'
echo > "$work/release"
wait "$holder"
wait "$clearer"
controls_read
expect "$((noon + 7200))" "$controls_deadline" 'a window set while a clear waited'

# On a full disk bash cannot make a temporary file. Text longer than a pipe
# holds makes every bash version need one for a here-string.
printf 'other=%0100000d\ndeadline=%s\n' 0 "$noon" > "$controls_file"
expect "$noon" "$(trap '' XFSZ; ulimit -f 0; controls_read; printf %s "$controls_deadline")" 'a read on a full disk'

# The daily cap. A plan checks every flag of a command before the command writes.
rm "$controls_file"
expect "$((noon - 12 * 3600 - 59 * 60))" "$(controls_midnight "$noon")" 'the start of the day'
expect "$((noon - 13 * 3600 - 59 * 60))" "$(TZ=LOCAL-1 controls_midnight "$noon")" 'the start of the local day'
controls_plan --for 2h 1h30m
expect "deadline=$((noon + 7200)) daily=1h30m" "${controls_changes[*]}" 'a plan of both flags'
controls_plan '' '' 0
expect 'daily=0' "${controls_changes[*]}" 'a plan that ends the cap'
controls_plan '' '' ''
expect 0 "${#controls_changes[@]}" 'a plan of no flag'
controls_plan '' '' 15m
expect 'daily=15m' "${controls_changes[*]}" 'a cap of exactly one session'
refused 'a daily cap of 14m leaves no time for a session' controls_plan --for 2h 14m
refused '2 is not a duration from 1m to 999h, such as 90m or 1h30m' controls_plan --for 2h 2
[ ! -e "$controls_file" ] || fail 'a plan wrote the controls file'
controls_read
expect '0,' "$controls_daily_s,$controls_daily" 'no file, no cap'
for pair in 90m=5400 999h=3596400 0=0 =0; do
  controls_save "deadline=$noon" "daily=${pair%=*}"
  controls_read
  expect "$noon,${pair#*=}" "$controls_deadline,$controls_daily_s" "the cap ${pair%=*}"
done
expect $'deadline='"$noon"$'\ndaily=' "$(cat "$controls_file")" 'one line for each control'

# One flag leaves the other control as it is, so that one has to be readable.
for line in daily=often deadline=soon; do
  controls_save "$line"
  what="invalid deadline: soon" flags=('' '' 3h)
  if [ "$line" = daily=often ]; then what="invalid daily cap: often" flags=(--for 2h ''); fi
  refused "$controls_file holds an $what" controls_plan "${flags[@]}"
  controls_plan '' '' ''
  controls_plan --for 2h 3h
  controls_save 'deadline=' 'daily='
done
controls_save "deadline=$noon" daily=

# The default of the host fills an empty cap once; 0 is a cap that a person set.
HARNESS_DAILY_RUNTIME=3h controls_seed_daily
expect $'deadline='"$noon"$'\ndaily=3h' "$(cat "$controls_file")" 'the default of the host'
for kept in 3h 0 45m; do
  controls_save "daily=$kept"
  HARNESS_DAILY_RUNTIME=5h controls_seed_daily
  expect "daily=$kept" "$(grep '^daily=' "$controls_file")" "the default after the cap $kept"
done
rm "$controls_file"
HARNESS_DAILY_RUNTIME='' controls_seed_daily
[ ! -e "$controls_file" ] || fail 'an empty default wrote the file'
HARNESS_DAILY_RUNTIME=5 refused '5 is not a duration from 1m to 999h, such as 90m or 1h30m' controls_seed_daily
[ ! -e "$controls_file" ] || fail 'an invalid default wrote the file'

# The provider pin.
controls_plan '' '' '' agy
expect 'provider=agy' "${controls_changes[*]}" 'a plan of a pin'
controls_plan --for 2h 1h claude
expect "deadline=$((noon + 7200)) daily=1h provider=claude" "${controls_changes[*]}" 'a plan of every flag'
for bad in gemini Claude 'agy claude' none; do
  refused "$bad is not a provider; use auto, claude or agy" controls_plan --for 2h '' "$bad"
done
[ ! -e "$controls_file" ] || fail 'a plan of a pin wrote the controls file'
controls_read
expect auto "$controls_provider" 'no file is no pin'
export HARNESS_LEAD='claude -p project' HARNESS_AGY_LEAD='/opt/bin/agy project'
lead_is() { # wanted variable, provider, STEP_LEAD
  controls_save "provider=$2"
  controls_read
  expect "$1" "$(STEP_LEAD=$3 controls_lead_var)" "the lead under $2 for <$3>"
}
lead_is STEP_LEAD auto 'claude -p x'
lead_is STEP_LEAD auto 'agy x'
lead_is STEP_LEAD auto 'bash lead.sh'
lead_is STEP_LEAD claude '/usr/bin/claude -p x'
lead_is HARNESS_LEAD claude 'agy x'
lead_is HARNESS_LEAD claude 'antigravity x'
lead_is HARNESS_LEAD claude ''
lead_is STEP_LEAD agy 'agy x'
lead_is STEP_LEAD agy 'antigravity x'
lead_is HARNESS_AGY_LEAD agy 'claude -p x'
lead_is HARNESS_AGY_LEAD agy ''
STEP_LEAD='bash lead.sh' refused 'pinned to agy; STEP_LEAD is not a claude or agy command' controls_lead_var
HARNESS_AGY_LEAD='claude -p' STEP_LEAD='claude -p x' refused 'pinned to agy; HARNESS_AGY_LEAD does not start agy' controls_lead_var
allows() { local code=0; controls_pin_allows "$2" || code=$?; expect "$1" "$code" "$controls_provider allows $2"; }
allows 0 agy; allows 1 claude; allows 1 custom

# The PATH of a session starts with programs that refuse the other provider.
bins=$controls_state/pin-bin
shim() { # name, provider it refuses, pin
  local code=0 output
  output=$("$bins/$3/$1" -p x 2>&1) || code=$?
  expect "75 budget: $2 refused: pinned to $3" "$code $output" "the $1 of $3"
}
expect "$bins/agy:$PATH" "$(controls_path)" 'the folder of the pin is first'
expect "$bins/agy::/a::$PATH:" "$(PATH=":/a::$PATH:"; controls_path)" 'empty entries stay'
shim claude claude agy
expect claude "$(ls -A "$bins/agy")" 'the programs of the pin agy'
before=$(ls -i "$bins/agy/claude")
controls_path > /dev/null
expect "$before" "$(ls -i "$bins/agy/claude")" 'an unchanged program is not written again'
printf '#!/bin/sh\nexit 0\n' > "$bins/agy/claude"
controls_path > /dev/null
shim claude claude agy
chmod 644 "$bins/agy/claude"
controls_path > /dev/null
shim claude claude agy
pinned=$(controls_path)
controls_save provider=claude
controls_read
# A PATH that an earlier pinned session left keeps nothing of that pin.
expect "$bins/claude:$PATH" "$(PATH=$pinned; controls_path)" 'the PATH of the other pin'
expect 'agy antigravity' "$(ls -A "$bins/claude" | tr '\n' ' ' | sed 's/ $//')" 'the programs of the pin claude'
shim agy agy claude
shim antigravity agy claude
controls_save provider=auto
controls_read
expect "$PATH" "$(PATH=$pinned; controls_path)" 'the PATH without a pin'
expect "$PATH" "$(controls_path)" 'an ordinary PATH'
(
  controls_state='' controls_provider=agy
  refused 'cannot write the provider pin in the missing state folder' controls_path
)
expect 'controls: deadline=none daily=none provider=auto; running lanes and the owner loop take them at their next pass' "$(controls_report)" 'report of no pin'
controls_save provider=agy
expect 'controls: deadline=none daily=none provider=agy; running lanes and the owner loop take them at their next pass' "$(controls_report)" 'report of a pin'
rm "$controls_file"

# A supervisor follows the controls that its own controls.sh names.
mkdir "$work/old" "$work/first"
echo '# no controls' > "$work/old/run.sh"
echo '. controls.sh' > "$work/first/run.sh"
echo '# the first one names none' > "$work/first/controls.sh"
follows() { local want=$1 code=0; shift; controls_read_by "$@" || code=$?; expect "$want" "$code" "$*"; }
follows 1 "$work/old/run.sh"
follows 1 "$work/none/run.sh"
follows 0 "$work/first/run.sh"
follows 0 "$work/first/run.sh" deadline
follows 1 "$work/first/run.sh" daily
follows 1 "$work/first/run.sh" deadline daily
follows 0 "$architecture/run.sh" deadline daily
follows 0 "$architecture/run.sh" deadline daily provider
follows 1 "$architecture/run.sh" deadline daily provider unknown

# A control that cannot be read is an error, not an open end.
for bad in x 0 -5 12.5 1234567890123; do
  printf 'deadline=%s\n' "$bad" > "$controls_file"
  refused "$controls_file holds an invalid deadline: $bad" controls_read
  refused "$controls_file holds an invalid deadline: $bad" controls_clear_expired 0
done
for bad in x 5 0m 1000h ' 2h'; do
  printf 'daily=%s\n' "$bad" > "$controls_file"
  refused "$controls_file holds an invalid daily cap: $bad" controls_read
done
for bad in x Claude 'agy ' 'claude agy'; do
  printf 'provider=%s\n' "$bad" > "$controls_file"
  refused "$controls_file holds an invalid provider: $bad" controls_read
done
echo 'controls-test: durations, clock times, the file, its lock, the daily cap, the provider pin and invalid controls pass'
