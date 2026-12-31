#!/usr/bin/env bash
set -euo pipefail
# No process of this suite may hold the caller's output: one that outlives its
# case would keep the gate open. The limit covers a block that no `ends` does.
if [ "${1:-}" != bounded ]; then
  # shellcheck source=architecture/tests/bounded.sh
  . "$(dirname -- "$0")/bounded.sh"
  bounded_run "${OWNER_SESSION_TEST_LIMIT:-900}" "$BASH" "$0" bounded
  exit
fi
# shellcheck source=architecture/tests/bounded.sh
. "$(dirname -- "$0")/bounded.sh"
bounded_track
# shellcheck source=architecture/tests/start-fixture.sh
. "$(dirname -- "$0")/start-fixture.sh"
fixture_init
fixture_session_commands
fixture_copy architecture/owner/session.sh
fixture_copy architecture/budget.sh
cat > "$checkout/architecture/owner/check.sh" <<'MEASURE'
printf 'tool: doctor\n'
# A person sets the window while the measurement runs.
if [ -n "${FIXTURE_NEW_DEADLINE:-}" ]; then echo "deadline=$FIXTURE_NEW_DEADLINE" > "$FIXTURE_CONTROLS"; fi
if [ "${FIXTURE_HOLD_MEASURE:-0}" = deaf ]; then
  trap '' TERM
  echo "$$" > "$FIXTURE/deaf-measure"
  exec 7<> "$FIXTURE/hold"
  read -r unused <&7
  exit 1
fi
if [ "${FIXTURE_HOLD_MEASURE:-0}" = orphan-group ]; then
  # Reparented before the stage ends, so no parent names it, but still in the group.
  ( (
    trap '' TERM
    exec 7<> "$FIXTURE/hold"
    echo "$BASHPID" > "$FIXTURE/orphan-measure"
    read -r unused <&7
  ) & )
  until [ -s "$FIXTURE/orphan-measure" ]; do sleep 0.05; done
  exec 7<> "$FIXTURE/hold"
  read -r unused <&7
  exit 1
fi
if [ "${FIXTURE_HOLD_MEASURE:-0}" = orphan-job ]; then
  # A tool in a group of its own that ends on TERM, after it left a member that
  # ignores TERM and is reparented.
  set -m
  (
    set +m
    ( (
      trap '' TERM
      exec 7<> "$FIXTURE/hold"
      echo "$BASHPID" > "$FIXTURE/orphan-member"
      read -r unused <&7
    ) & )
    until [ -s "$FIXTURE/orphan-member" ]; do sleep 0.05; done
    exec 7<> "$FIXTURE/hold"
    read -r unused <&7
  ) &
  echo "$!" > "$FIXTURE/orphan-job"
  echo "$$" > "$FIXTURE/orphan-stage"
  until [ -s "$FIXTURE/orphan-member" ]; do sleep 0.05; done
  wait
  exit 1
fi
if [ "${FIXTURE_HOLD_MEASURE:-0}" = orphan ]; then
  set -m
  (
    trap '' TERM
    exec 7<> "$FIXTURE/hold"
    echo ready > "$FIXTURE/orphan-measure-ready"
    read -r unused <&7
  ) &
  echo "$!" > "$FIXTURE/orphan-measure"
  echo "$$" > "$FIXTURE/orphan-parent"
  until [ -s "$FIXTURE/orphan-measure-ready" ]; do sleep 0.05; done
  wait
  exit 1
fi
if [ "${FIXTURE_HOLD_MEASURE:-0}" = 1 ]; then
  set -m
  (exec 7<> "$FIXTURE/hold"; read -r unused <&7) &
  tool=$!
  trap 'kill -TERM "$PPID"; kill -TERM "$tool"; wait "$tool"; touch "$FIXTURE/measuring-reaped"; exit 143' TERM
  echo "$tool" > "$FIXTURE/measuring-tool"
  wait "$tool"
  exit 1
fi
case ${FIXTURE_PARTIAL_MEASURE:-0} in
  1) echo 'check: measure ok; tools unfinished'; exit 1 ;;
  counts) echo 'check: measure ok; tools == tools run: 12 of 13; passed: 12; failed: 0; absent: 0 =='; exit 1 ;;
esac
printf 'check: measure ok; tools == tools run: 12 of 12; passed: 11; failed: 1 (doctor); absent: 0 ==\n'
exit 1
MEASURE
fixture_copy architecture/owner/agy-settings.json
mkdir -p "$checkout/.agents/agents"
fixture_copy .agents/agents/harness-owner.md
fixture_copy .agents/hooks.json
fixture_copy architecture/owner/settings.json
mkdir -p "$checkout/.claude/agents"
fixture_copy .claude/agents/harness-owner.md
session=$checkout/architecture/owner/session.sh
cleanup() {
  local code=$? file pid
  if [ "$code" != 0 ] && [ -r "$fixture/loop-launches" ]; then
    while IFS= read -r pid; do kill -TERM "$pid" 2>/dev/null || true; done < "$fixture/loop-launches"
  fi
  for file in "$fixture"/*.parent "$fixture"/claude-child "$fixture"/claude-pid "$fixture"/deaf-measure "$fixture"/orphan-measure "$fixture"/orphan-member "$fixture"/orphan-job "$fixture"/empty-start "$fixture"/watch-sleep "$state"/owner-loop.pid; do
    if [ -r "$file" ] && IFS= read -r pid < "$file"; then
      kill -TERM "$pid" 2>/dev/null || true
      case ${file##*/} in claude-child|claude-pid|deaf-measure|orphan-measure|orphan-member|orphan-job|empty-start|watch-sleep) kill -KILL "$pid" 2>/dev/null || true ;; esac
    fi
  done
  fixture_cleanup "$code"
}
trap cleanup EXIT

# Call before each `wait`, which has no bound of its own.
ends() { # case name, pid
  local deadline=$((SECONDS + 60))
  while fixture_alive "$2"; do
    if [ "$SECONDS" -ge "$deadline" ]; then
      printf 'owner-session-test: %s did not end in 60 s\n' "$1" >&2
      return 1
    fi
    "$FIXTURE_SLEEP" 0.05
  done
}

mkfifo "$fixture/hold"
export FIXTURE_NOHUP FIXTURE_DATE FIXTURE_SLEEP FIXTURE_MV
FIXTURE_MV=$(command -v mv)
FIXTURE_NOHUP=$(command -v nohup)
FIXTURE_DATE=$(command -v date)
FIXTURE_SLEEP=$(command -v sleep)
set_clock() {
  printf '%s\n' "$1" > "$fixture/clock.next.$$"
  "$FIXTURE_MV" -f "$fixture/clock.next.$$" "$fixture/clock"
}
for name in timeout gtimeout; do ln -s unexpected "$fixture/bin/$name"; done
export FIXTURE_FLOCK
FIXTURE_FLOCK=$(command -v flock || true)
fixture_stub flock <<'STUB'
if [ "${FIXTURE_NO_FLOCK:-0}" = 1 ]; then exec "$FIXTURE/bin/unexpected"; fi
exec "$FIXTURE_FLOCK" "$@"
STUB
cat >> "$BASH_ENV" <<'ENV'
command() {
  if [ "$*" = '-v agy' ] && [ "${FIXTURE_NO_AGY:-0}" = 1 ]; then return 1; fi
  if [ "$*" = '-v claude' ] && [ "${FIXTURE_NO_CLAUDE:-0}" = 1 ]; then return 1; fi
  case "$*" in '-v timeout'|'-v gtimeout'|'-v flock') return 1 ;; esac
  builtin command "$@"
}
kill() {
  if [ "${FIXTURE_MISS_GROUP_KILL:-0}" = 1 ]; then
    case "$*" in *' -- -'*) return 1 ;; esac
  fi
  if [ "${FIXTURE_DROP_FIRST_ALRM:-0}" = 1 ] && [ "$1" = -ALRM ] && [ ! -e "$FIXTURE/dropped-alrm" ]; then
    : > "$FIXTURE/dropped-alrm"
    return 0
  fi
  builtin kill "$@"
}
ENV
fixture_stub nohup <<'STUB'
printf '%s\n' "$*" > "$FIXTURE/commands/$$.tmp"
"$FIXTURE_MV" -f "$FIXTURE/commands/$$.tmp" "$FIXTURE/commands/$$"
printf '%s\n' "$$" >> "$FIXTURE/loop-launches"
exec "$FIXTURE_NOHUP" "$@"
STUB
fixture_stub sleep <<'STUB'
printf '%s\n' "$1" >> "$FIXTURE/sleeps"
if [ "${FIXTURE_MISS_GROUP_KILL:-0}" = 1 ] && [ "$1" != 0.05 ]; then
  echo "$$" > "$FIXTURE/watch-sleep.tmp.$$"
  "$FIXTURE_MV" -f "$FIXTURE/watch-sleep.tmp.$$" "$FIXTURE/watch-sleep"
  echo "$PPID" > "$FIXTURE/watch-parent.tmp.$$"
  "$FIXTURE_MV" -f "$FIXTURE/watch-parent.tmp.$$" "$FIXTURE/watch-parent"
fi
if [ "${FIXTURE_LOUD_SLEEP:-}" = "$1" ]; then
  echo "sleep $1 speaks" >&2
  : > "$FIXTURE/spoke"
fi
case "$1" in 30) exec "$FIXTURE_SLEEP" 1 ;; *) exec "$FIXTURE_SLEEP" "$1" ;; esac
STUB
fixture_stub pgrep <<'STUB'
case "$1" in
  -f)
    [ -s "$FIXTURE/plain-ready" ] || exit 1
    grep -Eq -- "$2" "$FIXTURE/plain-command" || exit 1
    cat "$FIXTURE/plain-ready"
    ;;
  -P) if [ -s "$FIXTURE/transient-pids" ] && [ "$2" = "$(cat "$FIXTURE/claude-pid")" ]; then
      cat "$FIXTURE/transient-pids"
    fi
    if [ -s "$FIXTURE/claude-child" ] && [ "$2" = "$(cat "$FIXTURE/claude-pid")" ]; then
    cat "$FIXTURE/claude-child"
    : > "$FIXTURE/claude-child-seen"
  fi
    if [ -s "$FIXTURE/watch-parent" ] && [ "$2" = "$(cat "$FIXTURE/watch-parent")" ]; then
      cat "$FIXTURE/watch-sleep"
    fi
    if [ -s "$FIXTURE/orphan-parent" ] && [ "$2" = "$(cat "$FIXTURE/orphan-parent")" ]; then
      cat "$FIXTURE/orphan-measure"
    fi
    if [ -s "$FIXTURE/orphan-stage" ] && [ "$2" = "$(cat "$FIXTURE/orphan-stage")" ]; then
      cat "$FIXTURE/orphan-job"
    fi ;;
  -g) if [ -s "$FIXTURE/orphan-job" ] && [ "$2" = "$(cat "$FIXTURE/orphan-job")" ]; then
    cat "$FIXTURE/orphan-member"
  fi ;;
esac
STUB
fixture_stub lsof <<'STUB'
[ "$1 $2 $4 $5 $6" = '-a -p -d cwd -Fn' ]
[ "$3" = "$(cat "$FIXTURE/plain-ready")" ]
printf 'p%s\nn%s\n' "$3" "$(cat "$FIXTURE/plain-cwd")"
STUB
fixture_stub date <<'STUB'
case "$*" in
  '+%Y-%m-%d %H:%M:%S') echo '2026-11-20 10:00:00' ;;
  '+%s') if [ -s "$FIXTURE/clock" ]; then cat "$FIXTURE/clock"; else "$FIXTURE_DATE" "$@"; fi ;;
  *) exec "$FIXTURE_DATE" "$@" ;;
esac
STUB
fixture_stub agy <<'STUB'
set -eu
{ type -P claude || true; echo "${HARNESS_PIN_GUARD:-none}"; } > "$FIXTURE/other-cli"
if [ -n "${HARNESS_OWNER_REPORT:-}" ]; then tail -n 1 "$HARNESS_OWNER_REPORT" > "$FIXTURE/agy-measure"; fi
if [ "$#" = 0 ]; then
  printf '%s\n' "$PWD" > "$FIXTURE/plain-cwd.tmp.$$"
  "$FIXTURE_MV" -f "$FIXTURE/plain-cwd.tmp.$$" "$FIXTURE/plain-cwd"
  printf '%s\n' "$0" > "$FIXTURE/plain-command.tmp.$$"
  "$FIXTURE_MV" -f "$FIXTURE/plain-command.tmp.$$" "$FIXTURE/plain-command"
  exec 6<> "$FIXTURE/hold"
  printf '%s\n' "$$" > "$FIXTURE/plain-ready.tmp.$$"
  "$FIXTURE_MV" -f "$FIXTURE/plain-ready.tmp.$$" "$FIXTURE/plain-ready"
  read -r unused <&6
  exit
fi
input=EOF
if IFS= read -r value; then input=$value; fi
{
  printf 'cwd=<%s> stdin=<%s>\n' "$PWD" "$input"
  printf 'arg=<%s>\n' "$@"
} > "$FIXTURE/agy-args"
cp "$FIXTURE/agy-args" "$FIXTURE/claude-args"
printf '%s\n' "${HARNESS_OWNER_SESSION:-unset}" "${CLAUDE_PROJECT_DIR:-unset}" > "$FIXTURE/agy-env"
cp "$FIXTURE/agy-env" "$FIXTURE/claude-env"
echo "$$" > "$FIXTURE/claude-pid.tmp.$$"
"$FIXTURE_MV" -f "$FIXTURE/claude-pid.tmp.$$" "$FIXTURE/claude-pid"
printf '%s\n' "$1" >> "$FIXTURE/claude-runs"
cat "$FIXTURE_STATE/owner.lock/kind" >> "$FIXTURE/claude-lock-kinds"
case "${CLAUDE_TEST_MODE:-agy}" in
  agy) echo 'Antigravity check output' ;;
  ok) printf 'first output\nlast output\n\n' ;;
  fail) printf 'fixture failure\n' >&2; exit 7 ;;
  quota) printf 'AGY_ERROR: {"status":"RESOURCE_EXHAUSTED","error_code":429}\n' >&2; exit 3 ;;
  code124) echo 'ordinary exit 124'; exit 124 ;;
  expired) echo 'The sign-in window ends soon.' ;;
  signin) echo 'Not logged in. Please run /login.' >&2; exit 1 ;;
  long) printf '%.0sX' {1..220}; printf '\n\t\n' ;;
  elapsed)
    printf '1795168930\n' > "$FIXTURE/clock.next.$$"
    "$FIXTURE_MV" -f "$FIXTURE/clock.next.$$" "$FIXTURE/clock"
    echo measured
    ;;
  hold|timeout|deaf)
    # No handler: bash can lose a trapped signal that arrives just before `read`.
    # An ignored signal has no handler to lose.
    if [ "$CLAUDE_TEST_MODE" = deaf ]; then trap '' TERM; fi
    if [ "$CLAUDE_TEST_MODE" != hold ]; then
      (
        trap '' TERM
        exec 6<> "$FIXTURE/hold"
        echo ready > "$FIXTURE/claude-child-ready"
        read -r unused <&6
      ) &
      echo "$!" > "$FIXTURE/claude-child.tmp.$$"
      "$FIXTURE_MV" -f "$FIXTURE/claude-child.tmp.$$" "$FIXTURE/claude-child"
    fi
    echo 'waiting'
    exec 6<> "$FIXTURE/hold"
    echo ready > "$FIXTURE/claude-ready"
    read -r unused <&6
    ;;
  late)
    # Ends on TERM after it started a child that ignores TERM.
    trap '(
      trap "" TERM
      exec 6<> "$FIXTURE/hold"
      read -r unused <&6
    ) &
    echo "$!" > "$FIXTURE/claude-child.tmp.$$"
    "$FIXTURE_MV" -f "$FIXTURE/claude-child.tmp.$$" "$FIXTURE/claude-child"
    # Ends once the session has read its child, or after 5 s.
    for _ in {1..100}; do
      [ -e "$FIXTURE/claude-child-seen" ] && break
      "$FIXTURE_SLEEP" 0.05
    done
    exit 143' TERM
    echo 'waiting'
    exec 6<> "$FIXTURE/hold"
    echo ready > "$FIXTURE/claude-ready"
    read -r unused <&6
    ;;
  *) exit 2 ;;
esac
STUB
# The Claude runner: the agy stub above already models every outcome of the
# runner-independent session code, so this one records its call.
fixture_stub claude <<'STUB'
type -P agy > "$FIXTURE/other-cli" || true
if [ -n "${HARNESS_OWNER_REPORT:-}" ]; then tail -n 1 "$HARNESS_OWNER_REPORT" > "$FIXTURE/claude-measure"; fi
set -eu
if [ "$#" = 0 ]; then
  printf '%s\n' "$PWD" > "$FIXTURE/plain-cwd.tmp.$$"
  "$FIXTURE_MV" -f "$FIXTURE/plain-cwd.tmp.$$" "$FIXTURE/plain-cwd"
  printf '%s\n' "$0" > "$FIXTURE/plain-command.tmp.$$"
  "$FIXTURE_MV" -f "$FIXTURE/plain-command.tmp.$$" "$FIXTURE/plain-command"
  exec 6<> "$FIXTURE/hold"
  printf '%s\n' "$$" > "$FIXTURE/plain-ready.tmp.$$"
  "$FIXTURE_MV" -f "$FIXTURE/plain-ready.tmp.$$" "$FIXTURE/plain-ready"
  read -r unused <&6
  exit
fi
input=EOF
if IFS= read -r value; then input=$value; fi
{
  printf 'cwd=<%s> stdin=<%s>\n' "$PWD" "$input"
  printf 'arg=<%s>\n' "$@"
} > "$FIXTURE/claude-cli-args"
printf '%s\n' "${HARNESS_OWNER_SESSION:-unset}" "${CLAUDE_PROJECT_DIR:-unset}" > "$FIXTURE/claude-cli-env"
cat "$FIXTURE_STATE/owner.lock/kind" >> "$FIXTURE/claude-lock-kinds"
case "${CLAUDE_TEST_MODE:-}" in
  fail) printf 'fixture failure\n' >&2; exit 7 ;;
  marked)
    printf '%s\n' 'owner check starting' 'owner check ok: 8 tools passed' \
      '`★ Insight ───`' '- Explanation' '`────────────`'
    ;;
  hold)
    echo "$$" > "$FIXTURE/claude-pid.tmp.$$"
    "$FIXTURE_MV" -f "$FIXTURE/claude-pid.tmp.$$" "$FIXTURE/claude-pid"
    exec 6<> "$FIXTURE/hold"
    echo 'waiting'
    echo ready > "$FIXTURE/claude-ready"
    read -r unused <&6
    ;;
  *) echo 'Claude check output' ;;
esac
STUB
fixture_commit
git -C "$checkout" worktree add -q --detach "$worktrees/another" HEAD
other_session=$worktrees/another/architecture/owner/session.sh

expect "$(where_lines "$checkout" "$checkout" "$worktrees" "$state" owner)" "$("$BASH" "$session" --where)"
[ ! -e "$state" ]
[ ! -e "$fixture/claude-runs" ]
invoke 1 "$BASH" "$session" loop status
expect 'owner loop is not running' "$actual"
[ ! -e "$state" ]

agy_settings=$checkout/architecture/owner/agy-settings.json
talk_args() {
  local input=$1
  shift
  printf 'cwd=<%s> stdin=<%s>\n' "$checkout" "$input"
  printf 'arg=<%s>\n' --agent harness-owner --settings "$agy_settings" --dangerously-skip-permissions "$@"
}

check_args() {
  local perm=(--dangerously-skip-permissions)
  if [ "$1" != auto ]; then perm=(--mode "$1"); fi
  printf 'cwd=<%s> stdin=<EOF>\n' "$checkout"
  printf 'arg=<%s>\n' --agent harness-owner --model gemini-4-neon-high --settings "$agy_settings" \
    "${perm[@]}" -p 'Run one harness check and stop.'
}

history_line() {
  printf '2026-11-20 10:00:00\tcheck\t%s\t%s\t%s' "$1" "${3:-0}" "$2"
}

expect_history() {
  expect "$(history_line "$@")" "$(tail -n 1 "$state/owner.history")"
  [ ! -e "$state/owner.lock" ]
}

export CLAUDE_TEST_MODE=hold
"$BASH" "$session" talk --model 'fixture model' 'hello world' <<< 'terminal input' > "$fixture/talk.out" &
talk=$!
echo "$talk" > "$fixture/talk.parent"
await test -s "$fixture/claude-ready"
expect "$(talk_args 'terminal input' --model 'fixture model' 'hello world')" "$(cat "$fixture/claude-args")"
expect "$talk" "$(cat "$state/owner.lock/pid")"
expect talk "$(cat "$state/owner.lock/kind")"
expect 'Fri Nov 20 10:00:00 2026' "$(cat "$state/owner.lock/started")"
message="owner: a session with a terminal is alive (process $talk); it makes its own checks"
CLAUDE_TEST_MODE=ok invoke 0 "$BASH" "$session" check
expect "$message" "$actual"
expect "$(history_line skipped "$message")" "$(cat "$state/owner.history")"
expect '--agent' "$(cat "$fixture/claude-runs")"
CLAUDE_TEST_MODE=ok "$BASH" "$other_session" talk </dev/null > "$fixture/second-talk.out" &
waiting=$!
echo "$waiting" > "$fixture/waiting.parent"
await test -s "$fixture/second-talk.out"
expect "owner: a session with a terminal is alive (process $talk); waiting for it to end" "$(cat "$fixture/second-talk.out")"
expect "$talk" "$(cat "$state/owner.lock/pid")"
talk_child=$(cat "$fixture/claude-pid")
kill -TERM "$talk"
code=0
ends 'the talk stopped by TERM' "$talk"
wait "$talk" || code=$?
[ "$code" = 143 ]
ends 'the talk that waited for it' "$waiting"
wait "$waiting"
expect "$(printf '%s\n' "owner: a session with a terminal is alive (process $talk); waiting for it to end" 'first output' 'last output')" \
  "$(cat "$fixture/second-talk.out")"
[ ! -e "$state/owner.lock" ]
await fixture_dead "$talk_child"
rm "$fixture/talk.parent" "$fixture/waiting.parent" "$fixture/claude-ready"

for signal in HUP INT; do
  code=129
  command=("$BASH")
  if [ "$signal" = INT ]; then
    # Bash ignores INT for a background command. Model a foreground start.
    if ! env --default-signal=INT true 2>/dev/null; then continue; fi
    command=(env --default-signal=INT "$BASH")
    code=130
  fi
  "${command[@]}" "$session" talk </dev/null > "$fixture/signal.out" &
  talk=$!
  echo "$talk" > "$fixture/talk.parent"
  await test -s "$fixture/claude-ready"
  talk_child=$(cat "$fixture/claude-pid")
  kill "-$signal" "$talk"
  outcome=0
  ends "the talk stopped by $signal" "$talk"
  wait "$talk" || outcome=$?
  [ "$outcome" = "$code" ]
  [ ! -e "$state/owner.lock" ]
  await fixture_dead "$talk_child"
  rm "$fixture/talk.parent" "$fixture/claude-ready"
done

# A runner and its child that both ignore TERM do not keep the session open.
CLAUDE_TEST_MODE=deaf "$BASH" "$session" talk </dev/null > "$fixture/deaf.out" &
talk=$!
echo "$talk" > "$fixture/talk.parent"
await test -s "$fixture/claude-ready"
await test -s "$fixture/claude-child-ready"
talk_child=$(cat "$fixture/claude-pid")
deaf_child=$(cat "$fixture/claude-child")
kill -TERM "$talk"
code=0
ends 'the talk with a runner that ignores TERM' "$talk"
wait "$talk" || code=$?
[ "$code" = 143 ]
[ ! -e "$state/owner.lock" ]
await fixture_dead "$talk_child"
await fixture_dead "$deaf_child"
rm "$fixture/talk.parent" "$fixture/claude-ready" "$fixture/claude-child" "$fixture/claude-child-ready"

# A runner that ends on TERM leaves no descendant that ignores it (#716).
# Two more pids in its tree: one that ends before it is read, one that has no
# start time. Neither may stop the others from being ended.
(
  trap '' TERM
  exec 6<> "$fixture/hold"
  read -r unused <&6
) &
empty_start=$!
printf '%s\n%s\n' 999999999 "$empty_start" > "$fixture/transient-pids"
echo "$empty_start" > "$fixture/empty-start"
CLAUDE_TEST_MODE=timeout "$BASH" "$session" talk </dev/null > "$fixture/orphan.out" &
talk=$!
echo "$talk" > "$fixture/talk.parent"
await test -s "$fixture/claude-ready"
await test -s "$fixture/claude-child-ready"
orphan=$(cat "$fixture/claude-child")
kill -TERM "$talk"
ends 'the talk whose runner ends on TERM' "$talk"
code=0
wait "$talk" || code=$?
[ "$code" = 143 ]
[ ! -e "$state/owner.lock" ]
await fixture_dead "$orphan"
fixture_alive "$empty_start"
kill -KILL "$empty_start"
await fixture_dead "$empty_start"
rm "$fixture/talk.parent" "$fixture/claude-ready" "$fixture/claude-child" "$fixture/claude-child-ready" "$fixture/transient-pids" "$fixture/empty-start"

# A descendant started after the runner got TERM, while it ends, is ended too.
rm -f "$fixture/claude-child-seen"
CLAUDE_TEST_MODE=late "$BASH" "$session" talk </dev/null > "$fixture/late.out" &
talk=$!
echo "$talk" > "$fixture/talk.parent"
await test -s "$fixture/claude-ready"
kill -TERM "$talk"
ends 'the talk whose runner starts a child on TERM' "$talk"
code=0
wait "$talk" || code=$?
[ "$code" = 143 ]
[ ! -e "$state/owner.lock" ]
await test -s "$fixture/claude-child"
await fixture_dead "$(cat "$fixture/claude-child")"
rm "$fixture/talk.parent" "$fixture/claude-ready" "$fixture/claude-child" "$fixture/claude-child-seen"

# A descendant whose pid now has another start time is not the one that was
# signalled, so it is left alone (#716).
CLAUDE_TEST_MODE=timeout "$BASH" "$session" talk </dev/null > "$fixture/reused.out" &
talk=$!
echo "$talk" > "$fixture/talk.parent"
await test -s "$fixture/claude-ready"
await test -s "$fixture/claude-child-ready"
orphan=$(cat "$fixture/claude-child")
echo "$orphan" > "$fixture/reuse-pid"
kill -TERM "$talk"
ends 'the talk whose descendant pid was reused' "$talk"
code=0
wait "$talk" || code=$?
[ "$code" = 143 ]
[ ! -e "$state/owner.lock" ]
[ "$(wc -l < "$fixture/reuse-queries")" -eq 2 ]
fixture_alive "$orphan"
kill -KILL "$orphan"
await fixture_dead "$orphan"
rm "$fixture/talk.parent" "$fixture/claude-ready" "$fixture/claude-child" "$fixture/claude-child-ready" "$fixture/reuse-pid" "$fixture/reuse-queries"

export CLAUDE_TEST_MODE=fail
invoke 7 "$BASH" "$session" talk </dev/null
expect 'fixture failure' "$actual"
[ ! -e "$state/owner.lock" ]
export CLAUDE_TEST_MODE=ok
invoke 0 "$BASH" "$session" talk </dev/null
expect $'first output\nlast output' "$actual"
[ ! -e "$state/owner.lock" ]

stale_lock() {
  mkdir "$state/owner.lock"
  printf '%s\n' "$1" > "$state/owner.lock/pid"
  echo talk > "$state/owner.lock/kind"
  printf '%s\n' "${2:-Fri Nov 20 10:00:00 2026}" > "$state/owner.lock/started"
}
stale_lock 999999999
set_clock 1795168800
# Stale talk is taken over. Check has /dev/null, even if given input.
invoke 0 "$BASH" "$session" check <<< 'must not reach Claude'
expect '' "$actual"
expect "$(check_args auto)" "$(cat "$fixture/claude-args")"
expect_history ok 'last output'
log_files=("$state"/owner-checks/*.log)
[ "${#log_files[@]}" = 1 ]
diff -u <(printf 'first output\nlast output\n\n') "${log_files[0]}"

expect 'check: measure ok; tools == tools run: 12 of 12; passed: 11; failed: 1 (doctor); absent: 0 ==' "$(cat "$fixture/agy-measure")"
runs_before=$(wc -l < "$fixture/claude-runs")
for partial in 1 counts; do
  FIXTURE_PARTIAL_MEASURE=$partial invoke 1 "$BASH" "$session" check
done
expect "$runs_before" "$(wc -l < "$fixture/claude-runs")"
grep -q 'owner: measurement incomplete' "$state/owner.history"
FIXTURE_HOLD_MEASURE=1 OWNER_CHECK_MINUTES=0.02 invoke 124 "$BASH" "$session" check
[ -f "$fixture/measuring-reaped" ]
fixture_dead "$(cat "$fixture/measuring-tool")"
[ ! -e "$state/owner.lock" ]
expect "$runs_before" "$(wc -l < "$fixture/claude-runs")"
FIXTURE_HOLD_MEASURE=deaf OWNER_CHECK_MINUTES=0.02 "$BASH" "$session" check > "$fixture/check.out" 2>&1 &
checking=$!
echo "$checking" > "$fixture/check.parent"
code=0
ends 'the check with a measure that ignores TERM' "$checking"
wait "$checking" || code=$?
[ "$code" = 124 ]
[ ! -e "$state/owner.lock" ]
await fixture_dead "$(cat "$fixture/deaf-measure")"
expect "$runs_before" "$(wc -l < "$fixture/claude-runs")"
rm "$fixture/check.parent" "$fixture/deaf-measure"

# A check stage that ends on TERM leaves no descendant that ignores it, also
# one in a group of its own, as the tools of check.sh run (#716).
FIXTURE_HOLD_MEASURE=orphan OWNER_CHECK_MINUTES=0.02 invoke 124 "$BASH" "$session" check
await fixture_dead "$(cat "$fixture/orphan-measure")"
[ ! -e "$state/owner.lock" ]
rm "$fixture/orphan-measure" "$fixture/orphan-measure-ready" "$fixture/orphan-parent"

FIXTURE_HOLD_MEASURE=orphan-job OWNER_CHECK_MINUTES=0.02 invoke 124 "$BASH" "$session" check
await fixture_dead "$(cat "$fixture/orphan-member")"
await fixture_dead "$(cat "$fixture/orphan-job")"
[ ! -e "$state/owner.lock" ]
rm "$fixture/orphan-member" "$fixture/orphan-job" "$fixture/orphan-stage"

FIXTURE_HOLD_MEASURE=orphan-group OWNER_CHECK_MINUTES=0.02 invoke 124 "$BASH" "$session" check
await fixture_dead "$(cat "$fixture/orphan-measure")"
[ ! -e "$state/owner.lock" ]
rm "$fixture/orphan-measure"

# Simulate a PID taken by an unrelated command, by the tool for another
# state folder, and by the same tool with a different process start time.
printf '%s\n' '/bin/sleep 2' > "$fixture/commands/$$"
stale_lock "$$"
invoke 0 "$BASH" "$session" check
expect_history ok 'last output'
printf '%s %s run talk %s\n' "$BASH" "$session" "$(fixture_hash "$fixture/other state")" > "$fixture/commands/$$"
stale_lock "$$"
invoke 0 "$BASH" "$session" check
expect_history ok 'last output'
printf '%s %s run talk %s\n' "$BASH" "$session" "$(fixture_hash "$state")" > "$fixture/commands/$$"
stale_lock "$$" 'Thu Nov 19 10:00:00 2026'
invoke 0 "$BASH" "$session" check
expect_history ok 'last output'

OWNER_CHECK_MINUTES=0 invoke 2 "$BASH" "$session" check
expect 'owner: the check minutes and log limit must be positive' "$actual"
expect_history failed "$actual"
mv "$state/owner-checks" "$fixture/check-logs"
touch "$state/owner-checks"
invoke 1 "$BASH" "$session" check
expect_history failed "owner: cannot create $state/owner-checks"
rm "$state/owner-checks"
mv "$fixture/check-logs" "$state/owner-checks"
touch "$state/owner.lock"
invoke 1 "$BASH" "$session" check
expect "$(history_line failed 'owner: could not take the owner lock')" "$(tail -n 1 "$state/owner.history")"
rm "$state/owner.lock"

export CLAUDE_TEST_MODE=fail OWNER_PERMISSION_MODE=plan
invoke 7 "$BASH" "$session" check
expect "$(check_args plan)" "$(cat "$fixture/claude-args")"
expect_history 'failed 7' 'fixture failure'
unset OWNER_PERMISSION_MODE
export CLAUDE_TEST_MODE=code124
invoke 124 "$BASH" "$session" check
expect_history 'failed 124' 'ordinary exit 124'

export CLAUDE_TEST_MODE=expired
invoke 0 "$BASH" "$session" check
expect_history 'ok SIGN-IN' 'The sign-in window ends soon.'
export CLAUDE_TEST_MODE=signin
invoke 1 "$BASH" "$session" check
expect_history 'failed 1 SIGN-IN' 'Not logged in. Please run /login.'
export CLAUDE_TEST_MODE=long OWNER_CHECK_LOG_LIMIT=3
invoke 0 "$BASH" "$session" check
expect_history ok "$(printf '%.0sX' {1..200})"
log_files=("$state"/owner-checks/*.log)
[ "${#log_files[@]}" = 3 ]
reports=("$state"/owner-checks/*.report)
[ "${#reports[@]}" = "${#log_files[@]}" ]
for log in "${log_files[@]}"; do [ -s "${log%.log}.report" ]; done
starts=("$state"/owner-checks/*.starts)
[ "${#starts[@]}" = "${#log_files[@]}" ]
expect 'The sign-in window ends soon.' "$(cat "${log_files[0]}")"
expect 'Not logged in. Please run /login.' "$(cat "${log_files[1]}")"
expect "$(printf '%.0sX' {1..220})" "$(head -n 1 "${log_files[2]}")"
unset OWNER_CHECK_LOG_LIMIT

# Keep the default number of logs, and record elapsed minutes independently
# from the requested deadline.
for ((index = 1; index <= 51; index++)); do
  printf -v name '20200101-0000%02d' "$index"
  touch "$state/owner-checks/$name.log"
done
set_clock 1795168800
export CLAUDE_TEST_MODE=elapsed
invoke 0 "$BASH" "$session" check
expect_history ok measured 2
log_files=("$state"/owner-checks/*.log)
[ "${#log_files[@]}" = 50 ]
[ ! -e "$state/owner-checks/20200101-000001.log" ]
rm "$fixture/clock"

export CLAUDE_TEST_MODE=timeout OWNER_CHECK_MINUTES=0.03
"$BASH" "$session" check > "$fixture/check.out" 2>&1 &
checking=$!
echo "$checking" > "$fixture/check.parent"
await test -s "$fixture/claude-child-ready"
check_child=$(cat "$fixture/claude-child")
check_claude=$(cat "$fixture/claude-pid")
expect "$checking" "$(cat "$state/owner.lock/pid")"
expect check "$(cat "$state/owner.lock/kind")"
CLAUDE_TEST_MODE=ok invoke 0 "$BASH" "$session" check
message="owner: a check already runs (process $checking)"
expect "$message" "$actual"
expect "$(history_line skipped "$message")" "$(tail -n 1 "$state/owner.history")"
# Talk waits across several polls, prints its notice once, then takes the lock.
CLAUDE_TEST_MODE=ok "$BASH" "$session" talk --continue </dev/null > "$fixture/waiting-talk.out" &
waiting=$!
echo "$waiting" > "$fixture/waiting.parent"
await test -s "$fixture/waiting-talk.out"
await grep -q $'\tcheck\ttimeout\t' "$state/owner.history"
code=0
ends 'the check that reaches its deadline' "$checking"
wait "$checking" || code=$?
[ "$code" = 124 ]
await fixture_dead "$check_claude"
await fixture_dead "$check_child"
ends 'the talk that waited for the check' "$waiting"
wait "$waiting"
expect "$(printf '%s\n' "owner: a check runs (process $checking); waiting for it to end" 'first output' 'last output')" "$(cat "$fixture/waiting-talk.out")"
expect talk "$(tail -n 1 "$fixture/claude-lock-kinds")"
expect_history timeout waiting
rm "$fixture/check.parent" "$fixture/waiting.parent" "$fixture/claude-child" "$fixture/claude-child-ready" "$fixture/claude-ready"
unset OWNER_CHECK_MINUTES

export CLAUDE_TEST_MODE=hold
"$BASH" "$session" check > "$fixture/check.out" 2>&1 &
checking=$!
echo "$checking" > "$fixture/check.parent"
await test -s "$fixture/claude-ready"
kill -HUP "$checking"
code=0
ends 'the check stopped by HUP' "$checking"
wait "$checking" || code=$?
[ "$code" = 129 ]
expect_history 'failed 129' waiting
rm "$fixture/check.parent" "$fixture/claude-ready"

# Use a clock jump to model a sleeping machine. The next check stays on
# the original cadence even if the first check fails.
(exec 6<> "$fixture/hold"; read -r _ <&6) &
impostor=$!
echo "$impostor" > "$fixture/loop-impostor.parent"
echo "$impostor" > "$state/owner-loop.pid"
printf '%s %s loop run %s\n' "$BASH" "$session" "$fixture/other state" > "$fixture/commands/$impostor"
invoke 1 "$BASH" "$session" loop status
expect "$(printf '%s\n' 'owner loop is not running' "$(tail -n 3 "$state/owner.history")")" "$actual"
HARNESS_OWNER_REPORT="$fixture/measure.report" invoke 1 "$BASH" "$session" loop status
expect 'owner loop is not running' "$actual"
expect 'owner loop is not running' "$("$BASH" "$session" loop stop)"
fixture_alive "$impostor"
printf 'close\n' > "$fixture/hold"
ends 'the process with the loop PID' "$impostor"
wait "$impostor"
rm "$fixture/loop-impostor.parent"

export CLAUDE_TEST_MODE=fail OWNER_CHECK_SECONDS=2 OWNER_POLL_SECONDS=1
set_clock 1795168800
sleep_mark=$(awk 'END {print NR}' "$fixture/sleeps")
start_count=$(awk 'END {print NR}' "$state/owner.history")
invoke 0 "$BASH" "$session" loop start
loop=$(cat "$state/owner-loop.pid")
expect "owner loop started (process $loop)" "$actual"
expect 'owner loop already runs' "$("$BASH" "$other_session" loop start)"
expect "$loop" "$(cat "$fixture/loop-launches")"
history_count() {
  local count
  count=$(awk 'END {print NR}' "$state/owner.history")
  [ "$count" -ge "$1" ]
}
await history_count "$((start_count + 1))"
await test ! -e "$state/owner.lock"
expect_history 'failed 7' 'fixture failure'
expect 1795168802 "$(cat "$state/owner-loop.next")"
saw_sleep() {
  tail -n "+$((sleep_mark + 1))" "$fixture/sleeps" | grep -Fxq "$1"
}
await saw_sleep 1
set_clock 1795168811
await history_count "$((start_count + 2))"
expect 1795168812 "$(cat "$state/owner-loop.next")"
next=$("$FIXTURE_DATE" -d @1795168812 '+%Y-%m-%d %H:%M:%S' 2>/dev/null ||
  "$FIXTURE_DATE" -r 1795168812 '+%Y-%m-%d %H:%M:%S')
expect "$(printf '%s\n' "owner loop is running (process $loop)" "next check: $next" "$(tail -n 3 "$state/owner.history")")" \
  "$("$BASH" "$other_session" loop status)"
expect "$(printf '%s\n' "owner loop is running (process $loop)" "next check: $next")" \
  "$(HARNESS_OWNER_REPORT="$fixture/measure.report" "$BASH" "$other_session" loop status)"
set_clock 1795168800
next_is_reset() { [ "$(cat "$state/owner-loop.next")" = 1795168802 ]; }
await next_is_reset
[ "$(awk 'END { print NR }' "$state/owner.history")" = "$((start_count + 2))" ]
set_clock 1795168802
await history_count "$((start_count + 3))"
expect 1795168804 "$(cat "$state/owner-loop.next")"
expect 'owner loop stopped' "$("$BASH" "$other_session" loop stop)"
[ ! -e "$state/owner-loop.pid" ]
[ ! -e "$state/owner-loop.next" ]
[ ! -e "$state/owner.lock" ]
await fixture_dead "$loop"
invoke 1 "$BASH" "$session" loop status
expect "$(printf '%s\n' 'owner loop is not running' "$(tail -n 3 "$state/owner.history")")" "$actual"

unset OWNER_CHECK_SECONDS OWNER_POLL_SECONDS
invoke 0 "$BASH" "$session" loop start
await history_count "$((start_count + 4))"
expect 1795176002 "$(cat "$state/owner-loop.next")"
loop=$(cat "$state/owner-loop.pid")
await grep -Fxq 30 "$fixture/sleeps"
expect 'owner loop stopped' "$("$BASH" "$session" loop stop)"
await fixture_dead "$loop"

export CLAUDE_TEST_MODE=hold
invoke 0 "$BASH" "$session" loop start
await test -s "$fixture/claude-ready"
loop=$(cat "$state/owner-loop.pid")
check_claude=$(cat "$fixture/claude-pid")
expect check "$(cat "$state/owner.lock/kind")"
expect 'owner loop stopped' "$("$BASH" "$session" loop stop)"
await fixture_dead "$loop"
await fixture_dead "$check_claude"
expect_history 'failed 143' waiting
echo 'owner-session-test: session arguments, locking, history, timeout and loop pass'

agy_settings=$checkout/architecture/owner/agy-settings.json
agy_args() {
  local input=$1
  shift
  printf 'cwd=<%s> stdin=<%s>\n' "$checkout" "$input"
  printf 'arg=<%s>\n' --agent harness-owner "$@"
}
expected_env=$(printf '%s\n' 1 "$checkout")
default_agy=(--model gemini-4-neon-high --settings "$agy_settings")
check_prompt=(-p 'Run one harness check and stop.')
budget_prompt=(-p 'Run one harness check and stop within 15 minutes. Record any long repair, full gate, or merge on its card for a separate session.')
unset CLAUDE_TEST_MODE HARNESS_OWNER_SESSION CLAUDE_PROJECT_DIR
# Automatic mode uses Claude for interactive sessions.
HARNESS_OWNER_CLI='' invoke 0 "$BASH" "$session" talk <<< 'terminal input'
expect 'Claude check output' "$actual"
expect "$expected_env" "$(cat "$fixture/claude-cli-env")"
expect 'arg=<--agent>' "$(sed -n '2p' "$fixture/claude-cli-args")"
expect 'cwd=<'"$checkout"'> stdin=<terminal input>' "$(head -n 1 "$fixture/claude-cli-args")"

# Without a project runner, the session supplies the same default.
sed '/^HARNESS_OWNER_CLI=/d' "$checkout/architecture/project.env" > "$fixture/project.env"
mv "$fixture/project.env" "$checkout/architecture/project.env"
rm "$fixture/agy-args"
(unset HARNESS_OWNER_CLI; invoke 0 "$BASH" "$session" talk </dev/null
 expect 'Claude check output' "$actual")
[ ! -e "$fixture/agy-args" ]
expect 'cwd=<'"$checkout"'> stdin=<EOF>' "$(head -n 1 "$fixture/claude-cli-args")"
fixture_copy architecture/project.env

# Without a project model, the session supplies the same default.
sed '/^HARNESS_OWNER_MODEL=/d' "$checkout/architecture/project.env" > "$fixture/project.env"
mv "$fixture/project.env" "$checkout/architecture/project.env"
HARNESS_OWNER_CLI=agy invoke 0 "$BASH" "$session" talk </dev/null
expect "$(agy_args EOF "${default_agy[@]}" --dangerously-skip-permissions)" "$(cat "$fixture/agy-args")"
fixture_copy architecture/project.env

HARNESS_OWNER_CLI=agy invoke 0 "$BASH" "$session" talk --model 'custom model' 'hello world' </dev/null
expect "$(agy_args EOF --settings "$agy_settings" --dangerously-skip-permissions --model 'custom model' 'hello world')" \
  "$(cat "$fixture/agy-args")"
HARNESS_OWNER_CLI=agy invoke 0 "$BASH" "$session" talk --model=other </dev/null
expect "$(agy_args EOF --settings "$agy_settings" --dangerously-skip-permissions --model=other)" "$(cat "$fixture/agy-args")"
HARNESS_OWNER_CLI=agy invoke 0 "$BASH" "$session" talk --mode plan </dev/null
expect "$(agy_args EOF "${default_agy[@]}" --mode plan)" "$(cat "$fixture/agy-args")"
HARNESS_OWNER_CLI=agy invoke 0 "$BASH" "$session" talk --model=other --mode=plan </dev/null
expect "$(agy_args EOF --settings "$agy_settings" --model=other --mode=plan)" "$(cat "$fixture/agy-args")"
HARNESS_OWNER_CLI=agy invoke 0 "$BASH" "$session" talk --dangerously-skip-permissions </dev/null
expect "$(agy_args EOF "${default_agy[@]}" --dangerously-skip-permissions)" "$(cat "$fixture/agy-args")"
HARNESS_OWNER_CLI=agy invoke 0 "$BASH" "$session" talk -- --mode --model=other </dev/null
expect "$(agy_args EOF "${default_agy[@]}" --dangerously-skip-permissions -- --mode --model=other)" \
  "$(cat "$fixture/agy-args")"
HARNESS_OWNER_CLI=agy invoke 0 "$BASH" "$session" talk -i '--mode=plan' </dev/null
expect "$(agy_args EOF "${default_agy[@]}" --dangerously-skip-permissions -i '--mode=plan')" \
  "$(cat "$fixture/agy-args")"
HARNESS_OWNER_CLI=agy invoke 0 "$BASH" "$session" talk -i '--' --mode plan </dev/null
expect "$(agy_args EOF "${default_agy[@]}" -i '--' --mode plan)" \
  "$(cat "$fixture/agy-args")"
HARNESS_OWNER_CLI=agy invoke 0 "$BASH" "$session" talk -model custom -mode=plan </dev/null
expect "$(agy_args EOF --settings "$agy_settings" -model custom -mode=plan)" \
  "$(cat "$fixture/agy-args")"

unset OWNER_PERMISSION_MODE
HARNESS_OWNER_CLI=agy invoke 0 "$BASH" "$session" check
expect '' "$actual"
expect "$(agy_args EOF "${default_agy[@]}" --dangerously-skip-permissions "${check_prompt[@]}")" "$(cat "$fixture/agy-args")"
expect_history ok 'Antigravity check output'
HARNESS_OWNER_CLI=agy OWNER_PERMISSION_MODE='' invoke 0 "$BASH" "$session" check
expect '' "$actual"
expect "$(agy_args EOF "${default_agy[@]}" --dangerously-skip-permissions "${check_prompt[@]}")" "$(cat "$fixture/agy-args")"
expect_history ok 'Antigravity check output'
HARNESS_OWNER_CLI=agy HARNESS_OWNER_MODEL='configured model' OWNER_PERMISSION_MODE=fixture \
  HARNESS_OWNER_SESSION=0 CLAUDE_PROJECT_DIR=$fixture \
  invoke 0 "$BASH" "$session" check <<< 'must not reach Antigravity'
expect '' "$actual"
expect "$(agy_args EOF --model 'configured model' --settings "$agy_settings" --mode fixture "${check_prompt[@]}")" \
  "$(cat "$fixture/agy-args")"
expect "$expected_env" "$(cat "$fixture/agy-env")"
expect_history ok 'Antigravity check output'

saved_args=$(cat "$fixture/agy-args")
saved_logs=$(printf '%s\n' "$state"/owner-checks/*.log)
HARNESS_OWNER_CLI=agy OWNER_PERMISSION_MODE=$' \t' invoke 2 "$BASH" "$session" check
expect 'owner: OWNER_PERMISSION_MODE must be non-empty' "$actual"
expect_history failed "$actual"
expect "$saved_args" "$(cat "$fixture/agy-args")"
expect "$saved_logs" "$(printf '%s\n' "$state"/owner-checks/*.log)"

# HARNESS_OWNER_CLI=claude starts the Claude agent with the guard settings.
settings=$checkout/architecture/owner/settings.json
claude_talk_args() {
  local input=$1
  shift
  printf 'cwd=<%s> stdin=<%s>\n' "$checkout" "$input"
  printf 'arg=<%s>\n' --agent harness-owner --settings "$settings" "$@"
}
claude_check_args() {
  printf 'cwd=<%s> stdin=<EOF>\n' "$checkout"
  printf 'arg=<%s>\n' -p --model sonnet --strict-mcp-config --agent harness-owner --settings "$settings" \
    --permission-mode "$1" 'Run one harness check and stop.'
}
saved_agy=$(cat "$fixture/agy-args")
HARNESS_OWNER_CLI=claude HARNESS_OWNER_SESSION=0 CLAUDE_PROJECT_DIR=$fixture \
  invoke 0 "$BASH" "$session" talk --model 'fixture model' 'hello world' <<< 'terminal input'
expect 'Claude check output' "$actual"
expect "$(claude_talk_args 'terminal input' --model 'fixture model' 'hello world')" "$(cat "$fixture/claude-cli-args")"
expect "$expected_env" "$(cat "$fixture/claude-cli-env")"
expect talk "$(tail -n 1 "$fixture/claude-lock-kinds")"
[ ! -e "$state/owner.lock" ]
HARNESS_OWNER_CLI=claude invoke 0 "$BASH" "$session" check <<< 'must not reach Claude'
expect '' "$actual"
expect "$(claude_check_args auto)" "$(cat "$fixture/claude-cli-args")"
expect check "$(tail -n 1 "$fixture/claude-lock-kinds")"
expect_history ok 'Claude check output'
HARNESS_OWNER_CLI=claude OWNER_PERMISSION_MODE=plan invoke 0 "$BASH" "$session" check
expect "$(claude_check_args plan)" "$(cat "$fixture/claude-cli-args")"
expect_history ok 'Claude check output'
expect "$saved_agy" "$(cat "$fixture/agy-args")"

HARNESS_OWNER_CLI=claude CLAUDE_TEST_MODE=marked invoke 0 "$BASH" "$session" check
expect_history ok 'owner check ok: 8 tools passed'

cutover=1796515200 # 2026-12-06 00:00 UTC
set_clock "$((cutover - 1))"
HARNESS_OWNER_CLI=auto invoke 0 "$BASH" "$session" check
expect_history ok 'Claude check output'
expect "$saved_agy" "$(cat "$fixture/agy-args")"
[ ! -e "$state/owner-agy.last" ]

set_clock "$cutover"
HARNESS_OWNER_CLI=auto FIXTURE_NO_AGY=1 invoke 0 "$BASH" "$session" check
expect 'owner: agy is not on PATH; using Claude' "$actual"
expect_history ok 'Claude check output'
[ ! -e "$state/owner-agy.last" ]
HARNESS_OWNER_CLI=auto OWNER_PERMISSION_MODE=acceptEdits invoke 0 "$BASH" "$session" check
expect 'owner: using Claude for the configured permission mode' "$actual"
expect_history ok 'Claude check output'
[ ! -e "$state/owner-agy.last" ]
mv "$agy_settings" "$fixture/removed"
HARNESS_OWNER_CLI=auto invoke 0 "$BASH" "$session" check
expect 'owner: Gemini settings unavailable; using Claude' "$actual"
expect_history ok 'Claude check output'
[ ! -e "$state/owner-agy.last" ]
mv "$fixture/removed" "$agy_settings"

HARNESS_OWNER_CLI=auto CLAUDE_TEST_MODE=quota invoke 3 "$BASH" "$session" check
expect_history 'failed 3' 'AGY_ERROR: {"status":"RESOURCE_EXHAUSTED","error_code":429}'
expect "$cutover" "$(cat "$state/owner-agy.last")"
expect "$(agy_args EOF --model gemini-4-carbon-medium --settings "$agy_settings" --dangerously-skip-permissions "${budget_prompt[@]}")" \
  "$(cat "$fixture/agy-args")"
grep -Fxq 'owner: runner agy' "$state"/owner-checks/*.log

# A restarted check still spends the same slot, even with a failed attempt on
# record. Use Claude until the entire rolling interval has elapsed.
set_clock "$((cutover + 86399))"
HARNESS_OWNER_CLI=auto CLAUDE_TEST_MODE=quota invoke 0 "$BASH" "$other_session" check
expect_history ok 'Claude check output'
expect "$cutover" "$(cat "$state/owner-agy.last")"
set_clock "$((cutover + 86400))"
rm -f "$fixture/claude-ready"
sleep_mark=$(awk 'END { print NR }' "$fixture/sleeps")
HARNESS_OWNER_CLI=auto CLAUDE_TEST_MODE=hold OWNER_CHECK_MINUTES=15.01 \
  "$BASH" "$session" check > "$fixture/check.out" 2>&1 &
checking=$!
echo "$checking" > "$fixture/check.parent"
await test -s "$fixture/claude-ready"
await saw_sleep 900
expect "$((cutover + 86400))" "$(cat "$state/owner-agy.last")"
printf 'close\n' > "$fixture/hold"
ends 'the check that spends the next Gemini slot' "$checking"
wait "$checking"
expect_history ok waiting
expect "$((cutover + 86400))" "$(cat "$state/owner-agy.last")"
rm "$fixture/check.parent" "$fixture/claude-ready"

printf '%s\n' broken > "$state/owner-agy.last"
HARNESS_OWNER_CLI=auto invoke 0 "$BASH" "$session" check
expect 'owner: invalid Gemini reservation; using Claude' "$actual"
expect_history ok 'Claude check output'
expect "$((cutover + 86400))" "$(cat "$state/owner-agy.last")"
rm "$fixture/clock" "$state/owner-agy.last"

for action in talk check; do
  HARNESS_OWNER_CLI=unknown invoke 2 "$BASH" "$session" "$action" </dev/null
  expect 'owner: HARNESS_OWNER_CLI must be bash, on-change, auto, agy or claude' "$actual"
  HARNESS_OWNER_CLI=agy FIXTURE_NO_AGY=1 invoke 127 "$BASH" "$session" "$action" </dev/null
  expect 'owner: agy is not on PATH' "$actual"
  [ ! -e "$state/owner.lock" ]
  HARNESS_OWNER_CLI=claude FIXTURE_NO_CLAUDE=1 invoke 127 "$BASH" "$session" "$action" </dev/null
  expect 'owner: claude is not on PATH' "$actual"
  [ ! -e "$state/owner.lock" ]
done
HARNESS_OWNER_CLI=unknown invoke 2 "$BASH" "$session" loop start
expect 'owner: HARNESS_OWNER_CLI must be bash, on-change, auto, agy or claude' "$actual"
[ ! -e "$state/owner-loop.pid" ]
HARNESS_OWNER_CLI=agy HARNESS_OWNER_MODEL=$' \t' invoke 2 "$BASH" "$session" check
expect 'owner: HARNESS_OWNER_MODEL must be non-empty' "$actual"
expect_history failed "$actual"

missing_files='owner: harness-owner or owner settings missing'
saved_args=$(cat "$fixture/agy-args")
for file in .agents/agents/harness-owner.md .agents/hooks.json architecture/owner/agy-settings.json; do
  mv "$checkout/$file" "$fixture/removed"
  HARNESS_OWNER_CLI=agy invoke 1 "$BASH" "$session" talk </dev/null
  expect "$missing_files" "$actual"
  HARNESS_OWNER_CLI=agy invoke 1 "$BASH" "$session" check
  expect "$missing_files" "$actual"
  expect_history failed "$missing_files"
  expect "$saved_args" "$(cat "$fixture/agy-args")"
  [ ! -e "$state/owner.lock" ]
  mv "$fixture/removed" "$checkout/$file"
done
mv "$agy_settings" "$fixture/removed"
mkdir "$agy_settings"
HARNESS_OWNER_CLI=agy invoke 1 "$BASH" "$session" talk </dev/null
expect "$missing_files" "$actual"
rmdir "$agy_settings"
mv "$fixture/removed" "$agy_settings"
chmod a-r "$agy_settings"
if [ ! -r "$agy_settings" ]; then
  HARNESS_OWNER_CLI=agy invoke 1 "$BASH" "$session" check
  expect "$missing_files" "$actual"
  expect_history failed "$missing_files"
fi
chmod u+r "$agy_settings"
mv "$checkout/.agents/hooks.json" "$fixture/removed"
echo '{}' > "$checkout/.agents/hooks.json"
HARNESS_OWNER_CLI=agy invoke 1 "$BASH" "$session" talk </dev/null
expect "$missing_files" "$actual"
HARNESS_OWNER_CLI=agy invoke 1 "$BASH" "$session" check
expect "$missing_files" "$actual"
expect_history failed "$missing_files"
expect "$saved_args" "$(cat "$fixture/agy-args")"
mv "$fixture/removed" "$checkout/.agents/hooks.json"

saved_args=$(cat "$fixture/claude-cli-args")
claude_refused() {
  HARNESS_OWNER_CLI=claude invoke 1 "$BASH" "$session" talk </dev/null
  expect "$1" "$actual"
  HARNESS_OWNER_CLI=claude invoke 1 "$BASH" "$session" check
  expect "$1" "$actual"
  expect_history failed "$1"
  expect "$saved_args" "$(cat "$fixture/claude-cli-args")"
}
for file in .claude/agents/harness-owner.md architecture/owner/settings.json; do
  mv "$checkout/$file" "$fixture/removed"
  claude_refused "$missing_files"
  mv "$fixture/removed" "$checkout/$file"
done
mv "$settings" "$fixture/removed"
echo '{}' > "$settings"
claude_refused "$missing_files"
mv "$fixture/removed" "$settings"
# An agent written with Antigravity tool names starts Claude without Read or Bash.
agent=$checkout/.claude/agents/harness-owner.md
for tool in run_command read_file; do
  cp "$agent" "$fixture/agent.md"
  awk -v tool="$tool" 'NR == 1 { print; printf "tools:\n  - %s\n", tool; next } { print }' \
    "$fixture/agent.md" > "$agent"
  claude_refused 'owner: .claude/agents/harness-owner.md names Antigravity tools (run_command, read_file)'
  mv "$fixture/agent.md" "$agent"
done
# The same names in the prose body are not a tool list.
cp "$agent" "$fixture/agent.md"
printf 'Never call run_command or read_file.\n' >> "$agent"
HARNESS_OWNER_CLI=claude invoke 0 "$BASH" "$session" check
expect_history ok 'Claude check output'
mv "$fixture/agent.md" "$agent"

# Each runner needs only its own files.
mv "$checkout/.agents/hooks.json" "$fixture/removed"
HARNESS_OWNER_CLI=claude invoke 0 "$BASH" "$session" check
expect_history ok 'Claude check output'
mv "$fixture/removed" "$checkout/.agents/hooks.json"
mv "$settings" "$fixture/removed"
HARNESS_OWNER_CLI=agy invoke 0 "$BASH" "$session" check
expect_history ok 'Antigravity check output'
mv "$fixture/removed" "$settings"

for runner in agy claude; do
  (cd "$checkout" && exec "$runner") </dev/null &
  plain=$!
  echo "$plain" > "$fixture/plain.parent"
  await test -s "$fixture/plain-ready"
  HARNESS_OWNER_CLI=$runner invoke 0 "$BASH" "$session" check
  case "$runner" in
    agy) expect_history ok 'Antigravity check output' ;;
    claude) expect_history ok 'Claude check output' ;;
  esac
  fixture_alive "$plain"
  printf 'close\n' > "$fixture/hold"
  ends "the plain $runner session" "$plain"
  wait "$plain"
  rm "$fixture/plain.parent" "$fixture/plain-ready"
done

start_count=$(awk 'END { print NR }' "$state/owner.history")
set_clock "$cutover"
HARNESS_OWNER_CLI=agy invoke 0 "$BASH" "$session" loop start
loop=$(cat "$state/owner-loop.pid")
await history_count "$((start_count + 1))"
await test ! -e "$state/owner.lock"
expect_history ok 'Antigravity check output'
expect "$cutover" "$(cat "$state/owner-agy.last")"
expect "$(agy_args EOF --model gemini-4-carbon-medium --settings "$agy_settings" --dangerously-skip-permissions "${budget_prompt[@]}")" \
  "$(cat "$fixture/agy-args")"
expect 'owner loop stopped' "$("$BASH" "$session" loop stop)"
await fixture_dead "$loop"

start_count=$(awk 'END { print NR }' "$state/owner.history")
HARNESS_OWNER_CLI=agy invoke 0 "$BASH" "$session" loop start
loop=$(cat "$state/owner-loop.pid")
await history_count "$((start_count + 1))"
await test ! -e "$state/owner.lock"
expect_history ok 'Claude check output'
expect "$cutover" "$(cat "$state/owner-agy.last")"
expect 'owner loop stopped' "$("$BASH" "$session" loop stop)"
await fixture_dead "$loop"
rm "$fixture/clock"

start_count=$(awk 'END { print NR }' "$state/owner.history")
HARNESS_OWNER_CLI=claude invoke 0 "$BASH" "$session" loop start
loop=$(cat "$state/owner-loop.pid")
await history_count "$((start_count + 1))"
await test ! -e "$state/owner.lock"
expect_history ok 'Claude check output'
expect 'check: measure ok; tools == tools run: 12 of 12; passed: 11; failed: 1 (doctor); absent: 0 ==' "$(cat "$fixture/claude-measure")"
expect "$(claude_check_args auto)" "$(cat "$fixture/claude-cli-args")"
expect 'owner loop stopped' "$("$BASH" "$session" loop stop)"
await fixture_dead "$loop"

# The time window. A person's check clears a window that is over, but not one
# that goes on, and never while a loop lives that still has to end by it.
controls_file=$state/run.controls
window_now=$((cutover + 200000))
set_clock "$window_now"
runs() { awk 'END { print NR }' "$fixture/claude-lock-kinds"; }
# Holds the provider until the watchdog of <seconds> sleeps.
watched_check() { # seconds
  rm -f "$fixture/claude-ready"
  sleep_mark=$(awk 'END { print NR }' "$fixture/sleeps")
  HARNESS_OWNER_CLI=claude CLAUDE_TEST_MODE=hold "$BASH" "$session" check > "$fixture/check.out" 2>&1 &
  checking=$!
  echo "$checking" > "$fixture/check.parent"
  await test -s "$fixture/claude-ready"
  await saw_sleep "$1"
  printf 'close\n' > "$fixture/hold"
  ends "the check with $1 seconds" "$checking"
  wait "$checking"
  rm "$fixture/check.parent" "$fixture/claude-ready"
}
window_runs=$(runs)
echo "deadline=$((window_now + 300))" > "$controls_file"
watched_check 300
expect "deadline=$((window_now + 300))" "$(cat "$controls_file")"
expect "$((window_runs + 1))" "$(runs)"

# With less than a minute left the check measures and starts no session.
echo "deadline=$((window_now + 59))" > "$controls_file"
HARNESS_OWNER_CLI=claude invoke 0 "$BASH" "$session" check
expect_history ok 'owner check (0-token bash, time window ends): check: measure ok; tools == tools run: 12 of 12; passed: 11; failed: 1 (doctor); absent: 0 =='
expect "$((window_runs + 1))" "$(runs)"

echo "deadline=$window_now" > "$controls_file"
HARNESS_OWNER_CLI=claude invoke 0 "$BASH" "$session" check
expect_history ok 'Claude check output'
expect 'deadline=' "$(cat "$controls_file")"
expect "$((window_runs + 2))" "$(runs)"

# A check that waits for the controls lock keeps no other session out. Nothing
# bounds that wait, so the owner lock comes after it. The check reads the window
# twice and then waits.
FIXTURE_CAT=$(command -v cat)
export FIXTURE_CAT
fixture_stub cat <<'STUB'
case "$*" in *run.controls) echo read >> "$FIXTURE/controls-reads" ;; esac
exec "$FIXTURE_CAT" "$@"
STUB
echo "deadline=$window_now" > "$controls_file"
(
  # shellcheck source=/dev/null
  . "$checkout/architecture/controls.sh"
  control_lock 7
  : > "$fixture/controls-locked"
  read -r unused 0<> "$fixture/hold"
) 7>> "$state/controls.control" &
holder=$!
echo "$holder" > "$fixture/holder.parent"
await test -e "$fixture/controls-locked"
HARNESS_OWNER_CLI=claude "$BASH" "$session" check > "$fixture/check.out" 2>&1 &
checking=$!
echo "$checking" > "$fixture/check.parent"
window_was_read() { [ -e "$fixture/controls-reads" ] && [ "$(wc -l < "$fixture/controls-reads")" -ge 2 ]; }
await window_was_read
[ ! -e "$state/owner.lock" ]
fixture_alive "$checking"
expect "deadline=$window_now" "$("$FIXTURE_CAT" "$controls_file")"
printf 'close\n' > "$fixture/hold"
ends 'the holder of the controls lock' "$holder"
wait "$holder"
ends 'the check after the controls lock' "$checking"
wait "$checking"
rm "$fixture/bin/cat" "$fixture/controls-reads" "$fixture/controls-locked" "$fixture/holder.parent" "$fixture/check.parent"
expect_history ok 'Claude check output'
expect 'deadline=' "$(cat "$controls_file")"
expect "$((window_runs + 3))" "$(runs)"

# A check that does not start leaves the window as it is.
echo "deadline=$window_now" > "$controls_file"
HARNESS_OWNER_CLI=unknown invoke 2 "$BASH" "$session" check
OWNER_CHECK_MINUTES=0 HARNESS_OWNER_CLI=claude invoke 2 "$BASH" "$session" check
expect "deadline=$window_now" "$(cat "$controls_file")"
rm -f "$fixture/claude-ready"
HARNESS_OWNER_CLI=claude CLAUDE_TEST_MODE=hold "$BASH" "$session" talk </dev/null > "$fixture/talk.out" 2>&1 &
talk=$!
echo "$talk" > "$fixture/talk.parent"
await test -s "$fixture/claude-ready"
message="owner: a session with a terminal is alive (process $talk); it makes its own checks"
for content in "deadline=$window_now" deadline=soon; do
  echo "$content" > "$controls_file"
  HARNESS_OWNER_CLI=claude invoke 0 "$BASH" "$session" check
  expect "$message" "$actual"
  expect "$content" "$(cat "$controls_file")"
done
printf 'close\n' > "$fixture/hold"
ends 'the talk under a window' "$talk"
wait "$talk"
rm "$fixture/talk.parent" "$fixture/claude-ready"

# A loop that starts while a check waits for the lock of the loop keeps its window.
echo "deadline=$window_now" > "$controls_file"
(
  # shellcheck source=/dev/null
  . "$checkout/architecture/controls.sh"
  control_lock 7
  : > "$fixture/loop-locked"
  read -r unused 0<> "$fixture/hold"
  exec 7>&-
  read -r unused 0<> "$fixture/hold"
) 7>> "$state/owner-loop.control" &
holder=$!
echo "$holder" > "$fixture/holder.parent"
await test -e "$fixture/loop-locked"
fixture_stub cat <<'STUB'
case "$*" in *run.controls) echo read >> "$FIXTURE/controls-reads" ;; esac
exec "$FIXTURE_CAT" "$@"
STUB
HARNESS_OWNER_CLI=claude "$BASH" "$session" check > "$fixture/check.out" 2>&1 &
checking=$!
echo "$checking" > "$fixture/check.parent"
await test -s "$fixture/controls-reads"
# Without the lock the second read follows at once.
for ((attempt = 0; attempt < 20; attempt++)); do
  if window_was_read; then echo 'the check did not wait for the lock of the loop' >&2; exit 1; fi
  "$FIXTURE_SLEEP" 0.05
done
[ ! -e "$state/owner.lock" ]
printf '%s %s loop run %s\n' "$BASH" "$session" "$state" > "$fixture/commands/$holder"
echo "$holder" > "$state/owner-loop.pid"
printf 'close\n' > "$fixture/hold"
ends 'the check after the lock of the loop' "$checking"
wait "$checking"
expect "deadline=$window_now" "$("$FIXTURE_CAT" "$controls_file")"
expect_history ok 'owner check (0-token bash, time window ends): check: measure ok; tools == tools run: 12 of 12; passed: 11; failed: 1 (doctor); absent: 0 =='
printf 'close\n' > "$fixture/hold"
ends 'the loop that keeps its window' "$holder"
wait "$holder"
rm "$fixture/bin/cat" "$fixture/controls-reads" "$fixture/loop-locked" "$fixture/holder.parent" "$fixture/check.parent" "$state/owner-loop.pid"

# The loop's own check never waits for the lock of the loop, which loop_stop
# holds while it ends that check. The window passes between the pass of the loop
# and its check: the clock moves at the first window read after the loop has
# seen the time of its next check.
mv "$fixture/bin/date" "$fixture/bin/fixture-date"
fixture_stub date <<'STUB'
now=$("$FIXTURE/bin/fixture-date" "$@") || exit
if [ -s "$FIXTURE/due" ] && [ "$now" = "$("$FIXTURE_CAT" "$FIXTURE/due")" ]; then : > "$FIXTURE/due-seen"; fi
printf '%s\n' "$now"
STUB
fixture_stub cat <<'STUB'
case "$*" in *run.controls)
  if [ -e "$FIXTURE/due-seen" ] && [ -s "$FIXTURE/next-clock" ]; then "$FIXTURE_MV" -f "$FIXTURE/next-clock" "$FIXTURE/clock"; fi ;;
esac
exec "$FIXTURE_CAT" "$@"
STUB
start_count=$(awk 'END { print NR }' "$state/owner.history")
echo "deadline=$((window_now + 300))" > "$controls_file"
HARNESS_OWNER_CLI=claude OWNER_POLL_SECONDS=1 OWNER_CHECK_SECONDS=5 invoke 0 "$BASH" "$session" loop start
loop=$(cat "$state/owner-loop.pid")
await history_count "$((start_count + 1))"
await test ! -e "$state/owner.lock"
(
  # shellcheck source=/dev/null
  . "$checkout/architecture/controls.sh"
  control_lock 7
  : > "$fixture/loop-locked"
  read -r unused 0<> "$fixture/hold"
) 7>> "$state/owner-loop.control" &
holder=$!
echo "$holder" > "$fixture/holder.parent"
await test -e "$fixture/loop-locked"
printf '%s\n' "$((window_now + 300))" > "$fixture/next-clock.tmp"
"$FIXTURE_MV" -f "$fixture/next-clock.tmp" "$fixture/next-clock"
printf '%s\n' "$((window_now + 5))" > "$fixture/due.tmp"
"$FIXTURE_MV" -f "$fixture/due.tmp" "$fixture/due"
set_clock "$((window_now + 5))"
await history_count "$((start_count + 2))"
expect "$(history_line skipped 'owner: the time window ends; no check starts')" "$(sed -n "$((start_count + 2))p" "$state/owner.history")"
await fixture_dead "$loop"
expect "deadline=$((window_now + 300))" "$("$FIXTURE_CAT" "$controls_file")"
printf 'close\n' > "$fixture/hold"
ends 'the holder of the lock of the loop' "$holder"
wait "$holder"
mv "$fixture/bin/fixture-date" "$fixture/bin/date"
rm "$fixture/bin/cat" "$fixture/due" "$fixture/due-seen" "$fixture/loop-locked" "$fixture/holder.parent"
set_clock "$window_now"
# The next cases count from here.
window_runs=$(($(runs) - 2))

# A window that is set or shortened during the measurement bounds the provider.
for before in '' "$((window_now + 7000))"; do
  echo "deadline=$before" > "$controls_file"
  FIXTURE_CONTROLS=$controls_file FIXTURE_NEW_DEADLINE=$((window_now + 1200)) watched_check 1200
done
window_runs=$((window_runs + 2))

echo deadline=soon > "$controls_file"
HARNESS_OWNER_CLI=claude invoke 2 "$BASH" "$session" check
expect "controls: $controls_file holds an invalid deadline: soon"$'\nowner: cannot read the time window' "$actual"
expect "$((window_runs + 2))" "$(runs)"

# The loop sleeps no longer than its window and ends with it. The second check
# falls in the last minute, so it starts nothing. The clock stands still while
# the loop sleeps, so the loop polls on until the test moves it.
start_count=$(awk 'END { print NR }' "$state/owner.history")
echo "deadline=$((window_now + 62))" > "$controls_file"
HARNESS_OWNER_CLI=claude OWNER_POLL_SECONDS=1 OWNER_CHECK_SECONDS=5 invoke 0 "$BASH" "$session" loop start
loop=$(cat "$state/owner-loop.pid")
await history_count "$((start_count + 1))"
await test ! -e "$state/owner.lock"
expect "$((window_runs + 3))" "$(runs)"
set_clock "$((window_now + 5))"
await history_count "$((start_count + 2))"
await test ! -e "$state/owner.lock"
expect_history skipped 'owner: the time window ends; no check starts'
expect "$((window_runs + 3))" "$(runs)"
# This check is no child of the loop. The deadline is over for it, and it stays.
echo "deadline=$((window_now + 4))" > "$fixture/over"
fixture_stub mv <<'STUB'
case "$*" in *run.controls*) echo "$*" >> "$FIXTURE/controls-writes" ;; esac
exec "$FIXTURE_MV" "$@"
STUB
kill -STOP "$loop"
cp "$fixture/over" "$controls_file"
HARNESS_OWNER_CLI=claude invoke 0 "$BASH" "$session" check
expect "deadline=$((window_now + 4))" "$(cat "$controls_file")"
[ ! -e "$fixture/controls-writes" ]
kill -CONT "$loop"
await fixture_dead "$loop"
expect 'owner loop ended: time window reached' "$(tail -n 1 "$state/owner-loop.log")"
expect $'loop\tended\t0\ttime window reached' "$(tail -n 1 "$state/owner.history" | cut -f 2-)"
[ ! -e "$state/owner-loop.pid" ]
[ ! -e "$state/owner-loop.next" ]
expect "deadline=$((window_now + 4))" "$(cat "$controls_file")"

# harness.sh up keeps a deadline that its slow start has passed.
invoke 0 "$BASH" "$session" loop start --keep-window
expect "owner-loop: the time window ended at $(date -d "@$((window_now + 4))" '+%Y-%m-%d %H:%M' 2>/dev/null || date -r "$((window_now + 4))" '+%Y-%m-%d %H:%M')" "$actual"
expect "deadline=$((window_now + 4))" "$(cat "$controls_file")"
[ ! -e "$state/owner-loop.pid" ]

# A start by a person clears it, and the loop runs on.
start_count=$(awk 'END { print NR }' "$state/owner.history")
HARNESS_OWNER_CLI=claude invoke 0 "$BASH" "$session" loop start
loop=$(cat "$state/owner-loop.pid")
expect 'deadline=' "$(cat "$controls_file")"
await history_count "$((start_count + 1))"
await test ! -e "$state/owner.lock"
expect 'owner loop stopped' "$("$BASH" "$session" loop stop)"
await fixture_dead "$loop"
rm "$controls_file" "$fixture/clock" "$fixture/bin/mv"

# 0-token bash and on-change modes avoid LLM calls when unchanged or disk-stalled.
runs_before=$(awk 'END { print NR }' "$fixture/claude-lock-kinds")
FIXTURE_NO_CLAUDE=1 FIXTURE_NO_AGY=1 HARNESS_OWNER_CLI=bash invoke 0 "$BASH" "$session" check
expect_history ok 'owner check (0-token bash): check: measure ok; tools == tools run: 12 of 12; passed: 11; failed: 1 (doctor); absent: 0 =='
expect "$runs_before" "$(awk 'END { print NR }' "$fixture/claude-lock-kinds")"

# Second on-change check with identical report fingerprint invokes 0 LLMs.
HARNESS_OWNER_CLI=on-change invoke 0 "$BASH" "$session" check
expect_history ok 'owner check (0-token bash, unchanged): check: measure ok; tools == tools run: 12 of 12; passed: 11; failed: 1 (doctor); absent: 0 =='
expect "$runs_before" "$(awk 'END { print NR }' "$fixture/claude-lock-kinds")"

# When disk is below floor in report, on-change still invokes 0 LLMs even if report changed.
cat > "$checkout/architecture/owner/check.sh" <<'DISK_STALL'
printf 'MISSING  state: /state (6 GiB free) -> make space; a session needs 15 GiB\n'
printf 'check: measure ok; tools == tools run: 12 of 12; passed: 10; failed: 2 (open-prs doctor); absent: 0 ==\n'
exit 1
DISK_STALL
HARNESS_OWNER_CLI=on-change invoke 0 "$BASH" "$session" check
expect_history ok 'owner check (0-token bash, disk below floor): check: measure ok; tools == tools run: 12 of 12; passed: 10; failed: 2 (open-prs doctor); absent: 0 =='
expect "$runs_before" "$(awk 'END { print NR }' "$fixture/claude-lock-kinds")"

# When actionable report state changes on a healthy disk, on-change runs one LLM check.
set_clock "$((cutover - 1))"
cat > "$checkout/architecture/owner/check.sh" <<'HEALTHY_CHANGE'
printf '== main ==\ncheck: main is at 2251f6ad\n== measure ==\nwindow: 2026-12-07 06:36 to 2026-12-07 08:36 (2 hours)\n'
printf '== board ==\nPhase 1 task cards Merged: 75 of 100\n'
printf '== open pull requests ==\n  #675 STALLED [failed checks; age 3456m > 120m] 3456m fix(deps): zenoh\n'
printf '== Latest completed Checks run of main ==\n  47645810924 schedule completed success 2026-12-06T11:48:57Z 2251f6ad\n  age: 19h 48m\n  main commits since run: 0\n'
printf '== host ==\n  free disk: 90.4 GiB\n  Pages free 1.2 GiB\nvm.swapusage: total = 11264.00M  used = 10254.19M  free = 1009.81M\n 08:39:26  up 13 days 22:08, 15 users, load average: 2.84, 3.18, 3.21\n'
printf '== tools ==\n== tool: doctor — The machine can start the harness ==\n  ok       state: /state (90 GiB free)\n'
printf '== tool: owner-loop — The owner check loop is running ==\n  owner loop is running (process 39419)\n  next check: 2026-12-07 10:35:45\n'
printf 'check: measure ok; tools == tools run: 12 of 12; passed: 12; failed: 0; absent: 0 ==\n'
HEALTHY_CHANGE
HARNESS_OWNER_CLI=on-change invoke 0 "$BASH" "$session" check
expect_history ok 'Claude check output'
expect "$((runs_before + 1))" "$(awk 'END { print NR }' "$fixture/claude-lock-kinds")"

# H1: Fluctuating host memory/swap/load, PR minute ages, CI age, and loop PID/next-check must count as unchanged.
cat > "$checkout/architecture/owner/check.sh" <<'HOST_NOISE_ONLY'
printf '== main ==\ncheck: main is at 2251f6ad\n== measure ==\nwindow: 2026-12-07 08:36 to 2026-12-07 10:36 (2 hours)\n'
printf '== board ==\nPhase 1 task cards Merged: 75 of 100\n'
printf '== open pull requests ==\n  #675 STALLED [failed checks; age 3574m > 120m] 3574m fix(deps): zenoh\n'
printf '== Latest completed Checks run of main ==\n  47645810924 schedule completed success 2026-12-06T11:48:57Z 2251f6ad\n  age: 21h 47m\n  main commits since run: 0\n'
printf '== host ==\n  free disk: 88.1 GiB\n  Pages free 0.3 GiB\nvm.swapusage: total = 11264.00M  used = 10386.00M  free = 878.00M\n 10:36:17  up 14 days  0:05, 15 users, load average: 3.61, 3.29, 3.12\n'
printf '== tools ==\n== tool: doctor — The machine can start the harness ==\n  ok       state: /state (88 GiB free)\n'
printf '== tool: owner-loop — The owner check loop is running ==\n  owner loop is running (process 41002)\n  next check: 2026-12-07 12:35:45\n'
printf 'check: measure ok; tools == tools run: 12 of 12; passed: 12; failed: 0; absent: 0 ==\n'
HOST_NOISE_ONLY
HARNESS_OWNER_CLI=on-change invoke 0 "$BASH" "$session" check
expect_history ok 'owner check (0-token bash, unchanged): check: measure ok; tools == tools run: 12 of 12; passed: 12; failed: 0; absent: 0 =='
expect "$((runs_before + 1))" "$(awk 'END { print NR }' "$fixture/claude-lock-kinds")"

# M1: A budget-capped check must NOT save the new fingerprint, so the pending change runs once capacity reopens.
cat > "$checkout/architecture/owner/check.sh" <<'BOARD_MOVED'
printf '== main ==\ncheck: main is at 9999beef\n== board ==\nPhase 1 task cards Merged: 76 of 100\n'
printf '== tools ==\n== tool: doctor — The machine can start the harness ==\n  ok       state: /state (88 GiB free)\n'
printf 'check: measure ok; tools == tools run: 12 of 12; passed: 12; failed: 0; absent: 0 ==\n'
BOARD_MOVED
HARNESS_CLAUDE_DAILY_LIMIT=0 HARNESS_AGY_DAILY_LIMIT=0 HARNESS_OWNER_CLI=on-change invoke 0 "$BASH" "$session" check
expect_history ok 'owner check (0-token bash, budget cap): check: measure ok; tools == tools run: 12 of 12; passed: 12; failed: 0; absent: 0 =='
expect "$((runs_before + 1))" "$(awk 'END { print NR }' "$fixture/claude-lock-kinds")"

HARNESS_CLAUDE_DAILY_LIMIT=10 HARNESS_OWNER_CLI=on-change invoke 0 "$BASH" "$session" check
expect_history ok 'Claude check output'
expect "$((runs_before + 2))" "$(awk 'END { print NR }' "$fixture/claude-lock-kinds")"

HARNESS_CLAUDE_DAILY_LIMIT=10 HARNESS_OWNER_CLI=on-change invoke 0 "$BASH" "$session" check
expect_history ok 'owner check (0-token bash, unchanged): check: measure ok; tools == tools run: 12 of 12; passed: 12; failed: 0; absent: 0 =='
expect "$((runs_before + 2))" "$(awk 'END { print NR }' "$fixture/claude-lock-kinds")"

# Bash writes about a job start to the stderr that the job inherits, before the
# job's own redirections (#710). The race behind that card cannot be forced, so
# a read-only target makes Bash write there. The check keeps such a line out of
# its output and beside its log.
sealed_check() { # clock
  set_clock "$1"
  sealed=$("$FIXTURE_DATE" -d "@$1" '+%Y%m%d-%H%M%S' 2>/dev/null ||
    "$FIXTURE_DATE" -r "$1" '+%Y%m%d-%H%M%S')
  sealed=$state/owner-checks/$sealed
}
expect_start_note() { # path
  expect "$1: Permission denied" \
    "$(sed -e '/: child setpgid /d' -e 's/^.*: line [0-9]*: //' "$sealed.starts")"
}
sealed_check 1795300000
: > "$sealed.report"
chmod a-w "$sealed.report"
# Root can write a read-only file.
if [ ! -w "$sealed.report" ]; then
  HARNESS_OWNER_CLI=claude invoke 1 "$BASH" "$session" check
  expect '' "$actual"
  expect_start_note "$sealed.report"

  cat > "$checkout/architecture/owner/check.sh" <<'SEALS_LOG'
chmod a-w "${HARNESS_OWNER_REPORT%.report}.log"
printf 'check: measure ok; tools == tools run: 12 of 12; passed: 12; failed: 0; absent: 0 ==\n'
SEALS_LOG
  sealed_check 1795300100
  HARNESS_OWNER_CLI=claude invoke 1 "$BASH" "$session" check
  expect '' "$actual"
  expect_start_note "$sealed.log"
  expect_history 'failed 1' ''
fi

# An on-change check that picks Gemini starts a second, 900 s watchdog. Its
# sleep writes to the stderr that the watchdog inherited at its start.
cat > "$checkout/architecture/owner/check.sh" <<'MOVED_AGAIN'
printf '== main ==\ncheck: main is at 7777cafe\n'
printf 'check: measure ok; tools == tools run: 12 of 12; passed: 12; failed: 0; absent: 0 ==\n'
MOVED_AGAIN
sealed_check 1796700000
rm -f -- "$state/owner-agy.last" "$fixture/claude-ready"
FIXTURE_LOUD_SLEEP=900 CLAUDE_TEST_MODE=hold HARNESS_OWNER_CLI=on-change \
  "$BASH" "$session" check > "$fixture/check.out" 2>&1 &
checking=$!
echo "$checking" > "$fixture/check.parent"
await test -s "$fixture/claude-ready"
await test -e "$fixture/spoke"
printf 'close\n' > "$fixture/hold"
ends 'the check with a second watchdog' "$checking"
wait "$checking"
expect '' "$(cat "$fixture/check.out")"
expect 'sleep 900 speaks' "$(sed '/: child setpgid /d' "$sealed.starts")"
rm "$fixture/check.parent" "$fixture/claude-ready" "$fixture/spoke"

# A group KILL that misses the watchdog (a child not yet in its group, #720)
# does not leave the check waiting for the watchdog's deadline.
cat > "$checkout/architecture/owner/check.sh" <<'AFTER_WATCH'
until [ -s "$FIXTURE/watch-parent" ]; do sleep 0.05; done
printf 'check: measure ok; tools == tools run: 12 of 12; passed: 12; failed: 0; absent: 0 ==\n'
AFTER_WATCH
sealed_check 1796800000
FIXTURE_MISS_GROUP_KILL=1 HARNESS_OWNER_CLI=bash "$BASH" "$session" check > "$fixture/check.out" 2>&1 &
checking=$!
echo "$checking" > "$fixture/check.parent"
ends 'the check whose group KILL of the watchdog misses' "$checking"
wait "$checking"
await fixture_dead "$(cat "$fixture/watch-sleep")"
expect 'owner check (0-token bash): check: measure ok; tools == tools run: 12 of 12; passed: 12; failed: 0; absent: 0 ==' "$(sed -n 's/^owner check/owner check/p' "$sealed.log")"
rm "$fixture/check.parent" "$fixture/watch-sleep" "$fixture/watch-parent"

# A group KILL that misses the measure stage (e.g. not yet in its group, #790)
# still falls back to direct PID/tree KILL instead of hanging in wait "$child".
cat > "$checkout/architecture/owner/check.sh" <<'DEAF_STAGE'
trap '' TERM
echo "$$" > "$FIXTURE/deaf-measure"
exec 7<> "$FIXTURE/hold"
read -r unused <&7
exit 1
DEAF_STAGE
sealed_check 1796800100
FIXTURE_MISS_GROUP_KILL=1 OWNER_CHECK_MINUTES=0.02 HARNESS_OWNER_CLI=bash \
  "$BASH" "$session" check > "$fixture/check.out" 2>&1 &
checking=$!
echo "$checking" > "$fixture/check.parent"
code=0
ends 'the check whose group KILL of its measure stage misses' "$checking"
wait "$checking" || code=$?
[ "$code" = 124 ]
[ ! -e "$state/owner.lock" ]
await fixture_dead "$(cat "$fixture/deaf-measure")"
rm -f "$fixture/check.parent" "$fixture/deaf-measure" "$fixture/watch-sleep" "$fixture/watch-parent"

# A dropped first ALRM does not strand wait "$child" forever: the watchdog
# retries ALRM until the session exits (#790).
rm -f "$fixture/dropped-alrm"
sealed_check 1796800200
FIXTURE_DROP_FIRST_ALRM=1 OWNER_CHECK_MINUTES=0.02 HARNESS_OWNER_CLI=bash \
  invoke 124 "$BASH" "$session" check
[ -f "$fixture/dropped-alrm" ]
[ ! -e "$state/owner.lock" ]
await fixture_dead "$(cat "$fixture/deaf-measure")"
rm -f "$fixture/dropped-alrm" "$fixture/deaf-measure"

# kill_tree survives an empty line from pgrep -P under set -e (#790).
(
  trap '' TERM
  exec 6<> "$fixture/hold"
  read -r _ <&6
) &
empty_pgrep_target=$!
echo "$empty_pgrep_target" > "$fixture/empty-start"
"$BASH" -euo pipefail -c '
  architecture=$1
  . "$architecture/start-common.sh"
  pgrep() { printf "\n"; }
  kill_tree "$2" KILL
' _ "$checkout/architecture" "$empty_pgrep_target"
await fixture_dead "$empty_pgrep_target"
wait "$empty_pgrep_target" 2>/dev/null || true
rm -f "$fixture/empty-start"

# Without real ps (Linux Nix sandbox), the ps stub reads /proc/<pid>/stat so a
# zombie is reported as Z instead of keeping end_child spinning as S, and a
# disappeared /proc/<pid>/stat exits non-zero instead of reporting S (#790).
mkdir -p "$fixture/fake-proc/$$"
printf '%s (cmd (parens)) Z 1 1 1 0\n' "$$" > "$fixture/fake-proc/$$/stat"
expect Z "$(FIXTURE_REAL_PS='' FIXTURE_PROC="$fixture/fake-proc" ps -p "$$" -o stat=)"
FIXTURE_REAL_PS='' FIXTURE_PROC="$fixture/fake-proc" fixture_dead "$$"
rm "$fixture/fake-proc/$$/stat"
FIXTURE_REAL_PS='' FIXTURE_PROC="$fixture/fake-proc" invoke 1 ps -p "$$" -o stat=
rm -rf "$fixture/fake-proc"

rm -f "$fixture/clock"
# A provider pin (#968): no path of a check starts the other provider, also when
# the pinned one cannot run, and a host needs only the pinned one.
moved=0
whole='check: measure ok; tools == tools run: 12 of 12; passed: 12; failed: 0; absent: 0 =='
pinned_check() { # pin, HARNESS_OWNER_CLI, wanted output, then settings
  echo "provider=$1" > "$controls_file"
  moved=$((moved + 1))
  # Each check sees a report that changed.
  printf "printf 'check: main is at %s\\\\n%s\\\\n'\n" "$moved" "$whole" > "$checkout/architecture/owner/check.sh"
  rm -f "$state/owner-agy.last"
  # An earlier case left the cooldown of a quota error.
  rm -f "${state%/*}/global/budget-agy.cooldown"
  env HARNESS_OWNER_CLI="$2" HARNESS_CLAUDE_DAILY_LIMIT=1000 HARNESS_AGY_DAILY_LIMIT=1000 "${@:4}" \
    "$BASH" "$session" check > /dev/null 2>&1 || { echo "owner-session-test: pinned check $* failed"; exit 1; }
  expect_history ok "$3"
}
set_clock "$cutover"
for mode in on-change auto claude; do
  pinned_check claude "$mode" 'Claude check output' FIXTURE_NO_AGY=1
  expect "$state/pin-bin/claude/agy" "$(cat "$fixture/other-cli")"
  pinned_check claude "$mode" 'Claude check output'
done
for mode in on-change auto agy; do
  pinned_check agy "$mode" 'Antigravity check output' FIXTURE_NO_CLAUDE=1
  expect "$state/pin-bin/agy/claude"$'\n'"$checkout/architecture/owner/guard.sh" "$(cat "$fixture/other-cli")"
done
pinned_check claude agy "owner check (0-token bash, pinned to claude): $whole" FIXTURE_NO_CLAUDE=1 FIXTURE_NO_AGY=1
pinned_check agy claude "owner check (0-token bash, pinned to agy): $whole" FIXTURE_NO_CLAUDE=1 FIXTURE_NO_AGY=1
# Gemini has its one session of the day behind it, or the permission mode is not for it.
pinned_check agy on-change "owner check (0-token bash, pinned to agy): $whole" OWNER_PERMISSION_MODE=acceptEdits FIXTURE_NO_CLAUDE=1
pinned_check agy auto "owner check (0-token bash, pinned to agy): $whole" OWNER_PERMISSION_MODE=acceptEdits FIXTURE_NO_CLAUDE=1
pinned_check agy on-change "owner check (0-token bash, pinned to agy): $whole" HARNESS_AGY_DAILY_LIMIT=0 FIXTURE_NO_CLAUDE=1
set_clock "$((cutover - 1))"
pinned_check agy auto "owner check (0-token bash, pinned to agy): $whole" FIXTURE_NO_CLAUDE=1
# The pinned program has to exist.
echo provider=agy > "$controls_file"
FIXTURE_NO_AGY=1 HARNESS_OWNER_CLI=on-change invoke 127 "$BASH" "$session" check
# A flag that pins the runs while a check measures holds for its runner.
echo provider=auto > "$controls_file"
cp "$checkout/architecture/owner/check.sh" "$fixture/check.next"
{ echo "echo provider=agy > '$controls_file'"; cat "$fixture/check.next"; } > "$checkout/architecture/owner/check.sh"
HARNESS_OWNER_CLI=claude invoke 0 "$BASH" "$session" check
expect_history ok "owner check (0-token bash, pinned to agy): $whole"
# The pin on agy ends while a check measures. Nothing has looked for Claude, so none starts.
{ echo "echo provider=claude > '$controls_file'"; cat "$fixture/check.next"; } |
  sed "s/main is at $moved/main is at late/" > "$checkout/architecture/owner/check.sh"
echo provider=agy > "$controls_file"
FIXTURE_NO_CLAUDE=1 HARNESS_OWNER_CLI=on-change invoke 0 "$BASH" "$session" check
expect_history ok "owner check (0-token bash, the pin changed): $whole"
# A pinned session leaves its PATH to a check and a talk, which look for the real programs.
echo provider=auto > "$controls_file"
PATH="$state/pin-bin/claude:$state/pin-bin/agy:$PATH" HARNESS_PIN_GUARD="$checkout/architecture/owner/guard.sh" \
  HARNESS_OWNER_CLI=agy invoke 0 "$BASH" "$session" talk </dev/null
expect 'Antigravity check output' "$actual"
expect "$fixture/bin/claude"$'\nnone' "$(cat "$fixture/other-cli")"
cp "$fixture/check.next" "$checkout/architecture/owner/check.sh"
rm "$controls_file"

echo 'owner-session-test: automatic budget and runner selection, talk, check, concurrent plain sessions, the provider pin and loop pass'
