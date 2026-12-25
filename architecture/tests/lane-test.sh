#!/usr/bin/env bash
set -euo pipefail
# shellcheck source=architecture/tests/start-fixture.sh
. "$(dirname -- "$0")/start-fixture.sh"
fixture_init
fixture_copy architecture/lane.sh
lane_script=$checkout/architecture/lane.sh
cleanup() {
  local code=$? file pid
  for file in "$fixture"/children/* "$fixture"/{server,studio,nix}.pid; do
    if [ -r "$file" ] && IFS= read -r pid < "$file"; then
      kill -TERM "$pid" 2>/dev/null || true
      case "${file##*/}" in
        *[!0-9]*) ;;
        *) kill -TERM "${file##*/}" 2>/dev/null || true ;;
      esac
    fi
  done
  fixture_cleanup "$code"
}
trap cleanup EXIT

mkdir "$fixture/children" "$fixture/builds"
mkfifo "$fixture/hold"
export HARNESS_BUILDS="$fixture/builds" FIXTURE_NOHUP
FIXTURE_NOHUP=$(command -v nohup)
fixture_stub nohup <<'STUB'
[ "$1 $2 $3 $4 $6" = "env -i $BASH -c lane" ] || exit 2
printf 'nohup\t%s\n' "${*:7}" >> "$FIXTURE/wrappers"
exec "$FIXTURE_NOHUP" "$@"
STUB
fixture_stub gh <<'STUB'
printf '%s\n' "$*" >> "$FIXTURE/gh"
[ "$#" = 2 ] && [ "$1" = auth ] && [ "$2" = token ] || exit 2
[ "${FIXTURE_NO_LOGIN:-0}" = 0 ] || exit 1
echo fixture-active-token
STUB
fixture_stub sudo <<'STUB'
printf '%s\n' "$@" > "$FIXTURE/sudo"
[ "$#" = 4 ] && [ "$1 $2 $3" = 'rm -rf --' ]
rmdir -- "$4"
STUB
fixture_stub pgrep <<'STUB'
case "$1" in
  -f)
    if [ -s "$FIXTURE/agent" ] && grep -Eq -- "$2" "$FIXTURE/agent-command"; then
      cat "$FIXTURE/agent"
    fi
    ;;
  -P) if [ -s "$FIXTURE/children/$2" ]; then cat "$FIXTURE/children/$2"; fi ;;
  *) exit 2 ;;
esac
STUB
fixture_stub lsof <<'STUB'
[ "$1 $2 $4 $5 $6" = '-a -p -d cwd -Fn' ]
printf 'p%s\nn%s\n' "$3" "$(cat "$FIXTURE/agent-cwd")"
STUB
fixture_stub caffeinate <<'STUB'
FIXTURE=${HOME%/home}
printf 'caffeinate\t%s\n' "$*" >> "$FIXTURE/wrappers"
[ "$1" = -i ] || exit 2
shift
exec "$@"
STUB
fixture_stub direnv <<'STUB'
FIXTURE=${HOME%/home}
printf 'direnv\t%s\n' "$*" >> "$FIXTURE/wrappers"
case "$1 $2" in
  'allow .') exit 0 ;;
  'exec .') shift 2; exec "$@" ;;
  *) exit 2 ;;
esac
STUB
fixture_stub df <<'STUB'
[ "$1" = -Pk ]
printf 'Filesystem 1024-blocks Used Available\nfixture 99999999 100 33554432\n'
STUB
fixture_stub date <<'STUB'
[ "$1" = '+%Y-%m-%d %H:%M' ]
echo '2026-11-20 10:00'
STUB
cat > "$checkout/architecture/run.sh" <<'STUB'
# started again with the supervisor of main
set -eu
FIXTURE=${HOME%/home}
name=$1
printf '%s %s %s\n' "$BASH" "$0" "$1" > "$FIXTURE/commands/$$"
printf '%s\n' "$$" > "$FIXTURE/$name.pid"
(
  trap 'echo stopped > "$FIXTURE/$$.child-ended"; exit' TERM
  exec 4<> "$FIXTURE/hold"
  echo ready > "$FIXTURE/$$.child-ready"
  read -r unused <&4
) &
child=$!
printf '%s\n' "$child" > "$FIXTURE/children/$$"
trap 'wait "$child"; echo stopped > "$FIXTURE/$$.ended"; exit' TERM
printf '%s\t%s\t%s\t%s\t%s\n' "$0" "$1" "$PWD" "$STEP_LEAD" "${GH_TOKEN:-unset}" >> "$FIXTURE/launches"
printf '%s\n' "${LANE_EXTRA-unset}" "${GATE_LOCK-unset}" "${GATE_KEEP-unset}" > "$FIXTURE/$name.environment"
printf '%s\n' "${HARNESS_GLOBAL_STATE-unset}" > "$FIXTURE/$name.global-state"
printf '%s\n' "${GIT_NO_REPLACE_OBJECTS-unset}" "${GIT_ALLOW_PROTOCOL-unset}" \
  "${GIT_PROTOCOL_FROM_USER-unset}" "${GIT_TERMINAL_PROMPT-unset}" > "$FIXTURE/$name.git-environment"
printf '%s\n' "${HARNESS_CLAUDE_DAILY_LIMIT-unset}" "${HARNESS_AGY_DAILY_LIMIT-unset}" \
  "${HARNESS_FABLE_DAILY_LIMIT-unset}" "${HARNESS_FABLE_COOLDOWN_SECONDS-unset}" > "$FIXTURE/$name.budget-environment"
rc=0
git config --get lane.probe || rc=$?
[ "$rc" = 1 ]
exec 4<> "$FIXTURE/hold"
echo ready > "$FIXTURE/$$.ready"
# Return from the read so Bash can run TERM when the child exits at the same time.
while ! read -r -t 1 unused <&4; do :; done
STUB
echo ':' > "$checkout/.envrc"
fixture_commit
fixture_remote
base=$(git -C "$checkout" rev-parse HEAD)
git -C "$checkout" worktree add -q --detach "$worktrees/server" origin/trunk
touch "$fixture/process-table"

# Resolve the first checkout from a tool in a linked worktree and write nothing.
expect "$(where_lines "$checkout" "$worktrees/server" "$worktrees" "$state" 'lane server')" \
  "$("$BASH" "$worktrees/server/architecture/lane.sh" --where)"
[ ! -e "$state" ]
[ ! -e "$fixture/launches" ]

invoke 2 "$BASH" "$lane_script" start extra
expect 'lane: unknown lane extra (choose from server studio nix)' "$actual"
invoke 2 "$BASH" "$lane_script" stop extra
expect 'lane: unknown lane extra (choose from server studio nix)' "$actual"

bad_start() {
  invoke 2 "$BASH" "$lane_script" start "$@"
  expect 'usage: lane.sh start <lane> [--unless-stopped] [--require-ancestor <commit>] [--for <duration> | --until <HH:MM>] [--daily <duration>] [--provider auto|claude|agy], lane.sh stop <lane>, lane.sh status|sweep|--where' "$actual"
}
bad_start
bad_start server --unknown
bad_start server --unless-stopped --unless-stopped
bad_start server --require-ancestor "$base" --require-ancestor "$base"
bad_start server --require-ancestor
bad_start server --require-ancestor --unless-stopped
for invalid in '' HEAD 012345 abcdefg "${base}a"; do
  bad_start server --require-ancestor "$invalid"
done
bad_start server --for
bad_start server --for ''
bad_start server --for 1h --for 2h
bad_start server --for 1h --until 10:00
bad_start server --daily
bad_start server --daily ''
bad_start server --daily 1h --daily 2h
bad_start server --provider
bad_start server --provider ''
bad_start server --provider agy --provider agy
invoke 2 "$BASH" "$lane_script" start server --for 0m
expect 'controls: 0m is not a duration from 1m to 999h, such as 90m or 1h30m' "$actual"
[ ! -e "$state" ]

reject_worktree() {
  local name=$1
  shift
  invoke 1 "$BASH" "$lane_script" start "$name" "$@"
  expect "lane: $name is not a registered worktree of $checkout ($worktrees/$name)" "${actual##*$'\n'}"
  [ ! -e "$fixture/launches" ]
}

mkdir "$worktrees/nix"
reject_worktree nix
[ ! -e "$worktrees/nix/.cache" ]
rmdir "$worktrees/nix"
touch "$worktrees/nix"
reject_worktree nix
[ -f "$worktrees/nix" ]
rm "$worktrees/nix"
for target in "$worktrees/server" "$fixture/nonexistent"; do
  ln -s "$target" "$worktrees/nix"
  reject_worktree nix
  [ -L "$worktrees/nix" ]
  rm "$worktrees/nix"
done
cp -R "$worktrees/server" "$worktrees/nix"
reject_worktree nix
[ ! -e "$worktrees/nix/.cache" ]
mv "$worktrees/nix" "$fixture/copied-worktree"

mkdir -p "$worktrees/nix/.cache"
ln "$worktrees/server/.git" "$worktrees/nix/.git"
echo 'fixture stop' > "$worktrees/nix/.cache/run.stopped"
printf '%s\n' "$$" > "$worktrees/nix/.cache/run.pid"
printf '%s\n' "bash $worktrees/nix/architecture/run.sh nix" > "$fixture/commands/$$"
reject_worktree nix --unless-stopped
expect 'fixture stop' "$(cat "$worktrees/nix/.cache/run.stopped")"
expect "$$" "$(cat "$worktrees/nix/.cache/run.pid")"
rm "$fixture/commands/$$"
mv "$worktrees/nix" "$fixture/hard-linked-gitfile"

git -C "$checkout" worktree add -q --detach "$worktrees/studio" HEAD
mv "$worktrees/studio/.git" "$fixture/studio-gitfile"
cp "$worktrees/server/.git" "$worktrees/studio/.git"
reject_worktree studio
[ ! -e "$worktrees/studio/.cache" ]
mv "$fixture/studio-gitfile" "$worktrees/studio/.git"
git -C "$checkout" worktree remove "$worktrees/studio"

server_admin=$(git -C "$worktrees/server" rev-parse --path-format=absolute --git-dir)
mv "$worktrees/server/.git" "$fixture/server-gitfile"
ln -s "$fixture/server-gitfile" "$worktrees/server/.git"
reject_worktree server
[ -L "$worktrees/server/.git" ]
rm "$worktrees/server/.git"

# The lane still has a real registration. Point .git at a copied record.
cp -R "$server_admin" "$fixture/copied-server-admin"
printf '%s\n' "$checkout/.git" > "$fixture/copied-server-admin/commondir"
printf 'gitdir: %s\n' "$fixture/copied-server-admin" > "$worktrees/server/.git"
reject_worktree server
[ ! -e "$worktrees/server/.cache" ]
mv "$fixture/server-gitfile" "$worktrees/server/.git"

# An in-place record pointing commondir at another repository or a symlinked
# worktrees table must each be rejected by its own guard.
cp "$server_admin/commondir" "$fixture/server-commondir"
printf '%s\n' "$fixture/upstream/.git" > "$server_admin/commondir"
reject_worktree server
mv "$fixture/server-commondir" "$server_admin/commondir"

mv "$checkout/.git/worktrees" "$fixture/moved-worktrees"
cp "$fixture/moved-worktrees/server/commondir" "$fixture/server-commondir"
printf '%s\n' "$checkout/.git" > "$fixture/moved-worktrees/server/commondir"
ln -s "$fixture/moved-worktrees" "$checkout/.git/worktrees"
reject_worktree server
rm "$checkout/.git/worktrees"
mv "$fixture/server-commondir" "$fixture/moved-worktrees/server/commondir"
mv "$fixture/moved-worktrees" "$checkout/.git/worktrees"

newline_worktree=$fixture/$'linked\nworktree\n'
if mkdir "$newline_worktree" 2>/dev/null; then
  git -C "$checkout" worktree add -q --detach "$newline_worktree" HEAD
  # shellcheck disable=SC2016 # The child loads the helpers with its own checkout paths.
  "$BASH" -euc '
    architecture=$1
    . "$architecture/start-common.sh"
    registered_worktree "$2"
  ' lane-test "$checkout/architecture" "$newline_worktree"
  git -C "$checkout" worktree remove "$newline_worktree"
fi

# A failed listing can still print the lane. A successful listing must name it once.
mv "$fixture/bin/git" "$fixture/bin/git-probe"
fixture_stub git <<'STUB'
FIXTURE=${HOME%/home}
if [ "$*" = "-C $FIXTURE/main checkout worktree list --porcelain -z" ]; then
  case "${FIXTURE_LIST:-}" in
    missing) exit 0 ;;
    duplicate)
      "$FIXTURE/bin/git-probe" "$@" || exit
      printf 'worktree %s\0\0' "$FIXTURE/main checkout-worktrees/server"
      exit 0
      ;;
    failed) "$FIXTURE/bin/git-probe" "$@"; exit 1 ;;
  esac
fi
if [ "${FIXTURE_CREATE_DURING_FETCH:-0}" = 1 ] && [ "${5:-}" = fetch ]; then
  mkdir "$FIXTURE/main checkout-worktrees/nix"
fi
exec "$FIXTURE/bin/git-probe" "$@"
STUB
for mode in missing duplicate failed; do
  FIXTURE_LIST=$mode reject_worktree server
done
FIXTURE_CREATE_DURING_FETCH=1 GH_TOKEN=fixture-token reject_worktree nix
[ ! -e "$worktrees/nix/.cache" ]
rmdir "$worktrees/nix"

export STEP_LEAD='fixture lead'
echo "$$" > "$fixture/agent"
echo "$worktrees/server" > "$fixture/agent-cwd"
echo 'claude fixture' > "$fixture/agent-command"
invoke 1 "$BASH" "$lane_script" start server
expect "$(printf '%s\n' "server: process $$ already works in $worktrees/server:" '00:01 claude fixture' 'Let it finish and close it, then run this again.')" "$actual"
[ ! -e "$fixture/launches" ]
for runner in agy antigravity; do
  printf '/opt/homebrew/bin/%s --agent harness-owner\n' "$runner" > "$fixture/agent-command"
  FIXTURE_AGENT_NAME=$runner invoke 1 "$BASH" "$lane_script" start server
  expect "$(printf '%s\n' "server: process $$ already works in $worktrees/server:" "00:01 $runner fixture" 'Let it finish and close it, then run this again.')" "$actual"
  [ ! -e "$fixture/launches" ]
done
for command_line in 'vim agy-settings.json' 'vim /tmp/agy'; do
  printf '%s\n' "$command_line" > "$fixture/agent-command"
  FIXTURE_NO_LOGIN=1 invoke 1 "$BASH" "$lane_script" start server
  expect $'lane: no leftover Nix build folders\nlane: sign in with gh auth login or set GH_TOKEN' "$actual"
  [ ! -e "$fixture/launches" ]
done
rm "$fixture/gh"
: > "$fixture/agent"

# Only the ended build counts. A live build, a symlink and an unrelated folder stay.
mkdir "$HARNESS_BUILDS/nix-999999999-0" "$HARNESS_BUILDS/nix-123-0" "$HARNESS_BUILDS/nix-other"
ln -s "$HARNESS_BUILDS/nix-other" "$HARNESS_BUILDS/nix-999999998-0"
printf '%s bash\n123 nix-daemon\n' "$$" > "$fixture/process-table"
# Include each launcher PID in the synthetic process listing, like ps -A would.
mv "$fixture/bin/ps" "$fixture/bin/ps-probe"
fixture_stub ps <<'STUB'
if [ "$*" = '-A -o pid=,comm=' ]; then
  if [ "${SWEEP_PARTIAL:-0}" = 0 ]; then
    for file in "$FIXTURE"/lane-probe-pid.*; do
      [ -s "$file" ] && printf '%s bash\n' "${file##*.}"
    done
  fi
fi
exec "$FIXTURE/bin/ps-probe" "$@"
STUB

# Run sweep and start through a shell that records the PID before exec.
launch_lane() {
  # shellcheck disable=SC2016 # The child records its own PID before exec.
  "$BASH" -c 'printf "%s\n" "$$" > "$FIXTURE/lane-probe-pid.$$"; exec "$@"' fixture-lane "$BASH" "$lane_script" "$@"
}
sweep=$(printf 'lane: 1 leftover Nix build folders; run in a terminal: bash %q sweep' "$lane_script")
expect "$sweep" "$(launch_lane sweep </dev/null)"
[ ! -e "$fixture/sudo" ]
[ -d "$HARNESS_BUILDS/nix-999999999-0" ]
expect 'lane: no leftover Nix build folders' "$(SWEEP_PARTIAL=1 launch_lane sweep </dev/null)"
[ ! -e "$fixture/sudo" ]

# Some Nix build sandboxes have no PTY. The nonterminal path always runs.
pty() {
  if [[ $OSTYPE == darwin* ]]; then script -q /dev/null "$@"
  else script -qec "$(printf '%q ' "$@")" /dev/null; fi
}
if command -v script >/dev/null && pty "$BASH" -c '[ -t 0 ]' </dev/null >/dev/null 2>&1; then
  # shellcheck disable=SC2016 # The child records its own PID before exec.
  pty "$BASH" -c 'printf "%s\n" "$$" > "$FIXTURE/lane-probe-pid.$$"; exec "$@"' fixture-lane \
    "$BASH" "$lane_script" sweep </dev/null > "$fixture/sweep-terminal"
  expect $'lane: removing 1 leftover Nix build folders; this needs your password\nlane: 32 GiB are free now (before: 32 GiB)' \
    "$(tr -d '\r' < "$fixture/sweep-terminal" | sed -n 's/^.*lane: /lane: /p')"
  expect "$(printf 'rm\n-rf\n--\n%s' "$HARNESS_BUILDS/nix-999999999-0")" "$(cat "$fixture/sudo")"
  [ ! -e "$HARNESS_BUILDS/nix-999999999-0" ]
  mkdir "$HARNESS_BUILDS/nix-999999999-0"
  rm "$fixture/sudo"
fi

head=$(fixture_advance upstream)
export GH_TOKEN=fixture-token
export LANE_EXTRA=outside GATE_LOCK="$fixture/other gate.lock" GATE_KEEP="$fixture/gate links"
launch_message() {
  printf '%s: started in the background.\n  status:  bash %q status\n  follow:  tail -f %q\n  stop:    bash %q stop %s\n' \
    "$1" "$lane_script" "$worktrees/$1/.cache/run.log" "$lane_script" "$1"
}
ready_to_stop() {
  [ -s "$fixture/$1.ready" ] && [ -s "$fixture/$1.child-ready" ]
}
assert_stopped() {
  local pid=$1 child
  child=$(cat "$fixture/children/$pid")
  await test -s "$fixture/$pid.child-ended"
  await test -s "$fixture/$pid.ended"
  await fixture_dead "$child"
  await fixture_dead "$pid"
}
GIT_NO_REPLACE_OBJECTS=0 GIT_PROTOCOL_FROM_USER=0 GIT_TERMINAL_PROMPT=0 \
  GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=lane.probe GIT_CONFIG_VALUE_0=outside \
  HARNESS_CLAUDE_DAILY_LIMIT=7 HARNESS_AGY_DAILY_LIMIT=3 HARNESS_FABLE_DAILY_LIMIT=2 HARNESS_FABLE_COOLDOWN_SECONDS=60 \
  HARNESS_GLOBAL_STATE="$fixture/shared state" invoke 0 launch_lane start server </dev/null
expect "$sweep"$'\n'"$(launch_message server)" "$actual"
pid=$(cat "$worktrees/server/.cache/run.pid")
await ready_to_stop "$pid"
await test -s "$fixture/server.environment"
expect "$(printf 'unset\nunset\n%s' "$GATE_KEEP")" "$(cat "$fixture/server.environment")"
expect "$fixture/shared state" "$(cat "$fixture/server.global-state")"
expect $'1\nfile\n0\n0' "$(cat "$fixture/server.git-environment")"
expect $'7\n3\n2\n60' "$(cat "$fixture/server.budget-environment")"
expect "$(printf '%s\tserver\t%s\tfixture lead\tfixture-token' "$worktrees/server/architecture/run.sh" "$worktrees/server")" "$(cat "$fixture/launches")"
expect "$(printf 'direnv\tallow .\nnohup\tdirenv exec . caffeinate -i %s %s server\ndirenv\texec . caffeinate -i %s %s server\ncaffeinate\t-i %s %s server' \
  "$BASH" "$worktrees/server/architecture/run.sh" "$BASH" "$worktrees/server/architecture/run.sh" \
  "$BASH" "$worktrees/server/architecture/run.sh")" "$(cat "$fixture/wrappers")"
expect '--- started 2026-11-20 10:00 ---' "$(cat "$worktrees/server/.cache/run.log")"
[ ! -e "$fixture/gh" ]
[ ! -e "$fixture/sudo" ]
[ "$(git -C "$checkout" rev-parse HEAD)" = "$head" ]
[ "$(git -C "$worktrees/server" rev-parse HEAD)" = "$head" ]
[ "$pid" = "$(cat "$fixture/server.pid")" ]

# A running supervisor must already hold the requested commit, even with a stop marker.
later=$(git -C "$checkout" commit-tree 'HEAD^{tree}' -p "$head" -m 'not in the running lane')
running_error="lane: server already runs without $later in $worktrees/server"
invoke 1 launch_lane start server --require-ancestor "$later"
expect "$running_error" "$actual"
[ ! -e "$worktrees/server/.cache/run.stopped" ]
echo 'fixture stop' > "$worktrees/server/.cache/run.stopped"
for option in '' --unless-stopped; do
  invoke 1 launch_lane start server --require-ancestor "$later" ${option:+"$option"}
  expect "$running_error" "$actual"
  expect 'fixture stop' "$(cat "$worktrees/server/.cache/run.stopped")"
done
invoke 0 launch_lane start server --require-ancestor "$base" --unless-stopped
expect "server: stopped by a person on fixture stop; start it with: bash architecture/lane.sh start server --require-ancestor $base" "$actual"
[ "$pid" = "$(cat "$worktrees/server/.cache/run.pid")" ]
unset STEP_LEAD GH_TOKEN
echo '2026-11-20 09:00' > "$worktrees/server/.cache/run.stopped"
invoke 0 launch_lane start server
expect $'server already runs.\n'"$(launch_lane status)" "$actual"
[ "$(awk 'END {print NR}' "$fixture/launches")" = 1 ]
[ ! -e "$worktrees/server/.cache/run.stopped" ]

echo 'ready card' > "$worktrees/server/.cache/run.status"
printf '%s\n' first second third fourth fifth sixth seventh eighth ninth tenth > "$worktrees/server/.cache/run.history"
disk=$(printf 'disk: 1 leftover Nix build folders; remove them with: bash %q sweep' "$lane_script")
expect "$(
  printf '%s\n' 'server: RUNNING' '  now: ready card' '  last sessions:' \
    '    third' '    fourth' '    fifth' '    sixth' '    seventh' '    eighth' '    ninth' '    tenth' \
    'studio: not running' '  no worktree yet' 'nix: not running' '  no worktree yet' \
    'disk: 32 GiB free; a session needs 15' "$disk"
)" "$(launch_lane status)"

expect 'server: stopped' "$(launch_lane stop server)"
assert_stopped "$pid"
[ ! -e "$worktrees/server/.cache/run.pid" ]
expect '2026-11-20 10:00' "$(cat "$worktrees/server/.cache/run.stopped")"
expect 'server: stopped by a person on 2026-11-20 10:00' "$(launch_lane status | head -n 1)"
invoke 0 launch_lane start server --unless-stopped
expect 'server: stopped by a person on 2026-11-20 10:00; start it with: bash architecture/lane.sh start server' "$actual"
invoke 0 launch_lane start server --unless-stopped --require-ancestor "$later"
expect "server: stopped by a person on 2026-11-20 10:00; start it with: bash architecture/lane.sh start server --require-ancestor $later" "$actual"
[ "$(awk 'END {print NR}' "$fixture/launches")" = 1 ]

# A stale PID or a live unrelated command may never be signalled.
(exec 4<> "$fixture/hold"; read -r _ <&4) &
unrelated=$!
echo "$unrelated" > "$fixture/children/unrelated"
for impostor in 999999999 "$unrelated"; do
  echo "$impostor" > "$worktrees/server/.cache/run.pid"
  echo "echo architecture/run.sh server" > "$fixture/commands/$impostor"
  rm -f "$worktrees/server/.cache/run.stopped"
  expect 'server: not running' "$(launch_lane status | head -n 1)"
  expect 'server: was not running' "$(launch_lane stop server)"
  [ ! -e "$worktrees/server/.cache/run.pid" ]
done
kill -0 "$unrelated"
kill -TERM "$unrelated"
wait "$unrelated" 2>/dev/null || true
rm "$fixture/children/unrelated"
[ -f "$worktrees/server/.cache/run.stopped" ]
# Hold the first start inside gh, after it has checked the PID. The second
# must wait for that launch and then see the supervisor.
fixture_stub gh <<'STUB'
printf '%s\n' "$*" >> "$FIXTURE/gh"
[ "$*" = 'auth token' ] || exit 2
[ "${FIXTURE_NO_LOGIN:-0}" = 0 ] || exit 1
if [ "${HOLD_LOGIN:-0}" = 1 ]; then
  echo ready > "$FIXTURE/login-ready"
  exec 7<> "$FIXTURE/login"
  read -r ignored <&7
fi
echo fixture-active-token
STUB
mkfifo "$fixture/login"
HOLD_LOGIN=1 launch_lane start server </dev/null > "$fixture/first-start" 2>&1 &
first_start=$!
await test -s "$fixture/login-ready"
launch_lane start server </dev/null > "$fixture/second-start" 2>&1 &
second_start=$!
sleep 0.5
printf 'continue\n' > "$fixture/login"
wait "$first_start"
wait "$second_start"
expect 'server: started in the background.' "$(grep '^server:' "$fixture/first-start")"
expect 'server already runs.' "$(head -n 1 "$fixture/second-start")"
expect 2 "$(awk 'END {print NR}' "$fixture/launches")"
expect "$(printf '%s\tserver\t%s\tclaude -p --model opus --effort high --strict-mcp-config --permission-mode auto\tfixture-active-token' \
  "$worktrees/server/architecture/run.sh" "$worktrees/server")" "$(tail -n 1 "$fixture/launches")"
[ ! -e "$worktrees/server/.cache/run.stopped" ]
new_pid=$(cat "$worktrees/server/.cache/run.pid")
await ready_to_stop "$new_pid"
expect 'server: stopped' "$(launch_lane stop server)"
assert_stopped "$new_pid"
: > "$fixture/gh"

# A clean, missing worktree uses the configured main; changes in the main
# checkout prevent its update. A dirty pre-marker lane still uses the fallback.
export STEP_LEAD='fixture lead'
printf 'local\n' >> "$checkout/tracked"
new=$(fixture_advance third)
reject_missing_ancestor() {
  local oid=$1
  GH_TOKEN=fixture-token invoke 1 launch_lane start nix --require-ancestor "$oid" </dev/null
  expect "lane: origin/trunk does not hold $oid; fetch trunk before creating $worktrees/nix" "${actual##*$'\n'}"
  [ ! -e "$worktrees/nix" ]
}
git -C "$checkout" remote set-url origin "$fixture/unavailable"
reject_missing_ancestor "$new"
git -C "$checkout" remote set-url origin "$fixture/remote"
FIXTURE_NO_LOGIN=1 invoke 1 launch_lane start nix </dev/null
expect "$sweep"$'\nlane: sign in with gh auth login or set GH_TOKEN' "$actual"
[ ! -e "$worktrees/nix" ]
invoke 0 launch_lane start nix --require-ancestor "$new" </dev/null
expect "$sweep"$'\n'"lane: making the worktree of the nix lane at $worktrees/nix"$'\n'"$(launch_message nix)" "$actual"
nix_pid=$(cat "$worktrees/nix/.cache/run.pid")
await ready_to_stop "$nix_pid"
[ "$(git -C "$worktrees/nix" rev-parse HEAD)" = "$new" ]
[ "$(git -C "$worktrees/nix" reflog show --format=%H HEAD | tail -n 1)" = "$new" ]
[ "$(git -C "$checkout" rev-parse HEAD)" = "$head" ]
expect 'nix: stopped' "$(launch_lane stop nix)"
assert_stopped "$nix_pid"

git -C "$checkout" restore tracked
git -C "$checkout" switch -qc work
new=$(fixture_advance fourth)
git -C "$checkout" worktree add -q --detach "$worktrees/studio" "$base"
echo 'exit 88' > "$worktrees/studio/architecture/run.sh"
rm "$worktrees/studio/.envrc"
reject_existing_ancestor() {
  GH_TOKEN=fixture-token invoke 1 launch_lane start studio --require-ancestor "$new" </dev/null
  expect "lane: studio does not hold $new; preserve or reset $worktrees/studio first" "${actual##*$'\n'}"
  [ ! -e "$worktrees/studio/.cache/run.pid" ]
}
mkdir "$worktrees/studio/.cache"
echo 'fixture stop' > "$worktrees/studio/.cache/run.stopped"
reject_existing_ancestor
expect 'fixture stop' "$(cat "$worktrees/studio/.cache/run.stopped")"
expect 'exit 88' "$(cat "$worktrees/studio/architecture/run.sh")"
[ "$(git -C "$worktrees/studio" rev-parse HEAD)" = "$base" ]
invoke 0 launch_lane start studio </dev/null
studio_pid=$(cat "$worktrees/studio/.cache/run.pid")
await ready_to_stop "$studio_pid"
rm -f "$worktrees/server/.cache/run.stopped"
printf '%s\n' "$studio_pid" > "$worktrees/server/.cache/run.pid"
expect 'server: not running' "$(launch_lane status | head -n 1)"
expect 'server: was not running' "$(launch_lane stop server)"
fixture_alive "$studio_pid"
expect "$(printf '%s\tstudio\t%s\tfixture lead\tfixture-active-token' "$checkout/architecture/run.sh" "$worktrees/studio")" "$(tail -n 1 "$fixture/launches")"
expect $'auth token\nauth token\nauth token' "$(cat "$fixture/gh")"
expect "$(printf 'caffeinate\t-i %s %s studio' "$BASH" "$checkout/architecture/run.sh")" "$(tail -n 1 "$fixture/wrappers")"
[ "$(grep -c '^direnv' "$fixture/wrappers")" = 6 ]
[ "$(git -C "$checkout" rev-parse HEAD)" = "$head" ]
[ "$(git -C "$checkout" rev-parse origin/trunk)" = "$new" ]
[ "$(git -C "$checkout" branch --show-current)" = work ]
[ "$(git -C "$worktrees/studio" rev-parse HEAD)" = "$base" ]
expect 'studio: stopped' "$(launch_lane stop studio)"
assert_stopped "$studio_pid"

git -C "$worktrees/studio" restore .envrc architecture/run.sh
git -C "$worktrees/studio" commit -q --allow-empty -m 'diverged'
diverged=$(git -C "$worktrees/studio" rev-parse HEAD)
rm "$worktrees/studio/.cache/run.stopped"
reject_existing_ancestor
[ ! -e "$worktrees/studio/.cache/run.stopped" ]
[ "$(git -C "$worktrees/studio" rev-parse HEAD)" = "$diverged" ]

# Hide wrappers that may be available on the host. The lane still starts
# when the shell has neither caffeinate nor direnv.
cat > "$fixture/no-launchers" <<'ENV'
command() {
  case "$*" in '-v caffeinate'|'-v direnv') return 1 ;; esac
  builtin command "$@"
}
ENV
BASH_ENV="$fixture/no-launchers" invoke 0 launch_lane start server </dev/null
pid=$(cat "$worktrees/server/.cache/run.pid")
await ready_to_stop "$pid"
expect "$(printf 'nohup\t%s %s server' "$BASH" "$worktrees/server/architecture/run.sh")" "$(tail -n 1 "$fixture/wrappers")"
expect 'server: stopped' "$(launch_lane stop server)"
assert_stopped "$pid"
# A local tag named origin/<main> must never hijack worktree creation or fast-forward.
git -C "$checkout" commit -q --allow-empty -m "colliding tag target"
tag_commit=$(git -C "$checkout" rev-parse HEAD)
git -C "$checkout" reset -q --hard HEAD~1
git -C "$checkout" tag origin/trunk "$tag_commit"
git -C "$checkout" worktree remove --force "$worktrees/nix"
reject_missing_ancestor "$tag_commit"
git -C "$checkout" tag -a fixture-tag -m 'annotated fixture tag' "$new"
reject_missing_ancestor "$(git -C "$checkout" rev-parse refs/tags/fixture-tag)"

# With no exact remote ref, even a tag named for the full ref must not be used.
git -C "$checkout" remote set-url origin "$fixture/unavailable"
git -C "$checkout" update-ref -d refs/remotes/origin/trunk
git -C "$checkout" tag refs/remotes/origin/trunk "$tag_commit"
reject_missing_ancestor "$tag_commit"
GH_TOKEN=fixture-token invoke 1 launch_lane start nix </dev/null
expect "lane: origin/trunk is missing; fetch trunk before creating $worktrees/nix" "${actual##*$'\n'}"
[ ! -e "$worktrees/nix" ]

# Put a descendant of the existing lane in the colliding tag as well.
forged_tip=$(git -C "$checkout" commit-tree "$new^{tree}" -p "$new" -m 'colliding tag descendant')
git -C "$checkout" tag -f refs/remotes/origin/trunk "$forged_tip" >/dev/null
GH_TOKEN=fixture-token invoke 1 launch_lane start server --require-ancestor "$forged_tip" </dev/null
expect "lane: server does not hold $forged_tip; preserve or reset $worktrees/server first" "${actual##*$'\n'}"
[ "$(git -C "$worktrees/server" rev-parse HEAD)" = "$new" ]
[ ! -e "$worktrees/server/.cache/run.pid" ]

git -C "$checkout" tag -d refs/remotes/origin/trunk >/dev/null
git -C "$checkout" remote set-url origin "$fixture/remote"
BASH_ENV="$fixture/no-launchers" invoke 0 launch_lane start nix </dev/null
nix_pid=$(cat "$worktrees/nix/.cache/run.pid")
await ready_to_stop "$nix_pid"
[ "$(git -C "$worktrees/nix" rev-parse HEAD)" = "$new" ]
expect 'nix: stopped' "$(launch_lane stop nix)"
assert_stopped "$nix_pid"

fifth=$(fixture_advance fifth)
printf '%s\n' "$fifth" > "$fixture/shallow"
BASH_ENV="$fixture/no-launchers" GIT_DIR=/dev/null GIT_SHALLOW_FILE="$fixture/shallow" \
  invoke 0 launch_lane start server --require-ancestor "${fifth:0:8}" </dev/null
pid=$(cat "$worktrees/server/.cache/run.pid")
await ready_to_stop "$pid"
[ "$(git -C "$worktrees/server" rev-parse HEAD)" = "$fifth" ]
GIT_SHALLOW_FILE="$fixture/shallow" invoke 0 launch_lane start server --require-ancestor "$new"
expect $'server already runs.\n'"$(launch_lane status)" "$actual"
expect 'server: stopped' "$(launch_lane stop server)"
assert_stopped "$pid"
git -C "$checkout" tag -d origin/trunk >/dev/null

# The time window. The supervisor of this commit records that it reads the
# controls; it can hold that record back, or run below a caffeinate that stays.
rm "$worktrees/server/.cache/run.stopped"
controls_file=$state/run.controls
printf 'cat "%s"\n' "$fixture/now" > "$fixture/clock"
echo 1000000 > "$fixture/now"
export RUN_NOW="$BASH $fixture/clock" GH_TOKEN=fixture-token FIXTURE_DATE
FIXTURE_DATE=$(PATH=${PATH#"$fixture/bin:"} command -v date)
fixture_stub date <<'STUB'
if [ "$1" = '+%Y-%m-%d %H:%M' ]; then echo '2026-11-20 10:00'; else exec "$FIXTURE_DATE" "$@"; fi
STUB
mkdir "$fixture/parents"
{
  sed -n '1,/^name=/p' "$fixture/upstream/architecture/run.sh"
  cat <<'STUB'
# Reads controls.sh.
printf '%s\n' "${HARNESS_FROM_LANE-unset}" > "$FIXTURE/$name.from-lane"
[ ! -e .cache/run.controls-pid ] || echo leftover > "$FIXTURE/$name.leftover"
[ -e "$FIXTURE/no-record" ] || printf '%s\nFri Nov 20 10:00:00 2026\n' "$$" > .cache/run.controls-pid
STUB
  sed '1,/^name=/d' "$fixture/upstream/architecture/run.sh"
} > "$fixture/controls-run.sh"
cp "$fixture/controls-run.sh" "$fixture/upstream/architecture/run.sh"
git -C "$fixture/upstream" add architecture/run.sh
fixture_advance controls >/dev/null
start_window() {
  launches=$(awk 'END {print NR}' "$fixture/launches")
  BASH_ENV="$fixture/no-launchers" invoke 0 launch_lane start "$@" </dev/null
}
launched() { expect "$((launches + $1))" "$(awk 'END {print NR}' "$fixture/launches")"; }
window_line() { printf 'controls: deadline=%s daily=%s provider=%s; running lanes and the owner loop take them at their next pass' "$1" "${2:-none}" "${3:-auto}"; }
stop_server() {
  pid=$(cat "$worktrees/server/.cache/run.pid")
  await ready_to_stop "$pid"
  expect 'server: stopped' "$(launch_lane stop server)"
  assert_stopped "$pid"
  rm "$worktrees/server/.cache/run.stopped"
}

# A flag sets the deadline once. The run learns that lane.sh started it, and no
# record of an earlier run can pass for its own.
printf '%s\nFri Nov 20 10:00:00 2026\n' "$$" > "$worktrees/server/.cache/run.controls-pid"
start_window server --for 2h
expect "$(window_line '1970-01-12 15:46')" "$(grep '^controls:' <<< "$actual")"
expect 'deadline=1007200' "$(cat "$controls_file")"
launched 1
expect 1 "$(cat "$fixture/server.from-lane")"
[ ! -e "$fixture/server.leftover" ]
[[ $actual != *'not yet confirmed'* ]]
server_pid=$(cat "$worktrees/server/.cache/run.pid")

# A running lane takes a new flag without a restart.
start_window server --until 23:00
expect "$(window_line '1970-01-12 23:00')" "${actual%%$'\n'*}"
expect 'server already runs.' "$(sed -n 2p <<< "$actual")"
expect 'deadline=1033200' "$(cat "$controls_file")"
launched 0

# Its file holds the controls now, but a process without the record of its own
# PID and start time parsed an older one. The flag is refused and not written.
mv "$worktrees/server/.cache/run.controls-pid" "$fixture/record"
for record in none "$$" "$server_pid"; do
  if [ "$record" != none ]; then printf '%s\nan earlier start\n' "$record" > "$worktrees/server/.cache/run.controls-pid"; fi
  for lane in server studio; do
    BASH_ENV="$fixture/no-launchers" invoke 1 launch_lane start "$lane" --for 4h </dev/null
    expect 'lane: server runs a supervisor without controls (deadline); stop it first' "$actual"
  done
  expect 'deadline=1033200' "$(cat "$controls_file")"
done
mv "$fixture/record" "$worktrees/server/.cache/run.controls-pid"

# This record names no third line, as the first supervisors with a window wrote
# it: they follow the deadline and not the cap.
BASH_ENV="$fixture/no-launchers" invoke 1 launch_lane start studio --daily 4h </dev/null
expect 'lane: server runs a supervisor without controls (daily); stop it first' "$actual"
expect 'deadline=1033200' "$(cat "$controls_file")"
# The default cap of the host is refused in the same way, before a flag is written.
HARNESS_DAILY_RUNTIME=4h BASH_ENV="$fixture/no-launchers" invoke 1 launch_lane start studio --for 4h </dev/null
expect 'lane: server runs a supervisor without controls (deadline daily); stop it first' "$actual"
expect 'deadline=1033200' "$(cat "$controls_file")"
{ sed 2q "$worktrees/server/.cache/run.controls-pid"; echo 'deadline daily'; } > "$fixture/record"
mv "$fixture/record" "$worktrees/server/.cache/run.controls-pid"
start_window server --daily 4h
expect "$(window_line '1970-01-12 23:00' 4h)" "${actual%%$'\n'*}"
expect $'deadline=1033200\ndaily=4h' "$(cat "$controls_file")"
launched 0
# The default of the host does not replace a cap that a person set or ended.
for daily in 4h 0; do
  echo deadline=1033200 > "$controls_file"
  HARNESS_DAILY_RUNTIME=5m start_window server --daily "$daily"
  HARNESS_DAILY_RUNTIME=9h start_window server
  expect "daily=$daily" "$(sed -n 2p "$controls_file")"
done
# A default or a cap that is invalid is refused before a flag is written.
echo deadline=1033200 > "$controls_file"
HARNESS_DAILY_RUNTIME=5m invoke 2 launch_lane start server --for 4h </dev/null
expect 'controls: a daily cap of 5m leaves no time for a session' "$actual"
expect 'deadline=1033200' "$(cat "$controls_file")"
# A supervisor that follows the window and the cap would start the provider that a pin refuses.
echo deadline=1033200 > "$controls_file"
STEP_LEAD='agy own' BASH_ENV="$fixture/no-launchers" invoke 1 launch_lane start studio --provider agy </dev/null
expect 'lane: server runs a supervisor without controls (provider); stop it first' "$actual"
expect 'deadline=1033200' "$(cat "$controls_file")"
{ sed 2q "$worktrees/server/.cache/run.controls-pid"; echo 'deadline daily provider'; } > "$fixture/record"
mv "$fixture/record" "$worktrees/server/.cache/run.controls-pid"
invoke 2 launch_lane start server --provider gemini </dev/null
expect 'controls: gemini is not a provider; use auto, claude or agy' "$actual"
expect 'deadline=1033200' "$(cat "$controls_file")"
STEP_LEAD='bash own lead' invoke 2 launch_lane start server --provider agy </dev/null
expect 'controls: pinned to agy; STEP_LEAD is not a claude or agy command' "$actual"
expect 'deadline=1033200' "$(cat "$controls_file")"
STEP_LEAD='agy own' start_window server --provider agy
expect "$(window_line '1970-01-12 23:00' none agy)" "${actual%%$'\n'*}"
expect $'deadline=1033200\nprovider=agy' "$(cat "$controls_file")"
start_window server --provider auto
expect $'deadline=1033200\nprovider=auto' "$(cat "$controls_file")"
# A stop does not read the controls.
echo daily=often > "$controls_file"
stop_server
echo deadline=1033200 > "$controls_file"

# The routine restart starts nothing after the deadline; a person's start does.
echo 1032300 > "$fixture/now"
start_window server --unless-stopped
expect 'server: the time window ended at 1970-01-12 23:00' "$actual"
launched 0
expect 'deadline=1033200' "$(cat "$controls_file")"
[ ! -e "$worktrees/server/.cache/run.stopped" ]
echo 1032299 > "$fixture/now"
start_window server --unless-stopped
launched 1
stop_server
echo 1040000 > "$fixture/now"
start_window server
launched 1
expect 'deadline=' "$(cat "$controls_file")"
stop_server

# A supervisor that never writes its record is reported and keeps running.
touch "$fixture/no-record"
start_window server --for 2h
expect 'server: started; controls not yet confirmed' "${actual##*$'\n'}"
fixture_alive "$(cat "$worktrees/server/.cache/run.pid")"
stop_server

# direnv can still build its shell when the start returns. The start waits for
# nothing, and a flag then goes by the file that will run.
fixture_stub direnv <<'STUB'
FIXTURE=${HOME%/home}
[ "$1 $2" = 'exec .' ] || exit 0
printf 'direnv %s\n' "$*" > "$FIXTURE/commands/$$"
exec 4<> "$FIXTURE/hold"
trap 'exit 143' TERM
while ! read -r -t 1 unused <&4; do :; done
STUB
start_window_cold() {
  launches=$(awk 'END {print NR}' "$fixture/launches")
  invoke 0 launch_lane start "$@" </dev/null
}
start_window_cold server --for 2h
[[ $actual != *'not yet confirmed'* ]]
fixture_alive "$(cat "$worktrees/server/.cache/run.pid")"
start_window_cold server --for 3h
expect 'deadline=1050800' "$(cat "$controls_file")"
launched 0
expect 'server: stopped' "$(launch_lane stop server)"
rm "$worktrees/server/.cache/run.stopped" "$fixture/no-record"

# On macOS caffeinate stays as the parent of the supervisor.
rm "$fixture/bin/direnv"
fixture_stub direnv <<'STUB'
[ "$1 $2" = 'exec .' ] || exit 0
shift 2
exec "$@"
STUB
fixture_stub caffeinate <<'STUB'
FIXTURE=${HOME%/home}
printf 'caffeinate %s\n' "$*" > "$FIXTURE/commands/$$"
shift
trap 'wait "$child"; echo stopped > "$FIXTURE/caffeinate-ended"; exit' TERM
"$@" &
child=$!
echo "$child" > "$FIXTURE/children/$$"
echo "$$" > "$FIXTURE/parents/$child"
wait "$child"
STUB
start_window_cold server --for 2h
[[ $actual != *'not yet confirmed'* ]]
[ "$(sed -n 1p "$worktrees/server/.cache/run.controls-pid")" != "$(cat "$worktrees/server/.cache/run.pid")" ]
start_window_cold server --for 3h
expect 'server already runs.' "$(sed -n 2p <<< "$actual")"
run_child=$(cat "$fixture/server.pid")
await ready_to_stop "$run_child"
expect 'server: stopped' "$(launch_lane stop server)"
assert_stopped "$run_child"
await test -e "$fixture/caffeinate-ended"
rm "$worktrees/server/.cache/run.stopped"

# A window needs a supervisor that reads it, from the lane or the main checkout.
printf '# started again with the supervisor of main\nexit 88\n' > "$worktrees/server/architecture/run.sh"
launches=$(awk 'END {print NR}' "$fixture/launches")
git -C "$checkout" switch -q --detach "$fifth"
BASH_ENV="$fixture/no-launchers" invoke 2 launch_lane start server </dev/null
expect 'lane: no supervisor here follows the run controls (deadline); update the main checkout' "${actual##*$'\n'}"
launched 0
git -C "$checkout" switch -q --detach origin/trunk
start_window server
launched 1
expect "$checkout/architecture/run.sh" "$(tail -n 1 "$fixture/launches" | cut -f 1)"
stop_server

# A cap needs a supervisor whose controls.sh names it, and here none does.
sed -i.bak '/^controls_keys=/d' "$checkout/architecture/controls.sh"
start_window_refused() {
  launches=$(awk 'END {print NR}' "$fixture/launches")
  BASH_ENV="$fixture/no-launchers" invoke 2 launch_lane start "$@" </dev/null
  launched 0
}
rm "$controls_file"
HARNESS_DAILY_RUNTIME=3h start_window_refused server
expect 'lane: no supervisor here follows the run controls (daily); update the main checkout' "${actual##*$'\n'}"
expect 'daily=3h' "$(cat "$controls_file")"
echo provider=agy > "$controls_file"
STEP_LEAD='agy own' start_window_refused server
expect 'lane: no supervisor here follows the run controls (provider); update the main checkout' "${actual##*$'\n'}"
echo daily=3h > "$controls_file"
mv "$checkout/architecture/controls.sh.bak" "$checkout/architecture/controls.sh"
start_window server
launched 1
expect "$checkout/architecture/run.sh" "$(tail -n 1 "$fixture/launches" | cut -f 1)"
stop_server
echo 'lane-test: start, stop, worktrees, process identity, sweep, status, the time window, the daily cap and the provider pin pass'
