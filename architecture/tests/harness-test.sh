#!/usr/bin/env bash
set -euo pipefail
# shellcheck source=architecture/tests/start-fixture.sh
. "$(dirname -- "$0")/start-fixture.sh"
fixture_init
fixture_session_commands
cleanup() {
  local code=$? file pid
  for file in "$fixture/holder.parent" "$fixture"/fresh-*.pid; do
    if [ -r "$file" ] && IFS= read -r pid < "$file"; then
      kill -TERM "$pid" 2>/dev/null || true
    fi
  done
  fixture_cleanup "$code"
}
trap cleanup EXIT
fixture_copy architecture/harness.sh
fixture_copy architecture/read-retry.sh
fixture_copy architecture/lane.sh
mv "$checkout/architecture/lane.sh" "$checkout/architecture/lane-real.sh"

mkdir -p "$checkout/.agents/agents"
touch "$checkout/.agents/agents/harness-owner.md" "$checkout/.agents/hooks.json" "$checkout/architecture/owner/agy-settings.json"
mkdir -p "$checkout/.claude/agents"
touch "$checkout/.claude/agents/harness-owner.md" "$checkout/architecture/owner/settings.json"
cat > "$checkout/architecture/run.sh" <<'STUB'
# started again with the supervisor of main
FIXTURE=${HOME%/home}
printf '%s %s %s\n' "$BASH" "$0" "$1" > "$FIXTURE/commands/$$"
printf '%s\n' "$$" > "$FIXTURE/fresh-$1.pid"
while [ ! -e "$FIXTURE/no-ready-cards" ]; do sleep 0.05; done
printf 'no ready card in %s\n' "$1"
STUB

for tool in lane.sh host-series.sh gate-times.sh owner/session.sh; do
  cat > "$checkout/architecture/$tool" <<'STUB'
set -eu
{
  printf '%s' "${0##*/}"
  printf '\t%s' "$@"
  printf '\n'
} >> "$FIXTURE/calls"
if [ "${FRESH:-0}" = 1 ] && [ "${0##*/}:$1" = lane.sh:start ]; then
  exec "$BASH" "${0%/*}/lane-real.sh" "$@"
fi
case "${0##*/}:$*" in
  'lane.sh:start studio --unless-stopped')
    printf 'studio already runs.\nserver: RUNNING\n' ;;
  'lane.sh:start server'*) exec "$BASH" "${0%/*}/lane-real.sh" "$@" ;;
  'lane.sh:start idle --unless-stopped')
    if [ "${WINDOW_ENDED:-0}" = 1 ]; then
      echo 'idle: the time window ended at 1970-01-12 15:46'
      exit
    fi
    echo 'lane: 1 leftover Nix build folders; run in a terminal: bash lane.sh sweep'
    echo 'idle: started in the background.' ;;
  'host-series.sh:start '*)
    if [ "${FAILED_PART:-}" = host ]; then
      printf 'host probe error\nhost requires macOS\n\n' >&2
      exit 7
    fi
    echo 'host-series started as process 13'
    ;;
  'gate-times.sh:start '*) echo 'gate-times is running' ;;
  'session.sh:loop start --keep-window') echo 'owner loop started (process 14)' ;;
  *) printf '%s says %s\n' "${0##*/}" "$1" ;;
esac
STUB
done
fixture_commit
fixture_remote
harness=$checkout/architecture/harness.sh

# A fresh clone is its own main checkout. A linked checkout outside the
# configured lanes has the other role, even when its directory is a lane name.
clone=$fixture/clone/${checkout##*/}
git clone -q -b trunk "$fixture/remote" "$clone"
git -C "$checkout" worktree add -q --detach "$worktrees/studio" HEAD
git -C "$checkout" worktree add -q --detach "$fixture/server" HEAD
expect "$(where_lines "$checkout" "$checkout" "$worktrees" "$state" owner)" "$("$BASH" "$harness" --where)"
expect "$(where_lines "$checkout" "$worktrees/studio" "$worktrees" "$state" 'lane studio')" \
  "$("$BASH" "$worktrees/studio/architecture/harness.sh" --where)"
expect "$(where_lines "$checkout" "$fixture/server" "$worktrees" "$state" other)" \
  "$("$BASH" "$fixture/server/architecture/harness.sh" --where)"
clone_state=$(fixture_state "$XDG_STATE_HOME" "$clone")
[ "$state" != "$clone_state" ]
expect "$(where_lines "$clone" "$clone" "$clone-worktrees" "$clone_state" owner)" \
  "$("$BASH" "$clone/architecture/harness.sh" --where)"
expect "$(where_lines "$checkout" "$checkout" "$worktrees" "$(fixture_state "$HOME/.local/state" "$checkout")" owner)" \
  "$(XDG_STATE_HOME='' "$BASH" "$harness" --where)"
[ ! -e "$state" ]
[ ! -e "$HOME/.local" ]
[ ! -e "$fixture/calls" ]

# Test discovery and missing commands without falling through to host tools.
mkdir "$fixture/probe"
for name in git bash mkdir dirname awk cat mktemp rm; do
  ln -s "$(command -v "$name")" "$fixture/probe/$name"
done
# Only doctor's read retries sleep on this PATH; the lane stubs keep the real one.
printf '#!%s\nprintf "%%s\\n" "$1" >> "$FIXTURE/sleeps"\n' "$BASH" > "$fixture/probe/sleep"
chmod +x "$fixture/probe/sleep"
for name in codex agy claude oxigraph nix just ast-grep; do
  fixture_stub "$name" <<'STUB'
exit 98 # Doctor checks availability without starting the program.
STUB
done
fixture_stub jq <<'STUB'
[ "$#" = 1 ] && [ "$1" = --version ] || exit 98
printf '%s\n' "${JQ_VERSION:-jq-1.8.2}"
STUB
fixture_stub gh <<'STUB'
case "$*" in
  'api repos/example/harness -q .full_name')
    echo repo >> "$FIXTURE/api"
    timeout='Get "https://api.github.com/repos/example/harness": dial tcp 140.82.121.6:443: i/o timeout'
    case "${FAILED_PART:-}" in
      github) exit 1 ;;
      github-timeout) echo "$timeout" >&2; exit 1 ;;
      github-timeout-once)
        if [ ! -e "$FIXTURE/timed-out" ]; then : > "$FIXTURE/timed-out"; echo "$timeout" >&2; exit 1; fi ;;
      github-login)
        echo 'To get started with GitHub CLI, please run:  gh auth login' >&2
        exit 4 ;;
    esac
    echo example/harness ;;
  'api graphql -f query=query($login: String!, $number: Int!)'*)
    [ "$5 $6 $7 $8 $9 ${10}" = '-f login=fixture-org -F number=12 -q .data.organization.projectV2.title' ] &&
      [[ $4 == *'organization(login: $login) { projectV2(number: $number) { title } }'* ]] || exit 98
    echo board >> "$FIXTURE/api"
    case "${FAILED_PART:-}" in
      board) echo null ;;
      board-timeout)
        echo 'Post "https://api.github.com/graphql": dial tcp 140.82.121.5:443: i/o timeout' >&2
        exit 1 ;;
      *) echo 'Fixture Board' ;;
    esac ;;
  *) exit 98 ;;
esac
STUB
fixture_stub df <<'STUB'
[ "$*" = "-Pk $HARNESS_STATE" ] || exit 98
[ "${DF_UNAVAILABLE:-0}" = 0 ] || exit 98
printf 'Filesystem 1024-blocks Used Available\nfixture 99999999 100 %s\n' "$((${DF_GIB:-15} * 1048576))"
STUB
for name in gh jq ast-grep nix just oxigraph codex claude agy df ps; do
  ln -s "$fixture/bin/$name" "$fixture/probe/$name"
done

export HARNESS_WORKTREES=$fixture/'lanes override' HARNESS_STATE=$fixture/'state override'
export HARNESS_LANES='studio server idle missing' STEP_LEAD='bash fixture lead'
git -C "$checkout" worktree add -q --detach "$HARNESS_WORKTREES/server" HEAD
mkdir -p "$HARNESS_WORKTREES"/{studio,server,idle}/.cache
printf '%s\n' "$$" > "$HARNESS_WORKTREES/studio/.cache/run.pid"
printf '%s\n' "bash $HARNESS_WORKTREES/studio/architecture/run.sh studio" > "$fixture/commands/$$"
printf '%s\n' '2026-11-20 10:00' > "$HARNESS_WORKTREES/server/.cache/run.stopped"
ln -s "$fixture" "$fixture/alias"
expect "$(where_lines "$checkout" "$checkout" "$HARNESS_WORKTREES" "$HARNESS_STATE" owner)" \
  "$(cd -- "$fixture" && HARNESS_STATE='alias/state override/' HARNESS_WORKTREES='alias/lanes override' "$BASH" "$harness" --where)"
[ ! -e "$HARNESS_STATE" ]
[ ! -e "$fixture/api" ]
expect "$(where_lines "$checkout" "$worktrees/studio" "$HARNESS_WORKTREES" "$HARNESS_STATE" other)" \
  "$("$BASH" "$worktrees/studio/architecture/harness.sh" --where)"
expect "$(where_lines "$checkout" "$worktrees/studio" "$worktrees" "$HARNESS_STATE" other)" \
  "$(HARNESS_WORKTREES="$worktrees" HARNESS_LANES=server "$BASH" "$worktrees/studio/architecture/harness.sh" --where)"

probe() {
  PATH="$fixture/probe" "$BASH" "$harness" "$@"
}

ready=$(cat <<EXPECTED
ok       role: owner (the main checkout $checkout)
ok       tools git: $fixture/probe/git
ok       tools gh: $fixture/probe/gh
ok       tools jq: jq-1.8.2 ($fixture/probe/jq)
ok       tools ast-grep: $fixture/probe/ast-grep
ok       tools nix: $fixture/probe/nix
ok       tools just: $fixture/probe/just
ok       tools oxigraph: $fixture/probe/oxigraph
ok       tools claude: $fixture/probe/claude
ok       tools agy: $fixture/probe/agy
ok       github: example/harness
ok       board: fixture-org/12 (Fixture Board)
ok       lead: bash fixture lead (from STEP_LEAD)
ok       agent: harness-owner and owner settings exist
ok       agent: harness-owner and owner settings exist
ok       lane studio: running
note     lane server: stopped by a person on 2026-11-20 10:00
note     lane idle: not running
note     lane missing: no worktree yet; up makes it
ok       state: $HARNESS_STATE (15 GiB free)
doctor: ready
EXPECTED
)
invoke 0 probe doctor
expect "$ready" "$actual"
expect $'repo\nboard' "$(cat "$fixture/api")"
[ -n "$(find "$HARNESS_STATE" -prune -perm 700 -print)" ]
[ -z "$(ls -A "$HARNESS_STATE")" ]
[ ! -e "$fixture/calls" ]
JQ_VERSION=jq-2.0 invoke 0 probe doctor
expect "${ready/jq-1.8.2/jq-2.0}" "$actual"

nix_hint='run this from the Nix shell of the repository (nix develop, or direnv allow)'
github_missing='MISSING  github: cannot read example/harness -> gh auth login, or set GH_TOKEN for an account with access'
board_missing='MISSING  board: cannot read fixture-org/12 -> gh auth refresh -s project'
github_ok='ok       github: example/harness'
board_ok='ok       board: fixture-org/12 (Fixture Board)'
missing() {
  local count=$1 expected=$2
  shift 2
  invoke 1 "$@"
  expect "${expected/doctor: ready/doctor: $count missing}" "$actual"
}

# Assign the substitutions first so Bash 3.2 also respects the replacement quotes.
for name in git gh jq ast-grep nix just oxigraph agy; do
  mv "$fixture/probe/$name" "$fixture/removed"
  hint=$nix_hint
  case "$name" in agy) hint='install the program and sign in' ;; esac
  line=$(grep -F "ok       tools $name: " <<< "$ready")
  replacement="MISSING  tools $name: not on PATH -> $hint"
  expected=${ready/$line/"$replacement"}
  count=1
  if [ "$name" = gh ]; then
    count=3
    expected=${expected/$github_ok/"$github_missing"}
    expected=${expected/$board_ok/"$board_missing"}
  fi
  missing "$count" "$expected" probe doctor
  mv "$fixture/removed" "$fixture/probe/$name"
done
# Doctor must not require codex now that Codex is retired.
mv "$fixture/probe/codex" "$fixture/removed"
invoke 0 probe doctor
expect "$ready" "$actual"
mv "$fixture/removed" "$fixture/probe/codex"

line="ok       tools jq: jq-1.8.2 ($fixture/probe/jq)"
replacement="MISSING  tools jq: jq-1.7.1; need jq 1.8 or newer -> $nix_hint"
expected=${ready/$line/"$replacement"}
JQ_VERSION=jq-1.7.1 missing 1 "$expected" probe doctor
expected=${ready/$github_ok/"$github_missing"}
FAILED_PART=github missing 1 "$expected" probe doctor
expected=${ready/$board_ok/"$board_missing"}
FAILED_PART=board missing 1 "$expected" probe doctor

# A read that times out is retried, and one that keeps timing out reports
# GitHub as unreachable instead of a login to repair. A login failure is final.
unreachable='retry later; the network or GitHub failed, not the login'
fresh_reads() { rm -f "$fixture/api" "$fixture/sleeps" "$fixture/timed-out"; }
fresh_reads
FAILED_PART=github-timeout-once invoke 0 probe doctor
expect "$ready" "$actual"
expect $'repo\nrepo\nboard' "$(cat "$fixture/api")"
expect 1 "$(cat "$fixture/sleeps")"
fresh_reads
expected=${ready/$github_ok/"MISSING  github: cannot reach GitHub to read example/harness -> $unreachable"}
FAILED_PART=github-timeout missing 1 "$expected" probe doctor
expect $'repo\nrepo\nrepo\nboard' "$(cat "$fixture/api")"
expect $'1\n2' "$(cat "$fixture/sleeps")"
fresh_reads
expected=${ready/$board_ok/"MISSING  board: cannot reach GitHub to read fixture-org/12 -> $unreachable"}
FAILED_PART=board-timeout missing 1 "$expected" probe doctor
fresh_reads
expected=${ready/$github_ok/"$github_missing"}
FAILED_PART=github-login missing 1 "$expected" probe doctor
expect $'repo\nboard' "$(cat "$fixture/api")"
[ ! -e "$fixture/sleeps" ]
lead_ok='ok       lead: bash fixture lead (from STEP_LEAD)'
lead_default='ok       lead: claude -p --model opus --effort high --strict-mcp-config --permission-mode auto (from architecture/project.env)'
unset STEP_LEAD
invoke 0 probe doctor
expected=${ready/$lead_ok/"$lead_default"}
expect "$expected" "$actual"
mv "$fixture/probe/claude" "$fixture/removed"
lead_missing='MISSING  lead: claude not on PATH (from architecture/project.env) -> install the program and sign in'
claude_ok="ok       tools claude: $fixture/probe/claude"
claude_missing='MISSING  tools claude: not on PATH -> install the program and sign in'
without_claude=${ready/$claude_ok/"$claude_missing"}
expected=${without_claude/$lead_ok/"$lead_missing"}
missing 2 "$expected" probe doctor
mv "$fixture/removed" "$fixture/probe/claude"
lead_missing='MISSING  lead: unknown-lead not on PATH (from STEP_LEAD) -> install the program and sign in'
expected=${ready/$lead_ok/"$lead_missing"}
STEP_LEAD='unknown-lead --option' missing 1 "$expected" probe doctor
export STEP_LEAD='bash fixture lead'
agent_ok='ok       agent: harness-owner and owner settings exist'
agy_ok="ok       tools agy: $fixture/probe/agy"
agy_agent_missing='MISSING  agent: harness-owner or owner settings missing -> git restore -- .agents/agents/harness-owner.md .agents/hooks.json architecture/owner/agy-settings.json'
for file in .agents/agents/harness-owner.md .agents/hooks.json architecture/owner/agy-settings.json; do
  mv "$checkout/$file" "$fixture/removed"
  expected=${ready/$agent_ok/"$agy_agent_missing"}
  missing 1 "$expected" probe doctor
  mv "$fixture/removed" "$checkout/$file"
done
# Loops started with explicit agy still need Claude as their fallback.
claude_ok="ok       tools claude: $fixture/probe/claude"
claude_missing='MISSING  tools claude: not on PATH -> install the program and sign in'
mv "$fixture/probe/claude" "$fixture/removed-claude"
expected=${ready/$claude_ok/"$claude_missing"}
HARNESS_OWNER_CLI=agy missing 1 "$expected" probe doctor

# HARNESS_OWNER_CLI=claude, on-change, and bash need claude and its own files, and not agy.
claude_ready=${ready/"$agy_ok"$'\n'/}
claude_ready=${claude_ready/"$agent_ok"$'\n'/}
mv "$fixture/probe/agy" "$fixture/removed-agy"
expected=${claude_ready/$claude_ok/"$claude_missing"}
HARNESS_OWNER_CLI=claude missing 1 "$expected" probe doctor
mv "$fixture/removed-claude" "$fixture/probe/claude"
for mode in claude on-change bash ''; do
  HARNESS_OWNER_CLI=$mode invoke 0 probe doctor
  expect "$claude_ready" "$actual"
done
claude_agent_missing='MISSING  agent: harness-owner or owner settings missing -> git restore -- .claude/agents/harness-owner.md architecture/owner/settings.json'
for file in .claude/agents/harness-owner.md architecture/owner/settings.json; do
  mv "$checkout/$file" "$fixture/removed"
  expected=${claude_ready/$agent_ok/"$claude_agent_missing"}
  HARNESS_OWNER_CLI=claude missing 1 "$expected" probe doctor
  mv "$fixture/removed" "$checkout/$file"
done
for file in .agents/agents/harness-owner.md .agents/hooks.json architecture/owner/agy-settings.json; do
  mv "$checkout/$file" "$fixture/removed"
  HARNESS_OWNER_CLI=claude invoke 0 probe doctor
  expect "$claude_ready" "$actual"
  mv "$fixture/removed" "$checkout/$file"
done
mv "$fixture/removed-agy" "$fixture/probe/agy"

# Under a pin the doctor checks what that provider needs, and not the other one.
export HARNESS_LEAD='claude lead' HARNESS_AGY_LEAD='agy lead'
lead_line='ok       lead: bash fixture lead (from STEP_LEAD)'
mkdir -p "$HARNESS_STATE"
pin_ready() { # pin, provider without use, its tools line, STEP_LEAD line
  local text=${claude_ready/"$claude_ok"/"ok       tools $1: $fixture/probe/$1"$'\n'"note     tools $2: not needed (pinned to $1)"}
  printf '%s\n' "${text/"$lead_line"/"$3"}"
}
for case in 'agy claude HARNESS_AGY_LEAD' 'claude agy HARNESS_LEAD'; do
  read -r pin other source <<< "$case"
  echo "provider=$pin" > "$HARNESS_STATE/run.controls"
  mv "$fixture/probe/$other" "$fixture/removed"
  if [ "$pin" = agy ]; then file=architecture/owner/settings.json; else file=architecture/owner/agy-settings.json; fi
  mv "$checkout/$file" "$fixture/removed-file"
  for mode in on-change auto bash "$pin"; do
    STEP_LEAD="$other -p own" HARNESS_OWNER_CLI=$mode invoke 0 probe doctor
    expect "$(pin_ready "$pin" "$other" "ok       lead: $pin lead (from $source, pinned to $pin)")" "$actual"
  done
  STEP_LEAD="$pin -p own" HARNESS_OWNER_CLI=on-change invoke 0 probe doctor
  expect "$(pin_ready "$pin" "$other" "ok       lead: $pin -p own (from STEP_LEAD)")" "$actual"
  mv "$fixture/removed" "$fixture/probe/$other"
  mv "$fixture/removed-file" "$checkout/$file"
  # What contradicts the pin stops up before it starts anything.
  STEP_LEAD="$pin -p own" HARNESS_OWNER_CLI=$other invoke 1 probe doctor
  grep -Fqx "MISSING  owner: HARNESS_OWNER_CLI is $other, but the runs are pinned to $pin -> export HARNESS_OWNER_CLI=on-change, or end the pin with --provider auto" <<< "$actual"
  HARNESS_OWNER_CLI=on-change missing 1 "$(pin_ready "$pin" "$other" "MISSING  lead: pinned to $pin; STEP_LEAD is not a claude or agy command -> unset STEP_LEAD, or end the pin with --provider auto")" probe doctor
done
echo provider=gemini > "$HARNESS_STATE/run.controls"
invoke 1 probe doctor
grep -Fqx "MISSING  controls: cannot read $HARNESS_STATE/run.controls -> set the control again, or remove the file" <<< "${actual#*provider: gemini$'\n'}"
rm "$HARNESS_STATE/run.controls"
unset HARNESS_LEAD HARNESS_AGY_LEAD

bad_owner='MISSING  owner: HARNESS_OWNER_CLI must be bash, on-change, auto, agy or claude (got unknown) -> export HARNESS_OWNER_CLI=on-change'
expected=${claude_ready/$claude_ok/"$bad_owner"}
HARNESS_OWNER_CLI=unknown missing 1 "$expected" probe doctor

state_ok="ok       state: $HARNESS_STATE (15 GiB free)"
state_missing="MISSING  state: $HARNESS_STATE (14 GiB free) -> make space; a session needs 15 GiB"
expected=${ready/$state_ok/"$state_missing"}
DF_GIB=14 missing 1 "$expected" probe doctor
state_missing="MISSING  state: $HARNESS_STATE (15 GiB free) -> make space; a session needs 16 GiB"
expected=${ready/$state_ok/"$state_missing"}
HARNESS_MIN_FREE_GIB=16 missing 1 "$expected" probe up
[ ! -e "$fixture/calls" ]
state_missing='MISSING  state: HARNESS_MIN_FREE_GIB must be a nonnegative integer -> export HARNESS_MIN_FREE_GIB=15'
expected=${ready/$state_ok/"$state_missing"}
HARNESS_MIN_FREE_GIB=bad missing 1 "$expected" probe doctor
state_missing="MISSING  state: cannot read free disk space at $HARNESS_STATE -> check the filesystem or set HARNESS_STATE to a writable folder outside the checkout"
expected=${ready/$state_ok/"$state_missing"}
DF_UNAVAILABLE=1 missing 1 "$expected" probe doctor
touch "$fixture/state-file"
state_missing="MISSING  state: cannot create $fixture/state-file -> set HARNESS_STATE to a writable folder outside the checkout"
expected=${ready/$state_ok/"$state_missing"}
HARNESS_STATE="$fixture/state-file" missing 1 "$expected" probe doctor

# A non-owner exits after the role line, without API calls or state creation.
: > "$fixture/api"
for action in doctor up; do
  HARNESS_WORKTREES="$worktrees" HARNESS_STATE="$fixture/unused" \
    invoke 0 "$BASH" "$worktrees/studio/architecture/harness.sh" "$action"
  expect 'note     role: not the owner here (this is the worktree of the lane studio)' "$actual"
  HARNESS_WORKTREES="$worktrees" HARNESS_STATE="$fixture/unused" \
    invoke 0 "$BASH" "$fixture/server/architecture/harness.sh" "$action"
  expect "note     role: not the owner here (this checkout is not the main checkout $checkout)" "$actual"
done
[ ! -s "$fixture/api" ]
[ ! -e "$fixture/unused" ]
[ ! -e "$fixture/calls" ]

expect_up() {
  expect "$(printf 'lane.sh\tstart\t%s\t--unless-stopped\n' studio server idle missing)
$(printf 'host-series.sh\tstart\t%s\t%s\ngate-times.sh\tstart\t%s\t%s\nsession.sh\tloop\tstart\t--keep-window' \
    "$HARNESS_STATE" "$HARNESS_WORKTREES" "$HARNESS_STATE" "$HARNESS_WORKTREES")" "$(cat "$fixture/calls")"
}

started=$'studio: already runs\nserver: stopped by a person on 2026-11-20 10:00; start it with: bash architecture/lane.sh start server\nlane: 1 leftover Nix build folders; run in a terminal: bash lane.sh sweep\nidle: started\nmissing: started\nhost-series: started\ngate-times: already runs\nowner-loop: started'
# Start needs ordinary commands in addition to the tools doctor checks.
invoke 0 env PATH="$fixture/probe:$PATH" "$BASH" "$harness" up
expect "$ready"$'\n'"$started" "$actual"
expect_up
: > "$fixture/calls"
FAILED_PART=host invoke 1 env PATH="$fixture/probe:$PATH" "$BASH" "$harness" up
expect "$ready"$'\n'"${started/host-series: started/host-series: FAILED: host requires macOS}" "$actual"
expect_up

# Up writes the time window once, before the parts start; they take no flag.
export RUN_NOW='echo 1000000'
controls_file=$HARNESS_STATE/run.controls
up() { env PATH="$fixture/probe:$PATH" "$BASH" "$harness" up "$@"; }
: > "$fixture/calls"
invoke 2 up --for 15m
expect 'controls: the window is already over: --for 15m leaves no time for a session' "$actual"
# studio runs, and nothing shows that its process reads the controls.
invoke 1 up --for 2h
expect 'harness: studio runs a supervisor without controls (deadline); stop it first' "${actual##*$'\n'}"
[ ! -e "$controls_file" ]
[ ! -s "$fixture/calls" ]
printf '%s\nFri Nov 20 10:00:00 2026\n' "$$" > "$HARNESS_WORKTREES/studio/.cache/run.controls-pid"
invoke 0 up --for 2h
expect "$ready"$'\ncontrols: deadline=1970-01-12 15:46 daily=none provider=auto; running lanes and the owner loop take them at their next pass\n'"$started" "$actual"
expect_up
expect 'deadline=1007200' "$(cat "$controls_file")"
# A plain up keeps a window that goes on and clears one that is over.
for case in '1006299 1007200' '1006300 '; do
  : > "$fixture/calls"
  RUN_NOW="echo ${case% *}" invoke 0 up
  expect "$ready"$'\n'"$started" "$actual"
  expect_up
  expect "deadline=${case#* }" "$(cat "$controls_file")"
done

# A cap goes into the same file with one write. studio's record names no cap, so
# its process would run past one.
: > "$fixture/calls"
rm "$controls_file"
invoke 1 up --daily 4h --for 2h
expect 'harness: studio runs a supervisor without controls (deadline daily); stop it first' "${actual##*$'\n'}"
[ ! -e "$controls_file" ]
HARNESS_DAILY_RUNTIME=4h invoke 1 up
expect 'harness: studio runs a supervisor without controls (daily); stop it first' "${actual##*$'\n'}"
[ ! -e "$controls_file" ]
[ ! -s "$fixture/calls" ]
printf '%s\nFri Nov 20 10:00:00 2026\ndeadline daily\n' "$$" > "$HARNESS_WORKTREES/studio/.cache/run.controls-pid"
invoke 2 up --for 2h --daily 5m
expect 'controls: a daily cap of 5m leaves no time for a session' "$actual"
invoke 0 up --daily 4h --for 2h
expect "$ready"$'\ncontrols: deadline=1970-01-12 15:46 daily=4h provider=auto; running lanes and the owner loop take them at their next pass\n'"$started" "$actual"
expect_up
expect $'deadline=1007200\ndaily=4h' "$(cat "$controls_file")"
# --daily alone keeps the window, and the default of the host yields to the cap.
: > "$fixture/calls"
HARNESS_DAILY_RUNTIME=9h invoke 0 up --daily 0
expect $'deadline=1007200\ndaily=0' "$(cat "$controls_file")"
printf 'daily=\n' > "$controls_file"
: > "$fixture/calls"
HARNESS_DAILY_RUNTIME=9h invoke 0 up
expect "$ready"$'\n'"$started" "$actual"
expect 'daily=9h' "$(cat "$controls_file")"
# up checks the machine for the pin that it is about to write, and writes it once.
rm "$controls_file"
: > "$fixture/calls"
invoke 1 up --for 2h --provider agy
grep -Fqx 'MISSING  lead: pinned to agy; STEP_LEAD is not a claude or agy command -> unset STEP_LEAD, or end the pin with --provider auto' <<< "$actual"
[ ! -e "$controls_file" ] && [ ! -s "$fixture/calls" ]
invoke 2 up --provider gemini
expect 'controls: gemini is not a provider; use auto, claude or agy' "$actual"
STEP_LEAD='agy own' invoke 1 up --for 2h --provider agy
expect 'harness: studio runs a supervisor without controls (deadline provider); stop it first' "${actual##*$'\n'}"
[ ! -e "$controls_file" ] && [ ! -s "$fixture/calls" ]
printf '%s\nFri Nov 20 10:00:00 2026\ndeadline daily provider\n' "$$" > "$HARNESS_WORKTREES/studio/.cache/run.controls-pid"
STEP_LEAD='agy own' invoke 0 up --for 2h --provider agy
grep -Fqx 'controls: deadline=1970-01-12 15:46 daily=none provider=agy; running lanes and the owner loop take them at their next pass' <<< "$actual"
expect_up
expect $'deadline=1007200\nprovider=agy' "$(cat "$controls_file")"
invoke 0 up --provider auto
expect $'deadline=1007200\nprovider=auto' "$(cat "$controls_file")"
idle_started=$'lane: 1 leftover Nix build folders; run in a terminal: bash lane.sh sweep\nidle: started'
WINDOW_ENDED=1 invoke 0 up
expect "$ready"$'\n'"${started/"$idle_started"/idle: the time window ended at 1970-01-12 15:46}" "$actual"
rm "$controls_file"
unset RUN_NOW

# Use the real lane launcher in a clone with no lane worktrees. The supervisor
# stub reports it has no ready cards and exits on its own after the assertions.
for name in pgrep caffeinate; do
  fixture_stub "$name" <<'STUB'
if [ "${0##*/}" = caffeinate ]; then shift; exec "$@"; fi
exit 1
STUB
done
: > "$fixture/process-table"
fixture_stub df <<'STUB'
[ "$1" = -Pk ]
printf 'Filesystem 1024-blocks Used Available\nfixture 99999999 100 33554432\n'
STUB
[ ! -e "$clone-worktrees" ]
fresh_state=$fixture/fresh-state
FRESH=1 HARNESS_STATE="$fresh_state" HARNESS_WORKTREES="$clone-worktrees" \
  HARNESS_LANES='server studio nix' GH_TOKEN=fixture-token \
  invoke 0 "$BASH" "$clone/architecture/harness.sh" up </dev/null
for name in server studio nix; do
  grep -Fxq "note     lane $name: no worktree yet; up makes it" <<< "$actual"
  grep -Fxq "$name: started" <<< "$actual"
  [ "$(git -C "$clone-worktrees/$name" rev-parse HEAD)" = "$(git -C "$clone" rev-parse HEAD)" ]
  expect "$(cat "$fixture/fresh-$name.pid")" "$(cat "$clone-worktrees/$name/.cache/run.pid")"
done
touch "$fixture/no-ready-cards"
for name in server studio nix; do
  await fixture_dead "$(cat "$fixture/fresh-$name.pid")"
  expect "no ready card in $name" "$(tail -n 1 "$clone-worktrees/$name/.cache/run.log")"
done

: > "$fixture/calls"
# The same command line that the real session uses, held by a fixture process.
mkfifo "$fixture/hold"
mkdir -p "$fixture/holder/architecture/owner"
cat > "$fixture/holder/architecture/owner/session.sh" <<'STUB'
exec 6<> "$FIXTURE/hold"
read -r unused <&6
STUB
state_arg=$(fixture_hash "$HARNESS_STATE")
"$BASH" "$fixture/holder/architecture/owner/session.sh" run talk "$state_arg" &
holder=$!
echo "$holder" > "$fixture/holder.parent"
await test -s "$fixture/commands/$holder"
mkdir -p "$HARNESS_STATE/owner.lock"
printf '%s\n' "$holder" > "$HARNESS_STATE/owner.lock/pid"
echo talk > "$HARNESS_STATE/owner.lock/kind"
echo 'Fri Nov 20 10:00:00 2026' > "$HARNESS_STATE/owner.lock/started"
status=$'lane.sh says status\nhost-series.sh says status\ngate-times.sh says status\nsession.sh says loop'
invoke 0 "$BASH" "$harness" status
expect "$status"$'\n'"owner: talk holds the lock (process $holder)" "$actual"
expect "$(printf 'lane.sh\tstatus\nhost-series.sh\tstatus\t%s\ngate-times.sh\tstatus\t%s\t%s\nsession.sh\tloop\tstatus' \
  "$HARNESS_STATE" "$HARNESS_STATE" "$HARNESS_WORKTREES")" "$(cat "$fixture/calls")"
echo 999999999 > "$HARNESS_STATE/owner.lock/pid"
expect "$status"$'\nowner: no lock holder' "$("$BASH" "$harness" status)"
printf 'close\n' > "$fixture/hold"
wait "$holder"
rm "$fixture/holder.parent"
invoke 2 "$BASH" "$harness" stop
usage='usage: harness.sh up [--for <duration> | --until <HH:MM>] [--daily <duration>] [--provider auto|claude|agy]|status|doctor|--where'
expect "$usage" "$actual"
for flags in 'up --for' 'up --later 2h' 'up --for 1h --until 10:00' 'status --for 1h' 'up --daily' 'up --daily 2h --daily 3h' 'status --daily 2h' 'up --provider' 'up --provider agy --provider agy' 'status --provider agy'; do
  # shellcheck disable=SC2086 # Each word is one argument.
  invoke 2 "$BASH" "$harness" $flags
  expect "$usage" "$actual"
done
echo 'harness-test: checkout paths, preflight, start order and status pass'
