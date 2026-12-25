#!/usr/bin/env bash
set -Eeuo pipefail
trap 'printf "budget-test: failed at line %s: %s\n" "$LINENO" "$BASH_COMMAND" >&2' ERR

root=$(cd -- "$(dirname -- "$0")/../.." && pwd -P)
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
work=$(cd -- "$work" && pwd -P)
export HOME=$work/home XDG_STATE_HOME=$work/xdg XDG_CACHE_HOME=$work/cache
mkdir -p "$HOME" "$XDG_STATE_HOME" "$XDG_CACHE_HOME" "$work/bin"
state=$work/state
export HARNESS_STATE=$state HARNESS_REPO=devrandom-labs/bombay
unset HARNESS_GLOBAL_STATE

budget=$root/architecture/budget.sh
supervisor=$root/architecture/run.sh

expect() {
  diff -u <(printf '%s\n' "$1") <(printf '%s\n' "$2")
}

expect_code() {
  local expected=$1 code=0 actual
  shift
  actual=$("$@" 2>&1) || code=$?
  if [ "$code" != "$expected" ]; then
    printf 'budget-test: expected exit %s, got %s from %s:\n%s\n' "$expected" "$code" "$*" "$actual" >&2
    exit 1
  fi
  REPLY=$actual
}

# 1. Status on an absent state directory writes nothing and reports defaults.
unset HARNESS_CLAUDE_DAILY_LIMIT HARNESS_AGY_DAILY_LIMIT HARNESS_FABLE_DAILY_LIMIT HARNESS_FABLE_COOLDOWN_SECONDS
expect $'claude: 0/800 in 24h (ok)\nagy: 0/120 in 24h (ok)\nclaude-fable: 0/15 in 24h (ok)' "$("$BASH" "$budget" status "$state")"
[ ! -e "$state" ]

# 2. Rolling 24-hour reservation limits and expiry.
export HARNESS_CLAUDE_DAILY_LIMIT=2 HARNESS_AGY_DAILY_LIMIT=1
BUDGET_NOW=1000000 expect_code 0 "$BASH" "$budget" reserve agy r2-review gemini-4-neon-high
BUDGET_NOW=1000010 expect_code 75 "$BASH" "$budget" reserve agy r3-council gemini-4-neon-high
expect 'budget: agy reached rolling 24h limit (1/1)' "$REPLY"

BUDGET_NOW=1000020 expect_code 0 "$BASH" "$budget" reserve claude lane:runtime sonnet
BUDGET_NOW=1000030 expect_code 0 "$BASH" "$budget" reserve claude lane:adapters sonnet
BUDGET_NOW=1000040 expect_code 75 "$BASH" "$budget" reserve claude lane:domain sonnet
expect 'budget: claude reached rolling 24h limit (2/2)' "$REPLY"
expect $'claude: 2/2 in 24h (limit reached)\nagy: 1/1 in 24h (limit reached)\nclaude-fable: 0/15 in 24h (ok)' \
  "$(BUDGET_NOW=1000040 "$BASH" "$budget" status "$state")"

# After 24 hours + 1 second, the first agy reservation ages out and reopens.
BUDGET_NOW=1086401 expect_code 0 "$BASH" "$budget" reserve agy design-review gemini-4-carbon-high
expect $'claude: 2/2 in 24h (limit reached)\nagy: 1/1 in 24h (limit reached)\nclaude-fable: 0/15 in 24h (ok)' \
  "$(BUDGET_NOW=1086401 "$BASH" "$budget" status "$state")"

# Disabled provider (limit 0) refuses immediately.
HARNESS_AGY_DAILY_LIMIT=0 BUDGET_NOW=1086402 expect_code 75 "$BASH" "$budget" reserve agy manual
expect 'budget: agy is disabled (daily limit 0)' "$REPLY"

# 3. Quota/429 and sign-in detection record cooldowns and block further retries.
export HARNESS_CLAUDE_DAILY_LIMIT=10 HARNESS_AGY_DAILY_LIMIT=10
printf 'AGY_ERROR: {"status":"RESOURCE_EXHAUSTED","error_code":429}\n' > "$work/agy-429.log"
BUDGET_NOW=2000000 HARNESS_QUOTA_COOLDOWN_SECONDS=3600 \
  expect_code 0 "$BASH" "$budget" detect-quota agy "$work/agy-429.log"
expect 'provider quota or rate limit reached' "$REPLY"
BUDGET_NOW=2000100 expect_code 75 "$BASH" "$budget" reserve agy r2-review
[[ $REPLY == 'budget: agy cooling down until '*': provider quota or rate limit reached' ]]
"$BASH" "$budget" clear agy
BUDGET_NOW=2000100 expect_code 0 "$BASH" "$budget" reserve agy r2-review

printf 'Authentication required. Please visit the URL to log in:\n' > "$work/auth.log"
BUDGET_NOW=2000200 HARNESS_AUTH_COOLDOWN_SECONDS=7200 \
  expect_code 0 "$BASH" "$budget" detect-quota claude "$work/auth.log"
expect 'authentication or sign-in required' "$REPLY"
BUDGET_NOW=2000300 expect_code 75 "$BASH" "$budget" reserve claude lane:runtime
"$BASH" "$budget" clear claude

printf 'Not logged in · Please run /login\n' > "$work/claude-dot-auth.log"
BUDGET_NOW=2000400 HARNESS_AUTH_COOLDOWN_SECONDS=7200 \
  expect_code 0 "$BASH" "$budget" detect-quota claude "$work/claude-dot-auth.log"
expect 'authentication or sign-in required' "$REPLY"
"$BASH" "$budget" clear claude

printf 'Claude AI usage limit reached|1796699999\n' > "$work/claude-legacy-limit.log"
BUDGET_NOW=2000500 HARNESS_QUOTA_COOLDOWN_SECONDS=3600 \
  expect_code 0 "$BASH" "$budget" detect-quota claude "$work/claude-legacy-limit.log"
expect 'provider quota or rate limit reached' "$REPLY"
"$BASH" "$budget" clear claude

printf 'ordinary compile error in cargo test\nHTTP/1.1 429 Too Many Requests\nchecking usage limit in axum handler\nuser is not logged in to application\n' > "$work/normal.log"
expect_code 1 "$BASH" "$budget" detect-quota claude "$work/normal.log"

# A model-scoped Fable limit names its model and records the Fable cooldown
# alone: Opus still reserves while Fable waits out HARNESS_FABLE_COOLDOWN_SECONDS.
# The account-wide limits name no model (#800).
printf '%s\n' "You've hit your Fable limit · resets Dec 14 at 5pm (Europe/Oslo). Switch to another model, or manage usage credits at https://claude.ai/settings/usage?from=cc_cli_limit_message, to continue." \
  > "$work/claude-fable-limit.log"
BUDGET_NOW=2000500 HARNESS_FABLE_COOLDOWN_SECONDS=600 \
  expect_code 0 "$BASH" "$budget" detect-model-limit claude "$work/claude-fable-limit.log"
expect fable "$REPLY"
expect_code 1 "$BASH" "$budget" detect-quota claude "$work/claude-fable-limit.log"
[ ! -e "$state/budget-claude.cooldown" ]
expect "$((2000500 + 600))"$'\tFable model limit reached' "$(cat "$state/budget-claude-fable.cooldown")"
BUDGET_NOW=2000510 expect_code 75 "$BASH" "$budget" reserve claude r3-council fable
[[ $REPLY == 'budget: claude (fable) cooling down until '*': Fable model limit reached' ]]
BUDGET_NOW=2000510 expect_code 75 "$BASH" "$budget" reserve claude r3-council claude-fable-5-2
BUDGET_NOW=2000510 expect_code 0 "$BASH" "$budget" reserve claude r3-council opus
BUDGET_NOW=2000510 expect_code 0 "$BASH" "$budget" reserve claude lane:runtime
[[ $(BUDGET_NOW=2000510 "$BASH" "$budget" status "$state" | tail -n 1) == 'claude-fable: 0/15 in 24h (cooldown until '*': Fable model limit reached)' ]]
# The cooldown expires on its own; `clear claude-fable` clears it alone, and
# `clear claude` clears it with the account cooldown.
BUDGET_NOW=2001101 expect_code 0 "$BASH" "$budget" reserve claude r3-council fable
[ ! -e "$state/budget-claude-fable.cooldown" ]
BUDGET_NOW=2001102 expect_code 0 "$BASH" "$budget" detect-model-limit claude "$work/claude-fable-limit.log"
BUDGET_NOW=2001102 expect_code 0 "$BASH" "$budget" cooldown claude 600 'account limit'
"$BASH" "$budget" clear claude-fable
[ ! -e "$state/budget-claude-fable.cooldown" ] && [ -s "$state/budget-claude.cooldown" ]
BUDGET_NOW=2001102 expect_code 0 "$BASH" "$budget" detect-model-limit claude "$work/claude-fable-limit.log"
"$BASH" "$budget" clear claude
[ ! -e "$state/budget-claude-fable.cooldown" ] && [ ! -e "$state/budget-claude.cooldown" ]
expect_code 1 "$BASH" "$budget" detect-model-limit agy "$work/claude-fable-limit.log"
printf '%s\n' "You've hit your limit · resets 5pm (Europe/Oslo)" > "$work/claude-account-limit.log"
printf '%s\n' "You've hit your usage limit" > "$work/claude-usage-limit.log"
printf '%s\n' "+  echo \"You've hit your Fable limit\"" "# You've hit your Fable limit · resets Dec 14" \
  "run: last lines: You've hit your Fable limit" > "$work/claude-quoted-limit.log"
for log in claude-account-limit claude-usage-limit claude-legacy-limit claude-quoted-limit normal; do
  expect_code 1 "$BASH" "$budget" detect-model-limit claude "$work/$log.log"
  expect '' "$REPLY"
done
for log in claude-account-limit claude-usage-limit; do
  BUDGET_NOW=2000600 HARNESS_QUOTA_COOLDOWN_SECONDS=3600 \
    expect_code 0 "$BASH" "$budget" detect-quota claude "$work/$log.log"
  expect 'provider quota or rate limit reached' "$REPLY"
  [ -s "$state/budget-claude.cooldown" ]
  "$BASH" "$budget" clear claude
done

# 3b. The Fable sub-cap counts `fable` and `claude-fable-*` reservations of
# claude inside the claude cap; 0 disables Fable; other models never wait on it.
fable_state=$work/fable-state
HARNESS_STATE=$fable_state HARNESS_FABLE_DAILY_LIMIT=2 BUDGET_NOW=3000000 \
  expect_code 0 "$BASH" "$budget" reserve claude design-review fable
HARNESS_STATE=$fable_state HARNESS_FABLE_DAILY_LIMIT=2 BUDGET_NOW=3000001 \
  expect_code 0 "$BASH" "$budget" reserve claude r3-council Claude-Fable-5-2
HARNESS_STATE=$fable_state HARNESS_FABLE_DAILY_LIMIT=2 BUDGET_NOW=3000002 \
  expect_code 75 "$BASH" "$budget" reserve claude r3-council FABLE
expect 'budget: claude (fable) reached rolling 24h limit (2/2)' "$REPLY"
HARNESS_STATE=$fable_state HARNESS_FABLE_DAILY_LIMIT=2 BUDGET_NOW=3000003 \
  expect_code 0 "$BASH" "$budget" reserve claude r2-review opus
HARNESS_STATE=$fable_state HARNESS_FABLE_DAILY_LIMIT=2 BUDGET_NOW=3000004 \
  expect_code 0 "$BASH" "$budget" reserve agy r2-review fable
expect $'claude: 3/10 in 24h (ok)\nagy: 1/10 in 24h (ok)\nclaude-fable: 2/2 in 24h (limit reached)' \
  "$(HARNESS_FABLE_DAILY_LIMIT=2 BUDGET_NOW=3000004 "$BASH" "$budget" status "$fable_state")"
# A Fable reservation ages out of the sub-cap with the rolling window.
HARNESS_STATE=$fable_state HARNESS_FABLE_DAILY_LIMIT=2 BUDGET_NOW=3086401 \
  expect_code 0 "$BASH" "$budget" reserve claude r3-council fable
HARNESS_STATE=$fable_state HARNESS_FABLE_DAILY_LIMIT=0 BUDGET_NOW=3086402 \
  expect_code 75 "$BASH" "$budget" reserve claude r3-council fable
expect 'budget: claude (fable) is disabled (daily limit 0)' "$REPLY"
HARNESS_STATE=$fable_state HARNESS_FABLE_DAILY_LIMIT=0 BUDGET_NOW=3086403 \
  expect_code 0 "$BASH" "$budget" reserve claude r2-review sonnet
HARNESS_STATE=$fable_state HARNESS_FABLE_DAILY_LIMIT=x BUDGET_NOW=3086404 \
  expect_code 2 "$BASH" "$budget" reserve claude r3-council fable
expect 'budget: daily limit for claude (fable) must be a nonnegative integer (got x)' "$REPLY"
# The account limit still refuses Fable first, under its own message.
HARNESS_STATE=$fable_state HARNESS_CLAUDE_DAILY_LIMIT=0 BUDGET_NOW=3086405 \
  expect_code 75 "$BASH" "$budget" reserve claude r3-council fable
expect 'budget: claude is disabled (daily limit 0)' "$REPLY"

# 4. End-to-end run.sh verification: claude lead, agy lead, --max-steps cap, and quota stop.
repo_dir=$work/repo
git init -q -b main "$repo_dir"
git -C "$repo_dir" config user.name Fixture
git -C "$repo_dir" config user.email fixture@example.invalid
printf 'base\n' > "$repo_dir/file"
git -C "$repo_dir" add file
git -C "$repo_dir" commit -qm base

cat > "$work/items.json" <<'JSON'
{
  "items": [
    {"status":"Active","kind":"Task","phase":"Phase 1","workstream":"Runtime","sequence":1,"title":"Card one","assignees":["joeldsouzax"],"labels":[],"content":{"number":101,"repository":"devrandom-labs/bombay","body":""}},
    {"status":"Active","kind":"Task","phase":"Phase 1","workstream":"Runtime","sequence":2,"title":"Card two","assignees":["joeldsouzax"],"labels":[],"content":{"number":102,"repository":"devrandom-labs/bombay","body":""}},
    {"status":"Active","kind":"Task","phase":"Phase 1","workstream":"Runtime","sequence":3,"title":"Card three","assignees":["joeldsouzax"],"labels":[],"content":{"number":103,"repository":"devrandom-labs/bombay","body":""}}
  ]
}
JSON

cat > "$work/bin/claude" <<'STUB'
#!/usr/bin/env bash
set -Eeuo pipefail
trap 'printf "budget-test: failed at line %s: %s\n" "$LINENO" "$BASH_COMMAND" >&2' ERR
printf 'claude:%s\n' "$*" >> "$WORK_CALLS"
echo "${CLAUDE_CODE_PRINT_BG_WAIT_CEILING_MS-unset}" > "$WORK_CALLS.bg-wait"
if [ "${MOCK_QUOTA:-0}" = 1 ]; then
  echo "You've hit your limit for this window." >&2
  exit 1
fi
count=$(wc -l < "$WORK_CALLS" | awk '{print $1}')
if [ "${MOCK_RESULT:-}" = merged ] || [ "$count" -eq 1 ]; then
  printf 'done turn %s\nSTEP merged #9%s\n' "$count" "$count"
else
  printf 'done turn %s\nSTEP planned\n' "$count"
fi
STUB
chmod +x "$work/bin/claude"

cat > "$work/bin/agy" <<'STUB'
#!/usr/bin/env bash
set -Eeuo pipefail
trap 'printf "budget-test: failed at line %s: %s\n" "$LINENO" "$BASH_COMMAND" >&2' ERR
printf 'agy:%s\n' "$*" >> "$WORK_CALLS"
echo "${CLAUDE_CODE_PRINT_BG_WAIT_CEILING_MS-unset}" > "$WORK_CALLS.bg-wait"
printf 'agy turn complete\nSTEP merged #99\n'
STUB
chmod +x "$work/bin/agy"

export PATH="$work/bin:$PATH"
export WORK_CALLS=$work/calls
export RUN_TURN=$work/turn.lock
# An inherited ceiling: only a claude lead may receive another value.
export CLAUDE_CODE_PRINT_BG_WAIT_CEILING_MS=600000

# 3z. A provider pin refuses the other provider before every other check, and writes nothing (#968).
pin_state=$work/pin
mkdir "$pin_state"
pinned() { # wanted exit, wanted stderr, arguments of reserve
  local code=0 output
  output=$(HARNESS_STATE=$pin_state HARNESS_GLOBAL_STATE=$pin_state "$BASH" "$budget" reserve "${@:3}" 2>&1) || code=$?
  expect "$1 $2" "$code $output"
}
echo provider=agy > "$pin_state/run.controls"
HARNESS_CLAUDE_DAILY_LIMIT=0 pinned 75 'budget: claude refused: pinned to agy' claude r2 opus
HARNESS_FABLE_DAILY_LIMIT=0 pinned 75 'budget: claude refused: pinned to agy' claude r3 fable
expect run.controls "$(ls -A "$pin_state")"
pinned 0 '' agy r2 gemini-4-carbon-high
expect $'agy\tr2\tgemini-4-carbon-high' "$(cut -f 2-4 "$pin_state/budget.tsv")"
echo provider=claude > "$pin_state/run.controls"
pinned 75 'budget: agy refused: pinned to claude' agy r2 gemini-4-carbon-high
pinned 0 '' claude r2 opus
expect $'agy\nclaude' "$(cut -f 2 "$pin_state/budget.tsv")"
# A pin that cannot be read refuses every reservation; one that ended refuses none.
echo provider=gemini > "$pin_state/run.controls"
pinned 2 "controls: $pin_state/run.controls holds an invalid provider: gemini" claude r2 opus
expect 2 "$(awk 'END { print NR }' "$pin_state/budget.tsv")"
echo provider=auto > "$pin_state/run.controls"
pinned 0 '' agy r2 gemini-4-carbon-high

# 4a. claude lead uses `-- <prompt>` and stops cleanly at --max-steps 2.
rm -rf -- "$state" "$WORK_CALLS" "$repo_dir/.cache"
: > "$WORK_CALLS"
(
  cd "$repo_dir"
  HARNESS_STATE=$state HARNESS_CLAUDE_DAILY_LIMIT=10 \
    STEP_LEAD='claude -p --model sonnet --strict-mcp-config' \
    RUN_ITEMS="$work/items.json" RUN_SYNC=0 STEP_FREE=0 RUN_REVIEW=0 RUN_NOTIFY=true \
    "$BASH" "$supervisor" runtime --max-steps 2 > "$work/run1.out" 2>&1
)
# The lead settings that stop the Claude attribution lines go with every claude lead (#785).
grep -Fq "claude:-p --model sonnet --strict-mcp-config --settings $root/architecture/lead-settings.json -- Lead the next step of card #101" "$WORK_CALLS"
grep -Fq 'steps merged or planned in this run: 2' "$work/run1.out"
grep -Fq 'ended: completed bounded batch of 2 steps (limit 2)' "$work/run1.out"
expect 2 "$(wc -l < "$WORK_CALLS" | awk '{print $1}')"
# The claude lead waits for its background tasks.
expect 0 "$(cat "$WORK_CALLS.bg-wait")"

# 4b. agy lead uses `-p <prompt>` with --once.
: > "$WORK_CALLS"
(
  cd "$repo_dir"
  HARNESS_STATE=$state HARNESS_AGY_DAILY_LIMIT=10 \
    STEP_LEAD='agy --disable-slash-commands --model gemini-4-neon-high' \
    RUN_ITEMS="$work/items.json" RUN_SYNC=0 STEP_FREE=0 RUN_REVIEW=0 RUN_NOTIFY=true \
    "$BASH" "$supervisor" runtime --once > "$work/run2.out" 2>&1
)
grep -Fq 'agy:--disable-slash-commands --model gemini-4-neon-high -p Lead the next step of card #101' "$WORK_CALLS"
expect 600000 "$(cat "$WORK_CALLS.bg-wait")"
grep -Fq 'steps merged or planned in this run: 1' "$work/run2.out"

# 4c. Quota error trips cooldown immediately on first failure instead of retrying.
: > "$WORK_CALLS"
code=0
(
  cd "$repo_dir"
  MOCK_QUOTA=1 HARNESS_STATE=$state HARNESS_CLAUDE_DAILY_LIMIT=10 \
    STEP_LEAD='claude -p --model sonnet' \
    RUN_ITEMS="$work/items.json" RUN_SYNC=0 STEP_FREE=0 RUN_REVIEW=0 RUN_RETRIES=5 RUN_RETRY_WAIT=0 RUN_QUICK=999 RUN_NOTIFY=true \
    "$BASH" "$supervisor" runtime > "$work/run3.out" 2>&1
) || code=$?
expect 2 "$code"
expect 1 "$(wc -l < "$WORK_CALLS" | awk '{print $1}')"
grep -Fq 'run: claude provider quota or rate limit reached (cooldown recorded)' "$work/run3.out"

# 4d. Subsequent run while in cooldown exits 0 immediately without invoking claude.
: > "$WORK_CALLS"
(
  cd "$repo_dir"
  HARNESS_STATE=$state HARNESS_CLAUDE_DAILY_LIMIT=10 \
    STEP_LEAD='claude -p --model sonnet' \
    RUN_ITEMS="$work/items.json" RUN_SYNC=0 STEP_FREE=0 RUN_REVIEW=0 RUN_NOTIFY=true \
    "$BASH" "$supervisor" runtime > "$work/run4.out" 2>&1
)
expect 0 "$(wc -l < "$WORK_CALLS" | awk '{print $1}')"
grep -Fq 'cooling down until' "$work/run4.out"
"$BASH" "$budget" clear claude

# 5. Shipped plain production defaults (without setting RUN_MAX_STEPS, RUN_RETRIES, or RUN_REVIEW):
#    max_steps=3, review=0 (no weekly review prompt), retries=2, and post_merge_cleanup prunes target/*/incremental.
cat > "$work/four-items.json" <<'JSON'
{
  "items": [
    {"status":"Active","kind":"Task","phase":"Phase 1","workstream":"Runtime","sequence":1,"title":"Card 1","assignees":["joeldsouzax"],"labels":[],"content":{"number":201,"repository":"devrandom-labs/bombay","body":""}},
    {"status":"Active","kind":"Task","phase":"Phase 1","workstream":"Runtime","sequence":2,"title":"Card 2","assignees":["joeldsouzax"],"labels":[],"content":{"number":202,"repository":"devrandom-labs/bombay","body":""}},
    {"status":"Active","kind":"Task","phase":"Phase 1","workstream":"Runtime","sequence":3,"title":"Card 3","assignees":["joeldsouzax"],"labels":[],"content":{"number":203,"repository":"devrandom-labs/bombay","body":""}},
    {"status":"Active","kind":"Task","phase":"Phase 1","workstream":"Runtime","sequence":4,"title":"Card 4","assignees":["joeldsouzax"],"labels":[],"content":{"number":204,"repository":"devrandom-labs/bombay","body":""}}
  ]
}
JSON
mkdir -p "$repo_dir/target/debug/incremental/crate_a" "$repo_dir/target/debug/deps"
printf '{}\n' > "$repo_dir/target/.rustc_info.json"
dd if=/dev/zero of="$repo_dir/target/debug/incremental/crate_a/blob" bs=1048576 count=2 2>/dev/null
printf '#!/bin/sh\n' > "$repo_dir/target/debug/deps/heavy_test-abc123"
chmod +x "$repo_dir/target/debug/deps/heavy_test-abc123"
printf 'dwarf\n' > "$repo_dir/target/debug/deps/heavy_test-abc123.o"
printf 'rlib\n' > "$repo_dir/target/debug/deps/libdep.rlib"
: > "$WORK_CALLS"
(
  cd "$repo_dir"
  unset RUN_MAX_STEPS RUN_RETRIES RUN_REVIEW
  MOCK_RESULT=merged HARNESS_STATE=$state HARNESS_CLAUDE_DAILY_LIMIT=20 HARNESS_MAX_TARGET_MIB=1 \
    STEP_LEAD='claude -p --model sonnet' \
    RUN_ITEMS="$work/four-items.json" RUN_SYNC=0 STEP_FREE=0 RUN_NOTIFY=true \
    "$BASH" "$supervisor" runtime > "$work/run5.out" 2>&1
)
expect 3 "$(wc -l < "$WORK_CALLS" | awk '{print $1}')"
if grep -Fq 'weekly design review' "$WORK_CALLS"; then exit 1; fi
grep -Fq 'ended: completed bounded batch of 3 steps (limit 3)' "$work/run5.out"
[ ! -e "$repo_dir/target/debug/incremental" ]
[ ! -e "$repo_dir/target/debug/deps/heavy_test-abc123" ]
[ ! -e "$repo_dir/target/debug/deps/heavy_test-abc123.o" ]
[ -f "$repo_dir/target/debug/deps/libdep.rlib" ]

# Plain default RUN_RETRIES=2 stops after 2 dead-lead attempts.
cat > "$work/bin/dead-lead" <<'STUB'
#!/usr/bin/env bash
echo dead >> "$WORK_CALLS"
exit 1
STUB
chmod +x "$work/bin/dead-lead"
: > "$WORK_CALLS"
code=0
(
  cd "$repo_dir"
  unset RUN_MAX_STEPS RUN_RETRIES RUN_REVIEW
  HARNESS_STATE=$state STEP_LEAD='dead-lead' \
    RUN_ITEMS="$work/four-items.json" RUN_SYNC=0 STEP_FREE=0 RUN_RETRY_WAIT=0 RUN_QUICK=999 RUN_NOTIFY=true \
    "$BASH" "$supervisor" runtime > "$work/run6.out" 2>&1
) || code=$?
expect 2 "$code"
expect 2 "$(wc -l < "$WORK_CALLS" | awk '{print $1}')"
grep -Fq 'the lead could not start 2 times in a row' "$work/run6.out"

# 6. Two-supervisor mutual exclusion and fd-7 non-inheritance under HARNESS_MAX_ACTIVE_LANES=1.
repo_b=$work/repo-b
git clone -q "$repo_dir" "$repo_b"
export REPO_B_STATUS=$repo_b/.cache/run.status
cat > "$work/bin/serial-lead" <<'STUB'
#!/usr/bin/env bash
# fd 7 (active-lane.control) must never be inherited by the lead or its children.
if [ -e /dev/fd/7 ]; then
  echo "fd7-leaked" >> "$WORK_CALLS"
  exit 9
fi
# Detached background child must not hold active-lane.control after lead exits.
(sleep 10) >/dev/null 2>&1 &
printf 'enter\t%s\n' "$LANE_TAG" >> "$WORK_CALLS"
if [ "$LANE_TAG" = first ]; then
  touch "$WORK_FIRST_IN"
  for ((w = 0; w < 500; w++)); do
    if [ -r "$REPO_B_STATUS" ] && grep -Fxq 'waiting for the active-lane slot' "$REPO_B_STATUS"; then
      break
    fi
    sleep 0.02
  done
fi
printf 'exit\t%s\n' "$LANE_TAG" >> "$WORK_CALLS"
while [ "$#" -gt 0 ]; do
  if [ "$1" = -o ]; then
    printf 'STEP planned\n' > "$2"
    exit 0
  fi
  shift
done
exit 1
STUB
chmod +x "$work/bin/serial-lead"
export WORK_FIRST_IN=$work/first-in
rm -f "$WORK_FIRST_IN"
: > "$WORK_CALLS"
(
  cd "$repo_dir"
  LANE_TAG=first HARNESS_STATE=$state HARNESS_MAX_ACTIVE_LANES=1 \
    STEP_LEAD='serial-lead' RUN_ITEMS="$work/items.json" RUN_SYNC=0 STEP_FREE=0 RUN_NOTIFY=true \
    "$BASH" "$supervisor" runtime --once > "$work/serial1.out" 2>&1
) &
p1=$!
for ((i = 0; i < 500; i++)); do [ -e "$WORK_FIRST_IN" ] && break; sleep 0.02; done
[ -e "$WORK_FIRST_IN" ]
started_second=$(date +%s)
(
  cd "$repo_b"
  LANE_TAG=second HARNESS_STATE=$state HARNESS_MAX_ACTIVE_LANES=1 RUN_SLOT_POLL=1 \
    STEP_LEAD='serial-lead' RUN_ITEMS="$work/items.json" RUN_SYNC=0 STEP_FREE=0 RUN_NOTIFY=true \
    "$BASH" "$supervisor" runtime --once > "$work/serial2.out" 2>&1
)
ended_second=$(date +%s)
wait "$p1"
expect $'enter\tfirst\nexit\tfirst\nenter\tsecond\nexit\tsecond' "$(cat "$WORK_CALLS")"
grep -Fq 'waiting for the active-lane slot' "$work/serial2.out"
# Second supervisor must finish well before the 10-second detached child of lead 1.
[ "$((ended_second - started_second))" -lt 6 ]

# 7. Two-slot concurrency under HARNESS_MAX_ACTIVE_LANES=2: first and second overlap, third waits.
repo_c=$work/repo-c
git clone -q "$repo_dir" "$repo_c"
export WORK_A_IN=$work/slot-a-in WORK_B_IN=$work/slot-b-in REPO_C_STATUS=$repo_c/.cache/run.status
rm -f "$WORK_A_IN" "$WORK_B_IN"
: > "$WORK_CALLS"
cat > "$work/bin/two-slot-lead" <<'STUB'
#!/usr/bin/env bash
if [ -e /dev/fd/7 ]; then
  echo "fd7-leaked" >> "$WORK_CALLS"
  exit 9
fi
printf 'enter\t%s\n' "$LANE_TAG" >> "$WORK_CALLS"
case "$LANE_TAG" in
  slot_a)
    touch "$WORK_A_IN"
    for ((w = 0; w < 500; w++)); do
      if [ -e "$WORK_B_IN" ] && [ -r "$REPO_C_STATUS" ] && grep -Fxq 'waiting for the active-lane slot' "$REPO_C_STATUS"; then
        break
      fi
      sleep 0.02
    done
    ;;
  slot_b)
    touch "$WORK_B_IN"
    for ((w = 0; w < 500; w++)); do
      if [ -e "$WORK_A_IN" ] && [ -r "$REPO_C_STATUS" ] && grep -Fxq 'waiting for the active-lane slot' "$REPO_C_STATUS"; then
        break
      fi
      sleep 0.02
    done
    ;;
esac
printf 'exit\t%s\n' "$LANE_TAG" >> "$WORK_CALLS"
while [ "$#" -gt 0 ]; do
  if [ "$1" = -o ]; then
    printf 'STEP planned\n' > "$2"
    exit 0
  fi
  shift
done
exit 1
STUB
chmod +x "$work/bin/two-slot-lead"
(
  cd "$repo_dir"
  LANE_TAG=slot_a HARNESS_STATE=$state HARNESS_MAX_ACTIVE_LANES=2 RUN_SLOT_POLL=1 \
    STEP_LEAD='two-slot-lead' RUN_ITEMS="$work/items.json" RUN_SYNC=0 STEP_FREE=0 RUN_NOTIFY=true \
    "$BASH" "$supervisor" runtime --once > "$work/two1.out" 2>&1
) &
pa=$!
(
  cd "$repo_b"
  LANE_TAG=slot_b HARNESS_STATE=$state HARNESS_MAX_ACTIVE_LANES=2 RUN_SLOT_POLL=1 \
    STEP_LEAD='two-slot-lead' RUN_ITEMS="$work/items.json" RUN_SYNC=0 STEP_FREE=0 RUN_NOTIFY=true \
    "$BASH" "$supervisor" runtime --once > "$work/two2.out" 2>&1
) &
pb=$!
for ((i = 0; i < 500; i++)); do
  if [ -e "$WORK_A_IN" ] && [ -e "$WORK_B_IN" ]; then break; fi
  sleep 0.02
done
[ -e "$WORK_A_IN" ]
[ -e "$WORK_B_IN" ]
(
  cd "$repo_c"
  LANE_TAG=slot_c HARNESS_STATE=$state HARNESS_MAX_ACTIVE_LANES=2 RUN_SLOT_POLL=1 \
    STEP_LEAD='two-slot-lead' RUN_ITEMS="$work/items.json" RUN_SYNC=0 STEP_FREE=0 RUN_NOTIFY=true \
    "$BASH" "$supervisor" runtime --once > "$work/two3.out" 2>&1
)
wait "$pa"
wait "$pb"
grep -Fq 'waiting for the active-lane slot' "$work/two3.out"
expect '2 3 3 2' "$(awk '
  $1 == "enter" { enters++; active++; if (NR <= 2) first_two++; if (active > peak) peak = active }
  $1 == "exit" { exits++; active-- }
  END { printf "%d %d %d %d\n", first_two + 0, enters + 0, exits + 0, peak + 0 }
' "$WORK_CALLS")"

# 8. A supervisor that waited for the active-lane slot selects again before its
#    session (#777): the ready order changes during the wait, and the session
#    starts on the new first card. Each selection of the waiter tries the slot
#    through RUN_OPEN: the reselection runs while the waiter holds the slot, so
#    no other lane can take it between the wait and the session, and no child
#    of the reselection inherits the slot's descriptor.
repo_d=$work/repo-d
git clone -q "$repo_dir" "$repo_d"
export REPO_D_STATUS=$repo_d/.cache/run.status WORK_HOLD_IN=$work/hold-in WORK_REORDERED=$work/reordered
export WORK_PROBE=$work/probe
rm -f "$WORK_HOLD_IN" "$WORK_REORDERED"
: > "$WORK_PROBE"
cat > "$work/bin/slot-probe" <<'STUB'
#!/usr/bin/env bash
# The slot must not reach a child of the supervisor.
if [ -e /dev/fd/7 ]; then echo fd7-leaked >> "$WORK_PROBE"; exit 1; fi
exec 8>> "$HARNESS_STATE/active-lane.1.control"
rc=0
if [[ ${OSTYPE:-} == darwin* ]]; then /usr/bin/lockf -s -t 0 8 || rc=$?; busy=75
else flock -n -x 8 || rc=$?; busy=1; fi
exec 8>&-
case "$rc" in
  0) echo free >> "$WORK_PROBE" ;;
  "$busy") echo held >> "$WORK_PROBE" ;;
  *) echo "error $rc" >> "$WORK_PROBE" ;;
esac
exit 1
STUB
chmod +x "$work/bin/slot-probe"
: > "$WORK_CALLS"
cat > "$work/bin/order-lead" <<'STUB'
#!/usr/bin/env bash
prompt=${*: -1}
if [ -e /dev/fd/7 ]; then echo fd7-leaked >> "$WORK_CALLS"; exit 9; fi
printf 'enter\t%s\t%s\n' "$LANE_TAG" "$prompt" >> "$WORK_CALLS"
if [ "$LANE_TAG" = holder ]; then
  touch "$WORK_HOLD_IN"
  for ((w = 0; w < 500; w++)); do [ -e "$WORK_REORDERED" ] && break; sleep 0.02; done
fi
while [ "$#" -gt 0 ]; do
  if [ "$1" = -o ]; then
    printf 'STEP planned\n' > "$2"
    exit 0
  fi
  shift
done
exit 1
STUB
chmod +x "$work/bin/order-lead"
cp "$work/items.json" "$work/order.json"
(
  cd "$repo_dir"
  LANE_TAG=holder HARNESS_STATE=$state HARNESS_MAX_ACTIVE_LANES=1 \
    STEP_LEAD='order-lead' RUN_ITEMS="$work/items.json" RUN_SYNC=0 STEP_FREE=0 RUN_NOTIFY=true \
    "$BASH" "$supervisor" runtime --once > "$work/order1.out" 2>&1
) &
ph=$!
for ((i = 0; i < 500; i++)); do [ -e "$WORK_HOLD_IN" ] && break; sleep 0.02; done
[ -e "$WORK_HOLD_IN" ]
(
  cd "$repo_d"
  LANE_TAG=waiter HARNESS_STATE=$state HARNESS_MAX_ACTIVE_LANES=1 RUN_OPEN=slot-probe \
    STEP_LEAD='order-lead' RUN_ITEMS="$work/order.json" RUN_SYNC=0 STEP_FREE=0 RUN_NOTIFY=true \
    "$BASH" "$supervisor" runtime --once > "$work/order2.out" 2>&1
) &
pw=$!
for ((i = 0; i < 500; i++)); do
  if [ -r "$REPO_D_STATUS" ] && grep -Fxq 'waiting for the active-lane slot' "$REPO_D_STATUS"; then break; fi
  sleep 0.02
done
grep -Fxq 'waiting for the active-lane slot' "$REPO_D_STATUS"
jq '.items |= map(if .content.number == 101 then .status = "Merged" else . end)' "$work/items.json" > "$work/order.json.new"
mv "$work/order.json.new" "$work/order.json"
touch "$WORK_REORDERED"
wait "$ph"
wait "$pw"
expect $'enter\tholder\tLead the next step of card #101 in the runtime lane. Follow the automatic run in .agents/project.md.\nenter\twaiter\tLead the next step of card #102 in the runtime lane. Follow the automatic run in .agents/project.md.' \
  "$(cat "$WORK_CALLS")"
expect 1 "$(grep -Fc 'waiting for the active-lane slot' "$work/order2.out")"
expect $'held\nheld' "$(cat "$WORK_PROBE")"
grep -Fq 'session on #102 ' "$work/order2.out"

# 9. Two repositories on one host, each with its own HARNESS_STATE, share one
#    budget and one set of active-lane slots through HARNESS_GLOBAL_STATE (#862).
global=$work/global state_a=$work/state-a state_b=$work/state-b
HARNESS_STATE=$state_a HARNESS_GLOBAL_STATE=$global HARNESS_REPO=example/first HARNESS_CLAUDE_DAILY_LIMIT=2 \
  BUDGET_NOW=4000000 expect_code 0 "$BASH" "$budget" reserve claude lane:runtime:1 opus
HARNESS_STATE=$state_b HARNESS_GLOBAL_STATE=$global HARNESS_REPO=example/second HARNESS_CLAUDE_DAILY_LIMIT=2 \
  BUDGET_NOW=4000001 expect_code 0 "$BASH" "$budget" reserve claude lane:store:2 opus
HARNESS_STATE=$state_a HARNESS_GLOBAL_STATE=$global HARNESS_REPO=example/first HARNESS_CLAUDE_DAILY_LIMIT=2 \
  BUDGET_NOW=4000002 expect_code 75 "$BASH" "$budget" reserve claude lane:runtime:3 opus
expect 'budget: claude reached rolling 24h limit (2/2)' "$REPLY"
expect $'4000000\tclaude\tlane:runtime:1\topus\texample/first\n4000001\tclaude\tlane:store:2\topus\texample/second' \
  "$(cat "$global/budget.tsv")"
[ ! -e "$state_a" ]
[ ! -e "$state_b" ]
expect $'claude: 2/2 in 24h (limit reached)\nclaude by repo: example/first 1, example/second 1\nagy: 0/10 in 24h (ok)\nclaude-fable: 0/15 in 24h (ok)' \
  "$(HARNESS_STATE=$state_a HARNESS_GLOBAL_STATE=$global HARNESS_CLAUDE_DAILY_LIMIT=2 BUDGET_NOW=4000003 "$BASH" "$budget" status)"
# A cooldown that one repository records stops the other.
HARNESS_STATE=$state_b HARNESS_GLOBAL_STATE=$global BUDGET_NOW=4000004 \
  expect_code 0 "$BASH" "$budget" cooldown agy 600 'fixture quota'
HARNESS_STATE=$state_a HARNESS_GLOBAL_STATE=$global BUDGET_NOW=4000005 \
  expect_code 75 "$BASH" "$budget" reserve agy r2-review gemini-4-neon-high
[[ $REPLY == 'budget: agy cooling down until '*': fixture quota' ]]
# A live checkout: without HARNESS_GLOBAL_STATE, and with HARNESS_STATE unset or
# the checkout's default folder (as a supervisor started before #862 exports
# it), the budget and the slots are the host's, under XDG_STATE_HOME.
live=$work/live
mkdir -p "$live"
cp -R "$root/architecture" "$live/architecture"
chmod -R u+w "$live/architecture"
git -C "$live" init -q -b main
git -C "$live" add -A
git -C "$live" -c user.name=Fixture -c user.email=fixture@example.invalid commit -qm live
live_state=$(unset HARNESS_STATE HARNESS_GLOBAL_STATE; architecture=$live/architecture HARNESS_LANES=runtime
  . "$live/architecture/owner/where.sh" && printf '%s' "$harness_state")
host=$XDG_STATE_HOME/harness/global
(
  unset HARNESS_STATE HARNESS_GLOBAL_STATE
  HARNESS_REPO=example/live HARNESS_AGY_DAILY_LIMIT=10 BUDGET_NOW=4000006 \
    expect_code 0 "$BASH" "$live/architecture/budget.sh" reserve agy live gemini-4-carbon-high
  HARNESS_STATE=$live_state HARNESS_REPO=example/live HARNESS_AGY_DAILY_LIMIT=10 BUDGET_NOW=4000007 \
    expect_code 0 "$BASH" "$live/architecture/budget.sh" reserve agy old-lane gemini-4-carbon-high
)
expect $'4000006\tagy\tlive\tgemini-4-carbon-high\texample/live\n4000007\tagy\told-lane\tgemini-4-carbon-high\texample/live' \
  "$(cat "$host/budget.tsv")"
: > "$WORK_CALLS"
(
  cd "$repo_dir"
  unset HARNESS_GLOBAL_STATE
  HARNESS_STATE=$live_state HARNESS_CLAUDE_DAILY_LIMIT=10 HARNESS_MAX_ACTIVE_LANES=1 \
    BUDGET_NOW=4000008 STEP_LEAD='claude -p --model sonnet' RUN_ITEMS="$work/items.json" RUN_SYNC=0 STEP_FREE=0 \
    RUN_REVIEW=0 RUN_NOTIFY=true "$BASH" "$live/architecture/run.sh" runtime --once > "$work/live.out" 2>&1
)
expect 1 "$(wc -l < "$WORK_CALLS" | awk '{print $1}')"
expect $'4000008\tclaude\tlane:runtime:#101\tsonnet\tdevrandom-labs/bombay' "$(tail -n 1 "$host/budget.tsv")"
[ -e "$host/active-lane.1.control" ]
[ ! -e "$live_state/budget.tsv" ]
[ ! -e "$live_state/active-lane.1.control" ]

# The second repository waits for the slot that a lane of the first holds.
rm -f "$WORK_FIRST_IN"
: > "$WORK_CALLS"
(
  cd "$repo_dir"
  LANE_TAG=first HARNESS_STATE=$state_a HARNESS_GLOBAL_STATE=$global HARNESS_MAX_ACTIVE_LANES=1 \
    STEP_LEAD='serial-lead' RUN_ITEMS="$work/items.json" RUN_SYNC=0 STEP_FREE=0 RUN_NOTIFY=true \
    "$BASH" "$supervisor" runtime --once > "$work/shared1.out" 2>&1
) &
p1=$!
for ((i = 0; i < 500; i++)); do [ -e "$WORK_FIRST_IN" ] && break; sleep 0.02; done
[ -e "$WORK_FIRST_IN" ]
(
  cd "$repo_b"
  LANE_TAG=second HARNESS_STATE=$state_b HARNESS_GLOBAL_STATE=$global HARNESS_MAX_ACTIVE_LANES=1 \
    STEP_LEAD='serial-lead' RUN_ITEMS="$work/items.json" RUN_SYNC=0 STEP_FREE=0 RUN_NOTIFY=true \
    "$BASH" "$supervisor" runtime --once > "$work/shared2.out" 2>&1
)
wait "$p1"
expect $'enter\tfirst\nexit\tfirst\nenter\tsecond\nexit\tsecond' "$(cat "$WORK_CALLS")"
grep -Fq 'waiting for the active-lane slot' "$work/shared2.out"
[ -e "$global/active-lane.1.control" ]
[ ! -e "$state_a/active-lane.1.control" ]
[ ! -e "$state_b/active-lane.1.control" ]

# 10. The runtime ledger (#968): one row for each launch, and the daily cap.
export TZ=UTC
day=1795132800 # 2026-11-20 00:00:00 UTC
ten=$((day + 36000))
runtime=$work/runtime ledger=$work/runtime/runtime.tsv
row() { printf '%s\t%s\t%s\t%s\t%s\t%s' "$1" "$2" "$3" "${6:-devrandom-labs/bombay}" "$4" "$5"; }
# Runs one runtime command at a time and checks its exit, stdout and stderr.
at() { # time, wanted exit, wanted stdout, wanted stderr, command...
  local code=0 out
  out=$(HARNESS_STATE=$runtime BUDGET_NOW=$1 "$BASH" "$budget" "${@:5}" 2> "$work/runtime.err") || code=$?
  expect "$2 $3" "$code $out"
  expect "$4" "$(cat "$work/runtime.err")"
}
fresh() { rm -rf -- "$runtime"; mkdir "$runtime"; if [ "$#" -gt 0 ]; then printf '%s\n' "$@" > "$ledger"; fi; }

# Two lanes under a cap of two hours. The first gets it all, and what it gives
# back goes to the second. A refusal writes no row.
fresh
at "$ten" 0 "7200"$'\t'"$ten" '' runtime-open studio 7200 7200 900 11
held="held"$'\t'"7200"$'\t'"$((ten + 7200))"
at "$((ten + 60))" 75 "$held" 'budget: daily runtime held by open sessions (7200s) until 2026-11-20 12:00:00' runtime-open nix 7200 7200 900 12
at "$((ten + 60))" 75 "$held" 'budget: daily runtime held by open sessions (7200s) until 2026-11-20 12:00:00' runtime-check 7200 900
expect "$(row "$ten" "$((ten + 7200))" - studio 11)" "$(cat "$ledger")"
at "$((ten + 300))" 0 '' '' runtime-close studio "$ten" 11
at "$((ten + 300))" 0 '' '' runtime-check 7200 900
at "$((ten + 300))" 0 "6900"$'\t'"$((ten + 300))" '' runtime-open nix 7200 7200 900 12
expect "$(row "$ten" "$((ten + 7200))" "$((ten + 300))" studio 11)"$'\n'"$(row "$((ten + 300))" "$((ten + 7200))" - nix 12)" "$(cat "$ledger")"
expect 'devrandom-labs/bombay: 300+6900/none today (2026-11-20)' "$(HARNESS_STATE=$runtime BUDGET_NOW=$((ten + 300)) "$BASH" "$budget" runtime-status)"
echo daily=2h > "$runtime/run.controls"
expect 'devrandom-labs/bombay: 300+6900/7200s today (2026-11-20)' "$(HARNESS_STATE=$runtime BUDGET_NOW=$((ten + 300)) "$BASH" "$budget" runtime-status)"

# A cap that leaves less than one session is reached. No other session can give
# time back then, also while one is open.
fresh "$(row "$day" "$((day + 7200))" "$((day + 6300))" studio 11)"
at "$ten" 0 "900"$'\t'"$ten" '' runtime-open nix 7200 7200 900 12
fresh "$(row "$day" "$((day + 7200))" "$((day + 6301))" studio 11)" "$(row "$ten" "$((ten + 800))" - studio 11)"
before=$(cat "$ledger")
for command in 'runtime-open nix 7200 7200 900 12' 'runtime-check 7200 900'; do
  # shellcheck disable=SC2086 # Each word is one argument.
  at "$ten" 75 "reached"$'\t'"6301"$'\t'"$((day + 86400))" \
    'budget: daily runtime cap reached for devrandom-labs/bombay (6301/7200s); resumes at 2026-11-21 00:00:00' $command
done
expect "$before" "$(cat "$ledger")"

# A killed run leaves its row open. After its planned end it holds no lane.
fresh "$(row "$ten" "$((ten + 7200))" - studio 11)"
at "$((ten + 7199))" 75 "$held" 'budget: daily runtime held by open sessions (7200s) until 2026-11-20 12:00:00' runtime-check 7200 900
at "$((ten + 7200))" 75 "reached"$'\t'"7200"$'\t'"$((day + 86400))" \
  'budget: daily runtime cap reached for devrandom-labs/bombay (7200/7200s); resumes at 2026-11-21 00:00:00' runtime-check 7200 900
at "$((ten + 7200))" 0 "1800"$'\t'"$((ten + 7200))" '' runtime-open nix 9000 7200 900 12

# The first planned end of several open sessions ends the wait.
fresh "$(row "$ten" "$((ten + 5000))" - studio 11)" "$(row "$ten" "$((ten + 2000))" - nix 12)"
at "$ten" 75 "held"$'\t'"7000"$'\t'"$((ten + 2000))" 'budget: daily runtime held by open sessions (7000s) until 2026-11-20 10:33:20' runtime-check 7200 900

# Midnight splits a session between its two days, open or ended.
for end in - "$((day + 1800))"; do
  fresh "$(row "$((day - 3600))" "$((day + 1800))" "$end" studio 11)"
  at "$((day - 1))" 0 '' '' runtime-check 4500 900
  if [ "$end" = - ]; then state_of=held until=$((day + 1800)) why='held by open sessions (1800s) until 2026-11-20 00:30:00'
  else state_of=reached until=$((day + 86400)) why='cap reached for devrandom-labs/bombay (1800/2699s); resumes at 2026-11-21 00:00:00'; fi
  at "$day" 75 "$state_of"$'\t'"1800"$'\t'"$until" "budget: daily runtime $why" runtime-check 2699 900
  at "$day" 0 '' '' runtime-check 2700 900
done
# The local day counts, not the UTC day.
fresh "$(row "$((day - 1800))" "$((day + 1800))" "$((day + 1800))" studio 11)"
TZ=LOCAL-1 at "$day" 75 "reached"$'\t'"3600"$'\t'"$((day + 82800))" \
  'budget: daily runtime cap reached for devrandom-labs/bombay (3600/4000s); resumes at 2026-11-21 00:00:00' runtime-check 4000 900

# A clock that steps back charges nothing, and no session charges past its planned end.
for pair in '-500 0' '0 0' '7300 7200'; do
  fresh "$(row "$ten" "$((ten + 7200))" - studio 11)"
  at "$((ten + ${pair% *}))" 0 '' '' runtime-close studio "$ten" 11
  expect "$(row "$ten" "$((ten + 7200))" "$((ten + ${pair#* }))" studio 11)" "$(cat "$ledger")"
done

# Without a cap a session is never refused, and its row counts for a later cap.
fresh "$(row "$ten" "$((ten + 80000))" - studio 11)"
at "$ten" 0 "7200"$'\t'"$ten" '' runtime-open nix 0 7200 900 12
at "$ten" 0 "60"$'\t'"$ten" '' runtime-open nix 0 60 900 13
expect 3 "$(awk 'END { print NR }' "$ledger")"

# A launch that failed within its first second shares its start with the next.
# The close ends the open row alone, and only the row of its own run and lane.
fresh "$(row "$ten" "$((ten + 7200))" "$ten" studio 11)" "$(row "$ten" "$((ten + 7200))" - studio 11)" \
  "$(row "$ten" "$((ten + 7200))" - studio 12)" "$(row "$ten" "$((ten + 7200))" - nix 11)" "$(row "$ten" "$((ten + 7200))" - studio 11 example/other)"
before=$(cat "$ledger")
at "$((ten + 50))" 0 '' '' runtime-close studio "$ten" 11
expect "$(awk -F '\t' -v OFS='\t' -v end="$((ten + 50))" 'NR == 2 { $3 = end } { print }' <<< "$before")" "$(cat "$ledger")"
before=$(cat "$ledger")
at "$((ten + 60))" 1 '' "budget: no open runtime row of studio from $ten could be ended" runtime-close studio "$ten" 11
expect "$before" "$(cat "$ledger")"
# Another repository on the host has its own cap.
fresh "$(row "$ten" "$((ten + 7200))" - studio 11 example/other)"
at "$ten" 0 "7200"$'\t'"$ten" '' runtime-open studio 7200 7200 900 11

# An open drops the rows that ended before yesterday.
fresh "$(row "$((day - 90000))" "$((day - 80000))" "$((day - 86401))" studio 1)" "$(row "$((day - 90000))" "$((day - 80000))" "$((day - 86400))" studio 2)" \
  "$(row "$((day - 90000))" "$((day - 86401))" - studio 3)" "$(row "$((day - 90000))" "$((day - 86400))" - studio 4)"
at "$ten" 0 "60"$'\t'"$ten" '' runtime-open studio 0 60 60 5
expect $'2\n4\n5' "$(cut -f 6 "$ledger")"

# Opens that overlap share the cap and lose no row.
fresh
opens=()
for pid in 1 2 3 4 5 6 7 8; do
  HARNESS_STATE=$runtime BUDGET_NOW=$ten "$BASH" "$budget" runtime-open studio 7200 1800 900 "$pid" > "$work/open.$pid" 2>/dev/null & opens+=("$!")
done
granted=0
for open in "${opens[@]}"; do if wait "$open"; then granted=$((granted + 1)); fi; done
expect '4 4 7200' "$granted $(awk '{ sum += $2 - $1 } END { print NR, sum }' "$ledger")"
# An open waits for a writer that has read the ledger and not yet written it. The
# pause gives an open without the lock the time to finish, and so to be lost.
fresh "$(row "$ten" "$((ten + 60))" "$ten" studio 1)"
(
  . "$root/architecture/controls.sh"
  control_lock 6
  text=$(cat "$ledger")
  : > "$work/ledger-read"
  sleep 0.7
  printf '%s\n%s\n' "$text" "$(row "$ten" "$((ten + 60))" "$ten" studio 2)" > "$ledger"
) 6>> "$runtime/runtime.control" &
holder=$!
until [ -e "$work/ledger-read" ]; do sleep 0.01; done
at "$ten" 0 "60"$'\t'"$ten" '' runtime-open studio 0 60 60 3
wait "$holder"
expect $'1\n2\n3' "$(cut -f 6 "$ledger")"
expect $'runtime.control\nruntime.tsv' "$(ls -A "$runtime")"

# A ledger that cannot be read is an error and never an unused day. root reads it.
fresh "$(row "$ten" "$((ten + 7200))" - studio 3)"
chmod 0 "$ledger"
if [ ! -r "$ledger" ]; then
  for command in 'runtime-check 7200 900' 'runtime-open studio 7200 60 60 3' "runtime-close studio $ten 3" runtime-status; do
    # shellcheck disable=SC2086 # Each word is one argument.
    HARNESS_STATE=$runtime BUDGET_NOW=$ten expect_code 1 "$BASH" "$budget" $command
  done
fi
chmod 600 "$ledger"
expect "$(row "$ten" "$((ten + 7200))" - studio 3)" "$(cat "$ledger")"
for bad in 'runtime-open studio 1 2 3' 'runtime-open studio x 2 3 4' 'runtime-open a/b 1 2 3 4' 'runtime-close studio 1' \
  'runtime-close studio -1 2' 'runtime-check 1' 'runtime-check 01 2' 'runtime-status all'; do
  # shellcheck disable=SC2086 # Each word is one argument.
  expect_code 2 "$BASH" "$budget" $bad
done

echo 'budget-test: the runtime ledger and the daily cap, rolling 24h caps, quota/auth cooldowns, claude/agy leads, serialization, reselection after the slot wait, bounded batches and the budget and slots two repositories share pass'
