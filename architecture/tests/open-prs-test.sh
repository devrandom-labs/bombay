#!/usr/bin/env bash
# Run from the repository root. The optional script path permits guard tests.
set -euo pipefail

script=${1:-$PWD/architecture/open-prs.sh}
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
fail() { echo "open-prs-test: $1" >&2; cat "$work/out" "$work/err" >&2; exit 1; }

unset OPEN_PR_MAX_MINUTES OPEN_PR_IGNORE_BRANCH_REGEX
mkdir -p "$work/bin"
# 2026-12-01T12:00:00Z
cat > "$work/bin/date" <<'STUB'
#!/bin/sh
[ "$*" = '+%s' ] || exit 98
echo 1796126400
STUB
cat > "$work/bin/gh" <<'STUB'
#!/bin/sh
case "$*" in
  'api --method GET repos/fixture/open-prs/activity -f ref=refs/heads/feat/'*' -f direction=desc -F per_page=1')
    [ "${GH_ACTIVITY_FAIL:-0}" = 0 ] || { echo 'gh: activity failure' >&2; exit 1; }
    if [ -n "${GH_ACTIVITY_TIMEOUT_ONCE:-}" ] && [ ! -e "$GH_ACTIVITY_TIMEOUT_ONCE" ]; then
      : > "$GH_ACTIVITY_TIMEOUT_ONCE"
      echo 'Get "https://api.github.com/repos/fixture/open-prs/activity": dial tcp 140.82.121.6:443: i/o timeout' >&2
      exit 1
    fi
    [ "${GH_ACTIVITY_EMPTY:-0}" = 0 ] || exit 0
    jq --arg ref "${6#ref=}" '.[$ref] // []' "$GH_ACTIVITY"
    exit ;;
esac
[ "$#" -eq 10 ] && [ "$1 $2 $3 $4 $5 $6 $7" = 'api graphql -f owner=fixture -f name=open-prs -f' ] &&
  [ "$9" = '--jq' ] && [ "${10}" = '.data.repository.pullRequests' ] || exit 98
[ "${GH_FAIL:-0}" = 0 ] || { echo 'gh: fixture failure' >&2; exit 1; }
if [ -n "${GH_TIMEOUT_ONCE:-}" ] && [ ! -e "$GH_TIMEOUT_ONCE" ]; then
  : > "$GH_TIMEOUT_ONCE"
  echo 'Post "https://api.github.com/graphql": dial tcp 140.82.121.5:443: i/o timeout' >&2
  exit 1
fi
jq 'if type == "array" then {totalCount: length, nodes: (.[0:100] | map(
  . + {commits: {nodes: [{commit: {
    oid: .headRefOid,
    statusCheckRollup: {contexts: {nodes: .statusCheckRollup}}
  }}]}} | del(.statusCheckRollup)
))} else . end' "$GH_FIXTURE"
STUB
printf '#!/bin/sh\nexit 0\n' > "$work/bin/sleep"
chmod +x "$work/bin/"{date,gh,sleep}
export PATH="$work/bin:$PATH" HARNESS_REPO=fixture/open-prs GH_FIXTURE="$work/prs.json"
export GH_ACTIVITY="$work/activity.json"

# run <expected exit> [args...]: run the script on the fixture, check the exit.
run() {
  local expected=$1 status=0
  shift
  bash "$script" "$@" > "$work/out" 2> "$work/err" || status=$?
  [ "$status" = "$expected" ] || fail "expected exit $expected, got $status from open-prs.sh $*"
}
# report <fixture> <check exit> <expected lines...>: both modes print the lines.
report() {
  local check_exit=$2
  printf '%s\n' "$1" > "$GH_FIXTURE"
  shift 2
  run 0
  diff -u <(printf '%s\n' "$@") "$work/out" || fail 'wrong report'
  [ ! -s "$work/err" ] || fail 'report wrote to stderr'
  run "$check_exit" --check
  diff -u <(printf '%s\n' "$@") "$work/out" || fail 'wrong check report'
}
# split <fixture> <report lines...> -- <check lines...>: a failed check prints
# only the summary and the stalled lines.
split() {
  local report_lines=() arg
  printf '%s\n' "$1" > "$GH_FIXTURE"
  shift
  while [ "$#" -gt 0 ]; do
    arg=$1
    shift
    [ "$arg" = -- ] && break
    report_lines+=("$arg")
  done
  run 0
  diff -u <(printf '%s\n' "${report_lines[@]}") "$work/out" || fail 'wrong report'
  [ ! -s "$work/err" ] || fail 'report wrote to stderr'
  run 1 --check
  diff -u <(printf '%s\n' "$@") "$work/out" || fail 'wrong check report'
}

healthy='{"number":10,"title":"In flight","headRefName":"feat/10","isDraft":false,"createdAt":"2026-12-01T10:00:00Z",
  "mergeable":"MERGEABLE","mergeStateStatus":"BLOCKED","autoMergeRequest":{"mergeMethod":"SQUASH"},
  "statusCheckRollup":[
    {"__typename":"CheckRun","name":"lint","status":"COMPLETED","conclusion":"SUCCESS"},
    {"__typename":"CheckRun","name":"docs","status":"COMPLETED","conclusion":"SKIPPED"},
    {"__typename":"StatusContext","context":"ci/legacy","state":"SUCCESS"},
    {"__typename":"CheckRun","name":"Nix Flake Check","status":"IN_PROGRESS","conclusion":""},
    {"__typename":"StatusContext","context":"ci/queue","state":"PENDING"}]}'
release='{"number":11,"title":"chore: release v1.2.3","headRefName":"release-plz-2026-12-01","isDraft":false,
  "createdAt":"2026-12-01T06:00:00Z","mergeable":"CONFLICTING","mergeStateStatus":"DIRTY","autoMergeRequest":null,"statusCheckRollup":[]}'
draft='{"number":12,"title":"Sketch","headRefName":"wip/12","isDraft":true,"createdAt":"2026-12-01T08:00:00Z",
  "mergeable":"CONFLICTING","mergeStateStatus":"DIRTY","autoMergeRequest":null,"statusCheckRollup":null}'
# pr <number> <title> <minutes old> <mergeable> <merge state> <auto-merge JSON> <checks JSON>
pr() {
  jq -nc --argjson n "$1" --arg title "$2" --argjson minutes "$3" --arg mergeable "$4" --arg state "$5" \
    --argjson auto "$6" --argjson checks "$7" '{number: $n, title: $title, headRefName: "feat/\($n)",
      isDraft: false, createdAt: (1796126400 - $minutes * 60 | todateiso8601), mergeable: $mergeable,
      mergeStateStatus: $state, autoMergeRequest: $auto, statusCheckRollup: $checks}'
}
auto='{"mergeMethod":"SQUASH"}'
pass='[{"name":"lint","status":"COMPLETED","conclusion":"SUCCESS"}]'

with_head() {
  jq -c --arg oid "$1" '
    .headRefOid = $oid
    | .headRepository = {nameWithOwner: "fixture/open-prs"}'
}

report '[]' 0 'open pull requests: 0'

report "[$draft, $healthy, $release]" 0 \
  'open pull requests: 3 (active: 1, stalled: 0, ignored: 2)' \
  '  #10 active (auto-merge on, 3 pass / 2 pending) 120m In flight' \
  '  #11 [ignored:release] 360m chore: release v1.2.3' \
  '  #12 [ignored:draft] 240m Sketch'

report "[$(pr 20 Conflicting 30 CONFLICTING DIRTY "$auto" "$pass")]" 1 \
  'open pull requests: 1 (active: 0, stalled: 1, ignored: 0)' \
  '  #20 STALLED [conflict] 30m Conflicting'
report "[$(pr 21 Dirty 30 UNKNOWN DIRTY "$auto" "$pass")]" 1 \
  'open pull requests: 1 (active: 0, stalled: 1, ignored: 0)' \
  '  #21 STALLED [conflict] 30m Dirty'

report "[$(pr 30 Failing 20 MERGEABLE BLOCKED "$auto" '[
  {"name":"Nix Flake Check","status":"COMPLETED","conclusion":"FAILURE"},
  {"name":"lint","status":"COMPLETED","conclusion":"SUCCESS"},
  {"context":"ci/legacy","state":"ERROR"},
  {"name":"shard","status":"COMPLETED","conclusion":"TIMED_OUT"},
  {"name":"fourth","status":"COMPLETED","conclusion":"CANCELLED"}]')]" 1 \
  'open pull requests: 1 (active: 0, stalled: 1, ignored: 0)' \
  '  #30 STALLED [failed checks (Nix Flake Check, ci/legacy, shard)] 20m Failing'
report "[$(pr 31 'Status failure' 20 MERGEABLE BLOCKED "$auto" '[{"context":"ci/legacy","state":"FAILURE"}]')]" 1 \
  'open pull requests: 1 (active: 0, stalled: 1, ignored: 0)' \
  '  #31 STALLED [failed checks (ci/legacy)] 20m Status failure'

report "[$(pr 40 Manual 10 MERGEABLE CLEAN null "$pass")]" 1 \
  'open pull requests: 1 (active: 0, stalled: 1, ignored: 0)' \
  '  #40 STALLED [auto-merge off] 10m Manual'

split "[$(pr 50 Limit 120 MERGEABLE BLOCKED "$auto" "$pass"), $(pr 51 Old 121 MERGEABLE BLOCKED "$auto" "$pass")]" \
  'open pull requests: 2 (active: 1, stalled: 1, ignored: 0)' \
  '  #51 STALLED [age 121m > 120m] 121m Old' \
  '  #50 active (auto-merge on, 1 pass / 0 pending) 120m Limit' -- \
  'open pull requests: 2 (active: 1, stalled: 1, ignored: 0)' \
  '  #51 STALLED [age 121m > 120m] 121m Old'
# One second past the limit is stalled; the age rounds up to 121m.
report "[$(pr 52 Second 120 MERGEABLE BLOCKED "$auto" "$pass" | jq -c '.createdAt = (1796126400 - 7201 | todateiso8601)')]" 1 \
  'open pull requests: 1 (active: 0, stalled: 1, ignored: 0)' \
  '  #52 STALLED [age 121m > 120m] 121m Second'
OPEN_PR_MAX_MINUTES=200 report "[$(pr 51 Old 121 MERGEABLE BLOCKED "$auto" "$pass")]" 0 \
  'open pull requests: 1 (active: 1, stalled: 0, ignored: 0)' \
  '  #51 active (auto-merge on, 1 pass / 0 pending) 121m Old'

head_oid=1234567890abcdef1234567890abcdef12345678
pending_ci='[{"name":"Classify CI scope","status":"IN_PROGRESS","checkSuite":{"workflowRun":{"file":{"path":".github/workflows/checks.yml"}}}}]'
pending_other='[{"name":"CodSpeed","status":"QUEUED"}]'
jq -n --arg oid "$head_oid" '
  def push($sha; $time): [{after: $sha, timestamp: ("2026-12-01T" + $time + ":00Z")}];
  {"refs/heads/feat/53": push($oid; "11:45"),
   "refs/heads/feat/54": push($oid; "11:44"),
   "refs/heads/feat/55": push($oid; "11:44"),
   "refs/heads/feat/56": push($oid; "10:30"),
   "refs/heads/feat/57": push($oid; "11:44"),
   "refs/heads/feat/58": push($oid; "11:44"),
   "refs/heads/feat/59": push("unexpected"; "11:44")}' > "$GH_ACTIVITY"
split "[$(pr 53 'New head' 90 MERGEABLE BLOCKED "$auto" '[]' | with_head "$head_oid"),
  $(pr 54 'Missing CI' 30 MERGEABLE BLOCKED "$auto" '[]' | with_head "$head_oid"),
  $(pr 55 'CI pending' 30 MERGEABLE BLOCKED "$auto" "$pending_ci" | with_head "$head_oid"),
  $(pr 56 'New PR' 5 MERGEABLE BLOCKED "$auto" '[]' | with_head "$head_oid"),
  $(pr 57 'Other checks' 30 MERGEABLE BLOCKED "$auto" "$pass" | with_head "$head_oid"),
  $(pr 58 'Unrelated check pending' 30 MERGEABLE BLOCKED "$auto" "$pending_other" | with_head "$head_oid"),
  $(pr 59 'Activity for a different SHA' 30 MERGEABLE BLOCKED "$auto" '[]' | with_head "$head_oid")]" \
  'open pull requests: 7 (active: 4, stalled: 3, ignored: 0)' \
  '  #54 STALLED [no CI run at head 12345678] 30m Missing CI' \
  '  #57 STALLED [no CI run at head 12345678] 30m Other checks' \
  '  #58 STALLED [no CI run at head 12345678] 30m Unrelated check pending' \
  '  #53 active (auto-merge on, 0 pass / 0 pending) 90m New head' \
  '  #55 active (auto-merge on, 0 pass / 1 pending) 30m CI pending' \
  '  #56 active (auto-merge on, 0 pass / 0 pending) 5m New PR' \
  '  #59 active (auto-merge on, 0 pass / 0 pending) 30m Activity for a different SHA' -- \
  'open pull requests: 7 (active: 4, stalled: 3, ignored: 0)' \
  '  #54 STALLED [no CI run at head 12345678] 30m Missing CI' \
  '  #57 STALLED [no CI run at head 12345678] 30m Other checks' \
  '  #58 STALLED [no CI run at head 12345678] 30m Unrelated check pending'
printf '%s\n' "[$(pr 20 Conflicting 30 CONFLICTING DIRTY "$auto" "$pass"),
  $(pr 54 'Missing CI' 30 MERGEABLE BLOCKED "$auto" '[]' | with_head "$head_oid")]" > "$GH_FIXTURE"
activity_failure_report=(
  'open pull requests: 2 (active: 0, stalled: 2, ignored: 0)'
  '  #20 STALLED [conflict] 30m Conflicting'
  '  #54 STALLED [could not verify CI at head 12345678] 30m Missing CI'
)
for mode in '' --check; do
  expected_exit=0
  [ "$mode" != --check ] || expected_exit=1
  GH_ACTIVITY_FAIL=1 run "$expected_exit" ${mode:+"$mode"}
  diff -u <(printf '%s\n' "${activity_failure_report[@]}") "$work/out" || fail 'wrong report after activity error'
  diff -u <(printf '%s\n' 'gh: activity failure') "$work/err" || fail 'wrong activity read error'
done
GH_ACTIVITY_TIMEOUT_ONCE=$work/activity-timed-out run 1 --check
printf '%s\n' "${activity_failure_report[@]/could not verify CI/no CI run}" | diff -u - "$work/out" ||
  fail 'a timed-out activity read was not retried'
[ -e "$work/activity-timed-out" ] || fail 'the activity read did not time out'
printf '%s\n' "[$(pr 54 'Missing CI' 30 MERGEABLE BLOCKED "$auto" '[]' | with_head "$head_oid")]" > "$GH_FIXTURE"
GH_ACTIVITY_EMPTY=1 run 1 --check
diff -u <(printf '%s\n' 'open pull requests: 1 (active: 0, stalled: 1, ignored: 0)' \
  '  #54 STALLED [could not verify CI at head 12345678] 30m Missing CI') "$work/out" ||
  fail 'wrong check after empty activity response'

long=$(printf 'x%.0s' {1..100})
split "[$healthy, $(pr 60 "$long" 400 CONFLICTING DIRTY null '[{"name":"a","conclusion":"FAILURE"}]'), $release]" \
  'open pull requests: 3 (active: 1, stalled: 1, ignored: 1)' \
  "  #60 STALLED [conflict; failed checks (a); auto-merge off; age 400m > 120m] 400m ${long:0:80}" \
  '  #10 active (auto-merge on, 3 pass / 2 pending) 120m In flight' \
  '  #11 [ignored:release] 360m chore: release v1.2.3' -- \
  'open pull requests: 3 (active: 1, stalled: 1, ignored: 1)' \
  "  #60 STALLED [conflict; failed checks (a); auto-merge off; age 400m > 120m] 400m ${long:0:80}"

# owner/tools.sh shows the last 5 lines of a failed check: the stalled pull
# request and the summary must be among them even when 6 healthy ones follow,
# or when check names / titles carry embedded newlines.
multiline_fail='[{"name":"line1\nline2\nline3\nline4\nline5\nline6","status":"COMPLETED","conclusion":"FAILURE"}]'
printf '%s\n' "[$(pr 545 $'Stuck\ntitle' 30 CONFLICTING DIRTY "$auto" "$multiline_fail")$(for n in 70 71 72 73 74 75; do
  printf ', %s' "$(pr "$n" Healthy 10 MERGEABLE BLOCKED "$auto" "$pass")"; done)]" > "$GH_FIXTURE"
run 1 --check
tail -n 5 "$work/out" | grep -Fx '  #545 STALLED [conflict; failed checks (line1 line2 line3 line4 line5 line6)] 30m Stuck title' > /dev/null ||
  fail 'the stalled pull request left the last 5 lines'
tail -n 5 "$work/out" | grep -Fx 'open pull requests: 7 (active: 6, stalled: 1, ignored: 0)' > /dev/null ||
  fail 'the summary left the last 5 lines'

report "[$(pr 80 Unresolved 10 MERGEABLE BLOCKED "$auto" '[
  {"context":"ci/required","state":"EXPECTED"},
  {"name":"old","status":"COMPLETED","conclusion":"STALE"},
  {"name":"lint","status":"COMPLETED","conclusion":"SUCCESS"}]')]" 0 \
  'open pull requests: 1 (active: 1, stalled: 0, ignored: 0)' \
  '  #80 active (auto-merge on, 1 pass / 2 pending) 10m Unresolved'

# gh returns at most 100 checks of a pull request: 100 cannot be verified.
report "[$(pr 81 'Many checks' 10 MERGEABLE BLOCKED "$auto" "$(jq -nc '[range(100) | {name: "c\(.)", status: "COMPLETED", conclusion: "SUCCESS"}]')")]" 1 \
  'open pull requests: 1 (active: 0, stalled: 1, ignored: 0)' \
  '  #81 STALLED [checks truncated at 100] 10m Many checks'
report "[$(pr 82 'Most checks' 10 MERGEABLE BLOCKED "$auto" "$(jq -nc '[range(99) | {name: "c\(.)", status: "COMPLETED", conclusion: "SUCCESS"}]')")]" 0 \
  'open pull requests: 1 (active: 1, stalled: 0, ignored: 0)' \
  '  #82 active (auto-merge on, 99 pass / 0 pending) 10m Most checks'

# 101 pull requests from gh mean the list was cut: the first 100 are shown.
many=$(for n in $(seq 1001 1101); do pr "$n" Healthy 10 MERGEABLE BLOCKED "$auto" "$pass"; done | jq -sc .)
printf '%s\n' "$many" > "$GH_FIXTURE"
run 0
[ "$(wc -l < "$work/out")" -eq 102 ] || fail 'the truncated report does not hold 100 pull requests'
head -n 1 "$work/out" | grep -Fx 'open pull requests: at least 100 (list truncated at 100; cannot verify all open PRs)' > /dev/null ||
  fail 'no truncated summary'
sed -n 2p "$work/out" | grep -Fx '  #1001 active (auto-merge on, 1 pass / 0 pending) 10m Healthy' > /dev/null || fail 'wrong first row'
sed -n 101p "$work/out" | grep -Fx '  #1100 active (auto-merge on, 1 pass / 0 pending) 10m Healthy' > /dev/null || fail 'wrong last row'
tail -n 1 "$work/out" | grep -Fx '  STALLED [open PR list truncated above 100]' > /dev/null || fail 'no truncated row'
run 1 --check
printf '%s\n' 'open pull requests: at least 100 (list truncated at 100; cannot verify all open PRs)' \
  '  STALLED [open PR list truncated above 100]' | diff -u - "$work/out" || fail 'wrong truncated check'
printf '%s\n' "$many" | jq -c '.[0:100]' > "$GH_FIXTURE"
run 0 --check
OPEN_PR_IGNORE_BRANCH_REGEX='' report "[$release]" 1 \
  'open pull requests: 1 (active: 0, stalled: 1, ignored: 0)' \
  '  #11 STALLED [conflict; auto-merge off; age 360m > 120m] 360m chore: release v1.2.3'

usage='Usage: open-prs.sh [--check]'
for args in '--report' '--check extra' 'check'; do
  read -ra words <<< "$args"
  run 2 "${words[@]}"
  diff -u <(echo "$usage") "$work/err" || fail "no usage for: $args"
done
for minutes in 0 -1 abc 012 1.5; do
  OPEN_PR_MAX_MINUTES=$minutes run 2 --check
  diff -u <(echo 'open-prs: OPEN_PR_MAX_MINUTES must be a positive integer') "$work/err" || fail "accepted $minutes"
done
for mode in '' --check; do
  echo '[]' > "$GH_FIXTURE"
  OPEN_PR_IGNORE_BRANCH_REGEX='(' run 2 ${mode:+"$mode"}
  [ ! -s "$work/out" ] || fail 'an invalid regex printed a report'
  diff -u <(echo 'open-prs: invalid OPEN_PR_IGNORE_BRANCH_REGEX') "$work/err" || fail 'accepted an invalid regex'
done
mkdir "$work/bare"
cp "$script" "$work/bare/open-prs.sh"
script=$work/bare/open-prs.sh HARNESS_REPO='' run 2
diff -u <(echo 'open-prs: HARNESS_REPO is not set') "$work/err" || fail 'ran without a repository'

for mode in '' --check; do
  GH_FAIL=1 run 1 ${mode:+"$mode"}
  [ ! -s "$work/out" ] || fail 'a failed read printed a report'
  printf '%s\n' 'gh: fixture failure' 'open-prs: the open pull requests could not be read' | diff -u - "$work/err" ||
    fail 'wrong read error'
done
# A read that timed out once is read again.
echo '[]' > "$GH_FIXTURE"
GH_TIMEOUT_ONCE=$work/timed-out run 0
diff -u <(echo 'open pull requests: 0') "$work/out" || fail 'a timed-out read was not retried'
[ -e "$work/timed-out" ] || fail 'the read did not time out'
echo '{"message":"not a list"}' > "$GH_FIXTURE"
run 1
echo 'open-prs-test: empty, healthy, ignored, conflict, failed checks, auto-merge, age, missing CI, order, check tail, pending, truncation, input, read errors and a retried timeout pass'
