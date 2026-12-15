#!/usr/bin/env bash
# Run from the repository root. The optional script path permits guard tests.
set -euo pipefail

measure=${1:-$PWD/architecture/measure.sh}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
fail() { echo "measure-test: $1"; cat "$work/out"; exit 1; }
expect() { grep -Fx -- "$1" "$work/out" > /dev/null || fail "missing: $1"; }
reject() { if grep -F -- "$1" "$work/out" > /dev/null; then fail "unexpected: $1"; fi; }

unset HARNESS_LANES HARNESS_LANE_STREAMS HARNESS_REPO HARNESS_MAIN
mkdir -p "$work/bin" "$work/lane copies"/{runtime,domain,nix}/.cache
cat > "$work/bin/date" <<'STUB'
#!/bin/sh
case "$*" in
  '+%s') echo 1762783200 ;;
  '-d @1762783200 +%Y-%m-%d %H:%M') echo '2025-11-10 15:00' ;;
  '-u -d @1762783200 +%Y-%m-%dT%H:%M:%SZ') echo '2025-11-10T14:00:00Z' ;;
  '-d @1762768800 +%Y-%m-%d %H:%M') echo '2025-11-10 11:00' ;;
  '-u -d @1762768800 +%Y-%m-%dT%H:%M:%SZ') echo '2025-11-10T10:00:00Z' ;;
  *) exit 98 ;;
esac
STUB
cat > "$work/bin/gh" <<'STUB'
#!/bin/sh
case "$*" in
  'api graphql --paginate -F query=@'*)
    [ "${BOARD_FAIL:-0}" = 0 ] || exit 1
    cat "$BOARD_PAGES" ;;
  'api graphql -f owner=devrandom-labs -f name=bombay -f query='*' --jq .data.repository.pullRequests')
    [ "${OPEN_FAIL:-0}" = 0 ] || exit 1
    echo '{"totalCount":2,"nodes":[
      {"number":60,"title":"Healthy pull request","headRefName":"feat/60","isDraft":false,"createdAt":"2025-11-10T13:30:00Z","mergeable":"MERGEABLE","mergeStateStatus":"BLOCKED","autoMergeRequest":{"mergeMethod":"SQUASH"},
       "commits":{"nodes":[{"commit":{"statusCheckRollup":{"contexts":{"nodes":[{"name":"lint","status":"COMPLETED","conclusion":"SUCCESS"},{"name":"Nix Flake Check","status":"IN_PROGRESS","conclusion":""}]}}}}]}},
      {"number":61,"title":"Conflicting pull request","headRefName":"feat/61","isDraft":false,"createdAt":"2025-11-10T13:40:00Z","mergeable":"CONFLICTING","mergeStateStatus":"DIRTY","autoMergeRequest":{"mergeMethod":"SQUASH"}}]}' ;;
  'pr list -R devrandom-labs/bombay --state merged --search merged:2025-11-10T10:00:00Z..2025-11-10T14:00:00Z --limit 100 --json number,title')
    if [ -n "${PR_TIMEOUT_ONCE:-}" ] && [ ! -e "$PR_TIMEOUT_ONCE" ]; then
      : > "$PR_TIMEOUT_ONCE"
      echo 'Get "https://api.github.com/graphql": dial tcp 140.82.121.5:443: i/o timeout' >&2
      exit 1
    fi
    echo '[{"number":50,"title":"Merged pull request"}]'
    exit "${PR_FAIL:-0}" ;;
  'issue list -R devrandom-labs/bombay --state closed --search closed:2025-11-10T10:00:00Z..2025-11-10T14:00:00Z --limit 100 --json number,title')
    echo '[{"number":20,"title":"Closed card"}]' ;;
  'issue list -R devrandom-labs/bombay --state closed --search in:title "Quality review" sort:created-desc --limit 100 --json number,title,body')
    printf 'call\n' >> "$REVIEW_CALLS"
    if [ "${REVIEW_TRUNCATE:-0}" = 1 ] && [ "$(wc -l < "$REVIEW_CALLS")" -eq 1 ]; then
      printf '[{"number":'
      exit 0
    fi
    cat "$REVIEWS" ;;
  'run list -R devrandom-labs/bombay --workflow checks.yml --branch main --event schedule --status completed --limit 100 --json databaseId,event,status,conclusion,createdAt,headSha')
    printf 'call\n' >> "$RUN_CALLS"
    if [ "${RUN_TRUNCATE:-0}" = 1 ] && [ "$(wc -l < "$RUN_CALLS")" -eq 1 ]; then
      printf '[{"databaseId":'
      exit 0
    fi
    cat "$SCHEDULED_RUNS" ;;
  'run list -R devrandom-labs/bombay --workflow checks.yml --branch main --event workflow_dispatch --status completed --limit 100 --json databaseId,event,status,conclusion,createdAt,headSha')
    [ "${DISPATCH_FAIL:-0}" = 0 ] || exit 1
    cat "$DISPATCHED_RUNS" ;;
  'api repos/devrandom-labs/bombay/compare/abcd1234abcd...main?per_page=1')
    [ "${COMPARE_FAIL:-0}" = 0 ] || exit 1
    if [ -n "${COMPARE_TIMEOUT_ONCE:-}" ] && [ ! -e "$COMPARE_TIMEOUT_ONCE" ]; then
      : > "$COMPARE_TIMEOUT_ONCE"
      echo 'Get "https://api.github.com/repos/devrandom-labs/bombay/compare": dial tcp 140.82.121.5:443: i/o timeout' >&2
      exit 1
    fi
    printf '{"status":"%s","ahead_by":12}\n' "${COMPARE_STATUS:-ahead}" ;;
  'api repos/devrandom-labs/bombay/compare/defa5678defa...main?per_page=1')
    echo '{"status":"identical","ahead_by":0}' ;;
  *) exit 98 ;;
esac
STUB
printf '#!/bin/sh\nexit 0\n' > "$work/bin/sleep"
printf '#!/bin/sh\necho Linux\n' > "$work/bin/uname"
cat > "$work/bin/df" <<'STUB'
#!/bin/sh
[ "$1" = -Pk ] && [ "$2" = "$HARNESS_WORKTREES" ] || exit 98
[ "${DF_FAIL:-0}" = 0 ] || exit 1
printf 'Filesystem 1024-blocks Used Available\nfixture 20971520 5242880 15728640\n'
STUB
chmod +x "$work/bin/"{gh,date,df,sleep,uname}
export HARNESS_STATE="$work/state" HARNESS_WORKTREES="$work/lane copies"
mkdir "$HARNESS_STATE"
{
  printf 'time\tkalloc1024_elements\tfree_disk_G\tdisk_device\n'
  printf '%s\t%s\n' \
    '2025-11-10T09:59:59Z' $'42\t1.0\tfixture' \
    '2025-11-10T10:00:00Z' $'42\t7.2\tfixture' \
    '2025-11-10 11:01:00' '42' \
    '2025-11-10T11:00:00Z' $'42\t?\tfixture' \
    '2025-11-10T12:00:00Z' $'42\t8.0\tfixture' \
    '2025-11-10T13:00:00Z' $'42\t2.5\tother-disk' \
    '2025-11-10T14:00:00Z' $'42\t14.9\tfixture' \
    '2025-11-10T14:00:01Z' $'42\t100.0\tfixture'
} > "$HARNESS_STATE/host-series.tsv"

export REVIEWS="$work/reviews.json" RUN_CALLS="$work/run-calls" REVIEW_CALLS="$work/review-calls"
export SCHEDULED_RUNS="$work/scheduled-runs.json" DISPATCHED_RUNS="$work/dispatched-runs.json"
cat > "$SCHEDULED_RUNS" <<'FIXTURE'
[{"databaseId":7,"event":"schedule","status":"completed","conclusion":"success","createdAt":"2025-11-10T09:00:00Z","headSha":"abcd1234abcd"}]
FIXTURE
printf '[]\n' > "$DISPATCHED_RUNS"
cat > "$REVIEWS" <<'FIXTURE'
[
  {"number":28,"title":"Quality review runtime 2025-45","body":"Steps reviewed: 100\nSteps with a High or Medium finding: 42"},
  {"number":27,"title":"Quality review runtime 2025-46","body":"Steps reviewed: 4\r\nSteps with a High or Medium finding: 1\r\n\r\n```\nSteps reviewed: 50\n```\n"},
  {"number":26,"title":"Quality review domain 2025-46","body":"Steps reviewed: 6\nSteps with a High or Medium finding: 2\n"},
  {"number":25,"title":"Draft Quality review runtime 2025-47","body":"Steps reviewed: 9\nSteps with a High or Medium finding: 5"}
]
FIXTURE

cat > "$work/board.json" <<'FIXTURE'
[
  {"n":1,"task":"T1","title":"Open blocker","kind":"Task","phase":"Phase 1","workstream":"Server","status":"Active","assignee":"fixture-owner","labels":["needs-joel"]},
  {"n":2,"task":"T2","title":"Merged prerequisite","kind":"Task","phase":"Phase 1","workstream":"Studio","status":"Merged"},
  {"n":3,"task":"","kind":"Task","phase":"Phase 1","workstream":"Server","status":"Active","body":"## Dependencies\n- /issues/1\n- /issues/1\n- /issues/2\n\n## Notes\n- /issues/70"},
  {"n":4,"kind":"Task","phase":"Phase 1","workstream":"Studio","status":"Active","body":"## Dependencies\n- /issues/1\n- /issues/9\n- /issues/81\n- /issues/82"},
  {"n":5,"title":"Deferred candidate","kind":"Task","status":"Candidate","assignee":"fixture-owner"},
  {"n":6,"title":"Missing phase","kind":"Task","workstream":"Server","status":"Active","assignee":"fixture-owner"},
  {"n":7,"title":"Another owner","kind":"Task","status":"Active","assignee":"someone-else"},
  {"n":9,"task":"T9","kind":"Task","phase":"Phase 2","workstream":"Studio","status":"Active","labels":["linux-owed"]},
  {"n":10,"task":"T10","kind":"Milestone","phase":"Phase 1","workstream":"Server","status":"Merged"},
  {"n":12,"kind":"Task","phase":"Phase 1","workstream":"DevOps","status":"Merged"},
  {"n":82,"kind":"Task","phase":"Phase 2","workstream":"Studio"}
]
FIXTURE
# Feed a GraphQL page to the real board reader, as a runner does.
jq '{data: {organization: {projectV2: {items: {totalCount: length, nodes: map({
  id: (.n | tostring),
  content: {number: .n, repository: {nameWithOwner: "devrandom-labs/bombay"}, title, body, assignees: {nodes: (if .assignee then [{login: .assignee}] else [] end)},
    labels: {nodes: [(.labels // [])[] | {name: .}]}},
  kind: {name: .kind}, phase: {name: .phase}, workstream: {name: .workstream}, status: {name: .status},
  taskId: {text: .task}
})}}}}}' "$work/board.json" > "$work/pages.json"
export PATH="$work/bin:$PATH" BOARD_PAGES="$work/pages.json"

printf '%s\t%s\n' \
  '2025-11-10 10:59' '#4 STEP merged 40 (the run)' \
  '2025-11-10 11:00' 'session on #4' \
  '2025-11-10 11:01' '#4 STEP merged 40' \
  '2025-11-10 12:00' '#5 STEP gate reviewed' \
  '2025-11-10 12:01' 'waited 8 minutes for the merge turn' \
  '2025-11-10 12:05' 'full gate for #5 passed in 4 minutes' \
  '2025-11-10 12:06' 'main advanced during the gate for #5; the gate runs again' \
  '2025-11-10 12:10' 'full gate for #5 failed in 3 minutes' \
  '2025-11-10 13:00' 'full gate for #5 did not end in 30 minutes' \
  '2025-11-10 13:03' '#5 STEP merged 50 (the run)' \
  '2025-11-10 13:04' '#5 STEP merged 50' \
  '2025-11-10 15:01' 'session on #8' > "$work/lane copies/runtime/.cache/run.history"
printf '%s\t%s\n' \
  '2025-11-10 12:01' 'session on #6' \
  '2025-11-10 12:02' '#6 STEP later checks GPU proof' \
  '2025-11-10 12:02' 'set aside #6 until the next Checks run: GPU proof' \
  '2025-11-10 12:03' '#7 STEP blocked missing package' \
  '2025-11-10 15:00' 'parked #7: blocked missing package' > "$work/lane copies/domain/.cache/run.history"
echo 'full gate for #8' > "$work/lane copies/runtime/.cache/run.status"

mkdir -p "$work/elsewhere/lane copies"
(cd "$work" && CDPATH="$work/elsewhere" bash "$measure" 'lane copies' fixture-owner 04) > "$work/out" || fail 'report failed'
expect 'window: 2025-11-10 11:00 to 2025-11-10 15:00 (4 hours)'
expect '  free disk: 15.0 GiB (window low 7.2 GiB, high 14.9 GiB)'
diff -u - <(sed -n '/^Phase 1 task cards Merged:/,/^open cards of fixture-owner with missing board fields:$/p' "$work/out") <<'EXPECTED' || fail 'wrong Phase 1 progress'
Phase 1 task cards Merged: 2 of 5
  DevOps: 1 of 1 Merged, Active 0
  Server: 0 of 2 Merged, Active 2
  Studio: 1 of 2 Merged, Active 1
Phase 1 plan cards (with a Task ID) Merged: 1 of 2
  Server: 0 of 1 Merged
  Studio: 1 of 1 Merged
Phase 1 cards made during the work (no Task ID) Merged: 1 of 3
open cards of fixture-owner with missing board fields:
EXPECTED
expect '  #6 kind=Task phase=null workstream=Server status=Active Missing phase'
expect '  #1 Server Open blocker'
diff -u - <(sed -n '/^cards that block the most open Phase 1 tasks:$/,/^$/p' "$work/out") <<'EXPECTED' || fail 'wrong blockers or empty loop section'
cards that block the most open Phase 1 tasks:
  #1 (Active) blocks 2
  #81 (not on the board) blocks 1
  #82 (no status) blocks 1
open cards in a dependency loop:
  none

EXPECTED
reject 'Deferred candidate'; reject 'Another owner'; reject 'blocks 3'; reject '  #2 ('; reject '  #9 ('; reject '  #70 ('
diff -u - <(sed -n '/^== open pull requests ==$/,/^$/p' "$work/out") <<'EXPECTED' || fail 'wrong open pull requests'
== open pull requests ==
open pull requests: 2 (active: 1, stalled: 1, ignored: 0)
  #61 STALLED [conflict] 20m Conflicting pull request
  #60 active (auto-merge on, 1 pass / 1 pending) 30m Healthy pull request

EXPECTED
expect 'pull requests merged: 1'
expect 'cards closed: 1'
diff -u - <(sed -n '/^== quality reviews ==$/,/^$/p' "$work/out") <<'EXPECTED' || fail 'wrong weekly totals'
== quality reviews ==
ISO week: 2025-46
Steps reviewed: 10
Steps with a High or Medium finding: 3

EXPECTED
expect '  7 schedule completed success 2025-11-10T09:00:00Z abcd1234'
expect 'board eligibility (before run-local parks and deferrals):'
expect "  domain: open 0, ready 0, waiting for Joel's answer 0"
expect '  age: 5h 0m'
expect '  main commits since run: 12'
reject 'WARNING:'
expect 'runtime: session starts 1, merged 1 (by the run 1, without a PR 0), planned 0, gate requests 1, gates 3 = 37 minutes (failed 2), main advanced during a gate 1, merge turn waits 1 = 8 minutes, later/waiting 0, set aside 0, failed/blocked 0, parks 0'
expect '  recorded status: full gate for #8'
expect 'domain: session starts 1, merged 0 (by the run 0, without a PR 0), planned 0, gate requests 0, gates 0 = 0 minutes (failed 0), main advanced during a gate 0, merge turn waits 0 = 0 minutes, later/waiting 1, set aside 1, failed/blocked 1, parks 1'
expect '    2025-11-10 15:00 parked #7: blocked missing package'
expect '  last line: 2025-11-10 15:00 parked #7: blocked missing package'
expect 'nix: no history'
reject 'nix: session starts'
reject '15:01'

lanes() { sed -n '/^== lanes /,/^$/s/^\([^ :]*\): .*/\1/p' "$work/out"; }
diff -u <(printf '%s\n' runtime domain adapters nix) <(lanes) || fail 'wrong default lanes'

: > "$RUN_CALLS"
RUN_TRUNCATE=1 bash "$measure" "$work/lane copies" fixture-owner > "$work/out" || fail 'truncated Checks response was not retried'
[ "$(wc -l < "$RUN_CALLS")" -eq 2 ] || fail 'truncated Checks response: expected one retry'
expect '  7 schedule completed success 2025-11-10T09:00:00Z abcd1234'
jq '.[0].conclusion = "cancelled"' "$SCHEDULED_RUNS" > "$work/cancelled-runs.json"
SCHEDULED_RUNS="$work/cancelled-runs.json" bash "$measure" "$work/lane copies" fixture-owner > "$work/out" || fail 'cancelled Checks response failed'
expect '  WARNING: no completed Checks run of main with a result'
reject '  7 schedule'

jq '.[0].createdAt = "2025-11-09T12:00:00Z"' "$SCHEDULED_RUNS" > "$work/threshold-runs.json"
SCHEDULED_RUNS="$work/threshold-runs.json" bash "$measure" "$work/lane copies" fixture-owner > "$work/out" || fail 'threshold Checks response failed'
expect '  age: 26h 0m'
reject 'WARNING:'

jq '.[0].createdAt = "2025-11-09T11:59:59Z"' "$SCHEDULED_RUNS" > "$work/stale-runs.json"
SCHEDULED_RUNS="$work/stale-runs.json" bash "$measure" "$work/lane copies" fixture-owner > "$work/out" || fail 'stale Checks response failed'
expect '  WARNING: last completed Checks run of main is older than 26 hours'
expect '  main commits since run: 12'

cat > "$work/manual-runs.json" <<'FIXTURE'
[
  {"databaseId":9,"event":"workflow_dispatch","status":"completed","conclusion":"skipped","createdAt":"2025-11-10T13:30:00Z","headSha":"abcd1234abcd"},
  {"databaseId":8,"event":"workflow_dispatch","status":"completed","conclusion":"failure","createdAt":"2025-11-10T12:50:00Z","headSha":"defa5678defa"}
]
FIXTURE
DISPATCHED_RUNS="$work/manual-runs.json" bash "$measure" "$work/lane copies" fixture-owner > "$work/out" || fail 'manual Checks response failed'
expect '  8 workflow_dispatch completed failure 2025-11-10T12:50:00Z defa5678'
expect '  age: 1h 10m'
expect '  main commits since run: 0'
reject '  7 schedule'
reject '  9 workflow_dispatch'

# gh | jq -e exits 4 when gh timed out; that is not a missing login.
COMPARE_TIMEOUT_ONCE=$work/compare-timed-out bash "$measure" "$work/lane copies" fixture-owner > "$work/out" ||
  fail 'a timed-out commit comparison was not retried'
[ -e "$work/compare-timed-out" ] || fail 'the commit comparison did not time out'
expect '  main commits since run: 12'
PR_TIMEOUT_ONCE=$work/merged-timed-out bash "$measure" "$work/lane copies" fixture-owner > "$work/out" ||
  fail 'a timed-out merged pull request list was not retried'
[ -e "$work/merged-timed-out" ] || fail 'the merged pull request list did not time out'
expect 'pull requests merged: 1'
if COMPARE_FAIL=1 bash "$measure" "$work/lane copies" fixture-owner > "$work/out"; then fail 'failed commit comparison returned success'; fi
expect '  7 schedule completed success 2025-11-10T09:00:00Z abcd1234'
expect '  main commits since run: unavailable'
if COMPARE_STATUS=diverged bash "$measure" "$work/lane copies" fixture-owner > "$work/out"; then fail 'diverged commit comparison returned success'; fi
expect '  main commits since run: unavailable'
if DISPATCH_FAIL=1 bash "$measure" "$work/lane copies" fixture-owner > "$work/out"; then fail 'unreadable manual runs returned success'; fi
expect 'Checks runs: unavailable'
reject '  7 schedule'
reject 'WARNING:'

: > "$REVIEW_CALLS"
REVIEW_TRUNCATE=1 bash "$measure" "$work/lane copies" fixture-owner > "$work/out" || fail 'truncated quality review response was not retried'
[ "$(wc -l < "$REVIEW_CALLS")" -eq 2 ] || fail 'truncated quality review response: expected one retry'
expect 'Steps reviewed: 10'
printf '[]\n' > "$work/no-reviews.json"
REVIEWS="$work/no-reviews.json" bash "$measure" "$work/lane copies" fixture-owner > "$work/out" || fail 'empty quality reviews failed'
expect 'No closed quality reviews'
jq '.[1].body = "Steps reviewed: 4"' "$REVIEWS" > "$work/incomplete-review.json"
if REVIEWS="$work/incomplete-review.json" bash "$measure" "$work/lane copies" fixture-owner > "$work/out"; then fail 'incomplete quality review returned success'; fi
expect 'quality reviews: unavailable'
reject 'Steps reviewed:'
HARNESS_LANES='nix fixture runtime' bash "$measure" "$work/lane copies" fixture-owner > "$work/out" || fail 'lane override failed'
diff -u <(printf '%s\n' nix fixture runtime) <(lanes) || fail 'wrong lane override'
expect 'fixture: no history'

# A lead reports `merged #<pr>` and the run records `merged <pr>`: one merge.
mkdir -p "$work/lane copies/signs/.cache"
printf '%s\t%s\n' \
  '2025-11-10 10:59' '#20 STEP merged 200 (the run)' \
  '2025-11-10 11:01' '#20 STEP merged #200' \
  '2025-11-10 12:00' '#21 STEP merged #210' \
  '2025-11-10 12:10' '#22 STEP merged 220 (the run)' \
  '2025-11-10 12:11' '#22 STEP merged #220' \
  '2025-11-10 12:20' '#23 STEP merged #230' \
  '2025-11-10 12:21' '#23 STEP merged 230' > "$work/lane copies/signs/.cache/run.history"
HARNESS_LANES=signs bash "$measure" "$work/lane copies" fixture-owner > "$work/out" || fail 'number sign report failed'
expect 'signs: session starts 0, merged 3 (by the run 1, without a PR 0), planned 0, gate requests 0, gates 0 = 0 minutes (failed 0), main advanced during a gate 0, merge turn waits 0 = 0 minutes, later/waiting 0, set aside 0, failed/blocked 0, parks 0'

printf 'time\tkalloc1024_elements\n2025-11-10 12:00:00\t42\n' > "$HARNESS_STATE/host-series.tsv"
bash "$measure" "$work/lane copies" fixture-owner > "$work/out" || fail 'legacy host samples failed'
expect '  free disk: 15.0 GiB (no disk samples in window)'
DF_FAIL=1 bash "$measure" "$work/lane copies" fixture-owner > "$work/out" || fail 'failed disk probe broke report'
expect '  free disk: unavailable (disk window unavailable)'

measure_dir=$(dirname -- "$measure")
mkdir "$work/architecture"
cp "$measure" "$work/architecture/measure.sh"
cp "$measure_dir/"{board.sh,board.graphql,backlog.jq,open-prs.sh,read-retry.sh} "$work/architecture/"
sed 's/^HARNESS_LANES=.*/HARNESS_LANES="domain fixture nix"/' "$measure_dir/project.env" > "$work/architecture/project.env"
bash "$work/architecture/measure.sh" "$work/lane copies" fixture-owner > "$work/out" || fail 'project lane configuration failed'
diff -u <(printf '%s\n' domain fixture nix) <(lanes) || fail 'wrong project lanes'

# Two rings joined by #15 and a self-loop. The tails, broken rings and
# missing dependency must disappear. These cards are outside Phase 1.
jq -er --arg mode measure --arg lane '' --arg skip '' --arg assignee fixture-owner \
  --arg repository fixture/measure --arg streams runtime=Runtime,Shared -f architecture/backlog.jq > "$work/out" <<'FIXTURE' || fail 'loop report failed'
{"items":[
  {"content":{"repository":"fixture/measure","number":27,"body":"## Dependencies\n/issues/17"}},
  {"content":{"repository":"fixture/measure","number":9,"body":"## Dependencies\n/issues/11\n/issues/90\n/issues/91"}},
  {"content":{"repository":"fixture/measure","number":11,"body":"## Dependencies\n/issues/9\n/issues/15"}},
  {"content":{"repository":"fixture/measure","number":17,"body":"## Dependencies\n/issues/18"}},
  {"content":{"repository":"fixture/measure","number":18,"body":"## Dependencies\n/issues/27"}},
  {"content":{"repository":"fixture/measure","number":15,"body":"## Dependencies\n/issues/17"}},
  {"content":{"repository":"fixture/measure","number":3,"body":"## Dependencies\n/issues/3"}},
  {"content":{"repository":"fixture/measure","number":6,"body":"## Dependencies\n/issues/7"}},
  {"content":{"repository":"fixture/measure","number":7,"body":"## Dependencies\n/issues/9"}},
  {"content":{"repository":"fixture/measure","number":90,"body":"## Dependencies\n/issues/92"}},
  {"content":{"repository":"fixture/measure","number":91}},
  {"content":{"repository":"fixture/measure","number":92}},
  {"content":{"repository":"fixture/measure","number":36,"body":"## Dependencies\n/issues/37"}},
  {"content":{"repository":"fixture/measure","number":37,"body":"## Dependencies\n/issues/36"},"status":"Merged"},
  {"content":{"repository":"fixture/measure","number":46,"body":"## Dependencies\n/issues/47"}},
  {"content":{"repository":"fixture/measure","number":47,"body":"## Dependencies\n/issues/46"},"labels":["linux-owed"]},
  {"content":{"repository":"fixture/measure","number":50,"body":"## Dependencies\n/issues/999\n\n## Notes\n/issues/50"}}
]}
FIXTURE
diff -u - <(sed -n '/^open cards in a dependency loop:$/,$p' "$work/out") <<'EXPECTED' || fail 'wrong cards in dependency loops'
open cards in a dependency loop:
  #3 #9 #11 #15 #17 #18 #27
EXPECTED

# Blockers that no run can select, by the conditions of `backlog`. A card that
# is done or selectable, or that only an unselectable task waits for, must not
# appear.
jq -er --arg mode measure --arg lane '' --arg skip '' --arg assignee fixture-owner \
  --arg repository fixture/measure --arg streams runtime=Runtime,Shared -f architecture/backlog.jq > "$work/out" <<'FIXTURE' || fail 'unselectable blocker report failed'
{"items":[
  {"content":{"repository":"fixture/measure","number":101},"title":"Candidate, no phase","kind":"Task","workstream":"Shared","status":"Candidate","assignees":["fixture-owner"]},
  {"content":{"repository":"fixture/measure","number":102},"title":"Candidate with a phase","kind":"Task","phase":"Phase 1","workstream":"Shared","status":"Candidate","assignees":["fixture-owner"]},
  {"content":{"repository":"fixture/measure","number":103},"title":"Nobody waits","kind":"Task","status":"Candidate","assignees":["fixture-owner"]},
  {"content":{"repository":"fixture/measure","number":104},"title":"No kind","phase":"Phase 1","workstream":"Shared","status":"Active","assignees":["fixture-owner"]},
  {"content":{"repository":"fixture/measure","number":105},"title":"No phase","kind":"Task","workstream":"Shared","status":"Active","assignees":["fixture-owner"]},
  {"content":{"repository":"fixture/measure","number":106},"title":"No workstream, a title that runs past the sixty character limit of a line","kind":"Task","phase":"Phase 1","status":"Active","assignees":["fixture-owner"]},
  {"content":{"repository":"fixture/measure","number":107},"title":"Selectable","kind":"Task","phase":"Phase 1","workstream":"Shared","status":"Active","assignees":["fixture-owner"]},
  {"content":{"repository":"fixture/measure","number":108},"title":"Merged","status":"Merged"},
  {"content":{"repository":"fixture/measure","number":109},"title":"Linux owed","status":"Candidate","labels":["linux-owed"]},
  {"content":{"repository":"fixture/measure","number":110},"title":"Only closed or non-task cards wait","status":"Candidate"},
  {"content":{"repository":"fixture/measure","number":111},"title":"Decision blocker","kind":"Decision","phase":"Phase 1","workstream":"Shared","status":"Active","assignees":["fixture-owner"]},
  {"content":{"repository":"fixture/measure","number":112},"title":"Phase outside the run","kind":"Task","phase":"Phase 4","workstream":"Shared","status":"Active","assignees":["fixture-owner"]},
  {"content":{"repository":"fixture/measure","number":113},"title":"Workstream outside every lane","kind":"Task","phase":"Phase 1","workstream":"Elsewhere","status":"Active","assignees":["fixture-owner"]},
  {"content":{"repository":"fixture/measure","number":114},"title":"Another assignee","kind":"Task","phase":"Phase 1","workstream":"Shared","status":"Active","assignees":["someone"]},
  {"content":{"repository":"fixture/measure","number":115},"title":"Waited for by a Candidate task only","kind":"Task","phase":"Phase 1","workstream":"Shared","status":"Candidate","assignees":["fixture-owner"]},
  {"content":{"repository":"fixture/measure","number":201,"body":"## Dependencies\n/issues/101\n/issues/101\n/issues/102\n/issues/104\n/issues/105\n/issues/106\n/issues/107\n/issues/108\n/issues/109\n/issues/111\n/issues/112\n/issues/113\n/issues/114\n/issues/116\n/issues/999\n\n## Notes\n/issues/103"},"kind":"Task","phase":"Phase 1","workstream":"Shared","status":"Active","assignees":["fixture-owner"]},
  {"content":{"repository":"fixture/measure","number":116},"title":"Unassigned","kind":"Task","phase":"Phase 1","workstream":"Shared","status":"Active"},
  {"content":{"repository":"fixture/measure","number":202,"body":"## Dependencies\n/issues/102\n/issues/115"},"kind":"Task","phase":"Phase 2","workstream":"Shared","status":"Candidate","assignees":["fixture-owner"]},
  {"content":{"repository":"fixture/measure","number":203,"body":"## Dependencies\n/issues/110"},"kind":"Task","status":"Merged"},
  {"content":{"repository":"fixture/measure","number":204,"body":"## Dependencies\n/issues/110"},"kind":"Track","status":"Active"},
  {"content":{"repository":"fixture/measure","number":206,"body":"## Dependencies\n/issues/102"},"kind":"Task","phase":"Phase 1","workstream":"Shared","status":"Active","assignees":["fixture-owner"]},
  {"content":{"repository":"fixture/measure","number":205,"body":"## Dependencies\n/issues/110"},"kind":"Task","phase":"Phase 1","workstream":"Shared","status":"Active","assignees":["someone"]}
]}
FIXTURE
diff -u - <(sed -n '/^cards that open tasks wait for and no run can select:$/,/^cards that block the most/p' "$work/out") <<'EXPECTED' || fail 'wrong unselectable blockers'
cards that open tasks wait for and no run can select:
  #102 kind=Task phase=Phase 1 workstream=Shared status=Candidate assignees=fixture-owner blocks 2 Candidate with a phase
  #101 kind=Task phase=null workstream=Shared status=Candidate assignees=fixture-owner blocks 1 Candidate, no phase
  #104 kind=null phase=Phase 1 workstream=Shared status=Active assignees=fixture-owner blocks 1 No kind
  #105 kind=Task phase=null workstream=Shared status=Active assignees=fixture-owner blocks 1 No phase
  #106 kind=Task phase=Phase 1 workstream=null status=Active assignees=fixture-owner blocks 1 No workstream, a title that runs past the sixty character li
  #111 kind=Decision phase=Phase 1 workstream=Shared status=Active assignees=fixture-owner blocks 1 Decision blocker
  #112 kind=Task phase=Phase 4 workstream=Shared status=Active assignees=fixture-owner blocks 1 Phase outside the run
  #113 kind=Task phase=Phase 1 workstream=Elsewhere status=Active assignees=fixture-owner blocks 1 Workstream outside every lane
  #114 kind=Task phase=Phase 1 workstream=Shared status=Active assignees=someone blocks 1 Another assignee
  #116 kind=Task phase=Phase 1 workstream=Shared status=Active assignees= blocks 1 Unassigned
cards that block the most open Phase 1 tasks:
EXPECTED

jq -er --arg mode measure --arg lane '' --arg skip '' --arg assignee fixture-owner \
  --arg repository fixture/measure --arg streams runtime=Runtime,Shared -f architecture/backlog.jq <<< '{"items":[]}' > "$work/out" || fail 'empty board report failed'
diff -u - <(sed -n '/^cards that open tasks wait for and no run can select:$/,/^cards that block the most/p' "$work/out") <<'EXPECTED' || fail 'wrong empty unselectable section'
cards that open tasks wait for and no run can select:
  none
cards that block the most open Phase 1 tasks:
EXPECTED

status=0
OPEN_FAIL=1 bash "$measure" "$work/lane copies" fixture-owner > "$work/out" || status=$?
[ "$status" = 1 ] || fail "an unreadable open pull request list returned $status"
expect 'open pull requests: unavailable'
expect 'pull requests merged: 1'
expect 'Phase 1 task cards Merged: 2 of 5'
reject '  #61 STALLED [conflict] 20m Conflicting pull request'

printf '%s\t%s\n' \
  '2025-11-10 13:00' 'session on #8' \
  '2025-11-10 13:02' '#8 STEP later 10 shared builder' \
  '2025-11-10 13:02' 'set aside #8 for 10 minutes: shared builder' \
  '2025-11-10 13:10' 'session on #9' \
  '2025-11-10 13:15' '#9 STEP planned' \
  '2025-11-10 14:01' '#10 STEP merged no-PR-qualification-7' \
  '2025-11-10 14:02' '#11 STEP merged no-PR-qualification-7' > "$work/lane copies/nix/.cache/run.history"
if BOARD_FAIL=1 PR_FAIL=1 OPEN_FAIL=1 bash "$measure" "$work/lane copies" fixture-owner > "$work/out"; then fail 'failed read returned success'; fi
expect 'the board could not be read'
reject 'board eligibility (before run-local parks and deferrals):'
expect 'pull requests merged: unavailable'
expect 'open pull requests: unavailable'
expect 'nix: session starts 2, merged 2 (by the run 0, without a PR 2), planned 1, gate requests 0, gates 0 = 0 minutes (failed 0), main advanced during a gate 0, merge turn waits 0 = 0 minutes, later/waiting 1, set aside 1, failed/blocked 0, parks 0'
reject 'Phase 1 task cards Merged'
reject 'pull requests merged: 1'
reject '  #61 STALLED [conflict] 20m Conflicting pull request'

if bash "$measure" "$work/lane copies" fixture-owner 0 > "$work/out" 2>&1; then fail 'invalid hours returned success'; fi
grep -q '^Usage:' "$work/out" || fail 'invalid hours gave no usage'
echo 'measure-test: history window, missing lane, board, plan progress, unselectable blockers, dependency loops, open pull requests, quality reviews, GitHub and input errors pass'
