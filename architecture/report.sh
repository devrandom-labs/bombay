#!/usr/bin/env bash
# Report of one lane: how the run flows and where the design costs.
#
#   bash architecture/report.sh <lane> [days]     7 days by default, today included
#
# Run it in the lane's worktree. It reads the run history, the pull requests
# that merged, the commits on main and the rule scan. It changes nothing.
# A number that it cannot read is shown as "n/a".
#
# REPORT_SINCE, REPORT_HISTORY, REPORT_PRS, REPORT_COMMITS, REPORT_NUMSTAT,
# REPORT_RUNS, REPORT_FD and REPORT_OFFLINE serve the test.
set -uo pipefail

lane=${1:?usage: report.sh <lane> [days]}
days=${2:-7}
here=$(cd -- "$(dirname -- "$0")" && pwd -P)
# shellcheck source=architecture/project.env
. "$here/project.env"
repo=$HARNESS_REPO
main=origin/$HARNESS_MAIN
source_roots=() test_roots=()
# These roots narrow the scans. The graph's lane function checks each path.
case "$lane" in
  runtime)
    roots=(crates examples tests)
    source_roots=(crates/bombay/src crates/bombay-engine/src crates/bombay-macros/src)
    test_roots=(crates/bombay/tests crates/bombay-engine/tests crates/bombay-macros/tests tests)
    ;;
  domain)
    roots=(crates/bombay/src tests .cargo/domain-mutants-baseline.json)
    source_roots=(crates/bombay/src)
    test_roots=(tests)
    ;;
  adapters)
    roots=(crates/bombay examples tests)
    source_roots=(crates/bombay/src)
    test_roots=(crates/bombay/tests tests)
    ;;
  nix)
    roots=(flake.nix flake.lock nix tools justfile .githooks .github .cargo .config ops)
    source_roots=(tools)
    test_roots=(tools)
    ;;
  *) echo "report: unknown lane $lane"; exit 2 ;;
esac
[[ "$days" =~ ^[1-9][0-9]*$ ]] || { echo "report: the days must be a number from 1, not $days"; exit 2; }
since=${REPORT_SINCE:-$(date -d "-$((days - 1)) days" +%Y-%m-%d 2> /dev/null || date -v-"$((days - 1))"d +%Y-%m-%d 2> /dev/null)}
[ -n "$since" ] || { echo "report: no date for the last $days days"; exit 2; }
history=${REPORT_HISTORY:-$PWD/.cache/run.history}
online() { [ -z "${REPORT_OFFLINE:-}" ] && command -v gh > /dev/null; }
# GitHub answers only to the account of the project.
if online; then GH_TOKEN=${GH_TOKEN:-$(gh auth token --user "$HARNESS_ASSIGNEE" 2> /dev/null)} && export GH_TOKEN; fi
row() { printf '  %-44s %s\n' "$1" "$2"; }
# The most pull requests and Checks runs that it reads. A list of that length
# is cut off, and its count gets the words "at least".
most_prs=200 most_runs=300

# A Bombay module in either file layout is one scope. Domain contexts have
# their own scopes. Standalone crates, examples and tools are already split.
scope='include "lanes";
def belongs: lane(ltrimstr("./")) == $lane;
def scope: split("/") as $p
  | if $p[0:3] == ["crates", "bombay", "src"] then
      if ($p | length) > 4 and
         (($p[3] == "domain" and $p[4] != "mod.rs") or
          ($p[3] == "application" and $lane == "adapters"))
      then $p[0:4] + [$p[4] | rtrimstr(".rs")]
      else $p[0:3] + [$p[3] | rtrimstr(".rs")] end
    else $p[0:2] end
  | join("/");
# Rust code outside integration tests and benchmarks makes a scope.
def code: endswith(".rs") and (split("/") | (index("tests") // index("benches")) | not);'
lane_jq() { jq -L "$here/graph" --arg lane "$lane" "$@"; }

echo "Lane $lane since $since"
echo
echo "Flow of the run ($history)"
if [ -f "$history" ]; then
  awk -F'\t' -v since="$since" '
    # The minutes from the start of the day of a history line.
    function minutes(stamp,   part) { split(stamp, part, /[ :]/); return part[2] * 60 + part[3] }
    function inside(stamp) { return substr(stamp, 1, 10) >= since }
    # A start is remembered also from the day before the report, because the
    # line that follows it can lie inside the report.
    $2 ~ /^session on #/ { started = $1; counted = inside($1); if (counted) sessions++; next }
    # A lead that ends at once without a result could not start (a usage limit,
    # a login, the network). The run tries again; that try is no session.
    $2 ~ /^#[0-9]+ STEP failed the lead wrote no result line/ && started != "" {
      gap = minutes($1) - minutes(started)
      if (substr($1, 1, 10) != substr(started, 1, 10)) gap += 1440
      if (gap <= 2) {
        if (counted) sessions--
        if (inside($1)) nostart++
        started = ""; next
      }
    }
    !inside($1) { next }
    $2 ~ /^#[0-9]+ STEP merged/ { merged++ }
    $2 ~ /^#[0-9]+ STEP planned/ { planned++ }
    $2 ~ /^#[0-9]+ STEP (waiting|later|gate)/ { waiting++; reason = $2; sub(/^.* STEP (waiting|later|gate) ?/, "", reason); if ($2 !~ / STEP gate/) sub(/^[0-9]+ /, "", reason); if (reason == "") reason = "full gate"; reasons[reason]++ }
    $2 ~ /^#[0-9]+ STEP failed/ { failed++ }
    $2 ~ /^parked / { parked++ }
    $2 ~ /^stopped: / { stopped++ }
    $2 ~ / STEP reviewed/ { reviews++ }
    END {
      printf "  %-44s %d\n", "sessions", sessions
      printf "  %-44s %d\n", "steps merged", merged
      if (merged > 0) printf "  %-44s %.1f\n", "sessions for each merge (all sessions)", sessions / merged
      else printf "  %-44s %s\n", "sessions for each merge (all sessions)", "n/a"
      printf "  %-44s %d\n", "sessions that only planned", planned
      printf "  %-44s %d\n", "sessions that ended in a wait", waiting
      for (reason in reasons) printf "  %-44s %d\n", "  wait: " substr(reason, 1, 36), reasons[reason]
      printf "  %-44s %d\n", "sessions that failed", failed
      printf "  %-44s %d\n", "starts without a lead (no session)", nostart
      printf "  %-44s %d\n", "cards parked", parked
      printf "  %-44s %d\n", "stops of the run", stopped
      printf "  %-44s %d\n", "weekly design reviews", reviews
    }' "$history"
else
  row "run history" "n/a (no $history here)"
fi

# The merged pull requests of the lane, as a JSON list with number, files and body.
if [ -n "${REPORT_PRS:-}" ]; then prs=$(cat "$REPORT_PRS")
elif online; then
  prs=$(gh pr list -R "$repo" --state merged --search "merged:>=$since" --limit "$most_prs" --json number,files,body 2> /dev/null) || prs=""
else prs=""; fi

echo
echo "How far a change spreads (GitHub counts the days in UTC)"
if [ -n "$prs" ] && summary=$(lane_jq -rs --argjson most "$most_prs" "$scope"'
    if length == 1 and (.[0] | type == "array") then .[0] else error("expected a list of pull requests") end
    | (if length >= $most then " (at least)" else "" end) as $cut
    | [ .[] | {number, body, paths: [.files[].path | select(belongs)]} | select(.paths | length > 0)
      | . + {scopes: (.paths | map(select(code)) | map(scope) | unique)} ] as $steps
    | ($steps | length) as $count
    | ($steps | map(.paths | length) | sort) as $files
    | [ $steps[] | (.body // "" | capture("Review rounds: (?<rounds>[0-9]+)").rounds? // empty) | tonumber ] as $rounds
    | "  \("pull requests merged" | . + (" " * (44 - length))) \($count)\($cut)",
      "  \("files for each pull request (median)" | . + (" " * (44 - length))) \(if $count == 0 then "n/a" elif $count % 2 == 1 then $files[($count / 2 | floor)] else (($files[$count / 2 - 1] + $files[$count / 2]) / 2) end)",
      "  \("pull requests that touch several scopes" | . + (" " * (44 - length))) \($steps | map(select(.scopes | length > 1)) | length)",
      "  \("review rounds for each step (mean)" | . + (" " * (44 - length))) \(if ($rounds | length) > 0 then (($rounds | add) / ($rounds | length) * 10 | round / 10) else "n/a" end) (\($rounds | length) of \($count) recorded)"
  ' <<< "$prs"); then
  printf '%s\n' "$summary"
else
  row "pull requests" "n/a"
fi

# The commit messages and the changed lines on main since the date.
if [ -n "${REPORT_COMMITS:-}" ]; then commits=$(cat "$REPORT_COMMITS")
elif command -v git > /dev/null && git rev-parse "$main" > /dev/null 2>&1; then
  # Each record contains the message followed by NUL-delimited paths. Two
  # NULs separate commits and Git prefixes the first path with a newline.
  commits=$(git log "$main" --since="$since 00:00" --format=format:%B%x00 --name-only --no-renames -z -- "${roots[@]}" \
    | lane_jq -Rrs "$scope"'
      split("\u0000\u0000")[] | split("\u0000")
      | select(any(.[1:][]; ltrimstr("\n") | belongs)) | .[0]') || commits="n/a"
else commits="n/a"; fi
if [ "$commits" = n/a ]; then row "override trailers and reuse notes" "n/a"
else
  for trailer in Step-size Lanes Rules; do
    row "override trailers $trailer" "$(grep -c "^$trailer: " <<< "$commits" || true)"
  done
  row "reuse notes" "$(grep -c '^Reuse: ' <<< "$commits" || true)"
fi

echo
echo "Rules and tests now"
existing_roots() {
  local path
  for path; do
    if [ -e "$path" ]; then printf '%s\n' "$path"; fi
  done
}
mapfile -t scan_paths < <(existing_roots "${source_roots[@]}")
if command -v ast-grep > /dev/null && [ "${#scan_paths[@]}" -gt 0 ]; then
  # The scan returns 1 when it has findings and more when it could not run.
  findings=$(ast-grep scan --config "$here/sgconfig.yml" "${scan_paths[@]}" --json=stream 2> /dev/null) && code=0 || code=$?
  if { [ "$code" -eq 0 ] || { [ "$code" -eq 1 ] && [ -n "$findings" ]; }; } &&
    count=$(lane_jq -s "$scope"'map(select(.file | belongs)) | length' <<< "$findings"); then
    row "rule findings in lane" "$count"
  else row "rule findings in lane" "n/a"; fi
else row "rule findings in lane" "n/a"; fi
# The test functions in files owned by the lane's test suites.
lister=${REPORT_FD:-fd}
count_tests() {
  [ "$#" -gt 0 ] || { echo 0; return; }
  command -v "$lister" > /dev/null || { echo n/a; return; }
  local code
  code=$("$lister" --unrestricted --type f --extension rs -0 . "$@" 2> /dev/null \
    | lane_jq -Rjs "$scope"'split("\u0000")[] | select(length > 0 and belongs) | . + "\u0000"' \
    | xargs -0 cat) || { echo n/a; return; }
  # `#[test]`, `#[tokio::test]` and `#[tokio::test(...)]` at the start of a
  # line, outside a block comment that starts a line.
  awk '
    block { if ($0 ~ /\*\//) block = 0; next }
    /^[[:space:]]*\/\*/ { if ($0 !~ /\*\//) block = 1; next }
    /^[[:space:]]*#\[(tokio::)?test(\]|\()/ { tests++ }
    END { print tests + 0 }' <<< "$code"
}
mapfile -t test_paths < <(existing_roots "${test_roots[@]}")
row "tests in lane test suites" "$(count_tests "${test_paths[@]}")"

echo
echo "Outside the lane"
if online; then
  row "open cards that wait for Joel" "$(gh issue list -R "$repo" --label needs-joel --state open --limit 500 --json number -q length 2> /dev/null || echo n/a)"
else row "open cards that wait for Joel" "n/a"; fi
# The finished Checks runs of main, newest first.
if [ -n "${REPORT_RUNS:-}" ]; then runs=$(cat "$REPORT_RUNS")
elif online; then
  runs=$(gh run list -R "$repo" --workflow checks.yml --branch "$HARNESS_MAIN" --status completed --limit "$most_runs" --json conclusion,event,createdAt 2> /dev/null) || runs=""
else runs=""; fi
if [ -n "$runs" ]; then
  jq -r --arg since "$since" --argjson most "$most_runs" '
      (if length >= $most and .[-1].createdAt[0:10] >= $since then " (at least)" else "" end) as $cut |
      [ .[] | select((.event == "schedule" or .event == "workflow_dispatch") and .conclusion != "cancelled" and .conclusion != "skipped") ] as $runs
      | "  \("Checks runs of main that failed" | . + (" " * (44 - length))) \($runs | map(select(.createdAt[0:10] >= $since and .conclusion != "success")) | length) of \($runs | map(select(.createdAt[0:10] >= $since)) | length)\($cut)",
        "  \("last Checks run of main" | . + (" " * (44 - length))) \($runs[0].conclusion // "n/a")"' <<< "$runs" \
    || row "Checks runs of main" "n/a"
else
  row "Checks runs of main" "n/a"
fi

echo
echo "Code scopes with the most changed Rust lines"
numstat() {
  if [ -n "${REPORT_NUMSTAT:-}" ]; then cat "$REPORT_NUMSTAT"
  elif command -v git > /dev/null && git rev-parse "$main" > /dev/null 2>&1; then
    git log "$main" --since="$since 00:00" --numstat --no-renames -z --format= -- "${roots[@]}"
  else return 1; fi
}
if ranking=$(numstat | lane_jq -Rrs "$scope"'
    [ split("\u0000")[] | select(length > 0) | split("\t")
      | select(.[0] != "-") | (.[2:] | join("\t")) as $path | select($path | code and belongs)
      | {scope: ($path | scope), lines: ((.[0] | tonumber) + (.[1] | tonumber))} ]
    | group_by(.scope) | map({scope: .[0].scope, lines: (map(.lines) | add)})
    | if length == 0 then "  none"
      else (sort_by(-.lines) | .[0:5][] | "  \(.scope | . + (" " * ([44 - length, 1] | max))) \(.lines)") end'); then
  printf '%s\n' "$ranking"
else
  row "changed lines" "n/a"
fi
