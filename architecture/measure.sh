#!/usr/bin/env bash
# Usage: bash architecture/measure.sh <worktree parent> <card assignee> [hours]
# The parent contains the worktrees for HARNESS_LANES in project.env.
# The assignee filters missing board fields.
# GH_TOKEN is the token for a GitHub account with access to the project board
# and repository. When unset, gh uses its active login.
# This read-only report covers the last four hours by default.
set -uo pipefail
export LC_ALL=C
unset CDPATH

worktrees=${1:-}
assignee=${2:-}
hours=${3:-4}
if [ "$#" -lt 2 ] || [ "$#" -gt 3 ] || [ ! -d "$worktrees" ] || [ -z "$assignee" ] ||
    ! [[ "$hours" =~ ^0*[1-9][0-9]{0,5}$ ]]; then
  echo 'Usage: bash architecture/measure.sh <worktree parent directory> <card assignee> [positive hours]' >&2
  exit 2
fi
hours=$((10#$hours))

here=$(cd -- "$(dirname -- "$0")" > /dev/null && pwd) || exit 1
worktrees=$(cd -- "$worktrees" > /dev/null && pwd) || exit 1
# shellcheck source=architecture/project.env
if [ -f "$here/project.env" ]; then . "$here/project.env"; fi
# shellcheck source=architecture/read-retry.sh
. "$here/read-retry.sh"
repo=${HARNESS_REPO:?measure: set HARNESS_REPO in architecture/project.env}
main=${HARNESS_MAIN:-main}
format_time() { # epoch, format, optional -u
  local epoch=$1 format=$2
  shift 2
  date "$@" -d "@$epoch" "$format" 2> /dev/null || date "$@" -r "$epoch" "$format"
}
now_epoch=$(date +%s) || exit 1
since_epoch=$((now_epoch - hours * 3600))
now=$(format_time "$now_epoch" '+%Y-%m-%d %H:%M') || exit 1
since=$(format_time "$since_epoch" '+%Y-%m-%d %H:%M') || exit 1
since_utc=$(format_time "$since_epoch" '+%Y-%m-%dT%H:%M:%SZ' -u) || exit 1
now_utc=$(format_time "$now_epoch" '+%Y-%m-%dT%H:%M:%SZ' -u) || exit 1
window_utc=$since_utc..$now_utc
printf 'window: %s to %s (%s hours)\n' "$since" "$now" "$hours"

result=0
echo
echo '== board =='
read -ra lanes <<< "$HARNESS_LANES"
if board=$(bash "$here/board.sh") &&
    jq -er --arg mode measure --arg lane '' --arg skip '' \
      --arg assignee "$assignee" --arg repository "$repo" --arg streams "${HARNESS_LANE_STREAMS:-}" -f "$here/backlog.jq" <<< "$board"; then
  echo
  echo 'board eligibility (before run-local parks and deferrals):'
  for lane in "${lanes[@]}"; do
    if counts=$(jq -er --arg mode report --arg lane "$lane" --arg skip '' \
        --arg assignee "$assignee" --arg repository "$repo" --arg streams "${HARNESS_LANE_STREAMS:-}" -f "$here/backlog.jq" <<< "$board" | sed -n '1p'); then
      printf '  %s: %s\n' "$lane" "$counts"
    else
      printf '  %s: eligibility unavailable\n' "$lane"
      result=1
    fi
  done
else
  echo 'the board could not be read'
  result=1
fi

github_list() {
  local label=$1 items
  shift
  if ! { items=$(read_retry gh "$@") && jq -er --arg label "$label" 'arrays |
      "\($label): \(if length == 100 then "at least " else "" end)\(length)",
      (.[] | "  #\(.number) \(.title[0:90])")' <<< "$items"; }; then
    printf '%s: unavailable\n' "$label"
    result=1
  fi
}
echo
echo '== open pull requests =='
if ! bash "$here/open-prs.sh"; then
  echo 'open pull requests: unavailable'
  result=1
fi
echo
echo '== closed and merged in the window =='
github_list 'pull requests merged' pr list -R "$repo" --state merged \
  --search "merged:$window_utc" --limit 100 --json number,title
github_list 'cards closed' issue list -R "$repo" --state closed \
  --search "closed:$window_utc" --limit 100 --json number,title

# shellcheck disable=SC2329 # Called through read_retry.
read_github_array() {
  gh "$@" | jq -ecs '
    if length == 1 and (.[0] | type) == "array" then .[0]
    else error("expected one GitHub JSON array") end'
}

echo
echo '== quality reviews =='
if ! { reviews=$(read_retry read_github_array issue list -R "$repo" --state closed \
    --search 'in:title "Quality review" sort:created-desc' --limit 100 --json number,title,body) &&
  jq -er '
    def count($label):
      [scan("(?m)^" + $label + " ([0-9]+)\\r?$") | .[0] | tonumber]
      | if length == 1 then .[0] else error("expected one " + $label + " count") end;
    [ .[] | . + (.title | capture("^Quality review [^ ]+ (?<week>[0-9]{4}-(0[1-9]|[1-4][0-9]|5[0-3]))$")) ]
    | group_by(.week) | last // []
    | if length == 0 then "No closed quality reviews"
      else .[0].week as $week
      | map(.number as $issue | .body | try (split("\n") | .[0:2] | join("\n") | {
          reviewed: count("Steps reviewed:"), findings: count("Steps with a High or Medium finding:")
        }) catch error("quality review #\($issue): \(.)"))
      | "ISO week: \($week)", "Steps reviewed: \(map(.reviewed) | add)",
        "Steps with a High or Medium finding: \(map(.findings) | add)"
      end' <<< "$reviews"; }; then
  echo 'quality reviews: unavailable'
  result=1
fi
read_checks() {
  read_retry read_github_array run list -R "$repo" --workflow checks.yml --branch "$main" \
    --event "$1" --status completed --limit 100 --json databaseId,event,status,conclusion,createdAt,headSha
}

# shellcheck disable=SC2329 # Called through read_retry.
read_commits_since() {
  gh api "repos/$repo/compare/$1...$main?per_page=1" | jq -er '
    select(.status == "ahead" or .status == "identical") | .ahead_by | numbers'
}

report_checks() {
  local scheduled dispatched latest id event status conclusion time head age ahead
  # Use the same triggers and conclusions as checks_run in run.sh. Separate queries
  # keep historical push runs from crowding out the full runs.
  if ! scheduled=$(read_checks schedule) || ! dispatched=$(read_checks workflow_dispatch) ||
    ! latest=$(jq -sr --argjson now "$now_epoch" '
      add | map(select(.conclusion != "cancelled" and .conclusion != "skipped"))
      | max_by(.createdAt) // empty
      | [.databaseId, .event, .status, .conclusion, .createdAt, .headSha,
         ([0, ($now - (.createdAt | fromdateiso8601))] | max)] | @tsv
    ' <<< "$scheduled"$'\n'"$dispatched"); then
    echo 'Checks runs: unavailable'
    return 1
  fi
  if [ -z "$latest" ]; then
    printf '  WARNING: no completed Checks run of %s with a result\n' "$main"
    return 0
  fi
  IFS=$'\t' read -r id event status conclusion time head age <<< "$latest"
  printf '  %s %s %s %s %s %.8s\n' "$id" "$event" "$status" "$conclusion" "$time" "$head"
  printf '  age: %dh %dm\n' "$((age / 3600))" "$((age / 60 % 60))"
  if [ "$age" -gt "$((26 * 3600))" ]; then
    printf '  WARNING: last completed Checks run of %s is older than 26 hours\n' "$main"
  fi
  if ahead=$(read_retry read_commits_since "$head"); then
    printf '  %s commits since run: %s\n' "$main" "$ahead"
  else
    printf '  %s commits since run: unavailable\n' "$main"
    return 1
  fi
}

echo
printf '== Latest completed Checks run of %s ==\n' "$main"
report_checks || result=1

history() {
  local lane=$1 cache=$worktrees/$1/.cache summary status
  if [ ! -f "$cache/run.history" ]; then
    printf '%s: no history\n' "$lane"
    return
  fi
  if summary=$(awk -F '\t' -v since="$since" -v now="$now" -v lane="$lane" '
    { in_window = ($1 >= since && $1 <= now); event = $2 }
    # The lead can later confirm a merge already logged by the run.
    event ~ /^#[0-9]+ STEP merged (#?[0-9]+|no-PR-[^ ]+)( |$)/ {
      split(event, words, " ")
      # A lead writes the pull request with a number sign, the run without it.
      sub(/^#/, "", words[4])
      has_pr = (words[4] ~ /^[0-9]+$/)
      # One Checks result can qualify several cards without a merge.
      key = (has_pr ? words[4] : words[1] " " words[4])
      if (!seen[key]++ && in_window) {
        merged++
        if (!has_pr) without_pr++
        if (event ~ / \(the run\)$/) by_run++
      }
    }
    !in_window { next }
    event ~ /^session on / { sessions++ }
    event ~ /^#[0-9]+ STEP planned( |$)/ { planned++ }
    event ~ /^#[0-9]+ STEP gate( |$)/ { requests++ }
    event ~ /^full gate for #[0-9]+ (passed in|failed in|did not end in) [0-9]+ minutes$/ {
      gates++
      count = split(event, words, " ")
      gate_minutes += words[count - 1]
      if (event !~ / passed in /) failed++
    }
    event ~ /^main advanced during the gate for #[0-9]+;/ { advanced++ }
    event ~ /^waited [0-9]+ minutes for the merge turn$/ {
      split(event, words, " ")
      turns++
      turn_minutes += words[2]
    }
    event ~ /^#[0-9]+ STEP (later|waiting)( |$)/ { waits++ }
    event ~ /^set aside #[0-9]+ / { aside++ }
    event ~ /^#[0-9]+ STEP (failed|blocked)( |$)/ { stopped++ }
    event ~ /^parked #[0-9]+:/ { parks++; parked = parked "\n    " $1 " " substr(event, 1, 110) }
    { last = $1 " " substr(event, 1, 110) }
    END {
      printf "%s: session starts %d, merged %d (by the run %d, without a PR %d), planned %d, gate requests %d, gates %d = %d minutes (failed %d), main advanced during a gate %d, merge turn waits %d = %d minutes, later/waiting %d, set aside %d, failed/blocked %d, parks %d\n",
        lane, sessions, merged, by_run, without_pr, planned, requests, gates, gate_minutes, failed, advanced, turns, turn_minutes, waits, aside, stopped, parks
      if (parked != "") printf "  parked:%s\n", parked
      if (last != "") printf "  last line: %s\n", last
    }' "$cache/run.history"); then
    printf '%s\n' "$summary"
  else
    printf '%s: history unavailable\n' "$lane"
    result=1
  fi
  if status=$(head -n 1 "$cache/run.status" 2> /dev/null) && [ -n "$status" ]; then
    printf '  recorded status: %.110s\n' "$status"
  fi
}
echo
echo '== lanes (from run.history) =='
for lane in "${lanes[@]}"; do history "$lane"; done

echo
echo '== host =='
disk_range() {
  local state=${HARNESS_STATE:-} architecture=$here
  if [ -z "$state" ]; then
    # shellcheck source=architecture/owner/where.sh
    state=$( . "$here/owner/where.sh" && printf '%s' "$harness_state" ) || return
  fi
  [ -r "$state/host-series.tsv" ] || return 0
  awk -F '\t' -v lower="$since_utc" -v upper="$now_utc" -v device="$disk_device" '
    NR == 1 {
      for (i = 1; i <= NF; i++) {
        if ($i == "free_disk_G") disk = i
        if ($i == "disk_device") filesystem = i
      }
      next
    }
    disk && filesystem && $filesystem == device && $1 >= lower && $1 <= upper &&
      $disk ~ /^[0-9]+(\.[0-9]+)?$/ {
      free = $disk + 0
      if (!count || free < low) low = free
      if (!count || free > high) high = free
      count++
    }
    END { if (count) printf "window low %.1f GiB, high %.1f GiB", low, high }
  ' "$state/host-series.tsv"
}
platform=$(uname -s)
disk_command='df'
if [ "$platform" = Darwin ]; then disk_command=/bin/df; fi
current=$("$disk_command" -Pk "$worktrees" |
  awk 'NR == 2 && $4 ~ /^[0-9]+$/ { printf "%s %.1f GiB", $1, $4 / 1048576 }') || current=
read -r disk_device live_disk <<< "$current"
if [ -n "$disk_device" ]; then
  range=$(disk_range 2>/dev/null) || range=
  printf '  free disk: %s (%s)\n' "$live_disk" "${range:-no disk samples in window}"
else
  echo '  free disk: unavailable (disk window unavailable)'
fi
case "$platform" in
  Darwin)
    vm_stat | awk -F ': *' '
      NR == 1 { split($0, header, " "); page = header[8] }
      /Pages wired down|Pages free|Pages occupied by compressor/ {
        printf "  %-30s %.1f GiB\n", $1, $2 * page / 1073741824
      }' || echo '  memory: unavailable'
    sysctl vm.swapusage kern.memorystatus_vm_pressure_level || true
    zprint 2> /dev/null | awk '$1 == "data.kalloc.1024" {
      printf "  kernel zone data.kalloc.1024: %.2f GiB\n", $7 * 1024 / 1073741824
    }' || true
    ;;
  Linux)
    awk '/^MemAvailable:/ { printf "  available memory: %.1f GiB\n", $2 / 1048576 }
         /^SwapTotal:/ { swap = $2 }
         /^SwapFree:/ { printf "  swap used: %.1f GiB of %.1f GiB\n", (swap - $2) / 1048576, swap / 1048576 }' \
      /proc/meminfo 2> /dev/null || echo '  memory: unavailable'
    ;;
  *) echo '  memory: unavailable' ;;
esac
uptime || true
exit "$result"
