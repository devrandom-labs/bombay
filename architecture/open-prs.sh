#!/usr/bin/env bash
# Usage: open-prs.sh [--check]
# Report the open pull requests of HARNESS_REPO, stalled ones first. A pull
# request that is not a draft and whose branch does not match
# OPEN_PR_IGNORE_BRANCH_REGEX (default ^release-plz-) is stalled when it
# conflicts, has a failed check, has no auto-merge, lacks the CI workflow on
# its head past the grace period, is older than OPEN_PR_MAX_MINUTES (default
# 120) or reaches the 100-check cap.
# More than 100 open pull requests make the list incomplete, which counts as
# stalled. With --check, a stalled pull request makes the exit status 1 and
# only the summary and the stalled lines are printed, so that a caller that
# keeps the last lines still sees them. Read-only.
set -uo pipefail
export LC_ALL=C

usage() {
  echo 'Usage: open-prs.sh [--check]' >&2
  exit 2
}
case "$#:${1:-}" in
  0:) check=0 ;;
  1:--check) check=1 ;;
  *) usage ;;
esac
max_minutes=${OPEN_PR_MAX_MINUTES:-120}
ci_grace_minutes=15
if ! [[ $max_minutes =~ ^[1-9][0-9]*$ ]]; then
  echo 'open-prs: OPEN_PR_MAX_MINUTES must be a positive integer' >&2
  exit 2
fi
ignore_re=${OPEN_PR_IGNORE_BRANCH_REGEX-^release-plz-}
if [ -n "$ignore_re" ] && ! jq -n --arg re "$ignore_re" '"" | test($re)' > /dev/null 2>&1; then
  echo 'open-prs: invalid OPEN_PR_IGNORE_BRANCH_REGEX' >&2
  exit 2
fi

here=$(cd -- "$(dirname -- "$0")" > /dev/null && pwd) || exit 1
# shellcheck source=architecture/project.env
if [ -f "$here/project.env" ]; then . "$here/project.env"; fi
repo=${HARNESS_REPO:-}
if [ -z "$repo" ]; then
  echo 'open-prs: HARNESS_REPO is not set' >&2
  exit 2
fi

# shellcheck source=architecture/read-retry.sh
. "$here/read-retry.sh" || exit 1
now=$(date +%s) || exit 1
# Read only the last commit so long PRs still give us the head and its checks.
# shellcheck disable=SC2016  # GraphQL variables are supplied by gh.
if ! prs=$(read_retry gh api graphql -f owner="${repo%/*}" -f name="${repo#*/}" -f query='
  query($owner: String!, $name: String!) {
    repository(owner: $owner, name: $name) {
      pullRequests(states: OPEN, first: 100, orderBy: {field: CREATED_AT, direction: DESC}) {
        totalCount
        nodes {
          number title headRefName headRefOid isDraft createdAt mergeable mergeStateStatus
          headRepository { nameWithOwner }
          autoMergeRequest { mergeMethod }
          commits(last: 1) { nodes { commit {
            oid
            statusCheckRollup { contexts(first: 100) { nodes {
              ... on StatusContext { context state }
              ... on CheckRun { name status conclusion checkSuite { workflowRun { file { path } } } }
            } } }
          } } }
        }
      }
    }
  }' --jq '.data.repository.pullRequests'); then
  echo 'open-prs: the open pull requests could not be read' >&2
  exit 1
fi

# Consult branch activity only for heads whose rollup could be missing CI.
# A push of an older commit still gets the full grace period.
if ! ci_reasons=$(jq -er --argjson now "$now" --argjson ci_grace "$ci_grace_minutes" --arg ignore_re "$ignore_re" '
  .nodes | arrays | map(
    select(.isDraft == false and .autoMergeRequest != null and .headRepository != null and .headRefOid != null)
    | select($ignore_re == "" or (.headRefName | test($ignore_re) | not))
    | select($now - (.createdAt | fromdateiso8601) > $ci_grace * 60)
    | .commits.nodes[0].commit as $head
    | ($head.statusCheckRollup.contexts.nodes // []) as $checks
    | select($head.oid == .headRefOid and ($checks | length) < 100)
    | select(any($checks[]; .checkSuite.workflowRun.file.path == ".github/workflows/checks.yml") | not)
    | [.number, .headRepository.nameWithOwner, .headRefName, .headRefOid] | @tsv
  ) | join("\n")' <<< "$prs" | while IFS=$'\t' read -r number head_repo branch oid; do
    [ -n "$number" ] || continue
    if ! activity=$(read_retry gh api --method GET "repos/$head_repo/activity" \
         -f ref="refs/heads/$branch" -f direction=desc -F per_page=1) ||
       ! reason=$(jq -rs --arg oid "$oid" --argjson now "$now" --argjson ci_grace "$ci_grace_minutes" '
         if length == 1 and (.[0] | type) == "array" then .[0][0]
         else error("expected one branch activity list") end
         | select(.after == $oid)
         | select($now - (.timestamp | fromdateiso8601) > $ci_grace * 60)
         | "no CI run at head \($oid[0:8])"' <<< "$activity"); then
      reason="could not verify CI at head ${oid:0:8}"
    fi
    [ -n "$reason" ] || continue
    jq -nc --arg key "$number" --arg value "$reason" '$ARGS.named' || exit 1
  done | jq -sc from_entries); then
  echo 'open-prs: CI activity could not be classified' >&2
  exit 1
fi

# One row per pull request: its group (0 stalled, 1 active, 2 ignored) and its line.
if ! rows=$(jq -e --argjson now "$now" --argjson max_min "$max_minutes" \
    --argjson ci_reasons "$ci_reasons" --arg ignore_re "$ignore_re" '
  def oneline: tostring | gsub("[\\r\\n\\t]+"; " ");
  .nodes | arrays | map(
    ([0, ($now - (.createdAt | fromdateiso8601))] | max) as $elapsed
    | (($elapsed + 59) / 60 | floor) as $age
    | ((.title // "" | oneline)[0:80]) as $title
    | (if .isDraft == true then "draft"
       elif $ignore_re != "" and (.headRefName | test($ignore_re)) then "release"
       else null end) as $ignored
    | if $ignored != null then
        {group: 2, number, line: "#\(.number) [ignored:\($ignored)] \($age)m \($title)"}
      else
        .commits.nodes[0].commit as $head
        | ($head.statusCheckRollup.contexts.nodes // []) as $checks
        | [$checks[] | select(((.conclusion // "") | IN("FAILURE", "CANCELLED", "TIMED_OUT", "ACTION_REQUIRED", "STARTUP_FAILURE"))
            or ((.state // "") | IN("FAILURE", "ERROR"))) | ((.name // .context // "unknown") | oneline)[0:60]] as $failed
        | [$checks[] | select((has("status") and .status != "COMPLETED") or ((.state // "") | IN("PENDING", "EXPECTED"))
            or ((.conclusion // "") == "STALE"))] as $pending
        | [$checks[] | select(((.conclusion // "") | IN("SUCCESS", "NEUTRAL", "SKIPPED")) or ((.state // "") == "SUCCESS"))] as $passed
        | [ (if .mergeable == "CONFLICTING" or .mergeStateStatus == "DIRTY" then "conflict" else empty end),
            (if ($failed | length) > 0 then "failed checks (\($failed[0:3] | join(", ")))" else empty end),
            (if .autoMergeRequest == null then "auto-merge off" else empty end),
            ($ci_reasons[.number | tostring] // empty),
            (if $elapsed > $max_min * 60 then "age \($age)m > \($max_min)m" else empty end),
            (if ($checks | length) >= 100 then "checks truncated at 100" else empty end) ] as $reasons
        | if ($reasons | length) > 0 then
            {group: 0, number, line: "#\(.number) STALLED [\($reasons | join("; "))] \($age)m \($title)"}
          else
            {group: 1, number,
             line: "#\(.number) active (auto-merge on, \($passed | length) pass / \($pending | length) pending) \($age)m \($title)"}
          end
      end)
  | sort_by(.group, .number)' <<< "$prs"); then
  echo 'open-prs: the open pull requests could not be classified' >&2
  exit 1
fi

truncated=$(jq '.totalCount > 100' <<< "$prs") || exit 1
if ! jq -er --argjson check "$check" --argjson truncated "$truncated" '
  (map(select(.group == 0)) | length) as $stalled
  | if $truncated then "open pull requests: at least 100 (list truncated at 100; cannot verify all open PRs)"
    elif length == 0 then "open pull requests: 0"
    else "open pull requests: \(length) (active: \(map(select(.group == 1)) | length), stalled: \($stalled), ignored: \(map(select(.group == 2)) | length))"
    end,
    (if $check == 1 and ($truncated or $stalled > 0) then map(select(.group == 0)) else . end | .[] | "  \(.line)"),
    (if $truncated then "  STALLED [open PR list truncated above 100]" else empty end)' <<< "$rows"; then
  echo 'open-prs: the report could not be written' >&2
  exit 1
fi
if [ "$check" = 1 ] && { [ "$truncated" = true ] || ! jq -e 'all(.[]; .group != 0)' <<< "$rows" > /dev/null; }; then
  exit 1
fi
exit 0
