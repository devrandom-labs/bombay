#!/usr/bin/env bash
# Set the board Status to Merged on each closed card that a merged pull request
# closed as completed. List each other closed card that is not Merged, unchanged.
# Usage: set-merged.sh [--dry-run]
# To reverse, set the old value with status.sh; clear one that was unset with
# gh project item-edit --clear.
set -euo pipefail
# shellcheck source=architecture/cards/common.sh
. "$(dirname -- "$0")/common.sh"
# shellcheck source=architecture/read-retry.sh
. "$architecture/read-retry.sh"
set -- "${args[@]+"${args[@]}"}"

[ "$#" = 0 ] || usage ''

# The last close event names what closed the card: a merged pull request, or
# the merge commit of one. A pull request that only mentions or links the card
# does not count, nor does a commit that is not the merge commit of a merged one.
# shellcheck disable=SC2016 # The filter is jq; the shell expands nothing in it.
cards=$(read_retry read_board '
  select(.content.state == "CLOSED" and .status.name != "Merged")
  | (.content.timelineItems.nodes[0].closer // {}) as $closer
  | ($closer.merged == true
     or ($closer.oid != null
         and any($closer.associatedPullRequests.nodes[]?; .merged == true and .mergeCommit.oid == $closer.oid))) as $merged
  | [.content.number, ($merged and .content.stateReason == "COMPLETED"), .status.name // "unset",
     .content.stateReason // "unknown", (if $merged then "merged" else "no merged" end), .content.title]
  | map(tostring) | join("\t")
') || exit 1

while IFS=$'\t' read -r number done_by_merge status reason closer title && [ -n "$number" ]; do
  if [ "$done_by_merge" = true ]; then
    change_field Status "$number" Merged
  else
    printf '#%s NOT CHANGED: Status %s, closed as %s, %s pull request: %s\n' \
      "$number" "$status" "$reason" "$closer" "$title"
  fi
done <<< "$cards"
