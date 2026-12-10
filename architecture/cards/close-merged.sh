#!/usr/bin/env bash
# List open Merged issues with no unchecked boxes, or close them with one comment each.
# Usage: close-merged.sh [close] [--dry-run]
# To reverse a close, run gh issue reopen for the issue and delete the comment.
set -euo pipefail
# shellcheck source=architecture/cards/common.sh
. "$(dirname -- "$0")/common.sh"
# shellcheck source=architecture/read-retry.sh
. "$architecture/read-retry.sh"
set -- "${args[@]+"${args[@]}"}"

case "$#:${1:-}" in
  0:|1:close) ;;
  *) usage '[close]' ;;
esac

# shellcheck disable=SC2016 # The filter is jq; the shell expands nothing in it.
candidates=$(read_retry read_board '
  select(.status.name == "Merged" and .content.state == "OPEN")
  | ((.content.body // "") | [scan("(?m)^[ \t]*(?:>[ \t]*)*(?:[-*+]|[0-9]{1,9}[.)])[ \t]+\\[[ \t]\\]")] | length) as $open
  | "\(.content.number)\t\($open)\t\(.content.title)"
') || exit 1

while IFS=$'\t' read -r number open title && [ -n "$number" ]; do
  if [ "$open" != 0 ]; then
    printf '#%s KEPT OPEN: Status Merged with %s open boxes: %s\n' "$number" "$open" "$title"
    continue
  fi
  comment='Closed by the harness owner: the board Status is Merged and every step and box is ticked. The graphs of the project count closed issues. Reopen the issue if a step is missing.'
  if "$dry_run"; then
    printf '#%s would close: %s\n' "$number" "$title"
    plan issue close "$number" -R "$HARNESS_REPO" --reason completed --comment "$comment"
  elif [ "$#" = 1 ]; then
    write_quietly issue close "$number" -R "$HARNESS_REPO" --reason completed --comment "$comment"
    printf '#%s closed: %s\n' "$number" "$title"
  else
    printf '#%s would close: %s\n' "$number" "$title"
  fi
done <<< "$candidates"
