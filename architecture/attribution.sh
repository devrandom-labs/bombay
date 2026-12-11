#!/usr/bin/env bash
# Finds Claude attribution lines (#785): a Co-Authored-By trailer that names
# Claude or Anthropic, or a whole line "Generated with Claude Code", linked or
# not, with or without its robot emoji, Markdown emphasis, quote or bullet.
# Prose that quotes those words inside a sentence is not such a line.
#
#   attribution.sh                    reads a text on stdin and prints its attribution lines
#   attribution.sh --commits <range>  prints the short hash of each commit in the range whose
#                                     message carries one
#
# Exit 0: none. Exit 1: at least one. Any other exit: the check could not run.
set -euo pipefail

pattern='^[[:space:]]*co-authored-by:.*(claude|anthropic)'
pattern+='|^[[:space:]]*([*_>-][[:space:]]*)*(🤖[[:space:]]*)?generated with (\[claude code\]\(|claude code[[:space:]*_]*$)'

# grep exits 1 for no match; every other status is an error that must not read as clean.
lines() {
  local status=0
  grep -iE "$pattern" || status=$?
  case "$status" in
    0) return 1 ;;
    1) return 0 ;;
    *) return "$status" ;;
  esac
}

if [ "$#" -eq 0 ]; then
  lines
  exit
fi
if [ "$#" -ne 2 ] || [ "$1" != --commits ]; then
  echo 'usage: attribution.sh [--commits <range>]' >&2
  exit 2
fi
commits=$(git rev-list "$2") || exit 2
found=0
for commit in $commits; do
  message=$(git show -s --format=%B "$commit") || exit 2
  status=0
  lines <<< "$message" > /dev/null || status=$?
  case "$status" in
    0) ;;
    1) found=1; git rev-parse --short "$commit" || exit 2 ;;
    *) exit "$status" ;;
  esac
done
exit "$found"
