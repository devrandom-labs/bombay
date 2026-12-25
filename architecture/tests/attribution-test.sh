#!/usr/bin/env bash
# Self-test of architecture/attribution.sh and the settings that keep Claude
# attribution lines off commits and pull requests (#785). Run from the repository root.
set -euo pipefail

root=$PWD
check=$root/architecture/attribution.sh
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null

fail() { echo "attribution-test: FAILED: $1"; exit 1; }

# text <want exit> <name> <input> [want output]
text() {
  local want=$1 name=$2 input=$3 output=${4-} got=0 printed
  printed=$(printf '%s\n' "$input" | "$BASH" "$check") || got=$?
  [ "$got" -eq "$want" ] || fail "$name: exit $got, wanted $want"
  [ "$printed" = "$output" ] || fail "$name: printed '$printed', wanted '$output'"
}

trailer='Co-Authored-By: Claude Sonnet 5.5 <noreply@anthropic.com>'
generated='🤖 Generated with [Claude Code](https://claude.com/claude-code)'
text 1 'a Claude co-author trailer' $'fix: a\n\n'"$trailer" "$trailer"
text 1 'a lower-case Claude trailer' $'fix: a\n\nco-authored-by: claude opus 5.5 <noreply@anthropic.com>' \
  'co-authored-by: claude opus 5.5 <noreply@anthropic.com>'
text 1 'a trailer that names only the Anthropic address' 'Co-Authored-By: Bot <noreply@anthropic.com>' \
  'Co-Authored-By: Bot <noreply@anthropic.com>'
text 1 'the generated line that Claude Code writes' $'Text.\n\n'"$generated" "$generated"
text 1 'the generated line without its emoji' 'Generated with [Claude Code](https://claude.com/claude-code)' \
  'Generated with [Claude Code](https://claude.com/claude-code)'
text 1 'the generated line in emphasis' "*$generated*" "*$generated*"
text 1 'the generated line in a quote' "> $generated" "> $generated"
text 1 'the generated line without its link' '🤖 Generated with Claude Code' '🤖 Generated with Claude Code'
text 1 'the unlinked generated line in emphasis' '_Generated with Claude Code_' '_Generated with Claude Code_'
text 1 'both lines are printed in order' "$trailer"$'\n'"$generated" "$trailer"$'\n'"$generated"
text 0 'a human co-author' 'Co-Authored-By: Ann Example <ann@example.invalid>'
text 0 'prose that quotes the generated line' '"Generated with Claude Code" line, as quoted here.'
text 0 'prose that names the trailer' 'The gate refuses a Claude Co-Authored-By trailer or a'
text 0 'a sentence that starts with the generated words' 'Generated with Claude Code is how this started.'
text 0 'prose that quotes the linked line inside a sentence' "The footer read $generated until #785."
text 0 'an empty text' ''

got=0
printf '%s\n' "$generated" | env LC_ALL=C "$BASH" "$check" > /dev/null || got=$?
[ "$got" -eq 1 ] || fail "the C locale finds the generated line: exit $got, wanted 1"

# A grep that cannot run is an error, never a clean text.
got=0
printf '%s\n' "$trailer" | PATH=/nonexistent "$BASH" "$check" > /dev/null 2>&1 || got=$?
[ "$got" -eq 127 ] || fail "a missing grep fails closed: exit $got, wanted 127"

got=0
"$BASH" "$check" --other > /dev/null 2>&1 || got=$?
[ "$got" -eq 2 ] || fail "an unknown option is a usage error: exit $got, wanted 2"

mkdir "$work/repo"
cd "$work/repo"
git init --quiet --initial-branch main
git config user.name attribution-test
git config user.email attribution-test@example.invalid
git commit --quiet --allow-empty --message $'base\n\n'"$trailer"
git checkout --quiet -b step
git commit --quiet --allow-empty --message $'claude\n\n'"$trailer"
first=$(git rev-parse --short HEAD)
git commit --quiet --allow-empty --message $'human\n\nCo-Authored-By: Ann Example <ann@example.invalid>'
git commit --quiet --allow-empty --message $'generated\n\n'"$generated"
second=$(git rev-parse --short HEAD)

got=0
printed=$("$BASH" "$check" --commits main..step) || got=$?
[ "$got" -eq 1 ] || fail "attributed commits in the range: exit $got, wanted 1"
[ "$printed" = "$second"$'\n'"$first" ] || fail "attributed commits in the range: printed '$printed', wanted '$second $first'"

got=0
printed=$("$BASH" "$check" --commits step..step) || got=$?
[ "$got" -eq 0 ] && [ -z "$printed" ] || fail "an empty range: exit $got, printed '$printed'"

got=0
"$BASH" "$check" --commits no-such-ref..step > /dev/null 2>&1 || got=$?
[ "$got" -eq 2 ] || fail "an unreadable range fails closed: exit $got, wanted 2"

cd "$root"
for settings in architecture/lead-settings.json architecture/pin-lead-settings.json architecture/owner/settings.json; do
  [ "$(jq -c .attribution "$settings")" = '{"commit":"","pr":"","sessionUrl":false}' ] ||
    fail "$settings turns off every Claude attribution line"
done

echo "attribution-test: trailer and generated lines, prose, fail-closed errors, commit ranges and settings pass"
