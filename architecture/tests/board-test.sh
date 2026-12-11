#!/usr/bin/env bash
# Exercise the board reader itself with paginated GitHub responses.
# Run from the repository root. An optional script path permits guard tests.
set -euo pipefail

board=${1:-$PWD/architecture/board.sh}
fixtures=$PWD/architecture/tests/fixtures/board
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
fail() { echo "board-test: FAILED: $1"; cat "$work/error" 2> /dev/null; exit 1; }

mkdir "$work/bin"
cat > "$work/bin/gh" <<'STUB'
#!/bin/sh
[ "$#" = 9 ] && [ "$1 $2 $3 $4" = 'api graphql --paginate -F' ] \
  && [ "$6 $7 $8 $9" = '-f login=labcast -F number=2' ] || exit 98
case "$5" in query=@*) [ -r "${5#query=@}" ] || exit 98 ;; *) exit 98 ;; esac
printf 'call\n' >> "$BOARD_CALLS"
if [ "${BOARD_TRUNCATE:-0}" = 1 ] && [ "$(wc -l < "$BOARD_CALLS")" -eq 1 ]; then
  printf '{"data":'
  exit 0
fi
if [ -n "${BOARD_FAIL_CALLS:-}" ] && [ "$(wc -l < "$BOARD_CALLS")" -le "$BOARD_FAIL_CALLS" ]; then
  printf '%s\n' "$BOARD_STDERR" >&2
  exit "$BOARD_FAIL_CODE"
fi
cat "$BOARD_PAGES"
exit "$BOARD_CODE"
STUB
printf '#!/bin/sh\nprintf "%%s\\n" "$1" >> "$BOARD_SLEEPS"\n' > "$work/bin/sleep"
chmod +x "$work/bin/"{gh,sleep}
export PATH="$work/bin:$PATH" BOARD_PAGES="$fixtures/pages.json" BOARD_CODE=0
export BOARD_CALLS="$work/calls" BOARD_SLEEPS="$work/sleeps"
export HARNESS_PROJECT_OWNER=labcast HARNESS_PROJECT_NUMBER=2

bash "$board" > "$work/out" 2> "$work/error" || fail 'two pages: reader failed'
jq -S . "$work/out" > "$work/actual"
jq -S . "$fixtures/expected.json" > "$work/expected"
cmp "$work/actual" "$work/expected" || fail 'two pages: document differs'

(cd "$(dirname "$board")" && bash "$(basename "$board")") > "$work/out" 2> "$work/error" || fail 'bare name: reader failed'
jq -S . "$work/out" > "$work/actual"
cmp "$work/actual" "$work/expected" || fail 'bare name: document differs'

: > "$BOARD_CALLS"
BOARD_TRUNCATE=1 bash "$board" > "$work/out" 2> "$work/error" || fail 'truncated page was not retried'
[ "$(wc -l < "$BOARD_CALLS")" -eq 2 ] || fail 'truncated page: expected one retry'
jq -S . "$work/out" > "$work/actual"
cmp "$work/actual" "$work/expected" || fail 'truncated page: document differs after retry'

# A failed gh may still have printed a complete response.
: > "$BOARD_CALLS"
: > "$BOARD_SLEEPS"
if BOARD_CODE=1 bash "$board" > "$work/out" 2> "$work/error"; then fail 'gh failure: reader succeeded'; fi
[ ! -s "$work/out" ] || fail 'gh failure: reader printed a document'
[ "$(wc -l < "$BOARD_CALLS")" -eq 3 ] || fail 'gh failure: expected three attempts'
diff -u <(printf '1\n2\n') "$BOARD_SLEEPS" || fail 'gh failure: unexpected retry backoff'

timeout='Post "https://api.github.com/graphql": dial tcp 140.82.121.5:443: i/o timeout'
# retried <failed calls> <code> <stderr>: gh fails its first calls with this
# status and error, then answers.
retried() {
  : > "$BOARD_CALLS"
  : > "$BOARD_SLEEPS"
  BOARD_FAIL_CALLS=$1 BOARD_FAIL_CODE=$2 BOARD_STDERR=$3 bash "$board" > "$work/out" 2> "$work/error"
}
retried 1 1 "$timeout" || fail 'one timeout: the read failed'
[ "$(wc -l < "$BOARD_CALLS")" -eq 2 ] || fail 'one timeout: expected two attempts'
diff -u <(printf '1\n') "$BOARD_SLEEPS" || fail 'one timeout: unexpected retry backoff'
jq -S . "$work/out" | cmp - "$work/expected" || fail 'one timeout: document differs after retry'
if retried 3 1 "$timeout"; then fail 'lasting timeout: reader succeeded'; fi
[ "$(wc -l < "$BOARD_CALLS")" -eq 3 ] || fail 'lasting timeout: expected three attempts'
[ ! -s "$work/out" ] || fail 'lasting timeout: reader printed a document'
diff -u <(printf '%s\n' "$timeout") "$work/error" || fail 'lasting timeout: the original error is lost'
for login in 4 1; do
  case "$login" in
    4) message='To get started with GitHub CLI, please run:  gh auth login' ;;
    1) message='gh: Bad credentials (HTTP 401)' ;;
  esac
  if retried 3 "$login" "$message"; then fail "$message: reader succeeded"; fi
  [ "$(wc -l < "$BOARD_CALLS")" -eq 1 ] || fail "$message: an authentication failure was retried"
  [ ! -s "$BOARD_SLEEPS" ] || fail "$message: slept before giving up"
  diff -u <(printf '%s\n' "$message") "$work/error" || fail "$message: the original error is lost"
done

# Errors on the last page must reject even a complete item count.
jq -s '.[1].errors = [{message:"unavailable field"}] | .[]' "$fixtures/pages.json" > "$work/errors.json"
if BOARD_PAGES="$work/errors.json" bash "$board" > "$work/out" 2> "$work/error"; then fail 'GraphQL errors: reader succeeded'; fi
[ ! -s "$work/out" ] || fail 'GraphQL errors: reader printed a document'

jq -s '.[1].data.organization.projectV2.items.nodes = [] | .[]' "$fixtures/pages.json" > "$work/short.json"
if BOARD_PAGES="$work/short.json" bash "$board" > "$work/out" 2> "$work/error"; then fail 'item count: reader succeeded'; fi
[ ! -s "$work/out" ] || fail 'item count: reader printed a document'

jq -s '.[1].data.organization.projectV2.items.nodes[0].id = .[0].data.organization.projectV2.items.nodes[0].id | .[]' \
  "$fixtures/pages.json" > "$work/duplicate.json"
if BOARD_PAGES="$work/duplicate.json" bash "$board" > "$work/out" 2> "$work/error"; then fail 'duplicate: reader succeeded'; fi
[ ! -s "$work/out" ] || fail 'duplicate: reader printed a document'
grep -q 'board: duplicate item IDs' "$work/error" || fail 'duplicate: no diagnostic'

# A changed page total must reject even when all items of the first total arrive.
jq -s '.[1].data.organization.projectV2.items.totalCount = 4 | .[]' "$fixtures/pages.json" > "$work/changed.json"
if BOARD_PAGES="$work/changed.json" bash "$board" > "$work/out" 2> "$work/error"; then fail 'page total: reader succeeded'; fi
[ ! -s "$work/out" ] || fail 'page total: reader printed a document'

echo 'board-test: pagination, truncated-page and timeout retry, retry limit, unretried login failures and invalid responses pass'
