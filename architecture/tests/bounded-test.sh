#!/usr/bin/env bash
set -euo pipefail
# shellcheck source=architecture/tests/bounded.sh
. "$(dirname -- "$0")/bounded.sh"

dir=$(mktemp -d)
trap 'rm -rf -- "$dir"' EXIT
cat > "$dir/suite.sh" <<'SUITE'
#!/usr/bin/env bash
set -euo pipefail
. "$BOUNDED_LIB"
bounded_track
# First case ends at once.
true
# Second case holds
# for ever.
exec sleep 30
SUITE
cat > "$dir/quick.sh" <<'SUITE'
#!/usr/bin/env bash
exit 3
SUITE

BOUNDED_LIB=$(dirname -- "$0")/bounded.sh
export BOUNDED_LIB
code=0
bounded_run 2 "$BASH" "$dir/suite.sh" > "$dir/out" 2> "$dir/err" || code=$?
[ "$code" = 124 ]
[ "$(cat "$dir/err")" = 'suite.sh: ended by its 2 s limit at line 9: Second case holds for ever.' ]

code=0
bounded_run 5 "$BASH" "$dir/quick.sh" > "$dir/out" 2> "$dir/err" || code=$?
[ "$code" = 3 ]
[ ! -s "$dir/err" ]
# The real suite, ended by a short limit, names a case too: it tracks its lines.
code=0
OWNER_SESSION_TEST_LIMIT=3 "$BASH" "$(dirname -- "$0")/owner-session-test.sh" > "$dir/out" 2> "$dir/err" || code=$?
[ "$code" = 124 ]
grep -Eq '^owner-session-test.sh: ended by its 3 s limit at line [0-9]+: .+$' "$dir/err"

echo 'bounded-test: a run ended by its limit names the case it was in, a run that ends first keeps its code'
