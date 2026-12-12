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
grep -Fq 'bounded: active processes at limit (root ' "$dir/out"
grep -Eq 'sleep 30|\[sleep\]' "$dir/out"

# Linux /proc snapshot parsing works even with spaces/parens in comm, wchan
# without trailing newline (as Linux proc_pid_wchan emits), and filters to the
# root process tree.
mkdir -p "$dir/proc/100" "$dir/proc/101" "$dir/proc/200"
printf '100 (suite) S 1 100 100 0\n' > "$dir/proc/100/stat"
printf 'do_wait' > "$dir/proc/100/wchan"
printf 'bash\0suite.sh\0' > "$dir/proc/100/cmdline"
printf '101 (child (1)) Z 100 101 100 0\n' > "$dir/proc/101/stat"
printf '0' > "$dir/proc/101/wchan"
: > "$dir/proc/101/cmdline"
printf '200 (unrelated) S 1 200 200 0\n' > "$dir/proc/200/stat"
printf 'unrelated\0' > "$dir/proc/200/cmdline"
BOUNDED_PROC="$dir/proc" bounded_snapshot 100 "$dir/snap"
grep -Fxq '  pid=100 ppid=1 pgid=100 state=S wchan=do_wait cmd=bash suite.sh' "$dir/snap"
grep -Fxq '  pid=101 ppid=100 pgid=101 state=Z wchan=0 cmd=[child (1)]' "$dir/snap"
if grep -Fq 'pid=200' "$dir/snap"; then exit 1; fi

code=0
bounded_run 5 "$BASH" "$dir/quick.sh" > "$dir/out" 2> "$dir/err" || code=$?
[ "$code" = 3 ]
[ ! -s "$dir/err" ]
[ ! -s "$dir/out" ]
# The real suite, ended by a short limit, names a case too: it tracks its lines.
code=0
OWNER_SESSION_TEST_LIMIT=3 "$BASH" "$(dirname -- "$0")/owner-session-test.sh" > "$dir/out" 2> "$dir/err" || code=$?
[ "$code" = 124 ]
grep -Eq '^owner-session-test.sh: ended by its 3 s limit at line [0-9]+: .+$' "$dir/err"
grep -Fq 'bounded: active processes at limit (root ' "$dir/out"

echo 'bounded-test: a run ended by its limit names the case it was in, a run that ends first keeps its code'
