#!/usr/bin/env bash
# Book-grounded AST fitness functions (#1300) for a git revision across crates/.
# Usage: bash architecture/design/fitness.sh <rev> [scope...]
# Outputs sorted `<signal>\t<count>` lines for non-test Rust production files.
set -euo pipefail
export LC_ALL=C CDPATH=

here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
rev=${1:?usage: fitness.sh <rev> [scope...]}
shift
scopes=("$@")
if (( ${#scopes[@]} == 0 )); then scopes=(crates); fi

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export GIT_INDEX_FILE="$work/index"
git read-tree "$rev"
mkdir "$work/tree"

excluded='(^|/)(tests|fuzz|benches|_entities)/'
rust_test='(^|/)(test|tests)[.]rs$'
git --literal-pathspecs ls-files --stage -z -- "${scopes[@]}" |
  awk -v RS='\0' -v ORS='\0' -v excluded="$excluded" -v rust_test="$rust_test" '
    /^100[0-7]{3} / {
      path = substr($0, index($0, "\t") + 1)
      if (path ~ /\.rs$/ && path !~ excluded && path !~ rust_test) print path
    }
  ' > "$work/files"

if [ ! -s "$work/files" ]; then exit 0; fi
git -c core.autocrlf=false checkout-index --prefix="$work/tree/" --stdin -z < "$work/files"

# Files that only test builds include are not production, wherever they stand.
(cd "$work/tree" && bash "$here/test-files.sh" < "$work/files") > "$work/test-files"
awk -v RS='\0' -v ORS='\0' '
  FILENAME == ARGV[1] { test[$0] = 1; next }
  !($0 in test) { print }
' "$work/test-files" "$work/files" > "$work/production"
mv "$work/production" "$work/files"
if [ ! -s "$work/files" ]; then exit 0; fi

files=()
while IFS= read -r -d '' f; do files+=("$work/tree/$f"); done < "$work/files"

# Inline ast-grep suppressions and comment NULs must not hide fitness counts.
status=0
(
  cd "$work/tree"
  {
    git --literal-pathspecs grep --no-index --no-color -alzF \
      -e ast-grep-ignore -- . || {
      s=$?
      if (( s > 1 )); then exit "$s"; fi
    }
    while IFS= read -r -d '' f; do
      if awk 'BEGIN { RS = "\0"; found = 0 } RT != "" { found = 1; exit } END { exit !found }' "$f"; then
        printf '%s\0' "$f"
      fi
    done < "$work/files"
  } | sed -z 's#^[.]/##' | sort -zu
) > "$work/ignored" || status=$?
if (( status != 0 )); then exit "$status"; fi
while IFS= read -r -d '' f; do
  bash "$here/deignore.sh" --normalize-comment-nul "$work/tree/$f" > "$work/clean"
  mv "$work/clean" "$work/tree/$f"
done < "$work/ignored"

# Blank #[cfg(test)] mod bodies with the test-module rule that facts.sh uses, so
# test-only helpers inside src/ do not skew production counts.
jq -n --arg dir "$here" '{ruleDirs: [$dir]}' > "$work/sgconfig.yml"
if ! ast-grep scan --config "$work/sgconfig.yml" --filter '^test-module$' --update-all -- \
  "${files[@]}" > /dev/null 2>"$work/mask.log"; then
  cat "$work/mask.log" >&2
  exit 1
fi

# Count matching lines per file, so a file without a final newline cannot join
# its last line to the next file. grep exits 1 when nothing matches.
count_re() {
  { grep -aEh -- "$1" "${files[@]}" || (( $? == 1 )); } | awk 'END { print NR + 0 }'
}

# Hidden DTOs, counted with the design-review rules in rust.yml so that the
# discovery facts and this ratchet read the same syntax.
hidden_dto() {
  ast-grep scan --config "$work/sgconfig.yml" --filter '^dto-(tuple-field|tuple-index|suppressed-lint)$' \
    --json=stream -- "${files[@]}" |
    jq -rs '
      def rule($id): map(select(.ruleId == $id));
      def lint($name): rule("dto-suppressed-lint") | map(select((.metaVariables.single.LINT.text | ltrimstr("r#")) == $name));
      "deep-tuple-index\t\(rule("dto-tuple-index") | length)",
      "too-many-arguments-suppression\t\(lint("too_many_arguments") | length)",
      "tuple-struct-field\t\(rule("dto-tuple-field") | length)",
      "type-complexity-suppression\t\(lint("type_complexity") | length)"'
}

seqcst=$(count_re 'Ordering::SeqCst')
deref=$(count_re 'impl(<[^>]*>)?[[:space:]]+(std::ops::|core::ops::)?Deref[[:space:]]+for\b')

# Actor-purity & thin-ports downward-only ratchets (Replace, Don't Wrap):
# - dyn-erasure: Box<dyn ...> / Arc<dyn ...> excluding Error #[source] causes,
#   by their std or core path or by the bare name.
# - raw-lock: every type named *Mutex<...> / *RwLock<...>, aliases included.
# - raw-tokio-spawn: a task started outside the driver: tokio::spawn,
#   spawn_blocking, and .spawn(..) on a JoinSet or an executor handle. The two
#   files that own a JoinSet by design are the driver's task set and the state
#   table custodian; a tokio::spawn or spawn_blocking in them still counts.
#   .spawn() without an argument starts a process, not a task.
# - ports-impl-lines: non-comment production lines inside crates/bombay/src/ports/
#   so narrow hexagonal ports only shrink toward pure traits and value objects.
dyn_erasure=$(awk '
  /^[[:space:]]*\/\// { next }
  /(Box|Arc)<[[:space:]]*dyn[[:space:]]+/ {
    line = $0
    gsub(/(Box|Arc)<[[:space:]]*dyn[[:space:]]+((::)?(std|core)::error::)?Error([^[:alnum:]_>][^>]*)?(>|$)/, "", line)
    if (line ~ /(Box|Arc)<[[:space:]]*dyn[[:space:]]+/) c++
  }
  END { print c + 0 }
' "${files[@]}")

raw_lock=$(awk '
  /^[[:space:]]*\/\// { next }
  /(Mutex|RwLock)</ { c++ }
  END { print c + 0 }
' "${files[@]}")

raw_spawn=$(awk '
  /^[[:space:]]*\/\// { next }
  /(^|[^[:alnum:]_])tokio::(task::)?spawn([^[:alnum:]_]|$)/ { c++; next }
  /(^|[^[:alnum:]_])spawn_blocking[[:space:]]*(\(|::<)/ { c++; next }
  FILENAME ~ /\/crates\/bombay\/src\/(local\/execution|application\/state_table\/custodian)[.]rs$/ { next }
  /(^|[^[:alnum:]_])JoinSet(::<[^>]*>)?::spawn([^[:alnum:]_]|$)/ { c++; next }
  /[.]spawn(_on)?(::<[^>]*>)?\(([^)]|$)/ { c++ }
  END { print c + 0 }
' "${files[@]}")

port_files=()
for f in "${files[@]}"; do
  case "$f" in
    "$work/tree/crates/bombay/src/ports/"*.rs) port_files+=("$f") ;;
  esac
done
if (( ${#port_files[@]} > 0 )); then
  ports_lines=$(awk '
    /^[[:space:]]*$/ || /^[[:space:]]*\/\// { next }
    { c++ }
    END { print c + 0 }
  ' "${port_files[@]}")
else
  ports_lines=0
fi

# Ball-of-mud error enums (>= 6 #[from] attributes inside a single file).
bom=$(awk '
  FNR == 1 { if (c >= 6) total++; c = 0 }
  /#\[from\]/ { c++ }
  END { if (c >= 6) total++; print total + 0 }
' "${files[@]}")
dto=$(hidden_dto)

{
printf 'seqcst-ordering\t%s\n' "$seqcst"
printf 'deref-polymorphism\t%s\n' "$deref"
printf 'dyn-erasure\t%s\n' "$dyn_erasure"
printf 'raw-lock\t%s\n' "$raw_lock"
printf 'raw-tokio-spawn\t%s\n' "$raw_spawn"
printf 'ports-impl-lines\t%s\n' "$ports_lines"
printf 'ball-of-mud-error\t%s\n' "$bom"
printf '%s\n' "$dto"
} | sort
