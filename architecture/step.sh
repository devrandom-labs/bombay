#!/usr/bin/env bash
# Step gate: keep rule changes separate from code, stay in one lane, check
# routed boundary Skills trailers, Claude attribution lines, changed signatures, test unreachable!()
# counts, and AST fitness non-regression ratchets, and require reasons for
# large additions and removed or changed test assertions.
set -euo pipefail

base=${STEP_BASE:-origin/main}
note=80
test_note=200
here=$(cd -- "$(dirname -- "$0")" && pwd -P)

if ! git rev-parse --verify --quiet "$base^{commit}" > /dev/null; then
  echo "step: base $base not found; skipped"
  exit 0
fi

test_path() {
  [[ $1 =~ ^(apps|crates)/(.*/)?(external_)?tests/.*[.]rs$ || $1 =~ ^(apps|crates)/(.*/)?tests[.]rs$ || $1 =~ ^app/tests/.*[.]rs$ || ($1 =~ ^tests/.*[.]rs$ && ! $1 =~ ^tests/[^/]*-fuzz/) ]]
}

# -M counts only the edited lines of a moved file. A binary file counts 0.
count() { git diff --numstat -M "$base...HEAD" -- "$@" | awk -v column="$column" '
  { total += $1 * (column != "deleted") + $2 * (column != "added") } END { print total + 0 }'; }
count_added_tests() {
  local total=0 entry add _ path
  while IFS= read -rd '' entry; do
    IFS=$'\t' read -r add _ path <<< "$entry"
    if [[ -z $path ]]; then
      IFS= read -rd '' _
      IFS= read -rd '' path
    fi
    if [[ $add =~ ^[0-9]+$ ]] && test_path "$path"; then
      total=$((total + add))
    fi
  done < <(git diff --numstat -M -z "$base...HEAD" -- ':(glob)**/*.rs')
  printf '%s\n' "$total"
}
column=both changed=$(count ':(glob)**/*.rs')
column=added added=$(count ':(glob)**/src/**/*.rs')
added_tests=$(count_added_tests)

lanes=$(git diff --name-only "$base...HEAD" | awk -F/ '
  $1 == "apps" && ($2 == "server" || $2 == "studio") && !seen[$2]++ { count++ }
  ($1 == "crates" && ($2 == "bombay-engine" || $2 == "bombay-macros")) && !seen["runtime"]++ { count++ }
  ($1 == "tests" && ($2 ~ /^observe-(tests|fuzz)$/ || ($2 == "layers" && $3 ~ /^domain-/))) && !seen["domain"]++ { count++ }
  ($1 == "tests" && ($2 == "transport-custody" || ($2 == "layers" && $3 ~ /^(axum|remote)$/))) && !seen["adapters"]++ { count++ }
  ($1 == "tests" && ($2 ~ /^(engine-fuzz|observe-perf|renamed-downstream)$/ || ($2 == "layers" && $3 == "runtime"))) && !seen["runtime"]++ { count++ }
  ($1 == "examples" && ($2 == "remote-counter" || $2 == "axum")) && !seen["adapters"]++ { count++ }
  ($1 == "examples" && $2 != "" && $2 != "remote-counter" && $2 != "axum" && $2 != "README.md") && !seen["runtime"]++ { count++ }
  ($1 == "crates" && $2 == "bombay" && $3 == "src" && ($4 ~ /^(observe|domain)(\.rs)?$/)) && !seen["domain"]++ { count++ }
  ($1 == "crates" && $2 == "bombay" && $3 == "src" && ($4 ~ /^(remote|http)(\.rs)?$/ || ($4 == "application" && $5 ~ /^(remote|http)/))) && !seen["adapters"]++ { count++ }
  ($1 == "crates" && $2 == "bombay" && $3 == "src" && $4 != "lib.rs" && $4 !~ /^(observe|domain|remote|http)(\.rs)?$/ && !($4 == "application" && $5 ~ /^(remote|http)/)) && !seen["runtime"]++ { count++ }
  ($1 == "crates" && $2 == "bombay" && $3 == "tests" && ($4 ~ /^(remote|node|axum|network|protected_counter|application_clients|application_remote)/)) && !seen["adapters"]++ { count++ }
  ($1 == "crates" && $2 == "bombay" && ($3 == "benches" || ($3 == "tests" && $4 !~ /^(compile|remote|node|axum|network|protected_counter|application_clients|application_remote)/))) && !seen["runtime"]++ { count++ }
  $0 == ".cargo/domain-mutants-baseline.json" { if (!seen["domain"]++) count++; next }
  ($1 ~ /^(flake\.nix|flake\.lock|justfile)$/ || $1 ~ /^(nix|tools|\.githooks|\.github|\.cargo|\.config|ops)$/) && !seen["nix"]++ { count++ }
  END { print count + 0 }')

# Rule files and code change in separate steps, so no feature step rewrites the rules.
mixed=$(git diff --name-only "$base...HEAD" | awk '
  /^(AGENTS\.md|CLAUDE\.md|\.agents\/|\.claude\/|\.githooks\/|architecture\/)/ { rules = 1 }
  /^(apps|crates|examples|tests|tools)\// { code = 1 } END { print (rules && code) + 0 }')
trailers=$(git log --format=%B "$base..HEAD")
failed=0

if [ "$mixed" -eq 1 ] && ! grep -qE '^Rules: .+' <<< "$trailers"; then
  echo "error[rules-alone]: this branch changes rule files and code together."
  echo "note: Source: AGENTS.md, Workflow, Lanes: change a shared file in a separate step."
  echo "      Rule files: AGENTS.md, CLAUDE.md, .agents/, .claude/, .githooks/, architecture/."
  echo "      Fix: move the rule change to its own step and merge it first."
  echo "      If a rule and its code must change together, add a commit trailer: Rules: <reason>"
  failed=1
fi

if [ "$lanes" -gt 1 ] && ! grep -qE '^Lanes: .+' <<< "$trailers"; then
  echo "error[one-lane]: this branch changes multiple lanes; a step stays in one lane."
  echo "note: Source: AGENTS.md, Workflow, Lanes."
  echo "      Fix: make the other lane's change a card for that lane."
  echo "      If one shared change needs multiple lanes, add a commit trailer: Lanes: <reason>"
  failed=1
fi

attributed_status=0
attributed=$(bash "$here/attribution.sh" --commits "$base..HEAD") || attributed_status=$?
if [ "$attributed_status" -eq 1 ]; then
  echo "error[claude-attribution]: commit(s) carry a Claude co-author or generated-by line: ${attributed//$'\n'/ }"
  echo "note: Source: AGENTS.md, Steps, Reviews & Merge; card #785. The squash copies every commit message to main."
  echo "      Fix: reword those commit messages without the line; run.sh starts a Claude lead with"
  echo "      --settings architecture/lead-settings.json, which stops it."
  failed=1
elif [ "$attributed_status" -ne 0 ]; then
  echo "error[claude-attribution]: architecture/attribution.sh could not check $base..HEAD (exit $attributed_status)"
  failed=1
fi

new_prod_modules=$(git diff -M --diff-filter=A --name-only "$base...HEAD" |
  awk '
    "^(app|apps|crates)/(.+/)?src/.*[.]rs$" && $0 ~ "^(app|apps|crates)/(.+/)?src/.*[.]rs$" &&
    $0 !~ "(^|/)(tests|fuzz|benches|_entities)/" &&
    $0 !~ "(^|/)(test|tests)[.]rs$" { print }
  ')

# shellcheck disable=SC2016 # $0 in awk programs refers to the current input record.
if [ "$added" -gt "$note" ] || [ -n "$new_prod_modules" ] || [ "$added_tests" -gt "$test_note" ]; then
  reuse_lines=$(git log --format='%(trailers:key=Reuse,valueonly,unfold)' "$base..HEAD")
  if ! grep -q '[^[:space:]]' <<< "$reuse_lines"; then
    if [ -n "$new_prod_modules" ]; then
      echo "error[reuse-note]: this branch adds new production module(s) without a reuse note: $(tr '\n' ' ' <<< "$new_prod_modules")"
      echo "note: Source: AGENTS.md, Workflow, Zero Hand-Rolling & First-Party Crate Reuse."
      echo "      Fix: search devrandom-labs crates (cesr-rs, keri-events, keri-rs, mnesis*, bombay-*),"
      echo "           maintained crates.io crates, and existing workspace primitives before writing code."
      echo "      Then add a Git trailer: Reuse: <crate/item used, or checked crates for any gap>"
    elif [ "$added" -gt "$note" ]; then
      echo "error[reuse-note]: this branch adds $added production lines without a reuse note."
      echo "note: Source: AGENTS.md, Workflow, Zero Hand-Rolling & First-Party Crate Reuse."
      echo "      Fix: search devrandom-labs crates (cesr-rs, keri-events, keri-rs, mnesis*, bombay-*),"
      echo "           maintained crates.io crates, and existing workspace primitives before writing code."
      echo "      Then add a Git trailer: Reuse: <crate/item used, or checked crates for any gap>"
    else
      echo "error[test-reuse-note]: this branch adds $added_tests test lines without a Reuse trailer."
      echo "note: Source: AGENTS.md, Workflow, Zero Hand-Rolling & First-Party Crate Reuse."
      echo "      Fix: test pure state/protocol invariants at Layer 0-2b (sans-IO, ClusterSimulator, CapabilityHost)"
      echo "           and reuse shared test fixtures instead of hand-rolling new harnesses."
      echo "      Then add a Git trailer: Reuse: <fixture/ClusterSimulator/CapabilityHost/crate used>"
    fi
    failed=1
  else
    # Known crates come from the resolved dependency graph (Cargo.lock [[package]]
    # names) plus the published first-party crates a step may adopt next.
    known_crates=$(
      {
        printf '%s\n' cesr-rs keri-events keri-codec cesr-stream keri-rs \
          mnesis mnesis-store mnesis-inmemory mnesis-fjall mnesis-postgres \
          bombay-behavior bombay-behavior-actors bombay-engine bombay-address \
          bombay-communication bombay-timers bombay-zenoh
        lock_files=$(git ls-files -- 'Cargo.lock' ':(glob)**/Cargo.lock')
        if [ -n "$lock_files" ]; then
          while IFS= read -r lf; do
            [ -f "$lf" ] || continue
            awk '
              /^\[\[package\]\][[:space:]]*$/ { in_pkg = 1; next }
              /^\[/ { in_pkg = 0; next }
              in_pkg && /^name[[:space:]]*=[[:space:]]*"[A-Za-z0-9_-]+"[[:space:]]*$/ {
                line = $0; sub(/^[^"]*"/, "", line); sub(/".*$/, "", line); print line
              }
            ' "$lf"
          done <<< "$lock_files"
        fi
      } | sort -u
    )
    if ! env LC_ALL=C awk -v known_list="$known_crates" '
      BEGIN {
        n = split(known_list, items, "\n")
        for (i = 1; i <= n; i++) {
          if (items[i] != "") known[tolower(items[i])] = 1
        }
      }
      function has_known_or_family_crate(text,    rest, tok) {
        rest = tolower(text)
        while (match(rest, /[a-z][a-z0-9_-]*/)) {
          tok = substr(rest, RSTART, RLENGTH)
          if (tok ~ /^[a-z][a-z0-9]*(-[a-z0-9]+)+$/ && (tok in known)) {
            return 1
          }
          rest = substr(rest, RSTART + RLENGTH)
        }
        return 0
      }
      function has_explicit_crate_ref(text,    rest, tok) {
        rest = tolower(text)
        while (match(rest, /`[a-z][a-z0-9_-]*`/)) {
          tok = substr(rest, RSTART + 1, RLENGTH - 2)
          if (tok !~ /^(none|na|not-needed|not-applicable|standard-library|project-specific|built-in|in-memory)$/) {
            return 1
          }
          rest = substr(rest, RSTART + RLENGTH)
        }
        # `crate <name>` counts only for a resolved crate; an unknown crate needs
        # backticks or a crates.io URL.
        rest = tolower(text)
        while (match(rest, /(^|[^[:alnum:]_-])crate[[:space:]]+[a-z][a-z0-9_-]*/)) {
          tok = substr(rest, RSTART, RLENGTH)
          sub(/^.*crate[[:space:]]+/, "", tok)
          if (tok in known) return 1
          rest = substr(rest, RSTART + RLENGTH)
        }
        if (tolower(text) ~ /crates\.io\/crates\/[a-z][a-z0-9_-]*/) {
          return 1
        }
        return 0
      }
      {
        raw = $0
        gsub(/^[[:space:]]+|[[:space:].]+$/, "", raw)
        if (raw == "") next
        low = tolower(raw)
        if (low ~ /^(none|n\/a|na|not[[:space:]]+(needed|applicable)|nothing)([[:space:]].*)?$/) next
        if ((low in known) ||
            has_known_or_family_crate(raw) ||
            has_explicit_crate_ref(raw) ||
            raw ~ /[A-Za-z_][A-Za-z0-9_]*::[A-Za-z_][A-Za-z0-9_]*/ ||
            raw ~ "(^|[^[:alnum:]_])[A-Za-z0-9_/-]+\\.rs([^[:alnum:]_]|$)" ||
            raw ~ /(^|[^[:alnum:]_-])[A-Z][a-z0-9]+[A-Z][A-Za-z0-9]*([^[:alnum:]_-]|$)/ ||
            raw ~ /(^|[^[:alnum:]_-])[a-z][a-z0-9]*_[a-z0-9_]+([^[:alnum:]_-]|$)/ ||
            low ~ /(^|[^[:alnum:]_-])(cesr|keri|mnesis|fjall|serde|tokio|axum|tower|zenoh|bytes|proptest|thiserror|triomphe|loom|criterion|dhat)([^[:alnum:]_-]|$)/) {
          ok = 1
        }
      }
      END { exit (ok ? 0 : 1) }
    ' <<< "$reuse_lines"; then
      echo "error[weak-reuse-note]: Reuse trailer lacks a concrete crate, path, file, or Rust symbol."
      echo "note: Source: AGENTS.md, Workflow, Zero Hand-Rolling & First-Party Crate Reuse."
      echo "      Fix: name the concrete crate or workspace item (e.g. Reuse: cesr-rs, Reuse: crate type-map,"
      echo "           Reuse: \`type-map\`, Reuse: bytes::Bytes, or Reuse: checked lib.rs)."
      failed=1
    fi
  fi
fi

rust_paths=(':(glob)apps/**/*.rs' ':(glob)crates/**/*.rs' ':(glob)examples/**/*.rs' ':(glob)tests/**/*.rs' ':(glob)tools/**/*.rs')
# Keep edits that later commits restore, without counting clean imports from main.
rust_files=$(
  git diff --no-renames --name-only "$base...HEAD" -- "${rust_paths[@]}" &&
    git log --no-renames --no-merges --full-history --name-only --format= "$base..HEAD" -- "${rust_paths[@]}"
)
if [ -n "$rust_files" ]; then
  required_skills=(
    .agents/skills/ponytail/SKILL.md
    .agents/skills/rust-best-practices/references/bombay.md
  )
  if grep -Eq '^"?(crates/bombay/src/(observe|domain)/|tests/(observe-tests|layers/domain-[^/]+)/)' <<< "$rust_files"; then
    required_skills+=(docs/adr/0001-layer-bombay-crates.md)
  fi
  if grep -Eq '^"?(crates/bombay/src/(remote|domain/auth|domain/wire)/|crates/bombay/tests/(remote|node|protected_counter)|tests/(transport-custody|layers/remote)/|examples/remote-counter/)' <<< "$rust_files"; then
    required_skills+=(.agents/skills/security-threat-model/SKILL.md)
  fi
  if grep -Eq '^"?(crates/bombay/src/(http|application/http)|crates/bombay/tests/axum|tests/layers/axum/|examples/axum/)' <<< "$rust_files"; then
    required_skills+=(.agents/skills/axum/SKILL.md)
  fi
  skills_routed=0
  commits=$(git rev-list "$base..HEAD")
  for commit in $commits; do
    skills=$(git show -s --format='%(trailers:key=Skills,valueonly,unfold)' "$commit" |
      awk -F '[,[:space:]]+' '{ for (i = 1; i <= NF; i++) { sub(/^(\.\/)+/, "", $i); print $i } }')
    for skill in "${required_skills[@]}"; do
      grep -Fxq -- "$skill" <<< "$skills" || continue 2
    done
    skills_routed=1
    break
  done
  if [ "$skills_routed" -eq 0 ]; then
    echo "error[skills-routed]: one commit must name all required Skills paths: ${required_skills[*]}"
    echo "note: Source: AGENTS.md, Workflow and .agents/project.md, Route by the work."
    echo "      Fix: read the required paths and add this trailer to one commit:"
    echo "      Skills: ${required_skills[*]}"
    failed=1
  fi
fi

hook_source() {
  # The step rules are mandatory, including on lines with inline suppressions.
  git cat-file blob "$1" | bash "$here/design/deignore.sh" --normalize-comment-nul
}

production_path() {
  [[ $1 =~ ^(apps|crates)/(.*/)?src/.*[.]rs$ ]] &&
    [[ ! $1 =~ (^|/)(tests|fuzz|benches|_entities)/ && ! $1 =~ (^|/)(test|tests)[.]rs$ ]]
}

unreachable_count() {
  hook_source "$1" |
    ast-grep scan --stdin --rule "$here/step-rules/unreachable.yml" --json=stream |
    awk 'END { print NR + 0 }'
}

heavy_harness_count() {
  git cat-file blob "$1" |
    awk '!/^[[:space:]]*\/\// && /(tokio::runtime::Builder|zenoh::open|TcpListener::bind|rcgen::)/ { count++ } END { print count + 0 }'
}

changed_ranges() {
  # Compare the blobs paired by rename detection. A new file is all new lines.
  # A deletion of old lines falls between new lines <line> and <line + 1>.
  # The fourth field records old_count - new_count so findings.jq can map an
  # untouched item's new start line back to its base-blob start line.
  if [[ $1 != 100* ]]; then
    git cat-file blob "$3" | awk 'END { if (NR) print 1, NR }'
    return
  fi
  git diff --text --no-color --no-ext-diff --no-textconv -U0 --inter-hunk-context=0 "$2" "$3" |
    awk '/^@@ -[0-9]/ {
      old_fields = split(substr($2, 2), old_range, ",")
      old_count = old_fields == 1 ? 1 : old_range[2]
      fields = split(substr($3, 2), range, ",")
      count = fields == 1 ? 1 : range[2]
      if (count > 0) print range[1], range[1] + count - 1, "added", old_count - count
      else print range[1], range[1] + 1, "deleted", old_count
    }'
}

mask_test_modules() {
  # Blank #[cfg(test)] mod interiors byte-for-byte (preserving newlines, `{`,
  # `}`, and UTF-8 byte offsets) so line and column coordinates outside test
  # modules remain identical between base and HEAD blobs.
  local target=$1 status=0
  ast-grep scan --config "$work/mask.yml" --filter '^test-module$' --json=stream -- \
    "$target" > "$work/test_mods.jsonl" 2>"$work/mask.log" || status=$?
  if (( status > 1 )); then
    cat "$work/mask.log" >&2
    return 1
  fi
  if ! jq -r '"\(.range.byteOffset.start)\t\(.range.byteOffset.end)"' "$work/test_mods.jsonl" |
    sort -k1,1n -k2,2n > "$work/test_spans"; then
    return 1
  fi
  if [[ -s $work/test_spans ]]; then
    if ! awk '
      BEGIN { RS = "\0"; ORS = "" }
      NR == FNR {
        n = split($0, lines, "\n")
        for (i = 1; i <= n; i++) {
          if (lines[i] == "") continue
          split(lines[i], parts, "\t")
          starts[++count] = parts[1] + 2
          ends[count] = parts[2] - 1
        }
        next
      }
      { full = (FNR == 1 ? "" : full) $0 RT }
      END {
        pos = 1
        for (i = 1; i <= count; i++) {
          s = starts[i]
          e = ends[i]
          if (e < s || e < pos) continue
          if (s < pos) s = pos
          if (s > pos) printf "%s", substr(full, pos, s - pos)
          seg = substr(full, s, e - s + 1)
          gsub(/[^\n]/, " ", seg)
          printf "%s", seg
          pos = e + 1
        }
        if (pos <= length(full)) printf "%s", substr(full, pos)
      }
    ' "$work/test_spans" "$target" > "$work/masked.rs"; then
      return 1
    fi
    mv -- "$work/masked.rs" "$target"
  fi
}

line_byte_starts() {
  tr '\0' ' ' < "$1" |
    awk 'BEGIN { printf "[0" } { off += length($0) + 1; printf ",%d", off } END { printf "]\n" }'
}

signature_findings() {
  local file=$1 ranges=$2 old_mode=$3 old_blob=$4
  mask_test_modules "$work/source.rs"
  ast-grep scan --rule "$here/step-rules/signatures.yml" --json=stream -- "$work/source.rs" > "$work/head.jsonl"
  printf '[0]\n' > "$work/head_starts.json"
  printf 'null\n' > "$work/old_suppressed.json"
  if grep -q '"ruleId":"suppressed-dto-lint"' "$work/head.jsonl"; then
    line_byte_starts "$work/source.rs" > "$work/head_starts.json"
    if [[ $old_mode == 100* ]]; then
      hook_source "$old_blob" > "$work/old_source.rs"
      mask_test_modules "$work/old_source.rs"
      line_byte_starts "$work/old_source.rs" > "$work/old_starts.json"
      ast-grep scan --rule "$here/step-rules/signatures.yml" --json=stream -- "$work/old_source.rs" |
        jq -cs --slurpfile starts "$work/old_starts.json" \
          '[.[] | select(.ruleId == "suppressed-dto-lint") | [.range.start.line + 1, (.range.byteOffset.start - $starts[0][.range.start.line]), (.metaVariables.single.NAME.text | ltrimstr("r#"))]]' \
          > "$work/old_suppressed.json"
    fi
  fi
  printf '%s\n' "$ranges" > "$work/ranges.txt"
  jq -rs --arg file "$file" --rawfile ranges "$work/ranges.txt" --argjson callbacks 3 \
    --slurpfile head_starts "$work/head_starts.json" \
    --slurpfile old_suppressed "$work/old_suppressed.json" \
    -f "$here/step-rules/findings.jq" "$work/head.jsonl"
}

non_test_line_count() {
  # Count production lines outside #[cfg(test)] modules so inline unit tests do
  # not inflate module line counts while >1000-line production monoliths fail hard.
  local blob=$1 target="$work/count_source.rs" status=0 total_lines test_lines
  git cat-file blob "$blob" > "$target"
  total_lines=$(awk 'END { print NR + 0 }' "$target")
  ast-grep scan --config "$work/mask.yml" --filter '^test-module$' --json=stream -- \
    "$target" > "$work/count_test_mods.jsonl" 2>"$work/mask.log" || status=$?
  if (( status > 1 )); then
    cat "$work/mask.log" >&2
    return 1
  fi
  test_lines=$(jq -rs '
    map([.range.start.line, .range.end.line])
    | sort_by(.[0], .[1])
    | reduce .[] as $iv ([];
        if (length == 0) or ($iv[0] > .[-1][1]) then . + [$iv]
        elif $iv[1] > .[-1][1] then .[:-1] + [[.[-1][0], $iv[1]]]
        else .
        end
      )
    | map(.[1] - .[0])
    | add // 0
  ' "$work/count_test_mods.jsonl")
  printf '%d\n' "$((total_lines - test_lines))"
}

design_findings() {
  # Read committed blobs and both paths of a rename. Deleted test files still
  # contribute to the base count. A move within tests keeps the same count.
  git diff --raw --no-abbrev --no-relative -z -M "$base...HEAD" | (
    set -eo pipefail
    export LC_ALL=C
    work=
    trap 'if [[ -n $work ]]; then rm -rf -- "$work"; fi' EXIT
    base_count=0 head_count=0
    base_heavy=0 head_heavy=0
    god_files=()
    while IFS= read -rd '' entry && IFS= read -rd '' old_path; do
      read -r old_mode new_mode old_blob new_blob status <<< "${entry#:}"
      path=$old_path
      if [[ $status == R* ]]; then IFS= read -rd '' path; fi
      if [[ $old_blob == "$new_blob" && $old_path == "$path" ]]; then continue; fi
      if [[ $old_mode == 100* ]] && test_path "$old_path"; then
        count=$(unreachable_count "$old_blob")
        base_count=$((base_count + count))
        count=$(heavy_harness_count "$old_blob")
        base_heavy=$((base_heavy + count))
      fi
      if [[ $new_mode == 100* ]] && test_path "$path"; then
        count=$(unreachable_count "$new_blob")
        head_count=$((head_count + count))
        count=$(heavy_harness_count "$new_blob")
        head_heavy=$((head_heavy + count))
      fi
      if [[ $new_mode == 100* && $old_blob != "$new_blob" ]] && production_path "$path"; then
        if [[ -z $work ]]; then
          work=$(mktemp -d)
          jq -n --arg dir "$here/design" '{ruleDirs: [$dir]}' > "$work/mask.yml"
        fi
        new_lines=$(non_test_line_count "$new_blob")
        if (( new_lines > 1000 )); then
          old_lines=0
          if [[ $old_mode == 100* ]]; then
            old_lines=$(non_test_line_count "$old_blob")
          fi
          if (( new_lines > old_lines )); then
            god_files+=("  $path ($old_lines -> $new_lines non-test production lines)")
          fi
        fi
        ranges=$(changed_ranges "$old_mode" "$old_blob" "$new_blob")
        [[ -n $ranges ]] || continue
        hook_source "$new_blob" > "$work/source.rs"
        signature_findings "$path" "$ranges" "$old_mode" "$old_blob"
      fi
    done
    if (( ${#god_files[@]} > 0 )); then
      echo 'error[god-file]: production Rust file(s) exceed 1000 non-test lines and grew (zero Design: bypass):'
      printf '%s\n' "${god_files[@]}"
      echo 'note: Source: AGENTS.md, Replace, Don'\''t Wrap & Thin-Ports Law (modular-design-principles).'
      echo '      Fix: decompose into focused submodules or delete superseded wrapper layers so the'
      echo '           non-test production file shrinks or stays <= 1000 lines. Design: trailers cannot bypass god-file.'
    fi
    if (( head_count > base_count )); then
      printf 'error[test-unreachable]: test unreachable!() calls rose from %s to %s in changed test files\n' "$base_count" "$head_count"
      echo 'note: See bombay.md, Tests. Use a stateful fake or assert the expected variant.'
    fi
    if (( head_heavy > base_heavy )); then
      layer_reasons=$(git log --format='%(trailers:key=TestLayer,valueonly,unfold)' "$base..HEAD")
      if ! grep -q '[^[:space:]]' <<< "$layer_reasons"; then
        printf 'error[test-heavy-harness]: heavy live-harness calls (tokio::runtime::Builder / zenoh::open / TcpListener::bind / rcgen::) rose from %s to %s in changed test files\n' "$base_heavy" "$head_heavy"
        echo 'note: Source: AGENTS.md, Workflow, Zero Hand-Rolling & First-Party Crate Reuse.'
        echo '      Fix: test state/protocol invariants at Layer 0-2b (sans-IO, ClusterSimulator, CapabilityHost)'
        echo '           or reuse a shared test fixture instead of hand-rolling a live runtime/transport harness.'
        echo '      If live runtime/transport/TLS plumbing is genuinely required here, add a Git trailer:'
        echo '      TestLayer: <why Layer 0-2b or a shared fixture cannot prove this>'
      fi
    fi
  )
}

ports_findings() (
  # src/ports/ holds trait contracts and value types only, so its limits are
  # zero and read the whole layer, not the branch's changed files.
  set -eo pipefail
  work=$(mktemp -d)
  trap 'rm -rf -- "$work"' EXIT
  while IFS= read -rd '' entry; do
    path=${entry#*$'\t'}
    read -r mode _ blob <<< "${entry%%$'\t'*}"
    if [[ $mode != 100* ]] || ! production_path "$path"; then continue; fi
    [[ -f $work/mask.yml ]] || jq -n --arg dir "$here/design" '{ruleDirs: [$dir]}' > "$work/mask.yml"
    hook_source "$blob" > "$work/source.rs"
    mask_test_modules "$work/source.rs"
    ast-grep scan --rule "$here/step-rules/ports.yml" --json=stream -- "$work/source.rs" |
      jq -rs --arg file "$path" -f "$here/step-rules/ports.jq"
  done < <(git ls-tree -r -z HEAD -- crates/bombay/src/ports)
)

ports=$(ports_findings)
if [[ -n $ports ]]; then
  echo 'error[thin-ports]: crates/bombay/src/ports/ holds more than contracts (zero Design: bypass):'
  printf '%s\n' "$ports"
  echo "note: Source: AGENTS.md, Replace, Don't Wrap & Thin-Ports Law."
  echo '      Fix: move locks, tokio and async bodies to local/, remote/ or testing/, and re-export an'
  echo '           implementation from its own layer. ports/ re-exports only ports/ and domain/ paths.'
  failed=1
fi

design=$(design_findings)
if [[ -n $design ]]; then
  printf '%s\n' "$design"
  failed=1
fi

oracle=$(bash "$here/quality/facts.sh" --oracle "$base" HEAD)
IFS=$'\t' read -r removed changed_assertions _ _ files <<< "${oracle%$'\t'*}"
unseen=${oracle##*$'\t'}
if [ -n "$unseen" ]; then
  echo "note: $unseen hold proptest or macro bodies that this check does not read"
fi
oracle_edits=$((removed + changed_assertions))
if [ "$oracle_edits" -gt 0 ]; then
  reasons=$(git log --format='%(trailers:key=Oracle,valueonly,unfold)' "$base..HEAD")
  reason=$(awk '/[^[:space:]]/ { print; exit }' <<< "$reasons")
  if [ -z "$reason" ]; then
    echo "error[oracle-stated]: test assertions in this branch: removed=$removed changed=$changed_assertions: $files"
    echo "note: Source: AGENTS.md, Roles and Rules about rules: a test oracle is not weakened to accept a change."
    echo "      Fix: keep the assertions. If they moved, or the expectation is wrong, say so in a commit trailer:"
    echo "      Oracle: moved to <file>   or   Oracle: <why the old expectation was wrong>"
    echo "      A change of what a test expects is Joel's decision: put it on the card under needs-joel first."
    failed=1
  fi
fi

# Book-grounded AST fitness non-regression ratchet (#1338) when crates/ production Rust changed.
if [ -f "$here/design/fitness.sh" ] && git diff --name-only "$base...HEAD" -- ':(glob)crates/**/src/**/*.rs' | grep -q .; then
  base_fit=$(bash "$here/design/fitness.sh" "$base" crates)
  head_fit=$(bash "$here/design/fitness.sh" HEAD crates)
  hard_regressions=$(awk -F '\t' '
    NR == FNR { before[$1] = $2 + 0; next }
    ($1 == "dyn-erasure" || $1 == "raw-lock" || $1 == "raw-tokio-spawn" || $1 == "ports-impl-lines" || $1 == "deref-polymorphism") && ($2 + 0) > (before[$1] + 0) {
      printf "  %s: %d -> %d (+%d)\n", $1, before[$1] + 0, $2 + 0, ($2 - before[$1])
    }
  ' <(printf '%s\n' "$base_fit") <(printf '%s\n' "$head_fit"))
  if [ -n "$hard_regressions" ]; then
    echo "error[actor-purity-ratchet]: unbypassable actor-purity / thin-ports regressions detected in crates/ (zero Design: bypass):"
    echo "$hard_regressions"
    echo "note: Source: AGENTS.md, Replace, Don't Wrap & Thin-Ports Law."
    echo "      Fix: replace existing wrappers instead of adding Box/Arc<dyn> erasure, Mutex/RwLock locks,"
    echo "           raw tokio::spawn tasks, Deref polymorphism, or fat implementation lines in src/ports/."
    failed=1
  fi
  regressions=$(awk -F '\t' '
    NR == FNR { before[$1] = $2 + 0; next }
    !($1 == "dyn-erasure" || $1 == "raw-lock" || $1 == "raw-tokio-spawn" || $1 == "ports-impl-lines" || $1 == "deref-polymorphism") && ($2 + 0) > (before[$1] + 0) {
      printf "  %s: %d -> %d (+%d)\n", $1, before[$1] + 0, $2 + 0, ($2 - before[$1])
    }
  ' <(printf '%s\n' "$base_fit") <(printf '%s\n' "$head_fit"))
  if [ -n "$regressions" ]; then
    design_reasons=$(git log --format='%(trailers:key=Design,valueonly,unfold)' "$base..HEAD")
    design_reason=$(awk '/[^[:space:]]/ { print; exit }' <<< "$design_reasons")
    if [ -z "$design_reason" ]; then
      echo "error[design-ratchet]: book-grounded AST fitness regressions detected in crates/:"
      echo "$regressions"
      echo "note: Source: AGENTS.md & bombay.md (Ford & Richards, Software Architecture: The Hard Parts, ch. 1)."
      echo "      Fix: eliminate the structural anti-pattern, or justify an intentional exception with:"
      echo "      Design: <reason>"
      failed=1
    fi
  fi
fi

[ "$failed" -eq 0 ] || exit 1
echo "step: $changed changed Rust lines, $added added production lines"
if [ "$oracle_edits" -gt 0 ]; then
  echo "step: test assertions removed=$removed changed=$changed_assertions (Oracle: $reason)"
fi
