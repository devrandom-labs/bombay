#!/usr/bin/env bash
# Usage: verify-antigame.sh [--role red|blue] [--base <rev>] [--strict-dyn] [--strict-traps] [--invert <cmd...>]
# Mechanical Zero-Gaming & Anti-Bloat Gate (Formal Verification Spec v1.5 §2 & §4.2):
# 1. Enforces hard Red (`tests/`-only) vs Blue (`src/`-only) git-diff write jails (G1).
# 2. Bans new `#[path = ".../src/..."]` whitebox coupling in Red-Team tests and theatrical
#    `.is_ok()`/`.is_err()`-only tests without exact value/pattern assertions (G2).
# 3. Rejects net drops in `assert_eq!`/`prop_assert_eq!` without `Oracle:` (G1).
# 4. Bans `#[mutants::skip]` (G4), `cfg(test|miri|kani)` inside production functions (G6),
#    and weak `ProptestConfig::with_cases(<48)` configs (G5).
# 5. `--strict-dyn` enforces the zero-tolerance non-panic/non-Error `dyn` allowlist.
# 6. `--strict-traps` fails if `trap-signals.sh` reports any unapproved `[SIGNAL ...]`.
# 7. `--invert <cmd...>` mechanically stashes `crates/*/src/**`, proves `<cmd...>` FAILS
#    without the fix, restores `crates/*/src/**`, and proves `<cmd...>` PASSES (G3).
set -euo pipefail
export LC_ALL=C CDPATH=

here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
root=$(cd -- "$here/.." && pwd -P)

role=${HARNESS_ROLE:-}
base=${STEP_BASE:-HEAD}
strict_dyn=0
strict_traps=0
invert_cmd=()

while [ "$#" -gt 0 ]; do
  case "$1" in
    --role) role=${2:?missing role}; shift 2 ;;
    --base) base=${2:?missing base}; shift 2 ;;
    --strict-dyn) strict_dyn=1; shift ;;
    --strict-traps) strict_traps=1; shift ;;
    --invert) shift; invert_cmd=("$@"); break ;;
    -h|--help)
      sed -n '2,13s/^# \{0,1\}//p' "${BASH_SOURCE[0]}"
      exit 0 ;;
    *)
      echo "verify-antigame: unknown argument: $1" >&2
      exit 2 ;;
  esac
done

cd "$root"

changed_paths() {
  {
    git diff --name-only "$base" --
    git ls-files --others --exclude-standard
  } | awk 'NF' | sort -u
}

failed=0
changed=$(changed_paths)

# 1. Role A (Red) vs Role B (Blue) Write Jails (G1).
if [ -n "$role" ]; then
  case "$role" in
    red)
      bad_red=$(grep -Ev '^(tests/|crates/[^/]+/tests/)' <<< "$changed" || true)
      if [ -n "$bad_red" ]; then
        echo "error[red-jail-violation]: Red-Team Breaker touched non-test paths:" >&2
        sed 's/^/  /' <<< "$bad_red" >&2
        failed=1
      fi
      # Ban new #[path = ".../src/..."] whitebox tests in Red-Team diffs.
      added_red_lines=$(git diff -U0 "$base" -- 'tests/**' 'crates/*/tests/**' | grep -E '^\+[^+]' || true)
      if grep -Eq '#\[path[[:space:]]*=[[:space:]]*"[^"]*/src/' <<< "$added_red_lines"; then
        echo "error[red-whitebox-banned]: Red-Team tests must target public contracts only (no #[path = \".../src/...\"] whitebox coupling)" >&2
        failed=1
      fi
      for untracked_test in $(git ls-files --others --exclude-standard -- 'tests/**' 'crates/*/tests/**'); do
        if [ -f "$untracked_test" ] && grep -Eq '#\[path[[:space:]]*=[[:space:]]*"[^"]*/src/' "$untracked_test"; then
          echo "error[red-whitebox-banned]: Red-Team test '$untracked_test' uses #[path = \".../src/...\"] whitebox coupling" >&2
          failed=1
        fi
      done
      ;;
    blue)
      bad_blue=$(grep -E '^(tests/|crates/[^/]+/tests/|architecture/|\.cargo/|deny\.toml$)' <<< "$changed" || true)
      if [ -n "$bad_blue" ]; then
        echo "error[blue-jail-violation]: Blue-Team Fixer touched test, oracle, or harness paths:" >&2
        sed 's/^/  /' <<< "$bad_blue" >&2
        failed=1
      fi
      ;;
    *)
      echo "verify-antigame: invalid role '$role' (expected red or blue)" >&2
      exit 2 ;;
  esac
fi

# 2. Assertion-weakening & theatrical-test check on changed/new test files (G1, G2).
test_diff=$(git diff -U0 "$base" -- 'tests/**' 'crates/*/tests/**' || true)
if [ -n "$test_diff" ]; then
  removed_eq=$(grep -Ec '^-[^-].*\b(prop_)?assert_(eq|ne)!\(' <<< "$test_diff" || true)
  added_eq=$(grep -Ec '^\+[^+].*\b(prop_)?assert_(eq|ne)!\(' <<< "$test_diff" || true)
  for untracked_test in $(git ls-files --others --exclude-standard -- 'tests/**' 'crates/*/tests/**'); do
    if [ -f "$untracked_test" ]; then
      extra=$(grep -Ec '\b(prop_)?assert_(eq|ne)!\(' "$untracked_test" || true)
      added_eq=$((added_eq + extra))
    fi
  done
  trailers=""
  if git rev-parse --verify --quiet "$base^{commit}" >/dev/null && [ "$(git rev-parse "$base")" != "$(git rev-parse HEAD)" ]; then
    trailers=$(git log --format=%B "$base..HEAD")
  fi
  if (( removed_eq > added_eq )) && ! grep -qE '^Oracle: .+' <<< "$trailers"; then
    echo "error[assertion-weakened]: net decrease in assert_eq!/assert_ne!/prop_assert_eq! ($removed_eq removed vs $added_eq added) without Oracle: trailer" >&2
    failed=1
  fi
fi

# Check newly added test files (and modified test files under red role) for theatrical is_ok()-only test functions.
check_theatrical_file() {
  local f=$1
  [ -f "$f" ] || return 0
  python3 - "$f" <<'PY'
import re, sys
path = sys.argv[1]
src = open(path, encoding="utf-8", errors="ignore").read()
attr_re = re.compile(r'#\[(?:tokio::|bombay::)?test[^\]]*\]\s*(?:async\s+)?fn\s+([A-Za-z0-9_]+)\s*\([^)]*\)\s*(?:->\s*[^{]+)?\{', re.M)
bad = []
for m in attr_re.finditer(src):
    name = m.group(1)
    i = m.end() - 1
    depth = 0
    end = len(src)
    in_str = False
    esc = False
    for j in range(i, len(src)):
        ch = src[j]
        if in_str:
            if esc:
                esc = False
            elif ch == '\\':
                esc = True
            elif ch == '"':
                in_str = False
            continue
        if ch == '"':
            in_str = True
        elif ch == '{':
            depth += 1
        elif ch == '}':
            depth -= 1
            if depth == 0:
                end = j + 1
                break
    body = src[i:end]
    has_weak = bool(re.search(r'assert!\s*\([^;]*\.(is_ok|is_err)\(\)', body))
    has_strong = bool(re.search(r'\b(prop_)?assert_(eq|ne)!\(|\bmatches!\(|\bassert_cancellation_safe\(|\bassert_linear_budget\(|\bassert_zero_retained\(', body))
    if has_weak and not has_strong:
        bad.append(name)
if bad:
    for fn_name in bad:
        print(f"error[theatrical-test]: {path}: fn {fn_name} asserts only is_ok()/is_err() without exact value/variant assertion", file=sys.stderr)
    sys.exit(1)
PY
}

while IFS= read -r tf; do
  [[ -z "$tf" ]] && continue
  if [[ "$tf" =~ ^(tests/|crates/[^/]+/tests/).*\.rs$ ]]; then
    if [ "$role" = red ] || git ls-files --others --exclude-standard -- "$tf" | grep -q .; then
      if ! check_theatrical_file "$tf"; then
        failed=1
      fi
    fi
  fi
done <<< "$changed"

# 3. Ban #[mutants::skip] and enforce G5/G6 AST rules.
if [ -d crates ] && rg -n 'mutants::skip' crates/ >/dev/null 2>&1; then
  echo "error[mutants-skip-banned]: #[mutants::skip] is forbidden in crates/:" >&2
  rg -n 'mutants::skip' crates/ >&2
  failed=1
fi

if command -v ast-grep >/dev/null 2>&1 && [ -f "$here/sgconfig.yml" ]; then
  scan_targets=()
  [ -d crates ] && scan_targets+=(crates)
  [ -d tests ] && scan_targets+=(tests)
  if (( ${#scan_targets[@]} > 0 )); then
    if ! ast-grep scan --config "$here/sgconfig.yml" --filter '^no-(cfg-test-in-prod|weak-proptest-config)$' "${scan_targets[@]}"; then
      failed=1
    fi
  fi
fi

# 4. Optional strict non-panic/non-Error dyn allowlist check (--strict-dyn).
if (( strict_dyn == 1 )) && [ -f "$here/trap-signals.sh" ]; then
  unapproved_dyn=$(
    bash "$here/trap-signals.sh" "$root" |
      grep '^\[SIGNAL anti-wrapper:dyn-port-shim\]' |
      grep -Ev 'Box<dyn Any \+ Send>|dyn (core|std)::error::Error' |
      grep -Ev 'crates/bombay/src/(durable/family_port\.rs:|durable/durable_state/effect\.rs:|application/answer\.rs:|application/custody\.rs:|application/actor\.rs:|application/routed\.rs:|topology\.rs:)' || true
  )
  if [ -n "$unapproved_dyn" ]; then
    echo "error[unapproved-dyn-erasure]: non-allowlisted Box<dyn>/Arc<dyn> erasure detected:" >&2
    printf '%s\n' "$unapproved_dyn" >&2
    failed=1
  fi
fi

# 5. Optional strict trap-signals & dx-audit check (--strict-traps).
if (( strict_traps == 1 )) && [ -f "$here/trap-signals.sh" ]; then
  coupled_roots=("$root")
  for sibling in ../bombay-communication ../bombay-behavior ../mnesis; do
    [ -d "$root/$sibling" ] && coupled_roots+=("$root/$sibling")
  done
  if ! bash "$here/trap-signals.sh" --strict "${coupled_roots[@]}" > /tmp/verify-antigame-traps.out 2> /tmp/verify-antigame-traps.err; then
    echo "error[live-trap-signals]: undispositioned hard trap signals remain across coupled stack:" >&2
    cat /tmp/verify-antigame-traps.err >&2
    rm -f /tmp/verify-antigame-traps.out /tmp/verify-antigame-traps.err
    failed=1
  fi
  rm -f /tmp/verify-antigame-traps.out /tmp/verify-antigame-traps.err
  if [ -f "$here/dx-audit.sh" ] && ! bash "$here/dx-audit.sh" "$root"; then
    failed=1
  fi
fi

if (( failed != 0 )); then
  exit 1
fi

# 6. Mechanical Defect-Inversion Proof (`--invert <cmd...>`, G3).
if (( ${#invert_cmd[@]} > 0 )); then
  src_diff=$(git diff "$base" -- 'crates/*/src/**')
  untracked_src=$(git ls-files --others --exclude-standard -- 'crates/*/src/**')
  if [ -z "$src_diff" ] && [ -z "$untracked_src" ]; then
    echo "error[defect-inversion]: no crates/*/src/** changes relative to $base to invert" >&2
    exit 1
  fi
  backup=$(mktemp -d)
  restore_src() {
    if [ -f "$backup/tracked.patch" ] && [ -s "$backup/tracked.patch" ]; then
      git checkout "$base" -- 'crates/*/src/**' >/dev/null 2>&1 || true
      git apply --whitespace=nowarn "$backup/tracked.patch"
    fi
    if [ -d "$backup/untracked" ]; then
      (cd "$backup/untracked" && find . -type f -exec cp --parents {} "$root/" \; 2>/dev/null ||
        python3 -c 'import os,shutil,sys
src,dst=sys.argv[1],sys.argv[2]
for dp,_,fs in os.walk(src):
    for f in fs:
        sp=os.path.join(dp,f)
        rp=os.path.relpath(sp,src)
        tp=os.path.join(dst,rp)
        os.makedirs(os.path.dirname(tp),exist_ok=True)
        shutil.copy2(sp,tp)' "$backup/untracked" "$root")
    fi
    rm -rf "$backup"
  }
  trap restore_src EXIT

  printf '%s\n' "$src_diff" > "$backup/tracked.patch"
  mkdir -p "$backup/untracked"
  while IFS= read -r uf; do
    [ -n "$uf" ] || continue
    mkdir -p "$backup/untracked/$(dirname "$uf")"
    cp -p "$uf" "$backup/untracked/$uf"
    rm -f "$uf"
  done <<< "$untracked_src"
  if [ -s "$backup/tracked.patch" ]; then
    git checkout "$base" -- 'crates/*/src/**'
  fi

  echo "verify-antigame[G3]: running command with crates/*/src/** reverted (MUST FAIL)..."
  set +e
  "${invert_cmd[@]}"
  inverted_rc=$?
  set -e
  if (( inverted_rc == 0 )); then
    echo "error[defect-inversion-failed]: command PASSED even after reverting crates/*/src/** — test is theatrical or bug was not reproduced!" >&2
    exit 1
  fi

  # Restore src/ and clear the emergency EXIT restore once restored cleanly.
  restore_src
  trap - EXIT

  echo "verify-antigame[G3]: running command with crates/*/src/** restored (MUST PASS)..."
  "${invert_cmd[@]}"
  echo "verify-antigame[G3]: defect inversion PASSED (reverted rc=$inverted_rc -> restored rc=0)"
fi

echo "verify-antigame: ok"
