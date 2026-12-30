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
  awk -v path="$f" -v sq="'" '
    { src = src $0 "\n" }
    END {
      n = length(src)
      clean = ""
      i = 1
      while (i <= n) {
        ch = substr(src, i, 1)
        ch2 = (i < n) ? substr(src, i + 1, 1) : ""

        # Line comment
        if (ch == "/" && ch2 == "/") {
          i += 2
          while (i <= n && substr(src, i, 1) != "\n") i++
          continue
        }

        # Nested block comment
        if (ch == "/" && ch2 == "*") {
          cdepth = 1
          i += 2
          while (i <= n && cdepth > 0) {
            c1 = substr(src, i, 1)
            c2 = (i < n) ? substr(src, i + 1, 1) : ""
            if (c1 == "/" && c2 == "*") { cdepth++; i += 2 }
            else if (c1 == "*" && c2 == "/") { cdepth--; i += 2 }
            else if (c1 == "\n") { clean = clean "\n"; i++ }
            else { i++ }
          }
          if (cdepth != 0) {
            printf "error[theatrical-test]: %s: unclosed block comment\n", path > "/dev/stderr"
            exit 1
          }
          clean = clean " "
          continue
        }

        # Raw string literal: r"...", r#"..."#, br#"..."#, cr#"..."#
        prev = (i > 1) ? substr(src, i - 1, 1) : ""
        raw_start = 0
        if ((ch == "r" && prev != sq && prev !~ /[A-Za-z0-9_]/) ||
            ((ch == "b" || ch == "c") && ch2 == "r" && prev != sq && prev !~ /[A-Za-z0-9_]/)) {
          k = (ch == "r") ? i + 1 : i + 2
          hashes = 0
          while (k <= n && substr(src, k, 1) == "#") { hashes++; k++ }
          if (k <= n && substr(src, k, 1) == "\"") {
            raw_start = 1
            k++
            closed_raw = 0
            while (k <= n) {
              rc = substr(src, k, 1)
              if (rc == "\n") clean = clean "\n"
              if (rc == "\"") {
                ok_h = 1
                for (h = 1; h <= hashes; h++) {
                  if (k + h > n || substr(src, k + h, 1) != "#") { ok_h = 0; break }
                }
                if (ok_h) {
                  k += hashes + 1
                  closed_raw = 1
                  break
                }
              }
              k++
            }
            if (!closed_raw) {
              printf "error[theatrical-test]: %s: unclosed raw string literal\n", path > "/dev/stderr"
              exit 1
            }
            clean = clean "\"\""
            i = k
          }
        }
        if (raw_start) continue

        # Normal double-quoted string literal
        if (ch == "\"") {
          i++
          closed_s = 0
          while (i <= n) {
            sc = substr(src, i, 1)
            if (sc == "\\") {
              if (i + 1 <= n && substr(src, i + 1, 1) == "\n") clean = clean "\n"
              i += 2
              continue
            }
            if (sc == "\n") clean = clean "\n"
            if (sc == "\"") { closed_s = 1; i++; break }
            i++
          }
          if (!closed_s) {
            printf "error[theatrical-test]: %s: unclosed string literal\n", path > "/dev/stderr"
            exit 1
          }
          clean = clean "\"\""
          continue
        }

        # Character literal and byte-character literal vs lifetime
        q_pos = 0
        if (ch == sq && prev !~ /[A-Za-z0-9_]/) {
          q_pos = i
        } else if (ch == "b" && ch2 == sq && prev != sq && prev !~ /[A-Za-z0-9_]/) {
          q_pos = i + 1
        }
        if (q_pos > 0) {
          q_next = (q_pos < n) ? substr(src, q_pos + 1, 1) : ""
          if (q_next == "\\") {
            k = q_pos + 3
            limit = (q_pos + 14 < n) ? q_pos + 14 : n
            found_q = 0
            while (k <= limit) {
              qc = substr(src, k, 1)
              if (qc == "\n") break
              if (qc == sq) { found_q = k; break }
              k++
            }
            if (found_q > 0) {
              clean = clean sq "a" sq
              i = found_q + 1
              continue
            }
          } else if (q_pos + 2 <= n && substr(src, q_pos + 2, 1) == sq && q_next != sq && q_next != "\n") {
            clean = clean sq "a" sq
            i = q_pos + 3
            continue
          }
        }

        clean = clean ch
        i++
      }

      # Pass 2: scan sanitized Rust token stream (including inside proptest! { ... })
      cn = length(clean)
      p = 1
      bad = 0
      saw_test = 0
      while (p <= cn) {
        c = substr(clean, p, 1)
        if (c ~ /[[:space:]]/) { p++; continue }

        # Attribute #[ ... ]
        if (c == "#" && p < cn && substr(clean, p + 1, 1) == "[") {
          bdepth = 1
          q = p + 2
          while (q <= cn && bdepth > 0) {
            bc = substr(clean, q, 1)
            if (bc == "[") bdepth++
            else if (bc == "]") bdepth--
            q++
          }
          if (bdepth != 0) {
            printf "error[theatrical-test]: %s: unclosed attribute bracket\n", path > "/dev/stderr"
            exit 1
          }
          attr_inner = substr(clean, p + 2, (q - 1) - (p + 2))
          if (attr_inner ~ /(^|[[:space:]]|::)test([[:space:]]*\(|[[:space:]]*$)/) {
            saw_test = 1
          }
          p = q
          continue
        }

        if (saw_test) {
          rest = substr(clean, p)
          if (match(rest, /^(pub([[:space:]]*\([^)]*\))?[[:space:]]+)?(async[[:space:]]+)?fn[[:space:]]+[A-Za-z0-9_]+/)) {
            header = substr(rest, 1, RLENGTH)
            fn_name = header
            sub(/.*fn[[:space:]]+/, "", fn_name)
            p += RLENGTH
            # Advance past parameters/return type/where-clause to opening `{` of fn body
            pdepth = 0
            sdepth = 0
            while (p <= cn) {
              fc = substr(clean, p, 1)
              if (fc == "(") pdepth++
              else if (fc == ")" && pdepth > 0) pdepth--
              else if (fc == "[") sdepth++
              else if (fc == "]" && sdepth > 0) sdepth--
              else if (fc == "{" && pdepth == 0 && sdepth == 0) break
              else if (fc == ";" && pdepth == 0 && sdepth == 0) { break }
              p++
            }
            if (p > cn || substr(clean, p, 1) != "{") {
              printf "error[theatrical-test]: %s: fn %s missing body brace\n", path, fn_name > "/dev/stderr"
              exit 1
            }
            bstart = p
            fdepth = 1
            p++
            while (p <= cn && fdepth > 0) {
              fc = substr(clean, p, 1)
              if (fc == "{") fdepth++
              else if (fc == "}") fdepth--
              p++
            }
            if (fdepth != 0) {
              printf "error[theatrical-test]: %s: fn %s has unclosed body brace\n", path, fn_name > "/dev/stderr"
              exit 1
            }
            body = substr(clean, bstart, p - bstart)
            has_weak = (body ~ /(^|[^A-Za-z0-9_])(prop_|debug_)?assert![[:space:]]*\([^;]*\.(is_ok|is_err)[[:space:]]*\([[:space:]]*\)/)
            has_strong = (body ~ /(^|[^A-Za-z0-9_])((prop_|debug_)?assert_(eq|ne)!|matches!|assert_(cancellation_safe|linear_budget|zero_retained))[[:space:]]*\(/)
            if (has_weak && !has_strong) {
              printf "error[theatrical-test]: %s: fn %s asserts only is_ok()/is_err() without exact value/variant assertion\n", path, fn_name > "/dev/stderr"
              bad = 1
            }
            saw_test = 0
            continue
          }
          saw_test = 0
        }

        # Advance one token or delimiter
        rest = substr(clean, p)
        if (match(rest, /^[A-Za-z0-9_]+/)) {
          p += RLENGTH
        } else {
          p++
        }
      }
      exit bad
    }
  ' "$f"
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
if [ -d crates ] && git grep -n --untracked 'mutants::skip' -- crates/ >/dev/null 2>&1; then
  echo "error[mutants-skip-banned]: #[mutants::skip] is forbidden in crates/:" >&2
  git grep -n --untracked 'mutants::skip' -- crates/ >&2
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
      while IFS= read -r -d '' rel_f; do
        rel_f=${rel_f#./}
        mkdir -p "$root/$(dirname -- "$rel_f")"
        cp -p "$backup/untracked/$rel_f" "$root/$rel_f"
      done < <(cd "$backup/untracked" && find . -type f -print0)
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
