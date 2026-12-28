#!/usr/bin/env bash
# Usage: trap-signals.sh [--strict] [repo-root]...
# Print the signal report of a cross-stack production trap hunt
# (.agents/skills/trap-hunt/SKILL.md) for one or more coupled repository
# roots (default .). It reads production .rs and .sql files only: it skips
# target/, .git/, .cache/, tests/, benches/, fuzz/ and examples/ directories,
# *_test.rs, *_tests.rs, tests.rs and test.rs files, files that only test
# builds include (design/test-files.sh), comments, and every item under
# #[cfg(test)], #[cfg(any(test, ...))] or #[cfg(all(..., test))]. Eight
# sections, one per systems-physics & anti-wrapper category, list each site as
# `[repo] path:line: snippet`; `[SIGNAL <category>:<name>]` lines mark the
# sites a trap hunt must disposition. Signals point a reviewer at code to read;
# they are not findings, so the report always exits 0.
# Rust attributes and struct bodies are matched within one line or a short
# bracket-balanced window, so an unusual layout can hide a site.
set -euo pipefail
export LC_ALL=C CDPATH=
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)

usage() {
  echo 'Usage: trap-signals.sh [--strict] [repo-root]...' >&2
  echo 'Scan the production .rs and .sql files of each root (default .) for trap-hunt signals.' >&2
  exit 2
}

strict=0
roots=()
options=1
for arg in "$@"; do
  if [ "$options" -eq 1 ]; then
    case $arg in
      --) options=0; continue ;;
      --strict) strict=1; continue ;;
      -h | --help) usage ;;
      -*)
        printf 'trap-signals: unknown option: %s\n' "$arg" >&2
        usage
        ;;
    esac
  fi
  if [ ! -d "$arg" ]; then
    printf 'trap-signals: absent repository root: %s\n' "$arg" >&2
    exit 2
  fi
  roots+=("$arg")
done
if [ "${#roots[@]}" -eq 0 ]; then
  roots=(.)
fi

work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
tab=$(printf '\t')

# One awk pass per root. Each line it prints is a tab-separated record:
# root index, category, kind (site or signal:<name>), path, line, snippet.
# Deadlines with a parsed duration go to the file named by `deadlines`; SQL
# table events (created, ttl, vacuumed, churned) go to the file named by
# `tables`, so the report correlates both across every root.
read -r -d '' scan_awk <<'AWK' || true
function trim(s) {
  gsub(/\t/, " ", s)
  sub(/^[[:space:]]+/, "", s)
  sub(/[[:space:]]+$/, "", s)
  if (length(s) > 160) s = substr(s, 1, 157) "..."
  return s
}
function emit(cat, kind, file, ln, text) {
  printf "%s\t%s\t%s\t%s\t%d\t%s\n", idx, cat, kind, file, ln, trim(text)
}
function site(cat, file, ln) { emit(cat, "site", file, ln, L[ln]) }
function signal(cat, name, file, ln, text) { emit(cat, "signal:" name, file, ln, text) }

# Index just past the bracket that closes the one opened before column `k`
# of `s`, or 0 when the line ends first.
function close_at(s, k,   nest, ch) {
  nest = 1
  for (; k <= length(s); k++) {
    ch = substr(s, k, 1)
    if (ch == "(" || ch == "[") nest++
    else if (ch == ")" || ch == "]") { nest--; if (nest == 0) return k + 1 }
  }
  return 0
}
# `s` without its not(...) groups.
function drop_not(s,   p, e) {
  while ((p = index(s, "not(")) > 0) {
    e = close_at(s, p + 4)
    if (e == 0) return substr(s, 1, p - 1)
    s = substr(s, 1, p - 1) substr(s, e)
  }
  return s
}
# Column of the closing `]` of a leading #[cfg(...)] or #![cfg(...)]
# attribute of `code` that compiles only under test (test, any(test, ...),
# all(..., test), outside any not(...)), else 0.
function cfg_test(code,   lead, e, inner) {
  if (!match(code, /^[[:space:]]*#!?\[cfg\(/)) return 0
  lead = RLENGTH
  e = close_at(code, lead + 1)
  if (e == 0 || substr(code, e, 1) != "]") return 0
  inner = drop_not(substr(code, lead + 1, e - lead - 2))
  gsub(/[[:space:]]+/, "", inner)
  if (inner == "test" || (inner ~ /^(any|all)\(/ && inner ~ /[(,]test[,)]/)) return e
  return 0
}

# Splits one Rust line into code without strings (CODE) and code with strings
# (TEXT). Block comments, multi-line strings and raw strings carry across lines
# in blk and str_close; each finished literal is appended to LIT[1..nlit] with
# its first and last lines, and LIT_GAP holds the code between it and the
# literal before it.
function strip_rs(line, n,   rest, pre, s, piece, p, hashes) {
  CODE = ""; TEXT = ""; rest = line
  gap = gap " "
  while (rest != "") {
    if (blk > 0) {
      if (!match(rest, /\/\*|\*\//)) return
      blk += (substr(rest, RSTART, 2) == "/*") ? 1 : -1
      rest = substr(rest, RSTART + 2)
      if (blk == 0) { CODE = CODE " "; TEXT = TEXT " " }
      continue
    }
    if (str_close != "") {
      p = 0
      if (str_close == "\"") {
        if (match(rest, /^([^"\\]|\\.)*"/)) { piece = substr(rest, 1, RLENGTH - 1); p = RLENGTH }
        else piece = rest
      } else if ((p = index(rest, str_close)) > 0) {
        piece = substr(rest, 1, p - 1); p += length(str_close) - 1
      } else piece = rest
      lit = lit piece; TEXT = TEXT piece
      if (p == 0) break
      CODE = CODE str_close; TEXT = TEXT str_close
      nlit++; LIT[nlit] = lit; LIT_LN[nlit] = lit_ln; LIT_END[nlit] = n
      str_close = ""; rest = substr(rest, p + 1)
      continue
    }
    if (!match(rest, /\/[\/*]|["']/)) { CODE = CODE rest; TEXT = TEXT rest; gap = gap rest; return }
    pre = substr(rest, 1, RSTART - 1); s = substr(rest, RSTART)
    CODE = CODE pre; TEXT = TEXT pre; gap = gap pre
    if (substr(s, 1, 2) == "//") return
    if (substr(s, 1, 2) == "/*") { blk = 1; rest = substr(s, 3); continue }
    if (substr(s, 1, 1) == "'") {
      if (match(s, /^'\\''/) || match(s, /^'\\[^']+'/) || match(s, /^'[^\\']'/)) {
        CODE = CODE "''"; TEXT = TEXT substr(s, 1, RLENGTH); rest = substr(s, RLENGTH + 1)
      } else { CODE = CODE "'"; TEXT = TEXT "'"; rest = substr(s, 2) }
      continue
    }
    str_close = "\""
    if (match(pre, /(^|[^A-Za-z0-9_])b?r#*$/)) {
      hashes = pre
      sub(/^.*r/, "", hashes)
      str_close = "\"" hashes
    }
    CODE = CODE "\""; TEXT = TEXT "\""; lit = ""; lit_ln = n
    LIT_GAP[nlit + 1] = gap; gap = ""
    rest = substr(s, 2)
  }
  if (str_close != "") lit = lit "\n"
}

# Reads one file into L[1..N] (comments removed, strings kept) and C[1..N]
# (comments removed, string contents emptied); line numbers stay those of the
# file, and SK[n] marks the lines of test-only items, which stay empty.
function load(file,   line, n, skip, opened, depth, whole, rest, o, c, sql, e, r) {
  n = 0; skip = 0; whole = 0; sql = (file ~ /\.sql$/)
  blk = 0; str_close = ""; nlit = 0; gap = ""
  split("", SK)
  while ((getline line < file) > 0) {
    n++
    if (sql) {
      sub(/--.*$/, "", line)
      L[n] = line; C[n] = line
      continue
    }
    strip_rs(line, n)
    if (whole) { L[n] = ""; C[n] = ""; SK[n] = 1; continue }
    rest = CODE
    if (!skip && (e = cfg_test(CODE)) > 0) {
      if (CODE ~ /^[[:space:]]*#!/) { whole = 1; L[n] = ""; C[n] = ""; SK[n] = 1; continue }
      skip = 1; opened = 0; depth = 0
      rest = substr(CODE, e + 1)
    }
    if (skip) {
      o = gsub(/[{]/, "{", rest)
      c = gsub(/[}]/, "}", rest)
      if (o > 0) opened = 1
      depth += o - c
      if (opened) { if (depth <= 0) skip = 0 }
      else {
        r = rest
        while (gsub(/\([^()]*\)|\[[^]]*\]/, "", r) > 0) {}
        if (r ~ /;/) skip = 0
      }
      L[n] = ""; C[n] = ""; SK[n] = 1
      continue
    }
    L[n] = TEXT; C[n] = CODE
  }
  close(file)
  N = n
}

# Forward builder chain of a constructor call starting at column `e` (just after
# its opening `(`): climbs out of the constructor's `(...)` and reads chained
# `.method(...)` calls until an enclosing `,`, `;`, `)` or `}` at nest 0.
function builder_chain(i, e,   text, j, k, ch, nest, lines, line, done) {
  text = "("; nest = 1; done = 0; lines = 0
  for (j = i; j <= N && !done && lines < 40; j++) {
    line = C[j]
    k = (j == i) ? e : 1
    for (; k <= length(line); k++) {
      ch = substr(line, k, 1)
      if (ch == "(" || ch == "[" || ch == "{") { nest++; text = text ch }
      else if (ch == ")" || ch == "]" || ch == "}") {
        if (nest > 0) { nest--; text = text ch }
        else { done = 1; break }
      } else if ((ch == "," || ch == ";") && nest == 0) { done = 1; break }
      else text = text ch
    }
    text = text " "
    lines++
  }
  return text
}

# Text inside the bracket opened just before column `e` of line `i`, up to its
# matching close (at most 20 lines).
function body_at(i, e,   text, j, k, ch, nest, line) {
  text = ""; nest = 0
  for (j = i; j <= N && j < i + 20; j++) {
    line = C[j]
    k = (j == i) ? e : 1
    for (; k <= length(line); k++) {
      ch = substr(line, k, 1)
      if (ch == "(" || ch == "[" || ch == "{") nest++
      else if (ch == ")" || ch == "]" || ch == "}") { if (nest == 0) return text; nest-- }
      text = text ch
    }
    text = text " "
  }
  return text
}
# Splits a field list at top-level commas: sets FIELD1 and returns the count
# of non-blank fields.
function fields(body,   k, ch, nest, cur, count) {
  gsub(/#\[[^]]*\]/, "", body)
  count = 0; nest = 0; cur = ""; FIELD1 = ""
  for (k = 1; k <= length(body) + 1; k++) {
    ch = (k <= length(body)) ? substr(body, k, 1) : ","
    if (ch == "<" || ch == "(" || ch == "[" || ch == "{") nest++
    else if (ch == ">" || ch == ")" || ch == "]" || ch == "}") nest--
    if (ch == "," && nest <= 0) {
      if (cur ~ /[^[:space:]]/) { count++; if (count == 1) FIELD1 = cur }
      cur = ""
    } else cur = cur ch
  }
  return count
}

function crate_of(f,   c) {
  c = f
  if (c ~ /^src\//) return "."
  if (sub(/\/src\/.*$/, "", c)) return c
  if (sub(/\/[^\/]*$/, "", c)) return c
  return "."
}
function bare(nm) { gsub(/["`\\]/, "", nm); sub(/^.*\./, "", nm); return nm }
function digits(s) { gsub(/[^0-9]/, "", s); return s + 0 }

# Milliseconds of the first duration literal on a lower-cased line, or -1.
function duration_ms(low,   unit, n) {
  if (match(low, /from_secs\([[:space:]]*[0-9_]+/)) return digits(substr(low, RSTART, RLENGTH)) * 1000
  if (match(low, /from_millis\([[:space:]]*[0-9_]+/)) return digits(substr(low, RSTART, RLENGTH))
  if (match(low, /from_micros\([[:space:]]*[0-9_]+/)) return digits(substr(low, RSTART, RLENGTH)) / 1000
  if (match(low, /from_mins\([[:space:]]*[0-9_]+/)) return digits(substr(low, RSTART, RLENGTH)) * 60000
  if (match(low, /from_hours\([[:space:]]*[0-9_]+/)) return digits(substr(low, RSTART, RLENGTH)) * 3600000
  if (match(low, /'[0-9]+[[:space:]]*(us|ms|s|min|h|d)'/)) {
    unit = substr(low, RSTART, RLENGTH); n = digits(unit)
    if (unit ~ /us'$/) return n / 1000
    if (unit ~ /ms'$/) return n
    if (unit ~ /min'$/) return n * 60000
    if (unit ~ /h'$/) return n * 3600000
    if (unit ~ /d'$/) return n * 86400000
    return n * 1000
  }
  if (match(low, /_timeout[[:space:]]*(=|to)[[:space:]]*[0-9]+/)) return digits(substr(low, RSTART, RLENGTH))
  return -1
}
# A deadline call can wrap: lines ending in `(` take the next line, up to three.
function deadline(file, ln,   t, j, low, cls, ms) {
  t = L[ln]
  for (j = ln; t ~ /\([[:space:]]*$/ && j < ln + 3 && j < N; j++) t = t " " trim(L[j + 1])
  low = tolower(t)
  if (low ~ /statement_timeout|(^|[^a-z0-9_])lock_timeout|idle_in_transaction_session_timeout|acquire_timeout/) cls = "inner"
  else if (low ~ /request_timeout|call_timeout/) cls = "outer"
  else return
  ms = duration_ms(low)
  if (ms < 0) return
  printf "%s\t%s\t%s\t%s\t%d\t%s\n", idx, cls, ms, file, ln, trim(t) >> deadlines
}

function table_event(event, nm, file, ln, text) {
  printf "%s\t%s\t%s\t%s\t%d\t%s\n", idx, event, bare(nm), file, ln, trim(text) >> tables
}
# Every DML statement that leaves dead tuples behind: DELETE, UPDATE, and an
# INSERT ... ON CONFLICT ... DO UPDATE upsert.
function note_churn(file, ln, s,   nm, rest) {
  rest = s
  while (match(rest, /delete from (only )?[a-z0-9_."{}`]+/)) {
    nm = substr(rest, RSTART, RLENGTH)
    sub(/^delete from (only )?/, "", nm)
    table_event("churned", nm, file, ln, "DELETE FROM")
    rest = substr(rest, RSTART + RLENGTH)
  }
  rest = s
  gsub(/do update/, "do_update", rest)
  while (match(rest, /(^|[^a-z0-9_])update (only )?[a-z0-9_."{}`]+ (as )?([a-z0-9_]+ )?set /)) {
    nm = substr(rest, RSTART, RLENGTH)
    sub(/^[^u]*update (only )?/, "", nm)
    sub(/ .*$/, "", nm)
    table_event("churned", nm, file, ln, "UPDATE")
    rest = substr(rest, RSTART + RLENGTH)
  }
  if (match(s, /insert into [a-z0-9_."{}`]+/) && s ~ /on conflict.* do update/) {
    nm = substr(s, RSTART, RLENGTH)
    sub(/^insert into /, "", nm)
    table_event("churned", nm, file, ln, "INSERT ... ON CONFLICT DO UPDATE")
  }
}

function sql_add(piece, i) {
  if (st_ct == 0 && piece ~ /create[[:space:]]+(unlogged[[:space:]]+)?table/) st_ct = i
  if (st_ln == 0 && piece ~ /[^[:space:]]/) st_ln = i
  st = st " " piece
}
# The statement in `st` names a vacuum-tuned table only when it sets
# autovacuum_vacuum_scale_factor and does not turn autovacuum off.
function sql_finish(file,   s, nm, tuned) {
  s = st
  gsub(/[[:space:]]+/, " ", s)
  tuned = (s ~ /autovacuum_vacuum_scale_factor/ && s !~ /autovacuum_enabled ?= ?'?(false|off|no|0)'?([^a-z0-9_.]|$)/)
  if (st_ct > 0 && match(s, /create (unlogged )?table (if not exists )?[a-z0-9_."{}`]+/)) {
    nm = substr(s, RSTART, RLENGTH)
    sub(/^create (unlogged )?table (if not exists )?/, "", nm)
    table_event("created", nm, file, st_ct, L[st_ct])
    if (s ~ /expires_at/) table_event("ttl", nm, file, st_ct, "expires_at")
    if (s ~ /\) ?with ?\(/ && tuned) table_event("vacuumed", nm, file, st_ct, "WITH")
  }
  if (match(s, /alter table (if exists )?(only )?[a-z0-9_."{}`]+ /)) {
    nm = substr(s, RSTART, RLENGTH)
    sub(/^alter table (if exists )?(only )?/, "", nm)
    sub(/ $/, "", nm)
    if (s ~ / set ?\(/ && tuned) table_event("vacuumed", nm, file, st_ln, "SET")
    if (s ~ / add .*expires_at/) table_event("ttl", nm, file, st_ln, "expires_at")
  }
  if (st_ln > 0) note_churn(file, st_ln, s)
  st = ""; st_ct = 0; st_ln = 0
}
# Feeds one lower-cased SQL line into the statement in `st`.
function sql_feed(file, text, ln,   p) {
  sub(/--.*$/, "", text)
  while ((p = index(text, ";")) > 0) {
    sql_add(substr(text, 1, p - 1), ln)
    sql_finish(file)
    text = substr(text, p + 1)
  }
  sql_add(text, ln)
}

function scan_sql(file,   i, t, low) {
  for (i = 1; i <= N; i++) {
    t = L[i]; low = tolower(t)
    if (low ~ /create (unlogged )?table|create (unique )?index|alter table.*set ?\(|autovacuum_|pg_current_snapshot|pg_snapshot_xmin|pg_advisory_xact_lock|set_config|delete from|on conflict/) site("storage-physics", file, i)
    if (low ~ /expires_at/) site("ttl-and-cas", file, i)
    if (low ~ /timeout\(|acquire_timeout|statement_timeout|(^|[^a-z0-9_])lock_timeout|idle_in_transaction_session_timeout|request_timeout|call_timeout/) {
      site("timeout-chain", file, i)
      deadline(file, i)
    }
  }
  st = ""; st_ct = 0; st_ln = 0
  for (i = 1; i <= N; i++) sql_feed(file, tolower(L[i]), i)
  sql_finish(file)
}

# SQL in Rust string literals: a literal that starts on the line after the last
# one ended, with no `;`, `{` or `}` between them, joins its text, so a
# statement split across `concat!` pieces or a multi-line literal reads as one.
function scan_rs_sql(file,   k, j, parts, ln, last, text) {
  st = ""; st_ct = 0; st_ln = 0; last = -1
  for (k = 1; k <= nlit; k++) {
    if (LIT_LN[k] in SK) continue
    if (last >= 0 && (LIT_LN[k] > last + 1 || LIT_GAP[k] ~ /[;{}]/)) sql_finish(file)
    text = tolower(LIT[k])
    gsub(/\\[nrt]/, " ", text)
    gsub(/\\"/, "\"", text)
    parts = split(text, piece_of, "\n")
    for (j = 1; j <= parts; j++) {
      ln = LIT_LN[k] + j - 1
      sub(/\\$/, "", piece_of[j])
      sql_feed(file, piece_of[j], ln)
    }
    last = LIT_END[k]
  }
  sql_finish(file)
}

function scan_rs(file,   i, j, win, t, raw, low, crate, f_ttl, f_absent, f_call, f_decl, f_proj, f_status, f_table, f_read, f_answer, f_limiter, f_bounded, f_flow_calls, f_stash_role, f_stash_bypass, f_val_stash, f_val_stash_sync, f_job_keys, is_use, chained, chain, nf, pub_trait_depth) {
  f_ttl = 0; f_absent = 0; f_call = 0; f_decl = 0; f_status = 0; f_table = 0; f_read = 0; f_answer = 0; f_limiter = 0; f_bounded = 0
  f_flow_calls = 0; f_stash_role = 0; f_stash_bypass = 0; f_val_stash = 0; f_val_stash_sync = 0
  f_job_keys = (file ~ /durable\/job\/keys\.rs$/)
  for (i = 1; i <= N; i++) {
    t = C[i]
    if (t ~ /ExpiryTick|expires_at/) f_ttl = 1
    if (t ~ /ExpectedEntry::Absent([^A-Za-z0-9_]|$)/) f_absent = 1
    if (t ~ /\.projected_table/) f_call = 1
    if (t ~ /TableProjection/) f_decl = 1
    if (t ~ /ReadOnlyStateTable/) f_read = 1
    if (t !~ /^[[:space:]]*(pub(\([^)]*\))?[[:space:]]+)?use[[:space:]]/ && t ~ /ProjectionStatus::Live|\.status\(\)|\.catch_up\(/) f_status = 1
    if (t ~ /StateTable/) f_table = 1
    if (t ~ /(^|[^A-Za-z0-9_])(Actor)?Answer([^A-Za-z0-9_]|$)/) f_answer = 1
    if (t ~ /BlockingLimiter/) f_limiter = 1
    if (t ~ /sync_channel|MailboxCapacity|NonZeroUsize|BlockingConfig/) f_bounded = 1
    if (t ~ /FlowCalls/) f_flow_calls = 1
    if (t ~ /enum[[:space:]]+StashRole/) f_stash_role = 1
    if (t ~ /(^|[^A-Za-z0-9_])Bypass([^A-Za-z0-9_]|$)|bypass_stash/) f_stash_bypass = 1
    if (t ~ /fn[[:space:]]+validate_stash/) f_val_stash = 1
    if (t ~ /AnswerShape::Immediate|is_shared_receiver/) f_val_stash_sync = 1
  }
  pub_trait_depth = 0
  # A projected read table: acquired with .projected_table, or declared by a
  # TableProjection in a file that holds a ReadOnlyStateTable.
  f_proj = (f_call || (f_decl && f_read))
  crate = crate_of(file)
  for (i = 1; i <= N; i++) {
    t = C[i]
    raw = L[i]
    if (t == "" && raw == "") continue
    low = tolower(raw)
    is_use = (t ~ /^[[:space:]]*(pub(\([^)]*\))?[[:space:]]+)?use[[:space:]]/)
    # ActorAnswer::then and ::pipe take a future or a limit first, never a
    # closure as bool::then and FutureExt::then do.
    chained = f_answer && t ~ /\.(then|pipe)\(/ && t !~ /\.(then|pipe)\([[:space:]]*(move[[:space:]]+)?\|/

    if (t ~ /StoreConfig|StoreFaultEscalation|StateTableHosting|ProjectionHosting|ProjectionSinkHosting|TableProjectionHosting|SagaHosting|\.fault_escalation\(|\.max_state_bytes\(|ProjectionOwner::|TableProjectionOwner::|ProjectionSchemaPolicy::/) site("fault-domain", file, i)
    if (match(t, /(^|[^A-Za-z0-9_])StateTableHosting(::<[^()]*>)?::(new|default)\(/)) {
      chain = builder_chain(i, RSTART + RLENGTH)
      if (chain !~ /\.fault_escalation\(/) signal("fault-domain", "default-escalation", file, i, raw)
    }
    if (match(t, /(^|[^A-Za-z0-9_])ProjectionHosting(::<[^()]*>)?::new\(/)) {
      chain = builder_chain(i, RSTART + RLENGTH)
      if (chain !~ /\.max_state_bytes\(/) signal("fault-domain", "unbounded-ram-projection", file, i, raw)
    }

    if (t ~ /impl StateTableSchema|ExpiryTick|expires_at|scan_expired|ExpectedEntry::(Absent|Present|Revision)/ || (f_table && t ~ /\.(get|scan|commit)\(/)) site("ttl-and-cas", file, i)
    if (f_ttl && f_absent && t ~ /ExpectedEntry::Absent([^A-Za-z0-9_]|$)/ && t !~ /\.map_or\(ExpectedEntry::Absent,[[:space:]]*ExpectedEntry::Revision\)/) signal("ttl-and-cas", "absent-on-ttl-module", file, i, raw)

    if (t ~ /ReadOnlyStateTable|ProjectionRef|SinkRef|SagaRef|\.projected_table|\.table_projection|\.catch_up\(|ProjectionStatus::/ || (f_proj && t ~ /\.status\(\)/)) site("read-side-security", file, i)
    if (f_proj && !f_status && t ~ /\.(get|scan)\(/ && t !~ /\.(get|scan)\([[:space:]]*\)/) signal("read-side-security", "unverified-projected-table-read", file, i, raw)

    if (t ~ /Answer::then|Answer::pipe|Answer::effect|respond_async|\.workers\(|\.keyed_workers[(:]|\.backlog\(|\.shed_on_full\(\)/ || chained) site("turn-and-pool", file, i)
    if (t ~ /Answer::then|respond_async/ || (chained && t ~ /\.then\(/)) signal("turn-and-pool", "non-reentrant-async-turn", file, i, raw)
    if (t ~ /\.workers\(|\.keyed_workers[(:]/ && !(crate in workers_at)) workers_at[crate] = file ":" i
    if (t ~ /Answer::pipe/ || (chained && t ~ /\.pipe\(/)) { pipes++; pipe_crate[pipes] = crate; pipe_file[pipes] = file; pipe_ln[pipes] = i; pipe_txt[pipes] = raw }

    if (t ~ /BlockingLimiter|blocking::run|spawn_blocking|thread::spawn|thread::Builder|BlockingConfig|max_open_scans|scan_batch_rows|scan_batch_bytes|rustix::event::poll/) site("blocking-sidecar", file, i)
    if (!is_use && ((!f_limiter && t ~ /blocking::run\(|spawn_blocking\(/) || (!f_bounded && t ~ /thread::spawn\(|thread::Builder/))) signal("blocking-sidecar", "unbounded-blocking-work", file, i, raw)

    if (raw ~ /Duration::from_|timeout\(|acquire_timeout|statement_timeout|(^|[^a-z0-9_])lock_timeout|idle_in_transaction_session_timeout|request_timeout|call_timeout|catch_up\(/) {
      site("timeout-chain", file, i)
      deadline(file, i)
    }

    if (raw ~ /\.keyspace\(|KeyspaceCreateOptions|max_memtable_size|filter_policy|compaction_strategy|with_l0_threshold|with_table_target_size|open_export_session|pg_current_snapshot|pg_snapshot_xmin|pg_advisory_xact_lock|set_config|autovacuum_/ || low ~ /create (unlogged )?table|create (unique )?index|delete from|on conflict/) site("storage-physics", file, i)
    if (f_job_keys && !is_use && t ~ /(^|[^A-Za-z0-9_])(projected_table_key|store_scoped_key)\(/) {
      site("storage-physics", file, i)
      signal("storage-physics", "default-family-in-queue-key", file, i, raw)
    }

    if (t ~ /PriorAttempt::|AttemptEnd::/) site("fact-conservation", file, i)
    if (t ~ /AttemptEnd::Failed|JobOutcome::(Retry|Discard)/) {
      win = t
      for (j = i + 1; j <= N && j <= i + 3; j++) win = win " " C[j]
      if (win ~ /self\.(retry|settled)\([^;]*PriorAttempt::Resolved/) {
        signal("fact-conservation", "prior-uncertainty-cleared", file, i, raw)
      }
    }
    if (t ~ /WireJobReplyOutcome::(Uncertain|TransportAccepted)/) {
      win = t
      for (j = i + 1; j <= N && j <= i + 3; j++) win = win " " C[j]
      if (win ~ /JobOutcome::Retry/) {
        signal("fact-conservation", "prior-uncertainty-cleared", file, i, raw)
      }
    }
    if (file ~ /durable\/job\/digest\.rs$/ && t ~ /fn[[:space:]]+job_id/) {
      win = t
      for (j = i + 1; j <= N && j <= i + 14; j++) {
        if (C[j] ~ /match[[:space:]]+origin[[:space:]]*\{/ && j > i + 6) break
        win = win " " C[j]
      }
      if (win !~ /queue\.as_str\(\)/) {
        signal("fact-conservation", "queue-omitted-from-job-id", file, i, raw)
      }
    }

    # [turn-and-pool] macro turn/batch invariants.
    if (f_val_stash && !f_val_stash_sync && t ~ /fn[[:space:]]+validate_stash/) {
      site("turn-and-pool", file, i)
      signal("turn-and-pool", "unstash-allows-async", file, i, raw)
    }
    if (file ~ /batch\.rs$/ && t ~ /asyncness\.is_some\(\)/) {
      win = t
      for (j = i + 1; j <= N && j <= i + 2; j++) win = win " " C[j]
      if (win ~ /asyncness\.is_some\(\)[[:space:]]*\|\|[[:space:]]*is_shared_receiver/) {
        site("turn-and-pool", file, i)
        signal("turn-and-pool", "sync-only-batch", file, i, raw)
      }
    }

    # [api-ergonomics]: viral lifetimes on public async traits, opaque MessageOf closures, stash lockout.
    if (t ~ /(^|[^A-Za-z0-9_])pub[[:space:]]+trait[[:space:]]+[A-Za-z0-9_]+/) {
      pub_trait_depth = 1
    } else if (pub_trait_depth > 0) {
      if (t ~ /\{/) pub_trait_depth++
      if (t ~ /\}/) { pub_trait_depth--; if (pub_trait_depth <= 0) pub_trait_depth = 0 }
    }
    if (pub_trait_depth > 0 && t ~ /fn[[:space:]]+[A-Za-z0-9_]+[[:space:]]*<'[A-Za-z0-9_]+/) {
      win = t
      for (j = i + 1; j <= N && j <= i + 6; j++) {
        win = win " " C[j]
        if (C[j] ~ /;|\{/) break
      }
      if (win ~ /impl[[:space:]]+Future</ && win ~ /&'[A-Za-z0-9_]+[[:space:]]+[A-Za-z0-9_]+<'[A-Za-z0-9_]+/) {
        site("api-ergonomics", file, i)
        signal("api-ergonomics", "viral-trait-lifetime", file, i, raw)
      }
    }
    if (!is_use && t ~ /Fn\(&MessageOf</) {
      site("api-ergonomics", file, i)
      if (!f_flow_calls) {
        signal("api-ergonomics", "opaque-message-closure", file, i, raw)
      }
    }
    if (f_stash_role && !f_stash_bypass && t ~ /enum[[:space:]]+StashRole/) {
      site("api-ergonomics", file, i)
      signal("api-ergonomics", "stash-without-bypass", file, i, raw)
    }

    if (t ~ /impl(<[^>]*>)?[[:space:]]+((core|std)::ops::)?Deref([[:space:]]+for|[<[:space:]]|$)/) {
      site("anti-wrapper", file, i)
      signal("anti-wrapper", "deref-delegation", file, i, raw)
    }
    if (t ~ /(Arc|Box)<dyn[[:space:]]+/ && t !~ /(Arc|Box)<dyn[[:space:]]+(::)?((core|std)::error::)?Error([^A-Za-z0-9_]|$)/) {
      site("anti-wrapper", file, i)
      signal("anti-wrapper", "dyn-port-shim", file, i, raw)
    }
    if (match(t, /(^|[^A-Za-z0-9_])struct[[:space:]]+[A-Za-z0-9_]+[[:space:]]*(<[^>]*>)?[[:space:]]*[({]/)) {
      nf = fields(body_at(i, RSTART + RLENGTH))
      if ((substr(t, RSTART + RLENGTH - 1, 1) == "(" && FIELD1 ~ "^[[:space:]]*(pub(\\([^)]*\\))?[[:space:]]+)?([A-Za-z0-9_]+::)*" wrapped) \
        || (nf == 1 && FIELD1 ~ "^[[:space:]]*(pub(\\([^)]*\\))?[[:space:]]+)?[A-Za-z0-9_]+[[:space:]]*:[[:space:]]*([A-Za-z0-9_]+::)*" wrapped)) {
        site("anti-wrapper", file, i)
        signal("anti-wrapper", "first-party-wrapper", file, i, raw)
      }
    }
  }
  scan_rs_sql(file)
}

BEGIN {
  pipes = 0
  wrapped = "(Entities|EntityRef|ReadOnlyEntities|ReadOnlyEntityRef|StateTable|ReadOnlyStateTable|ProjectionRef|SinkRef|SagaRef|ActorRef|RemoteRef|FjallStore|PostgresStore|InMemoryStore)([^A-Za-z0-9_]|$)"
  while ((getline path < list) > 0) {
    load(path)
    if (path ~ /\.sql$/) scan_sql(path)
    else scan_rs(path)
  }
  close(list)
  for (k = 1; k <= pipes; k++) {
    if (pipe_crate[k] in workers_at) {
      signal("turn-and-pool", "piped-slot-lease", pipe_file[k], pipe_ln[k], pipe_txt[k] " (same crate declares a worker pool at " workers_at[pipe_crate[k]] ")")
    }
  }
}
AWK

# Prints the sections from the root table, the deadlines sorted by duration,
# the SQL table events and the records sorted by root, path and line.
read -r -d '' report_awk <<'AWK' || true
function where(i, f, ln) { return "[" label[i] "] " f ":" ln }
function add_signal(cat, text) { ng[cat]++; sigs[cat, ng[cat]] = text }
BEGIN {
  FS = "\t"
  ncat = split("fault-domain ttl-and-cas read-side-security turn-and-pool blocking-sidecar timeout-chain storage-physics anti-wrapper fact-conservation api-ergonomics", cats, " ")
  title["fault-domain"] = "Store, Table, Projection & Saga Fault-Escalation Matrix"
  title["ttl-and-cas"] = "Physical-Row TTL, Lazy-Expiry & CAS Precondition Surface"
  title["read-side-security"] = "Projection Watermark, Rebuild & Fail-Closed Reader Surface"
  title["turn-and-pool"] = "Actor Turn Blocking, Piped Continuations & Worker-Slot Leases"
  title["blocking-sidecar"] = "Blocking Sidecars, OS Threads & Admission Caps"
  title["timeout-chain"] = "Cross-Boundary Deadline & Session Guard Inventory"
  title["storage-physics"] = "SQL Migrations, MVCC Cutoffs & LSM Keyspace Compaction Surface"
  title["anti-wrapper"] = "Pass-Through Wrappers, Deref Delegation & Dynamic Port Shims"
  title["fact-conservation"] = "Law-2 Authoritative-Fact & Monotonic-Uncertainty Conservation"
  title["api-ergonomics"] = "Public Trait Lifetimes, Macro Projections & Abstraction Cliffs"
  outer_ms = -1
}
FILENAME == ARGV[1] { label[$1] = $2; path[$1] = $3; files[$1] = $4; roots++; next }
FILENAME == ARGV[2] {
  nd++
  d_line[nd] = "[deadline] " $3 "ms " $2 " " where($1, $4, $5) ": " $6
  d_cls[nd] = $2; d_ms[nd] = $3 + 0; d_where[nd] = where($1, $4, $5); d_txt[nd] = $6
  if ($2 == "outer" && (outer_ms < 0 || $3 + 0 < outer_ms)) { outer_ms = $3 + 0; outer_where = where($1, $4, $5) }
  next
}
FILENAME == ARGV[3] {
  nm = $3
  if ($2 == "created" && !(nm in t_created)) { nt++; t_order[nt] = nm; t_created[nm] = where($1, $4, $5); t_txt[nm] = $6 }
  else if ($2 == "ttl") t_ttl[nm] = 1
  else if ($2 == "vacuumed") t_vac[nm] = 1
  else if ($2 == "churned" && !(nm in t_churn)) t_churn[nm] = $6 " at " where($1, $4, $5)
  next
}
{
  line = where($1, $4, $5) ": " $6
  if ($3 == "site") { ns[$2]++; sites[$2, ns[$2]] = line }
  else add_signal($2, "[SIGNAL " $2 ":" substr($3, 8) "] " line)
}
END {
  printf "trap-signals: %d root(s)\n", roots
  for (i = 0; i < roots; i++) printf "  [%s] %s (%d production files)\n", label[i], path[i], files[i]
  max_acq_ms = 0; max_stmt_ms = 0
  for (k = 1; k <= nd; k++) {
    if (d_cls[k] == "inner" && outer_ms >= 0 && d_ms[k] >= outer_ms) {
      add_signal("timeout-chain", "[SIGNAL timeout-chain:deadline-inversion] " d_where[k] ": " d_txt[k] " (" d_ms[k] "ms >= shortest outer deadline " outer_ms "ms at " outer_where ")")
    }
    if (d_cls[k] == "inner" && d_ms[k] <= 60000) {
      low_txt = tolower(d_txt[k])
      if (low_txt ~ /acquire_timeout/ && d_ms[k] > max_acq_ms) { max_acq_ms = d_ms[k]; max_acq_where = d_where[k] }
      if (low_txt ~ /statement_timeout/ && d_ms[k] > max_stmt_ms) { max_stmt_ms = d_ms[k]; max_stmt_where = d_where[k] }
    }
  }
  if (outer_ms >= 0 && max_acq_ms > 0 && max_stmt_ms > 0 && (max_acq_ms + max_stmt_ms) >= outer_ms) {
    add_signal("timeout-chain", "[SIGNAL timeout-chain:serial-deadline-sum-inversion] " max_acq_where " + " max_stmt_where ": acquire_timeout (" max_acq_ms "ms) + statement_timeout (" max_stmt_ms "ms) = " (max_acq_ms + max_stmt_ms) "ms >= shortest outer deadline " outer_ms "ms at " outer_where)
  }
  for (k = 1; k <= nt; k++) {
    nm = t_order[k]
    if (nm in t_vac) continue
    if (nm in t_ttl) why = "expires_at column"
    else if (nm in t_churn) why = t_churn[nm]
    else continue
    add_signal("storage-physics", "[SIGNAL storage-physics:table-missing-autovacuum] " t_created[nm] ": " t_txt[nm] " (" why "; no autovacuum_vacuum_scale_factor)")
  }
  total = 0
  for (c = 1; c <= ncat; c++) {
    cat = cats[c]
    printf "\n== [%s] %s ==\n", cat, title[cat]
    for (k = 1; k <= ns[cat]; k++) print sites[cat, k]
    if (cat == "timeout-chain") for (k = 1; k <= nd; k++) print d_line[k]
    for (k = 1; k <= ng[cat]; k++) print sigs[cat, k]
    printf "-- [%s] %d sites, %d signals\n", cat, ns[cat], ng[cat]
    total += ng[cat]
  }
  print "\n== summary =="
  for (c = 1; c <= ncat; c++) printf "%s: %d sites, %d signals\n", cats[c], ns[cats[c]], ng[cats[c]]
  printf "trap-signals: %d signals across %d root(s); disposition every [SIGNAL ...] line (.agents/skills/trap-hunt/SKILL.md)\n", total, roots
}
AWK

: > "$work/records"
: > "$work/deadlines"
: > "$work/tables"
: > "$work/roots"
used_labels=' '
ordinal=0
for root in "${roots[@]}"; do
  abs=$(cd -- "$root" && pwd -P)
  base=${abs##*/}
  [ -n "$base" ] || base=/
  label=$base
  n=2
  while [[ $used_labels == *" $label "* ]]; do
    label="$base#$n"
    n=$((n + 1))
  done
  used_labels="$used_labels$label "

  (
    cd -- "$abs"
    find . \( -type d \( -name target -o -name .git -o -name .cache -o -name tests -o -name benches -o -name fuzz -o -name examples \) \) -prune \
      -o -type f \( -name '*.rs' -o -name '*.sql' \) ! -name '*_test.rs' ! -name tests.rs ! -name test.rs -print
  ) | sed 's|^\./||' | sort > "$work/found"
  (cd -- "$abs" && awk '/[.]rs$/' "$work/found" | tr '\n' '\0' | bash "$here/design/test-files.sh" | tr '\0' '\n') > "$work/test-files"
  awk 'FILENAME == ARGV[1] { test[$0] = 1; next } !($0 in test)' \
    "$work/test-files" "$work/found" > "$work/files.$ordinal"
  count=$(wc -l < "$work/files.$ordinal" | tr -d '[:space:]')
  printf '%s\t%s\t%s\t%s\n' "$ordinal" "$label" "$abs" "$count" >> "$work/roots"

  (cd -- "$abs" && awk -v idx="$ordinal" -v list="$work/files.$ordinal" -v deadlines="$work/deadlines" -v tables="$work/tables" "$scan_awk") >> "$work/records"
  ordinal=$((ordinal + 1))
done

sort -u -t "$tab" -k1,1n -k4,4 -k5,5n -k2,2 -k3,3 -k6 "$work/records" > "$work/records.sorted"
sort -u -t "$tab" -k3,3n -k1,1n -k4,4 -k5,5n -k2,2 -k6 "$work/deadlines" > "$work/deadlines.sorted"
sort -u -t "$tab" -k1,1n -k4,4 -k5,5n -k2,2 -k3,3 -k6 "$work/tables" > "$work/tables.sorted"
awk "$report_awk" "$work/roots" "$work/deadlines.sorted" "$work/tables.sorted" "$work/records.sorted" > "$work/report"
cat "$work/report"
if [ "$strict" -eq 1 ]; then
  # Exclude test-helper crates (`store-testing`), internal projected-table wrapper
  # impl (`durable/table_projection.rs`), append-only event table migration backfill
  # (`1_events.sql`), and explicitly allowlisted topology/error dyn boundaries.
  hard_signals=$(
    grep '^\[SIGNAL ' "$work/report" |
      grep -Ev '^\[SIGNAL turn-and-pool:(non-reentrant-async-turn|piped-slot-lease)\]' |
      grep -Ev '\[mnesis\] crates/store(-testing)?/src/table' |
      grep -Ev '^\[SIGNAL read-side-security:unverified-projected-table-read\] \[bombay\] crates/bombay/src/durable/table_projection\.rs:' |
      grep -Ev '^\[SIGNAL storage-physics:table-missing-autovacuum\] \[mnesis\] adapters/postgres/migrations/1_events\.sql:' |
      grep -Ev '^\[SIGNAL anti-wrapper:dyn-port-shim\].*(Box<dyn Any \+ Send>|\[mnesis\] |\[bombay-behavior\] |crates/bombay/src/(durable/family_port\.rs:|durable/durable_state/effect\.rs:|application/answer\.rs:|application/custody\.rs:|application/actor\.rs:|application/routed\.rs:|topology\.rs:))' || true
  )
  if [ -n "$hard_signals" ]; then
    echo 'trap-signals --strict: hard defect trap signals detected:' >&2
    printf '%s\n' "$hard_signals" >&2
    exit 1
  fi
fi
