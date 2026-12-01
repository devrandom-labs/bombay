#!/usr/bin/env bash
# Neutralize ast-grep-ignore directives (and, with --normalize-comment-nul,
# embedded NUL bytes that truncate tree-sitter line_comment tokens) inside
# tree-sitter-rust comment nodes while leaving literals and shebangs untouched.
set -euo pipefail
export LC_ALL=C CDPATH=

normalize_nul=0
if [[ ${1:-} == --normalize-comment-nul ]]; then
  normalize_nul=1
  shift
fi

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

if (( $# > 0 )); then
  input=$1
else
  input="$work/in.rs"
  cat > "$input"
fi

has_ignore=0
if grep -aqF ast-grep-ignore -- "$input"; then has_ignore=1; fi
has_nul=0
if (( normalize_nul )) && awk 'BEGIN { RS = "\0"; found = 0 } RT != "" { found = 1; exit } END { exit !found }' "$input"; then
  has_nul=1
fi

if (( !has_ignore && !has_nul )); then
  cat -- "$input"
  exit 0
fi

status=0
tr '\0' ' ' < "$input" > "$work/parse.rs"
ast-grep run --lang rust --kind ':is(line_comment, block_comment)' --json=stream -- "$work/parse.rs" \
  > "$work/comments" || status=$?
if (( status > 1 )); then exit "$status"; fi

jq -r --argjson all "$has_nul" \
  'select($all == 1 or (.text | contains("ast-grep-ignore"))) | "\(.range.byteOffset.start)\t\(.range.byteOffset.end)"' \
  "$work/comments" | sort -k1,1n -k2,2n > "$work/spans"

if [[ ! -s "$work/spans" ]]; then
  cat -- "$input"
  exit 0
fi

awk -v normalize_nul="$normalize_nul" '
  BEGIN { RS = "\0"; ORS = "" }
  NR == FNR {
    n = split($0, lines, "\n")
    for (i = 1; i <= n; i++) {
      if (lines[i] == "") continue
      split(lines[i], parts, "\t")
      starts[++count] = parts[1] + 1
      ends[count] = parts[2]
    }
    next
  }
  { full = (FNR == 1 ? "" : full) $0 RT }
  END {
    pos = 1
    for (i = 1; i <= count; i++) {
      s = starts[i]
      e = ends[i]
      if (e < pos) continue
      if (s < pos) s = pos
      if (s > pos) printf "%s", substr(full, pos, s - pos)
      seg = substr(full, s, e - s + 1)
      gsub(/ast-grep-ignore/, "ast-grep-review", seg)
      if (normalize_nul) gsub(/\x00/, " ", seg)
      printf "%s", seg
      pos = e + 1
    }
    if (pos <= length(full)) printf "%s", substr(full, pos)
  }
' "$work/spans" "$input"
