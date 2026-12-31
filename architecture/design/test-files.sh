#!/usr/bin/env bash
# Print the test-only files among production-looking Rust files.
# Usage: bash architecture/design/test-files.sh < <files>
# Reads and writes NUL-separated paths relative to the current directory.
#
# A file is test-only when it is named *_tests.rs, or when every `mod` that
# includes it is under #[cfg(test)] or #[cfg(all(.., test, ..))], with or
# without #[path = ".."], or stands in a test-only file itself. A `mod` this
# reader cannot follow counts as production, so doubt keeps a file counted.
set -euo pipefail
export LC_ALL=C

work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
cat > "$work/files"

awk '
  function resolved(path,   n, i, part, out, depth, kept) {
    n = split(path, part, "/")
    for (i = 1; i <= n; i++) {
      if (part[i] == "" || part[i] == ".") continue
      if (part[i] == ".." && depth > 0 && kept[depth] != "..") depth--
      else kept[++depth] = part[i]
    }
    for (i = 1; i <= depth; i++) out = out (i > 1 ? "/" : "") kept[i]
    return out
  }
  # Whether attributes `text` limit their item to test builds. `any(..)` and
  # `not(..)` do not: their item also exists without `test`.
  function test_only(text) {
    gsub(/[[:space:]]/, "", text)
    if (text ~ /#\[cfg\(test,?\)\]/) return 1
    while (match(text, /#\[cfg\(all\(/)) {
      text = substr(text, RSTART + RLENGTH)
      if (top_level_test(text)) return 1
    }
    return 0
  }
  function top_level_test(text,   i, c, depth, word) {
    for (i = 1; i <= length(text); i++) {
      c = substr(text, i, 1)
      if (c == "(") { depth++; word = word c }
      else if (c == "," && depth == 0) { if (word == "test") return 1; word = "" }
      else if (c == ")") { if (depth == 0) return word == "test"; depth--; word = word c }
      else word = word c
    }
    return 0
  }
  function included(file, name, attributes, kind,   dir, base, stem) {
    dir = file; if (!sub(/\/[^\/]*$/, "", dir)) dir = "."
    base = file; sub(/^.*\//, "", base)
    if (match(attributes, /#\[path[[:space:]]*=[[:space:]]*"[^"]*"/)) {
      name = substr(attributes, RSTART, RLENGTH)
      sub(/^[^"]*"/, "", name); sub(/"$/, "", name)
      print kind "\t" file "\t" resolved(dir "/" name)
      return
    }
    stem = dir
    if (base !~ /^(mod|lib|main)[.]rs$/) { sub(/[.]rs$/, "", base); stem = dir "/" base }
    print kind "\t" file "\t" resolved(stem "/" name ".rs")
    print kind "\t" file "\t" resolved(stem "/" name "/mod.rs")
  }
  function balanced(text,   opened, closed) {
    gsub(/"([^"\\]|\\.)*"/, "", text)
    opened = gsub(/\[/, "", text); closed = gsub(/\]/, "", text)
    return opened <= closed
  }
  function scan(file,   line, attributes, pending, name) {
    attributes = pending = ""
    while ((getline line < file) > 0) {
      sub(/^[[:space:]]+/, "", line)
      if (pending == "" && (line == "" || line ~ /^\/\//)) continue
      line = pending line
      pending = ""
      while (line ~ /^#!?\[/) {
        if (!balanced(line)) { pending = line " "; break }
        if (line !~ /\][[:space:]]*(\/\/.*)?$/ && match(line, /\][[:space:]]*(pub|mod|r#|#)/)) {
          attributes = attributes substr(line, 1, RSTART)
          line = substr(line, RSTART + 1); sub(/^[[:space:]]+/, "", line)
        } else { attributes = attributes line; line = "" }
      }
      if (pending != "") { if (length(pending) > 8192) pending = ""; continue }
      if (line == "") continue
      if (match(line, /^(pub[[:space:]]*(\([^)]*\))?[[:space:]]*)?mod[[:space:]]+(r#)?[[:alnum:]_]+[[:space:]]*;/)) {
        name = substr(line, 1, RLENGTH)
        sub(/[[:space:]]*;$/, "", name); sub(/^.*[[:space:]]/, "", name); sub(/^r#/, "", name)
        included(file, name, attributes, test_only(attributes) ? "test" : "production")
      }
      attributes = ""
    }
    close(file)
  }
  BEGIN { RS = "\0" }
  { files[++count] = $0 }
  END { RS = "\n"; for (i = 1; i <= count; i++) scan(files[i]) }
' "$work/files" > "$work/edges"

awk '
  function clean(path) { sub(/^[.]\//, "", path); return path }
  FILENAME == ARGV[1] {
    split($0, edge, "\t")
    from[++edges] = clean(edge[2]); kind[edges] = edge[1]; to[edges] = edge[3]
    next
  }
  { files[++count] = $0; if (clean($0) ~ /_tests[.]rs$/) test[clean($0)] = 1 }
  END {
    do {
      changed = 0
      delete seen; delete production
      for (i = 1; i <= edges; i++) {
        seen[to[i]] = 1
        if (kind[i] == "production" && !(from[i] in test)) production[to[i]] = 1
      }
      for (i = 1; i <= count; i++) {
        name = clean(files[i])
        if ((name in seen) && !(name in production) && !(name in test)) { test[name] = 1; changed = 1 }
      }
    } while (changed)
    for (i = 1; i <= count; i++) if (clean(files[i]) in test) printf "%s%c", files[i], 0
  }
' "$work/edges" RS='\0' "$work/files"
