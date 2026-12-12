#!/usr/bin/env bash
# Runs a suite under a time limit and, when the limit ends it, names the case
# that was running: the comment block above the last top-level line it reached.
# A suite calls `bounded_run <seconds> "$BASH" "$0"` before its own work and
# `bounded_track` once inside the bounded run.

bounded_track() {
  [ -n "${BOUNDED_PROGRESS:-}" ] || return 0
  trap 'printf "%s\n" "$LINENO" >> "$BOUNDED_PROGRESS"' DEBUG
}

bounded_case() { # script, line
  awk -v stop="$2" '
    NR > stop { exit }
    /^# shellcheck / { next }
    /^# / { if (!block) { name = ""; block = 1 } name = name (name == "" ? "" : " ") substr($0, 3); next }
    { block = 0 }
    END { print name }
  ' "$1"
}

bounded_run() { # limit, shell, script, args...
  local limit=$1 shell=$2 script=$3 code=0
  shift 3
  (
    output=$(mktemp)
    progress=$(mktemp)
    trap 'rm -f -- "$output" "$progress"' EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM
    BOUNDED_PROGRESS=$progress timeout -k 10 "$limit" "$shell" "$script" "$@" > "$output" 2>&1 || code=$?
    cat "$output"
    case $code in
      124 | 137)
        line=$(tail -n 1 "$progress")
        printf '%s: ended by its %s s limit at line %s: %s\n' \
          "${script##*/}" "$limit" "${line:-none}" "$([ -n "$line" ] && bounded_case "$script" "$line")" >&2
        ;;
    esac
    exit "$code"
  ) || code=$?
  return "$code"
}
