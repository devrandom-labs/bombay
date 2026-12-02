# shellcheck shell=bash
# Retry a read that validates its response. Report the last error if all attempts fail.
read_retry() (
  local attempt output status diagnostics
  diagnostics=$(mktemp) || return
  trap 'rm -f -- "$diagnostics"' EXIT
  for attempt in 1 2 3; do
    if output=$("$@" 2> "$diagnostics"); then
      printf '%s\n' "$output"
      return
    else
      status=$?
    fi
    if [ "$attempt" -lt 3 ]; then sleep "$attempt" || return; fi
  done
  cat -- "$diagnostics" >&2
  return "$status"
)
