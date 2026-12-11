# shellcheck shell=bash
# Retry a read that validates its response, up to three attempts. Stop at once
# on an authentication failure: another attempt cannot repair a login. Report
# the last error if all attempts fail.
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
    if read_failure_is_authentication "$diagnostics"; then break; fi
    if [ "$attempt" -lt 3 ]; then sleep "$attempt" || return; fi
  done
  cat -- "$diagnostics" >&2
  return "$status"
)

# read_failure_is_authentication <diagnostics file>: gh prints "gh auth login"
# when it has no login and "HTTP 401" for a rejected token. The text decides,
# not the status: gh exits 4 without a login, but so does `jq -e` that read
# nothing from a gh that timed out.
read_failure_is_authentication() {
  local text
  text=$(< "$1") || return 1
  [[ $text == *'HTTP 401'* || $text == *'gh auth login'* ]]
}

# read_failure_is_transport <diagnostics file>: GitHub was not reached or did
# not answer in time, as Go's net/http reports it through gh.
read_failure_is_transport() {
  local text
  text=$(< "$1") || return 1
  [[ $text =~ dial\ tcp|i/o\ timeout|TLS\ handshake\ timeout|connection\ (refused|reset)|no\ such\ host|network\ is\ unreachable|context\ deadline\ exceeded ]]
}
