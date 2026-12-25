#!/usr/bin/env bash
# Usage: budget.sh status [<state folder>], budget.sh reserve <provider> <role> [model],
#        budget.sh cooldown <provider> <seconds> <reason>,
#        budget.sh detect-quota <provider> <log file>,
#        budget.sh detect-model-limit <provider> <log file>,
#        budget.sh clear <provider|claude-fable>,
#        budget.sh runtime-open <lane> <cap> <most> <least> <run pid>,
#        budget.sh runtime-close <lane> <start> <run pid>,
#        budget.sh runtime-check <cap> <least>, budget.sh runtime-status
# Rolling 24-hour session budget and quota/authentication circuit-breaker for
# Claude Code (claude) and Google Antigravity (agy). Prevents runaway loops from
# draining subscription pools. Claude Fable reservations (`reserve claude <role>
# fable`) also count against their own sub-cap, HARNESS_FABLE_DAILY_LIMIT, and
# the Fable cooldown that a model-scoped Fable limit records; other Claude models
# never wait on either. Under a provider pin (controls.sh) a reservation of the
# other provider is refused with 75 before anything else. The ledger is shared by every checkout on this host;
# each reservation records the repository (HARNESS_REPO) that made it.
# The runtime commands keep runtime.tsv beside it: one row for each launch of a
# lead, `start, planned end, end or -, repository, lane, run pid`. The daily cap
# (controls.sh) is seconds of these rows in one local day, summed over the lanes
# of a repository. An open row counts to its planned end, so two lanes never
# spend the same time; a killed run leaves its row, which then counts in full.
# Open prints `<granted seconds><tab><start>`. A cap that leaves less than
# <least> refuses open and check with 75, writes no row and prints
# `reached<tab><seconds used><tab><next local midnight>`, or
# `held<tab><seconds of open rows><tab><their first planned end>` while open
# rows can still give time back.
set -euo pipefail
unset CDPATH
architecture=$(cd -- "$(dirname -- "$0")" && pwd -P)
# shellcheck source=architecture/project.env
. "$architecture/project.env"
process_alive() {
  local status
  [[ $1 =~ ^[1-9][0-9]*$ ]] &&
    status=$(ps -p "$1" -o stat= 2>/dev/null) &&
    [[ $status =~ ^[[:space:]]*[^Z[:space:]] ]]
}
# The ledger, the cooldowns and their lock are in the host's shared state
# (owner/where.sh), so every checkout on this host draws on one budget (#862).
# Outside a Git checkout, as in the Nix build of the tests, HARNESS_STATE names it.
# shellcheck source=architecture/owner/where.sh
if ! . "$architecture/owner/where.sh" 2>/dev/null; then
  if [ -z "${HARNESS_STATE:-}" ]; then
    echo 'budget: outside a Git checkout, set HARNESS_STATE' >&2
    exit 2
  fi
  harness_global_state=${HARNESS_GLOBAL_STATE:-$HARNESS_STATE}
fi
# shellcheck source=architecture/controls.sh
. "$architecture/controls.sh"
budget_time='+%Y-%m-%d %H:%M:%S'
create_budget_state() ( umask 077; mkdir -p -- "$harness_global_state"; )
# The repository of the checkout that reserves, recorded with each reservation.
budget_repo=${HARNESS_REPO:--}
budget_repo=${budget_repo//[[:space:]]/}
budget_repo=${budget_repo:--}

provider_limit() {
  local limit
  case "$1" in
    claude) limit=${HARNESS_CLAUDE_DAILY_LIMIT:-800} ;;
    agy) limit=${HARNESS_AGY_DAILY_LIMIT:-120} ;;
    *) echo "budget: unknown provider $1 (expected claude or agy)" >&2; return 2 ;;
  esac
  if ! [[ $limit =~ ^(0|[1-9][0-9]{0,5})$ ]]; then
    echo "budget: daily limit for $1 must be a nonnegative integer (got $limit)" >&2
    return 2
  fi
  printf '%s\n' "$limit"
}

fable_limit() {
  local limit=${HARNESS_FABLE_DAILY_LIMIT:-15}
  if ! [[ $limit =~ ^(0|[1-9][0-9]{0,5})$ ]]; then
    echo "budget: daily limit for claude (fable) must be a nonnegative integer (got $limit)" >&2
    return 2
  fi
  printf '%s\n' "$limit"
}

# A Claude model name that draws on the Fable pool: `fable`, or a full
# `claude-fable-*` model ID, in any case.
fable_pattern='^(fable|claude-fable.*)$'
is_fable() {
  local model
  model=$(printf '%s' "$1" | env LC_ALL=C tr '[:upper:]' '[:lower:]')
  [[ $model =~ $fable_pattern ]]
}

valid_provider() {
  case "${1:-}" in
    claude|agy) return 0 ;;
    *) echo "budget: provider must be claude or agy (got ${1:-empty})" >&2; return 2 ;;
  esac
}

active_cooldown() {
  local state_dir=$1 provider=$2 now=$3 file until reason
  file=$state_dir/budget-$provider.cooldown
  [ -r "$file" ] || return 1
  IFS=$'\t' read -r until reason < "$file" || return 1
  [[ $until =~ ^[1-9][0-9]{0,11}$ ]] || return 1
  if [ "$until" -gt "$now" ]; then
    printf '%s\t%s\n' "$until" "${reason:-quota cooldown}"
    return 0
  fi
  return 1
}

count_recent() {
  local file=$1 provider=$2 cutoff=$3
  [ -r "$file" ] || { echo 0; return 0; }
  awk -F '\t' -v p="$provider" -v cutoff="$cutoff" '
    $1 ~ /^[0-9]+$/ && ($1 + 0) > cutoff && $2 == p { n++ }
    END { print n + 0 }
  ' "$file"
}

# Counts the reservations of `provider` after `cutoff` whose lower-case model
# matches the extended regular expression `pattern`.
count_recent_model() {
  local file=$1 provider=$2 cutoff=$3 pattern=$4
  [ -r "$file" ] || { echo 0; return 0; }
  awk -F '\t' -v p="$provider" -v cutoff="$cutoff" -v pattern="$pattern" '
    $1 ~ /^[0-9]+$/ && ($1 + 0) > cutoff && $2 == p && tolower($4) ~ pattern { n++ }
    END { print n + 0 }
  ' "$file"
}

# Prints the reservations of `provider` after `cutoff` for each repository, in
# the order of their first reservation, when more than one repository has
# reserved; a reservation recorded without its repository counts under `-`.
count_recent_by_repo() {
  local file=$1 provider=$2 cutoff=$3
  [ -r "$file" ] || return 0
  awk -F '\t' -v p="$provider" -v cutoff="$cutoff" '
    $1 ~ /^[0-9]+$/ && ($1 + 0) > cutoff && $2 == p {
      repo = ($5 == "" ? "-" : $5)
      if (!(repo in n)) order[++repos] = repo
      n[repo]++
    }
    END {
      if (repos < 2) exit
      for (i = 1; i <= repos; i++) printf "%s%s %d", (i > 1 ? ", " : ""), order[i], n[order[i]]
      printf "\n"
    }
  ' "$file"
}

prune_ledger() {
  local state_dir=$1 cutoff=$2 ledger tmp
  ledger=$state_dir/budget.tsv
  [ -f "$ledger" ] || return 0
  tmp=$(mktemp "$state_dir/.budget.XXXXXX") || return 1
  if awk -F '\t' -v cutoff="$cutoff" '$1 ~ /^[0-9]+$/ && ($1 + 0) > cutoff { print }' "$ledger" > "$tmp" &&
     mv -f -- "$tmp" "$ledger"; then
    return 0
  fi
  rm -f -- "$tmp"
  return 1
}

write_cooldown_unlocked() {
  local state_dir=$1 provider=$2 until=$3 reason=$4 tmp
  reason=${reason//$'\t'/ }
  reason=${reason//$'\n'/ }
  tmp=$(mktemp "$state_dir/.cooldown.XXXXXX") || return 1
  if printf '%s\t%s\n' "$until" "${reason:0:180}" > "$tmp" &&
     mv -f -- "$tmp" "$state_dir/budget-$provider.cooldown"; then
    return 0
  fi
  rm -f -- "$tmp"
  return 1
}

status_report() {
  local state_dir=$1 now cutoff provider limit used cool until reason by_repo
  now=$(controls_now)
  cutoff=$((now - 86400))
  for provider in claude agy; do
    limit=$(provider_limit "$provider") || return $?
    used=$(count_recent "$state_dir/budget.tsv" "$provider" "$cutoff")
    if cool=$(active_cooldown "$state_dir" "$provider" "$now"); then
      IFS=$'\t' read -r until reason <<< "$cool"
      printf '%s: %s/%s in 24h (cooldown until %s: %s)\n' \
        "$provider" "$used" "$limit" "$(format_epoch "$until" "$budget_time")" "$reason"
    elif [ "$limit" -eq 0 ]; then
      printf '%s: %s/%s in 24h (disabled)\n' "$provider" "$used" "$limit"
    elif [ "$used" -ge "$limit" ]; then
      printf '%s: %s/%s in 24h (limit reached)\n' "$provider" "$used" "$limit"
    else
      printf '%s: %s/%s in 24h (ok)\n' "$provider" "$used" "$limit"
    fi
    by_repo=$(count_recent_by_repo "$state_dir/budget.tsv" "$provider" "$cutoff")
    if [ -n "$by_repo" ]; then printf '%s by repo: %s\n' "$provider" "$by_repo"; fi
  done
  limit=$(fable_limit) || return $?
  used=$(count_recent_model "$state_dir/budget.tsv" claude "$cutoff" "$fable_pattern")
  if cool=$(active_cooldown "$state_dir" claude-fable "$now"); then
    IFS=$'\t' read -r until reason <<< "$cool"
    printf 'claude-fable: %s/%s in 24h (cooldown until %s: %s)\n' \
      "$used" "$limit" "$(format_epoch "$until" "$budget_time")" "$reason"
  elif [ "$limit" -eq 0 ]; then
    printf 'claude-fable: %s/%s in 24h (disabled)\n' "$used" "$limit"
  elif [ "$used" -ge "$limit" ]; then
    printf 'claude-fable: %s/%s in 24h (limit reached)\n' "$used" "$limit"
  else
    printf 'claude-fable: %s/%s in 24h (ok)\n' "$used" "$limit"
  fi
}

budget_lock_dir=''
acquire_budget_lock() {
  local dir=$harness_global_state/budget.lock attempt=0 holder=''
  while ! mkdir -- "$dir" 2>/dev/null; do
    if [ -r "$dir/pid" ] && IFS= read -r holder < "$dir/pid" && [ -n "$holder" ]; then
      if ! process_alive "$holder"; then
        rm -rf -- "$dir" 2>/dev/null || true
        continue
      fi
    elif [ "$attempt" -ge 40 ]; then
      rm -rf -- "$dir" 2>/dev/null || true
      continue
    fi
    attempt=$((attempt + 1))
    if [ "$attempt" -ge 200 ]; then
      echo 'budget: timed out waiting for budget lock' >&2
      return 1
    fi
    sleep 0.05
  done
  budget_lock_dir=$dir
  trap 'release_budget_lock' EXIT
  printf '%s\n' "$$" > "$dir/pid"
}

release_budget_lock() {
  if [ -n "$budget_lock_dir" ]; then
    rm -rf -- "$budget_lock_dir" 2>/dev/null || true
    budget_lock_dir=''
  fi
}

reserve_slot() {
  local provider=$1 role=$2 model=${3:--} limit now cutoff used cool until reason fable=0 sublimit=''
  valid_provider "$provider" || return $?
  if ! [[ $role =~ [^[:space:]] ]]; then
    echo 'budget: role must be non-empty' >&2
    return 2
  fi
  controls_read || return 2
  if ! controls_pin_allows "$provider"; then
    printf 'budget: %s refused: pinned to %s\n' "$provider" "$controls_provider" >&2
    return 75
  fi
  limit=$(provider_limit "$provider") || return $?
  if [ "$provider" = claude ] && is_fable "$model"; then
    fable=1
    sublimit=$(fable_limit) || return $?
  fi
  create_budget_state
  acquire_budget_lock
  now=$(controls_now)
  cutoff=$((now - 86400))
  prune_ledger "$harness_global_state" "$cutoff"
  if cool=$(active_cooldown "$harness_global_state" "$provider" "$now"); then
    IFS=$'\t' read -r until reason <<< "$cool"
    printf 'budget: %s cooling down until %s: %s\n' \
      "$provider" "$(format_epoch "$until" "$budget_time")" "$reason" >&2
    return 75
  fi
  rm -f -- "$harness_global_state/budget-$provider.cooldown"
  if [ "$limit" -eq 0 ]; then
    printf 'budget: %s is disabled (daily limit 0)\n' "$provider" >&2
    return 75
  fi
  used=$(count_recent "$harness_global_state/budget.tsv" "$provider" "$cutoff")
  if [ "$used" -ge "$limit" ]; then
    printf 'budget: %s reached rolling 24h limit (%s/%s)\n' "$provider" "$used" "$limit" >&2
    return 75
  fi
  if [ "$fable" = 1 ]; then
    if cool=$(active_cooldown "$harness_global_state" claude-fable "$now"); then
      IFS=$'\t' read -r until reason <<< "$cool"
      printf 'budget: claude (fable) cooling down until %s: %s\n' "$(format_epoch "$until" "$budget_time")" "$reason" >&2
      return 75
    fi
    rm -f -- "$harness_global_state/budget-claude-fable.cooldown"
    if [ "$sublimit" -eq 0 ]; then
      echo 'budget: claude (fable) is disabled (daily limit 0)' >&2
      return 75
    fi
    used=$(count_recent_model "$harness_global_state/budget.tsv" claude "$cutoff" "$fable_pattern")
    if [ "$used" -ge "$sublimit" ]; then
      printf 'budget: claude (fable) reached rolling 24h limit (%s/%s)\n' "$used" "$sublimit" >&2
      return 75
    fi
  fi
  role=${role//$'\t'/ }
  model=${model//$'\t'/ }
  printf '%s\t%s\t%s\t%s\t%s\n' "$now" "$provider" "$role" "$model" "$budget_repo" >> "$harness_global_state/budget.tsv"
}

set_cooldown() {
  local provider=$1 seconds=$2 reason=$3 now
  case "$provider" in
    claude-fable) ;;
    *) valid_provider "$provider" || return $? ;;
  esac
  if ! [[ $seconds =~ ^[1-9][0-9]{0,7}$ ]]; then
    echo 'budget: cooldown seconds must be a positive integer' >&2
    return 2
  fi
  if ! [[ $reason =~ [^[:space:]] ]]; then
    echo 'budget: cooldown reason must be non-empty' >&2
    return 2
  fi
  create_budget_state
  acquire_budget_lock
  now=$(controls_now)
  write_cooldown_unlocked "$harness_global_state" "$provider" "$((now + seconds))" "$reason"
}

# `clear claude` also clears the Fable cooldown; `clear claude-fable` clears it alone.
clear_cooldown() {
  local provider=$1 files=()
  case "$provider" in
    claude) files=(budget-claude.cooldown budget-claude-fable.cooldown) ;;
    claude-fable) files=(budget-claude-fable.cooldown) ;;
    *) valid_provider "$provider" || return $?; files=("budget-$provider.cooldown") ;;
  esac
  [ -d "$harness_global_state" ] || return 0
  acquire_budget_lock
  rm -f -- "${files[@]/#/$harness_global_state/}"
}

detect_quota() {
  local provider=$1 log_file=$2 seconds reason tail_text
  valid_provider "$provider" || return $?
  [ -r "$log_file" ] || return 1
  tail_text=$(tail -n 40 "$log_file" 2>/dev/null) || return 1
  if grep -iEq '^(Authentication required\.|Waiting for authentication)|(Not logged in|Invalid API key).{1,4}Please run /login|Please visit the URL to log in|OAuth token has expired' <<< "$tail_text"; then
    seconds=${HARNESS_AUTH_COOLDOWN_SECONDS:-14400}
    reason='authentication or sign-in required'
  elif grep -iEq 'AGY_ERROR:.*(RESOURCE_EXHAUSTED|429)|"status"[[:space:]]*:[[:space:]]*"RESOURCE_EXHAUSTED"|"error_code"[[:space:]]*:[[:space:]]*429|API Error:.*(rate_limit_error|429)|"type"[[:space:]]*:[[:space:]]*"rate_limit_error"|You'\''ve hit your limit|hit your usage limit|^Claude AI usage limit reached|out of extra usage|Quota exceeded for' <<< "$tail_text"; then
    seconds=${HARNESS_QUOTA_COOLDOWN_SECONDS:-7200}
    reason='provider quota or rate limit reached'
  else
    return 1
  fi
  if ! [[ $seconds =~ ^[1-9][0-9]{0,7}$ ]]; then seconds=7200; fi
  set_cooldown "$provider" "$seconds" "$reason"
  printf '%s\n' "$reason"
  return 0
}

# Prints, in lower case, the Claude model whose own pool is spent when a line
# of the end of a plain-text log starts with a model-scoped limit (`You've hit
# your Fable limit`), as `claude -p` prints it. A quote of that text inside a
# line is not the limit, and stream-json output is not read: its form of this
# error is not measured. The account pool still serves the other models, so
# this records no claude cooldown (#800). A spent Fable pool records the Fable
# cooldown for HARNESS_FABLE_COOLDOWN_SECONDS, so later `reserve claude <role>
# fable` calls go to Opus at once instead of meeting the limit again; a failure
# to record it is reported and the model is still printed.
detect_model_limit() {
  local provider=$1 log_file=$2 model seconds now
  valid_provider "$provider" || return $?
  [ "$provider" = claude ] || return 1
  [ -r "$log_file" ] || return 1
  model=$(tail -n 40 "$log_file" 2>/dev/null |
    env LC_ALL=C sed -nE "s/^You've hit your (Fable|Opus|Sonnet|Haiku) limit.*/\1/p" | tail -n 1) || return 1
  [ -n "$model" ] || return 1
  model=$(printf '%s' "$model" | env LC_ALL=C tr '[:upper:]' '[:lower:]')
  if [ "$model" = fable ]; then
    seconds=${HARNESS_FABLE_COOLDOWN_SECONDS:-86400}
    if ! [[ $seconds =~ ^[1-9][0-9]{0,7}$ ]]; then
      echo "budget: HARNESS_FABLE_COOLDOWN_SECONDS must be a positive integer (got $seconds); using 86400" >&2
      seconds=86400
    fi
    if ! { create_budget_state && acquire_budget_lock && now=$(controls_now) &&
           write_cooldown_unlocked "$harness_global_state" claude-fable "$((now + seconds))" 'Fable model limit reached'; }; then
      echo 'budget: could not record the claude (fable) cooldown' >&2
    fi
    release_budget_lock
  fi
  printf '%s\n' "$model"
}

runtime_file=$harness_global_state/runtime.tsv
runtime_now='' runtime_day='' runtime_closed=0 runtime_open=0 runtime_next=0

# Runs a command alone on the ledger. The kernel drops the lock with its holder.
runtime_locked() {
  create_budget_state || return
  (control_lock 6 && "$@") 6>> "$harness_global_state/runtime.control"
}

# Replaces the ledger with what a command prints. A reader sees the old or the new one.
runtime_replace() {
  local next
  next=$(mktemp "$harness_global_state/.runtime.XXXXXX") || return 1
  if "$@" > "$next" && mv -f -- "$next" "$runtime_file"; then return 0; fi
  rm -f -- "$next"
  return 1
}

# Sets the time, the start of its local day and what this repository has used of
# that day: seconds of ended rows, seconds of open rows and the first planned end
# of an open row. A row whose planned end has passed has ended.
runtime_read() {
  local totals
  runtime_now=$(controls_now) && runtime_day=$(controls_midnight "$runtime_now") || return 1
  runtime_closed=0 runtime_open=0 runtime_next=0
  [ -e "$runtime_file" ] || return 0
  totals=$(awk -F '\t' -v repo="$budget_repo" -v now="$runtime_now" -v day="$runtime_day" '
    function today(from, to) {
      if (from < day) from = day
      if (to > day + 86400) to = day + 86400
      return to > from ? to - from : 0
    }
    $4 != repo { next }
    $3 == "-" && $2 + 0 > now {
      held += today($1 + 0, $2 + 0)
      if (!first || $2 + 0 < first) first = $2 + 0
      next
    }
    { ended += today($1 + 0, ($3 == "-" ? $2 : $3) + 0) }
    END { printf "%d %d %d\n", ended, held, first }
  ' "$runtime_file") || return 1
  read -r runtime_closed runtime_open runtime_next <<< "$totals"
}

runtime_check() { # cap, least
  runtime_read || return 1
  [ "$1" -gt 0 ] || return 0
  if [ "$(($1 - runtime_closed))" -lt "$2" ]; then
    printf 'reached\t%s\t%s\n' "$runtime_closed" "$((runtime_day + 86400))"
    printf 'budget: daily runtime cap reached for %s (%s/%ss); resumes at %s\n' \
      "$budget_repo" "$runtime_closed" "$1" "$(format_epoch "$((runtime_day + 86400))" "$budget_time")" >&2
    return 75
  fi
  if [ "$(($1 - runtime_closed - runtime_open))" -lt "$2" ]; then
    printf 'held\t%s\t%s\n' "$runtime_open" "$runtime_next"
    printf 'budget: daily runtime held by open sessions (%ss) until %s\n' \
      "$runtime_open" "$(format_epoch "$runtime_next" "$budget_time")" >&2
    return 75
  fi
}

# Rows that ended before yesterday count for no day that a run can still ask for.
runtime_with_row() { # lane, granted seconds, run pid
  if [ -e "$runtime_file" ]; then
    awk -F '\t' -v cutoff="$((runtime_day - 86400))" '($3 == "-" ? $2 : $3) + 0 >= cutoff' "$runtime_file" || return 1
  fi
  printf '%s\t%s\t-\t%s\t%s\t%s\n' "$runtime_now" "$((runtime_now + $2))" "$budget_repo" "$1" "$3"
}

runtime_open_row() { # lane, cap, most, least, run pid
  local granted=$3
  runtime_check "$2" "$4" || return
  if [ "$2" -gt 0 ] && [ "$(($2 - runtime_closed - runtime_open))" -lt "$granted" ]; then
    granted=$(($2 - runtime_closed - runtime_open))
  fi
  runtime_replace runtime_with_row "$1" "$granted" "$5" || return 1
  printf '%s\t%s\n' "$granted" "$runtime_now"
}

# Ends the open row alone: a launch that ended within its first second has the
# start of the next one.
runtime_without_open() { # lane, start, run pid, now
  awk -F '\t' -v OFS='\t' -v repo="$budget_repo" -v lane="$1" -v start="$2" -v pid="$3" -v now="$4" '
    $1 == start && $3 == "-" && $4 == repo && $5 == lane && $6 == pid {
      $3 = now + 0 < $2 + 0 ? now : $2
      if ($3 + 0 < $1 + 0) $3 = $1
      found = 1
    }
    { print }
    END { exit !found }
  ' "$runtime_file"
}

runtime_close_row() { # lane, start, run pid
  local now
  now=$(controls_now) || return 1
  if [ -e "$runtime_file" ] && runtime_replace runtime_without_open "$1" "$2" "$3" "$now"; then return 0; fi
  echo "budget: no open runtime row of $1 from $2 could be ended" >&2
  return 1
}

runtime_status() {
  local cap=none
  controls_read && runtime_read || return
  if [ "$controls_daily_s" -gt 0 ]; then cap=${controls_daily_s}s; fi
  printf '%s: %s+%s/%s today (%s)\n' "$budget_repo" "$runtime_closed" "$runtime_open" \
    "$cap" "$(format_epoch "$runtime_now" '+%Y-%m-%d')"
}

whole_numbers() {
  local number
  for number in "$@"; do
    [[ $number =~ ^(0|[1-9][0-9]{0,11})$ ]] || { echo "budget: $number is not a whole number" >&2; return 1; }
  done
}

usage() {
  echo 'usage: budget.sh status [<state folder>], reserve <provider> <role> [model], cooldown <provider> <seconds> <reason>, detect-quota <provider> <log file>, detect-model-limit <provider> <log file>, clear <provider|claude-fable>, runtime-open <lane> <cap> <most> <least> <run pid>, runtime-close <lane> <start> <run pid>, runtime-check <cap> <least>, or runtime-status' >&2
  exit 2
}

umask 077
case "${1:-}" in
  status)
    [ "$#" -le 2 ] || usage
    status_report "${2:-$harness_global_state}"
    ;;
  reserve)
    [ "$#" -ge 3 ] && [ "$#" -le 4 ] || usage
    reserve_slot "$2" "$3" "${4:--}"
    ;;
  cooldown)
    [ "$#" -eq 4 ] || usage
    set_cooldown "$2" "$3" "$4"
    ;;
  clear)
    [ "$#" -eq 2 ] || usage
    clear_cooldown "$2"
    ;;
  detect-quota)
    [ "$#" -eq 3 ] || usage
    detect_quota "$2" "$3"
    ;;
  detect-model-limit)
    [ "$#" -eq 3 ] || usage
    detect_model_limit "$2" "$3"
    ;;
  runtime-open)
    [ "$#" -eq 6 ] && [[ $2 =~ ^[a-zA-Z0-9_-]+$ ]] && whole_numbers "${@:3}" || usage
    runtime_locked runtime_open_row "${@:2}"
    ;;
  runtime-close)
    [ "$#" -eq 4 ] && [[ $2 =~ ^[a-zA-Z0-9_-]+$ ]] && whole_numbers "$3" "$4" || usage
    runtime_locked runtime_close_row "${@:2}"
    ;;
  runtime-check)
    [ "$#" -eq 3 ] && whole_numbers "$2" "$3" || usage
    runtime_check "$2" "$3"
    ;;
  runtime-status)
    [ "$#" -eq 1 ] || usage
    runtime_status
    ;;
  *) usage ;;
esac
