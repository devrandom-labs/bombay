#!/usr/bin/env bash
# Shared checkout paths and process helpers for the harness start commands.
# Source this file with the caller's architecture directory in `architecture`.
# Writes nothing on load. Control locks last until the caller closes the descriptor.

unset CDPATH
for _git_var in "${!GIT_@}"; do
  case "$_git_var" in
    GIT_ALLOW_PROTOCOL|GIT_PROTOCOL_FROM_USER|GIT_TERMINAL_PROMPT|\
    GIT_AUTHOR_NAME|GIT_AUTHOR_EMAIL|GIT_AUTHOR_DATE|\
    GIT_COMMITTER_NAME|GIT_COMMITTER_EMAIL|GIT_COMMITTER_DATE) ;;
    *) unset "$_git_var" ;;
  esac
done
unset _git_var
export GIT_NO_REPLACE_OBJECTS=1
: "${architecture:?set the architecture directory before sourcing}"
# shellcheck source=architecture/project.env
. "$architecture/project.env"

# shellcheck source=architecture/owner/where.sh
. "$architecture/owner/where.sh" || return 1
# shellcheck source=architecture/controls.sh
. "$architecture/controls.sh" || return 1
# These commands look for the real programs, also when a pinned session calls them.
PATH=$(controls_clean_path)
unset HARNESS_PIN_GUARD

show_paths() {
  printf 'main: %s\nhere: %s\nworktrees: %s\nstate: %s\nrole: %s\n' \
    "$harness_main" "$harness_here" "$harness_worktrees" "$harness_state" "$harness_role"
}

create_state() (
  umask 077
  mkdir -p -- "$harness_state"
)

fetch_main() {
  git -C "$harness_main" -c credential.https://github.com.helper='!gh auth git-credential' \
    fetch -q origin "+refs/heads/$HARNESS_MAIN:refs/remotes/origin/$HARNESS_MAIN"
}

checkout_branch() {
  git -C "$harness_main" symbolic-ref --quiet --short HEAD || printf '%s\n' 'detached HEAD'
}

clean_checkout() {
  local changes
  changes=$(git -C "$1" status --porcelain --untracked-files=no) && [ -z "$changes" ]
}

remote_main_tip() {
  # Revision lookup can fall back to a tag when the exact ref is missing.
  git -C "$1" show-ref --verify --hash "refs/remotes/origin/$HARNESS_MAIN"
}

fast_forward() {
  local tip
  tip=$(remote_main_tip "$1") || return 1
  git -C "$1" merge -q --ff-only "$tip"
}

registered_worktree() {
  local phys top gitdir backlink backdir common main_common adm_root adm_dir entry path
  local matched=0 listed=0
  [ -d "$1" ] && [ ! -L "$1" ] && [ -f "$1/.git" ] && [ ! -L "$1/.git" ] || return 1
  # Preserve the last character of a path even when it is a newline.
  phys=$(cd -P -- "$1" 2>/dev/null && pwd -P && printf x) || return 1
  phys=${phys%$'\nx'}
  ! [ "$phys" -ef "$harness_main" ] || return 1
  top=$(git -C "$1" rev-parse --show-toplevel 2>/dev/null && printf x) || return 1
  [ "${top%$'\nx'}" -ef "$phys" ] || return 1
  gitdir=$(git -C "$1" rev-parse --path-format=absolute --git-dir 2>/dev/null) &&
    [ -d "$gitdir" ] && [ ! -L "$gitdir" ] && [ -r "$gitdir/gitdir" ] || return 1

  # A path can contain newlines. Remove only the file's final newline.
  backlink=$(cat -- "$gitdir/gitdir" && printf x) || return 1
  backlink=${backlink%x}
  backlink=${backlink%$'\n'}
  [[ $backlink == */.git ]] || return 1
  backdir=${backlink%/.git}
  [ -n "$backdir" ] &&
    (cd -- "$gitdir" 2>/dev/null && [ -d "$backdir" ] && [ ! -L "$backdir" ] && [ "$backdir" -ef "$phys" ]) || return 1

  common=$(git -C "$1" rev-parse --path-format=absolute --git-common-dir 2>/dev/null) &&
    main_common=$(git -C "$harness_main" rev-parse --path-format=absolute --git-common-dir 2>/dev/null) &&
    [ "$common" -ef "$main_common" ] &&
    [ -d "$main_common/worktrees" ] && [ ! -L "$main_common/worktrees" ] || return 1
  adm_root=$(cd -P -- "$main_common/worktrees" 2>/dev/null && pwd -P) &&
    adm_dir=$(cd -P -- "$gitdir" 2>/dev/null && pwd -P) && [ "${adm_dir%/*}" = "$adm_root" ] || return 1

  # Process substitution cannot report Git's exit status. Read a marker after success.
  while IFS= read -r -d '' entry; do
    case "$entry" in
      'worktree '*)
        path=${entry#worktree }
        if [ "$path" -ef "$phys" ]; then matched=$((matched + 1)); fi
        ;;
      __ok__) listed=1 ;;
    esac
  done < <(git -C "$harness_main" worktree list --porcelain -z 2>/dev/null && printf '__ok__\0')
  [ "$listed" -eq 1 ] && [ "$matched" -eq 1 ]
}

process_command() {
  [[ $1 =~ ^[1-9][0-9]*$ ]] && ps -ww -p "$1" -o command= 2>/dev/null
}

process_alive() {
  local status
  [[ $1 =~ ^[1-9][0-9]*$ ]] &&
    status=$(ps -p "$1" -o stat= 2>/dev/null) &&
    [[ $status =~ ^[[:space:]]*[^Z[:space:]] ]]
}

agent_in_checkout() {
  local dir=$1 pattern=$2 pid
  while IFS= read -r pid; do
    [ -n "$pid" ] || continue
    [ "$(lsof -a -p "$pid" -d cwd -Fn 2>/dev/null | sed -n 's/^n//p')" = "$dir" ] || continue
    printf '%s\n' "$pid"
    return 0
  done < <(pgrep -f "$pattern" 2>/dev/null)
  return 1
}

kill_tree() { # pid, signal (TERM)
  local child list
  list=$(pgrep -P "$1" 2>/dev/null) || true
  while IFS= read -r child; do
    [ -n "$child" ] || continue
    kill_tree "$child" "${2:-TERM}"
  done <<< "$list"
  kill -s "${2:-TERM}" "$1" 2>/dev/null || true
}

last_line() {
  awk '/[^[:space:]]/ { last = $0 } END { print last }'
}

# shellcheck disable=SC2034 # The caller reads the lock fields.
owner_holder() {
  local lock=$harness_state/owner.lock started command launcher state_arg
  holder_pid='' holder_kind=''
  [ -r "$lock/pid" ] && IFS= read -r holder_pid < "$lock/pid" &&
    [ -r "$lock/kind" ] && IFS= read -r holder_kind < "$lock/kind" &&
    [ -r "$lock/started" ] && IFS= read -r started < "$lock/started" &&
    process_alive "$holder_pid" && [ -n "$started" ] &&
    [ "$(process_started "$holder_pid")" = "$started" ] || return 1
  case "$holder_kind" in talk|check) ;; *) return 1 ;; esac
  command=$(process_command "$holder_pid") || return 1
  launcher=${command%% *}
  [ "${launcher##*/}" = bash ] || return 1
  # One ASCII argument identifies the state path even when it contains spaces.
  state_arg=$(harness_path_hash "$harness_state") || return 1
  case "${command#* } " in
    /*/architecture/owner/session.sh\ run\ "$holder_kind $state_arg "*) return 0 ;;
  esac
  return 1
}

stopped_on() (
  mark=$harness_worktrees/$1/.cache/run.stopped
  [ -f "$mark" ] || return 1
  IFS= read -r stopped 2>/dev/null < "$mark" || true
  printf '%s\n' "${stopped:-an unknown date}"
)

# Whether <command> is the supervisor of <lane>, started from any of its copies.
supervisor_command() { # lane, command
  local runner prefix
  for runner in "$harness_worktrees/$1/architecture/run.sh" "$harness_main/architecture/run.sh" architecture/run.sh; do
    prefix="bash $runner $1"
    case "$2" in "$prefix"|*/"$prefix") return 0 ;; esac
  done
  return 1
}

supervisor_pid() {
  local name=$1 dir=$harness_worktrees/$1 pid command
  [ -r "$dir/.cache/run.pid" ] && IFS= read -r pid < "$dir/.cache/run.pid" || return 1
  command=$(process_command "$pid") || return 1
  # direnv exec replaces itself. caffeinate can stay as the supervisor's parent.
  case "$command" in
    direnv\ exec\ .\ *|*/direnv\ exec\ .\ *) command=${command#*direnv exec . } ;;
  esac
  case "$command" in
    caffeinate\ -i\ *|*/caffeinate\ -i\ *) command=${command#*caffeinate -i } ;;
  esac
  supervisor_command "$name" "$command" && printf '%s\n' "$pid"
}

# direnv still builds the shell of this supervisor, so bash has not read its run.sh.
supervisor_waits_for_shell() { # pid
  case "$(process_command "$1")" in
    direnv\ exec\ .\ *|*/direnv\ exec\ .\ *) return 0 ;;
  esac
  return 1
}

# Whether the running supervisor of <lane> follows every named control. Its file
# cannot tell: bash keeps the code it has parsed while the file changes. The
# supervisor therefore records its PID, its start time and the controls that it
# loaded. A record without the third line names the deadline alone.
supervisor_reads_controls() { # lane, key...
  local name=$1 dir=$harness_worktrees/$1 pid recorded started keys key parent runner
  shift
  pid=$(supervisor_pid "$name") || return 1
  if supervisor_waits_for_shell "$pid"; then
    for runner in "$dir/architecture/run.sh" "$harness_main/architecture/run.sh"; do
      case "$(process_command "$pid")" in *"bash $runner $name") controls_read_by "$runner" "$@"; return ;; esac
    done
    return 1
  fi
  { IFS= read -r recorded && IFS= read -r started && { IFS= read -r keys || keys=''; }; } \
    2>/dev/null < "$dir/.cache/run.controls-pid" || return 1
  for key in "$@"; do
    case " deadline $keys " in *" $key "*) ;; *) return 1 ;; esac
  done
  [ -n "$started" ] && [ "$(process_started "$recorded")" = "$started" ] || return 1
  [ "$recorded" != "$pid" ] || return 0
  # caffeinate stays as the parent of the supervisor on macOS.
  parent=$(ps -p "$recorded" -o ppid= 2>/dev/null) && [ "${parent//[[:space:]]/}" = "$pid" ] &&
    supervisor_command "$name" "$(process_command "$recorded")"
}

# A supervisor that does not follow a new control would run past it, so the
# caller refuses the flag before it writes anything.
require_controls() { # command name, key...
  local command=$1 name lanes
  shift
  IFS=' ' read -r -a lanes <<< "$HARNESS_LANES"
  for name in "${lanes[@]}"; do
    if supervisor_pid "$name" >/dev/null && ! supervisor_reads_controls "$name" "$@"; then
      printf '%s: %s runs a supervisor without controls (%s); stop it first\n' "$command" "$name" "$*" >&2
      return 1
    fi
  done
}

# Writes the controls of a start: its flags, then the default cap of the host.
# It checks all of them, the lead command under their pin and the supervisors for
# them, before it writes anything.
write_controls() { # command name, 1 to clear a deadline that is over
  local least seed
  local -a keys=()
  controls_read ${controls_changes[@]+"${controls_changes[@]}"} && controls_lead_var > /dev/null || return
  if [ "${#controls_changes[@]}" -gt 0 ]; then keys=("${controls_changes[@]%%=*}"); fi
  case " ${keys[*]-} " in
    *' daily '*) ;;
    *) seed=$(controls_seed) || return
       if [ -n "$seed" ]; then keys+=(daily); fi ;;
  esac
  if [ "${#keys[@]}" -gt 0 ]; then require_controls "$1" "${keys[@]}" || return; fi
  if [ "${#controls_changes[@]}" -gt 0 ]; then controls_save "${controls_changes[@]}" || return; fi
  if [ "$2" = 1 ]; then least=$(controls_min_seconds) && controls_clear_expired "$least" || return; fi
  controls_seed_daily || return
  if [ "${#controls_changes[@]}" -gt 0 ]; then controls_report; fi
}

free_gib() {
  df -Pk "$1" | awk 'NR == 2 { print int($4 / 1048576) }'
}
