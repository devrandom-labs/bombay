#!/usr/bin/env bash
# Runs a suite under a time limit and, when the limit ends it, names the case
# that was running: the comment block above the last top-level line it reached,
# along with a pre-kill snapshot of the suite's active process tree.
# A suite calls `bounded_run <seconds> "$BASH" "$0"` before its own work and
# `bounded_track` once inside the bounded run.

BOUNDED_SELF=$(CDPATH='' cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)/${BASH_SOURCE[0]##*/}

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

# Capture active processes belonging to root (root itself, its descendants, and
# processes in their process groups) into out_file before sending TERM/KILL.
# Uses /proc directly on Linux (works in Nix sandboxes without procps) and ps
# elsewhere.
bounded_snapshot() { # root_pid, out_file
  local root=$1 out=$2 proc=${BOUNDED_PROC:-/proc}
  {
    printf 'bounded: active processes at limit (root %s):\n' "$root"
    if [ -d "$proc" ] && { [ -r "$proc/$root/stat" ] || [ -r "$proc/$$/stat" ]; }; then
      local dir pid stat rest state ppid pgrp wchan cmd rows=''
      for dir in "$proc"/[0-9]*; do
        [ -r "$dir/stat" ] || continue
        pid=${dir##*/}
        stat=''
        IFS= read -r stat < "$dir/stat" 2>/dev/null || [ -n "$stat" ] || continue
        rest=${stat##*) }
        read -r state ppid pgrp _ <<< "$rest" || continue
        wchan='-'
        if [ -r "$dir/wchan" ]; then
          wchan=''
          # Linux /proc/<pid>/wchan has no trailing newline, so read exits 1 on EOF.
          IFS= read -r wchan < "$dir/wchan" 2>/dev/null || true
          [ -n "$wchan" ] || wchan='-'
        fi
        cmd=''
        if [ -r "$dir/cmdline" ]; then
          cmd=$(tr '\0' ' ' < "$dir/cmdline" 2>/dev/null || true)
          cmd=${cmd%" "}
        fi
        if [ -z "$cmd" ]; then
          cmd=${stat#*(}
          cmd="[${cmd%)*}]"
        fi
        cmd=${cmd//$'\t'/ }
        cmd=${cmd//$'\n'/ }
        rows+="$pid"$'\t'"$ppid"$'\t'"$pgrp"$'\t'"$state"$'\t'"$wchan"$'\t'"${cmd:0:200}"$'\n'
      done
      awk -F '\t' -v root="$root" '
        NF >= 6 {
          n++
          pid[n] = $1; ppid[n] = $2; pgid[n] = $3
          state[n] = $4; wchan[n] = $5; cmd[n] = $6
        }
        END {
          in_tree[root] = 1
          changed = 1
          while (changed) {
            changed = 0
            for (i = 1; i <= n; i++) {
              if (!in_tree[pid[i]] && (in_tree[ppid[i]] || in_tree[pgid[i]])) {
                in_tree[pid[i]] = 1
                changed = 1
              }
            }
          }
          for (i = 1; i <= n; i++) {
            if (in_tree[pid[i]]) {
              printf "  pid=%s ppid=%s pgid=%s state=%s wchan=%s cmd=%s\n",
                pid[i], ppid[i], pgid[i], state[i], wchan[i], cmd[i]
            }
          }
        }
      ' <<< "$rows"
    elif command -v ps >/dev/null 2>&1; then
      ps -eo pid=,ppid=,pgid=,stat=,command= 2>/dev/null | awk -v root="$root" '
        NF >= 5 {
          n++
          pid[n] = $1; ppid[n] = $2; pgid[n] = $3; state[n] = $4
          line = $0
          sub(/^[[:space:]]*/, "", line)
          for (k = 1; k <= 4; k++) sub(/^[^[:space:]]+[[:space:]]+/, "", line)
          cmd[n] = line
        }
        END {
          in_tree[root] = 1
          changed = 1
          while (changed) {
            changed = 0
            for (i = 1; i <= n; i++) {
              if (!in_tree[pid[i]] && (in_tree[ppid[i]] || in_tree[pgid[i]])) {
                in_tree[pid[i]] = 1
                changed = 1
              }
            }
          }
          for (i = 1; i <= n; i++) {
            if (in_tree[pid[i]]) {
              printf "  pid=%s ppid=%s pgid=%s state=%s cmd=%.200s\n",
                pid[i], ppid[i], pgid[i], state[i], cmd[i]
            }
          }
        }
      ' || true
    else
      printf '  (no /proc or ps available)\n'
    fi
  } > "$out" 2>&1
}

bounded_run() { # limit, shell, script, args...
  local limit=$1 shell=$2 script=$3 code=0
  shift 3
  (
    work=$(mktemp -d)
    output=$work/output
    progress=$work/progress
    snapshot=$work/snapshot
    timed_out=$work/timed_out
    : > "$output"
    : > "$progress"
    suite=''
    watcher=''
    held=''
    stop_watcher() {
      [ -n "$watcher" ] || return 0
      if ! kill -KILL -- "-$watcher" 2>/dev/null; then
        kill -TERM "$watcher" 2>/dev/null || true
        sleep 0.05
        kill -KILL "$watcher" 2>/dev/null || true
      fi
      wait "$watcher" 2>/dev/null || true
      watcher=''
    }
    cleanup_bounded() {
      stop_watcher
      if [ -n "$suite" ]; then
        kill -TERM -- "-$suite" 2>/dev/null || kill -TERM "$suite" 2>/dev/null || true
        kill -KILL -- "-$suite" 2>/dev/null || kill -KILL "$suite" 2>/dev/null || true
        wait "$suite" 2>/dev/null || true
        suite=''
      fi
      rm -rf -- "$work"
    }
    trap cleanup_bounded EXIT
    trap 'held=130' INT
    trap 'held=143' TERM
    set -m
    {
      BOUNDED_PROGRESS=$progress "$shell" "$script" "$@" </dev/null > "$output" 2>&1 &
      suite=$!
      BASH_ENV='' "$BASH" -c '
        spid=""
        trap '\''if [ -n "$spid" ]; then kill -KILL "$spid" 2>/dev/null || true; fi; exit 0'\'' TERM
        sleep "$1" &
        spid=$!
        wait "$spid" 2>/dev/null || exit 0
        spid=""
        # shellcheck disable=SC1090
        . "$5"
        bounded_snapshot "$2" "$4.tmp"
        mv -f -- "$4.tmp" "$4" 2>/dev/null || true
        : > "$3"
        kill -TERM -- "-$2" 2>/dev/null || true
        kill -TERM "$2" 2>/dev/null || true
        sleep 10 &
        spid=$!
        wait "$spid" 2>/dev/null || exit 0
        spid=""
        kill -KILL -- "-$2" 2>/dev/null || true
        kill -KILL "$2" 2>/dev/null || true
      ' bounded-watch "$limit" "$suite" "$timed_out" "$snapshot" "$BOUNDED_SELF" </dev/null >/dev/null 2>&1 &
      watcher=$!
    } 2>/dev/null
    set +m
    trap 'exit 130' INT
    trap 'exit 143' TERM
    if [ -n "$held" ]; then exit "$held"; fi
    wait "$suite" 2>/dev/null || code=$?
    suite=''
    stop_watcher
    if [ -f "$timed_out" ]; then
      if [ "$code" != 137 ]; then code=124; fi
    fi
    cat "$output"
    if [ -f "$timed_out" ] && [ -s "$snapshot" ]; then cat "$snapshot"; fi
    if [ -f "$timed_out" ]; then
      line=$(tail -n 1 "$progress")
      printf '%s: ended by its %s s limit at line %s: %s\n' \
        "${script##*/}" "$limit" "${line:-none}" "$([ -n "$line" ] && bounded_case "$script" "$line")" >&2
    fi
    exit "$code"
  ) || code=$?
  return "$code"
}
