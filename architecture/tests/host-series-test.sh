#!/usr/bin/env bash
set -euo pipefail

script=architecture/host-series.sh
fixture=$(mktemp -d)
first="$fixture/first run"
second="$fixture/second run"

cleanup() {
  local result=$?
  bash "$script" stop "$first" >/dev/null 2>&1 || true
  bash "$script" stop "$second" >/dev/null 2>&1 || true
  bash "$script" stop "$fixture/budget" >/dev/null 2>&1 || true
  rm -rf "$fixture"
  if [ "$result" != 0 ]; then echo 'host-series: fixture failed' >&2; fi
}
trap cleanup EXIT

mkdir -p "$fixture/bin" "$fixture/first-log" "$fixture/second-log" "$fixture/state/work" \
  "$fixture/lane copies"/{runtime/target,runtime/.cache,domain/target}
export HARNESS_WORKTREES="$fixture/lane copies" HARNESS_LANES='runtime domain'
export HARNESS_STATE="$fixture/state" REAL_TIMEOUT
REAL_TIMEOUT=$(command -v timeout)
mkfifo "$fixture/first-log/wait" "$fixture/second-log/wait"
printf '#!%s\n' "$BASH" > "$fixture/bin/probe"
cat >> "$fixture/bin/probe" <<'PROBE'
set -eu
case "${0##*/}:${FAILED_PROBES:-0}" in
  vm_stat:1|sysctl:1|ps:1) exit 1 ;;
esac
case "${0##*/}" in
  uname) echo Darwin ;;
  zprint) echo 'data.kalloc.1024 a b c d e 42' ;;
  vm_stat)
    printf 'Pages free: 11.\nPages wired down: 22.\nPages occupied by compressor: 33.\n'
    ;;
  sysctl)
    case "$2" in
      vm.swapusage) echo 'total = 1024.00M used = 256.00M free = 768.00M' ;;
      kern.memorystatus_vm_pressure_level) echo 1 ;;
      vm.loadavg) echo '{ 2.50 2.10 1.90 }' ;;
      *) exit 1 ;;
    esac
    ;;
  ps)
    case "$2" in
      pid=) printf ' 10\n 11\n' ;;
      pcpu=,comm=) printf ' 2.15 /a/beta\n 2.49 /b/alpha\n 1.00 /c/extra cpu\n' ;;
      *) exit 1 ;;
    esac
    ;;
  df)
    [ "${NATIVE_DF:-}" = 1 ]
    if [ "$3" = unavailable ]; then
      trap 'echo timed-out > "$TRACK/disk"; exit 1' TERM
      exec 3<> "$TRACK/wait"
      read -r -t 8 ignored <&3 || true
      exit 1
    fi
    [ "$1" = -Pk ]
    case "$3" in
      /nix/store) printf 'Filesystem 1024-blocks Used Available\nstore 1048576 786432 262144\n' ;;
      *) printf 'Filesystem 1024-blocks Used Available\nfixture 1024000 102400 921600\n' ;;
    esac
    ;;
  timeout)
    if [ "$4" = /bin/df ]; then
      NATIVE_DF=1 exec "$REAL_TIMEOUT" "$1" "$2" "$3" df "${@:5}"
    fi
    exec "$REAL_TIMEOUT" "$@"
    ;;
  du)
    [ "$1" = -sk ]
    case "$2" in
      */runtime/target) echo 100 ;;
      */runtime/.cache) echo 200 ;;
      */domain/target|*/slow[0-9]/*)
        trap 'echo timed-out > "$TRACK/du"; exit 1' TERM
        exec 3<> "$TRACK/wait"
        read -r -t 8 ignored <&3 || true
        exit 1
        ;;
      */state/work) echo 300 ;;
      *) exit 98 ;;
    esac
    ;;
  date)
    case "$1" in
      -u) echo '2026-11-19T07:00:00Z' ;;
      *) echo '2026-11-19 08:00:00' ;;
    esac
    ;;
  log)
    [ "$1" = stream ] && [ "$6" = --predicate ]
    trap 'sleep 0.1; echo stopped >> "$TRACK/events"; exit' TERM
    exec 3<> "$TRACK/wait"
    echo 'fixture kernel event'
    echo started >> "$TRACK/events"
    read -r -t 30 ignored <&3 || true
    ;;
esac
PROBE
chmod +x "$fixture/bin/probe"
for probe in uname zprint vm_stat sysctl ps df du date log timeout; do
  ln -s probe "$fixture/bin/$probe"
done
export PATH="$fixture/bin:$PATH"

wait_for_stream() {
  local track=$1 attempt
  for ((attempt = 0; attempt < 200; attempt++)); do
    [ ! -s "$track/events" ] || return 0
    sleep 0.05
  done
  echo 'fixture kernel stream did not start' >&2
  return 1
}

[ "$(bash "$script" status "$first")" = 'host-series is stopped' ]
[ ! -e "$first" ]
TRACK="$fixture/first-log" bash "$script" start "$first" "$fixture" > "$fixture/start1" &
start1=$!
TRACK="$fixture/first-log" bash "$script" start "$first" "$fixture" > "$fixture/start2" &
start2=$!
wait "$start1"
wait "$start2"
sort "$fixture/start1" "$fixture/start2" > "$fixture/starts"
sed -E 's/ as process [1-9][0-9]*$//' "$fixture/starts" |
  diff -u <(printf 'host-series already runs\nhost-series started\n') -
[ "$(bash "$script" status "$first")" = 'host-series is running' ]
wait_for_stream "$fixture/first-log"

{
  printf 'time\tkalloc1024_elements\tfree_pages\twired_pages\tcompressor_pages\tswap_used_M\tswap_free_M\tpressure\tload1\tprocesses\tfree_disk_G\tdisk_device\n'
  printf '2026-11-19T07:00:00Z\t42\t11\t22\t33\t256.00\t768.00\t1\t2.50\t2\t0.8789\tfixture\n'
} | diff -u - "$first/host-series.tsv"
[ "$(cat "$fixture/first-log/du")" = timed-out ]
{
  printf 'time\tpath\tused_K\tfree_K\tprobe_status\n'
  printf '2026-11-19T07:00:00Z\t%s\n' \
    $'runtime/target\t100\t?\tok' $'runtime/.cache\t200\t?\tok' \
    $'domain/target\t?\t?\ttimeout' $'domain/.cache\t?\t?\tabsent' \
    $'work\t300\t?\tok' $'/nix/store\t786432\t262144\tok'
} | diff -u - "$first/host-disk.tsv"
awk -F '\t' 'NR == 2 && $4 ~ /^[1-9][0-9]*$/ { print $1, $2, $3, $5 }' "$first/host-top.tsv" |
  diff -u <(echo '2026-11-19 08:00:00 42 900 alpha:2;beta:2;extra_cpu:1') -
diff -u <(echo 'fixture kernel event') "$first/host-kernel.log"

FAILED_PROBES=1 TRACK="$fixture/second-log" bash "$script" start "$second" "$fixture"
wait_for_stream "$fixture/second-log"
[ "$(awk -F '\t' 'NR == 2 { print $2, $3, $4, $5, $6, $7, $8, $9, $10 }' "$second/host-series.tsv")" = '42 ? ? ? ? ? ? ? ?' ]
[ "$(awk -F '\t' 'NR == 2 { print $3, $5 }' "$second/host-top.tsv")" = '900 ?' ]
[ "$(bash "$script" stop "$first")" = 'host-series stopped' ]
[ "$(bash "$script" status "$first")" = 'host-series is stopped' ]
[ "$(bash "$script" stop "$first")" = 'host-series is stopped' ]
[ "$(bash "$script" status "$second")" = 'host-series is running' ]
diff -u <(printf 'started\nstopped\n') "$fixture/first-log/events"
diff -u <(echo started) "$fixture/second-log/events"
bash "$script" stop "$second"
diff -u <(printf 'started\nstopped\n') "$fixture/second-log/events"

series_lines=$(awk 'END { print NR }' "$first/host-series.tsv")
top_lines=$(awk 'END { print NR }' "$first/host-top.tsv")
# Upgrade a previous recorder file in place without losing its samples.
cut -f 1-10 "$first/host-series.tsv" | sed '2s/^2026-11-19T07:00:00Z/2026-11-19 08:00:00/' > "$fixture/legacy.tsv"
cp "$fixture/legacy.tsv" "$first/host-series.tsv"
: > "$fixture/first-log/events"
start=$(TRACK="$fixture/first-log" bash "$script" start "$first" unavailable)
[ "$(cat "$fixture/first-log/disk")" = timed-out ]
recorder=${start##* }
[[ $recorder =~ ^[1-9][0-9]+$ ]]
wait_for_stream "$fixture/first-log"
# This PID comes from the successful launch above. The recorder owns no other job.
kill -KILL "$recorder"
bash "$script" stop "$first"
diff -u <(printf 'started\nstopped\n') "$fixture/first-log/events"
[ "$(bash "$script" status "$first")" = 'host-series is stopped' ]
[ ! -s "$first/host-recorder.log" ]
[ ! -s "$second/host-recorder.log" ]
[ "$(awk 'END { print NR }' "$first/host-series.tsv")" = "$((series_lines + 1))" ]
[ "$(awk -F '\t' 'NR == 1 { print $11 } END { print $11 }' "$first/host-series.tsv")" = $'free_disk_G\n?' ]
diff -u <(sed '1d' "$fixture/legacy.tsv") <(sed -n '2p' "$first/host-series.tsv")
[ "$(awk -F '\t' 'END { print NR, $3 }' "$first/host-top.tsv")" = "$((top_lines + 1)) ?" ]

# A group of slow probes must leave a distinguishable record for paths skipped
# after the shared deadline. The Nix store's separate df still runs.
slow_lanes=(slow1 slow2 slow3 slow4 slow5 slow6)
for lane in "${slow_lanes[@]}"; do
  mkdir -p "$HARNESS_WORKTREES/$lane/"{target,.cache}
done
HARNESS_LANES="${slow_lanes[*]}" TRACK="$fixture/second-log" bash "$script" start "$fixture/budget" "$fixture"
awk -F '\t' '
  $2 ~ /^slow/ && $5 == "timeout" { timed_out++ }
  $2 ~ /^slow/ && $5 == "skipped" { skipped++ }
  $2 == "/nix/store" && $5 == "ok" { store++ }
  END { exit !(timed_out > 0 && skipped > 0 && store == 1) }
' "$fixture/budget/host-disk.tsv"
bash "$script" stop "$fixture/budget"

mkdir -p "$fixture/unwritable/host-recorder.log"
if bash "$script" start "$fixture/unwritable" "$fixture" > "$fixture/start-error" 2>&1; then
  echo 'start succeeded with an unusable log path' >&2
  exit 1
fi
[ ! -e "$fixture/unwritable/host-series.tsv" ]
echo 'host-series: sample, concurrent start, isolated stop, restart and failed probes pass'
