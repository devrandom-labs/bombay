#!/usr/bin/env bash
# Test that the backlog keys a board item by its repository and its number.
set -euo pipefail
architecture=${1:-architecture}
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
unset HARNESS_REPO HARNESS_ASSIGNEE HARNESS_LANE_STREAMS
fail() { echo "backlog-test: $*" >&2; exit 1; }
# The lanes of the board below, as project.env binds them.
streams='runtime=Runtime,Shared nix=DevOps'

# The board of fixture/home also holds three issues of other/upstream. Two have
# the number of a merged card of fixture/home: 137 comes before its card and
# 138 after it, so no order of the items hides one behind the other. The third,
# 139, is merged. #205 holds links to done issues inside the characters that
# wrap a link, so it is ready. #206 holds links that name no card of the
# project: a host alone, one path part, a Markdown link to an upstream issue
# and an upstream issue with the number of #206. It also holds a link of the
# project, the merged card 137, with a second link after a comma. The second
# link does not start after white space or an opening character, so it is no
# link and names nothing. GitHub allows no "~" in a
# name; a link with one must still keep its repository.
cat > "$work/board.json" <<'BOARD'
{"items":[
  {"content":{"number":137,"repository":"other/upstream"},"title":"Upstream defect","assignees":["fixture-owner"]},
  {"content":{"number":137,"repository":"fixture/home"},"title":"Merged home card","kind":"Task","phase":"Phase 1","workstream":"DevOps","status":"Merged","assignees":["fixture-owner"]},
  {"content":{"number":138,"repository":"fixture/home"},"title":"Second merged home card","kind":"Task","phase":"Phase 1","workstream":"DevOps","status":"Merged","assignees":["fixture-owner"]},
  {"content":{"number":138,"repository":"other/upstream"},"title":"Upstream task with every board field","kind":"Task","phase":"Phase 1","workstream":"DevOps","status":"Active","sequence":0,"assignees":["fixture-owner"],"labels":["needs-joel"]},
  {"content":{"number":139,"repository":"other/upstream"},"title":"Merged upstream issue","status":"Merged"},
  {"content":{"number":201,"repository":"fixture/home","body":"## Dependencies\nhttps://github.com/Other/Upstream/issues/137"},"title":"Waits for the upstream defect","kind":"Task","phase":"Phase 1","workstream":"DevOps","status":"Active","sequence":1,"assignees":["fixture-owner"],"labels":["needs-joel"]},
  {"content":{"number":202,"repository":"fixture/home","body":"## Dependencies\n/issues/137\nhttps://github.com/Fixture/Home/issues/138"},"title":"Waits for the merged home cards","kind":"Task","phase":"Phase 1","workstream":"DevOps","status":"Active","sequence":2,"assignees":["fixture-owner"]},
  {"content":{"number":203,"repository":"fixture/home"},"title":"No kind","phase":"Phase 1","workstream":"DevOps","status":"Active","assignees":["fixture-owner"]},
  {"content":{"number":204,"repository":"fixture/home","body":"## Dependencies\nhttps://github.com/other/upstream/issues/138\nhttps://github.com/other/upstream/issues/999\nhttps://github.com/other/up~stream/issues/137"},"title":"Waits for three upstream issues","kind":"Task","phase":"Phase 1","workstream":"DevOps","status":"Active","sequence":3,"assignees":["fixture-owner"]},
  {"content":{"number":205,"repository":"fixture/home","body":"## Dependencies\n- [nix/137](/issues/137), `Fixture/Home/issues/138`\n- (https://api.github.com/repos/OTHER/upstream/issues/139)"},"title":"Waits for done issues in wrapped links","kind":"Task","phase":"Phase 1","workstream":"DevOps","status":"Active","sequence":4,"assignees":["fixture-owner"]},
  {"content":{"number":206,"repository":"fixture/home","body":"## Dependencies\nhttps://tracker.example/issues/137\nother/issues/138\n[upstream](other/upstream/issues/137)\nhttps://github.com/other/upstream/issues/206\nhttps://github.com/fixture/home/issues/137,https://github.com/other/upstream/issues/138"},"title":"Waits for links that name no card","kind":"Task","phase":"Phase 1","workstream":"DevOps","status":"Active","sequence":5,"assignees":["fixture-owner"]}
]}
BOARD
echo '{"items":[]}' > "$work/empty.json"

backlog() { # mode, further jq arguments
  local mode=$1
  shift
  jq -r --arg lane nix --arg mode "$mode" --arg skip '' --arg assignee fixture-owner \
    --arg repository fixture/home --arg streams "$streams" "$@" -f "$architecture/backlog.jq" "$work/board.json"
}

backlog status > "$work/out" || fail 'the status did not run'
diff -u - "$work/out" <<'EXPECTED' || fail 'wrong status'
open 5, ready 2, waiting for Joel's answer 1
ready now:
  #202	-	Waits for the merged home cards
  #205	-	Waits for done issues in wrapped links
cards outside the run of this lane that block open cards:
  other/upstream#137 - - - fixture-owner blocks 2: Upstream defect
  https://tracker.example#137 not in the project blocks 1
  other#138 not in the project blocks 1
  other/upstream#138 Task DevOps Phase 1 fixture-owner blocks 1: Upstream task with every board field
  other/upstream#206 not in the project blocks 1
  other/upstream#999 not in the project blocks 1
  other/up~stream#137 not in the project blocks 1
EXPECTED

backlog next > "$work/out" || fail 'the selection did not run'
diff -u - "$work/out" <<'EXPECTED' || fail 'wrong next card'
#202	-	Waits for the merged home cards
EXPECTED

# Only the card #201 waits for Joel; the upstream issue with the label does not.
backlog joel > "$work/out" || fail 'the count for Joel did not run'
diff -u <(echo 1) "$work/out" || fail 'wrong count of cards that wait for Joel'

# A number is the card of the project in both orders of the items. An upstream
# issue answers to its own key only, and a number with no card gives no line.
while read -r mode number expected; do
  backlog "$mode" --arg number "$number" > "$work/out" || fail "the $mode of $number did not run"
  diff -u <(printf '%s' "${expected:+$expected$'\n'}") "$work/out" || fail "wrong $mode of $number"
done <<'CASES'
state 137 merged
state 138 merged
state 999
state other/upstream#138 pending
state other/upstream#139 merged
dependents 137 3
dependents 138 2
dependents other/upstream#137 2
CASES

backlog measure > "$work/out" || fail 'the measure did not run'
diff -u - "$work/out" <<'EXPECTED' || fail 'wrong measure'
Phase 1 task cards Merged: 2 of 7
  DevOps: 2 of 7 Merged, Active 5
Phase 1 plan cards (with a Task ID) Merged: 0 of 0
Phase 1 cards made during the work (no Task ID) Merged: 2 of 7
open cards of fixture-owner with missing board fields:
  #203 kind=null phase=Phase 1 workstream=DevOps status=Active No kind
cards with needs-joel:
  #201 DevOps Waits for the upstream defect
cards that open tasks wait for and no run can select:
  other/upstream#137 kind=null phase=null workstream=null status=null assignees=fixture-owner blocks 2 Upstream defect
  other/upstream#138 kind=Task phase=Phase 1 workstream=DevOps status=Active assignees=fixture-owner blocks 1 Upstream task with every board field
cards that block the most open Phase 1 tasks:
  other/upstream#137 (no status) blocks 2
  https://tracker.example#137 (not on the board) blocks 1
  other#138 (not on the board) blocks 1
  other/upstream#138 (Active) blocks 1
  other/upstream#206 (not on the board) blocks 1
  other/upstream#999 (not on the board) blocks 1
open cards in a dependency loop:
  none
EXPECTED

# The environment names the repository when no argument does.
HARNESS_REPO=Fixture/Home jq -r --arg lane nix --arg mode next --arg skip '' --arg assignee fixture-owner \
  --arg streams "$streams" -f "$architecture/backlog.jq" "$work/board.json" > "$work/out" || fail 'the selection did not run with HARNESS_REPO'
diff -u <(printf '#202\t-\tWaits for the merged home cards\n') "$work/out" || fail 'wrong next card with HARNESS_REPO'

# Without a repository the filter fails, also on a board with no issue.
for board in board empty; do
  for repository in absent ''; do
    arguments=()
    [ "$repository" = absent ] || arguments=(--arg repository "$repository")
    status=0
    jq -r --arg lane nix --arg mode next --arg skip '' --arg assignee fixture-owner --arg streams "$streams" \
      ${arguments[@]+"${arguments[@]}"} -f "$architecture/backlog.jq" "$work/$board.json" > "$work/out" 2> "$work/error" || status=$?
    [ "$status" = 5 ] || fail "a repository that is ${repository:-empty} returned $status on $board.json"
    [ ! -s "$work/out" ] || fail "a repository that is ${repository:-empty} selected a card on $board.json"
    diff -u <(echo 'jq: error: backlog: the repository of the project is not set; pass --arg repository') \
      <(sed -E 's/ \(at [^)]*\)//' "$work/error") || fail "wrong error for a repository that is ${repository:-empty} on $board.json"
  done
done

# Without an assignee the filter fails, also on a board with no issue. An empty
# argument is refused, not replaced by HARNESS_ASSIGNEE.
for board in board empty; do
  for assignee in absent '' 'empty over the environment'; do
    arguments=() environment=()
    case $assignee in
      absent) ;;
      '') arguments=(--arg assignee '') ;;
      *) arguments=(--arg assignee '') environment=(HARNESS_ASSIGNEE=fixture-owner) ;;
    esac
    status=0
    env ${environment[@]+"${environment[@]}"} jq -r --arg lane nix --arg mode next --arg skip '' --arg repository fixture/home \
      --arg streams "$streams" ${arguments[@]+"${arguments[@]}"} -f "$architecture/backlog.jq" "$work/$board.json" \
      > "$work/out" 2> "$work/error" || status=$?
    [ "$status" = 5 ] || fail "an assignee that is ${assignee:-empty} returned $status on $board.json"
    [ ! -s "$work/out" ] || fail "an assignee that is ${assignee:-empty} selected a card on $board.json"
    diff -u <(echo 'jq: error: backlog: the assignee of the project is not set; pass --arg assignee') \
      <(sed -E 's/ \(at [^)]*\)//' "$work/error") || fail "wrong error for an assignee that is ${assignee:-empty} on $board.json"
  done
done

# The lanes come from the binding, given as an argument or in the environment.
# The lane ops of the binding takes the DevOps cards; nix, which is not in it, takes none.
lane_next() { # lane, further jq arguments
  local lane=$1
  shift
  jq -r --arg lane "$lane" --arg mode next --arg skip '' --arg assignee fixture-owner \
    --arg repository fixture/home "$@" -f "$architecture/backlog.jq" "$work/board.json"
}
lane_next ops --arg streams 'ops=DevOps' > "$work/out" || fail 'the selection did not run with --arg streams'
diff -u <(printf '#202\t-\tWaits for the merged home cards\n') "$work/out" || fail 'wrong next card of a bound lane'
HARNESS_LANE_STREAMS=$' runtime=Runtime\n\tops=DevOps ' lane_next ops > "$work/out" || fail 'the selection did not run with HARNESS_LANE_STREAMS'
diff -u <(printf '#202\t-\tWaits for the merged home cards\n') "$work/out" || fail 'wrong next card with HARNESS_LANE_STREAMS'
lane_next nix --arg streams 'ops=DevOps' > "$work/out" || fail 'the selection did not run for a lane outside the binding'
[ ! -s "$work/out" ] || fail 'a lane outside the binding selected a card'

# Without a binding the filter fails: no lane list is built in. An empty
# argument is refused, not replaced by HARNESS_LANE_STREAMS.
for board in board empty; do
  for binding in absent 'empty over the environment'; do
    arguments=() environment=()
    [ "$binding" = absent ] || { arguments=(--arg streams ''); environment=("HARNESS_LANE_STREAMS=$streams"); }
    status=0
    env ${environment[@]+"${environment[@]}"} jq -r --arg lane nix --arg mode next --arg skip '' --arg assignee fixture-owner \
      --arg repository fixture/home ${arguments[@]+"${arguments[@]}"} -f "$architecture/backlog.jq" "$work/$board.json" \
      > "$work/out" 2> "$work/error" || status=$?
    [ "$status" = 5 ] || fail "a binding that is $binding returned $status on $board.json"
    [ ! -s "$work/out" ] || fail "a binding that is $binding selected a card on $board.json"
    diff -u <(echo 'jq: error: backlog: the lanes of the project are not set; pass --arg streams') \
      <(sed -E 's/ \(at [^)]*\)//' "$work/error") || fail "wrong error for a binding that is $binding on $board.json"
  done
done

# A binding that is empty, holds an entry that is not <lane>=<workstream>[,...], or names
# a lane twice is refused, also on a board with no issue.
while IFS='|' read -r binding message; do
  for board in board empty; do
  status=0
  jq -r --arg lane nix --arg mode next --arg skip '' --arg assignee fixture-owner --arg repository fixture/home \
    --arg streams "$binding" -f "$architecture/backlog.jq" "$work/$board.json" > "$work/out" 2> "$work/error" || status=$?
  [ "$status" = 5 ] || fail "the binding '$binding' returned $status on $board.json"
  [ ! -s "$work/out" ] || fail "the binding '$binding' selected a card on $board.json"
  diff -u <(echo "jq: error: backlog: $message") <(sed -E 's/ \(at [^)]*\)//' "$work/error") ||
    fail "wrong error for the binding '$binding' on $board.json"
  done
done <<'BINDINGS'
|the lanes of the project are not set; pass --arg streams
 |the lanes of the project are not set; pass --arg streams
nix=DevOps nix|nix in the lane streams is not <lane>=<workstream>[,<workstream>...]
nix=|nix= in the lane streams is not <lane>=<workstream>[,<workstream>...]
=DevOps|=DevOps in the lane streams is not <lane>=<workstream>[,<workstream>...]
nix=DevOps,,Shared|nix=DevOps,,Shared in the lane streams is not <lane>=<workstream>[,<workstream>...]
nix=Dev=Ops|nix=Dev=Ops in the lane streams is not <lane>=<workstream>[,<workstream>...]
nix=DevOps runtime=Runtime nix=Shared|the lane nix is named twice in the lane streams
BINDINGS

# An item with a number and no repository is refused, and the error names it.
# A draft item with no number is no issue and stays unread.
jq '.items += [{"content":{"number":301},"title":"No repository","kind":"Task"},{"content":{"number":302,"repository":""},"title":"Empty repository"},{"title":"Draft"}]' \
  "$work/board.json" > "$work/unowned.json"
for mode in next status; do
  status=0
  jq -r --arg lane nix --arg mode "$mode" --arg skip '' --arg assignee fixture-owner \
    --arg repository fixture/home --arg streams "$streams" -f "$architecture/backlog.jq" "$work/unowned.json" > "$work/out" 2> "$work/error" || status=$?
  [ "$status" = 5 ] || fail "an item with no repository returned $status in mode $mode"
  [ ! -s "$work/out" ] || fail "an item with no repository gave output in mode $mode"
  diff -u <(echo 'jq: error: backlog: item #301 has a number and no repository') \
    <(sed -E 's/ \(at [^)]*\)//' "$work/error") || fail "wrong error for an item with no repository in mode $mode"
done

# The text of a link is read from where it starts to /issues/<number>. A board
# with the merged card 137, the open card 140 of another lane and the open card
# 210, which holds the body, shows what the body names: the first line of the
# status, then the cards outside the lane that it waits for.
cat > "$work/links.json" <<'BOARD'
{"items":[
  {"content":{"number":137,"repository":"fixture/home"},"title":"Merged","kind":"Task","phase":"Phase 1","workstream":"DevOps","status":"Merged","assignees":["fixture-owner"]},
  {"content":{"number":140,"repository":"fixture/home"},"title":"Open","kind":"Task","phase":"Phase 1","workstream":"Runtime","status":"Active","assignees":["fixture-owner"]}
]}
BOARD
named() { # body of the dependencies of the card 210, and what stands between the heading and it
  local newline=$'\n'
  jq --arg body "## Dependencies${2-$newline}$1" '.items += [{"content":{"number":210,"repository":"fixture/home","body":$body},"title":"Holds links","kind":"Task","phase":"Phase 1","workstream":"DevOps","status":"Active","sequence":1,"assignees":["fixture-owner"]}]' \
    "$work/links.json" > "$work/named.json"
  jq -r --arg lane nix --arg mode status --arg skip '' --arg assignee fixture-owner \
    --arg repository fixture/home --arg streams "$streams" -f "$architecture/backlog.jq" "$work/named.json" | sed -n '1p;/^cards outside/,$p'
}
none='open 1, ready 1, waiting for Joel'"'"'s answer 0
cards outside the run of this lane that block open cards:'
card='open 1, ready 0, waiting for Joel'"'"'s answer 0
cards outside the run of this lane that block open cards:
  #140 Task Runtime Phase 1 fixture-owner blocks 1: Open'
key() { # the key of a link that blocks, and what it shows
  printf "open 1, ready 0, waiting for Joel's answer 0\ncards outside the run of this lane that block open cards:\n  %s not in the project blocks 1" "$1"
}
upstream=https://github.com/other/upstream
while IFS='|' read -r label body expected; do
  body=$(printf '%b' "$body")
  case $expected in
    none) expected=$none ;;
    card) expected=$card ;;
    *) expected=$(key "$expected") ;;
  esac
  diff -u <(printf '%s\n' "$expected") <(named "$body") || fail "wrong dependencies for $label"
done <<'CASES'
host and one path part|https://fixture/home/issues/140|https://fixture/home#140
a closing parenthesis ends the text|https://tracker.example/area(v2)/issues/140|none
a number ends the link|https://github.com/other/upstream/issues/999/issues/140|other/upstream#999
a link to another repository|https://github.com/other/upstream/issues/140|other/upstream#140
a link to the API|https://api.github.com/repos/other/upstream/issues/140|other/upstream#140
a Markdown link|[x](https://github.com/Fixture/Home/issues/140)|card
an angle link|<https://github.com/fixture/home/issues/140>|card
a path of the project at the start|/issues/140|card
a Markdown mark|**/issues/140**|**#140
text before a scheme|**https://fixture/home/issues/140**|**https://fixture/home#140
no scheme and a host|//fixture/home/issues/140|//fixture/home#140
an empty path part after a host|https://fixture//home/issues/140|https://fixture//home#140
an empty path part at the start|/Home/issues/140|/Home#140
a host after a path part|/https://fixture/home/issues/140|/https://fixture/home#140
a host after a host|https://proxy.example/https://fixture/home/issues/140|https://proxy.example/https://fixture/home#140
a comma ends no link|/issues/140,/issues/141|card
a semicolon is link text|a;/issues/140|a;#140
CASES

# Each character that keeps a link from running on ends the text of a link.
# Opening ones and white space start the link at /issues/, a closing one does
# not, so a link of the project follows only the first.
for character in ' ' $'\t' '(' '[' '<' '"' "'" '`'; do
  [ "$(named "$upstream$character/issues/140")" = "$card" ] || fail "no link of the project after ${character:-white space} at the end of the text of a link"
  [ "$(named "${character}/issues/140")" = "$card" ] || fail "no link of the project after ${character:-white space} at the start of the text"
done
for character in ')' ']' '>'; do
  [ "$(named "$upstream$character/issues/140")" = "$none" ] || fail "a link of the project starts after $character"
  [ "$(named "x$character/issues/140")" = "$none" ] || fail "a link of the project starts after x$character"
done
[ "$(named '/issues/140' '')" = "$card" ] || fail 'no link of the project at the start of the text'
[ "$(named 'a|/issues/140')" = "$(key 'a|#140')" ] || fail 'a bar is link text'
[ "$(named "7/issues/140")" = "$(key '7#140')" ] || fail 'a digit does not begin the text of a link'

echo 'backlog-test: only an issue of the project repository is a card, and a link names a card only with no repository or that of the project'
