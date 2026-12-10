#!/usr/bin/env bash
# Test that the backlog keys a board item by its repository and its number.
set -euo pipefail
architecture=${1:-architecture}
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
unset HARNESS_REPO HARNESS_ASSIGNEE
fail() { echo "backlog-test: $*" >&2; exit 1; }

# The board of fixture/home also holds two issues of other/upstream. Each has
# the number of a merged card of fixture/home: 137 comes before its card and
# 138 after it, so no order of the items hides one behind the other. GitHub
# allows no "~" in a name; a link with one must still keep its repository.
cat > "$work/board.json" <<'BOARD'
{"items":[
  {"content":{"number":137,"repository":"other/upstream"},"title":"Upstream defect","assignees":["fixture-owner"]},
  {"content":{"number":137,"repository":"fixture/home"},"title":"Merged home card","kind":"Task","phase":"Phase 1","workstream":"DevOps","status":"Merged","assignees":["fixture-owner"]},
  {"content":{"number":138,"repository":"fixture/home"},"title":"Second merged home card","kind":"Task","phase":"Phase 1","workstream":"DevOps","status":"Merged","assignees":["fixture-owner"]},
  {"content":{"number":138,"repository":"other/upstream"},"title":"Upstream task with every board field","kind":"Task","phase":"Phase 1","workstream":"DevOps","status":"Active","sequence":0,"assignees":["fixture-owner"]},
  {"content":{"number":201,"repository":"fixture/home","body":"## Dependencies\nhttps://github.com/Other/Upstream/issues/137"},"title":"Waits for the upstream defect","kind":"Task","phase":"Phase 1","workstream":"DevOps","status":"Active","sequence":1,"assignees":["fixture-owner"]},
  {"content":{"number":202,"repository":"fixture/home","body":"## Dependencies\n/issues/137\nhttps://github.com/Fixture/Home/issues/138"},"title":"Waits for the merged home cards","kind":"Task","phase":"Phase 1","workstream":"DevOps","status":"Active","sequence":2,"assignees":["fixture-owner"]},
  {"content":{"number":203,"repository":"fixture/home"},"title":"No kind","phase":"Phase 1","workstream":"DevOps","status":"Active","assignees":["fixture-owner"]},
  {"content":{"number":204,"repository":"fixture/home","body":"## Dependencies\nhttps://github.com/other/upstream/issues/138\nhttps://github.com/other/upstream/issues/999\nhttps://github.com/other/up~stream/issues/137"},"title":"Waits for three upstream issues","kind":"Task","phase":"Phase 1","workstream":"DevOps","status":"Active","sequence":3,"assignees":["fixture-owner"]}
]}
BOARD

backlog() { # mode, further jq arguments
  local mode=$1
  shift
  jq -r --arg lane nix --arg mode "$mode" --arg skip '' --arg assignee fixture-owner \
    --arg repository fixture/home "$@" -f "$architecture/backlog.jq" "$work/board.json"
}

backlog status > "$work/out" || fail 'the status did not run'
diff -u - "$work/out" <<'EXPECTED' || fail 'wrong status'
open 3, ready 1, waiting for Joel's answer 0
ready now:
  #202	-	Waits for the merged home cards
cards outside the run of this lane that block open cards:
  other/upstream#137 - - - fixture-owner blocks 1: Upstream defect
  other/upstream#138 Task DevOps Phase 1 fixture-owner blocks 1: Upstream task with every board field
  other/upstream#999 not in the project blocks 1
  other/up~stream#137 not in the project blocks 1
EXPECTED

backlog next > "$work/out" || fail 'the selection did not run'
diff -u - "$work/out" <<'EXPECTED' || fail 'wrong next card'
#202	-	Waits for the merged home cards
EXPECTED

backlog state --arg number 138 > "$work/out" || fail 'the state did not run'
diff -u <(echo merged) "$work/out" || fail 'the state of #138 is not that of the home card'

backlog dependents --arg number 137 > "$work/out" || fail 'the dependents did not run'
diff -u <(echo 1) "$work/out" || fail 'wrong dependents of the home card #137'

backlog measure > "$work/out" || fail 'the measure did not run'
diff -u - "$work/out" <<'EXPECTED' || fail 'wrong measure'
Phase 1 task cards Merged: 2 of 5
  DevOps: 2 of 5 Merged, Active 3
Phase 1 plan cards (with a Task ID) Merged: 0 of 0
Phase 1 cards made during the work (no Task ID) Merged: 2 of 5
open cards of fixture-owner with missing board fields:
  #203 kind=null phase=Phase 1 workstream=DevOps status=Active No kind
cards with needs-joel:
cards that open tasks wait for and no run can select:
  other/upstream#137 kind=null phase=null workstream=null status=null assignees=fixture-owner blocks 1 Upstream defect
  other/upstream#138 kind=Task phase=Phase 1 workstream=DevOps status=Active assignees=fixture-owner blocks 1 Upstream task with every board field
cards that block the most open Phase 1 tasks:
  other/upstream#137 (no status) blocks 1
  other/upstream#138 (Active) blocks 1
  other/upstream#999 (not on the board) blocks 1
  other/up~stream#137 (not on the board) blocks 1
open cards in a dependency loop:
  none
EXPECTED

# The environment names the repository when no argument does.
HARNESS_REPO=Fixture/Home jq -r --arg lane nix --arg mode next --arg skip '' --arg assignee fixture-owner \
  -f "$architecture/backlog.jq" "$work/board.json" > "$work/out" || fail 'the selection did not run with HARNESS_REPO'
diff -u <(printf '#202\t-\tWaits for the merged home cards\n') "$work/out" || fail 'wrong next card with HARNESS_REPO'

for repository in absent ''; do
  arguments=()
  [ "$repository" = absent ] || arguments=(--arg repository "$repository")
  status=0
  jq -r --arg lane nix --arg mode next --arg skip '' --arg assignee fixture-owner \
    ${arguments[@]+"${arguments[@]}"} -f "$architecture/backlog.jq" "$work/board.json" > "$work/out" 2> "$work/error" || status=$?
  [ "$status" = 5 ] || fail "a repository that is ${repository:-empty} returned $status"
  [ ! -s "$work/out" ] || fail "a repository that is ${repository:-empty} selected a card"
  diff -u <(echo 'jq: error: backlog: the repository of the project is not set; pass --arg repository') \
    <(sed -E 's/ \(at [^)]*\)//' "$work/error") || fail "wrong error for a repository that is ${repository:-empty}"
done

echo 'backlog-test: only an issue of the project repository is a card, and a link to another repository keeps its repository'
