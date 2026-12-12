#!/usr/bin/env bash
# Compare named graph queries with the lane selector on the same fixture board.
set -euo pipefail
architecture=${1:-architecture}
work=$(mktemp -d)
export HOME=$work/home XDG_STATE_HOME=$work/xdg
mkdir -p "$HOME" "$XDG_STATE_HOME"
trap 'rm -rf -- "$work"' EXIT
tree=$work/architecture
data=$work/data
mkdir -p "$tree" "$work/bin"
cp -R "$architecture/graph" "$architecture/backlog.jq" "$architecture/project.env" "$architecture/read-retry.sh" "$tree/"
chmod -R u+w "$tree/"
unset HARNESS_ASSIGNEE HARNESS_REPO GRAPH_PULLS
# shellcheck source=architecture/project.env
source "$tree/project.env"
export BOARD=$work/board.json
printf '#!%s\n' "$BASH" > "$tree/board.sh"
cat >> "$tree/board.sh" <<'BOARD'
cat "$BOARD"
BOARD
cat > "$work/bin/gh" <<'GH'
#!/bin/sh
[ "$1 $2" = 'api graphql' ] || exit 98
printf '{"data":{"repository":{"pullRequests":{"nodes":[],"pageInfo":{"hasNextPage":false,"endCursor":null}}}}}\n'
GH
chmod +x "$work/bin/gh"
export PATH="$work/bin:$PATH"

# Exercise both multi-line definitions without changing the selector's values.
awk '
  /^def streams:/ { print; print "  # Bombay workstreams;"; next }
  /^  runtime:/ { $0 = $0 " # One lane reads two workstreams;" }
  /^def phases:/ { sub(/\[/, "[\n  "); $0 = $0 " # Phase order" }
  { print }
' "$tree/backlog.jq" > "$work/backlog.jq"
mv -- "$work/backlog.jq" "$tree/backlog.jq"
jq -n --arg assignee "$HARNESS_ASSIGNEE" --arg repository "$HARNESS_REPO" '
  def card($n; $stream): {
    content: {number: $n, repository: $repository}, title: "Card \($n)", workstream: $stream,
    assignees: [$assignee], phase: "Phase 1", sequence: 1, kind: "Task", status: "Active"
  };
  def dep($n): .content.body = "## Dependencies\n/issues/\($n)";
  {items: [
    (card(1; "Runtime") | dep(99)),
    (card(2; "Runtime") | del(.phase)),
    (card(3; "Runtime") | .assignees = ["someone-else"]),
    (card(4; "Runtime") | .labels = ["needs-joel"]),
    (card(5; "Runtime") | .labels = ["linux-owed"] | dep(2)),
    (card(6; "Shared") | .status = "Merged"),
    (card(8; "Runtime") | dep(6)),
    (card(7; "Runtime") | dep(5)),
    (card(9; "Shared") | .phase = "Phase 2" | .sequence = 0),
    (card(10; "Runtime") | del(.sequence)),
    (card(11; "Domain") | .labels = ["linux-owed"]),
    (card(12; "Domain") | .phase = "Phase 3"),
    (card(13; "Adapters") | dep(2)),
    (card(14; "Adapters") | .sequence = -1),
    (card(15; "DevOps") | dep(6)),
    (card(16; "Runtime") | .phase = "Phase 2" | .sequence = -1),
    (card(15; "DevOps") | .content.repository = "devrandom-labs/other" | .sequence = -2 | dep(6)),
    (card(17; "DevOps") | .content.repository = "devrandom-labs/other" | .sequence = -3)
  ]}' > "$BOARD"

bash "$tree/graph/build.sh" "$data" > /dev/null
while read -r lane stream; do
  HARNESS_ASSIGNEE=$HARNESS_ASSIGNEE jq -r --arg lane "$lane" --arg mode status --arg skip '' \
    --arg repository "$HARNESS_REPO" \
    -f "$tree/backlog.jq" "$BOARD" |
    awk '/^ready now:$/ {ready=1; next} ready && /^  #/ {sub(/^  /, ""); print; next} {ready=0}' |
    jq -Rr --slurpfile board "$BOARD" --arg stream "$stream" '
      split("\t") as [$card, $task, $title]
      | select(any($board[0].items[]; "#\(.content.number)" == $card and .workstream == $stream))
      | "\($card)\t\($title)"' > "$work/backlog"
  [ -s "$work/backlog" ]
  bash "$tree/graph/q.sh" "$data" ready "$stream" | awk -F '\t' 'NR > 1 {print $1 "\t" $4}' |
    diff -u "$work/backlog" -
done <<'LANES'
runtime Runtime
runtime Shared
domain Domain
adapters Adapters
nix DevOps
LANES

cp "$tree/backlog.jq" "$work/complete.jq"
for definition in streams phases; do
  # Keep only the header of the selected definition, like the old extraction.
  awk -v header="def $definition:" '
    /^def / { truncated = 0 }
    index($0, header) == 1 { print; truncated = 1; next }
    !truncated { print }
  ' "$work/complete.jq" > "$tree/backlog.jq"
  if bash "$tree/graph/q.sh" "$data" ready Runtime > "$work/out" 2> "$work/error"; then
    echo "graph-ready-test: accepted truncated $definition definition" >&2
    exit 1
  fi
  [ ! -s "$work/out" ]
  grep -q '^jq: error: syntax error' "$work/error"
done
echo 'graph-ready-test: ready matches backlog status for every fixture workstream and rejects truncated definitions'
