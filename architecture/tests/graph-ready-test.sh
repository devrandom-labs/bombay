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
unset HARNESS_ASSIGNEE HARNESS_REPO HARNESS_LANE_STREAMS GRAPH_PULLS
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
  /\| add end$/ { $0 = $0 " # One lane reads two workstreams;" }
  /^def phases:/ { sub(/\[/, "[\n  "); $0 = $0 " # Phase order" }
  { print }
' "$tree/backlog.jq" > "$work/backlog.jq"
mv -- "$work/backlog.jq" "$tree/backlog.jq"
grep -Fq ' # One lane reads two workstreams;' "$tree/backlog.jq"
grep -Fq ' # Phase order' "$tree/backlog.jq"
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
    (card(17; "DevOps") | .content.repository = "devrandom-labs/other" | .sequence = -3),
    (card(18; "DevOps") | .content.repository = "devrandom-labs/other" | .status = "Merged"),
    (card(19; "DevOps") | .content.body = "## Dependencies\nhttps://\($repository)/issues/6"),
    (card(20; "DevOps") | .content.body = "## Dependencies\nhttps://tracker.example/area(v2)/issues/2"),
    (card(21; "DevOps") | .content.body = "## Dependencies\nhttps://github.com/devrandom-labs/other/issues/18/issues/2")
  ]}' > "$BOARD"

bash "$tree/graph/build.sh" "$data" > /dev/null
while read -r lane stream; do
  jq -r --arg lane "$lane" --arg mode status --arg skip '' --arg assignee "$HARNESS_ASSIGNEE" \
    --arg repository "$HARNESS_REPO" --arg streams "$HARNESS_LANE_STREAMS" \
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
diff -u - "$work/backlog" <<'EXPECTED'
#15	Card 15
#20	Card 20
#21	Card 21
EXPECTED

# Keep the link grammar identical between backlog.jq and graph/board.jq.
extract_grammar() {
  awk '
    /^def (link|dependencies)[(:]/ { definition = 1 }
    definition {
      if ($0 !~ /^[[:space:]]*#/) print
      code = $0
      gsub(/"([^"\\]|\\.)*"/, "\"\"", code)
      sub(/#.*/, "", code)
      if (code ~ /;[[:space:]]*$/) definition = 0
    }
  ' "$1"
}
extract_grammar "$tree/backlog.jq" > "$work/backlog-grammar"
extract_grammar "$tree/graph/board.jq" | sed '$s/ | unique;$/;/' > "$work/board-grammar"
grep -q '^def link(' "$work/backlog-grammar"
grep -q '^def dependencies:' "$work/backlog-grammar"
diff -u "$work/backlog-grammar" "$work/board-grammar"

# Every link case of #794 (backlog-test.sh) must produce the same dependency key in
# graph/board.jq as in backlog.jq, and every emitted IRI must load cleanly into oxigraph.
cat > "$work/links.json" <<'LINKBOARD'
{"items":[
  {"content":{"number":137,"repository":"fixture/home"},"title":"Merged","kind":"Task","phase":"Phase 1","workstream":"DevOps","status":"Merged","assignees":["fixture-owner"]},
  {"content":{"number":140,"repository":"fixture/home"},"title":"Open","kind":"Task","phase":"Phase 1","workstream":"Runtime","status":"Active","assignees":["fixture-owner"]}
]}
LINKBOARD
: > "$work/all-links.nq"
check_link_parity() {
  local label=$1 body=$2 expected=$3 newline=$'\n'
  local sep=${4-$newline}
  local backlog_keys graph_depends graph_missing graph_waits expected_iri
  jq --arg body "## Dependencies${sep}${body}" \
    '.items += [{"content":{"number":210,"repository":"fixture/home","body":$body},"title":"Holds links","kind":"Task","phase":"Phase 1","workstream":"DevOps","status":"Active","sequence":1,"assignees":["fixture-owner"]}]' \
    "$work/links.json" > "$work/link-case.json"
  backlog_keys=$(jq -r --arg lane nix --arg mode status --arg skip '' --arg assignee fixture-owner \
    --arg repository fixture/home --arg streams "$HARNESS_LANE_STREAMS" -f "$tree/backlog.jq" "$work/link-case.json" |
    awk '/^cards outside/{in_list=1; next} in_list && /^  /{sub(/^  /, ""); print $1}')
  jq -r --arg project home --arg repository fixture/home \
    -f "$tree/graph/board.jq" "$work/link-case.json" > "$work/link-case.nq"
  cat "$work/link-case.nq" >> "$work/all-links.nq"
  graph_depends=$(awk '$1 == "<urn:harness:home:card:210>" && $2 == "<urn:harness:v0:dependsOn>" { print $3 }' "$work/link-case.nq")
  graph_missing=$(awk '$1 == "<urn:harness:home:card:210>" && $2 == "<urn:harness:v0:missingDependency>" { print $3 }' "$work/link-case.nq")
  graph_waits=$(awk '$1 == "<urn:harness:home:card:210>" && $2 == "<urn:harness:v0:waitsFor>" { print $3 }' "$work/link-case.nq")
  case "$expected" in
    none)
      [ -z "$backlog_keys" ] || { echo "graph-ready-test: backlog unexpected key for $label: $backlog_keys" >&2; exit 1; }
      [ -z "$graph_depends" ] && [ -z "$graph_missing" ] && [ -z "$graph_waits" ] || {
        echo "graph-ready-test: graph unexpected edges for $label" >&2; exit 1; }
      ;;
    card)
      diff -u <(printf '#140\n') <(printf '%s\n' "$backlog_keys") || { echo "graph-ready-test: backlog mismatch for $label" >&2; exit 1; }
      diff -u <(printf '<urn:harness:home:card:140>\n') <(printf '%s\n' "$graph_depends") || { echo "graph-ready-test: graph dependsOn mismatch for $label" >&2; exit 1; }
      diff -u <(printf '<urn:harness:home:card:140>\n') <(printf '%s\n' "$graph_waits") || { echo "graph-ready-test: graph waitsFor mismatch for $label" >&2; exit 1; }
      [ -z "$graph_missing" ] || { echo "graph-ready-test: unexpected missingDependency for $label: $graph_missing" >&2; exit 1; }
      ;;
    *)
      diff -u <(printf '%s\n' "$expected") <(printf '%s\n' "$backlog_keys") || { echo "graph-ready-test: backlog mismatch for $label" >&2; exit 1; }
      expected_iri=$(jq -nr --arg key "$expected" '
        ($key | capture("^(?<repository>.*)#(?<number>[0-9]+)$"))
        | "<urn:harness:home:issue:\(.repository | split("/") | map(@uri) | join("/")):\(.number)>"')
      diff -u <(printf '%s\n' "$expected_iri") <(printf '%s\n' "$graph_depends") || { echo "graph-ready-test: graph dependsOn mismatch for $label" >&2; exit 1; }
      diff -u <(printf '%s\n' "$expected_iri") <(printf '%s\n' "$graph_missing") || { echo "graph-ready-test: graph missingDependency mismatch for $label" >&2; exit 1; }
      [ -z "$graph_waits" ] || { echo "graph-ready-test: unexpected waitsFor for $label: $graph_waits" >&2; exit 1; }
      ;;
  esac
}
upstream=https://github.com/other/upstream
while IFS='|' read -r label body expected; do
  check_link_parity "$label" "$body" "$expected"
done <<'CASES'
host and one path part (merged card)|https://fixture/home/issues/137|https://fixture/home#137
a closing parenthesis ends the text (merged card)|https://tracker.example/area(v2)/issues/137|none
a number ends the link (merged card)|https://github.com/other/upstream/issues/999/issues/137|other/upstream#999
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
a host alone|https://tracker.example/issues/140|https://tracker.example#140
one path part|other/issues/140|other#140
a Markdown link to upstream|[upstream](other/upstream/issues/140)|other/upstream#140
a tilde in repository|https://github.com/other/up~stream/issues/140|other/up~stream#140
a comma-joined link|https://github.com/fixture/home/issues/140,https://github.com/other/upstream/issues/138|card
a digit begins link text|7/issues/140|7#140
CASES

for character in ' ' $'\t' '(' '[' '<' '"' "'" '`'; do
  check_link_parity "opening $character after link" "$upstream$character/issues/140" card
  check_link_parity "opening $character at start" "${character}/issues/140" card
done
for character in ')' ']' '>'; do
  check_link_parity "closing $character after link" "$upstream$character/issues/140" none
  check_link_parity "closing $character after text" "x$character/issues/140" none
done
check_link_parity 'start of text right after heading' '/issues/140' card ''
check_link_parity 'a bar is link text' 'a|/issues/140' 'a|#140'
if ! oxigraph load --location "$work/links-store" --file "$work/all-links.nq" 2> "$work/links-load.log" ||
    grep -q '^Error while loading file ' "$work/links-load.log"; then
  cat "$work/links-load.log" >&2
  exit 1
fi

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
