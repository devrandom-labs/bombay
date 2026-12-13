#!/usr/bin/env bash
# Run from the repository root. Pass a graph directory to test a modified copy.
set -euo pipefail
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
export HOME=$work/home XDG_STATE_HOME=$work/xdg
mkdir -p "$HOME" "$XDG_STATE_HOME"
graph=${1:-architecture/graph}

jq -r --arg project fixture --arg repository devrandom-labs/fixture -f "$graph/board.jq" <<'INPUT' | diff -u /dev/fd/3 - 3<<'EXPECTED'
{"items":[
  {"content":{"number":1,"title":"A \"title\" with \\","body":"## Dependencies\n/issues/2 /issues/2 /issues/3 /issues/4 /issues/99\n## Notes\n/issues/5"},
   "status":"Active","kind":"Task","phase":"Phase 1","workstream":"Runtime","task ID":"T1","sequence":0.5,
   "labels":["tag","other"],"assignees":["one","two"]},
  {"content":{"number":2},"title":"Fallback","task ID":""},
  {"content":{"number":3,"body":"## Dependencies\n/issues/2"},"status":"Merged","labels":["linux-owed"]},
  {"content":{"number":4,"body":"## Dependencies\n/issues/2"},"labels":["linux-owed"]},
  {"content":{"number":5,"body":"/issues/2"}},
  {"content":{"title":"Draft without a number"}}
]}
INPUT
<urn:harness:fixture:card:1> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <urn:harness:v0:WorkItem> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:1> <urn:harness:v0:number> "1"^^<http://www.w3.org/2001/XMLSchema#integer> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:1> <urn:harness:v0:title> "A \"title\" with \\" <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:1> <urn:harness:v0:status> "Active" <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:1> <urn:harness:v0:kind> "Task" <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:1> <urn:harness:v0:phase> "Phase 1" <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:1> <urn:harness:v0:workstream> "Runtime" <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:1> <urn:harness:v0:taskId> "T1" <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:1> <urn:harness:v0:sequence> "0.5"^^<http://www.w3.org/2001/XMLSchema#decimal> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:1> <urn:harness:v0:label> "tag" <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:1> <urn:harness:v0:label> "other" <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:1> <urn:harness:v0:assignee> "one" <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:1> <urn:harness:v0:assignee> "two" <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:1> <urn:harness:v0:dependsOn> <urn:harness:fixture:card:2> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:1> <urn:harness:v0:dependsOn> <urn:harness:fixture:card:3> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:1> <urn:harness:v0:dependsOn> <urn:harness:fixture:card:4> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:1> <urn:harness:v0:dependsOn> <urn:harness:fixture:card:99> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:1> <urn:harness:v0:state> "open" <urn:harness:fixture:derived:board> .
<urn:harness:fixture:card:1> <urn:harness:v0:missingDependency> <urn:harness:fixture:card:99> <urn:harness:fixture:derived:board> .
<urn:harness:fixture:card:1> <urn:harness:v0:waitsFor> <urn:harness:fixture:card:2> <urn:harness:fixture:derived:board> .
<urn:harness:fixture:card:2> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <urn:harness:v0:WorkItem> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:2> <urn:harness:v0:number> "2"^^<http://www.w3.org/2001/XMLSchema#integer> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:2> <urn:harness:v0:title> "Fallback" <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:2> <urn:harness:v0:state> "open" <urn:harness:fixture:derived:board> .
<urn:harness:fixture:card:3> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <urn:harness:v0:WorkItem> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:3> <urn:harness:v0:number> "3"^^<http://www.w3.org/2001/XMLSchema#integer> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:3> <urn:harness:v0:title> "" <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:3> <urn:harness:v0:status> "Merged" <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:3> <urn:harness:v0:label> "linux-owed" <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:3> <urn:harness:v0:dependsOn> <urn:harness:fixture:card:2> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:3> <urn:harness:v0:state> "merged" <urn:harness:fixture:derived:board> .
<urn:harness:fixture:card:4> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <urn:harness:v0:WorkItem> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:4> <urn:harness:v0:number> "4"^^<http://www.w3.org/2001/XMLSchema#integer> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:4> <urn:harness:v0:title> "" <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:4> <urn:harness:v0:label> "linux-owed" <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:4> <urn:harness:v0:dependsOn> <urn:harness:fixture:card:2> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:4> <urn:harness:v0:state> "linux-owed" <urn:harness:fixture:derived:board> .
<urn:harness:fixture:card:5> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <urn:harness:v0:WorkItem> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:5> <urn:harness:v0:number> "5"^^<http://www.w3.org/2001/XMLSchema#integer> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:5> <urn:harness:v0:title> "" <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:5> <urn:harness:v0:state> "open" <urn:harness:fixture:derived:board> .
EXPECTED

# An issue of another repository keeps a node of its own, even with the number of a card.
jq -r --arg project fixture --arg repository devrandom-labs/fixture -f "$graph/board.jq" <<'INPUT' | diff -u /dev/fd/3 - 3<<'EXPECTED'
{"items":[
  {"content":{"number":7,"repository":"devrandom-labs/fixture"},"title":"Card","status":"Active","kind":"Task","workstream":"DevOps","assignees":["one"]},
  {"content":{"number":7,"repository":"Devrandom-Labs/Other"},"title":"Upstream","status":"Active","kind":"Task","workstream":"DevOps","assignees":["one"],"labels":["tag"]},
  {"content":{"number":8,"repository":"devrandom-labs/fixture","body":"## Dependencies\nhttps://github.com/devrandom-labs/other/issues/7\n/issues/7"},"title":"Waits"},
  {"content":{"number":9,"repository":"devrandom-labs/fixture","body":"## Dependencies\nhttps://github.com/devrandom-labs/other/issues/70"},"title":"Missing"}
]}
INPUT
<urn:harness:fixture:card:7> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <urn:harness:v0:WorkItem> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:7> <urn:harness:v0:number> "7"^^<http://www.w3.org/2001/XMLSchema#integer> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:7> <urn:harness:v0:title> "Card" <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:7> <urn:harness:v0:status> "Active" <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:7> <urn:harness:v0:kind> "Task" <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:7> <urn:harness:v0:workstream> "DevOps" <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:7> <urn:harness:v0:assignee> "one" <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:7> <urn:harness:v0:state> "open" <urn:harness:fixture:derived:board> .
<urn:harness:fixture:issue:devrandom-labs/other:7> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <urn:harness:v0:WorkItem> <urn:harness:fixture:source:board> .
<urn:harness:fixture:issue:devrandom-labs/other:7> <urn:harness:v0:number> "7"^^<http://www.w3.org/2001/XMLSchema#integer> <urn:harness:fixture:source:board> .
<urn:harness:fixture:issue:devrandom-labs/other:7> <urn:harness:v0:title> "Upstream" <urn:harness:fixture:source:board> .
<urn:harness:fixture:issue:devrandom-labs/other:7> <urn:harness:v0:repository> "devrandom-labs/other" <urn:harness:fixture:source:board> .
<urn:harness:fixture:issue:devrandom-labs/other:7> <urn:harness:v0:status> "Active" <urn:harness:fixture:source:board> .
<urn:harness:fixture:issue:devrandom-labs/other:7> <urn:harness:v0:label> "tag" <urn:harness:fixture:source:board> .
<urn:harness:fixture:issue:devrandom-labs/other:7> <urn:harness:v0:state> "open" <urn:harness:fixture:derived:board> .
<urn:harness:fixture:card:8> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <urn:harness:v0:WorkItem> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:8> <urn:harness:v0:number> "8"^^<http://www.w3.org/2001/XMLSchema#integer> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:8> <urn:harness:v0:title> "Waits" <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:8> <urn:harness:v0:dependsOn> <urn:harness:fixture:card:7> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:8> <urn:harness:v0:dependsOn> <urn:harness:fixture:issue:devrandom-labs/other:7> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:8> <urn:harness:v0:state> "open" <urn:harness:fixture:derived:board> .
<urn:harness:fixture:card:8> <urn:harness:v0:waitsFor> <urn:harness:fixture:card:7> <urn:harness:fixture:derived:board> .
<urn:harness:fixture:card:8> <urn:harness:v0:waitsFor> <urn:harness:fixture:issue:devrandom-labs/other:7> <urn:harness:fixture:derived:board> .
<urn:harness:fixture:card:9> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <urn:harness:v0:WorkItem> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:9> <urn:harness:v0:number> "9"^^<http://www.w3.org/2001/XMLSchema#integer> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:9> <urn:harness:v0:title> "Missing" <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:9> <urn:harness:v0:dependsOn> <urn:harness:fixture:issue:devrandom-labs/other:70> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:9> <urn:harness:v0:state> "open" <urn:harness:fixture:derived:board> .
<urn:harness:fixture:card:9> <urn:harness:v0:missingDependency> <urn:harness:fixture:issue:devrandom-labs/other:70> <urn:harness:fixture:derived:board> .
EXPECTED

# A link names a repository by any run of characters, and the node of it stays a valid IRI.
jq -r --arg project fixture --arg repository devrandom-labs/fixture -f "$graph/board.jq" <<'INPUT' | awk '/v0:dependsOn/' | diff -u /dev/fd/3 -  3<<'EXPECTED'
{"items":[{"content":{"number":8,"repository":"devrandom-labs/fixture","body":"## Dependencies\n|other/repo/issues/7|\nhttps://github.com/{org}/{repo}/issues/9\nhttps://example.com/100%/repo/issues/10\nhttps://example.com/a#b/c/issues/7"},"title":"Card"}]}
INPUT
<urn:harness:fixture:card:8> <urn:harness:v0:dependsOn> <urn:harness:fixture:issue:100%25/repo:10> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:8> <urn:harness:v0:dependsOn> <urn:harness:fixture:issue:a%23b/c:7> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:8> <urn:harness:v0:dependsOn> <urn:harness:fixture:issue:%7Borg%7D/%7Brepo%7D:9> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:8> <urn:harness:v0:dependsOn> <urn:harness:fixture:issue:%7Cother/repo:7> <urn:harness:fixture:source:board> .
EXPECTED

# Malformed links follow backlog.jq: a host is not part of a repository name, a closing
# delimiter starts no link, and a number ends the link before a trailing /issues/<n>.
jq -r --arg project fixture --arg repository devrandom-labs/fixture -f "$graph/board.jq" <<'INPUT' | awk '/v0:(dependsOn|missingDependency|waitsFor)/' | diff -u /dev/fd/3 - 3<<'EXPECTED'
{"items":[
  {"content":{"number":7,"repository":"devrandom-labs/fixture"},"title":"Card","status":"Active"},
  {"content":{"number":10,"repository":"devrandom-labs/fixture","body":"## Dependencies\nhttps://devrandom-labs/fixture/issues/7"},"title":"Host and one path part"},
  {"content":{"number":11,"repository":"devrandom-labs/fixture","body":"## Dependencies\nhttps://tracker.example/area(v2)/issues/7"},"title":"Closing paren before issues"},
  {"content":{"number":12,"repository":"devrandom-labs/fixture","body":"## Dependencies\nhttps://github.com/other/upstream/issues/999/issues/7"},"title":"Trailing issues after number"}
]}
INPUT
<urn:harness:fixture:card:10> <urn:harness:v0:dependsOn> <urn:harness:fixture:issue:https%3A//devrandom-labs/fixture:7> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:10> <urn:harness:v0:missingDependency> <urn:harness:fixture:issue:https%3A//devrandom-labs/fixture:7> <urn:harness:fixture:derived:board> .
<urn:harness:fixture:card:12> <urn:harness:v0:dependsOn> <urn:harness:fixture:issue:other/upstream:999> <urn:harness:fixture:source:board> .
<urn:harness:fixture:card:12> <urn:harness:v0:missingDependency> <urn:harness:fixture:issue:other/upstream:999> <urn:harness:fixture:derived:board> .
EXPECTED

# Without the repository of the project the loader fails, even on an empty board.
for repository in unset empty; do
  arguments=(--arg project fixture)
  [ "$repository" = unset ] || arguments+=(--arg repository '')
  if echo '{"items":[]}' | jq -r "${arguments[@]}" -f "$graph/board.jq" > "$work/out" 2> "$work/error"; then
    echo "graph-converters-test: board.jq accepted $repository repository" >&2
    exit 1
  fi
  [ ! -s "$work/out" ]
  grep -Fq 'graph: the repository of the project is not set' "$work/error"
done

jq -r --arg project fixture --arg repository devrandom-labs/fixture -f "$graph/board.jq" 2> "$work/warning" <<'INPUT' > "$work/board"
{"items":[{"content":{"number":31},"sequence":"bad"},{"content":{"number":32},"sequence":1e-7}]}
INPUT
awk '/<urn:harness:v0:sequence>/' "$work/board" | diff -u - 3<<'EXPECTED' /dev/fd/3
<urn:harness:fixture:card:32> <urn:harness:v0:sequence> "0.0000001"^^<http://www.w3.org/2001/XMLSchema#decimal> <urn:harness:fixture:source:board> .
EXPECTED
diff -u <(printf 'graph: card #31 has a nonnumeric Sequence\n') "$work/warning"

jq -r -L "$graph" --arg project fixture -f "$graph/changes.jq" <<'INPUT' | diff -u /dev/fd/3 - 3<<'EXPECTED'
[
  {"number":15,"title":"A \"change\" with \\","mergedAt":"2026-11-20T09:00:00Z",
   "headRefName":"feat/card-007_work.12-done","mergeCommit":{"oid":"0123456789abcdef"},
   "files":[{"path":"crates/bombay-engine/a b.rs"},{"path":"crates/bombay/src/domain/b.rs"},{"path":"architecture/c.sh"},{"path":"Cargo.toml"}]},
  {"number":16,"title":"Unowned","mergedAt":"2026-11-20T10:00:00Z","headRefName":"fix/version2"}
]
INPUT
<urn:harness:fixture:change:15> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <urn:harness:v0:Change> <urn:harness:fixture:source:pulls> .
<urn:harness:fixture:change:15> <urn:harness:v0:number> "15"^^<http://www.w3.org/2001/XMLSchema#integer> <urn:harness:fixture:source:pulls> .
<urn:harness:fixture:change:15> <urn:harness:v0:title> "A \"change\" with \\" <urn:harness:fixture:source:pulls> .
<urn:harness:fixture:change:15> <urn:harness:v0:mergedAt> "2026-11-20T09:00:00Z"^^<http://www.w3.org/2001/XMLSchema#dateTime> <urn:harness:fixture:source:pulls> .
<urn:harness:fixture:change:15> <urn:harness:v0:commit> "0123456789abcdef" <urn:harness:fixture:source:pulls> .
<urn:harness:fixture:change:15> <urn:harness:v0:commitShort> "0123456789ab" <urn:harness:fixture:source:pulls> .
<urn:harness:fixture:change:15> <urn:harness:v0:implements> <urn:harness:fixture:card:7> <urn:harness:fixture:source:pulls> .
<urn:harness:fixture:change:15> <urn:harness:v0:touches> <urn:harness:fixture:file:crates%2Fbombay-engine%2Fa%20b.rs> <urn:harness:fixture:source:pulls> .
<urn:harness:fixture:file:crates%2Fbombay-engine%2Fa%20b.rs> <urn:harness:v0:path> "crates/bombay-engine/a b.rs" <urn:harness:fixture:source:pulls> .
<urn:harness:fixture:file:crates%2Fbombay-engine%2Fa%20b.rs> <urn:harness:v0:lane> "runtime" <urn:harness:fixture:source:pulls> .
<urn:harness:fixture:change:15> <urn:harness:v0:touches> <urn:harness:fixture:file:crates%2Fbombay%2Fsrc%2Fdomain%2Fb.rs> <urn:harness:fixture:source:pulls> .
<urn:harness:fixture:file:crates%2Fbombay%2Fsrc%2Fdomain%2Fb.rs> <urn:harness:v0:path> "crates/bombay/src/domain/b.rs" <urn:harness:fixture:source:pulls> .
<urn:harness:fixture:file:crates%2Fbombay%2Fsrc%2Fdomain%2Fb.rs> <urn:harness:v0:lane> "domain" <urn:harness:fixture:source:pulls> .
<urn:harness:fixture:change:15> <urn:harness:v0:touches> <urn:harness:fixture:file:architecture%2Fc.sh> <urn:harness:fixture:source:pulls> .
<urn:harness:fixture:file:architecture%2Fc.sh> <urn:harness:v0:path> "architecture/c.sh" <urn:harness:fixture:source:pulls> .
<urn:harness:fixture:file:architecture%2Fc.sh> <urn:harness:v0:lane> "shared" <urn:harness:fixture:source:pulls> .
<urn:harness:fixture:change:15> <urn:harness:v0:touches> <urn:harness:fixture:file:Cargo.toml> <urn:harness:fixture:source:pulls> .
<urn:harness:fixture:file:Cargo.toml> <urn:harness:v0:path> "Cargo.toml" <urn:harness:fixture:source:pulls> .
<urn:harness:fixture:file:Cargo.toml> <urn:harness:v0:lane> "shared" <urn:harness:fixture:source:pulls> .
<urn:harness:fixture:change:16> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <urn:harness:v0:Change> <urn:harness:fixture:source:pulls> .
<urn:harness:fixture:change:16> <urn:harness:v0:number> "16"^^<http://www.w3.org/2001/XMLSchema#integer> <urn:harness:fixture:source:pulls> .
<urn:harness:fixture:change:16> <urn:harness:v0:title> "Unowned" <urn:harness:fixture:source:pulls> .
<urn:harness:fixture:change:16> <urn:harness:v0:mergedAt> "2026-11-20T10:00:00Z"^^<http://www.w3.org/2001/XMLSchema#dateTime> <urn:harness:fixture:source:pulls> .
EXPECTED

cat > "$work/lanes" <<'PATHS'
runtime crates/bombay-macros/src/lib.rs
runtime crates/bombay/src/application/local.rs
runtime crates/bombay/src/application.rs
runtime crates/bombay/src/domain_extra.rs
runtime crates/bombay/tests/local.rs
runtime crates/bombay/tests/compile/fail/active_cannot_initialize_again.rs
runtime crates/bombay/benches/runtime.rs
runtime examples/counter/Cargo.toml
runtime tests/layers/runtime/Cargo.toml
runtime tests/engine-fuzz/Cargo.toml
runtime tests/observe-perf/Cargo.toml
runtime tests/renamed-downstream/Cargo.toml
domain crates/bombay/src/observe.rs
domain tests/observe-tests/Cargo.toml
domain tests/observe-fuzz/Cargo.toml
domain tests/layers/domain-auth/Cargo.toml
domain .cargo/domain-mutants-baseline.json
adapters crates/bombay/src/remote/mod.rs
adapters crates/bombay/src/http.rs
adapters crates/bombay/src/application/remote.rs
adapters crates/bombay/src/application/http.rs
adapters crates/bombay/tests/remote.rs
adapters crates/bombay/tests/node.rs
adapters crates/bombay/tests/axum.rs
adapters crates/bombay/tests/network.rs
adapters crates/bombay/tests/protected_counter.rs
adapters crates/bombay/tests/application_clients.rs
adapters crates/bombay/tests/application_remote_whitebox/mod.rs
adapters tests/layers/remote/Cargo.toml
adapters tests/layers/axum/Cargo.toml
adapters tests/transport-custody/Cargo.toml
adapters examples/axum/Cargo.toml
adapters examples/remote-counter/Cargo.toml
nix flake.nix
nix flake.lock
nix justfile
nix nix/checks.nix
nix tools/check.rs
nix .githooks/pre-commit
nix .github/workflows/checks.yml
nix .cargo/config.toml
nix .cargo/mutants-baseline.json
nix .config/nextest.toml
nix ops/k8s/service.yaml
shared crates/bombay/src/lib.rs
shared crates/bombay/Cargo.toml
shared examples/README.md
shared tests/layers/remote-extra/Cargo.toml
shared docs/arch/architecture.md
shared .agents/project.md
shared AGENTS.md
shared flake.nix.example
shared apps/server/legacy.rs
shared apps/studio/legacy.rs
PATHS
jq -Rn '[inputs | split(" ") | {path: .[1]}] | [{number: 1, files: ., mergedAt: "2026-11-20T09:00:00Z"}]' "$work/lanes" |
  jq -r -L "$graph" --arg project fixture -f "$graph/changes.jq" |
  awk '/ <urn:harness:v0:lane> / { print $1, $3 }' |
  diff -u <(jq -Rr 'split(" ") | "<urn:harness:fixture:file:\(.[1] | @uri)> \(.[0] | tojson)"' "$work/lanes") -

printf '%s\n' $'# comment\tignored\t99' '' $'incomplete\trow' $'invalid\tcount\t-1' \
  $'primitive\tString\t5\tx.rs:7 folder/with space.rs:9 +2' \
  $'oracle-edit\tabc Fix tests\t17\tremoved=10 changed=0 authorized=0 added=7 folder/other%20file.rs' |
  jq -Rr --arg project fixture --arg source quality-facts --arg commit head -f "$graph/facts.jq" |
  diff -u /dev/fd/3 - 3<<'EXPECTED'
<urn:harness:fixture:fact:quality-facts:primitive:String> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <urn:harness:v0:Fact> <urn:harness:fixture:source:quality-facts> .
<urn:harness:fixture:fact:quality-facts:primitive:String> <urn:harness:v0:signal> "primitive" <urn:harness:fixture:source:quality-facts> .
<urn:harness:fixture:fact:quality-facts:primitive:String> <urn:harness:v0:key> "String" <urn:harness:fixture:source:quality-facts> .
<urn:harness:fixture:fact:quality-facts:primitive:String> <urn:harness:v0:count> "5"^^<http://www.w3.org/2001/XMLSchema#integer> <urn:harness:fixture:source:quality-facts> .
<urn:harness:fixture:fact:quality-facts:primitive:String> <urn:harness:v0:atCommit> "head" <urn:harness:fixture:source:quality-facts> .
<urn:harness:fixture:fact:quality-facts:primitive:String> <urn:harness:v0:inFile> <urn:harness:fixture:file:x.rs> <urn:harness:fixture:source:quality-facts> .
<urn:harness:fixture:fact:quality-facts:primitive:String> <urn:harness:v0:place> "x.rs:7" <urn:harness:fixture:source:quality-facts> .
<urn:harness:fixture:fact:quality-facts:primitive:String> <urn:harness:v0:inFile> <urn:harness:fixture:file:folder%2Fwith%20space.rs> <urn:harness:fixture:source:quality-facts> .
<urn:harness:fixture:fact:quality-facts:primitive:String> <urn:harness:v0:place> "folder/with space.rs:9" <urn:harness:fixture:source:quality-facts> .
<urn:harness:fixture:fact:quality-facts:oracle-edit:abc%20Fix%20tests> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <urn:harness:v0:Fact> <urn:harness:fixture:source:quality-facts> .
<urn:harness:fixture:fact:quality-facts:oracle-edit:abc%20Fix%20tests> <urn:harness:v0:signal> "oracle-edit" <urn:harness:fixture:source:quality-facts> .
<urn:harness:fixture:fact:quality-facts:oracle-edit:abc%20Fix%20tests> <urn:harness:v0:key> "abc Fix tests" <urn:harness:fixture:source:quality-facts> .
<urn:harness:fixture:fact:quality-facts:oracle-edit:abc%20Fix%20tests> <urn:harness:v0:count> "17"^^<http://www.w3.org/2001/XMLSchema#integer> <urn:harness:fixture:source:quality-facts> .
<urn:harness:fixture:fact:quality-facts:oracle-edit:abc%20Fix%20tests> <urn:harness:v0:atCommit> "head" <urn:harness:fixture:source:quality-facts> .
<urn:harness:fixture:fact:quality-facts:oracle-edit:abc%20Fix%20tests> <urn:harness:v0:commitShort> "abc" <urn:harness:fixture:source:quality-facts> .
<urn:harness:fixture:fact:quality-facts:oracle-edit:abc%20Fix%20tests> <urn:harness:v0:removed> "10"^^<http://www.w3.org/2001/XMLSchema#integer> <urn:harness:fixture:source:quality-facts> .
<urn:harness:fixture:fact:quality-facts:oracle-edit:abc%20Fix%20tests> <urn:harness:v0:added> "7"^^<http://www.w3.org/2001/XMLSchema#integer> <urn:harness:fixture:source:quality-facts> .
<urn:harness:fixture:fact:quality-facts:oracle-edit:abc%20Fix%20tests> <urn:harness:v0:inFile> <urn:harness:fixture:file:folder%2Fother%20file.rs> <urn:harness:fixture:source:quality-facts> .
EXPECTED

echo 'graph-converters-test: board, changes and facts pass'
