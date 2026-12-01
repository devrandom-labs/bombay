# Merged pull requests (gh pr list --json number,title,mergedAt,mergeCommit,headRefName,files)
# -> N-Quads for the harness graph, version 0.
# Use: jq -r --arg project bombay -f changes.jq pulls.json > changes.nq
# A change implements the card whose number is the first digits-only part of its branch
# name (the rule of the bindings and of architecture/backlog.jq). A change touches files;
# a file belongs to a lane by its path (AGENTS.md and architecture/step.sh).
def xsd($t): "^^<http://www.w3.org/2001/XMLSchema#\($t)>";
def v($n): "<urn:harness:v0:\($n)>";
def card($n): "<urn:harness:\($project):card:\($n)>";
def change($n): "<urn:harness:\($project):change:\($n)>";
def file($p): "<urn:harness:\($project):file:\($p | @uri)>";
def src: "<urn:harness:\($project):source:pulls>";
def lit: tojson;
def lane($p):
  ($p | split("/")) as [$root, $area, $entry, $module, $child]
  | if $p == ".cargo/domain-mutants-baseline.json" then "domain"
    elif ($p | IN("flake.nix", "flake.lock", "justfile")) or
       ($root | IN("nix", "tools", ".githooks", ".github", ".cargo", ".config", "ops")) then "nix"
    elif $root == "crates" and ($area | IN("bombay-engine", "bombay-macros")) then "runtime"
    elif $root == "crates" and $area == "bombay" then
      if $entry == "src" then
        if ($module | IN("observe", "observe.rs", "domain", "domain.rs")) then "domain"
        elif ($module | IN("remote", "remote.rs", "http", "http.rs")) or
             ($module == "application" and ($child | test("^(node|http)"))) then "adapters"
        elif $module == "lib.rs" then "shared"
        else "runtime" end
      elif $entry == "tests" then
        if ($module | test("^(remote|node|axum|network|protected_counter|application_clients)")) then "adapters"
        else "runtime" end
      elif $entry == "benches" then "runtime"
      else "shared" end
    elif $root == "tests" then
      if ($area | IN("observe-tests", "observe-fuzz")) or
         ($area == "layers" and ($entry | startswith("domain-"))) then "domain"
      elif $area == "transport-custody" or ($area == "layers" and ($entry | IN("remote", "axum"))) then "adapters"
      elif ($area | IN("engine-fuzz", "observe-perf", "renamed-downstream")) or
           ($area == "layers" and $entry == "runtime") then "runtime"
      else "shared" end
    elif $root == "examples" and ($area | IN("remote-counter", "axum")) then "adapters"
    elif $root == "examples" and $area != "README.md" then "runtime"
    else "shared" end;
def owner: [(.headRefName // "") | splits("[/_.-]") | select(test("^[0-9]+$")) | tonumber][0];

.[] | change(.number) as $s
| ( "\($s) <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> \(v("Change")) \(src) .",
    "\($s) \(v("number")) \"\(.number)\"\(xsd("integer")) \(src) .",
    "\($s) \(v("title")) \(.title | lit) \(src) .",
    "\($s) \(v("mergedAt")) \"\(.mergedAt)\"\(xsd("dateTime")) \(src) .",
    (select(.mergeCommit.oid != null) | "\($s) \(v("commit")) \(.mergeCommit.oid | lit) \(src) .", "\($s) \(v("commitShort")) \(.mergeCommit.oid[0:12] | lit) \(src) ."),
    (owner as $n | select($n != null) | "\($s) \(v("implements")) \(card($n)) \(src) ."),
    ((.files // [])[] | .path as $p
      | "\($s) \(v("touches")) \(file($p)) \(src) .",
        "\(file($p)) \(v("path")) \($p | lit) \(src) .",
        "\(file($p)) \(v("lane")) \(lane($p) | lit) \(src) .") )
