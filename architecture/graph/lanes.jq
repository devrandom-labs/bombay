# Path ownership for reports and graph queries (AGENTS.md, Lanes).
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
             ($module == "application" and (($child // "") | test("^(remote|http)"))) then "adapters"
        elif $module == "lib.rs" then "shared"
        else "runtime" end
      elif $entry == "tests" then
        if (($module // "") | test("^(remote|node|axum|network|protected_counter|application_clients|application_remote)")) then "adapters"
        else "runtime" end
      elif $entry == "benches" then "runtime"
      else "shared" end
    elif $root == "tests" then
      if ($area | IN("observe-tests", "observe-fuzz")) or
         ($area == "layers" and (($entry // "") | startswith("domain-"))) then "domain"
      elif $area == "transport-custody" or ($area == "layers" and ($entry | IN("remote", "axum"))) then "adapters"
      elif ($area | IN("engine-fuzz", "observe-perf", "renamed-downstream")) or
           ($area == "layers" and $entry == "runtime") then "runtime"
      else "shared" end
    elif $root == "examples" and ($area | IN("remote-counter", "axum")) then "adapters"
    elif $root == "examples" and $area != "README.md" then "runtime"
    else "shared" end;
