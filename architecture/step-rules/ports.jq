# One line per rule broken in one file under src/ports/, from ports.yml matches.
# $file is that file's path. A re-export is allowed below crate::ports and
# crate::domain only, and one whose root cannot be read is reported.
def modules:
  sub("^.*/src/"; "") | sub("[.]rs$"; "") | sub("/mod$"; "") | split("/");
def root($here; $children):
  gsub("/[*]([^*]|[*]+[^*/])*[*]+/|//[^\n]*"; "")
  | sub("^pub[[:space:]]+use[[:space:]]*"; "") | sub(";$"; "") | gsub("[[:space:]]"; "")
  | sub("[{].*$"; "") | split("::")
  | reduce .[] as $step ({at: null, open: true};
      if $step == "" or (.open | not) then .open = false
      elif .at == null and $step == "crate" then .at = []
      elif .at == null and $step == "self" then .at = $here
      elif $step == "super" and ((.at // $here) | length) > 0 then .at = (.at // $here)[:-1]
      elif .at == null and ($children | index($step)) then .at = $here + [$step]
      elif .at == null then .open = false
      else .at += [$step]
      end)
  | .at // [];
($file | modules) as $here
| map(select(.ruleId == "ports-module") | .metaVariables.single.NAME.text) as $children
| map(select(.ruleId != "ports-module"))
| map(select(.ruleId != "ports-reexport"
    or ((.text | root($here; $children))[0] | . != "ports" and . != "domain")))
| sort_by(.range.start.line)[]
| "  \($file):\(.range.start.line + 1): " + ({
    "ports-lock": "holds a lock",
    "ports-tokio": "names tokio",
    "ports-async-body": "has an async fn with a body",
    "ports-reexport": "re-exports a path outside ports/ and domain/"
  }[.ruleId])
