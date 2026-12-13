# Board (architecture/board.sh JSON) -> N-Quads for the harness graph, version 0.
# Use: jq -r --arg project labcast-server --arg repository labcast/labcast-server -f board.jq board.json > board.nq
# One named graph holds what the board says (source:board). A second one holds what the
# harness derives from it (derived:board): the state of a card and the edge "waitsFor",
# which exists only while the card is open and the dependency is on the board and not done.
# The rules for "home", "link", "dependency" and "done" are those of architecture/backlog.jq:
# an item of another repository never takes the node of the card with its number.
def xsd($t): "^^<http://www.w3.org/2001/XMLSchema#\($t)>";
def v($n): "<urn:harness:v0:\($n)>";
def card($n): "<urn:harness:\($project):card:\($n)>";
# The key ends in "#<number>". A link can carry any run of characters before /issues/, so
# each "/"-separated part before "#<number>" is percent-encoded to keep the name a valid IRI.
def foreign($key):
  ($key | capture("^(?<repository>.*)#(?<number>[0-9]+)$"))
  | "<urn:harness:\($project):issue:\(.repository | split("/") | map(@uri) | join("/")):\(.number)>";
def target_repository:
  ($ARGS.named.repository // "")
  | if . == "" then error("graph: the repository of the project is not set; pass --arg repository")
    else ascii_downcase end;
def home($repository): (($repository // target_repository) | ascii_downcase) == target_repository;
# A card goes by its number, an issue of another repository by "owner/name#number".
def issue($repository; $number):
  if home($repository) then $number else "\($repository | ascii_downcase)#\($number)" end;
def node: if type == "number" then card(.) else foreign(.) end;
# Same link grammar as architecture/backlog.jq (checked by graph-ready-test.sh): starts at
# the start of text, after white space, or after an opening character ( [ < " ' or backtick.
# Drops everything through the last // and the host after it; fewer than two path parts, or
# an empty one, keep the link text as the key so it never names a card.
def link($prefix; $number):
  if $prefix == "" then $number
  else ($prefix | sub("^.*//[^/]*/?"; "") | split("/")) as $path
    | if ($path | length) < 2 or ($path[-2:] | any(. == "")) then "\($prefix)#\($number)"
      else issue($path[-2:] | join("/"); $number) end
  end;
def own: issue(.content.repository; .content.number);
def src: "<urn:harness:\($project):source:board>";
def der: "<urn:harness:\($project):derived:board>";
def lit: tojson;
def dependencies:
  (.content.body // "") | (split("## Dependencies")[1] // "") | (split("\n## ")[0] // "")
  | [scan("(?<![^\\s(\\[<\"'`])([^\\s()\\[\\]<>\"'`]*?)/issues/([0-9]+)") | link(.[0]; .[1] | tonumber)] | unique;
def done: .status == "Merged" or (((.labels // []) | index("linux-owed")) != null);
# RDF decimals have no exponent. Expand it without rounding the digits.
def decimal:
  tostring | if test("[eE]") then
    capture("^(?<sign>-?)(?<whole>[0-9]+)(?:\\.(?<fraction>[0-9]+))?[eE](?<power>[+-]?[0-9]+)$")
    | (.whole + (.fraction // "")) as $digits
    | ((.whole | length) + (.power | tonumber)) as $point
    | .sign + (if $point <= 0 then "0." + ("0" * -$point // "") + $digits
      elif $point >= ($digits | length) then $digits + ("0" * ($point - ($digits | length)) // "")
      else $digits[:$point] + "." + $digits[$point:] end)
  else . end;

target_repository as $checked
| [.items[] | select(.content.number != null)] as $items
| ($items | map({key: (own | tostring), value: .}) | from_entries) as $by
| $items[]
| (if home(.content.repository) then card(.content.number) else foreign(own) end) as $s
| (home(.content.repository)) as $card
| ( "\($s) <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> \(v("WorkItem")) \(src) .",
    "\($s) \(v("number")) \"\(.content.number)\"\(xsd("integer")) \(src) .",
    "\($s) \(v("title")) \((.title // .content.title // "") | lit) \(src) .",
    (select($card | not) | "\($s) \(v("repository")) \(.content.repository | ascii_downcase | lit) \(src) ."),
    (select(.status != null) | "\($s) \(v("status")) \(.status | lit) \(src) ."),
    (select($card and .kind != null) | "\($s) \(v("kind")) \(.kind | lit) \(src) ."),
    (select($card and .phase != null) | "\($s) \(v("phase")) \(.phase | lit) \(src) ."),
    (select($card and .workstream != null) | "\($s) \(v("workstream")) \(.workstream | lit) \(src) ."),
    (select($card and (.["task ID"] // "") != "") | "\($s) \(v("taskId")) \(.["task ID"] | lit) \(src) ."),
    (select($card and .sequence != null)
      | if (.sequence | type) == "number" then "\($s) \(v("sequence")) \"\(.sequence | decimal)\"\(xsd("decimal")) \(src) ."
        else "graph: card #\(.content.number) has a nonnumeric Sequence\n" | stderr | empty end),
    ((.labels // [])[] | "\($s) \(v("label")) \(. | lit) \(src) ."),
    (select($card) | (.assignees // [])[] | "\($s) \(v("assignee")) \(. | lit) \(src) ."),
    (select($card) | dependencies[] | "\($s) \(v("dependsOn")) \(node) \(src) ."),
    "\($s) \(v("state")) \(if .status == "Merged" then "merged" elif done then "linux-owed" else "open" end | lit) \(der) .",
    (select($card) | dependencies[] | select($by[tostring] == null)
      | "\($s) \(v("missingDependency")) \(node) \(der) ."),
    (select($card and (done | not)) | dependencies[]
      | select($by[tostring] != null and ($by[tostring] | done | not))
      | "\($s) \(v("waitsFor")) \(node) \(der) .") )
