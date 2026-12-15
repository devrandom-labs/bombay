# Card selection for the automatic run (.agents/project.md, Automatic run).
# Input: `bash architecture/board.sh`.
# Arguments: lane, mode, skip, assignee (HARNESS_ASSIGNEE), repository (HARNESS_REPO)
# and streams (HARNESS_LANE_STREAMS).

# The workstreams of each lane, from the binding "<lane>=<workstream>[,<workstream>...]"
# separated by spaces, tabs or newlines. A lane is named once.
def streams:
  ($ARGS.named.streams // $ENV.HARNESS_LANE_STREAMS) as $binding
  | if $binding == null then
      # Supervisors already running reach this file before they pass --arg streams (#893).
      {
        runtime: ["Runtime", "Shared"],
        domain: ["Domain"],
        adapters: ["Adapters"],
        nix: ["DevOps"],
        store: ["Store", "Shared"],
        identity: ["Identity", "Shared"],
        network: ["Network"],
        server: ["Server", "Shared"],
        studio: ["Studio"]
      }
    elif ($binding | test("^[ \\t\\n]*$")) then
      error("backlog: the lanes of the project are not set; pass --arg streams")
    else
      [$binding | splits("[ \\t\\n]+") | select(. != "")
        | . as $entry
        | (capture("^(?<lane>[^=,]+)=(?<streams>[^=,]+(,[^=,]+)*)$")
          // error("backlog: \($entry) in the lane streams is not <lane>=<workstream>[,<workstream>...]"))]
      | (group_by(.lane) | map(select(length > 1))[0][0].lane) as $twice
      | if $twice != null then error("backlog: the lane \($twice) is named twice in the lane streams")
        else map({(.lane): (.streams | split(","))}) | add end
    end;
def phases: ["Phase 1", "Phase 2", "Phase 3"];
# Supervisors already running may reach this file before they pass --arg assignee.
def target_assignee: ($ARGS.named.assignee // $ENV.HARNESS_ASSIGNEE // "joeldsouzax");
# The board also holds issues of other repositories. GitHub compares the
# names of repositories without case.
def target_repository:
  ($ARGS.named.repository // $ENV.HARNESS_REPO // "")
  | if . == "" then error("backlog: the repository of the project is not set; pass --arg repository")
    else ascii_downcase end;
# board.sh gives every issue its repository, so an item with a number and no
# repository is refused, not taken as a card of the project.
def home($repository): ($repository | ascii_downcase) == target_repository;
def numbered:
  .items[] | select(.content.number != null)
  | if (.content.repository // "") == "" then error("backlog: item #\(.content.number) has a number and no repository") else . end;
# A card goes by its number. An issue of another repository goes by
# "owner/name#number", so it never takes the place of the card with its number.
def issue($repository; $number):
  if home($repository) then $number else "\($repository | ascii_downcase)#\($number)" end;
def card: home(.content.repository);
def shown: if type == "number" then "#\(.)" else . end;
def done:
  if .status == "Merged" then "merged"
  elif (.labels // []) | index("linux-owed") then "linux-owed"
  else null end;
# A link is a run of characters with no space and none of the characters that
# wrap a link in Markdown or HTML, and it ends in /issues/<number>. It starts
# at the start of the text, after white space, or after a character that opens
# a link ( [ < " ' or the backtick. So text that comes right after a closing
# character or after a number starts no link. With nothing before /issues/ it
# is a card of the project. Else the text before /issues/ loses everything up
# to the last // and the host after it, if it has them, and its last two path
# parts name the repository. A host is not a part of that name. Fewer than two
# path parts, or an empty one, name no repository; the link keeps its own text
# as the key, so it blocks the card and shows in the status.
def link($prefix; $number):
  if $prefix == "" then $number
  else ($prefix | sub("^.*//[^/]*/?"; "") | split("/")) as $path
    | if ($path | length) < 2 or ($path[-2:] | any(. == "")) then "\($prefix)#\($number)"
      else issue($path[-2:] | join("/"); $number) end
  end;
def dependencies:
  (.content.body // "") | (split("## Dependencies")[1] // "") | (split("\n## ")[0] // "")
  | [scan("(?<![^\\s(\\[<\"'`])([^\\s()\\[\\]<>\"'`]*?)/issues/([0-9]+)") | link(.[0]; .[1] | tonumber)];
def line: "#\(.content.number)\t\(.["task ID"] // "-")\t\(.title)";

# The conditions under which a lane run can pick a card; `$owned` is the workstreams to accept.
def selectable($owned; $assignee):
  card and .kind == "Task" and .status != "Merged" and .status != "Candidate"
  and ((.assignees // []) | index($assignee) != null)
  and (.workstream as $stream | $owned | index($stream) != null)
  and (.phase as $phase | phases | index($phase) != null);
def every_stream: [streams[][]];

def card_numbers: map("#\(.)") | join(" ");
def merged: map(select(.status == "Merged")) | length;

def loops($cards):
  def prune:
    INDEX(.[]; .number) as $left
    | INDEX(.[].waits[]; .) as $incoming
    | map(select($incoming[.number | tostring] != null)
          | .waits |= map(select($left[tostring] != null))
          | select(.waits != [])) as $kept
    | if length == ($kept | length) then $kept else $kept | prune end;
  [$cards[] | select(done == null) | {number: .content.number, waits: (dependencies | unique)}]
  | sort_by(.number) | prune;

def waited($tasks):
  [$tasks[] | select(.status != "Merged") | dependencies | unique | .[]]
  | group_by(.) | map({number: .[0], blocks: length});

def measure($cards; $by; $assignee):
  ($cards | map(select(.kind == "Task" and .phase == "Phase 1"))) as $phase
  | ($phase | map(select(.["task ID"] != null and .["task ID"] != ""))) as $plan
  | "Phase 1 task cards Merged: \($phase | merged) of \($phase | length)",
    ($phase | group_by(.workstream)[] | "  \(.[0].workstream // "no workstream"): \(merged) of \(length) Merged, Active \(map(select(.status == "Active")) | length)"),
    "Phase 1 plan cards (with a Task ID) Merged: \($plan | merged) of \($plan | length)",
    ($plan | group_by(.workstream)[] | "  \(.[0].workstream // "no workstream"): \(merged) of \(length) Merged"),
    "Phase 1 cards made during the work (no Task ID) Merged: \(($phase | merged) - ($plan | merged)) of \(($phase | length) - ($plan | length))",
    "open cards of \($assignee) with missing board fields:",
    ($cards[] | select(.status != "Merged" and .kind != "Track" and .kind != "Decision")
      | select((.assignees // []) | index($assignee))
      | select(.kind == null or .phase == null or .workstream == null)
      | select((.status == "Candidate" and .phase == null) | not)
      | "  #\(.content.number) kind=\(.kind) phase=\(.phase) workstream=\(.workstream) status=\(.status) \((.title // "")[0:60])"),
    "cards with needs-joel:",
    ($cards[] | select(.status != "Merged") | select((.labels // []) | index("needs-joel"))
      | "  #\(.content.number) \(.workstream // "-") \((.title // "")[0:70])"),
    "cards that open tasks wait for and no run can select:",
    (waited($cards | map(select(selectable(every_stream; $assignee))))
      | map(. + {card: $by[.number | tostring]}
          | select(.card != null and (.card | done == null and (selectable(every_stream; $assignee) | not))))
      | sort_by(-.blocks, .number)
      | if length == 0 then "  none"
        else .[] | "  \(.number | shown) kind=\(.card.kind) phase=\(.card.phase) workstream=\(.card.workstream) status=\(.card.status) assignees=\((.card.assignees // []) | join(",")) blocks \(.blocks) \((.card.title // "")[0:60])"
        end),
    "cards that block the most open Phase 1 tasks:",
    (waited($phase)
      | map(select($by[.number | tostring] | done | not))
      | sort_by(-.blocks, .number) | .[0:6][]
      | $by[.number | tostring] as $blocker
      | "  \(.number | shown) (\(if $blocker == null then "not on the board" else $blocker.status // "no status" end)) blocks \(.blocks)"),
    "open cards in a dependency loop:",
    (loops($cards) | map(.number) | if length == 0 then "  none" else "  " + card_numbers end);

def backlog($cards; $by):
($skip | split(",") | map(select(length > 0) | tonumber)) as $skipped
| [ $cards[]
    | select(selectable(streams[$lane] // []; target_assignee))
    | . + { waits: [dependencies[] | select($by[tostring] | done | not)],
            joel: ((.labels // []) | index("needs-joel") != null) } ]
| sort_by((.phase as $phase | phases | index($phase)),
          (.sequence == null), .sequence, .content.number) as $open
| [$open[] | select(.joel | not) | select(.waits == [])
           | select(.content.number as $n | $skipped | index($n) | not)] as $ready
| if $mode == "next" then
    ([($ARGS.named.branch // "") | splits("[/_.-]")
      | select(test("^[0-9]+$")) | tonumber][0]) as $n
    | ([$open[] | select(.content.number == $n)][0]) as $owner
    | ([$ready[] | select(.content.number == $owner.content.number)][0] // $ready[0]) as $next
    | if $ARGS.named | has("branch") then
        [($owner.content.number // 0), ($ready[0].content.number // 0),
         ($next | if . == null then "" else line end)] | join("\t")
      else ($next // empty | line) end
  elif $mode == "state" then
    $by[$ARGS.named.number // ""] // empty | done // "pending"
  elif $mode == "joel" then
    [$open[] | select(.joel)
             | select(.content.number as $n | $skipped | index($n) | not)] | length
  else
    "open \($open | length), ready \($ready | length), waiting for Joel's answer \([$open[] | select(.joel)] | length)",
    "ready now:",
    ($ready[0:5][] | "  " + line),
    "cards outside the run of this lane that block open cards:",
    ( [$open[].content.number] as $mine
      | [$open[].waits[]] | group_by(.) | map({number: .[0], card: $by[.[0] | tostring], blocks: length})
      | map(select(.number as $n | $mine | index($n) | not))
      | sort_by(-.blocks)[]
      | if .card == null then "  \(.number | shown) not in the project blocks \(.blocks)"
        else "  \(.number | shown) \(.card.kind // "-") \(.card.workstream // "-") \(.card.phase // "-") \(if (.card.assignees // []) == [] then "nobody" else (.card.assignees | join(",")) end) blocks \(.blocks): \(.card.title // "")"
        end ),
    (loops($cards)
      | map(select($by[.number | tostring].workstream as $stream | (streams[$lane] // []) | index($stream)))
      | select(length > 0)
      | "cards of this lane in a dependency loop:",
        (.[] | "  #\(.number) waits for \(.waits | card_numbers)"))
  end;

# A board with no issue must fail too when the repository or the lanes are not set.
target_repository as $project
| streams as $lanes
| [numbered] as $issues
| [$issues[] | select(card)] as $cards
| ($issues | map({key: (issue(.content.repository; .content.number) | tostring), value: .}) | from_entries) as $by
| if $mode == "measure" then measure($cards; $by; target_assignee)
  elif $mode == "dependents" then
    ($by[$ARGS.named.number] // empty | issue(.content.repository; .content.number)) as $key
    | [$cards[] | select(.status != "Merged" and (dependencies | index($key) != null))] | length
  else backlog($cards; $by) end
