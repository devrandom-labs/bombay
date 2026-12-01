# Callback and tuple-field matches mark individual slots and capture the
# containing item. A suppressed lint captures the item that its attribute
# decorates, or the body that holds its inner attribute. The other rules match
# the whole item directly. A finding spans the match and its item. An added
# hunk touches a finding that it overlaps. A deleted hunk `<line> <line + 1>
# deleted` touches a hidden-DTO finding that holds both lines, so removing a
# field touches its struct and removing a neighbouring item does not. Other
# rules keep the #504 contract that a pure deletion touches no legacy item.
["tuple-struct-field", "suppressed-dto-lint"] as $deletion_rules
| ($ranges | split("\n") | map(split(" "))) as $hunks
| group_by([.ruleId, (.metaVariables.single.ITEM.range // .metaVariables.single.FILE.range // .range).byteOffset.start])[]
| select(.[0].ruleId != "callback-soup" or length >= $callbacks)
| .[0]
| (.metaVariables.single.FILE != null) as $file_wide
| [.range, (.metaVariables.single.ITEM.range // .metaVariables.single.FILE.range // .range)] as $spans
| ($spans | map(.start.line) | min + 1) as $first
| ($spans | map(.end.line + if .end.column > 0 then 1 else 0 end) | max) as $last
| .ruleId as $rule
| select(if $file_wide then ($hunks | length > 0)
    else any($hunks[];
      (.[0] | tonumber) as $start | (.[1] | tonumber) as $end
      | if .[2] == "deleted" then
          ($deletion_rules | any(. == $rule)) and $start >= $first and $end <= $last
        else $start <= $last and $end >= $first end) end)
| "error[signature-design]: \(.ruleId) at \($file):\($first) (\(.metaVariables.single.NAME.text | ltrimstr("r#")))",
  "note: See bombay.md, Signature & Module Integrity. \(.message)"
