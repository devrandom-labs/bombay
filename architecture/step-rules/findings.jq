# Callback and tuple-field matches mark individual slots and capture the
# containing item. A suppressed lint captures the item that its attribute
# decorates, or the body that holds its inner attribute. The other rules match
# the whole item directly. A finding spans the match and its item. An added
# hunk touches a finding that it overlaps. A deleted hunk `<line> <line + 1>
# deleted` touches a hidden-DTO finding that holds both lines, so removing a
# field touches its struct and removing a neighbouring item does not. When
# base-blob suppressions (`old_suppressed`) are supplied, an untouched
# `suppressed-dto-lint` match whose mapped `[old_lint_line, byte_col, lint_name]`
# key (where `byte_col` distinguishes suppressions sharing a line) was not
# present in the base blob (for example after editing or deleting an enclosing
# `impl` header or `#[cfg(test)]`) is also reported. Other rules keep the #504
# contract that a pure deletion touches no legacy item.
def overlaps($deletion_rules; $rule; $first; $last):
  (.[0] | tonumber) as $start | (.[1] | tonumber) as $end
  | if .[2] == "deleted" then
      ($deletion_rules | any(. == $rule)) and $start >= $first and $end <= $last
    else $start <= $last and $end >= $first end;

["tuple-struct-field", "suppressed-dto-lint"] as $deletion_rules
| ($ARGS.named.old_suppressed[0] // null) as $old_suppressed
| ($ARGS.named.head_starts[0] // null) as $head_starts
| ($ranges | rtrimstr("\n") | split("\n") | map(select(. != "") | split(" "))) as $hunks
| map(
    . as $match
    | .ruleId as $rule
    | if $rule != "suppressed-dto-lint" then $match
      else
        (.metaVariables.single.FILE != null) as $file_wide
        | (.metaVariables.single.ATTR.range // .range) as $attr_range
        | [$attr_range, (.metaVariables.single.ITEM.range // .metaVariables.single.FILE.range // $attr_range)] as $spans
        | ($spans | map(.start.line) | min + 1) as $first
        | ($spans | map(.end.line + if .end.column > 0 then 1 else 0 end) | max) as $last
        | (.range.start.line + 1) as $lint_line
        | (if $head_starts != null then (.range.byteOffset.start - $head_starts[.range.start.line]) else .range.start.column end) as $lint_col
        | (.metaVariables.single.NAME.text | ltrimstr("r#")) as $lint_name
        | select(
            if $file_wide then ($hunks | length > 0)
            elif any($hunks[]; overlaps($deletion_rules; $rule; $first; $last)) then true
            elif $old_suppressed != null then
              ($lint_line + ([ $hunks[] | select((.[0] | tonumber) < $lint_line) | ((.[3] // "0") | tonumber) ] | add // 0)) as $old_lint_line
              | (any($old_suppressed[]; . == [$old_lint_line, $lint_col, $lint_name]) | not)
            else false end
          )
      end
  )
| group_by([
    .ruleId,
    (.metaVariables.single.ITEM.range // .metaVariables.single.FILE.range // .metaVariables.single.ATTR.range // .range).byteOffset.start,
    (if .ruleId == "suppressed-dto-lint" then (.metaVariables.single.NAME.text | ltrimstr("r#")) else null end)
  ])[]
| select(.[0].ruleId != "callback-soup" or length >= $callbacks)
| .[0]
| (.metaVariables.single.FILE != null) as $file_wide
| (.metaVariables.single.ATTR.range // .range) as $primary
| [$primary, (.metaVariables.single.ITEM.range // .metaVariables.single.FILE.range // $primary)] as $spans
| ($spans | map(.start.line) | min + 1) as $first
| ($spans | map(.end.line + if .end.column > 0 then 1 else 0 end) | max) as $last
| .ruleId as $rule
| select($rule == "suppressed-dto-lint" or (if $file_wide then ($hunks | length > 0)
    else any($hunks[]; overlaps($deletion_rules; $rule; $first; $last)) end))
| "error[signature-design]: \(.ruleId) at \($file):\($first) (\(.metaVariables.single.NAME.text | ltrimstr("r#")))",
  "note: See bombay.md, Signature & Module Integrity. \(.message)"
