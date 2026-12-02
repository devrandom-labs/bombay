# Convert recorder samples to N-Quads. Old rows may end before the disk column.
def literal($column):
  if . == "?" then empty
  elif $column == "time" or $column == "path" or $column == "disk_device" or $column == "probe_status" then tojson
  elif test("^[0-9]+$") then tojson + "^^<http://www.w3.org/2001/XMLSchema#integer>"
  elif test("^[0-9]+\\.[0-9]+$") then tojson + "^^<http://www.w3.org/2001/XMLSchema#decimal>"
  else empty end;

(input | split("\t")) as $columns
| inputs
| split("\t") as $row
| select($row[0] // "" | test("^[0-9-]{10}( [0-9:]{8}|T[0-9:]{8}Z)$"))
| "<urn:harness:\($project):sample:\($source):\(input_line_number)>" as $sample
| "<urn:harness:\($project):source:\($source)>" as $graph
| range(0; ($row | length)) as $index
| $columns[$index] as $column
| select($column // "" | test("^[a-zA-Z][a-zA-Z0-9_]*$"))
| ($row[$index] | literal($column)) as $value
| "\($sample) <urn:harness:v0:\($column)> \($value) \($graph) ."
