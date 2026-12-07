#!/usr/bin/env bash
# Shell self-tests of architecture/check.sh, in execution order.
# shellcheck disable=SC2034 # The runner reads suites.
suites=(
  step
  board
  lookup
  own-processes
  report
  space
  gate
  design-facts
  quality-facts
  graph-converters
  graph
  graph-ready
  open-prs
  measure
  cards
  gate-times
  watch-parks
  turns
  land
  owner-tools
  owner-guard
  lane
  owner-check
  owner-session
  harness
  budget
  owner-registry
  host-series
  diagnostics
  trybuild-group
  dx-audit
)
