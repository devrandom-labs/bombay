#!/usr/bin/env bash
# Shell self-tests of architecture/check.sh, in execution order.
# shellcheck disable=SC2034 # The runner reads suites.
suites=(
  step
  attribution
  board
  lookup
  own-processes
  bounded
  report
  space
  gate
  design-facts
  quality-facts
  graph-converters
  graph
  graph-ready
  open-prs
  backlog
  measure
  cards
  gate-times
  watch-parks
  turns
  land
  owner-tools
  owner-guard
  controls
  pin-guard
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
  trap-signals
  verify-antigame
)

# Too slow for every pull request (about 25 minutes). CI runs them nightly, on
# manual dispatch and on pull requests that change architecture/ or checks.yml
# (checks.yml, harness_slow). Run them with `just architecture-slow-tests`.
# run-test.sh runs turn-test.sh as its last step.
# shellcheck disable=SC2034 # The runner reads slow_suites.
slow_suites=(
  run
)
