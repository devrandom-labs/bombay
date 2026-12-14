#!/usr/bin/env bash
# Architecture gate: rule self-tests and the full rule scan.
# Run from the repository root. Pass tests or rules to run one part.
# With no argument, run the self-tests before the rules. Pass slow to run the
# slow self-tests, which no other mode includes.
set -euo pipefail

ignore_host_git_config() {
  export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_SYSTEM=/dev/null
}

# Runs the named shell self-tests in order, without the host's Git configuration.
run_suites() (
  ignore_host_git_config
  unset HARNESS_GLOBAL_STATE
  export GIT_CONFIG_COUNT=3
  export GIT_CONFIG_KEY_0=commit.gpgsign GIT_CONFIG_VALUE_0=false
  export GIT_CONFIG_KEY_1=init.defaultBranch GIT_CONFIG_VALUE_1=main
  export GIT_CONFIG_KEY_2=core.hooksPath GIT_CONFIG_VALUE_2=/dev/null
  local suite
  for suite in "$@"; do
    bash "architecture/tests/$suite-test.sh" < /dev/null
  done
)

run_tests() (
  ast-grep test --config architecture/sgconfig.yml --skip-snapshot-tests
  source architecture/tests/suites.sh
  run_suites "${suites[@]}"
)

run_slow_tests() (
  source architecture/tests/suites.sh
  run_suites "${slow_suites[@]}"
)

run_rules() (
  local scope=(
    crates/bombay-engine/src
    crates/bombay-macros/src
    crates/bombay/src
  )
  ignore_host_git_config
  ast-grep scan --config architecture/sgconfig.yml "${scope[@]}"
  ast-grep scan --config architecture/sgconfig.yml --filter '^no-((axum|tokio-listener)-outside-http|zenoh-outside-remote)$' crates examples tests
  bash architecture/trybuild-group.sh
  bash architecture/dx-audit.sh

  echo "architecture: rules pass for ${scope[*]}"
)

if [ "$#" -eq 0 ]; then
  run_tests
  run_rules
elif [ "$#" -eq 1 ] && [ "$1" = tests ]; then
  run_tests
elif [ "$#" -eq 1 ] && [ "$1" = slow ]; then
  run_slow_tests
elif [ "$#" -eq 1 ] && [ "$1" = rules ]; then
  run_rules
else
  echo "usage: architecture/check.sh [tests|slow|rules]" >&2
  exit 2
fi
