#!/usr/bin/env bash
# Architecture gate: rule self-tests, the rule scan and the complexity ceiling.
# Run from the repository root. Pass tests or rules to run one part.
# With no argument, run the self-tests before the rules.
set -euo pipefail

ignore_host_git_config() {
  export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_SYSTEM=/dev/null
}

run_tests() (
  ast-grep test --config architecture/sgconfig.yml --skip-snapshot-tests
  ignore_host_git_config
  export GIT_CONFIG_COUNT=3
  export GIT_CONFIG_KEY_0=commit.gpgsign GIT_CONFIG_VALUE_0=false
  export GIT_CONFIG_KEY_1=init.defaultBranch GIT_CONFIG_VALUE_1=main
  export GIT_CONFIG_KEY_2=core.hooksPath GIT_CONFIG_VALUE_2=/dev/null
  source architecture/tests/suites.sh
  local suite
  for suite in "${suites[@]}"; do
    bash "architecture/tests/$suite-test.sh" < /dev/null
  done
)

run_rules() (
  local scope=(
    crates/bombay-engine/src
    crates/bombay-macros/src
    crates/bombay/src/observe
    crates/bombay/src/domain
    crates/bombay/src/http
  )
  ceiling=15
  ignore_host_git_config
  ast-grep scan --config architecture/sgconfig.yml "${scope[@]}"
  ast-grep scan --config architecture/sgconfig.yml --filter '^no-((axum|tokio-listener)-outside-http|zenoh-outside-remote)$' crates examples tests

  if command -v rust-code-analysis-cli >/dev/null 2>&1; then
    local complexity_scope=(
      crates/bombay/src/observe
      crates/bombay/src/domain
    )
    report=$(mktemp -d)
    trap 'rm -rf "$report"' EXIT
    for dir in "${complexity_scope[@]}"; do
      rust-code-analysis-cli --metrics --output-format json --output "$report" --paths "$dir" > /dev/null
    done
    over=$(fd --unrestricted --extension json . "$report" --exec-batch jq -r --argjson ceiling "$ceiling" '
      input_filename as $file
      | .. | objects | select(.kind == "function" and .metrics.cognitive.sum > $ceiling)
      | "\($file | sub("\\.json$"; "")):\(.start_line) \(.name): \(.metrics.cognitive.sum)"
    ')
    if [ -n "$over" ]; then
      echo "error[cognitive-complexity]: functions above cognitive complexity $ceiling:"
      echo "$over"
      echo "note: Source: SonarSource S3776; Campbell, Cognitive Complexity (2018)."
      echo "      Fix: name each decision as a pure function or move a rule to its owning domain crate."
      exit 1
    fi
  fi
  echo "architecture: rules pass for ${scope[*]}"
)

if [ "$#" -eq 0 ]; then
  run_tests
  run_rules
elif [ "$#" -eq 1 ] && [ "$1" = tests ]; then
  run_tests
elif [ "$#" -eq 1 ] && [ "$1" = rules ]; then
  run_rules
else
  echo "usage: architecture/check.sh [tests|rules]" >&2
  exit 2
fi
