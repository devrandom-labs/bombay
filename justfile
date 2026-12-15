# Enter the pinned environment with `nix develop` (or `direnv allow`).
default:
    @just --list

changes:
    git diff --stat
    git ls-files --others --exclude-standard

# Run Bombay AST architecture rules.
architecture:
    bash architecture/check.sh rules

# Run self-tests of architecture rules and harness scripts.
architecture-tests:
    bash architecture/check.sh tests

# Run the slow supervisor and merge-turn self-tests (about 25 minutes).
architecture-slow-tests:
    bash architecture/check.sh slow

# Run step non-regression checks against STEP_BASE (default origin/main).
step-check:
    bash architecture/step.sh

# Fast local pre-PR gate (AST rules, step non-regression, cargo-deny, rustfmt).
local-gate:
    bash architecture/step.sh
    bash architecture/check.sh rules
    cargo deny --offline check bans licenses sources
    cargo fmt --all -- --check

# Full local Nix flake check gate (optional locally; required on PRs via GitHub Actions).
gate:
    bash architecture/gate.sh

# Print the next ready card of a lane: runtime, domain, adapters, or nix.
next lane skip="": (_cards lane "next" skip)

# Show the ready cards of a lane and external blockers.
backlog lane: (_cards lane "status" "")

_cards lane mode skip:
    #!/usr/bin/env bash
    set -euo pipefail
    source architecture/project.env
    GH_TOKEN=${GH_TOKEN:-$(gh auth token --user "$HARNESS_ASSIGNEE")}
    export GH_TOKEN
    bash architecture/board.sh | jq -r --arg lane {{quote(lane)}} --arg mode {{quote(mode)}} --arg skip {{quote(skip)}} --arg assignee "$HARNESS_ASSIGNEE" --arg repository "$HARNESS_REPO" --arg streams "$HARNESS_LANE_STREAMS" -f architecture/backlog.jq

# Show how a lane flowed over the last N days.
report lane days="7":
    @bash architecture/report.sh {{lane}} {{days}}

# Run one session for the lane's next ready card.
step lane:
    bash architecture/run.sh {{lane}} --once

# Work continuously through the lane's ready cards.
run lane:
    bash architecture/run.sh {{lane}}
