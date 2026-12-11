# Bombay project bindings

Root [AGENTS.md](../AGENTS.md) holds every Bombay rule. This file binds [Patstack](skills/patstack/SKILL.md) to Bombay's tools, lanes, models, and gates.

## Steps

| Patstack step | In Bombay |
| --- | --- |
| Task | A GitHub card selected in [Bombay Project #6](https://github.com/orgs/devrandom-labs/projects/6). Link branch, PR, and checks to `devrandom-labs/bombay#<number>`. |
| Spec ([to-spec](skills/to-spec/SKILL.md)) | The card body: goal, cold-start `file:line` context, a holistic `## Design` section (when adding a domain concept, restructuring a crate or module, or running more than one `logic` step), and numbered steps marked `mechanical` or `logic` with one acceptance check per step. |
| Mode | Full Send ends at the merged PR on `main`. Crate publication to `crates.io` requires explicit authority; driver-free `mnesis` + `mnesis-store` event-sourced entity support (`feature = "durable"`) lands directly in `bombay-rs` (`#626` + `#479`, retiring the separate `mnesis-bombay` bridge while keeping physical database drivers outside `bombay-rs`). |
| Implement | In the lane's worktree (`bombay-worktrees/<lane>`), inside `nix develop` using `just` recipes. |
| Lead | Started by `architecture/run.sh <lane>` (or `just step <lane>`), delegating to the [Models](#models) table below. A Claude lead also gets `--settings architecture/lead-settings.json`, which turns off the Claude co-author trailer and pull request line; an owner-clone author passes the same flag. |
| Review | Step review (R2) runs in a fresh read-only session that wrote none of the change. Security, wire/auth, placement fencing, durable commit, or public API changes require a cross-family [Council (R3)](skills/council/SKILL.md) using the independent pair in [Models](#models). The R2 reviewer of a `logic` step comes from a different family than its author (`gemini-4-neon-high` when Claude authored; `CLAUDE_FABLE_RO` when Gemini authored). Every R2 and R3 reviewer prompt names `AGENTS.md`, the review skill, the matched skill and owner paths in [Route by the work](#route-by-the-work), the card, Joel's decisions, and `<base>..<head>`. Each reviewer reads those paths before reviewing, and the lead records the exact paths under a `Skills:` commit trailer (`step.sh` `error[skills-routed]`) and in `.cache/pr.md`. `claude --safe-mode` does not load `CLAUDE.md`, so a Claude reviewer reads `AGENTS.md` only because the prompt names it; `--tools Read,Grep,Glob --allowedTools Read,Grep,Glob` leaves it no write or shell tool, and `--strict-mcp-config` starts no user MCP server. Neither read-only `claude` (`"${CLAUDE_FABLE_RO[@]}"` / `"${CLAUDE_RO[@]}"`) nor read-only `agy` (`--disable-slash-commands --output-format stream-json --settings "$AGY_RO"`) can run `git diff`, so for both the lead first writes `git diff <base>..<head>` to a file under `.cache/` and names that `.cache/` diff file in `<prompt>`; verify the restricted read-only mode plus at least one completed read of the diff/scope file. `--tools` and `--allowedTools` take a variadic list, so always end the `claude` options with `--` before `"<prompt>"`; without it `--allowedTools` consumes the prompt as a tool name and print mode exits with `Input must be provided`. |
| Verify | Fast local verification: `just local-gate` (`step.sh`, `architecture/check.sh rules`, `cargo deny --offline check bans licenses sources`, `cargo fmt --all -- --check`), `just architecture-tests` when `architecture/` changed, and targeted `cargo clippy` / `cargo test` for the touched crate(s). |
| PR watch | Required GitHub Actions PR CI (`checks.yml` `Nix Flake Check`, `deny.yml`, `codeql.yml`) runs in parallel on free `ubuntu-latest` runners (`allow_auto_merge: true`). File/update the PR ([file-pr](skills/file-pr/SKILL.md)), set `gh pr merge <pr> --squash --auto --match-head-commit <head>`, watch [babysit-pr](skills/babysit-pr/SKILL.md) (`gh pr checks <pr> --watch --required`), repair any Linux CI failure on the same PR, and report `STEP merged #<pr>` once merged. |
| Retro | Proportionate comment on the card when closing or splitting. |

## Models

Bombay runs two independent frontier model families at high throughput: **Anthropic Claude Code (`claude` `fable` + `opus`, `HARNESS_CLAUDE_DAILY_LIMIT=800`)** and **Google Antigravity Gemini (`agy` `gemini-4-neon-high` / `gemini-4-neon-xhigh`, `HARNESS_AGY_DAILY_LIMIT=300`)**. OpenAI Codex is retired. A reviewer never shares the author's session, and every `logic` R2 review, `## Design` review, and R3 Council pairs both families so neither family grades its own work.

### Quota Pacing & Hard Circuit-Breakers (`architecture/budget.sh`)

To run both subscriptions at high throughput while preventing runaway infinite loops:

1. **Rolling 24h Caps & Cooldowns:** `architecture/budget.sh` enforces `HARNESS_CLAUDE_DAILY_LIMIT=800` and `HARNESS_AGY_DAILY_LIMIT=300` rolling 24-hour headless session caps in `$harness_state/budget.tsv`. `run.sh` reserves lead slots automatically; before launching any headless sub-review (`claude` or `agy`), reserve a slot with `bash architecture/budget.sh reserve <claude|agy> <role> <model>` (check `bash architecture/budget.sh status`). If `reserve` exits `75` (daily cap or active cooldown) or a call fails with `429` / `RESOURCE_EXHAUSTED` / rate-limit / sign-in (`bash architecture/budget.sh detect-quota <claude|agy> <logfile>`), record the reset note on the card and stop (`STEP later 120 <provider> budget/cooldown active`) instead of retrying or spinning.
   A Claude call that ends with `You've hit your Fable limit` has spent only the Fable sub-pool; the account still serves Opus (`bash architecture/budget.sh detect-model-limit claude <plain-text log>` prints `fable` and records no cooldown; it does not read `stream-json` output, whose form of this error is not measured). `run.sh` then restarts the lead at once as `--model opus --effort high` for the rest of its run, with no dead-lead strike (#800). When a headless review or an owner-clone author reports that limit, run the same call with `CLAUDE_RO` (or `--model opus --effort high`) in place of `CLAUDE_FABLE_RO` (or `--model fable --effort xhigh`) and name the substitution in `.cache/pr.md`. Account-wide `You've hit your limit` / `Claude AI usage limit reached` stays a provider cooldown.
2. **One Focused Decision Per Headless Review:** Always pass `--strict-mcp-config` to `claude` and `--disable-slash-commands --settings "$AGY_RO"` to `agy` (no subagents, no user MCP servers). Write `git diff <base>..<head>` to `.cache/review.diff` first and name `.cache/review.diff` plus the exact matched source files in `<prompt>`. On repair re-reviews, send only the incremental diff from the reviewed head.
3. **Parallel Active Lanes & 0-Token Idle Checks:** `run.sh` runs up to 2 active lane sessions concurrently (`HARNESS_MAX_ACTIVE_LANES=2`; revert to `HARNESS_MAX_ACTIVE_LANES=1` if host swap/memory pressure rises), defaults standalone batches to `RUN_MAX_STEPS=3` (`--max-steps 3`, or `RUN_MAX_STEPS=0` for continuous runs), caps startup retries at `RUN_RETRIES=2`, disables automatic weekly design sweeps by default (`RUN_REVIEW=0`), and prunes stale build state on merge. Unattended `session.sh check` defaults to `HARNESS_OWNER_CLI=on-change` (0-token pure bash whenever the report fingerprint is unchanged or disk is below floor).

```sh
CLAUDE_FABLE_RO=(-p --verbose --output-format stream-json --model fable --effort xhigh --safe-mode --strict-mcp-config --tools Read,Grep,Glob --allowedTools Read,Grep,Glob)
CLAUDE_RO=(-p --verbose --output-format stream-json --model opus --effort high --safe-mode --strict-mcp-config --tools Read,Grep,Glob --allowedTools Read,Grep,Glob)
CLAUDE_SONNET_RO=(-p --verbose --output-format stream-json --model sonnet --safe-mode --strict-mcp-config --tools Read,Grep,Glob --allowedTools Read,Grep,Glob)
```

```sh
AGY_RO='{"agentMode":"","toolPermission":"request-review","permissions":{"allow":["read_file(*)","search_web(*)","read_url(*)"],"deny":["write_file(*)","edit_file(*)","notebook_edit(*)","command(*)","unsandboxed(*)","mcp(*)","execute_url(*)"]}}'
```

| Work | Model Pairing | Command | Pacing & Escalation Discipline |
| --- | --- | --- | --- |
| Bounded `logic` step implementation, tests, audits | Claude Fable lead (`HARNESS_LEAD`) | `claude -p --model fable --effort xhigh --strict-mcp-config --permission-mode auto -- "<prompt>" < /dev/null` | Primary lane lead across all lanes. Uses Claude Fable (`--effort xhigh`) up front on Rust logic, lifetime, and test steps to land clean first drafts and minimize multi-cycle review repairs. |
| Holistic cross-crate implementation or stalled diagnosis (owner clone) | Claude Fable (`--effort xhigh`) in `claude`, or `gemini-4-neon-high` / `gemini-4-neon-xhigh` in `agy` | Claim card, source `architecture/start-common.sh`, work in `$harness_state/work/<card>`: `claude -p --model fable --effort xhigh --strict-mcp-config --permission-mode auto --settings architecture/lead-settings.json -- "<prompt>" < /dev/null` or `agy --disable-slash-commands --mode accept-edits --model gemini-4-neon-high --print-timeout 35m -p "<prompt>" < /dev/null` | Uses Claude Fable (`--effort xhigh`) or Gemini Neon High/XHigh on cross-crate architecture and stalled root-cause diagnosis. Always review with the opposite family. |
| `mechanical` step | Shell / `ast-grep` first, then Claude Fable lead (`HARNESS_LEAD`) | `claude -p --model fable --effort xhigh --strict-mcp-config --permission-mode auto -- "<prompt>" < /dev/null` | Prefer deterministic shell or `ast-grep` edits before spending an LLM turn. |
| Reuse search, design signals, log triage, card/PR prose | Claude Sonnet / Opus in `claude`, or `gemini-4-carbon-high` in `agy` | `(cd W && claude "${CLAUDE_SONNET_RO[@]}" -- "<prompt>" < /dev/null)` | Prefer local shell/board queries first, then Claude Sonnet/Opus. |
| R2 review of `mechanical` step | `gemini-4-carbon-high` (read-only) when Claude authored; Claude Opus (`CLAUDE_RO`) when Gemini authored | `(cd W && agy --disable-slash-commands --output-format stream-json --model gemini-4-carbon-high --settings "$AGY_RO" -p "<prompt>" < /dev/null)` or `(cd W && claude "${CLAUDE_RO[@]}" -- "<prompt>" < /dev/null)` | Cross-family diff verification at strong quality without spending Neon XHigh on mechanical steps. |
| R2 review of `logic` step | `gemini-4-neon-high` (read-only; escalate to `gemini-4-neon-xhigh` on subtle concurrency/auth invariants) when Claude authored; Claude Fable (`CLAUDE_FABLE_RO`) when Gemini authored | `(cd W && agy --disable-slash-commands --output-format stream-json --model gemini-4-neon-high --settings "$AGY_RO" -p "<prompt>" < /dev/null)` or `(cd W && claude "${CLAUDE_FABLE_RO[@]}" -- "<prompt>" < /dev/null)` | Cross-family frontier adversarial review on `.cache/review.diff`; use `gemini-4-carbon-high` (when Claude authored) or `CLAUDE_RO` Opus (when Gemini authored) for focused incremental repair re-reviews. |
| R3 Council (auth, wire, fencing, durability, public API) | Claude Fable (`CLAUDE_FABLE_RO`) + `gemini-4-neon-high` in `agy` | Fresh read-only `(cd W && claude "${CLAUDE_FABLE_RO[@]}" -- "<prompt>" < /dev/null)` + `(cd W && agy --disable-slash-commands --output-format stream-json --model gemini-4-neon-high --settings "$AGY_RO" -p "<prompt>" < /dev/null)` | Escalate the Gemini judge to `gemini-4-neon-xhigh` for an unresolved material finding in Round 2. |
| `## Design`, crate, or layer-map review | Claude Fable (`CLAUDE_FABLE_RO`) + `gemini-4-neon-high` in `agy` | Read-only `(cd W && claude "${CLAUDE_FABLE_RO[@]}" -- "<prompt>" < /dev/null)` + `(cd W && agy --disable-slash-commands --output-format stream-json --model gemini-4-neon-high --settings "$AGY_RO" -p "<prompt>" < /dev/null)` | Run once on the holistic `## Design` blueprint before Step 1 (`STEP planned`) with both frontier models, and on-demand (`RUN_REVIEW=1`) when a layer materially changes. |
| Harness owner | 0-token pure bash (`on-change` / `bash`) for unattended checks; Claude Fable / Opus or `gemini-4-neon-high` for interactive `talk` | `bash architecture/owner/session.sh talk` / `check` | Unattended checks run `owner/check.sh` in pure bash and invoke an LLM (`claude --model sonnet` or 1/24h `gemini-4-carbon-medium`) only when actionable report state changed on a healthy disk. Keep `owner-loop` stopped unless explicitly requested by Joel. |

## Automatic run

- Lanes: `runtime` (`Runtime`, `Shared`), `domain` (`Domain`), `adapters` (`Adapters`), `nix` (`DevOps`).
- **Holistic upfront blueprint (before any code step):**
  1. Read the card and all matched paths in [Route by the work](#route-by-the-work) before designing or editing.
  2. Write a complete `## Design` section above `## Steps` whenever the card adds a domain concept, restructures a crate or module, or has more than one `logic` step. Show the full target for the whole card in concrete Rust signatures: domain structs, closed state/policy enums, narrow Port traits, error sums, and required `Cargo.toml` dependencies. Explicitly check DevRandom's published crates (`cesr-rs`, `keri-events`, `keri-codec`, `cesr-stream`, `keri-rs`, `mnesis*`, `bombay-*`) and maintained `crates.io` crates first; hand-rolling functionality an existing crate already provides is an automatic High blocker in design and code review.
  3. Never invent per-function micro-designs or interim `FnOnce` callback / `<H, T, S, R, E>` generic-erasure wrappers to work around an unregistered workspace dependency: file a `Shared` dependency card first and block on it (`STEP blocked #<card> <reason>`).
  4. Review the complete `## Design` section across two independent model families per [Models](#models), repairing High/Medium findings on the card before any code step begins (`STEP planned`).
- Every lead session ends its final output line with one of:
  - `STEP planned` — holistic `## Design` and `## Steps` written and reviewed; ready for Step 1 in the next session.
  - `STEP merged #<pr>` — PR passed `just local-gate`, independent R2/R3 review, and required GitHub Actions `Nix Flake Check`, and squash-merged onto `main` (`gh pr merge --squash --auto`).
  - `STEP later <minutes> <reason>` — sets card aside when worktree holds no open change (or another card owns it) and takes the next ready card if one exists; after pushing an open PR with `--auto`, switch cleanly to `origin/main` (`git switch --detach origin/main` with empty `git status --porcelain`) so `open_change` is false instead of sleeping.
  - `STEP blocked #<card> <reason>` — parks until blocker `#<card>` reaches `Merged` or `linux-owed`.
  - `STEP waiting <minutes> <reason>` — waits on external/Joel input (`needs-joel` label).
  - `STEP failed <reason>` — retries once in a fresh session, then parks.

## Route by the work

Read every row that matches the changed paths before designing, editing, or reviewing, and record the exact paths under `Skills:` in `.cache/pr.md`:

| Work | Read before working on that boundary |
| --- | --- |
| Any Rust source (`*.rs`) | [ponytail](skills/ponytail/SKILL.md), [rust-best-practices](skills/rust-best-practices/SKILL.md), [bombay.md](skills/rust-best-practices/references/bombay.md), and the resolved `bombay-behavior` `AGENTS.md` |
| Any `logic` Rust step | [modular-design-principles](skills/modular-design-principles/SKILL.md) alongside `bombay.md`; for state machines, policies, or domain models also read [domain-driven-design](skills/domain-driven-design/SKILL.md) |
| Rust tests, SIM harness, or mutation checks | [rust-tests](skills/rust-tests/SKILL.md); [property-based-testing](skills/property-based-testing/SKILL.md) for FSM/input-domain invariants; [cargo-fuzz](skills/cargo-fuzz/SKILL.md) for fuzz targets |
| Layer boundaries, ports, or Wave 1 isolation (`src/{observe,domain}`, `tests/layers/*`) | [ADR 0001](../docs/adr/0001-layer-bombay-crates.md), [architecture.md](../docs/arch/architecture.md), and [design-review](skills/design-review/SKILL.md) |
| `src/http/`, `tests/layers/axum`, or HTTP readiness/metrics | [axum](skills/axum/SKILL.md) and [rust-telemetry](skills/rust-telemetry/SKILL.md) |
| `src/remote/`, `src/domain/{auth,wire}`, `tests/layers/remote`, or AEAD | [security-threat-model](skills/security-threat-model/SKILL.md) |
| `flake.nix`, `nix/`, `justfile`, or `.github/` | [nix-builds](skills/nix-builds/SKILL.md) |
| Harness scripts, gates, or lane supervision | [harness-owner](skills/harness-owner/SKILL.md) |
