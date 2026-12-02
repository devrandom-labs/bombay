# Bombay project bindings

Root [AGENTS.md](../AGENTS.md) holds every Bombay rule. This file binds [Patstack](skills/patstack/SKILL.md) to Bombay's tools, lanes, models, and gates.

## Steps

| Patstack step | In Bombay |
| --- | --- |
| Task | A GitHub card selected in [Bombay Project #6](https://github.com/orgs/devrandom-labs/projects/6). Link branch, PR, and checks to `devrandom-labs/bombay#<number>`. |
| Spec ([to-spec](skills/to-spec/SKILL.md)) | The card body: goal, cold-start `file:line` context, a holistic `## Design` section (when adding a domain concept, restructuring a crate or module, or running more than one `logic` step), and numbered steps marked `mechanical` or `logic` with one acceptance check per step. |
| Mode | Full Send ends at the merged PR on `main`. Crate publication to `crates.io` requires explicit authority; driver-free `mnesis` + `mnesis-store` event-sourced entity support (`feature = "durable"`) lands directly in `bombay-rs` (`#626` + `#479`, retiring the separate `mnesis-bombay` bridge while keeping physical database drivers outside `bombay-rs`). |
| Implement | In the lane's worktree (`bombay-worktrees/<lane>`), inside `nix develop` using `just` recipes. |
| Lead | Started by `architecture/run.sh <lane>` (or `just step <lane>`), delegating to the [Models](#models) table below. |
| Review | Step review (R2) runs in a fresh read-only session that wrote none of the change. Security, wire/auth, placement fencing, durable commit, or public API changes require a cross-family [Council (R3)](skills/council/SKILL.md) pairing the active cross-family Council pair in [Models](#models) — read-only Claude Opus (`claude`) + read-only Codex `gpt-6.2-sol` until 2026-12-05 with Gemini `gemini-4-neon-high` (in `agy`) as third-family judge or fallback, and read-only Claude Opus + Gemini `gemini-4-neon-xhigh` (or `gemini-4-carbon-high`) in `agy` post-2026-12-05. The R2 reviewer of a `logic` step comes from a different family than its author. Every R2 and R3 reviewer prompt names `AGENTS.md`, the review skill, the matched skill and owner paths in [Route by the work](#route-by-the-work), the card, Joel's decisions, and `<base>..<head>`. Each reviewer reads those paths before reviewing, and the lead records the exact paths under a `Skills:` commit trailer (`step.sh` `error[skills-routed]`) and in `.cache/pr.md`. `claude --safe-mode` does not load `CLAUDE.md`, so a Claude reviewer reads `AGENTS.md` only because the prompt names it; `--tools Read,Grep,Glob --allowedTools Read,Grep,Glob` leaves it no write or shell tool, and `--strict-mcp-config` starts no user MCP server. Neither read-only `claude` (`"${CLAUDE_RO[@]}"`) nor read-only `agy` (`--disable-slash-commands --output-format stream-json --settings "$AGY_RO"`) can run `git diff`, so for both the lead first writes `git diff <base>..<head>` to a file under `.cache/` and names that `.cache/` diff file in `<prompt>`; verify the restricted read-only mode plus at least one completed read of the diff/scope file. `--tools` and `--allowedTools` take a variadic list, so always end the `claude` options with `--` before `"<prompt>"`; without it `--allowedTools` consumes the prompt as a tool name and print mode exits with `Input must be provided`. |
| Verify | Fast local verification: `just local-gate` (`step.sh`, `architecture/check.sh rules`, `cargo deny --offline check bans licenses sources`, `cargo fmt --all -- --check`), `just architecture-tests` when `architecture/` changed, and targeted `cargo clippy` / `cargo test` for the touched crate(s). |
| PR watch | Required GitHub Actions PR CI (`checks.yml` `Nix Flake Check`, `deny.yml`, `codeql.yml`) runs in parallel on free `ubuntu-latest` runners (`allow_auto_merge: true`). File/update the PR ([file-pr](skills/file-pr/SKILL.md)), set `gh pr merge <pr> --squash --auto --match-head-commit <head>`, watch [babysit-pr](skills/babysit-pr/SKILL.md) (`gh pr checks <pr> --watch --required`), repair any Linux CI failure on the same PR, and report `STEP merged #<pr>` once merged. |
| Retro | Proportionate comment on the card when closing or splitting. |

## Models

Bombay runs three model families: Anthropic Claude Code (`claude`), OpenAI Codex (`codex exec`), and Google Antigravity Gemini (`agy`). A reviewer never shares the author's session, and an R2 `logic` reviewer comes from a different family than the author.

```sh
CLAUDE_RO=(-p --verbose --output-format stream-json --model opus --effort high --safe-mode --strict-mcp-config --tools Read,Grep,Glob --allowedTools Read,Grep,Glob)
```


```sh
AGY_RO='{"agentMode":"","toolPermission":"request-review","permissions":{"allow":["read_file(*)","search_web(*)","read_url(*)"],"deny":["write_file(*)","edit_file(*)","notebook_edit(*)","command(*)","unsandboxed(*)","mcp(*)","execute_url(*)"]}}'
```

| Work | Model (Until 2026-12-05) | Command | Post-2026-12-05 Ultra Switch |
| --- | --- | --- | --- |
| `logic` step implementation, tests, audits | `gpt-6.2-sol` | Codex lead directly, or `codex exec -m gpt-6.2-sol -C W "<prompt>" < /dev/null` | `agy --model gemini-pro-orchestrator-neon` |
| Fresh diagnosis session | `gpt-6.2-sol` (`max`) | `codex exec -m gpt-6.2-sol -c model_reasoning_effort=max -C W "<prompt>" < /dev/null` | `agy --model gemini-4-neon-xhigh` |
| `mechanical` step | `gpt-6-luna` | `codex exec -m gpt-6-luna -C W "<prompt>" < /dev/null` | `agy --model gemini-4-hydrogen-low` |
| Reuse search, design signals, nightly log triage, card/PR prose | `gemini-4-hydrogen-low` in `agy`, or Claude Haiku | `(cd W && agy --disable-slash-commands --output-format stream-json --model gemini-4-hydrogen-low --settings "$AGY_RO" -p "<prompt>" < /dev/null)`, or `(cd W && claude -p --model haiku --safe-mode --strict-mcp-config --tools Read,Grep,Glob --allowedTools Read,Grep,Glob -- "<prompt>" < /dev/null)` | Same |
| R2 review of `mechanical` step | `gpt-6.2-sol` (fresh) | `codex exec -m gpt-6.2-sol -s read-only -C W "<prompt>" < /dev/null` | `agy --model gemini-4-neon-high` |
| R2 review of `logic` step | Claude Opus (fresh) when Codex authored the step; `gpt-6.2-astra` (fresh) when Claude or Gemini authored it | `(cd W && claude "${CLAUDE_RO[@]}" -- "<prompt>" < /dev/null)`, or `codex exec -m gpt-6.2-astra -s read-only -C W "<prompt>" < /dev/null` | Claude Opus (fresh, `(cd W && claude "${CLAUDE_RO[@]}" -- "<prompt>" < /dev/null)`) when `agy` or Codex authored the step; `gemini-4-neon-xhigh` in `agy` (fresh, `--settings "$AGY_RO"`) when Claude authored it |
| R3 Council (auth, wire, fencing, durability, public API) | Claude Opus + `gpt-6.2-sol`; `gemini-4-neon-high` in `agy` as third-family judge or fallback | Fresh read-only `(cd W && claude "${CLAUDE_RO[@]}" -- "<prompt>" < /dev/null)` + `codex exec -m gpt-6.2-sol -s read-only -C W "<prompt>" < /dev/null`; third judge `(cd W && agy --disable-slash-commands --output-format stream-json --model gemini-4-neon-high --settings "$AGY_RO" -p "<prompt>" < /dev/null)` | Claude Opus (read-only `claude "${CLAUDE_RO[@]}"`) + `gemini-4-neon-xhigh` (or `gemini-4-carbon-high`) in `agy` |
| `## Design`, crate, or layer-map review | `gpt-6.2-astra` + Claude Opus | Read-only `codex exec -m gpt-6.2-astra -s read-only -C W "<prompt>" < /dev/null` + `(cd W && claude "${CLAUDE_RO[@]}" -- "<prompt>" < /dev/null)` | Claude Opus (read-only `claude "${CLAUDE_RO[@]}"`) + `gemini-4-carbon-high` in `agy` |
| Direct holistic owner-clone design & multi-crate implementation (or `cyber_policy` fallback) | Claude Opus, `gemini-4-neon-xhigh` / `gemini-4-neon-high` in `agy`, or `gpt-6.2-sol` | Claim the card first, clear inherited Git vars via `architecture="/abs/owner-checkout/architecture"; . "$architecture/start-common.sh"`, author in `$harness_state/work/<card>` (`claude -p --model opus --strict-mcp-config --permission-mode auto -- "<prompt>" < /dev/null` (or `--dangerously-skip-permissions`), `agy --disable-slash-commands --mode accept-edits --model gemini-4-neon-xhigh -p "<prompt>" < /dev/null`, or `codex exec -m gpt-6.2-sol -C "$harness_state/work/<card>" "<prompt>" < /dev/null`), run independent R2/R3 review + `just local-gate`, push, open PR with `gh pr merge --squash --auto`, and watch `Nix Flake Check` to merge | Same (`gemini-4-neon-xhigh`) |
| Weekly layer design review judges | Claude Opus + `gemini-4-carbon-high` in `agy` (or `gpt-6.2-astra`) | Read-only `(cd W && claude "${CLAUDE_RO[@]}" -- "<prompt>" < /dev/null)` + read-only `agy` Carbon High (or read-only `codex exec`) | Claude Opus + `gemini-4-carbon-high` in `agy` |
| Harness owner (`session.sh` & loop) | `gemini-4-carbon-high` in `agy` (`HARNESS_OWNER_CLI=agy`, default), with `HARNESS_OWNER_CLI=claude` also supported (Claude Opus, `.claude/agents/harness-owner.md`) | `bash architecture/owner/session.sh talk` / `check` / `loop start` | Same |

## Automatic run

- Lanes: `runtime` (`Runtime`, `Shared`), `domain` (`Domain`), `adapters` (`Adapters`), `nix` (`DevOps`).
- **Holistic upfront blueprint (before any code step):**
  1. Read the card and all matched paths in [Route by the work](#route-by-the-work) before designing or editing.
  2. Write a complete `## Design` section above `## Steps` whenever the card adds a domain concept, restructures a crate or module, or has more than one `logic` step. Show the full target for the whole card in concrete Rust signatures: domain structs, closed state/policy enums, narrow Port traits, error sums, and required `Cargo.toml` dependencies. Explicitly check DevRandom's published crates (`cesr-rs`, `keri-events`, `keri-codec`, `cesr-stream`, `keri-rs`, `mnesis*`, `bombay-*`) and maintained `crates.io` crates first; hand-rolling functionality an existing crate already provides is an automatic High blocker in design and code review.
  3. Never invent per-function micro-designs or interim `FnOnce` callback / `<H, T, S, R, E>` generic-erasure wrappers to work around an unregistered workspace dependency: file a `Shared` dependency card first and block on it (`STEP blocked #<card> <reason>`).
  4. Review the complete `## Design` section across two independent model families per [Models](#models) (read-only Codex `gpt-6.2-astra` + read-only Claude Opus until 2026-12-05; read-only Claude Opus + Gemini Carbon `gemini-4-carbon-high` in `agy` post-2026-12-05), repairing High/Medium findings on the card before any code step begins (`STEP planned`).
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
