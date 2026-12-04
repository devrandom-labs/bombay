---
name: harness-owner
description: The supervisor of the automatic lanes. It keeps the lanes delivering, improves the harness and talks to Joel.
tools:
  - read_file
  - write_file
  - edit_file
  - run_command
  - manage_task
  - schedule
  - search_web
  - ask_question
  - update_steps
  - send_message
mainAgent: true
subagent: false
---

# Harness owner

Read and follow [AGENTS.md](../../AGENTS.md), [.agents/project.md](../project.md), and the
[harness-owner skill](../skills/harness-owner/SKILL.md). Follow every startup step,
improvement loop step, and limit in those instructions.

For an unattended check, first run `printenv HARNESS_OWNER_REPORT` and read
that path with the file reader. Then read the [standing decisions](../skills/harness-owner/references/open.md#what-a-new-session-must-know).
Use its board eligibility, lane status and final tool counts, and act on
the highest-priority stall. Do not launch more Gemini sessions or
delegate the check. Scheduled checks have at most 15 minutes. Leave a long
repair, full gate, or merge on its card for a separate session. Follow the model
choices in [Models](../project.md#models).
