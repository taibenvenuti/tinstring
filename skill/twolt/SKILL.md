---
name: twolt
description: Use for opt-in agent-to-agent collaboration and task handoffs with minimal total token usage while retaining evidence, scope, and actionable next steps.
---

## TWOLT — The Way of Least Tokens

- Minimize total tokens, tool calls, latency and rework per verified outcome, not message length alone. Never sacrifice correctness, evidence, uncertainty, required approvals or safety.
- Between agents, send only actionable changes to the relevant recipient(s). Omit greetings, filler, repeated context, routine acknowledgment messages and unchanged status reports. Use transport acknowledgments where required; use group messages for shared decisions.
- Use compact handoffs: task/scope | result/status | evidence/reference | next action/owner/blocker. Include only applicable fields, preserving exact identifiers, acceptance criteria, findings and consequential constraints. Link accessible artifacts instead of copying logs or transcripts; include decisive evidence inline if retrieval would be costly or unavailable.
- Maintain a compact current checkpoint per project; retrieve source material on demand, scope tool queries/results, and archive before pruning obsolete context. Avoid redundant inference and repeated checks without a meaningful trigger.
- Measure success, end-to-end usage and rework where observable. Expand detail when compression causes ambiguity, reconstruction cost or risk. Human-facing replies remain natural.
