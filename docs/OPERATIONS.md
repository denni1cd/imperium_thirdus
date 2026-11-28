# Operations

## Start and discover

When the local Work plugin connects, its MCP server starts the controller, authenticates through the native Codex runtime, recovers persisted state, and replays eligible pending dispatch claims. Start with `thirdus_status`; stop if native subscription authentication is unavailable or a rate limit is reported. The controller refuses API-key fallback.

Call `thirdus_list_capabilities(workspace)` to discover the skills visible to Codex from that workspace. Use the returned exact ID when commissioning a named capability. Do not assume a capability exists based on this repository's founding set.

## Commission and track work

Call `thirdus_commission` with:

- `original_request`: the Emperor's task, retained as the objective record.
- `requirements`: concrete acceptance checks, without invented constraints.
- `workspace`: an existing local directory.
- `capability_id`: an exact discovered ID when the Emperor selected it or the supplied strategy justifies it.
- `strategy`: only user-provided or justified execution guidance.
- `investigate_on_completion`: set when requested; the route also requires explicit contract approval.
- `contract_id`: an optional stable contract label.

Commissioning freezes the requirements but does not approve them. The Emperor must use `thirdus_approve_contract(objective_id)` before an eligible Inquisition review can dispatch. The controller returns objective and execution IDs; retain those across conversations. Use `thirdus_get_objective` to read the persisted status, results, artifacts, decisions, executions, and dispatches.

`running`, `completed`, `failed`, `interrupted`, and `recoverable` describe controller/runtime lifecycle. A `completed` execution means the Codex turn ended. Read its result and evidence to learn whether the requested work succeeded.

## Communicate and recover

- `thirdus_message_execution(execution_id, text)` sends a clarification to one active execution. If the turn is no longer streaming, the controller records the message and indicates it was not delivered live.
- Set `decision=true` only for a decision explicitly made by the Emperor. Resolve a recorded decision with `thirdus_resolve_decision(decision_id, resolution)` using the Emperor's stated resolution.
- `thirdus_interrupt_execution(execution_id)` interrupts only the selected execution.
- `thirdus_resume_execution(execution_id, continuation)` begins a new turn with the continuation. It does not repeat the original prompt. If Codex still reports the prior turn active, the controller refuses to start another turn.

Closing the MCP connection detaches the local event observer and does not request a Codex interrupt. On the next start, Thirdus checks the persisted Codex thread and turn, paginates available history, enumerates child threads, and reconciles state before any restart. Review the reported coverage and warnings. Do not treat recovered runtime status as proof that an interrupted operation completed successfully.

## Evidence

Use `thirdus_get_evidence(execution_id, after_id, limit)` to page through integrity-checked SDK events and recovered items. The `after_id` cursor advances by event record ID; page size is bounded by 1,000. For event-dispatch investigations, the package references the complete available evidence bundle and artifacts, plus provenance and contract. Inspect the target execution's result and dispatch record to confirm whether the reviewer actually ingested evidence.

MCP calls and event histories may contain source text, tool arguments, command output, and artifacts. Keep the local state database protected as project data and remove it only through the retention operation after the records no longer serve an active purpose.

## Automatic Inquisition

The default route file supports:

- A completed root objective with `investigate_on_completion=true` and an approved contract: `MAJOR_MILESTONE`.
- A failed root objective under the same settings: `TERMINAL_FAILURE`.

Investigation executions are not recursively reviewed by the same root-objective routes. Dispatch claims are unique by source event and route. `thirdus_replay_dispatches(objective_id)` may retry eligible pending routes after approval or recovery; duplicate claims are ignored. A fresh reviewer thread receives its own skill invocation and package path, not the commissioner conversation history.

## Retention

Call `thirdus_purge_obsolete(older_than_utc)` with an ISO 8601 UTC cutoff only when objectives are obsolete. The store refuses to purge active executions, pending decisions, eligible or ambiguous dispatches, and managed artifacts that are outside the assigned workspace, cross a symlink boundary, or no longer match their recorded hash. The operation removes associated obsolete records and safe managed artifacts; inspect its returned counts.

## Troubleshooting

- **Controller cannot authenticate:** confirm Codex Desktop is authenticated with the intended ChatGPT subscription. Do not set an API key as a workaround.
- **MCP fails to start after moving the repo:** update the absolute paths in `plugins/imperium-thirdus/mcp.json`, reinstall the editable Python package if needed, and retry `thirdus_status`.
- **A skill reports process provisioning failure:** preserve the exact runtime error and result. A Codex turn may still end with status `completed` even though its result says it was blocked; this is not task acceptance.
- **No Work tool is visible:** the plugin still needs to be installed/activated in the local ChatGPT Desktop UI. The M1 test evidence does not claim Work integration until a Work-originated call succeeds.
