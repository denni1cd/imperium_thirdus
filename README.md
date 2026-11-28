# Imperium Thirdus

Imperium Thirdus is a local objective controller for native Codex skill executions. It keeps objective state in SQLite, starts a separate Codex thread for each execution, and exposes the controller as a local MCP server for ChatGPT Desktop.

## Requirements

- Windows with the Codex desktop application authenticated to the existing ChatGPT subscription.
- Python 3.10 or newer.
- Network access for native Codex operations.
- No OpenAI API key. The runtime rejects `OPENAI_API_KEY` and `CODEX_API_KEY` so it cannot silently switch to API billing.

The project uses `openai-codex==0.172.0` and `mcp==2.3.0`. It does not include a standalone web or desktop interface.

## Install the local controller

From the repository root in PowerShell:

```powershell
py -3.10 -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -e .
```

The repository includes a local plugin marketplace at `.agents/plugins/marketplace.json` and plugin files under `plugins/imperium-thirdus/`. `plugins/imperium-thirdus/mcp.json` currently points to this checkout's absolute Windows paths. If the repository is moved or cloned elsewhere, update its `command`, `cwd`, and `IMPERIUM_THIRDUS_EVENT_RULES` values to the new checkout and virtual environment.

Install the repository's `imperium-thirdus-local` marketplace in ChatGPT Desktop, make the `Imperium Thirdus` plugin available to a local Work conversation, and confirm connection by calling `thirdus_status`. The plugin has not been installed or invoked from Work in the M1 evidence; the UI installation and Work acceptance checks remain outstanding.

The stdio MCP entry point can also be started directly for local troubleshooting:

```powershell
.\.venv\Scripts\python.exe -m imperium_thirdus.cli mcp-stdio
```

It uses the same native subscription authentication. A connected MCP client initializes the server and calls `thirdus_status`; starting the process by itself does not prove Work integration.

## Objective workflow

1. Call `thirdus_status` and confirm the local subscription-authenticated controller is available.
2. Call `thirdus_list_capabilities` with the exact workspace path to discover installed skills.
3. Call `thirdus_commission` with the original objective, concrete requirements, workspace, and an optional exact discovered capability ID. Save the returned objective and execution IDs.
4. Use `thirdus_get_objective`, `thirdus_get_evidence`, `thirdus_message_execution`, or `thirdus_interrupt_execution` to inspect and control a selected execution. These operations do not address other objectives.
5. Use `thirdus_resume_execution` to continue an interrupted or recoverable execution with new instructions. It does not blindly replay the original prompt.
6. Call `thirdus_approve_contract` only after the Emperor approves the frozen requirements. Automatic Inquisition routes require this approval.

The MCP tool descriptions and the bundled skill in `plugins/imperium-thirdus/skills/imperium-thirdus/SKILL.md` give the full parameter and decision rules. `docs/OPERATIONS.md` explains state transitions, recovery, review dispatch, and retention.

## State and evidence

By default, SQLite state is stored at `%LOCALAPPDATA%\ImperiumThirdus\state.sqlite3`. Set `IMPERIUM_THIRDUS_EVENT_RULES` to select a route file; otherwise the packaged `src/imperium_thirdus/event_routes.json` is used. SDK notifications and recovered App Server items are retained with attribution and integrity hashes. The live M1 evidence is in `docs/evidence/`.

`completed` means the Codex turn ended with a completed runtime status. It does not certify that the model met every objective requirement or that an independent review passed. Inspect the execution result, evidence, and any review receipt before reporting acceptance.

## Tests

Run the deterministic offline suite from the repository root:

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```

The tests cover persistence and recovery decisions, concurrent execution isolation, event idempotency, contract gating, evidence integrity and cleanup, thread history pagination, MCP tool registration, and local plugin packaging. They do not substitute for the live Work tests listed as partial in `docs/M1_ACCEPTANCE.md`.

## Project notes

- [Architecture](docs/ARCHITECTURE.md)
- [Operations](docs/OPERATIONS.md)
- [M1 acceptance report](docs/M1_ACCEPTANCE.md)
- [Manifesto](MANIFESTO.md)

M1 is not fully accepted: the Work plugin has not been installed or exercised in the desktop UI, and runtime provisioning errors blocked the live skills before their workspace tools could run. See the acceptance report for exact evidence and remaining checks.
