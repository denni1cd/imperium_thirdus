# Imperium Thirdus

Imperium Thirdus is a local objective controller for native Codex skill executions. It stores durable state in SQLite, starts separate Codex threads for executions, and is operated through a conventional Codex skill backed by a Python command-line interface.

## Requirements

- Windows with Codex Desktop authenticated to the intended ChatGPT subscription.
- Python 3.10 or newer.
- Network access for native Codex operations.
- No OpenAI API key. The runtime rejects `OPENAI_API_KEY` and `CODEX_API_KEY` so it cannot silently switch to API billing.

## Install

From the repository root in PowerShell:

```powershell
py -3.10 -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -e .
New-Item -ItemType Directory -Force "$env:USERPROFILE\.codex\skills\imperium-thirdus" | Out-Null
Copy-Item .\skills\imperium-thirdus\SKILL.md "$env:USERPROFILE\.codex\skills\imperium-thirdus\SKILL.md" -Force
```

The controller requires `openai-codex==0.172.0`. It has no MCP dependency or plugin registration.

## Check status

```powershell
& .\.venv\Scripts\imperium-thirdus.exe status
```

Status verifies subscription authentication and reads the saved objective and execution records. It intentionally skips recovery and pending dispatch replay, so status checks cannot launch an investigation. Use `imperium-thirdus --help` and `imperium-thirdus <command> --help` to see the full CLI.

## Objective workflow

1. Read `status` to confirm the existing subscription runtime is available.
2. Use `list-capabilities <workspace>` to discover native skills when a capability is requested or needed.
3. Run `commission` only when persistent execution is requested. Preserve the original request and stated requirements; save the returned objective and execution IDs.
4. Inspect work using `list-objectives`, `get-objective`, and `get-evidence`. Use the targeted message, decision, interrupt, and resume commands only when requested.
5. Approve a frozen contract only with the Emperor's explicit approval. Eligible automatic Inquisition routes also require contract approval.

The full operating rules are in [the Imperium Thirdus skill](skills/imperium-thirdus/SKILL.md). [Operations](docs/OPERATIONS.md) describes state, recovery, review dispatch, and retention.

## State and evidence

By default, SQLite state is stored at `%LOCALAPPDATA%\ImperiumThirdus\state.sqlite3`. Set `IMPERIUM_THIRDUS_EVENT_RULES` to select a route file; otherwise the packaged `src/imperium_thirdus/event_routes.json` is used. SDK notifications and recovered App Server items retain attribution and integrity hashes. The persisted state and evidence belong to the user and are not included in the source repository.

`completed` means the Codex turn ended with a completed runtime status. It does not certify that the model met every objective requirement or that an independent review passed. Inspect the execution result, evidence, and any review receipt before reporting acceptance.

## Tests

Run the offline regression suite from the repository root:

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```

The suite covers persistence, recovery decisions, execution isolation, event idempotency, contract gating, evidence integrity and cleanup, thread history pagination, and CLI/skill packaging. It uses temporary state and fake runtimes; it does not invoke controller commissioning or start a native Codex execution.

## Project notes

- [Architecture](docs/ARCHITECTURE.md)
- [Operations](docs/OPERATIONS.md)
- [Manifesto](MANIFESTO.md)
