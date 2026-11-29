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
$scriptDirectory = (Resolve-Path .\.venv\Scripts).Path
$userPath = [Environment]::GetEnvironmentVariable('Path', 'User')
$pathEntries = @($userPath -split ';' | Where-Object { $_ })
if ($pathEntries -notcontains $scriptDirectory) {
    $pathEntries += $scriptDirectory
    [Environment]::SetEnvironmentVariable('Path', ($pathEntries -join ';'), 'User')
}
$env:Path = "$scriptDirectory;$env:Path"
Get-Command imperium-thirdus -ErrorAction Stop
```

The controller requires `openai-codex==0.172.0`. It has no MCP dependency or plugin registration.

## Check status

```powershell
$thirdus = (Get-Command imperium-thirdus -ErrorAction Stop).Source
$thirdusDataDir = Join-Path ([Environment]::GetFolderPath('UserProfile')) 'AppData\Local\ImperiumThirdus'
& $thirdus --data-dir $thirdusDataDir status
```

Status and persisted-data retrieval commands use a read-only SQLite connection and do not initialize or migrate the database. A read-only `get-objective` reports stale accepted state as effectively pending, with its reason, without changing the record. These commands do not open a Codex SDK session or query remote authentication; status also skips recovery and dispatch replay. Pass the same `--data-dir $thirdusDataDir` prefix to all CLI commands so sandboxed hosts use the normal per-user database path rather than a redirected `LOCALAPPDATA`. Execution commands verify ChatGPT subscription authentication and live rate limits before doing work. Use `imperium-thirdus --help` and `imperium-thirdus <command> --help` to see the full CLI.

## Objective workflow

1. Read `status` to inspect persisted controller state. Execution commands check the subscription runtime before doing work.
2. Use `list-capabilities <workspace>` to discover native skills when a capability is requested or needed.
3. Run `commission` only when persistent execution is requested. Preserve the original request and stated requirements; when selecting a skill, also provide its complete task brief with `--assignment`. Save the returned objective and execution IDs.
4. Inspect work using `list-objectives`, `get-objective`, `get-evidence`, and hash-verified `get-artifact`. Separate CLI message and interrupt commands are routed to the process that owns the active SDK turn.
5. If the Emperor explicitly authorizes event-driven Inquisition review or recovery, run `authorize-investigation <objective_id>`. This permission is persisted as a Thirdus decision and does not authorize source changes or adoption.

The full operating rules are in [the Imperium Thirdus skill](skills/imperium-thirdus/SKILL.md). [Operations](docs/OPERATIONS.md) describes state, recovery, review dispatch, and retention.

## State and evidence

By default, SQLite state is stored at `%LOCALAPPDATA%\ImperiumThirdus\state.sqlite3`. Set `IMPERIUM_THIRDUS_EVENT_RULES` to select a route file; otherwise the packaged `src/imperium_thirdus/event_routes.json` is used. SDK notifications and recovered App Server items retain attribution and integrity hashes. The persisted state and evidence belong to the user and are not included in the source repository.

On Windows, Thirdus asks the SDK-launched Codex app server to prefer the native MXC sandbox when the device supports it. The execution still uses `workspace-write` and automatic review. Thirdus does not change the user's Codex configuration; unsupported devices follow the existing Windows sandbox selection.

`completed` means the Codex turn ended with a completed runtime status. It does not certify that the model met every objective requirement or that an independent review passed. For an existing contract that requires review, use `require-review`, append a `continue-objective --kind review` execution, and record a verified child-thread verdict with `record-review`. The review assignment persists a digest of its contract, prior execution set and state, ordered persisted evidence-event history, current artifact versions, and complete artifact history. Recording recomputes the database-backed parts inside a SQLite transaction and requires the freshly verified basis to match. Physical file hashes are checked immediately before recording and again when the committed review is read; SQLite cannot lock workspace bytes. Review-created workspace artifacts must be reviewed separately. Later corrective work or changes to registered artifacts or evidence make current acceptance pending again; each prior review remains in the event history.

At first turn, Thirdus records a bounded workspace inventory. After turns and recovery, it registers new or changed files with SHA-256, including files written by commands or scripts. The scan skips `.git`, `.venv`, `__pycache__`, `.pytest_cache`, `.mypy_cache`, `.ruff_cache`, `.imperium-thirdus`, `node_modules`, `.tox`, and `.nox`; it reports partial coverage at its 10,000-file, 50,000-directory, 50,000-entry-per-directory, 25 MiB-per-artifact, and 2 GiB-per-reconciliation-pass hashing limits or when it encounters inaccessible/reparse-point paths. Each observed version remains in artifact history; review and retrieval verify the version whose bytes are current at the path. Use `register-artifact` with an expected SHA-256 for a historical file or any artifact missed by partial coverage. `get-artifact` verifies the current bytes before returning content.

An independent objective review receives a controller-prepared JSON evidence package under the objective workspace's reserved `.imperium-thirdus/evidence/` directory. It contains the unchanged contract, prior execution records, all persisted event payloads and provenance, artifact-version history, coverage receipts, and the actual bytes of current registered deliverable artifacts. The package and its constituent event/artifact hashes are bound to the review assignment. The Rules Lawyer reads that package directly and does not invoke another Thirdus CLI process. Packages are limited to 25 MiB and are size-checked while event records are paged and before artifact contents are loaded into the package; they fail without truncation when the available evidence does not fit. Available coverage receipts remain intact and the package states what upstream history or internal runtime evidence cannot be reconstructed. The package is registered as an internal `review_evidence_bundle` artifact and can be retrieved by ID with `get-artifact`; it remains visible in the objective's artifact history but is excluded from the acceptance snapshot's current deliverables. Thirdus checks its digest before recording a review and again when validating accepted state. Each execution records the effective model returned by App Server `config/read` for that exact workspace `cwd`, along with its subscription plan and sandbox settings.

## Tests

Run the offline regression suite from the repository root:

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```

The suite covers persistence, recovery decisions, execution isolation, owner-routed cross-process controls, event idempotency, explicit investigation authorization, legacy-state migration, terminal-event atomicity, evidence integrity, thread history pagination, runtime sandbox configuration, and CLI/skill packaging. It uses temporary state and fake runtimes; genuine SDK boundary and recovery executions are recorded separately and do not create objectives in the user's database.

## Project notes

- [Architecture](docs/ARCHITECTURE.md)
- [Operations](docs/OPERATIONS.md)
- [Manifesto](MANIFESTO.md)
