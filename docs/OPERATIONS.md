# Operations

The `imperium-thirdus` CLI is the supported interface. Resolve it from the installed user `PATH` in PowerShell with `$thirdus = (Get-Command imperium-thirdus -ErrorAction Stop).Source`. When running from a sandboxed host, derive `$thirdusDataDir = Join-Path ([Environment]::GetFolderPath('UserProfile')) 'AppData\Local\ImperiumThirdus'` and pass `--data-dir $thirdusDataDir` before each subcommand. The conventional skill in `skills/imperium-thirdus/SKILL.md` uses the same discovery path and data-path rules.

## Status and discovery

Run `status` to read persisted objectives and active executions through a read-only SQLite connection. Status does not initialize the database, open a Codex SDK session, query authentication, run recovery, or replay eligible dispatches. Execution commands verify ChatGPT subscription authentication and live rate limits before work begins, and refuse API-key fallback.

Call `list-capabilities <workspace>` to discover skills visible to Codex in the workspace. Use only an exact discovered ID when the Emperor selected or justified a capability.

## Commission and track work

Commission only when persistent execution is requested:

```powershell
$userPath = [Environment]::GetEnvironmentVariable('Path', 'User')
if ($userPath) { $env:Path = "$userPath;$env:Path" }
$thirdus = (Get-Command imperium-thirdus -ErrorAction Stop).Source
$thirdusDataDir = Join-Path ([Environment]::GetFolderPath('UserProfile')) 'AppData\Local\ImperiumThirdus'
& $thirdus --data-dir $thirdusDataDir commission `
  --original-request "<original request>" `
  --requirement "<acceptance check>" `
  --workspace "<existing directory>"
```

Repeat `--requirement` for each objective-level acceptance check. When selecting an installed skill, pass `--assignment "<complete task brief for the skill>"` as well. The original request and requirements remain in the Thirdus objective record; they are not copied into the selected skill's prompt. Keep the assignment limited to the work the skill owns, including only the deliverable criteria it needs. Do not pass `--strategy` with a selected capability; incorporate any worker-specific guidance into `--assignment`. `--strategy` is for direct execution without a selected capability. `--capability-id`, `--assignment`, `--strategy`, and `--investigate-on-completion` are optional command arguments, but a capability selection requires a nonempty assignment. After commissioning, the Emperor may explicitly run `authorize-investigation <objective_id>` to enable event-driven Inquisition review or recovery. The CLI waits for its native execution and returns objective and execution IDs with persisted details.

Use `list-objectives` and `get-objective <objective_id>` to inspect persisted status, results, artifacts, decisions, executions, and dispatches. `running`, `completed`, `failed`, `interrupted`, and `recoverable` describe controller/runtime lifecycle. A `completed` execution means the Codex turn ended. Read its result and evidence to learn whether the requested work succeeded.

## Communicate and recover

- `message-execution <execution_id> <text>` sends a clarification to one active execution. From a separate CLI, Thirdus records a durable request and routes it to the controller process that owns the SDK turn. A delivered request includes its exact thread/turn IDs and acknowledgment. If the request outcome is ambiguous, do not submit it again; inspect it with `get-control-request <request_id>`. Use `--decision` only for a decision explicitly made by the Emperor.
- `resolve-decision <decision_id> <resolution>` records the Emperor's stated resolution.
- `interrupt-execution <execution_id>` interrupts only the selected execution, through its live SDK owner when called from a separate CLI.
- `resume-execution <execution_id> <continuation>` continues an interrupted or recoverable execution with new instructions and reapplies its selected skill when available. It does not repeat the original prompt. If Codex reports an active turn or history is incomplete, the controller preserves a recoverable state and refuses to start a competing turn. The CLI reports the post-wait persisted status and current turn ID.
- `get-evidence <execution_id> [--after-id <id>] [--limit <n>]` pages through attributed, integrity-checked SDK events and recovered items. Page size is bounded by 1,000.
- `get-control-request <request_id>` reads the durable outcome of a message or interrupt request.
- `authorize-investigation <objective_id>` records explicit permission for the configured event routes. It does not authorize code changes or adoption.
- `replay-dispatches [objective_id]` may retry eligible pending routes after authorization or recovery; duplicate claims are ignored.

Each SDK App Server is owned by the controller process that started it. A separate CLI cannot control its in-memory turn handle by opening another App Server, so live message and interrupt requests use a SQLite mailbox that the owning controller drains. Requests are tied to exact execution/thread/turn IDs; a request left claimed when its owner exits is marked ambiguous and is never replayed automatically. When no owner is available, reconcile the saved thread first; incomplete history or transport closure remains recoverable. On normal controller startup, Thirdus checks persisted Codex threads and turns, paginates available history, enumerates child threads, and reconciles state before any continuation. Review coverage and warnings. Do not treat recovered runtime status as proof that an interrupted operation completed successfully.

## Automatic Inquisition

The default route file supports:

- A completed root objective with `investigate_on_completion=true` and explicit authorization: an Inquisition `review` assignment.
- A failed root objective under the same settings: an Inquisition `recovery` assignment.

Investigation executions are not recursively reviewed by the same root-objective routes. Dispatch claims are unique by source event and assignment type. A fresh Inquisition thread receives the installed skill and a plain-language assignment pointing to Thirdus's own complete available evidence bundle, not the commissioner conversation history. Automatic dispatch authority covers reading, inspection, safe reproduction, focused checks, and recording findings; source changes and adoption remain separately authorized decisions.

## Retention

Run `purge-obsolete <ISO-8601 UTC cutoff>` only when objectives are obsolete. The store refuses to purge active executions, pending decisions, eligible or ambiguous dispatches, and managed artifacts that are outside the assigned workspace, cross a symlink boundary, or no longer match their recorded hash. The operation removes associated obsolete records and safe managed artifacts; inspect its returned counts.

## Troubleshooting

- **Controller cannot authenticate:** confirm Codex Desktop is authenticated with the intended ChatGPT subscription. Do not set an API key as a workaround.
- **CLI cannot import the project:** reinstall the editable project in `.venv` with `python -m pip install -e .` from the repository root.
- **A skill reports process provisioning failure:** preserve the exact runtime error and result. A Codex turn may still end with status `completed` even though its result says it was blocked; this is not task acceptance.
