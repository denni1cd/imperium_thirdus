# Operations

The `imperium-thirdus` CLI is the supported interface. Resolve it from the installed user `PATH` in PowerShell with `$thirdus = (Get-Command imperium-thirdus -ErrorAction Stop).Source`. When running from a sandboxed host, derive `$thirdusDataDir = Join-Path ([Environment]::GetFolderPath('UserProfile')) 'AppData\Local\ImperiumThirdus'` and pass `--data-dir $thirdusDataDir` before each subcommand. The conventional skill in `skills/imperium-thirdus/SKILL.md` uses the same discovery path and data-path rules.

## Status and discovery

Run `status` to read persisted objectives and active executions through a read-only SQLite connection. All retrieval commands (`list-objectives`, `get-objective`, `get-evidence`, `get-artifact`, and `get-control-request`) also open the existing database read-only; they do not initialize or migrate it. A read-only `get-objective` reports stale accepted state as effectively pending, with its reason, without mutating the record. Retrieval commands do not open a Codex SDK session or query authentication. Status additionally skips recovery and pending dispatch replay. Execution commands verify ChatGPT subscription authentication and live rate limits before work begins, and refuse API-key fallback.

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
- `get-artifact <artifact_id>` returns the current file only when its workspace path is safe and its bytes match the registered SHA-256. UTF-8 content is included when possible; base64 is available for binary content.
- `register-artifact <execution_id> <path> --sha256 <digest> [--kind <label>]` explicitly registers a historical or missed deliverable after comparing its bytes with the supplied digest. Files outside the objective workspace and symlink/junction paths are rejected.
- `require-review <objective_id> [--reason <reason>]` enables separate objective acceptance tracking for an existing objective. Runtime completion continues to describe Codex turn lifecycle only.
- `continue-objective <objective_id> --capability-id <skill-id> --kind review|correction|followup --assignment <task>` appends an execution under the original objective. It preserves the original request, requirements, workspace, and prior execution history, and returns acceptance to `pending_review` when review is required.
- `record-review <objective_id> --execution-id <review-execution> --reviewer-thread-id <child-thread> --outcome accepted|changes_requested|blocked|contract_defect --rationale <reason>` requires a completed review execution, complete root/child history, a completed child turn and persisted child message, terminal objective executions, and a review-time snapshot digest matching the exact contract, prior execution set and state, ordered persisted evidence-event history, current verified artifact versions, and complete artifact history. The digest is stored in the review assignment receipt; the SQLite transaction recomputes and compares its database-backed portions before committing. Physical file hashes are checked immediately before recording and again when the committed review is read, because SQLite cannot lock workspace bytes. Review executions that create workspace artifacts need a fresh review. New work or later changes to registered files or evidence make current acceptance pending while preserving the old review event; `get-objective` revalidates an accepted snapshot.

For an independent review, Thirdus prepares a hash-bound JSON package in the objective workspace's reserved `.imperium-thirdus/evidence/` directory before launching the SDK review. The package carries the unchanged contract, prior execution records, complete persisted event payloads and provenance, artifact-version history, coverage receipts, and byte-for-byte copies of current registered deliverables. Its inner event and artifact hashes are independently checkable; its package SHA-256 and registration are bound to the assignment receipt. The independent child reads this file directly and must not invoke Thirdus or the CLI. Thirdus preserves available coverage receipts and states what upstream history or internal runtime evidence it cannot reconstruct. Package creation fails terminally without truncation if the 25 MiB cap would be exceeded; event and artifact history are paged, and artifact content sizes are preflighted before their bytes are loaded into the package. It is registered as `review_evidence_bundle`; retrieve it with `get-artifact <artifact_id>` from the `execution.assignment_prepared` evidence event. This controller-owned metadata is excluded from normal workspace delta scanning and the acceptance snapshot's current deliverables; it remains visible in the objective's artifact history. Recording and later acceptance checks re-verify its hash. Thirdus records effective model configuration with the workspace `cwd` on thread start and on each resume event, using the same Codex App Server runtime settings as the execution.
- `get-control-request <request_id>` reads the durable outcome of a message or interrupt request.
- `authorize-investigation <objective_id>` records explicit permission for the configured event routes. It does not authorize code changes or adoption.
- `replay-dispatches [objective_id]` may retry eligible pending routes after authorization or recovery; duplicate claims are ignored.

Each SDK App Server is owned by the controller process that started it. A separate CLI cannot control its in-memory turn handle by opening another App Server, so live message and interrupt requests use a SQLite mailbox that the owning controller drains. Requests are tied to exact execution/thread/turn IDs; a request left claimed when its owner exits is marked ambiguous and is never replayed automatically. When no owner is available, reconcile the saved thread first; incomplete history or transport closure remains recoverable. On normal controller startup, Thirdus checks persisted Codex threads and turns, paginates available history, enumerates child threads, and reconciles state before any continuation. Review coverage and warnings. Do not treat recovered runtime status as proof that an interrupted operation completed successfully.

Normal terminal processing also inspects available App Server history and persists child-thread items that are not present in the root SDK stream. This includes native independent-review messages and external research events; generated citations alone are not source evidence. App Server pagination limits can make history partial, so inspect the persisted coverage and warnings before treating the event set as complete.

Before an execution's first Codex turn, Thirdus stores a workspace file-metadata baseline. At turn completion and recovery, it registers files that are new or changed relative to that durable baseline and hashes their bytes. The deterministic scan is capped at 10,000 files, 50,000 directories, 50,000 entries per directory, 25 MiB per artifact, and 2 GiB per reconciliation pass; the same 25 MiB limit applies to explicit registration and retrieval. It skips `.git`, `.venv`, `__pycache__`, `.pytest_cache`, `.mypy_cache`, `.ruff_cache`, `.imperium-thirdus`, `node_modules`, `.tox`, and `.nox`. It does not follow symlinks or Windows reparse points. Limits, inaccessible files, and reparse points produce persisted partial-coverage warnings. A detected workspace change is evidence of a change, not proof of which file was intended as a deliverable; use explicit registration for historical files or incomplete scans. Each hashed version remains in append-only artifact history; review and acceptance verify the persisted version matching the file's current bytes. A file deletion remains in the original file-change event and ceases to be a current deliverable artifact.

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
