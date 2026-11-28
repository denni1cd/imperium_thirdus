# Inquisition case: Thirdus assignment and live execution ownership

**Case:** `INQ-THIRDUS-20261128-02`
**Related case:** [`INQ-THIRDUS-20261128-01`](inquisition-case-thirdus-runtime-20261128.md)
**Assignment:** Investigate and recover the failed household-preparedness acceptance execution through Thirdus, correcting assignment separation, cross-process execution control, and status/evidence reconciliation.

## Authorization and boundaries

The Emperor explicitly authorized diagnosis, minimal genuine SDK reproductions, architectural changes where evidence requires them, regression tests, independent review, recovery of the original objective if safe, and pushing the reviewed corrections to PR #1 while leaving it unmerged. Preserve the standalone skill, Python CLI/controller, Codex SDK subscription authentication, SQLite persistence, and manifesto principles. Do not use API billing, disable security, or commission a large objective. The bounded household preparedness objective itself was already explicitly approved; no replacement objective is authorized unless the original is unsafe to recover and that necessity is reported.

The worktree was already marked deleted for eight files under `experiments/codex-sdk/` before this case began. Those user changes are out of scope and will not be restored, staged, or committed.

## Original record and failure evidence

- Objective: `obj-9f8de1f9e460`.
- Execution: `exe-ed0fd9e8da2c`.
- Selected capability: `strategerium`.
- Persisted status before recovery: objective `active`; execution `recoverable`.
- Persisted thread: `01a223ce-a55b-74f2-9c59-5946793d9392`.
- Persisted current turn: `01a223e4-c3e9-7c42-ada8-c2c47b775914`.
- Persisted error: `TransportClosedError: Codex process closed stdout`, induced when the prior diagnostic process was stopped.
- Artifacts before recovery: none; the isolated workspace was empty.
- The original request contains the full approved execution contract, Rules Lawyer `CONTRACT APPROVED` verdict and rationale, prior user approval, and all acceptance criteria. It remains unchanged in the original SQLite objective.
- A read-only CLI export of the original objective and all `get-evidence` pages is preserved locally as `docs/evidence/failed-acceptance-pre-recovery-20261128.json`; it is not included in the PR because the 2.83 MB full trace contains raw execution records and local paths. It contains 2,274 persisted events. Its SHA-256 is `5931ae410eda2a6fbbd5dfe265c2b7aa57e615be6bb64281517b6f7920500de9`. The source database hash at capture was `051eafc66f07ed6f95929f0078fd84d0e0c108462d743f0d11ad57f2e04a5e70`.
- The preserved record shows the first SDK turn and resumed turn under two different turn IDs. The worker attempted nested Thirdus commissioning and repeatedly queried its own evidence instead of writing the assigned plan. Earlier separate CLI steering calls returned JSON-RPC `-32600: thread not found`; a Desktop send reported an active writer. Later resumed process shutdowns emitted `TransportClosedError`.
- Read-only Thirdus inspection found no deliverables or independent completion review. Do not claim the original acceptance test passed.

## Baseline diagnosis

1. `commission()` builds its selected-capability prompt from the full `original_request` plus every stored objective requirement. For this objective, those fields include Thirdus discovery, commissioning, retrieval and completion-review orchestration. The selected Strategerium worker therefore received controller duties along with the household plan task.
2. Each `CodexRuntime.start()` creates its own SDK client and stdio App Server process. SDK turn handles live only in that client. Each separate CLI invocation creates another App Server; it cannot steer or interrupt an active turn owned by the commission process. Persisted thread visibility does not establish live-turn ownership.
3. Recovery consumes the latest server turn status but some controller receipts use the currently persisted `Execution.turn_id`, which can lag if a turn was started before the corresponding ID was durably stored. Resume may also return `running` before the new turn has a durable, reconciled state. These are hypotheses to reproduce with actual SDK turns before correction.

## Independent diagnosis audit

Fresh audit context: `/root/diagnosis_audit` (read-only; no code or execution authored). It independently confirmed the prompt leak and process-local App Server/handle boundary, found the persisted evidence consistent with both, and rejected the unsupported claims that the original thread ID was corrupt or that recursive commissioning was Strategerium's normal methodology. It emphasized that diagnostic shutdowns caused the recorded transport closures, and recommended a controller-owner request mailbox or a documented shared App Server transport, with cross-process tests and exact turn-ID reconciliation. No material objection is outstanding at diagnosis.

## Attempt accounting

The earlier related case contains eight nested-status/runtime diagnostics, but those concerned sandbox database access and are not the same underlying failure. No prior Inquisition repair attempt for assignment separation, live SDK execution ownership, or turn identity/status reconciliation is recorded. The failed acceptance execution itself is baseline evidence, not a successful recovery attempt. This case will record each distinct correction attempt before a subsequent retry. Recovery is capped at three attempts per confirmed underlying defect.

| Failure boundary | Recovery correction attempts before this case | Diagnostic reproductions in this case | Correction attempts |
| --- | ---: | ---: | ---: |
| Delegated assignment includes controller orchestration | 0 | 1 regression-first comparison | 1 |
| Cross-process control cannot reach owning App Server | 0 | 2 genuine SDK/CLI reproductions | 1 |
| Persisted/runtime status, incomplete history, and resume attribution | 0 | 2 genuine interrupted/resume sequences plus regression-first cases | 3 |

## Diagnosis, correction, and verification record

- Separate fresh diagnosis, recommendation, and pre-edit audits completed. The latter two recommended an explicit worker assignment and owner-bound SQLite mailbox; they rejected unsupported App Server attachment or added daemon infrastructure.
- Regression-first implementation separated controller orchestration from selected-capability assignments and added durable controller-session ownership, a SQLite control mailbox, exact thread/turn matching, dead-owner failed/ambiguous outcomes without replay, atomic status/event/turn-pointer writes, incomplete-history deferral, and refreshed post-wait CLI receipts.
- A new genuine interrupted-turn resume defect appeared after the first correction: resuming attempted a conflicting second terminal receipt under the same event key. A regression failed before the fix. Terminal receipt reconciliation is now idempotent only when method, execution, status, event row IDs, and payload IDs agree; contradictory IDs continue to fail and roll back.
- Read-only original-objective inspection confirms its complete approved contract and Rules Lawyer `CONTRACT APPROVED` rationale remain unchanged. Before recovery, the objective had no deliverable and its isolated workspace was empty. The bounded recovery later created D1, but the controller did not register it as an artifact and no independent completion review was recorded.
- Strategerium is still installed and Thirdus SDK discovery reports it enabled at `C:\Users\Zero\.codex\skills\strategerium\SKILL.md`.
- The installed Thirdus skill was backed up to `C:\Users\Zero\.codex\backups\imperium-thirdus\pre-INQ-THIRDUS-20261128-02\SKILL.md` before updating it from the repository version. Source and installed SHA-256 match: `A528B956D25CC3D3F76E475C2EA1559BC0E7BBB61E80841E94622433ACE3640F`.
- The full suite passed 47 tests before the additional partial-history and duplicate-terminal regressions; after those additions, the 49-test suite passed. The final suite passes 54 tests in 10.431 seconds. Focused tests for incomplete history during `resume()`, consistent duplicate terminal receipt, contradictory payload-ID rollback, atomic objective reactivation, and assignment hash semantics also pass.
- Actual Thirdus CLI tests ran in a disposable `%TEMP%` database/workspace with no API-key environment variables. CodexRuntime's mandatory ChatGPT account and rate-limit checks passed. Message request `req-0fb90ff1bf9e420a` and interrupt request `req-e49ca17066774fad` were delivered by separate CLI processes to execution `exe-79ce841fa8e4`, thread `01a22418-d92d-7be2-8d92-4299707d8de0`, and turn `01a22418-d9b4-7630-b937-34a3babbdb21`. The test command read its workspace file and `Get-Location`, exited 0, and reported `prepared-test-data-4821` plus the workspace path.
- The first live resume attempt then reproduced the duplicate-terminal crash. After correction, the same Thirdus CLI resumed that execution with new turn `01a2241d-ca87-7e91-8074-a51ab402b7fc`. The resumed PowerShell `Get-Content input.txt` and `Get-Location` command exited 0. Post-wait CLI output, the persisted execution pointer, and its terminal receipt agree on the new turn. `original_prompt_replayed` was false.
- An additional SDK action during the first bounded test read the installed Inquisition skill after the assigned command. This unrequested action is preserved as an observation, not counted as assignment success. No installed skill file was modified.
- A separate two-SDK-process reproduction confirmed that a second stdio App Server cannot directly steer the first process's live thread. The repaired CLI routes actions through the real owner process instead. Security settings, MXC preference, API-key refusal, and subscription-only authentication were preserved.
- A fresh post-edit evaluator requested two final safeguards: compare terminal payload IDs as well as row IDs and cover incomplete history during `resume()`. Both are implemented and focused-tested. The evaluator rechecked the bounded recovery and returned **GO**; final publication audit is pending.
- The final publication auditor found that new `execution.assignment_prepared` events named a hash of the wrapped worker prompt `assignment_sha256`, while the adjacent `assignment` field contained only the raw selected-skill brief. A regression reproduced the mismatch before the correction. The event now hashes the exact recorded assignment as `assignment_sha256` and separately records the full Thirdus-generated controller prompt string as `controller_prompt_sha256`. The latter is captured before the SDK adapter adds its skill marker and metadata. The focused regression and final suite pass. The original historical event is preserved unchanged.
- The first attempt to resume the original objective exposed a distinct legacy-receipt mismatch. On startup, complete App Server history reported the latest turn `interrupted`; the old persisted `execution.terminal` event for that exact turn remains accurately labeled `recoverable` with the original transport-closure error. The first attempt failed before a new SDK turn with `ValueError: Conflicting evidence for duplicate event key terminal:exe-ed0fd9e8da2c:01a223e4-c3e9-7c42-ada8-c2c47b775914`.
- A regression reproduces that legacy record shape before correction. Recovery now commits state and its `execution.recovery_reconciled` receipt in one SQLite transaction. Resume writes a distinct `reconciled-terminal:<execution>:<turn>` receipt for the actual App Server terminal status, retaining the old terminal receipt as immutable history. Deferral state and its event are also atomic. This correction is within the three-attempt limit for status/reconciliation defects.
- After this third reconciliation correction, the focused regression group passed and the full unittest suite passed 52 tests in 10.291 seconds. A bounded second original-objective continuation reused the same approved contract, execution, skill, and continuation hash; its result is recorded below.

**Disposition:** Controller corrections and bounded SDK validation passed. Original recovery attempt 1 was stopped by the legacy terminal-receipt conflict before it started a new SDK turn. Recovery attempt 2 completed the approved D1 work through the existing Strategerium execution, without recursive commissioning. It did not complete the approved contract: the native turn exposed no isolated Rules Lawyer reviewer, its result explicitly leaves review dispositions pending, and no artifact was registered in Thirdus. The completed execution cannot be resumed under the CLI's safe resume policy. No replacement objective was created. A replacement execution with a supported independent-review path is necessary to satisfy the unchanged contract.
**Rollback:** Git revert of this case's commits; the pre-recovery export and original database preserve the failed execution evidence.
**Operational verification:** Original-objective recovery attempt 2 ended natively as `completed`; objective and execution persist that runtime state. This is not a contract-completion verdict. Current turn: `01a22430-604f-7e92-ac74-85564e10588f`. The latest persisted worker message ends `READY FOR REVIEW`, states independent AC2/AC3 dispositions are pending, reserves AC1/AC4/AC5 for the outer controller, and says no isolated native reviewer capability was exposed. See [`thirdus-original-recovery-20261128.json`](thirdus-original-recovery-20261128.json) for compact event and deliverable evidence.

**Local integration audit:** No Thirdus MCP registration was found in `C:\Users\Zero\.codex\config.toml`; no matching Thirdus plugin cache or marketplace installation was found under the Codex plugin roots; this repository has no `plugins/` directory, MCP server module, or MCP dependency. The installed standalone skill remains at `C:\Users\Zero\.codex\skills\imperium-thirdus\SKILL.md`.

### Diagnostic reproduction 1 — independent SDK ownership (completed)

**Hypothesis:** A second SDK process cannot steer a live thread owned by the first process's stdio App Server, even when both processes use the same Codex installation, profile, workspace, and persisted thread identifiers.
**Procedure:** Run a minimal genuine subscription-authenticated SDK turn in process A that waits in a harmless workspace command; while it is live, process B creates its own SDK/App Server and targets the exact recorded thread and turn. Then let process A complete normally so the test itself does not create an artificial transport-closure result. Use only `workspace-write`, `auto_review`, MXC preference and the existing ChatGPT subscription. No Thirdus objective or API key was created.
**Outcome:** Reproduced. Process A authenticated as `chatgpt`, created thread `01a223fd-37a6-7a31-9ff2-e906609a7b3a`, and started turn `01a223fd-381c-7290-bd55-4592355b6df1`. It ran `Start-Sleep -Seconds 40` and completed normally with exit 0. During that live turn, process B independently authenticated as `chatgpt`, created a different SDK/App Server, then called `turn/steer` against A's exact IDs. B received `InvalidRequestError: JSON-RPC error -32600: thread not found: 01a223fd-37a6-7a31-9ff2-e906609a7b3a`. This confirms process-local ownership, not an induced transport failure. The actual result is summarized in [`thirdus-cross-process-sdk-repro-20261128.json`](thirdus-cross-process-sdk-repro-20261128.json). Both SDK processes used the existing subscription and preserved workspace-write/auto_review/MXC settings; no API key or objective was used.

### Diagnostic reproduction 2 — real Thirdus owner mailbox and interrupted resume

**Procedure:** Run an isolated Thirdus CLI commission with a harmless PowerShell file-read task. From another CLI process, send a user message and request interruption. Preserve the owner process and query state/evidence through Thirdus. Then resume the same execution from another CLI invocation and compare current persisted IDs, SDK events, terminal receipt, and command output.

**Outcome:** Separate-process message and interrupt commands were both `delivered` by the owning session against the exact persisted thread/turn. The initial command ran `Start-Sleep -Seconds 35`, `Get-Content input.txt`, and `Get-Location` in the assigned temporary workspace; it exited 0 and returned the known file content. The first resume then failed while trying to insert a second, conflicting terminal receipt under the original interrupted turn's event key. This failure was reproduced by a focused regression before correction.

**Correction and retry:** Terminal receipt reconciliation now reuses an existing receipt only when its method, execution ID, status, row thread/turn IDs, and payload thread/turn IDs agree; contradictory payload IDs continue to fail and roll back. The same Thirdus CLI then resumed the same execution successfully with new turn `01a2241d-ca87-7e91-8074-a51ab402b7fc`. That turn's PowerShell `Get-Content input.txt` and `Get-Location` command exited 0. The post-wait CLI result, persisted execution pointer, and terminal receipt all agree on the new turn; `original_prompt_replayed` is false.

The initial SDK run also read the installed Inquisition skill after the assigned command. This extra action is retained as evidence but is not counted as task success. No installed skill file was changed. The complete compact record is `thirdus-live-control-resume-20261128.json`.

### Original objective recovery attempt 1 — record and failed controller attempt

The user explicitly authorized recovery of the original approved Strategerium objective after the controller corrections. Before resuming, read-only inspection confirmed the original execution remains `recoverable`, its exact approved contract/review/approval remain in `original_request`, it has no deliverable artifacts, and its assigned workspace is empty. This will resume only `exe-ed0fd9e8da2c` under existing objective `obj-9f8de1f9e460` with the installed `strategerium` skill. The continuation preserves the contract and narrows the worker assignment to D1, current official-source citations, and Strategerium's independent completion review. Thirdus remains responsible for D2 retrieval and controller orchestration; the worker is told not to invoke Thirdus, Inquisition, or create objectives. Continuation SHA-256: `F49258E6565C3A4B97F92A61602D632EFD896D085A644FF7B6FAC208F59C7114`. This is attempt 1; no replacement objective will be created.

**Outcome:** CLI exit code 1 before a new runtime turn. App Server reported the last turn as `interrupted`, while the original persisted terminal receipt is `recoverable` with the accurate `TransportClosedError`. Controller startup had recorded an `execution.recovery_reconciled` event, then `resume()` tried to insert the updated runtime status under the same old terminal event key. The resulting conflict is preserved in the original SQLite event history; no receipt was overwritten and no new `execution.resumed` event was created.

### Original objective recovery attempt 2 — pre-execution record

This attempt uses the same objective and execution, exact approved contract, installed `strategerium` skill, isolated workspace, continuation assignment, and subscription-only authentication. The user authorized recovery; this repeats the continuation only after the third reconciliation correction and 52/52 regression suite passed. The revised code adds atomic recovery status receipts and distinct runtime terminal reconciliation event keys, preserving the old transport-error event. Continuation SHA-256 remains `F49258E6565C3A4B97F92A61602D632EFD896D085A644FF7B6FAC208F59C7114`. This is attempt 2. If this attempt demonstrates a new unsafe history/runtime conflict, the original history will remain unchanged and no new objective will be created.

### Original objective recovery attempt 2 — actual result

The installed Thirdus CLI resumed the same execution with `strategerium` under the original subscription-authenticated SDK thread. It recorded `execution.resumed` as event 2950 and `turn/started` as 2951 for thread `01a223ce-a55b-74f2-9c59-5946793d9392`, turn `01a22430-604f-7e92-ac74-85564e10588f`. The same turn completed as event 3435; `execution.terminal` event 3436 records `completed`, no runtime error, and the exact same thread/turn IDs. The execution and objective now report `completed` as their runtime state; neither status means the approved acceptance criteria passed.

The SDK process created `household-emergency-preparedness.md` in the original isolated workspace (20,915 bytes; SHA-256 `7E10CF342593D8E197D3C19185077F02F361B89DD2B097FDD20D9791BCD55B62`). The file has the contracted three time periods, 33 action rows, and 11 source entries; unknown household and jurisdiction details remain fill-in fields. SDK command evidence includes the write and a subsequent `rg` check that exited 0. The worker did not create another Thirdus objective, call Thirdus recursively, or invoke Inquisition.

The terminal worker message says the review package is ready, AC2 and AC3 dispositions are pending, and AC1/AC4/AC5 were left to the outer controller. It explicitly reports that the active SDK execution exposes no isolated native Rules Lawyer capability; it did not substitute host collaboration or self-review. The captured turn contains command-execution events but no native web/research tool event, so the file's source list and asserted access dates are present, while actual source consultation is not independently established by this execution evidence. Thirdus returns zero registered artifacts even though the file exists in the workspace. Thus AC1 and AC4 are unfulfilled, AC3 is not proven, and D2's artifact-registration element is not proven. The approved objective remains incomplete at the contract level. Because the current execution is terminal `completed` and the CLI correctly refuses to resume terminal executions, another bounded execution is necessary; this case did not create one.

## Audited correction scope

Fresh recommendation auditor `/root/recommendation_audit` and fresh pre-edit evaluator `/root/pre_edit_eval` both recommend a SQLite mailbox in the existing controller, explicitly rejecting a daemon, named pipe or unsupported attachment to the Desktop App Server. Their material safeguards are incorporated below: selected skills receive a complete explicit assignment and not orchestration/strategy text; control requests carry and recheck exact thread/turn IDs; a request left claimed when its owner exits becomes ambiguous and is never replayed; pending requests for a dead owner get an explicit outcome; shutdown resolves pending requests before closing the SDK; incomplete history/transport closure remains recoverable; and the CLI refreshes its resume receipt after waiting.

The evaluator found that the original objective's persisted turn IDs match its own `execution.turn_started`/`execution.resumed` events and terminal receipt; an actual mismatched ID was **not confirmed**. The later genuine test-execution resume did expose a separate same-turn duplicate terminal receipt defect, which is corrected and covered by a regression below. Final review also found and reproduced the inaccurate prepared-assignment hash label, now corrected for newly emitted events.

### Pre-edit regression gate

The following failures are to be demonstrated before changing production code:

- Capability commission currently has no separate assignment field; assert that controller-only sentinel content is excluded from the worker brief, while original request and requirements remain exact, and that a missing assignment fails before an objective is created.
- A live execution owned by process A has no session-bound request route; invoke a separate process B CLI against A's exact turn and assert a delivered message/interrupt through the owner plus a durable acknowledgment. Keep fake-runtime tests for queue races, but retain genuine SDK cross-process verification as the acceptance gate.
- Supply a runtime snapshot whose latest turn ID differs from the stored pointer; assert recovered/terminal receipts use the snapshot ID. Cause a stream close without a confirmed terminal receipt and require `recoverable`, not terminal. Confirm resume CLI output reflects post-wait persisted state.
- Kill an owner before a queued request is claimed and after it is claimed; prove that neither case silently redirects nor replays the action.

Fresh pre-edit evaluator `/root/pre_edit_eval` returned **GO with conditions**, challenged blind request replay, assignment/strategy leakage and owner-death lifecycle, and supplied the checks above. This was the status at the pre-edit gate; the audited implementation followed afterward.

### Pre-fix regression results

Baseline rollback point: commit `9e3b0ee17e8e15927c35ba7218b275564bf24af0` on `codex/m1-foundational-orchestration`, matching the open PR #1 head before this case.

The regression-first checks were added to `tests/test_thirdus.py` and run with the repository's built-in `unittest` runner (the virtual environment has no `pytest` module). All five selected pre-fix checks failed as expected:

- Explicit assignment was not accepted by `commission()`; both assignment regressions errored on the missing `delegate_assignment` parameter.
- Recovery left `Execution.turn_id` as `stale-turn-pointer` while App Server history reported `actual-latest-turn`.
- Transport close persisted `execution.terminal` for a `recoverable` state and had no `execution.recoverable` receipt.
- CLI resume returned the stale immediate `running` result after the stubbed persisted execution had reached `completed`.

These were reproducible code defects. The cross-process live steering boundary was independently reproduced through two genuine SDK processes in diagnostic reproduction 1, and the owner-mailbox implementation was then validated through actual Thirdus CLI message/interrupt/resume calls in diagnostic reproduction 2. The completed implementation, 54-test suite, and bounded recovery outcome are recorded above; final publication review remains pending.
