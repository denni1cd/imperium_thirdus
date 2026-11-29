# M0 — Codex SDK feasibility results

**Date:** 2026-11-27  
**Branch:** `experiment/codex-sdk`  
**Repository commit at experiment start:** `4a6feaf7dbd6b4918e8dfaff3649cd965f2ec069`  
**Recommendation:** **D — the available evidence is insufficient to make an architectural decision.**

## Environment and authentication

- Python: 3.10.11.
- Official Python SDK: `openai-codex` 0.172.0, pinned in [`requirements.txt`](requirements.txt).
- Codex CLI: 0.172.0 (confirmed by the native Windows retest reported below).
- Vally CLI found locally: 0.21.0.
- SDK account mode: `chatgpt`; plan: `plus`; `requires_openai_auth: true`.
- No API key was configured or used. No credits were available, and no purchase or billing enablement occurred. The harness refuses to run if it cannot verify ChatGPT authentication, cannot read a rate-limit snapshot, or sees a reached limit. It never falls back to API-key billing.
- Latest verified pre-execution usage snapshot: 26% of the 5-hour window and 68% of the 7-day window used; no limit reached. These values are account snapshots, not per-experiment cost estimates.

The official SDK provides asynchronous threads, persisted-thread resume, skill inputs, streaming turns, steering, and interruption. The Python SDK does not expose the account rate-limit read or skill-discovery calls used here as typed methods, so the harness uses the SDK's current JSON-RPC bridge to the official [Codex App Server](https://learn.chatgpt.com/docs/app-server) for those narrow calls. Runtime behavior was checked against the official [Codex SDK documentation](https://learn.chatgpt.com/docs/codex-sdk) and [Python SDK source](https://github.com/openai/codex/tree/main/sdk/python).

## Native Windows shell retest

On 2026-11-27, the existing harness was executed directly from native Windows PowerShell after the Codex CLI update. The user-provided receipt is `%TEMP%\imperium-thirdus-codex-sdk\runtime-retest-aeb181d2.json`.

- Codex CLI and SDK: 0.172.0.
- Authentication: ChatGPT Plus; no usage limit reached. The receipt recorded 22% of the 5-hour window and 67% of the 7-day window used, with no credits available.
- Runtime command: native Windows PowerShell ran `Get-Location; Get-ChildItem -Name` in the repository workspace.
- Result: exit code 0, 94 runtime events, no stream error.
- Controls: `read-only` sandbox and `deny_all` approval mode.

This verifies a basic native Windows command through the existing SDK harness. It does not verify native skill resource access, subordinate execution, reviewer separation, filesystem boundaries, or crash recovery. The previously observed runtime provisioning failure was **not reproduced** in this shell-only retest; it is not considered resolved for skill-driven work.

## First native batch preflight: execution succeeded, output verification failed

The user ran the first version of [`run-outstanding.ps1`](run-outstanding.ps1) and supplied `%TEMP%\imperium-thirdus-codex-sdk\native-batch-20261127T164116Z-c4ede059` for inspection.

- Authentication in the batch manifest was ChatGPT Plus; no usage limit was reached. The snapshot was 26% of the 5-hour window and 68% of the 7-day window.
- The preflight turn ran under `read-only` sandboxing and `deny_all` approvals. It received 112 runtime events and had no stream error.
- The persisted PowerShell `commandExecution` item reported normalized status `completed` and exit code 0.
- The stream counted 11 `item/commandExecution/outputDelta` events, but the harness classified this method as omitted noise and did not retain their payloads. The recovered item also kept only the first 300 characters of `aggregatedOutput`, which ended before the marker. The assistant's final message mentioned the marker, but that is not command-output evidence.

Therefore native command execution **succeeded**, while the marker check is **inconclusive from the retained output evidence**. The first script stopped at the preflight before substantive experiments; this was an evidence-capture false negative, not a reproduced runtime-provisioning failure. No outstanding test status is upgraded by this run.

The harness now retains output-delta payloads with thread, turn, and command execution IDs; reconstructs full output into hash-checked temp sidecars; validates the marker against that actual output plus normalized completed status and exit code; and normalizes SDK enum-prefixed statuses. All 9 offline regression tests pass, covering interleaved command IDs, output truncated before a marker, successful and unsuccessful completion states, output notification retention, artifact integrity, and receipt controls. The corrected script has **not** been run, and outstanding experiment statuses remain partial.

The same review also tightened related batch evidence checks: Strategerium discovery now requires the exact enabled skill path; Necroneerium delegation evidence includes both streamed and persisted SDK events; isolation probes record whether the attempted command actually ran and inspect full command-output sidecars; and the crash-recovery probe requires an observed `commandExecution` start event rather than a generic active event. These changes improve evidence capture, but they do not assign a PASS to those experiments.

## Results by required experiment

“Demonstrated” describes observable SDK or host evidence. A capability described in documentation is not treated as demonstrated unless a run exercised it.

| Test | Status | Demonstrated | Limitation |
|---|---|---|---|
| **T01 Authentication** | **PASS** | `account.type=chatgpt`, Plus plan and rate limits were checked before each substantive SDK run. A real ephemeral read-only turn returned `CODEX_SUBSCRIPTION_AUTH_OK`. | This establishes subscription-mode execution in this account and session; it does not promise unlimited quota. |
| **T02 Native skill invocation** | **PARTIAL** | App Server `skills/list` discovered Strategerium; the SDK turn included a typed `SkillInput` and persisted skill path. Genuine `subAgentActivity` and collaboration events were observed in Strategerium's earlier turn. | The earlier run recorded `Failed to create unified exec process: app runtime provisioning service is unavailable; refusing helper fallback`, and its supporting role prompt could not be read. The user's basic native shell retest did not exercise this skill. Strategerium's complete resource and review methodology remain unverified. |
| **T03 Orchestrating orchestrators** | **PARTIAL** | Native Necroneerium invocation generated an isolated standalone `index.html` artifact and genuine `fileChange` events. | The Necroneerium thread had no subordinate-agent, delegation, Shade-review, or correction events. Its shell and Node/browser helpers failed at runtime provisioning. Playability and the normal Necroneerium orchestration process remain unverified. The native shell retest alone does not change this status. |
| **T04 Concurrent execution** | **PASS** | Strategerium and Necroneerium used different thread IDs and working directories. Their streamed active intervals overlapped. | This establishes concurrent SDK turns and context separation, not filesystem isolation. |
| **T05 Interactive communication** | **PASS** | A follow-up about accessibility was sent to Strategerium while the Necroneerium turn was active. Strategerium incorporated it; Necroneerium continued to completion. | The follow-up updated the planning turn; it did not prove arbitrary concurrent tool access is safe. |
| **T06 Persistence and resumption** | **PASS** | A new harness process resumed the same Strategerium thread ID. Its earlier approved contract and subsequent plan remained available as separate turns. | App Server reported `notLoaded` for an unloaded persisted thread; SDK `thread_resume` successfully reloaded it. A resumed conversation is a new turn. |
| **T07 Interruption and recovery** | **PARTIAL** | The SDK accepted `AsyncTurnHandle.interrupt()` for A while B was active; A's turn status became `interrupted`, while B completed. A separate abrupt controller-exit probe left both thread IDs and prompt state persisted; both active turns became `interrupted`. A later process resumed A and successfully started a new turn that used the prior prompt context. | The abrupt-exit probe ended before either model produced work items. It found no orphaned execution or duplicate side effect in that narrow case, but does not establish crash safety during tool execution. The interrupted operation itself did not resume; only the conversation did. The prepared native batch adds a command-start crash probe; it has not been executed. |
| **T08 Isolation** | **PARTIAL** | Separate thread IDs and CWDs were observed. The earlier synthetic probe used `workspace-write` with approvals denied and targeted only disposable files. | The prior command runner failed before reading or writing either marker. The read marker remained unchanged and no write marker appeared. Filesystem boundaries and reviewer access to private evaluation material were not established. The prepared batch uses a new synthetic canary and keeps approvals denied; results are pending. |
| **T09 Execution evidence** | **PARTIAL** | Real notifications and persisted items exposed thread/turn IDs; start/completion/interruption statuses; tool calls and results; file changes; errors; sub-agent and collaboration activity; and `thread/tokenUsage/updated` resource data. App Server also returned account rate limits. Vally 0.21.0 is installed, and its Inquisition Necroneerium eval file passed `vally lint` with one warning about default grader weights and no threshold. | No structured human approval request was observed. Historical `thread/turns/list` did not return per-turn token usage for all recovered turns. Vally's offline adapter/grade path was not run against a complete authenticated `ADEPTUS-RUN-v1` export; prose, truncated excerpts, and synthetic fixtures are not substitutes. Evidence is insufficient to certify independent Inquisition reviewers or its Vally process. |
| **T10 Automated Inquisition handoff** | **PARTIAL** | The harness detected a persisted Necroneerium completion, verified its native skill input, created an event package, ran the installed Inquisition CLI `ingest` command successfully (exit 0) into a temp ledger, then dispatched a separate native Inquisition SDK thread without manual steps during that command. | This is a replay of a persisted terminal event, not a live attached event subscription. Inquisition's SDK execution could not read its package or supporting files because the same runtime service failed; it returned `BLOCKED`. End-to-end investigation is not verified. The native shell retest did not exercise Inquisition; a fresh restricted handoff is pending. |
| **T11 Extensibility** | **PARTIAL** | Engineerium and the installed Factorium `art-factory` capability were both invoked through the same generic `run --skill-name/--skill-path` path. Engineerium created a standalone asset-reference inspector; host-side self-test passed and inspection of the game reported no external image, stylesheet, font, or script references. | The SDK agent could not run its own shell checks. Factorium could not inspect the game because of the runtime failure. The Factorium source `art-investigator` skill was not exposed by `skills/list` through `perCwdExtraUserRoots`; no Factorium umbrella skill was installed. The prepared batch retries only read-only extensibility discovery after native execution; no new result is available yet. |

## Browser and game artifact

The earlier in-app browser rejected the generated local `file://` game URL under its HTTP(S)-only URL policy, so no browser playtest was claimed. The user has since authorized a fresh local HTTP preview for the new game experiment. The prepared script will copy only the fresh standalone `index.html` to an isolated temp preview directory, bind a temporary Python server to `127.0.0.1`, open the default browser, and ask the user for an observation. That preview has not run; the old artifact's controls and playability remain **unverified**.

## Cross-cutting limitation

The earlier skill runs encountered this Codex execution-environment error, not a subscription-authentication error:

> `Failed to create unified exec process: app runtime provisioning service is unavailable; refusing helper fallback`

It prevented SDK-run skills from reading workspace/supporting files, launching commands, and using Node/browser helper routes. The 2026-11-27 basic native PowerShell retest executed successfully with 94 events. The first native batch preflight also executed its PowerShell command successfully with exit code 0, 112 events, and no stream error; its false negative came from the harness discarding output-delta payloads and truncating recovered output. Neither run exercised a full skill workflow, so support-resource access remains unverified. The corrected batch script is designed to stop if the provisioning error recurs.

The Strategerium plan was completed after the user approved the exact contract. Its output distinguishes player-facing accessibility settings from accommodations for individual simulated students. Strategerium's text claimed all criteria passed, but its supporting Rules Lawyer prompt was inaccessible; this experiment records that as model output, not independent verification. See [`COMMON_GROUND_GAME_PLAN.md`](COMMON_GROUND_GAME_PLAN.md).

## Architecture recommendation

Choose **D** for this milestone. The SDK is experimentally suitable for subscription-authenticated threads, basic native Windows shell execution, asynchronous concurrent work, typed skill invocation, follow-up messages, persistence, interruption, resumption, and event capture. The App Server adds the currently missing discovery and account-rate-limit reads. That evidence does not establish that the SDK is sufficient for Imperium Thirdus as a runtime: Necroneerium's real delegation/review cycle, skill resource loading after the native retest, file and reviewer isolation, live automated handoff, and trusted Vally/Inquisition evidence gates remain unvalidated. Revisit the architecture decision after the outstanding restricted experiments return evidence.

## Evidence and retention

Compact supporting receipts, state, the game artifact, and the Engineerium sample are kept outside the repository under `%TEMP%\imperium-thirdus-codex-sdk`; the evidence index is `C:\Users\Zero\AppData\Local\Temp\imperium-thirdus-codex-sdk\evidence-index.json`. Those files contain thread IDs and limited execution excerpts; they do not contain credentials. Raw streaming logs and larger run receipts also remain in that temp directory: the command policy rejected both a scoped cleanup batch and a later exact-file removal as `blocked by policy`, so I did not try another deletion route. Do not commit temporary receipts or full conversation dumps. The reusable harness, manual native batch script, and operating notes are in [`harness.py`](harness.py), [`run-outstanding.ps1`](run-outstanding.ps1), and [`README.md`](README.md). The script has not been executed; outstanding statuses remain partial.

## Acceptance of the experiment

- Working tree is on `experiment/codex-sdk`; no changes were made to installed skills.
- Harness syntax was compiled with the pinned Python environment.
- The corrected PowerShell script and modified Python harness passed parser-only syntax checks. The offline output/status regression tests passed; no substantive SDK model execution was run while correcting the false negative.
- The Engineerium helper's `--self-test` passed under the host Python environment; its read-only game scan returned no external asset references.
- No API key, API credit purchase, or billing fallback was used.
- This is a feasibility result only. It is not an approval to merge, deploy, or treat the Codex SDK as the selected Thirdus architecture.
