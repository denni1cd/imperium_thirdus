# M1 Acceptance Report

**Status: M1 is incomplete.** The controller, local MCP plugin package, deterministic tests, subscription-authenticated native SDK calls, event dispatch, and recovery evidence exist on the isolated branch. Required live ChatGPT Work checks and complete skill investigations were blocked and are not counted as passes.

The native Windows environment used Python 3.10.11, `openai-codex==0.172.0`, and an authenticated ChatGPT Plus account. The live SDK receipts report `auth_mode=chatgpt`, `requires_openai_auth=true`, no rate limit reached, and no available or unlimited credits. `OPENAI_API_KEY` and `CODEX_API_KEY` fallback is rejected by the runtime. The recorded quota percentages varied between runs; use each receipt only for its own timestamp.

## Acceptance criteria

| Criterion | Status | Evidence and limitation |
|---|---|---|
| M1-01 Work invocation | **PARTIAL** | A local plugin marketplace, plugin manifest, onboarding skill, stdio MCP server, and 13 tools are packaged. The MCP protocol smoke test initialized and called `thirdus_status`. ChatGPT Desktop installation and a Work-originated commission were not performed, so actual Work invocation is unverified. |
| M1-02 Capability execution | **PARTIAL** | Native discovery and the generic execution engine are implemented. Real native invocations targeted Adeptus Necroneerium and Adeptus Inquisition. Both turns returned blocked results before their workspace tools could run; supporting skill resources and subordinate execution were not demonstrated. See `evidence/necroneerium-native-run.json` and `evidence/inquisition-handoff-live.json`. |
| M1-03 Concurrent objectives | **PARTIAL** | Offline controller tests run two unrelated objectives concurrently, steer one, and verify the other remains active. No two live objectives were run concurrently through Work. |
| M1-04 Cross-conversation interaction | **PARTIAL** | Objective IDs and persistent state are conversation-independent in the controller and SQLite. No two separate Work conversations were available to commission and then access the same objective. |
| M1-05 Persistent execution | **PARTIAL** | Shutdown detaches without issuing an SDK interrupt; offline tests cover this lifecycle. No active turn was observed across closure of the originating Work conversation, so the required live persistence demonstration remains open. |
| M1-06 Complete available evidence | **PARTIAL** | The completed source turn triggered an automatic Inquisition dispatch. The event package references the full captured 311-event SDK receipt and provenance. The independent reviewer thread started, but runtime provisioning failed before it could open or inspect the package. Runtime evidence is preserved; reviewer access to it was not demonstrated. |
| M1-07 Context independence | **PARTIAL** | A fresh Inquisition thread was created and its actual initial user message is present in recovered history. The exact generated assignment and captured message contain no test sentinel; the sentinel is also absent from the package and reviewer history. It existed only in the local commissioning test harness, not the native commissioning model context. Since the reviewer could not ingest evidence, and no Work commissioner context was exercised, the full adversarial context test is outstanding. |
| M1-08 Recovery | **PARTIAL** | `evidence/controller-recovery-live.json` records a controller restart that recovered objective/execution relationships and reconciled the existing completed Codex turn without replaying the prompt. Recovery coverage reports complete turn history and child-thread enumeration with no warnings. Live interrupted-turn reconciliation and resume remain untested. |
| M1-09 Retention | **PASS** | Offline tests verify obsolete records can be removed while active, pending, ambiguous, decision-bearing, modified, or out-of-workspace evidence is protected; managed artifact deletion checks workspace containment and content hash. |
| M1-10 Subscription authentication | **PASS** | The native SDK and live MCP smoke receipts show existing ChatGPT authentication, no API-key fallback, no reached rate limit, and no credits. No separately billed API call or credit purchase was used. |
| M1-11 Extensibility | **PARTIAL** | Registry and invocation are generic and native discovery is not hardcoded to founding branches. Two different installed capabilities were selected through the generic runtime. A newly added non-founding capability was not installed and successfully run end-to-end. |
| M1-12 Event dispatch | **PASS** | An actual completed event automatically claimed and started one Inquisition execution. Replaying the same dispatch key returned `duplicate_ignored` without creating another target execution. The investigation itself was blocked before package ingestion. |

## Live runtime blocker

The native SDK runs reached and invoked the installed skills, but tool provisioning failed with:

```text
app runtime provisioning service is unavailable; refusing helper fallback
```

The failure occurred before workspace commands or the Node runtime could execute. The Necroneerium invocation therefore made no implementation changes, and the Inquisition reviewer could not inspect the event package. This is a runtime/environment limitation, not evidence that either skill completed its assigned work. The actual terminal status `completed` means the Codex turn ended; the associated result says the tasks were blocked.

Separately, the local Work plugin has not been activated in the desktop UI. The user asked not to take screen control; no computer-control tools were used. A live Work installation and cross-conversation test still require a local desktop action followed by a Work-originated test.

## Automated and operational checks

The repository suite contains 13 deterministic `unittest` cases. The run command is:

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```

The test suite covers SQLite state, contract approval, payload integrity, cleanup guards, concurrent execution, event routing and duplicate suppression, prompt isolation, skill digest verification, paginated thread and child recovery, MCP tool registration, and plugin packaging. The live MCP smoke test used a real `ClientSession` against the local server, negotiated protocol `2025-11-25`, listed 13 tools, and called `thirdus_status`.

Additional receipts:

- `evidence/necroneerium-native-run.json`: 311 native SDK stream notifications and recovered thread history.
- `evidence/inquisition-handoff-live.json`: source evidence hash, full dispatch and reviewer event history, actual reviewer assignment capture, and duplicate replay result.
- `evidence/controller-recovery-live.json`: native restart reconciliation and coverage.
- `evidence/mcp-stdio-live.json`: live stdio MCP initialization and status call.
- M0 baseline: `experiments/codex-sdk/RESULTS.md` and `experiments/codex-sdk/test_harness_evidence.py`.

## M2 recommendations

1. Install and activate the local plugin in ChatGPT Desktop, then commission a low-impact objective from Work and call its returned ID from a separate Work conversation.
2. Repeat after the host process-provisioning issue is resolved: run a small Necroneerium task that uses its normal tools and produces an artifact, then inspect that artifact and every captured source event from an independently invoked Inquisition reviewer.
3. Test two concurrent Work objectives, close the originating Work conversation while one is active, restart the controller, and verify accurate recovery before any continuation.
4. Demonstrate the synthetic preferred verdict only in the actual commissioning model context, and verify the independent review receives the complete evidence while never receiving that preference.
5. Validate the plugin manifest and installation workflow against the target ChatGPT Desktop build, including the absolute-path configuration on a clean checkout.

## Branch and scope

Work is on `codex/m1-foundational-orchestration`. Nothing was merged. Installed Adeptus skill files were not edited. Existing M0 files under `experiments/codex-sdk/` were preserved.
