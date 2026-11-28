# Inquisition case: Thirdus runtime and integration boundary

**Case:** `INQ-THIRDUS-20261128-01`

**Assignment:** Recovery of the Windows Codex SDK provisioning failure; scoped review and reform of Thirdus's Inquisition integration contract.

**Authorization:** The Emperor's 2026-11-28 instruction explicitly authorized diagnosis, bounded corrections, tests, installed-skill update, evidence preservation, and the PR update. No Thirdus objective was commissioned.

## Boundaries

- Preserve the standalone `SKILL.md`, Python CLI, Codex SDK, SQLite, persistent evidence, and event dispatch.
- Keep `workspace-write` and `auto_review`; retain ChatGPT subscription authentication.
- Do not weaken system security, use API billing, modify machine-wide Codex settings, provision the elevated sandbox, create new architecture, or commission an objective.
- Keep Inquisition review/recovery distinct from Engineerium construction and Thirdus operational evaluation/adoption.

## Baseline findings

1. Codex CLI 0.172.0 and the bundled SDK CLI both report 0.172.0. The host is Windows 11 Pro 25H2, build 26200.9974; the installed desktop is 26.1120.6357.0 and Primary Runtime is 26.1123.915.0.
2. `codex doctor` reports elevated sandbox provisioning incomplete/out of date and Registered Core missing or out of date. The `CodexSandboxService.OpenAI.Codex` service is running and automatic, but the service registration has no `RegisteredCore`, `InstallPath`, or `Version` values. The default `windows.sandbox` is `elevated`.
3. The Windows home is an ordinary directory, `CODEX_HOME` is unset, and no API key environment variable is present. This does not match the junction-based home mismatch in issue #59391.
4. Before the repair, native CLI execution and direct SDK execution with `workspace-write` plus `auto_review` both failed before PowerShell started, with the runtime-provisioning/helper-fallback failure. The same failure was preserved in [`native-runtime-provisioning-retest-20261128.json`](native-runtime-provisioning-retest-20261128.json). This establishes that those per-thread settings were not the cause; both paths selected the same incomplete elevated legacy backend.
5. The installed Adeptus Inquisition skill was v1.2 (`723af2886409e0a4f84c47a3247476727cf7f059`), which required V1.2 package, ledger, and installation-manifest contracts. The current upstream repository is v1.0.0 at `7ad9c8083024a479f16a1cfb9c3d1f3bfe1783e1`; its assignment-driven skill has no such required host contracts. The current skill is installed at `C:\Users\Zero\.codex\skills\adeptus-inquisition`. The old active tree was preserved at `C:\Users\Zero\.codex\backups\adeptus-inquisition\pre-v1.2-active-copy-20261128` because the prior metadata's rollback tar was missing.

`CODEX_HOME/.sandbox/sandbox.log` was absent. The local desktop log directory did not contain the exact provisioning error, so the precise failing message comes from the reproduced native command/SDK boundary and Codex Doctor's incomplete Registered Core report, not from a log line. Doctor reported the desktop app was not running even though the UI inventory exposed a ChatGPT window; that window was in Codex mode and could not be activated through the UI bridge.

## Recovery attempts and outcomes

| Attempt | Hypothesis / action | Observed result |
| --- | --- | --- |
| Baseline reproduction | Compare ordinary native CLI and direct SDK using the same workspace and `workspace-write`/`auto_review`, without an MXC preference. | Both failed before command execution under the incomplete `elevated` backend. The earlier Thirdus run reported `app runtime provisioning service is unavailable; refusing helper fallback`. |
| Supported capability check | Run Codex's documented one-command MXC compatibility probe using the workspace permission profile. | `MXC_OK`, exit 0. The machine's Windows build is above the documented 25H2 MXC minimum. |
| Supported runtime selection | Test `features.prefer_mxc=true` for a native CLI execution, then pass the same override through the SDK `CodexConfig` while leaving `workspace-write` and `auto_review` unchanged. | Native command execution and the final Thirdus SDK skill turn both completed. No global config or sandbox policy was changed. |
| Unsafe legacy alternative | Evaluate `unelevated` as a fallback. | Not run: current OpenAI documentation describes weaker network isolation and no denied-read-path support; MXC already passed. Elevated setup also remains unneeded and requires administrator approval. |

Current documentation identifies MXC as the recommended compatible Windows sandbox and documents `features.prefer_mxc=true` for the CLI/app-server. It falls back to the configured legacy path when device or policy support is unavailable. The current error and missing Registered Core match the failure class in [Codex issue #63716](https://github.com/openai/codex/issues/63716). [Issue #47383](https://github.com/openai/codex/issues/47383) is a related Registered Core setup failure on an older Windows 10 build, not a direct platform match. [Issue #59391](https://github.com/openai/codex/issues/59391) concerns a junction-based `CODEX_HOME` mismatch and sandbox lock/ACL failures, which were not present here. See the [Windows sandbox guide](https://developers.openai.com/codex/windows).

## Corrections

- `CodexRuntime` now passes the documented `features.prefer_mxc=true` override on Windows only. The runtime still requests `workspace-write` and `auto_review`; non-Windows configuration is unchanged.
- Replaced the Inquisition V1.2 package handoff with a plain-language assignment that points to Thirdus's own evidence bundle and records explicit authorization. Thirdus continues to own event dispatch, execution evidence, and SQLite state.
- Added a schema migration that preserves prior explicit approval as investigation authorization and removes obsolete contract columns. New authorizations are durable Thirdus decisions.
- Added atomic execution-status plus terminal-event writes, blocked-dispatch replay across controller restart, and the related cross-process regression coverage.

## Operational evidence

- [`thirdus-cli-status-20261128.json`](thirdus-cli-status-20261128.json): the installed command resolved from the user's PATH and ran `imperium-thirdus status`; auth was ChatGPT Plus, `requires_openai_auth=true`, no reached subscription limit, zero objectives, zero active executions, SQLite schema v2.
- [`thirdus-native-skill-runtime-20261128.json`](thirdus-native-skill-runtime-20261128.json): the actual Thirdus SDK adapter discovered the installed user skill (`plugin_id=null`), launched a native `workspace-write`/`auto_review` turn with the Windows MXC preference, read the workspace manifesto and installed skill, and ran PowerShell `Get-Location`; exit code was 0. No objective was created.
- Production controller suite: 34 tests passed. Archived experimental evidence suite: 9 tests passed. Cross-process execution and dispatch cases run separate Python processes.
- A test that tried to invoke `imperium-thirdus status` from inside a sandboxed SDK turn stalled while it spawned a nested SDK runtime; that process was stopped without objective changes. The same status command independently succeeded outside the sandboxed turn. The completed SDK turn therefore kept controller status invocation separate and verified only read-only native file and command access.

## Verification limits and disposition

- The ChatGPT desktop window was visible to the UI inventory, but it showed **Codex** mode. The UI bridge failed to activate that window, so genuine ChatGPT Work-mode execution could not be verified here. The successful native SDK turn is not represented as a ChatGPT Work test.
- The current Inquisition skill requires independent fresh reviewers for validated reform. No separate reviewer context was available under the host's delegation restriction. The code/test author performed implementation checks only; independent validation and adoption are not claimed.
- `codex doctor` still reports the machine's default elevated registration incomplete, plus unrelated Defender-exclusion and missing-rollout warnings. Thirdus commands succeed through per-process MXC selection; system-wide elevated setup was not attempted.
- The Windows MXC preference is supported and worked on this host, but Codex currently reports the `prefer_mxc` feature as under development. Revalidate after SDK upgrades.

**Disposition:** The local runtime-provisioning defect is recovered for Thirdus SDK executions through documented MXC selection. The requested native ChatGPT Work verification remains open. The PR remains unmerged pending that limitation and independent review.
