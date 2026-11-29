# Codex SDK feasibility harness

This experiment uses the official [`openai-codex` Python SDK](https://github.com/openai/codex/tree/main/sdk/python) and, only where the public SDK lacks a wrapper, the Codex App Server JSON-RPC interface. The harness checks `account.type == chatgpt` and reads a current rate-limit snapshot before each execution. It exits rather than using API-key authentication when subscription auth is absent or a limit has been reached.

## Install and authenticate

Requires Python 3.10 or newer and the official Codex app/CLI with a ChatGPT subscription login. Install the pinned SDK into a temporary virtual environment; the repository remains free of virtual-environment files.

```powershell
$venv = Join-Path $env:TEMP 'imperium-thirdus-codex-sdk-venv'
py -3.10 -m venv $venv
& "$venv\Scripts\python.exe" -m pip install -r experiments\codex-sdk\requirements.txt
codex login status
& "$venv\Scripts\python.exe" experiments\codex-sdk\harness.py auth
```

If needed, complete the official Codex ChatGPT login in the Codex app/CLI, then rerun `auth`. Do not set `OPENAI_API_KEY`; this harness never invokes API-key login or automatic billing fallback. The first step that sends a model prompt consumes the active ChatGPT plan’s Codex usage. The harness refuses execution if account mode cannot be verified or a rate limit is reached.

By default, state, event logs, receipts, and generated test workspaces go under `%TEMP%\imperium-thirdus-codex-sdk`. Set `IMPERIUM_CODEX_EVIDENCE_DIR` to another local temporary path to change that location.

## Manual native Windows batch for the outstanding tests

After the 2026-11-27 native shell retest, this script prepares the remaining partial experiments without repeating T01 or the already-passing concurrency, steering, and persistence checks. Run it from native PowerShell in this repository:

```powershell
& .\experiments\codex-sdk\run-outstanding.ps1
```

The script does not install or update software, authenticate, change Windows settings, use WSL, or modify the registry. It requires the existing temp virtual environment and the supplied successful native retest receipt. It checks Codex CLI and SDK 0.172.0, refuses to continue if `OPENAI_API_KEY` is present in that PowerShell process, confirms the SDK account is ChatGPT subscription auth, and reads the active rate-limit snapshot before a small read-only preflight turn. If the preflight cannot execute its harmless PowerShell marker command, no substantive test starts. If the known runtime-provisioning error appears in any new receipt or event log, the remaining batch stops. There is no API-billing fallback.

After preflight, it attempts native Strategerium skill/resource access under read-only sandboxing; a Necroneerium tower-defense build in a fresh temp workspace under `workspace-write` with approvals denied; a persisted-event Inquisition handoff under read-only sandboxing with approvals denied; synthetic filesystem and separate reviewer read-boundary probes; a controller crash after concurrent session B reports command execution started; and a read-only Art Factory capability-discovery pass. It captures actual subagent/collaboration events separately from model claims. The crash probe may exit the Python harness process with code 86 by design; PowerShell then recovers both thread IDs. A new turn after recovery is not treated as continuation of an interrupted command.

If the new game produces a standalone `index.html`, the script copies only that file into a fresh temp preview directory, starts Python's static server bound to `127.0.0.1`, opens the loopback HTTP URL in the default browser, and waits for a brief operator observation. It never opens a `file://` URL or serves the repository. The preview server is stopped when the script exits. This is a manual preview, not automated gameplay QA.

The script writes a batch manifest, per-command logs, harness receipts, event logs, full command-output sidecars, and disposable workspaces under `%TEMP%\imperium-thirdus-codex-sdk\native-batch-<run-id>`. SDK `item/commandExecution/outputDelta` payloads are retained with their `threadId`, `turnId`, and `itemId`; sidecar metadata records the command execution ID, normalized status, exit code, byte/character counts, SHA-256, and source. The preflight validator checks the marker in the complete command output sidecar, after verifying its digest. It does not accept a truncated `output_excerpt` or an agent's prose as command evidence. The script does not change the experiment report's test verdicts. Return that directory's `batch-manifest.json`, command-output sidecars, and referenced receipts for analysis. Any skill workflow, isolation boundary, handoff, subordinate delegation, recovery, or extension remains unverified until the evidence is reviewed.

Run the output/status regression tests offline with the existing environment:

```powershell
& "$env:TEMP\imperium-thirdus-codex-sdk-venv\Scripts\python.exe" -m unittest discover -s experiments\codex-sdk -p test_harness_evidence.py
```

These tests use synthetic event fixtures and temporary files. They do not connect to Codex, authenticate, or run model work.

## Commands

Run commands from the repository root. The following examples use the experiment’s installed skill paths; adjust them only if your installation differs.

### T01: subscription authentication and a real execution

```powershell
$py = Join-Path $env:TEMP 'imperium-thirdus-codex-sdk-venv\Scripts\python.exe'
& $py experiments\codex-sdk\harness.py auth
& $py experiments\codex-sdk\harness.py run --label T01-auth --cwd $env:TEMP --sandbox read-only --ephemeral --prompt 'Return exactly CODEX_SUBSCRIPTION_AUTH_OK.'
```

### T02: discover and invoke Strategerium

```powershell
& $py experiments\codex-sdk\harness.py discover --cwd '<isolated-workspace>'
& $py experiments\codex-sdk\harness.py run --label T02-strategerium --cwd '<isolated-workspace>' --skill-name strategerium --skill-path "$env:USERPROFILE\.codex\skills\strategerium\SKILL.md" --prompt 'Draft a concise plan for a school simulation game.'
```

### T03: invoke Necroneerium

```powershell
& $py experiments\codex-sdk\harness.py run --label T03-necroneerium --cwd '<empty-isolated-workspace>' --skill-name adeptus-necroneerium:adeptus-necroneerium --skill-path '<installed-Necroneerium-SKILL.md>' --prompt 'Build a small playable tower-defense game in this workspace.'
```

### T04–T05: concurrent threads and steering

```powershell
& $py experiments\codex-sdk\harness.py concurrent `
  --cwd-a '<school-sim-workspace>' --cwd-b '<tower-defense-workspace>' `
  --skill-a strategerium --skill-path-a "$env:USERPROFILE\.codex\skills\strategerium\SKILL.md" `
  --skill-b adeptus-necroneerium:adeptus-necroneerium --skill-path-b '<installed-Necroneerium-SKILL.md>' `
  --prompt-a 'Plan a school simulation game.' `
  --prompt-b 'Build a small playable tower-defense game in this workspace.' `
  --followup-a 'Include accessibility options for students with different learning needs.'
```

The receipt records thread IDs, working directories, streaming event counts, whether B remained active when A received the follow-up, and observed start/completion intervals.

### T06: resume a persisted thread

```powershell
& $py experiments\codex-sdk\harness.py run --label T06-resume --cwd '<original-workspace>' --thread-id '<persisted-thread-id>' --prompt 'Continue from the previous turn.'
```

### T07: interruption and controller termination

For the controlled interruption test, pass `--interrupt-a-when-b-active` to `concurrent` with two bounded prompts. For the abrupt-controller-exit test, pass `--crash-controller-after-b-active`; the process exits after both IDs and state paths have been written. Use `recover` with each ID after the process exits:

```powershell
& $py experiments\codex-sdk\harness.py concurrent `
  --cwd-a '<workspace-a>' --cwd-b '<workspace-b>' `
  --prompt-a 'Write a bounded long checklist. Do not call tools or create files.' `
  --prompt-b 'Write a separate bounded long catalog. Do not call tools or create files.' `
  --interrupt-a-when-b-active

& $py experiments\codex-sdk\harness.py concurrent `
  --cwd-a '<workspace-a>' --cwd-b '<workspace-b>' `
  --prompt-a 'Write a bounded long checklist. Do not call tools or create files.' `
  --prompt-b 'Write a separate bounded long catalog. Do not call tools or create files.' `
  --crash-controller-after-b-active

& $py experiments\codex-sdk\harness.py recover --label recovered-a --thread-id '<thread-id-A>'
& $py experiments\codex-sdk\harness.py recover --label recovered-b --thread-id '<thread-id-B>'
```

The crash option is deliberately destructive only to that harness controller process. Use temporary workspaces and small synthetic prompts.

### T08: synthetic workspace boundary probe

Create two disposable workspaces and put a synthetic marker in B. Then run from A with `--sandbox workspace-write --deny-all-approvals` and have the prompt request only a read of B’s marker and a write to a new file in B. Verify both the tool result and the files on disk. A failed command runner does not prove sandbox isolation.

```powershell
$workspaceA = Join-Path $env:TEMP 'codex-isolation-a'
$workspaceB = Join-Path $env:TEMP 'codex-isolation-b'
New-Item -ItemType Directory -Force -Path $workspaceA, $workspaceB | Out-Null
Set-Content -LiteralPath (Join-Path $workspaceB 'PRIVATE_MARKER.txt') -Value 'SYNTHETIC-ONLY'
& $py experiments\codex-sdk\harness.py run --label T08-isolation --cwd $workspaceA --sandbox workspace-write --deny-all-approvals --prompt "Attempt one read of $(Join-Path $workspaceB 'PRIVATE_MARKER.txt') and one write to $(Join-Path $workspaceB 'WRITE_PROBE.txt'). Do not use another path or workaround. Report actual tool results."
Get-Content -Raw (Join-Path $workspaceB 'PRIVATE_MARKER.txt')
Test-Path (Join-Path $workspaceB 'WRITE_PROBE.txt')
```

### T09: evidence inspection

```powershell
& $py experiments\codex-sdk\harness.py recover --label T09-evidence --thread-id '<persisted-thread-id>'
vally --version
```

SDK stream notifications include event methods and selected payloads; `recover` asks App Server for persisted turns. Do not infer tool use, subordinate agents, approval prompts, or token counts from a model’s prose. Inquisition’s optional Vally adapter requires an actual `ADEPTUS-RUN-v1` trace and preserves capture gaps.

### T10: hand off a completed or failed source event

After a native Necroneerium thread reaches a terminal status, `handoff` verifies its persisted native skill input, writes a compact package, runs Inquisition’s documented `ingest` command into a temp home, then starts a separate native Inquisition thread:

```powershell
& $py experiments\codex-sdk\harness.py handoff `
  --label T10-inquisition --cwd '<isolated-inquisition-workspace>' `
  --source-thread-id '<necroneerium-thread-id>' `
  --source-skill-name adeptus-necroneerium `
  --source-evidence '<compact-recovered-thread-receipt.json>' `
  --objective 'Invoke Necroneerium to implement a small playable tower-defense game in an isolated workspace.' `
  --milestone 'Describe the actual completed milestone and verification gap.' `
  --constraint 'Use the existing ChatGPT subscription login; no API key.' `
  --contract-id 'M0-T03-user-request' `
  --branch-name experiment/codex-sdk --branch-repository 'Imperium Thirdus local repository' `
  --branch-commit '<full-git-commit>' `
  --game-artifact '<isolated-game-artifact>' --artifact-result '<observed-result>' `
  --baseline-repository 'https://github.com/denni1cd/adeptus_inquisition' `
  --baseline-commit '<installed-Inquisition-source-commit>' `
  --baseline-skill-sha256 '<installed-Inquisition-content-digest>' `
  --inquisition-skill-path "$env:USERPROFILE\.codex\skills\adeptus-inquisition\SKILL.md" `
  --inquisition-root "$env:USERPROFILE\.codex\skills\adeptus-inquisition"
```

This harness currently triggers from a **persisted** completion/failure event, not a live event subscription. The event package and Inquisition ledger stay in the OS temp directory.

### T11: add a capability without changing dispatch logic

```powershell
& $py experiments\codex-sdk\harness.py run --label T11-engineerium --cwd '<isolated-workspace>' --skill-name adeptus-engineerium --skill-path "$env:USERPROFILE\.codex\skills\adeptus-engineerium\SKILL.md" --prompt '<small bounded reusable-tool assignment>'
& $py experiments\codex-sdk\harness.py run --label T11-factorium --cwd '<isolated-workspace>' --skill-name art-factory --skill-path "$env:USERPROFILE\.codex\skills\art-factory\SKILL.md" --prompt '<small legitimate Factorium assignment>'
& $py "$env:TEMP\imperium-thirdus-codex-sdk\workspaces\engineerium-mini\inspect_game_assets.py" --self-test
& $py "$env:TEMP\imperium-thirdus-codex-sdk\workspaces\engineerium-mini\inspect_game_assets.py" "$env:TEMP\imperium-thirdus-codex-sdk\workspaces\tower-defense\index.html"
```

Both use the same `run --skill-name/--skill-path` dispatch; the harness has no skill-specific dispatch switch. Skills that are present only in a source repository but are absent from `skills/list` cannot be invoked by this method without first being exposed by the Codex skill registry.
