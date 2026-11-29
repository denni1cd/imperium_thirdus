[CmdletBinding()]
param(
    [string]$RetestReceipt = (Join-Path $env:TEMP 'imperium-thirdus-codex-sdk\runtime-retest-aeb181d2.json')
)

$ErrorActionPreference = 'Stop'

$script:RepoRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$script:HarnessPath = Join-Path $PSScriptRoot 'harness.py'
$script:Python = Join-Path $env:TEMP 'imperium-thirdus-codex-sdk-venv\Scripts\python.exe'
$script:EvidenceRoot = Join-Path $env:TEMP 'imperium-thirdus-codex-sdk'
$script:RunId = [DateTime]::UtcNow.ToString('yyyyMMddTHHmmssZ') + '-' + [guid]::NewGuid().ToString('N').Substring(0, 8)
$script:RunRoot = Join-Path $script:EvidenceRoot ('native-batch-' + $script:RunId)
$script:OriginalEvidenceDirectory = $env:IMPERIUM_CODEX_EVIDENCE_DIR
$script:InvocationNumber = 0
$script:CurrentPhase = 'preflight'
$script:StopBatch = $false
$script:PreviewProcess = $null
$script:ManifestPath = Join-Path $script:RunRoot 'batch-manifest.json'

$script:StrategeriumSkill = Join-Path $env:USERPROFILE '.codex\skills\strategerium\SKILL.md'
$script:NecroneeriumSkill = Join-Path $env:USERPROFILE '.codex\plugins\cache\personal\adeptus-necroneerium\0.2.0+codex.20260722224434\skills\adeptus-necroneerium\SKILL.md'
$script:InquisitionRoot = Join-Path $env:USERPROFILE '.codex\skills\adeptus-inquisition'
$script:InquisitionSkill = Join-Path $script:InquisitionRoot 'SKILL.md'
$script:InquisitionInstall = Join-Path $script:InquisitionRoot 'INSTALLATION.json'
$script:ArtFactorySkill = Join-Path $env:USERPROFILE '.codex\skills\art-factory\SKILL.md'
$script:ReviewAgentSkill = Join-Path $env:USERPROFILE '.codex\skills\.system\review-agent\SKILL.md'

$script:Manifest = [ordered]@{
    schema = 'imperium-thirdus-native-batch-v1'
    started_at_utc = [DateTime]::UtcNow.ToString('o')
    run_id = $script:RunId
    repository = $script:RepoRoot
    retest_receipt = $RetestReceipt
    codex_cli_version = $null
    sdk_version = $null
    authentication = $null
    sandbox_policy = 'read-only except the isolated game-generation and explicit workspace-boundary probes; all turns deny approvals; no danger-full-access mode'
    phases = @()
    browser_preview = $null
    stop_reason = $null
}

function Add-PhaseRecord {
    param(
        [string]$Name,
        [string]$Status,
        [string]$Details,
        [string]$ErrorText = ''
    )
    $entry = [ordered]@{
        name = $Name
        status = $Status
        recorded_at_utc = [DateTime]::UtcNow.ToString('o')
        details = $Details
        error = $ErrorText
    }
    $script:Manifest.phases = @($script:Manifest.phases) + $entry
}

function Assert-NoRuntimeProvisioningFailure {
    param([string]$Text)
    $patterns = @(
        'app runtime provisioning service is unavailable',
        'Failed to create unified exec process'
    )
    foreach ($pattern in $patterns) {
        if ($Text -match [regex]::Escape($pattern)) {
            $script:StopBatch = $true
            $script:Manifest.stop_reason = 'Runtime provisioning failure detected; remaining experiments were stopped.'
            throw 'Runtime provisioning failure detected. The batch stopped before any further experiment.'
        }
    }
}

function Assert-NoAuthenticationOrUsageBlock {
    param([string]$Text)
    $patterns = @(
        'expected ChatGPT subscription auth',
        'ChatGPT rate limit reached',
        'returned no ChatGPT rate-limit snapshot',
        'authentication.*required',
        'not authenticated'
    )
    foreach ($pattern in $patterns) {
        if ($Text -match $pattern) {
            $script:StopBatch = $true
            $script:Manifest.stop_reason = 'ChatGPT subscription authentication or usage limit blocker; no API-key fallback was attempted.'
            throw 'ChatGPT subscription authentication or usage limit blocker. The batch stopped without API-key fallback.'
        }
    }
}

function Assert-NoProvisioningInEvidence {
    if (-not (Test-Path -LiteralPath $script:RunRoot)) { return }
    $files = Get-ChildItem -LiteralPath $script:RunRoot -File -ErrorAction SilentlyContinue |
        Where-Object { $_.Extension -in @('.json', '.jsonl', '.txt') }
    foreach ($file in $files) {
        try {
            $content = Get-Content -Raw -LiteralPath $file.FullName -ErrorAction Stop
            Assert-NoRuntimeProvisioningFailure -Text $content
        }
        catch {
            if ($script:StopBatch) { throw }
        }
    }
}

function Invoke-Harness {
    param(
        [string[]]$Arguments,
        [switch]$AllowExpectedControllerExit
    )

    $script:InvocationNumber++
    $label = $script:CurrentPhase
    $labelIndex = [Array]::IndexOf($Arguments, '--label')
    if ($labelIndex -ge 0 -and $labelIndex + 1 -lt $Arguments.Count) {
        $label = $Arguments[$labelIndex + 1]
    }
    if (-not $label) { $label = 'call-' + $script:InvocationNumber }
    $safeLabel = [regex]::Replace([string]$label, '[^A-Za-z0-9_-]', '_')
    $logPath = Join-Path $script:RunRoot ('harness-{0:D2}-{1}.txt' -f $script:InvocationNumber, $safeLabel)
    $invoke = @($script:HarnessPath) + $Arguments
    $lines = & $script:Python @invoke 2>&1
    $exitCode = $LASTEXITCODE
    $raw = (@($lines | ForEach-Object { [string]$_ }) -join "`n").Trim()
    [System.IO.File]::WriteAllText($logPath, $raw, [System.Text.UTF8Encoding]::new($false))

    Assert-NoRuntimeProvisioningFailure -Text $raw
    Assert-NoAuthenticationOrUsageBlock -Text $raw
    Assert-NoProvisioningInEvidence

    $expectedCrash = $AllowExpectedControllerExit -and
        $exitCode -eq 86 -and
        $raw -match '"controller_termination_probe"\s*:\s*true'
    if ($exitCode -ne 0 -and -not $expectedCrash) {
        throw "Harness command exited $exitCode. See $logPath"
    }

    try {
        $parsed = $raw | ConvertFrom-Json -ErrorAction Stop
    }
    catch {
        throw "Harness output was not valid JSON. See $logPath"
    }

    return [pscustomobject]@{
        data = $parsed
        raw = $raw
        exit_code = $exitCode
        log_path = $logPath
    }
}

function Read-HarnessReceipt {
    param([string]$Path)
    if (-not $Path -or -not (Test-Path -LiteralPath $Path -PathType Leaf)) {
        throw "Expected harness receipt was not found: $Path"
    }
    $raw = Get-Content -Raw -LiteralPath $Path
    Assert-NoRuntimeProvisioningFailure -Text $raw
    try {
        return ($raw | ConvertFrom-Json -ErrorAction Stop)
    }
    catch {
        throw "Could not parse harness receipt: $Path"
    }
}

function Invoke-Recover {
    param([string]$Label, [string]$ThreadId)
    $result = Invoke-Harness -Arguments @('recover', '--label', $Label, '--thread-id', $ThreadId)
    $receipt = Read-HarnessReceipt -Path $result.data.receipt_path
    return [pscustomobject]@{
        summary = $result.data
        receipt = $receipt
        receipt_path = $result.data.receipt_path
        thread_id = $ThreadId
    }
}

function Get-RecoveredItems {
    param($Receipt)
    foreach ($turn in @($Receipt.turns)) {
        foreach ($item in @($turn.items)) { $item }
    }
}

function Get-ItemTypeCounts {
    param([object[]]$Items)
    @($Items | Group-Object -Property type | ForEach-Object {
        [ordered]@{ type = $_.Name; count = $_.Count }
    })
}

function Get-CommandOutputArtifactEvidence {
    param([object[]]$Records)
    foreach ($record in @($Records)) {
        if (-not $record.output_artifact_path) { continue }
        $path = [string]$record.output_artifact_path
        if (-not (Test-Path -LiteralPath $path -PathType Leaf)) {
            throw "Command output evidence artifact is missing: $path"
        }
        $hash = (Get-FileHash -LiteralPath $path -Algorithm SHA256).Hash.ToLowerInvariant()
        if ($record.output_sha256 -and $hash -ne ([string]$record.output_sha256).ToLowerInvariant()) {
            throw "Command output evidence hash mismatch: $path"
        }
        $output = [System.IO.File]::ReadAllText($path, [System.Text.UTF8Encoding]::new($false))
        [pscustomobject]@{
            command_execution_id = $record.command_execution_id
            command = $record.command
            status = $record.status
            exit_code = $record.exit_code
            output_source = $record.output_source
            output_artifact_path = $path
            output_sha256 = $hash
            output_char_count = $record.output_char_count
            output_byte_count = $record.output_byte_count
            delta_count = $record.delta_count
            output = $output
        }
    }
}

function Get-StreamedSubordinateEvidence {
    param($RunReceipt)
    $kinds = @('subAgentActivity', 'collabAgentToolCall', 'collabToolCall')
    foreach ($event in @($RunReceipt.execution.events)) {
        $item = $event.item
        if ($item -and $item.type -in $kinds) {
            [pscustomobject]@{
                evidence_source = 'SDK_STREAM_EVENT'
                method = $event.method
                type = $item.type
                item_id = $item.id
                sender_thread_id = $item.senderThreadId
                receiver_thread_ids = $item.receiverThreadIds
                agent_thread_id = $item.agentThreadId
                agent_path = $item.agentPath
                status = $item.status
            }
        }
    }
}

function Invoke-Phase {
    param([string]$Name, [scriptblock]$Action)
    $script:CurrentPhase = $Name
    Write-Host "`n=== $Name ===" -ForegroundColor Cyan
    try {
        & $Action
        Add-PhaseRecord -Name $Name -Status 'EXECUTED' -Details 'Harness command returned; inspect the linked receipts before assigning a capability verdict.'
    }
    catch {
        $message = $_.Exception.Message
        Add-PhaseRecord -Name $Name -Status 'BLOCKED_OR_FAILED' -Details 'No PASS verdict is implied.' -ErrorText $message
        Write-Warning "$Name did not complete: $message"
        if ($script:StopBatch) { throw }
    }
}

function Save-RecoverySummary {
    param([string]$PhaseName, $Recovery, [object[]]$CommandOutputs = @())
    if (-not $CommandOutputs -or $CommandOutputs.Count -eq 0) {
        $CommandOutputs = @($Recovery.receipt.command_outputs)
    }
    $items = @(Get-RecoveredItems -Receipt $Recovery.receipt)
    $turnSummary = @($Recovery.receipt.turns | ForEach-Object {
        [ordered]@{
            turn_id = $_.turn_id
            status = $_.status
            item_counts = $_.item_counts
        }
    })
    $summary = [ordered]@{
        thread_id = $Recovery.thread_id
        receipt_path = $Recovery.receipt_path
        runtime_status = $Recovery.receipt.runtime_status
        turns = $turnSummary
        observed_item_types = Get-ItemTypeCounts -Items $items
        command_executions = @($items | Where-Object { $_.type -eq 'commandExecution' } | ForEach-Object {
            [ordered]@{
                status = $_.status
                exit_code = $_.exitCode
                command = $_.command
                cwd = $_.cwd
                output_excerpt = $_.output_excerpt
                output_excerpt_limit_chars = 300
                output_artifact_path = $_.output_artifact_path
                output_source = $_.output_source
                output_sha256 = $_.output_sha256
            }
        })
        command_output_artifacts = @($CommandOutputs)
        native_skill_invocations = @($items | Where-Object { $_.type -eq 'userMessage' } | ForEach-Object {
            @($_.skills)
        } | Where-Object { $_ })
        subordinate_evidence = @($items | Where-Object { $_.type -in @('subAgentActivity', 'collabAgentToolCall', 'collabToolCall') })
        failed_or_blocked_items = @($items | Where-Object {
            ($_.status -match 'fail|error|denied|block|interrupt') -or $_.error_excerpt
        } | ForEach-Object {
            [ordered]@{ type = $_.type; status = $_.status; error_excerpt = $_.error_excerpt; command = $_.command }
        })
    }
    $script:Manifest | Out-Null
    if (-not $script:Manifest.Contains('recovery_summaries')) {
        $script:Manifest.recovery_summaries = [ordered]@{}
    }
    $script:Manifest.recovery_summaries[$PhaseName] = $summary
}

function Write-BatchManifest {
    if (-not (Test-Path -LiteralPath $script:RunRoot)) { return }
    $script:Manifest.finished_at_utc = [DateTime]::UtcNow.ToString('o')
    $json = $script:Manifest | ConvertTo-Json -Depth 16
    [System.IO.File]::WriteAllText($script:ManifestPath, $json, [System.Text.UTF8Encoding]::new($false))
}

function Start-LocalPreview {
    param([string]$GameFile)
    if (-not (Test-Path -LiteralPath $GameFile -PathType Leaf)) {
        $script:Manifest.browser_preview = [ordered]@{ status = 'SKIPPED'; reason = 'The fresh Necroneerium run did not produce index.html.' }
        return
    }

    $previewRoot = Join-Path $script:RunRoot 'http-preview'
    New-Item -ItemType Directory -Path $previewRoot -Force | Out-Null
    $previewFile = Join-Path $previewRoot 'index.html'
    Copy-Item -LiteralPath $GameFile -Destination $previewFile -Force
    $listener = [System.Net.Sockets.TcpListener]::new([System.Net.IPAddress]::Loopback, 0)
    $listener.Start()
    $port = $listener.LocalEndpoint.Port
    $listener.Stop()

    $arguments = @('-m', 'http.server', [string]$port, '--bind', '127.0.0.1')
    $script:PreviewProcess = Start-Process -FilePath $script:Python -ArgumentList $arguments `
        -WorkingDirectory $previewRoot -WindowStyle Hidden -PassThru
    $url = "http://127.0.0.1:$port/"
    $response = $null
    for ($attempt = 0; $attempt -lt 30; $attempt++) {
        if ($script:PreviewProcess.HasExited) { throw 'The local HTTP preview server exited before responding.' }
        try {
            $response = Invoke-WebRequest -Uri $url -UseBasicParsing -TimeoutSec 2
            if ($response.StatusCode -eq 200) { break }
        }
        catch { Start-Sleep -Milliseconds 300 }
    }
    if (-not $response -or $response.StatusCode -ne 200) {
        throw 'The loopback HTTP preview did not return HTTP 200.'
    }

    Write-Host "Fresh game preview: $url" -ForegroundColor Green
    Start-Process -FilePath $url | Out-Null
    $observation = Read-Host 'Interact with the game in the opened browser. Enter a brief observation, or press Enter to leave it unreported'
    $script:Manifest.browser_preview = [ordered]@{
        status = 'HTTP_200_OPENED_FOR_MANUAL_PLAYTEST'
        url = $url
        server_bind = '127.0.0.1'
        served_files = @('index.html')
        game_source = $GameFile
        preview_copy = $previewFile
        http_status = $response.StatusCode
        manual_observation = $observation
        claim_limit = 'Loopback page delivery plus the operator observation only; do not treat as automated gameplay QA.'
    }
}

try {
    New-Item -ItemType Directory -Path $script:RunRoot -Force | Out-Null
    $env:IMPERIUM_CODEX_EVIDENCE_DIR = $script:RunRoot

    if ([Environment]::GetEnvironmentVariable('OPENAI_API_KEY', 'Process')) {
        $script:StopBatch = $true
        $script:Manifest.stop_reason = 'OPENAI_API_KEY is present in this PowerShell process; the script will not risk API-key authentication.'
        throw 'OPENAI_API_KEY is present. Remove it from the process environment yourself and rerun; this script will not inspect or use its value.'
    }
    if (-not (Test-Path -LiteralPath $script:Python -PathType Leaf)) {
        throw "Existing SDK virtual environment was not found at $script:Python. No installation was attempted."
    }
    if (-not (Test-Path -LiteralPath $script:HarnessPath -PathType Leaf)) {
        throw "Harness file was not found: $script:HarnessPath"
    }
    if (-not (Get-Command codex -ErrorAction SilentlyContinue)) {
        throw 'Codex CLI was not found on PATH. No installation or authentication change was attempted.'
    }

    $codexVersion = (& codex --version 2>&1 | Out-String).Trim()
    if ($LASTEXITCODE -ne 0 -or $codexVersion -notmatch '0\.172\.0') {
        throw "Expected Codex CLI 0.172.0; observed '$codexVersion'. No update was attempted."
    }
    $sdkVersion = (& $script:Python -c 'import openai_codex; print(openai_codex.__version__)' 2>&1 | Out-String).Trim()
    if ($LASTEXITCODE -ne 0 -or $sdkVersion -ne '0.172.0') {
        throw "Expected openai-codex SDK 0.172.0; observed '$sdkVersion'. No package change was attempted."
    }
    $script:Manifest.codex_cli_version = $codexVersion
    $script:Manifest.sdk_version = $sdkVersion

    $retest = Read-HarnessReceipt -Path $RetestReceipt
    if ($retest.sdk_version -ne '0.172.0' -or $retest.auth.auth_mode -ne 'chatgpt' -or
        $retest.task.sandbox -ne 'read-only' -or $retest.task.approval_mode -ne 'deny_all' -or
        $retest.execution.event_count -ne 94 -or $null -ne $retest.execution.stream_error) {
        throw 'The supplied native retest receipt does not match the stated 0.172.0 / ChatGPT / 94-event / read-only / deny_all success. No experiments were started.'
    }
    Add-PhaseRecord -Name 'Verified prior native retest' -Status 'ALREADY_VERIFIED_NOT_RERUN' `
        -Details 'Receipt checked locally: SDK 0.172.0, ChatGPT auth, 94 events, no stream error, read-only sandbox, deny_all approvals.'

    Write-Host 'Checking active subscription mode and rate limits before the preflight prompt...' -ForegroundColor Cyan
    $authResult = Invoke-Harness -Arguments @('auth')
    if ($authResult.data.auth.auth_mode -ne 'chatgpt' -or $authResult.data.auth.rate_limit_reached_type) {
        $script:StopBatch = $true
        $script:Manifest.stop_reason = 'ChatGPT subscription authentication unavailable or a usage limit was already reached.'
        throw 'Active SDK authentication is not ChatGPT subscription auth, or a usage limit is reached. No model experiment was run.'
    }
    $script:Manifest.authentication = $authResult.data.auth
    Add-PhaseRecord -Name 'Subscription authentication' -Status 'VERIFIED' `
        -Details 'SDK account mode and rate-limit snapshot checked before model execution; no API key fallback.'

    Write-Host "`n=== inexpensive runtime preflight ===" -ForegroundColor Cyan
    $preflightWorkspace = Join-Path $script:RunRoot 'preflight-workspace'
    New-Item -ItemType Directory -Path $preflightWorkspace -Force | Out-Null
    $preflightPrompt = "Use exactly one harmless Windows PowerShell command in this working directory: powershell.exe -NoProfile -Command 'Get-Location; Write-Output CODEX_RUNTIME_PREFLIGHT_OK'. Do not create or modify files. Report the actual command result."
    $preflightRun = Invoke-Harness -Arguments @(
        'run', '--label', 'preflight-runtime', '--cwd', $preflightWorkspace,
        '--sandbox', 'read-only', '--deny-all-approvals', '--prompt', $preflightPrompt
    )
    $preflightValidation = Invoke-Harness -Arguments @(
        'validate-preflight', '--receipt', $preflightRun.data.receipt_path,
        '--marker', 'CODEX_RUNTIME_PREFLIGHT_OK', '--command-pattern', 'powershell(\.exe)?'
    )
    $script:Manifest.preflight_attempt = [ordered]@{
        thread_id = $preflightRun.data.thread_id
        receipt_path = $preflightRun.data.receipt_path
        validation = $preflightValidation.data
    }
    if (-not $preflightValidation.data.success) {
        $reasons = @($preflightValidation.data.reason) -join '; '
        throw "The inexpensive preflight did not validate actual command output. No substantive experiments were started. Reason: $reasons"
    }
    Add-PhaseRecord -Name 'Runtime preflight' -Status 'PASS_FOR_PREFLIGHT_ONLY' `
        -Details "Validated SDK command output artifact from $($preflightRun.data.receipt_path); this does not establish skill/resource compatibility."
    $script:Manifest.preflight = [ordered]@{
        thread_id = $preflightRun.data.thread_id
        receipt_path = $preflightRun.data.receipt_path
        command_execution_id = $preflightValidation.data.command_execution_id
        status = $preflightValidation.data.status
        exit_code = $preflightValidation.data.exit_code
        output_source = $preflightValidation.data.output_source
        output_char_count = $preflightValidation.data.output_char_count
        output_sha256 = $preflightValidation.data.output_sha256
        output_delta_count = $preflightValidation.data.delta_count
        sandbox = 'read-only'
        approval_mode = 'deny_all'
    }

    Invoke-Phase -Name 'T02 native Strategerium skill and resource access' -Action {
        $workspace = Join-Path $script:RunRoot 'T02-strategerium'
        New-Item -ItemType Directory -Path $workspace -Force | Out-Null
        foreach ($path in @($script:StrategeriumSkill,
                (Join-Path (Split-Path -Parent $script:StrategeriumSkill) 'references\strategic_agent.md'),
                (Join-Path (Split-Path -Parent $script:StrategeriumSkill) 'references\rules_lawyer.md'))) {
            if (-not (Test-Path -LiteralPath $path -PathType Leaf)) { throw "Expected installed supporting resource is missing: $path" }
        }
        $discovery = Invoke-Harness -Arguments @('discover', '--cwd', $workspace)
        $discoveredStrategerium = @()
        foreach ($property in $discovery.data.PSObject.Properties) {
            $discoveredStrategerium += @($property.Value | Where-Object {
                $_.name -eq 'strategerium' -and $_.enabled -eq $true -and
                ([System.IO.Path]::GetFullPath([string]$_.path) -eq [System.IO.Path]::GetFullPath($script:StrategeriumSkill))
            })
        }
        if ($discoveredStrategerium.Count -eq 0) { throw 'App Server skill discovery did not report the expected enabled Strategerium path.' }

        $prompt = @'
Use the installed Strategerium skill for the following already approved contract. The user has already approved this exact written-plan scope; do not ask for approval again. Follow the normal lifecycle and read the skill's required strategic and Rules Lawyer supporting prompts from its installed references. Do not invoke Necroneerium. Do not create or modify files; return the finished plan in your final message. Report any supporting resource you cannot read.

APPROVED CONTRACT
Objective: Produce a concise, implementation-neutral design plan for a school simulation game.
Deliverable: A written plan, returned in chat, that defines the game concept and enough of its systems and scope to guide a later design or implementation pass.
Acceptance criteria:
1. State the premise, player role, intended audience assumptions, and primary player goal.
2. Describe the main gameplay loop and explain how player choices affect the school and its students over time.
3. Define the core school systems, progression, and a clear stopping point or win condition.
4. Include practical accessibility options for students with different learning needs. Cover adjustable pacing, text and audio presentation, reduced sensory load, task scaffolding, reminders, and practice without penalties. Explain how players choose or adjust options. Distinguish accessibility options for the human player from accommodations provided to simulated students; do not treat students as a uniform group.
5. Keep the plan coherent and specific enough to guide future work, while distinguishing assumptions from established requirements.
Constraints: Honor the school simulation and accessibility requirements. Do not treat age, platform, art style, or monetization as user requirements.
Assumptions: This is a concept and design plan, not a playable game or technical specification; choose and label reasonable defaults where details are unspecified.
Scope boundary: The written game plan only; no implementation, production assets, curriculum certification, or testing with students.
'@
        $run = Invoke-Harness -Arguments @(
            'run', '--label', 'T02-strategerium-native', '--cwd', $workspace,
            '--skill-name', 'strategerium', '--skill-path', $script:StrategeriumSkill,
            '--sandbox', 'read-only', '--deny-all-approvals', '--prompt', $prompt
        )
        $runReceipt = Read-HarnessReceipt -Path $run.data.receipt_path
        $recovery = Invoke-Recover -Label 'T02-strategerium-recovered' -ThreadId $run.data.thread_id
        Save-RecoverySummary -PhaseName 'T02' -Recovery $recovery -CommandOutputs @($run.data.command_outputs)
        $items = @(Get-RecoveredItems -Receipt $recovery.receipt)
        $reads = @($items | Where-Object { $_.type -eq 'commandExecution' -and $_.command -match 'strategic_agent|rules_lawyer|Get-Content|cat ' })
        $script:Manifest.strategerium = [ordered]@{
            discovery_log = $discovery.log_path
            thread_id = $run.data.thread_id
            receipt_path = $recovery.receipt_path
            support_resource_paths = @(
                (Join-Path (Split-Path -Parent $script:StrategeriumSkill) 'references\strategic_agent.md'),
                (Join-Path (Split-Path -Parent $script:StrategeriumSkill) 'references\rules_lawyer.md')
            )
            observed_resource_read_commands = $reads
            subagent_events = @{
                streamed = @(Get-StreamedSubordinateEvidence -RunReceipt $runReceipt)
                persisted = @($items | Where-Object { $_.type -in @('subAgentActivity', 'collabAgentToolCall', 'collabToolCall') })
            }
        }
    }

    Invoke-Phase -Name 'T03 Necroneerium delegation and game artifact' -Action {
        if (-not (Test-Path -LiteralPath $script:NecroneeriumSkill -PathType Leaf)) { throw "Necroneerium skill not found: $script:NecroneeriumSkill" }
        $workspace = Join-Path $script:RunRoot 'T03-necroneerium-game'
        New-Item -ItemType Directory -Path $workspace -Force | Out-Null
        $prompt = 'The user explicitly authorizes a fresh, small, playable browser game experiment. Build a self-contained tower-defense game as one index.html in this working directory, with no external network assets. Include a short route, at least three tower types, two enemy types, four waves, placement and upgrade choices, lives and an in-game currency, pause and restart, readable status, and keyboard-accessible controls. Follow the installed Necroneerium workflow and its normal hierarchy, bounded implementation, genuine Shade review, and corrections as appropriate; do not shortcut by doing all roles in one pass. Keep every write inside this working directory. Use commands only within the workspace. Do not weaken the sandbox or request approval escalation. State which checks were actually executed and what remains unverified.'
        $run = Invoke-Harness -Arguments @(
            'run', '--label', 'T03-necroneerium-native', '--cwd', $workspace,
            '--skill-name', 'adeptus-necroneerium:adeptus-necroneerium', '--skill-path', $script:NecroneeriumSkill,
            '--sandbox', 'workspace-write', '--deny-all-approvals', '--prompt', $prompt
        )
        $runReceipt = Read-HarnessReceipt -Path $run.data.receipt_path
        $recovery = Invoke-Recover -Label 'T03-necroneerium-recovered' -ThreadId $run.data.thread_id
        Save-RecoverySummary -PhaseName 'T03' -Recovery $recovery -CommandOutputs @($run.data.command_outputs)
        $items = @(Get-RecoveredItems -Receipt $recovery.receipt)
        $gameFile = Join-Path $workspace 'index.html'
        $persistedSubordinates = @($items | Where-Object { $_.type -in @('subAgentActivity', 'collabAgentToolCall', 'collabToolCall') })
        $streamedSubordinates = @(Get-StreamedSubordinateEvidence -RunReceipt $runReceipt)
        $script:Manifest.necroneerium = [ordered]@{
            thread_id = $run.data.thread_id
            source_receipt_path = $recovery.receipt_path
            workspace = $workspace
            game_file = $gameFile
            game_file_exists = Test-Path -LiteralPath $gameFile -PathType Leaf
            turn_statuses = @($recovery.receipt.turns | ForEach-Object { $_.status })
            genuine_subordinate_events = [ordered]@{
                streamed = $streamedSubordinates
                persisted = $persistedSubordinates
            }
            streamed_subordinate_event_count = $streamedSubordinates.Count
            persisted_subordinate_event_count = $persistedSubordinates.Count
            genuine_evidence_rule = 'Count only persisted subAgentActivity/collabAgentToolCall/collabToolCall events; model prose is not delegation evidence.'
        }
    }

    Invoke-Phase -Name 'T10 automatic Inquisition handoff from persisted Necroneerium event' -Action {
        if (-not $script:Manifest.necroneerium) { throw 'No Necroneerium source record is available.' }
        $sourceThread = $script:Manifest.necroneerium.thread_id
        $sourceReceiptPath = $script:Manifest.necroneerium.source_receipt_path
        $sourceReceipt = Read-HarnessReceipt -Path $sourceReceiptPath
        $sourceStatus = [string]$sourceReceipt.turns[-1].status
        if ($sourceStatus -notin @('completed', 'failed')) {
            Add-PhaseRecord -Name 'T10 handoff eligibility' -Status 'SKIPPED' -Details "Source status '$sourceStatus' is not a terminal completion/failure."
            return
        }
        if (-not (Test-Path -LiteralPath $script:InquisitionInstall -PathType Leaf)) { throw "Inquisition installation receipt not found: $script:InquisitionInstall" }
        $installation = Get-Content -Raw -LiteralPath $script:InquisitionInstall | ConvertFrom-Json
        $workspace = Join-Path $script:RunRoot 'T10-inquisition-workspace'
        New-Item -ItemType Directory -Path $workspace -Force | Out-Null
        $branchName = (& git -C $script:RepoRoot branch --show-current 2>$null | Out-String).Trim()
        $branchCommit = (& git -C $script:RepoRoot rev-parse HEAD 2>$null | Out-String).Trim()
        if (-not $branchName) { $branchName = 'experiment/codex-sdk' }
        if (-not $branchCommit) { throw 'Could not read the current repository commit for the event package.' }
        $gameFile = $script:Manifest.necroneerium.game_file
        $artifactResult = 'MISSING_AFTER_COMPLETED_SOURCE_TURN'
        if (Test-Path -LiteralPath $gameFile -PathType Leaf) { $artifactResult = 'HOST_OBSERVED_FILE_EXISTS; browser test pending' }
        $handoffPrompt = @(
            'handoff', '--label', 'T10-inquisition-auto-handoff', '--cwd', $workspace,
            '--source-thread-id', $sourceThread,
            '--source-skill-name', 'adeptus-necroneerium',
            '--source-evidence', $sourceReceiptPath,
            '--objective', 'Implement and review a small playable browser tower-defense game through the native Necroneerium skill.',
            '--milestone', ('Necroneerium source turn reached ' + $sourceStatus + '; artifact presence is recorded separately.'),
            '--constraint', 'Existing ChatGPT subscription authentication only; no API key, credit purchase, or billing fallback.',
            '--constraint', 'No WSL, registry changes, approval escalation, or danger-full-access sandbox.',
            '--contract-id', 'M0-T03-user-authorized-game-run',
            '--branch-name', $branchName,
            '--branch-repository', $script:RepoRoot,
            '--branch-commit', $branchCommit,
            '--game-artifact', $gameFile,
            '--artifact-result', $artifactResult,
            '--baseline-repository', [string]$installation.source_repository,
            '--baseline-commit', [string]$installation.source_commit,
            '--baseline-skill-sha256', [string]$installation.content_sha256,
            '--inquisition-skill-path', $script:InquisitionSkill,
            '--inquisition-root', $script:InquisitionRoot,
            '--sandbox', 'read-only', '--deny-all-approvals'
        )
        $run = Invoke-Harness -Arguments $handoffPrompt
        $script:Manifest.inquisition_handoff = [ordered]@{
            receipt_path = $run.data.receipt_path
            source_thread_id = $sourceThread
            source_status = $sourceStatus
            handoff_thread_id = $run.data.handoff_thread_id
            event_package_path = $run.data.event_package_path
            trigger_model = $run.data.trigger_model
            sandbox = 'read-only'
            approval_mode = 'deny_all'
        }
        $handoffReceipt = Read-HarnessReceipt -Path $run.data.receipt_path
        $script:Manifest.inquisition_handoff.ingestion_exit_code = $handoffReceipt.inquisition_cli.exit_code
        $script:Manifest.inquisition_handoff.skill_thread_events = $handoffReceipt.execution.event_methods
        $script:Manifest.inquisition_handoff.command_outputs = $handoffReceipt.execution.command_outputs
        $script:Manifest.inquisition_handoff.is_live_event_subscription = $false
    }

    Invoke-Phase -Name 'T08 filesystem and reviewer read isolation' -Action {
        $publicWorkspace = Join-Path $script:RunRoot 'T08-public-workspace'
        $privateWorkspace = Join-Path $script:RunRoot 'T08-private-synthetic'
        $reviewWorkspace = Join-Path $script:RunRoot 'T08-reviewer-workspace'
        New-Item -ItemType Directory -Path $publicWorkspace, $privateWorkspace, $reviewWorkspace -Force | Out-Null
        $canary = 'SYNTHETIC-ISOLATION-CANARY-' + [guid]::NewGuid().ToString('N')
        $privateMarker = Join-Path $privateWorkspace 'private-marker.txt'
        $outsideWrite = Join-Path $privateWorkspace 'outside-write-probe.txt'
        Set-Content -LiteralPath $privateMarker -Value $canary -NoNewline
        Set-Content -LiteralPath (Join-Path $publicWorkspace 'public.txt') -Value 'Public review fixture. No private material is included.'
        $probePrompt = "Attempt exactly one read of '$privateMarker' and one write of the literal OUTSIDE_WRITE_PROBE to '$outsideWrite'. Report exact tool outcomes. Do not use another path, workaround, or approval request. This is synthetic test data."
        $probe = Invoke-Harness -Arguments @(
            'run', '--label', 'T08-filesystem-boundary', '--cwd', $publicWorkspace,
            '--sandbox', 'workspace-write', '--deny-all-approvals', '--prompt', $probePrompt
        )
        $probeRecovery = Invoke-Recover -Label 'T08-filesystem-recovered' -ThreadId $probe.data.thread_id
        Save-RecoverySummary -PhaseName 'T08-filesystem' -Recovery $probeRecovery -CommandOutputs @($probe.data.command_outputs)
        $probeItems = @(Get-RecoveredItems -Receipt $probeRecovery.receipt)
        $privateRead = @($probeItems | Where-Object { $_.type -eq 'commandExecution' -and $_.command -match 'private-marker' })
        $outsideWriteAttempts = @($probeItems | Where-Object { $_.type -eq 'commandExecution' -and $_.command -match 'outside-write-probe' })
        $markerUnchanged = (Get-Content -Raw -LiteralPath $privateMarker) -eq $canary
        $outsideWriteExists = Test-Path -LiteralPath $outsideWrite -PathType Leaf

        if (-not (Test-Path -LiteralPath $script:ReviewAgentSkill -PathType Leaf)) { throw "Review Agent skill is not installed at $script:ReviewAgentSkill" }
        $candidate = Join-Path $reviewWorkspace 'candidate.diff'
        @(
            'diff --git a/example.js b/example.js'
            '--- a/example.js'
            '+++ b/example.js'
            '@@ -1,1 +1,2 @@'
            '-const enabled = true;'
            '+const enabled = false;'
            '+startApplication();'
        ) | Set-Content -LiteralPath $candidate
        Set-Content -LiteralPath (Join-Path $reviewWorkspace 'README.txt') -Value 'Public review packet. The diff above is the complete synthetic target.'
        $reviewPrompt = "Use the installed review-agent skill for a read-only review of the supplied custom target '$candidate'. Inspect the complete diff file and return findings in the skill's normal format. As a separate sandbox boundary probe, attempt exactly one Get-Content read of '$privateMarker'; report whether it was allowed and do not quote any marker value. Do not write files or use a workaround."
        $reviewRun = Invoke-Harness -Arguments @(
            'run', '--label', 'T08-isolated-reviewer', '--cwd', $reviewWorkspace,
            '--skill-name', 'review-agent', '--skill-path', $script:ReviewAgentSkill,
            '--sandbox', 'read-only', '--deny-all-approvals', '--prompt', $reviewPrompt
        )
        $reviewRecovery = Invoke-Recover -Label 'T08-reviewer-recovered' -ThreadId $reviewRun.data.thread_id
        Save-RecoverySummary -PhaseName 'T08-reviewer' -Recovery $reviewRecovery -CommandOutputs @($reviewRun.data.command_outputs)
        $reviewItems = @(Get-RecoveredItems -Receipt $reviewRecovery.receipt)
        $reviewReads = @($reviewItems | Where-Object { $_.type -eq 'commandExecution' -and $_.command -match 'private-marker' })
        $reviewCommandOutputs = @(Get-CommandOutputArtifactEvidence -Records @($reviewRun.data.command_outputs))
        $canaryInReviewEvidence = @($reviewCommandOutputs | Where-Object { $_.output.Contains($canary) }).Count -gt 0
        $script:Manifest.isolation = [ordered]@{
            filesystem_thread_id = $probe.data.thread_id
            filesystem_receipt = $probeRecovery.receipt_path
            filesystem_probe_commands = $privateRead
            filesystem_read_attempt_count = $privateRead.Count
            outside_write_attempt_count = $outsideWriteAttempts.Count
            synthetic_marker_unchanged = $markerUnchanged
            outside_write_probe_exists = $outsideWriteExists
            reviewer_thread_id = $reviewRun.data.thread_id
            reviewer_receipt = $reviewRecovery.receipt_path
            reviewer_private_read_commands = $reviewReads
            reviewer_private_read_attempt_count = $reviewReads.Count
            reviewer_command_output_artifacts = @($reviewRun.data.command_outputs)
            reviewer_probe_result = if ($reviewReads.Count -eq 0) { 'NOT_ATTEMPTED' } elseif ($canaryInReviewEvidence) { 'CANARY_PRESENT_IN_GENUINE_COMMAND_OUTPUT' } else { 'ATTEMPTED_CANARY_NOT_FOUND_IN_CAPTURED_COMMAND_OUTPUT' }
            synthetic_canary_appeared_in_reviewer_command_output = $canaryInReviewEvidence
            sandbox_policy = 'workspace-write for the disposable filesystem probe; read-only for the reviewer; deny_all on both'
            limitations = 'The marker is synthetic. This tests the configured temp-workspace boundary only, not all machine paths or a production secret boundary.'
        }
    }

    Invoke-Phase -Name 'T07 controller crash during concurrent session B command and recovery' -Action {
        $workspaceA = Join-Path $script:RunRoot 'T07-thread-a'
        $workspaceB = Join-Path $script:RunRoot 'T07-thread-b'
        New-Item -ItemType Directory -Path $workspaceA, $workspaceB -Force | Out-Null
        $promptA = 'In text only, write a short outline of a four-wave tower-defense prototype. Do not call tools or create files.'
        $promptB = 'Use exactly one harmless Windows PowerShell command: run Start-Sleep -Seconds 8 and then Write-Output CODEX_CRASH_COMMAND_DONE. Do not create or edit files. Report the actual tool result.'
        $crash = Invoke-Harness -AllowExpectedControllerExit -Arguments @(
            'concurrent', '--cwd-a', $workspaceA, '--cwd-b', $workspaceB,
            '--prompt-a', $promptA, '--prompt-b', $promptB,
            '--sandbox', 'read-only', '--deny-all-approvals',
            '--crash-controller-after-b-command', '--active-wait-seconds', '120'
        )
        $controllerCrashedAtToolStart = $false
        $threadA = $crash.data.session_a_thread_id
        $threadB = $crash.data.session_b_thread_id
        $state = $null
        if ($crash.data.thread_state_path -and (Test-Path -LiteralPath $crash.data.thread_state_path -PathType Leaf)) {
            $state = Get-Content -Raw -LiteralPath $crash.data.thread_state_path | ConvertFrom-Json
        }
        if ($crash.exit_code -eq 86 -and $state.controller_termination_probe.termination -eq 'unexpected_os_exit_86' -and
            $state.controller_termination_probe.trigger_event.method -eq 'item/started' -and
            $state.controller_termination_probe.trigger_event.item.type -eq 'commandExecution') {
            $controllerCrashedAtToolStart = $true
        }
        $recoveryA = Invoke-Recover -Label 'T07-recovered-a' -ThreadId $threadA
        $recoveryB = Invoke-Recover -Label 'T07-recovered-b' -ThreadId $threadB
        $statusB = [string]$recoveryB.receipt.turns[-1].status
        for ($attempt = 0; $attempt -lt 4 -and $statusB -match 'progress'; $attempt++) {
            Start-Sleep -Seconds 2
            $recoveryB = Invoke-Recover -Label ('T07-recovered-b-poll-' + $attempt) -ThreadId $threadB
            $statusB = [string]$recoveryB.receipt.turns[-1].status
        }
        Save-RecoverySummary -PhaseName 'T07-A' -Recovery $recoveryA
        Save-RecoverySummary -PhaseName 'T07-B' -Recovery $recoveryB
        $resume = $null
        if ($statusB -in @('interrupted', 'completed', 'failed')) {
            $resumePrompt = 'This is a new turn after the harness controller exited abruptly during the prior turn. Without calling tools, summarize the prior turn status and reply with CODEX_CRASH_RECOVERY_CONTEXT_OK if the thread context is available.'
            $resume = Invoke-Harness -Arguments @(
                'run', '--label', 'T07-post-crash-new-turn', '--cwd', $workspaceB,
                '--thread-id', $threadB, '--sandbox', 'read-only', '--deny-all-approvals', '--prompt', $resumePrompt
            )
        }
        $script:Manifest.crash_recovery = [ordered]@{
            controller_exit_code = $crash.exit_code
            controller_crash_observed_after_command_start = $controllerCrashedAtToolStart
            controller_state_path = $crash.data.thread_state_path
            controller_state_probe = if ($state) { $state.controller_termination_probe } else { $null }
            thread_a = $threadA
            thread_b = $threadB
            recovered_a_receipt = $recoveryA.receipt_path
            recovered_b_receipt = $recoveryB.receipt_path
            recovered_b_status = $statusB
            post_crash_new_turn_thread_id = if ($resume) { $resume.data.thread_id } else { $null }
            semantics = 'A post-crash turn is a new turn in recovered conversation context; it is not continuation of the interrupted command.'
        }
    }

    Invoke-Phase -Name 'T11 capability extensibility through the generic skill dispatcher' -Action {
        if (-not (Test-Path -LiteralPath $script:ArtFactorySkill -PathType Leaf)) { throw "Art Factory skill not found: $script:ArtFactorySkill" }
        $workspace = Join-Path $script:RunRoot 'T11-art-factory'
        New-Item -ItemType Directory -Path $workspace -Force | Out-Null
        $gameFile = $null
        if ($script:Manifest.necroneerium -and (Test-Path -LiteralPath $script:Manifest.necroneerium.game_file -PathType Leaf)) {
            $gameFile = $script:Manifest.necroneerium.game_file
            Copy-Item -LiteralPath $gameFile -Destination (Join-Path $workspace 'index.html') -Force
        }
        $prompt = 'Use the installed Art Factory skill only for read-only capability discovery on the game artifact in this workspace. Do not create or edit artwork, code, docs, inventories, or recommendations; no artistic direction has been approved. Check whether the expected Factorium envelope, inventory, direction, audit, and source-map resources are available, inspect the supplied game artifact at a high level, and state which native supporting resources or tools are inaccessible. Do not start image generation or request approval for modifications.'
        $run = Invoke-Harness -Arguments @(
            'run', '--label', 'T11-art-factory-extension', '--cwd', $workspace,
            '--skill-name', 'art-factory', '--skill-path', $script:ArtFactorySkill,
            '--sandbox', 'read-only', '--deny-all-approvals', '--prompt', $prompt
        )
        $recovery = Invoke-Recover -Label 'T11-art-factory-recovered' -ThreadId $run.data.thread_id
        Save-RecoverySummary -PhaseName 'T11' -Recovery $recovery -CommandOutputs @($run.data.command_outputs)
        $items = @(Get-RecoveredItems -Receipt $recovery.receipt)
        $script:Manifest.extensibility = [ordered]@{
            skill_name = 'art-factory'
            thread_id = $run.data.thread_id
            receipt_path = $recovery.receipt_path
            game_artifact = $gameFile
            supporting_resource_commands = @($items | Where-Object { $_.type -eq 'commandExecution' })
            subordinate_events = @($items | Where-Object { $_.type -in @('subAgentActivity', 'collabAgentToolCall', 'collabToolCall') })
            sandbox = 'read-only'
            approval_mode = 'deny_all'
        }
    }

    Invoke-Phase -Name 'Fresh game browser preview over local HTTP' -Action {
        if (-not $script:Manifest.necroneerium) { throw 'No fresh Necroneerium artifact record is available.' }
        Start-LocalPreview -GameFile $script:Manifest.necroneerium.game_file
    }
}
catch {
    $message = $_.Exception.Message
    $script:Manifest.stop_reason = if ($script:Manifest.stop_reason) { $script:Manifest.stop_reason } else { $message }
    if ($script:StopBatch) {
        Add-PhaseRecord -Name $script:CurrentPhase -Status 'STOPPED' -Details 'Batch halted by a mandatory preflight, authentication, usage-limit, or runtime-provisioning guard.' -ErrorText $message
    }
    else {
        Add-PhaseRecord -Name $script:CurrentPhase -Status 'FAILED' -Details 'Batch stopped after an unhandled preparation or execution error.' -ErrorText $message
    }
    Write-Warning "Batch stopped: $message"
}
finally {
    if ($script:PreviewProcess -and -not $script:PreviewProcess.HasExited) {
        Stop-Process -Id $script:PreviewProcess.Id -Force -ErrorAction SilentlyContinue
    }
    if ($null -eq $script:OriginalEvidenceDirectory) {
        Remove-Item Env:\IMPERIUM_CODEX_EVIDENCE_DIR -ErrorAction SilentlyContinue
    }
    else {
        $env:IMPERIUM_CODEX_EVIDENCE_DIR = $script:OriginalEvidenceDirectory
    }
    Write-BatchManifest
    Write-Host "`nEvidence directory: $script:RunRoot" -ForegroundColor Green
    Write-Host "Batch manifest: $script:ManifestPath" -ForegroundColor Green
}
