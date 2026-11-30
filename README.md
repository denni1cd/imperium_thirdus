# Imperium Thirdus

Imperium Thirdus is a standalone orchestration skill for ChatGPT Work. This branch removes the custom controller and uses the host's native reasoning, execution, delegation, tools, and conversation or project context.

## Responsibilities

- **ChatGPT Work** provides intelligence, execution, delegation, tools, and native runtime capabilities.
- **Imperium Thirdus** interprets the Emperor's objective, selects useful Adeptus capabilities, coordinates dependencies and handoffs, governs improvements, and preserves useful knowledge in existing project records.
- **The Adeptus** provide specialized methodologies and capabilities. Thirdus complements their work and does not replace or micromanage their internal methods.

Thirdus uses no SDK, controller, database, execution engine, audit framework, external dependency, or custom runtime. It does not impose a universal sequence or require all Adeptus to participate. See [the Manifesto](MANIFESTO.md) for the governing principles.

## Use

In ChatGPT Work, invoke the skill as `@imperium-thirdus`. It can also be selected when Work determines the objective matches its description. In Codex, use `$imperium-thirdus`.

The skill source is [`skills/imperium-thirdus/SKILL.md`](skills/imperium-thirdus/SKILL.md). To install its local filesystem copy in this environment:

```powershell
$skillDirectory = Join-Path $env:USERPROFILE '.codex\skills\imperium-thirdus'
New-Item -ItemType Directory -Force $skillDirectory | Out-Null
Copy-Item .\skills\imperium-thirdus\SKILL.md (Join-Path $skillDirectory 'SKILL.md') -Force
```

ChatGPT workspace-managed skill distribution is separate from local filesystem installation. Use the ChatGPT Skills interface if the skill must be uploaded or shared through a workspace. Local installation does not grant workspace access or sharing. See [Build skills](https://learn.chatgpt.com/docs/build-skills) and [Skill controls](https://learn.chatgpt.com/docs/enterprise/skills).

## Capability boundaries observed during authoring

The local filesystem exposes Strategerium, Engineerium, and Inquisition skill instructions. Necroneerium's discovered skill description is strictly on-demand; its full local backup is retained outside this repository. Factorium's skill instructions were not found in the local skill directory. Thirdus uses a capability only when Work actually exposes it and its invocation conditions are met; it does not invent the missing methodologies. The current Strategerium skill also requires an independent contract review and the Emperor's explicit approval before execution.

## History

The prior controller, Phase I comparison artifacts, and Phase II work and evidence remain in their separate preserved branches or worktrees. This branch is the skill-only candidate based on Phase I commit `f84ff38e1bbf19701cfa9177624346662e024b82`; it does not modify `main`.
