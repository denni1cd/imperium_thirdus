# Architecture

Thirdus is a deterministic controller around the native Codex SDK. Its conventional skill describes when and how to use it; the Python CLI invokes the existing controller and SQLite store.

```mermaid
flowchart LR
    S[Imperium Thirdus SKILL.md] -->|local CLI commands| C[Thirdus controller]
    C <--> D[(SQLite state and evidence)]
    C --> R[Capability registry]
    R -->|native discovery| X[Codex App Server]
    C -->|separate persistent thread| X
    X --> A[Selected installed Codex skill]
    C -->|policy route + fresh assignment| I[Adeptus Inquisition]
    I -->|inspect Thirdus evidence bundle| D
```

## Boundaries

- **Skill:** gives Codex operating rules and invokes the local CLI. It is installed under the user's ordinary `.codex/skills` directory.
- **CLI:** provides explicit commands for status, discovery, objective lifecycle, evidence, dispatch, and retention. It has no plugin or MCP transport.
- **Controller:** commissions durable objectives, creates independent Codex threads, captures events, routes live controls through the owning controller session, recovers persisted turns, and dispatches eligible terminal events.
- **Capability registry:** queries the native runtime for capabilities available in the assigned workspace. Engine behavior is selected from discovered metadata and policy data rather than a hardcoded founding-skill branch.
- **Codex runtime:** uses the official Python SDK for turns and a narrow App Server bridge for operations not exposed by the SDK, including complete paginated history, child-thread enumeration, and recovery.
- **SQLite store:** persists objectives, explicit investigation authorization decisions, execution relationships and controller ownership, event payloads with hashes, artifacts, durable message/interrupt requests, and idempotent dispatch claims.
- **Event route data:** `src/imperium_thirdus/event_routes.json` maps eligible terminal events to Inquisition. The controller claims dispatches transactionally; replaying the same source event cannot create a second review.

## Context and evidence

An investigation gets a new Codex thread and a fresh plain-language assignment containing its assignment type, source event and execution IDs, explicit Thirdus authorization decision, and the path to the Thirdus evidence bundle. The controller does not pass a commissioner transcript or a preferred verdict. The bundle contains the source objective, execution, captured events, coverage, and actual artifact references. Inquisition v1.0.0 is instruction-led and has no required event package, event ledger, or installation manifest. Inquisition is asked to inspect evidence directly; summaries do not replace records.

The evidence envelope is bounded by what the SDK and App Server expose. Thirdus captures all notifications yielded by the SDK stream and uses App Server history pagination and child enumeration during recovery. It records explicit coverage and warnings. It cannot claim evidence the runtime did not expose, nor guarantee that a reviewer successfully read the package when its own tools fail.

The original objective and its acceptance requirements remain authoritative in SQLite. A selected skill receives a separate explicit assignment event as its complete task brief, without the caller's orchestration instructions or objective-wide requirements. The skill keeps its normal methodology and internal delegation; Thirdus remains responsible for commissioning, monitoring, retrieval and objective-level acceptance checks.

## Lifecycle and safety

Each objective may have multiple executions. An execution stores its native thread, current turn, and owning controller session. The Python SDK starts a stdio App Server that is owned by that client process; a different SDK process cannot steer the live turn handle by thread ID. Separate message and interrupt CLI invocations therefore write a targeted SQLite request for the execution's owning process, which validates the exact thread/turn IDs before delivery. Pending requests are failed and claimed-but-unacknowledged requests are marked ambiguous when the owner exits; neither is automatically replayed. On normal controller startup, Thirdus reconciles complete saved thread and turn history before deciding whether execution is completed, failed, interrupted or recoverable; it does not resubmit an uncertain original prompt. Terminal receipts and current turn pointers use the latest App Server turn ID. A transport close without a confirmed terminal receipt remains recoverable.

The `status` command is deliberately local and read-only: it opens an existing SQLite database in `mode=ro` without schema initialization, starting a Codex SDK, querying authentication, reconciling executions, or replaying pending dispatches. The skill passes the standard per-user local application data path explicitly so host sandbox `LOCALAPPDATA` redirection cannot select an empty per-run database. This avoids nested SDK startup and prevents a status check from triggering an eligible Inquisition execution. Execution commands independently verify ChatGPT subscription authentication and live rate limits before work begins.

`completed` is a runtime-turn status, not an acceptance judgment. Objective status follows execution lifecycle. The model result and any independent review are separate evidence and must be considered when evaluating requirements.

Inquisition routes require an eligible event, the objective's event-investigation opt-in, an explicit `authorize-investigation` decision, and a successful idempotent dispatch claim. Automatic assignments permit reading, inspection, safe reproduction, focused checks, and recording findings; they do not authorize source changes or adoption. Thirdus owns operational evaluation and adoption. Cleanup protects active work, pending or ambiguous dispatches, outstanding decisions, and managed artifacts that fail workspace or hash checks.

## Authentication

The runtime requires existing ChatGPT subscription authentication and rejects truthy `OPENAI_API_KEY` or `CODEX_API_KEY` values. It does not create a key, buy credits, or fall back to API billing.

## Known limits

- The CLI uses the native Codex subscription runtime. A local skill can invoke it only where the project environment and authenticated desktop runtime are available.
- A completed Codex turn can contain a blocked result. Consumers must inspect the actual result and evidence.
- No active turn is guaranteed to survive forced termination of the local CLI process. On a later normal controller operation, persisted runtime history is reconciled before any continuation; uncertain original prompts are never replayed.
