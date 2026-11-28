# Architecture

Thirdus is a deterministic controller around the native Codex SDK. It stores state and dispatch policy; the selected installed skill retains its own reasoning workflow.

```mermaid
flowchart LR
    W[ChatGPT Desktop Work] -->|local plugin / stdio MCP| M[MCP server]
    M --> C[Thirdus controller]
    C <--> S[(SQLite state and evidence)]
    C --> R[Capability registry]
    R -->|native discovery| X[Codex App Server]
    C -->|separate persistent thread| X
    X --> A[Installed Codex skill]
    C -->|policy route + fresh assignment| I[Adeptus Inquisition]
    I -->|inspect evidence package| S
```

## Boundaries

- **Work plugin:** exposes the local MCP tools and onboarding instructions. A Work conversation is not the record of objective state.
- **MCP server:** maps tool calls to one controller instance and one local SQLite database.
- **Controller:** commissions durable objectives, creates independent Codex threads, captures events, targets interactions by execution ID, recovers persisted turns, and dispatches eligible terminal events.
- **Capability registry:** queries the native runtime for the capabilities available in the assigned workspace. Engine behavior is selected from discovered metadata and policy data rather than a hardcoded founding-skill branch.
- **Codex runtime:** uses the official Python SDK for turns and a narrow App Server bridge for operations not exposed by the SDK, including complete paginated history, child-thread enumeration, and recovery.
- **SQLite store:** persists objectives, frozen contract state, execution relationships, event payloads with hashes, decisions, artifacts, and idempotent dispatch claims.
- **Event route data:** `src/imperium_thirdus/event_routes.json` maps eligible terminal events to Inquisition. The controller claims dispatches transactionally; replaying the same source event cannot create a second review.

## Context and evidence

An investigation gets a new Codex thread and a fresh assignment containing its trigger and event-package path. The controller does not pass a commissioner transcript or a preferred verdict. The package contains the approved objective contract, source branch and commit, installed Inquisition baseline, actual artifact references, and the complete captured source evidence bundle. Inquisition is asked to inspect evidence directly; summaries do not replace records.

The evidence envelope is bounded by what the SDK and App Server expose. Thirdus captures all notifications yielded by the SDK stream and uses App Server history pagination and child enumeration during recovery. It records explicit coverage and warnings. It cannot claim evidence the runtime did not expose, nor guarantee that a reviewer successfully read the package when its own tools fail.

## Lifecycle and safety

Each objective may have multiple executions. An execution stores its native thread and turn identifiers. A controller shutdown detaches local stream observation without sending a Codex interrupt. On startup, Thirdus reconciles saved thread and turn state before deciding whether execution is active, completed, failed, interrupted, or recoverable; it does not resubmit an uncertain original prompt.

`completed` is a runtime-turn status, not an acceptance judgment. Objective status follows execution lifecycle. The model result and any independent review are separate evidence and must be considered when evaluating requirements.

Inquisition routes require an eligible event, an objective-level review setting, an explicitly approved contract, and a successful idempotent dispatch claim. Cleanup protects active work, pending or ambiguous dispatches, outstanding decisions, and managed artifacts that fail workspace or hash checks.

## Authentication

The runtime requires existing ChatGPT subscription authentication and rejects truthy `OPENAI_API_KEY` or `CODEX_API_KEY` values. It does not create a key, buy credits, or fall back to API billing. Current authentication and limit readings are captured in live evidence by run; they should not be generalized beyond that timestamp.

## Known limits

- The local plugin package and stdio MCP server are implemented, but Work UI installation and a Work-originated invocation have not been demonstrated.
- The M1 live skill runs were started through the native SDK. Workspace and Node tools failed before execution with `app runtime provisioning service is unavailable; refusing helper fallback`, so the skills could not inspect or change project files.
- A completed Codex turn can contain a blocked result. Consumers must inspect the actual result and evidence.
- The plugin MCP configuration contains this checkout's absolute paths and must be updated for another machine or location.
- No active turn was shown surviving closure of the originating Work conversation; persistence/recovery was demonstrated for a completed turn, and active-turn non-replay behavior is covered offline.
