"""Small domain contracts shared by persistence, runtime, and dispatch."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any

REVIEW_EVIDENCE_BUNDLE_KIND = "review_evidence_bundle"


class ObjectiveStatus(str, Enum):
    ACTIVE = "active"
    NEEDS_DECISION = "needs_decision"
    COMPLETED = "completed"
    FAILED = "failed"
    INTERRUPTED = "interrupted"


class ExecutionStatus(str, Enum):
    QUEUED = "queued"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    INTERRUPTED = "interrupted"
    RECOVERABLE = "recoverable"


@dataclass(frozen=True, slots=True)
class Capability:
    id: str
    path: str
    description: str
    scope: str | None = None
    plugin_id: str | None = None
    enabled: bool = True


@dataclass(frozen=True, slots=True)
class Objective:
    id: str
    original_request: str
    requirements: tuple[str, ...]
    workspace: str
    status: ObjectiveStatus
    created_at: str
    updated_at: str
    investigate_on_completion: bool = False
    investigation_authorized: bool = False
    investigation_authorization_id: str | None = None
    result: str | None = None
    acceptance_required: bool = False
    acceptance_status: str = "not_required"
    decisions: tuple[dict[str, Any], ...] = ()
    execution_ids: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class Execution:
    id: str
    objective_id: str
    thread_id: str | None
    turn_id: str | None
    capability_id: str | None
    workspace: str
    status: ExecutionStatus
    started_at: str | None = None
    completed_at: str | None = None
    result: str | None = None
    error: str | None = None
    parent_execution_id: str | None = None
    kind: str = "objective"
    controller_session_id: str | None = None


@dataclass(frozen=True, slots=True)
class ExecutionEvent:
    id: int
    execution_id: str
    thread_id: str | None
    turn_id: str | None
    sequence: int
    method: str
    source: str
    observed_at: str
    payload: dict[str, Any]
    payload_sha256: str


@dataclass(frozen=True, slots=True)
class DispatchRule:
    event_type: str
    capability_id: str
    trigger: str
    enabled: bool = True
    metadata: dict[str, Any] = field(default_factory=dict)
