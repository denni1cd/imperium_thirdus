"""Deterministic objective lifecycle around independent Codex execution threads."""

from __future__ import annotations

import asyncio
from dataclasses import asdict
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import uuid
from typing import Any, Callable

from .capabilities import CapabilityRegistry
from .codex_runtime import CodexRuntime, RuntimeThread, RuntimeTurn, normalize_status
from .context import build_investigation_assignment
from .domain import (
    Capability,
    Execution,
    ExecutionEvent,
    ExecutionStatus,
    Objective,
    ObjectiveStatus,
)
from .event_dispatch import EventDispatcher
from .store import StateStore


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _safe_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)


class ThirdusController:
    """Owns durable state and active SDK work; chat conversation IDs are never stored."""

    def __init__(
        self,
        store: StateStore,
        runtime: CodexRuntime,
        registry: CapabilityRegistry,
        *,
        event_rules: list[dict[str, Any]] | None = None,
    ) -> None:
        self.store = store
        self.runtime = runtime
        self.registry = registry
        self.event_rules = event_rules or []
        self._tasks: dict[str, asyncio.Task[Any]] = {}
        self._control_task: asyncio.Task[Any] | None = None
        self._control_stopping = False
        self._session_id = f"session-{uuid.uuid4().hex}"
        self._session_registered = False
        self._started = False
        self.dispatcher = EventDispatcher(
            store,
            registry,
            self,
            self.event_rules,
            assignment_builders={"inquisition_assignment": build_investigation_assignment},
        )
        self.auth: dict[str, Any] | None = None

    async def start(self) -> dict[str, Any]:
        if self._started and self.auth is not None:
            return self.auth
        self.auth = await self.runtime.start()
        try:
            may_reconcile = self.store.register_controller_session(self._session_id, os.getpid())
            self._session_registered = True
            self._started = True
            self._control_stopping = False
            self._control_task = asyncio.create_task(
                self._serve_control_requests(), name=f"thirdus-control:{self._session_id}"
            )
            if may_reconcile:
                await self.recover()
                await self.replay_pending_dispatches()
        except BaseException:
            if self._control_task is not None:
                self._control_task.cancel()
                try:
                    await self._control_task
                except asyncio.CancelledError:
                    pass
                self._control_task = None
            if self._session_registered:
                self.store.unregister_controller_session(self._session_id)
                self._session_registered = False
            await self.runtime.close()
            raise
        return self.auth

    async def stop(self) -> None:
        """Observe every locally dispatched task to completion before closing the runtime."""
        try:
            await self.wait_for_local_tasks()
        finally:
            self._control_stopping = True
            try:
                if self._control_task is not None:
                    await asyncio.shield(self._control_task)
            finally:
                self._control_task = None
                try:
                    await self.runtime.close()
                finally:
                    if self._session_registered:
                        self.store.unregister_controller_session(self._session_id)
                        self._session_registered = False
                    self._started = False

    async def wait_for_local_tasks(self) -> None:
        """Wait for local work and any child work those tasks dispatch."""
        while self._tasks:
            pending = tuple(self._tasks.values())
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            # Include work spawned by completed tasks before declaring the queue drained.
            await asyncio.sleep(0)

    async def _serve_control_requests(self) -> None:
        """Deliver separate-CLI controls through the process that owns the SDK handles."""
        while True:
            requests = self.store.claim_control_requests(self._session_id)
            for request in requests:
                execution_id = request["execution_id"]
                try:
                    execution = self.store.get_execution(execution_id)
                    if (
                        execution.controller_session_id != self._session_id
                        or execution.status != ExecutionStatus.RUNNING
                        or execution.thread_id != request["thread_id"]
                        or execution.turn_id != request["turn_id"]
                    ):
                        self.store.complete_control_request(
                            request["request_id"], "failed",
                            error="The execution's owner, status, thread, or turn changed before delivery.",
                        )
                        continue
                    payload = request["payload"]
                    if request["action"] == "message":
                        result = await self.message(
                            execution_id, str(payload.get("text", "")),
                            decision=bool(payload.get("decision", False)),
                        )
                    else:
                        result = await self.interrupt(execution_id)
                    self.store.complete_control_request(
                        request["request_id"], "delivered", result=result
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    error = f"{type(exc).__name__}: {exc}"
                    try:
                        self._record_controller_event(execution_id, "execution.control_request_ambiguous", {
                            "request_id": request["request_id"],
                            "action": request["action"],
                            "thread_id": request["thread_id"],
                            "turn_id": request["turn_id"],
                            "error": error,
                        })
                        self.store.complete_control_request(
                            request["request_id"], "ambiguous", error=error
                        )
                    except Exception:
                        # A claimed request is intentionally left non-replayable if even its
                        # outcome receipt cannot be committed. Session cleanup marks it ambiguous.
                        pass
            if self._control_stopping and not requests:
                return
            await asyncio.sleep(0.05)

    async def commission(
        self,
        original_request: str,
        requirements: list[str],
        workspace: Path,
        capability_id: str | None = None,
        strategy: str | None = None,
        *,
        delegate_assignment: str | None = None,
        investigate_on_completion: bool = False,
    ) -> dict[str, Any]:
        if not self.auth:
            raise RuntimeError("Controller has not authenticated through the existing ChatGPT subscription")
        if not original_request.strip():
            raise ValueError("An objective cannot be empty")
        root = Path(workspace).expanduser().resolve(strict=True)
        if not root.is_dir():
            raise NotADirectoryError(root)
        capability = await self.registry.select(root, capability_id) if capability_id else None
        if capability and not (delegate_assignment and delegate_assignment.strip()):
            raise ValueError("A separate delegate assignment is required when a capability is selected")
        if capability and strategy and strategy.strip():
            raise ValueError(
                "Do not pass controller strategy with a selected capability; include only worker instructions in delegate_assignment"
            )
        objective, execution = self.store.create_objective_with_execution(
            original_request.strip(),
            [item.strip() for item in requirements if item.strip()],
            str(root),
            capability.id if capability else None,
            investigate_on_completion=investigate_on_completion,
        )
        prompt = self._objective_prompt(objective, strategy, capability, delegate_assignment)
        assignment_record = (
            delegate_assignment.strip() if capability and delegate_assignment else prompt
        )
        self._record_controller_event(execution.id, "execution.assignment_prepared", {
            "assignment": assignment_record,
            "assignment_sha256": hashlib.sha256(assignment_record.encode("utf-8")).hexdigest(),
            "controller_prompt_sha256": hashlib.sha256(prompt.encode("utf-8")).hexdigest(),
            "capability_id": capability.id if capability else None,
            "scope": "selected_capability_assignment" if capability else "direct_objective_prompt",
            "objective_request_sha256": hashlib.sha256(objective.original_request.encode("utf-8")).hexdigest(),
        })
        self._spawn(execution.id, self._execute(execution.id, prompt, capability))
        return {
            "objective_id": objective.id,
            "execution_id": execution.id,
            "status": execution.status.value,
            "workspace": str(root),
            "capability_id": capability.id if capability else None,
            "investigation_authorized": False,
        }

    @staticmethod
    def _objective_prompt(
        objective: Objective,
        strategy: str | None,
        capability: Capability | None = None,
        delegate_assignment: str | None = None,
    ) -> str:
        if capability is not None:
            if not (delegate_assignment and delegate_assignment.strip()):
                raise ValueError("A separate delegate assignment is required when a capability is selected")
            return (
                "Follow the selected capability's installed skill and normal methodology, including its "
                "own appropriate independent review or internal delegation. Thirdus owns objective "
                "commissioning, orchestration, monitoring, evidence retrieval, and objective-level "
                "acceptance checks; do not perform those controller duties or invoke the Thirdus CLI.\n\n"
                f"Assigned workspace: {objective.workspace}\n\n"
                "Capability assignment:\n"
                f"{delegate_assignment.strip()}\n\n"
                "Do not modify installed Adeptus skill files. Report actual outcomes and limitations."
            )
        requirements = "\n".join(f"- {item}" for item in objective.requirements) or "- No separate acceptance criteria supplied."
        prompt = (
            "Original objective from the Emperor:\n"
            f"{objective.original_request}\n\n"
            "Applicable requirements:\n"
            f"{requirements}\n\n"
            f"Assigned workspace: {objective.workspace}\n"
            "Respect the assigned workspace and the selected capability's existing workflow. "
            "Do not modify installed Adeptus skill files. Report actual outcomes and limitations."
        )
        if strategy and strategy.strip():
            prompt += "\n\nExecution strategy supplied for this objective:\n" + strategy.strip()
        return prompt

    def _spawn(self, execution_id: str, coroutine: Any) -> None:
        task = asyncio.create_task(coroutine, name=f"thirdus:{execution_id}")
        self._tasks[execution_id] = task

        def done(completed: asyncio.Task[Any]) -> None:
            self._tasks.pop(execution_id, None)
            if not completed.cancelled():
                try:
                    completed.exception()
                except Exception:
                    pass

        task.add_done_callback(done)

    async def _execute(
        self,
        execution_id: str,
        prompt: str,
        capability: Capability | None,
        *,
        dispatch_key: str | None = None,
    ) -> None:
        execution = self.store.get_execution(execution_id)
        try:
            thread = await self.runtime.create_thread(Path(execution.workspace))
            self.store.set_execution_runtime(
                execution.id, thread.id, None,
                controller_session_id=self._session_id if self._session_registered else None,
            )
            self._record_controller_event(execution.id, "execution.thread_started", {
                "thread_id": thread.id,
                "capability_id": capability.id if capability else None,
                "workspace": execution.workspace,
            })
            turn = await self.runtime.begin_turn(thread, prompt, capability)
            self.store.set_execution_turn(execution.id, turn.turn_id)
            self._record_controller_event(execution.id, "execution.turn_started", {
                "thread_id": turn.thread_id,
                "turn_id": turn.turn_id,
                "capability_id": capability.id if capability else None,
            })
            await self._consume_turn(execution.id, turn, dispatch_key=dispatch_key)
        except asyncio.CancelledError:
            self.store.set_execution_status(
                execution.id, ExecutionStatus.RECOVERABLE,
                error="Controller task was cancelled before a terminal runtime receipt was recorded.",
            )
            raise
        except Exception as exc:
            self._record_controller_event(execution.id, "execution.controller_error", {
                "error_type": type(exc).__name__, "message": str(exc),
            })
            current = self.store.get_execution(execution.id)
            status = ExecutionStatus.RECOVERABLE if current.thread_id else ExecutionStatus.FAILED
            error = f"{type(exc).__name__}: {exc}"
            terminal = None
            if status == ExecutionStatus.FAILED:
                failed = self.store.get_execution(execution.id)
                terminal = self._record_execution_status_with_event(
                    execution.id, status, {
                        "execution_id": execution.id,
                        "thread_id": failed.thread_id,
                        "turn_id": failed.turn_id,
                        "status": status.value,
                        "error": error,
                    },
                    error=error,
                    dispatch_key=dispatch_key,
                    dispatch_status="blocked" if dispatch_key else None,
                    event_key=f"terminal:{execution.id}:{failed.turn_id or 'no-turn'}",
                    replace_result=True,
                )
            else:
                recoverable = self.store.get_execution(execution.id)
                self._record_execution_status_with_event(
                    execution.id, status, {
                        "execution_id": execution.id,
                        "thread_id": recoverable.thread_id,
                        "turn_id": recoverable.turn_id,
                        "status": status.value,
                        "error": error,
                    },
                    error=error,
                    dispatch_key=dispatch_key,
                    dispatch_status="blocked" if dispatch_key else None,
                    event_key=f"recoverable:{execution.id}:{recoverable.turn_id or 'no-turn'}",
                    method="execution.recoverable",
                    replace_result=True,
                )
            self._refresh_objective_status(execution.objective_id)
            if not dispatch_key and status == ExecutionStatus.FAILED:
                assert terminal is not None
                await self.dispatcher.dispatch(terminal, "execution.failed", execution.id)
                self._refresh_objective_status(execution.objective_id)

    async def _consume_turn(
        self, execution_id: str, turn: RuntimeTurn, *, dispatch_key: str | None = None
    ) -> None:
        final_status: str | None = None
        errors: list[str] = []
        messages: list[str] = []
        try:
            async for event in self.runtime.stream(turn):
                stored = self.store.append_event({"execution_id": execution_id, **event})
                self._capture_artifacts(execution_id, event)
                status = self._turn_status(event)
                if status:
                    final_status = status
                if event["method"] in {"error", "turn/error", "codex/event/error"}:
                    errors.append(_safe_json(event["payload"]))
                message = self._agent_message(event)
                if message:
                    messages.append(message)
        except Exception as exc:
            errors.append(f"{type(exc).__name__}: {exc}")
            self._record_controller_event(execution_id, "execution.stream_error", {
                "error_type": type(exc).__name__, "message": str(exc),
                "thread_id": turn.thread_id, "turn_id": turn.turn_id,
            })

        status = self._execution_status(final_status, errors)
        result = messages[-1] if messages else None
        error = "\n".join(errors) if errors else None
        method = (
            "execution.recoverable"
            if status == ExecutionStatus.RECOVERABLE
            else "execution.terminal"
        )
        receipt = self._record_execution_status_with_event(
            execution_id, status, {
                "execution_id": execution_id,
                "thread_id": turn.thread_id,
                "turn_id": turn.turn_id,
                "status": status.value,
                "result_source": "sdk_agent_message" if result else None,
                "error": error,
            },
            result=result,
            error=error,
            dispatch_key=dispatch_key,
            dispatch_status=(
                "completed" if status == ExecutionStatus.COMPLETED else status.value
            ) if dispatch_key else None,
            event_key=f"terminal:{execution_id}:{turn.turn_id or 'no-turn'}",
            method=method,
            replace_result=True,
        )
        current = self.store.get_execution(execution_id)
        if not dispatch_key and status in {ExecutionStatus.COMPLETED, ExecutionStatus.FAILED}:
            event_type = "execution.completed" if status == ExecutionStatus.COMPLETED else "execution.failed"
            await self.dispatcher.dispatch(receipt, event_type, execution_id)
        self._refresh_objective_status(current.objective_id)

    @staticmethod
    def _turn_status(event: dict[str, Any]) -> str | None:
        payload = event.get("payload", {})
        turn = payload.get("turn", {}) if isinstance(payload, dict) else {}
        status = turn.get("status") if isinstance(turn, dict) else None
        status = status or payload.get("status")
        return normalize_status(status)

    @staticmethod
    def _execution_status(status: str | None, errors: list[str]) -> ExecutionStatus:
        if status in {"completed", "succeeded", "success"}:
            return ExecutionStatus.COMPLETED
        if status in {"failed", "errored", "error"}:
            return ExecutionStatus.FAILED
        if status in {"interrupted", "cancelled", "canceled"}:
            return ExecutionStatus.INTERRUPTED
        return ExecutionStatus.RECOVERABLE

    @staticmethod
    def _agent_message(event: dict[str, Any]) -> str | None:
        payload = event.get("payload", {})
        item = payload.get("item", {}) if isinstance(payload, dict) else {}
        if isinstance(item, dict) and item.get("type") == "agentMessage" and isinstance(item.get("text"), str):
            return item["text"]
        return None

    def _capture_artifacts(self, execution_id: str, event: dict[str, Any]) -> None:
        payload = event.get("payload", {})
        item = payload.get("item", {}) if isinstance(payload, dict) else {}
        if not isinstance(item, dict) or item.get("type") != "fileChange":
            return
        execution = self.store.get_execution(execution_id)
        workspace = Path(execution.workspace).resolve()
        known = {(row["path"], row["sha256"]) for row in self.store.list_artifacts(execution_id)}
        for change in item.get("changes", []):
            raw_path = change.get("path") if isinstance(change, dict) else None
            if not raw_path:
                continue
            candidate = Path(str(raw_path))
            if not candidate.is_absolute():
                candidate = workspace / candidate
            resolved = candidate.resolve()
            try:
                resolved.relative_to(workspace)
            except ValueError:
                # Preserve the path as evidence but never inspect outside the assigned workspace.
                path_text = str(candidate)
                sha = None
            else:
                path_text = str(resolved)
                sha = hashlib.sha256(resolved.read_bytes()).hexdigest() if resolved.is_file() else None
            kind = str(change.get("kind", "file_change"))
            if (path_text, sha) not in known:
                self.store.add_artifact(execution_id, path_text, kind, "sdk_file_change", sha)

    def _record_controller_event(
        self, execution_id: str, method: str, payload: dict[str, Any], *, event_key: str | None = None
    ) -> ExecutionEvent:
        execution = self.store.get_execution(execution_id)
        return self.store.append_event(
            self._controller_event_record(execution, method, payload, event_key=event_key)
        )

    @staticmethod
    def _controller_event_record(
        execution: Execution,
        method: str,
        payload: dict[str, Any],
        *,
        event_key: str | None = None,
        thread_id: str | None = None,
        turn_id: str | None = None,
    ) -> dict[str, Any]:
        raw = _safe_json(payload)
        digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()
        unique = f"controller:{method}:{uuid.uuid4().hex}"
        return {
            "execution_id": execution.id,
            "event_key": event_key or unique,
            "thread_id": thread_id or execution.thread_id,
            "turn_id": turn_id or execution.turn_id,
            "sequence": 0,
            "method": method,
            "source": "controller_receipt",
            "observed_at": _now(),
            "payload": {**payload, "controller_payload_sha256": digest},
        }

    def _record_execution_status_with_event(
        self,
        execution_id: str,
        status: ExecutionStatus,
        payload: dict[str, Any],
        *,
        result: str | None = None,
        error: str | None = None,
        dispatch_key: str | None = None,
        dispatch_status: str | None = None,
        event_key: str,
        method: str = "execution.terminal",
        replace_result: bool = False,
    ) -> ExecutionEvent:
        execution = self.store.get_execution(execution_id)
        event = self._controller_event_record(
            execution, method, payload, event_key=event_key,
            thread_id=payload.get("thread_id"), turn_id=payload.get("turn_id"),
        )
        return self.store.set_execution_status_with_event(
            execution_id, status, event, result=result, error=error,
            dispatch_key=dispatch_key, dispatch_status=dispatch_status,
            thread_id=payload.get("thread_id"), turn_id=payload.get("turn_id"),
            replace_result=replace_result,
        )

    async def list_capabilities(self, workspace: Path) -> list[dict[str, Any]]:
        return [asdict(item) for item in await self.registry.discover(workspace)]

    async def list_objectives(self, status: str | None = None) -> list[dict[str, Any]]:
        return [self._objective_dict(item) for item in self.store.list_objectives(status)]

    async def get_objective(self, objective_id: str) -> dict[str, Any]:
        objective = self.store.get_objective(objective_id)
        executions = self.store.list_executions(objective_id)
        return {
            **self._objective_dict(objective),
            "executions": [asdict(item) for item in executions],
            "artifacts": [artifact for item in executions for artifact in self.store.list_artifacts(item.id)],
            "dispatches": self.store.list_dispatches(objective_id),
        }

    @staticmethod
    def _objective_dict(objective: Objective) -> dict[str, Any]:
        value = asdict(objective)
        value["status"] = objective.status.value
        return value

    async def authorize_objective_investigation(self, objective_id: str) -> dict[str, Any]:
        result = self.store.authorize_investigation(objective_id)
        await self.replay_pending_dispatches(objective_id)
        self._refresh_objective_status(objective_id)
        return result

    async def message(self, execution_id: str, text: str, decision: bool = False) -> dict[str, Any]:
        execution = self.store.get_execution(execution_id)
        if not text.strip():
            raise ValueError("A message cannot be empty")
        if execution.status != ExecutionStatus.RUNNING or not execution.thread_id or not execution.turn_id:
            if decision:
                decision_id = self.store.add_decision(execution.objective_id, execution_id, text.strip())
                self.store.resolve_decision(decision_id, text.strip())
                self._refresh_objective_status(execution.objective_id)
                return {"execution_id": execution_id, "status": "recorded_not_delivered",
                        "decision": True, "decision_id": decision_id}
            raise RuntimeError("Execution is not actively streaming; use resume with an explicit continuation")
        await self.runtime.message(execution.thread_id, execution.turn_id, text.strip())
        decision_id = None
        if decision:
            decision_id = self.store.add_decision(execution.objective_id, execution_id, text.strip())
            self.store.resolve_decision(decision_id, text.strip())
            self._refresh_objective_status(execution.objective_id)
        self._record_controller_event(execution_id, "execution.user_message", {
            "text": text.strip(), "decision": decision, "decision_id": decision_id,
            "turn_id": execution.turn_id,
        })
        return {"execution_id": execution_id, "status": "sent", "decision": decision,
                "decision_id": decision_id}

    async def resolve_decision(self, decision_id: str, resolution: str) -> dict[str, Any]:
        if not resolution.strip():
            raise ValueError("Decision resolution cannot be empty")
        result = self.store.resolve_decision(decision_id, resolution.strip())
        self._refresh_objective_status(result["objective_id"])
        return result

    async def interrupt(self, execution_id: str) -> dict[str, Any]:
        execution = self.store.get_execution(execution_id)
        if execution.status not in {ExecutionStatus.RUNNING, ExecutionStatus.RECOVERABLE}:
            return {"execution_id": execution.id, "status": execution.status.value,
                    "interrupted": False, "reason": "execution is not running"}
        if not execution.thread_id or not execution.turn_id:
            self.store.set_execution_status(
                execution_id, ExecutionStatus.RECOVERABLE,
                error="No runtime turn identifier is available to interrupt safely.",
            )
            return {"execution_id": execution.id, "status": "recoverable", "interrupted": False}
        await self.runtime.interrupt(execution.thread_id, execution.turn_id)
        self._record_controller_event(execution.id, "execution.interrupt_requested", {
            "thread_id": execution.thread_id, "turn_id": execution.turn_id,
        })
        return {"execution_id": execution.id, "status": "interrupt_requested", "interrupted": True}

    async def resume(self, execution_id: str, continuation: str) -> dict[str, Any]:
        execution = self.store.get_execution(execution_id)
        if execution.status not in {ExecutionStatus.INTERRUPTED, ExecutionStatus.RECOVERABLE}:
            raise ValueError(f"Execution {execution_id} cannot be resumed from {execution.status.value}")
        if not continuation.strip():
            raise ValueError("Resume requires an explicit continuation; Thirdus will not replay the original prompt")
        if not execution.thread_id:
            raise RuntimeError("No Codex thread ID was persisted; this execution is recoverable only by investigation")
        if not self._session_registered:
            raise RuntimeError("Controller must be started before resuming an execution")
        if not self.store.claim_execution_resume(execution_id, self._session_id):
            raise RuntimeError(f"Another controller is already resuming execution {execution_id}")

        try:
            snapshot = await self.runtime.inspect_thread(execution.thread_id)
            self._append_recovered_events(execution.id, snapshot["events"])
            turns = snapshot.get("turns", [])
            latest_turn = turns[-1] if turns else None
            latest_turn_id = str(latest_turn.get("id")) if latest_turn and latest_turn.get("id") else None
            latest_status = normalize_status(latest_turn.get("status")) if latest_turn else None
            history_complete = snapshot.get("coverage", {}).get("turn_history", "complete") == "complete"
            if not history_complete or not latest_turn_id:
                reason = "Codex history is incomplete or has no identifiable latest turn; resume was not started."
                deferred = self._controller_event_record(execution, "execution.resume_deferred", {
                    "execution_id": execution.id,
                    "thread_id": execution.thread_id,
                    "latest_turn_id": latest_turn_id,
                    "latest_turn_status": latest_status,
                    "reason": reason,
                    "evidence_coverage": snapshot.get("coverage", {}),
                }, event_key=f"resume-deferred:{execution.id}:incomplete:{execution.turn_id or 'no-turn'}",
                   thread_id=execution.thread_id, turn_id=execution.turn_id)
                self.store.set_execution_status_with_event(
                    execution.id, ExecutionStatus.RECOVERABLE, deferred,
                    error=reason, replace_result=True,
                )
                return {"execution_id": execution.id, "status": "recoverable",
                        "thread_id": execution.thread_id, "turn_id": execution.turn_id,
                        "reason": reason}

            if latest_status == "in_progress":
                reason = "Codex history reports an active turn; no competing continuation was started."
                deferred = self._controller_event_record(execution, "execution.resume_deferred", {
                    "execution_id": execution.id,
                    "thread_id": execution.thread_id, "turn_id": latest_turn_id,
                    "latest_turn_status": latest_status, "reason": reason,
                }, event_key=f"resume-deferred:{execution.id}:{latest_turn_id}:in-progress",
                   thread_id=execution.thread_id, turn_id=latest_turn_id)
                self.store.set_execution_status_with_event(
                    execution.id, ExecutionStatus.RECOVERABLE, deferred,
                    thread_id=execution.thread_id, turn_id=latest_turn_id,
                    error=reason, replace_result=True,
                )
                return {"execution_id": execution.id, "status": "recoverable",
                        "thread_id": execution.thread_id, "turn_id": latest_turn_id, "reason": reason}

            if latest_status not in {"completed", "failed", "interrupted", "cancelled", "canceled"}:
                reason = f"Codex history did not provide a resumable terminal turn ({latest_status!r})."
                deferred = self._controller_event_record(execution, "execution.resume_deferred", {
                    "execution_id": execution.id,
                    "thread_id": execution.thread_id, "turn_id": latest_turn_id,
                    "latest_turn_status": latest_status, "reason": reason,
                }, event_key=f"resume-deferred:{execution.id}:{latest_turn_id}:unknown",
                   thread_id=execution.thread_id, turn_id=latest_turn_id)
                self.store.set_execution_status_with_event(
                    execution.id, ExecutionStatus.RECOVERABLE, deferred,
                    thread_id=execution.thread_id, turn_id=latest_turn_id,
                    error=reason, replace_result=True,
                )
                return {"execution_id": execution.id, "status": "recoverable",
                        "thread_id": execution.thread_id, "turn_id": latest_turn_id, "reason": reason}

            reconciled = self._execution_status(latest_status, [])
            recovered_result = self._recovered_result(snapshot["events"], execution.thread_id, latest_turn_id)
            reconciliation_error = "Codex history reports failed." if reconciled == ExecutionStatus.FAILED else None
            terminal = self._record_execution_status_with_event(
                execution.id, reconciled, {
                    "execution_id": execution.id,
                    "thread_id": execution.thread_id,
                    "turn_id": latest_turn_id,
                    "status": reconciled.value,
                    "result_source": "app_server_recovery" if recovered_result else None,
                    "error": reconciliation_error,
                },
                result=recovered_result,
                error=reconciliation_error,
                event_key=f"reconciled-terminal:{execution.id}:{latest_turn_id}",
                replace_result=True,
            )
            if reconciled in {ExecutionStatus.COMPLETED, ExecutionStatus.FAILED}:
                event_type = "execution.completed" if reconciled == ExecutionStatus.COMPLETED else "execution.failed"
                await self.dispatcher.dispatch(terminal, event_type, execution.id)
            if reconciled == ExecutionStatus.COMPLETED:
                self._refresh_objective_status(execution.objective_id)
                return {"execution_id": execution.id, "status": "completed",
                        "thread_id": execution.thread_id, "turn_id": latest_turn_id,
                        "reason": "Persisted Codex history shows the previous turn completed; no new turn was started."}

            capability = (
                await self.registry.select(Path(execution.workspace), execution.capability_id)
                if execution.capability_id else None
            )
            if capability is None:
                turn = await self.runtime.resume_thread(
                    execution.thread_id, Path(execution.workspace), continuation.strip()
                )
            else:
                turn = await self.runtime.resume_thread(
                    execution.thread_id, Path(execution.workspace), continuation.strip(), capability
                )
            self.store.set_execution_runtime(
                execution.id, turn.thread_id, turn.turn_id,
                controller_session_id=self._session_id,
            )
            self._record_controller_event(execution.id, "execution.resumed", {
                "thread_id": turn.thread_id, "turn_id": turn.turn_id,
                "continuation_sha256": hashlib.sha256(continuation.strip().encode("utf-8")).hexdigest(),
            })
            self._spawn(execution.id, self._consume_turn(execution.id, turn))
            return {"execution_id": execution.id, "status": "running", "thread_id": turn.thread_id,
                    "turn_id": turn.turn_id, "original_prompt_replayed": False}
        finally:
            self.store.release_execution_claim(execution_id, self._session_id)

    async def recover(self) -> list[dict[str, Any]]:
        if not self._session_registered:
            raise RuntimeError("Controller must be started before recovery")
        reconciled: list[dict[str, Any]] = []
        claimed: list[str] = []
        try:
            for execution in self.store.active_executions():
                if not self.store.claim_execution_recovery(
                    execution.id, self._session_id, execution.status
                ):
                    reconciled.append({
                        "execution_id": execution.id,
                        "status": execution.status.value,
                        "reason": "another controller is already managing this execution",
                    })
                    continue
                claimed.append(execution.id)
                reconciled.append(await self._recover_execution(execution))
            for dispatch in self.store.all_dispatches():
                if dispatch["status"] == "claimed" and not dispatch["target_execution_id"]:
                    self.store.set_dispatch(
                        dispatch["dispatch_key"], "ambiguous",
                        error="Controller restarted after dispatch claim but before target thread ID was durable.",
                    )
                elif dispatch["target_execution_id"]:
                    try:
                        target = self.store.get_execution(dispatch["target_execution_id"])
                    except KeyError:
                        continue
                    if target.status in {
                        ExecutionStatus.COMPLETED,
                        ExecutionStatus.FAILED,
                        ExecutionStatus.INTERRUPTED,
                    }:
                        outcome = "completed" if target.status == ExecutionStatus.COMPLETED else target.status.value
                        self.store.set_dispatch(
                            dispatch["dispatch_key"], outcome,
                            target_execution_id=target.id, error=target.error,
                        )
            for objective in self.store.list_objectives():
                self._refresh_objective_status(objective.id)
            return reconciled
        finally:
            for execution_id in claimed:
                self.store.release_execution_claim(execution_id, self._session_id)

    async def _recover_execution(self, execution: Execution) -> dict[str, Any]:
        if not execution.thread_id:
            self.store.set_execution_status(
                execution.id,
                ExecutionStatus.RECOVERABLE,
                error="Controller restarted before a Codex thread identifier was persisted; no work was replayed.",
            )
            return {"execution_id": execution.id, "status": "recoverable",
                    "reason": "missing thread id; not restarted"}
        try:
            snapshot = await self.runtime.inspect_thread(execution.thread_id)
        except Exception as exc:
            self.store.set_execution_status(
                execution.id,
                ExecutionStatus.RECOVERABLE,
                error=f"Could not reconcile persisted Codex thread: {type(exc).__name__}: {exc}",
            )
            return {"execution_id": execution.id, "status": "recoverable",
                    "reason": f"{type(exc).__name__}: {exc}"}
        self._append_recovered_events(execution.id, snapshot["events"])
        turns = snapshot.get("turns", [])
        latest_turn = turns[-1] if turns else None
        latest_turn_id = latest_turn.get("id") if latest_turn else None
        last_status = normalize_status(latest_turn.get("status")) if latest_turn else None
        coverage = snapshot.get("coverage", {})
        history_complete = coverage.get("turn_history", "complete") == "complete"
        if not history_complete:
            status = ExecutionStatus.RECOVERABLE
            reason = "Codex turn history is incomplete; runtime outcome remains uncertain."
        elif last_status == "in_progress":
            status = ExecutionStatus.RECOVERABLE
            reason = "Codex reports an active turn without a live local stream; no new turn was started."
        elif last_status in {"completed", "failed", "interrupted", "cancelled", "canceled"}:
            status = self._execution_status(last_status, [])
            reason = f"Reconciled persisted Codex turn status: {last_status}."
        else:
            status = ExecutionStatus.RECOVERABLE
            reason = f"Codex history did not report a terminal turn status ({last_status!r}); no turn was restarted."
        result = self._recovered_result(
            snapshot["events"], execution.thread_id, str(latest_turn_id) if latest_turn_id else None
        )
        reconciliation_payload = {
            "thread_status": snapshot["status"], "latest_turn_status": last_status,
            "latest_turn_id": latest_turn_id,
            "status": status.value, "reason": reason,
            "evidence_coverage": coverage,
        }
        reconciliation_key = f"recovery-state:{execution.id}:{latest_turn_id or 'no-turn'}:{last_status}"
        if status in {ExecutionStatus.COMPLETED, ExecutionStatus.FAILED}:
            self._record_controller_event(
                execution.id, "execution.recovery_reconciled", reconciliation_payload,
                event_key=reconciliation_key,
            )
            terminal = self._record_execution_status_with_event(execution.id, status, {
                "execution_id": execution.id,
                "thread_id": execution.thread_id,
                "turn_id": str(latest_turn_id) if latest_turn_id else None,
                "status": status.value,
                "result_source": "app_server_recovery" if result else None,
                "error": reason if status == ExecutionStatus.FAILED else None,
            }, result=result,
               error=reason if status == ExecutionStatus.FAILED else None,
               event_key=f"reconciled-terminal:{execution.id}:{latest_turn_id or 'no-turn'}",
               replace_result=True)
            event_type = "execution.completed" if status == ExecutionStatus.COMPLETED else "execution.failed"
            await self.dispatcher.dispatch(terminal, event_type, execution.id)
        else:
            reconciliation = self._controller_event_record(
                execution, "execution.recovery_reconciled", reconciliation_payload,
                event_key=reconciliation_key,
                thread_id=execution.thread_id,
                turn_id=str(latest_turn_id) if latest_turn_id and history_complete else execution.turn_id,
            )
            self.store.set_execution_status_with_event(
                execution.id, status, reconciliation,
                thread_id=execution.thread_id if history_complete else None,
                turn_id=str(latest_turn_id) if latest_turn_id and history_complete else None,
                result=result,
                error=reason if status == ExecutionStatus.RECOVERABLE else None,
                replace_result=True,
            )
        return {"execution_id": execution.id, "status": status.value, "reason": reason}

    async def replay_pending_dispatches(self, objective_id: str | None = None) -> list[dict[str, Any]]:
        outcomes: list[dict[str, Any]] = []
        for execution in self.store.all_executions():
            if execution.status not in {ExecutionStatus.COMPLETED, ExecutionStatus.FAILED}:
                continue
            if objective_id and execution.objective_id != objective_id:
                continue
            objective = self.store.get_objective(execution.objective_id)
            terminal_events = [event for event in self._all_events(execution.id)
                               if event.method == "execution.terminal"]
            if terminal_events:
                event_type = "execution.completed" if execution.status == ExecutionStatus.COMPLETED else "execution.failed"
                outcomes.extend(await self.dispatcher.dispatch(terminal_events[-1], event_type, execution.id))
        return outcomes

    def _append_recovered_events(self, execution_id: str, events: list[dict[str, Any]]) -> None:
        for event in events:
            self.store.append_event({"execution_id": execution_id, **event})

    @staticmethod
    def _recovered_result(
        events: list[dict[str, Any]],
        root_thread_id: str | None = None,
        turn_id: str | None = None,
    ) -> str | None:
        messages = []
        for event in events:
            if root_thread_id and event.get("thread_id") != root_thread_id:
                continue
            if turn_id and event.get("turn_id") != turn_id:
                continue
            item = event.get("payload", {}).get("item", {})
            if isinstance(item, dict) and item.get("type") == "agentMessage" and isinstance(item.get("text"), str):
                messages.append(item["text"])
        return messages[-1] if messages else None

    async def start_investigation(
        self,
        *,
        target_execution: Execution,
        source_execution: Execution,
        objective: Objective,
        source_event: ExecutionEvent,
        capability: Capability,
        assignment_type: str,
        assignment_builder: Callable[..., str],
    ) -> None:
        evidence_dir = self._managed_evidence_dir(Path(objective.workspace), objective.id, source_execution.id)
        evidence_dir.mkdir(parents=True, exist_ok=True)
        source_events = self._all_events(source_execution.id)
        source_artifacts = self.store.list_artifacts(source_execution.id)
        coverage_receipts = [
            event.payload.get("evidence_coverage")
            for event in source_events
            if event.method == "execution.recovery_reconciled"
            and event.payload.get("evidence_coverage")
        ]
        bundle = {
            "schema": "imperium-thirdus-execution-evidence-v1",
            "source_execution": asdict(source_execution),
            "source_objective": {
                "id": objective.id,
                "original_request": objective.original_request,
                "requirements": list(objective.requirements),
            },
            "evidence_coverage": {
                "selection": "all persisted execution events; no finding-based filtering",
                "sources": sorted({event.source for event in source_events}),
                "sdk_stream_notifications_filtered": False,
                "historical_recovery_receipts": coverage_receipts,
            "limitations": [
                "Internal model reasoning and some system-level traces are not exposed as runtime evidence.",
                *(
                    [] if coverage_receipts and all(
                        receipt.get("turn_history") == "complete"
                        and receipt.get("child_thread_enumeration") == "complete"
                        for receipt in coverage_receipts
                    ) else [
                        "App Server history may be incomplete or unavailable; inspect the recovery coverage receipts."
                    ]
                ),
            ],
            },
            "events": [asdict(event) for event in source_events],
            "artifacts": source_artifacts,
        }
        bundle_path = evidence_dir / f"bundle-{source_execution.id}.json"
        bundle_sha = self._write_managed_json(bundle_path, bundle, Path(objective.workspace))
        self.store.add_artifact(
            source_execution.id, str(bundle_path), "execution_evidence_bundle",
            "thirdus_complete_event_export", bundle_sha, managed=True,
        )

        authorization_id = objective.investigation_authorization_id
        if not objective.investigation_authorized or not authorization_id:
            raise ValueError("The objective has no persisted explicit investigation authorization")
        assignment = assignment_builder(
            evidence_path=str(bundle_path),
            assignment_type=assignment_type,
            source_event_id=source_event.id,
            source_execution_id=source_execution.id,
            authorization_id=authorization_id,
        )
        assignment_sha = hashlib.sha256(assignment.encode("utf-8")).hexdigest()
        self._record_controller_event(target_execution.id, "investigation.input_prepared", {
            "source_execution_id": source_execution.id,
            "source_event_id": source_event.id,
            "assignment_type": assignment_type,
            "authorization_id": authorization_id,
            "assignment": assignment,
            "assignment_sha256": assignment_sha,
            "capability_id": capability.id,
            "evidence_bundle_path": str(bundle_path),
            "evidence_bundle_sha256": bundle_sha,
        })
        self._spawn(
            target_execution.id,
            self._execute(target_execution.id, assignment, capability,
                          dispatch_key=f"event-{source_event.id}:{capability.id}:{assignment_type}"),
        )

    def _managed_evidence_dir(self, workspace: Path, objective_id: str, execution_id: str) -> Path:
        root = Path(workspace).resolve(strict=True)
        target = root / ".imperium-thirdus" / "evidence" / objective_id / execution_id
        resolved_parent = target.parent.resolve()
        resolved_parent.relative_to(root)
        if target.exists() and target.is_symlink():
            raise ValueError("Refusing to write evidence through a workspace symlink")
        return target

    @staticmethod
    def _write_managed_json(path: Path, value: dict[str, Any], workspace: Path) -> str:
        root = Path(workspace).resolve(strict=True)
        resolved_parent = path.parent.resolve()
        resolved_parent.relative_to(root)
        payload = json.dumps(value, indent=2, ensure_ascii=False, sort_keys=True, default=str).encode("utf-8")
        temporary = path.with_suffix(path.suffix + ".tmp")
        temporary.write_bytes(payload)
        temporary.replace(path)
        return hashlib.sha256(payload).hexdigest()

    def _all_events(self, execution_id: str) -> list[ExecutionEvent]:
        result: list[ExecutionEvent] = []
        after_id = 0
        while True:
            page = self.store.list_events(execution_id, after_id=after_id, limit=1000)
            if not page:
                return result
            result.extend(page)
            after_id = page[-1].id

    async def get_evidence(
        self, execution_id: str, *, after_id: int = 0, limit: int = 100
    ) -> dict[str, Any]:
        self.store.get_execution(execution_id)
        events = self.store.list_events(execution_id, after_id=after_id, limit=limit)
        return {
            "execution_id": execution_id,
            "events": [asdict(event) for event in events],
            "next_after_id": events[-1].id if events else after_id,
            "has_more": len(events) == limit,
        }

    async def purge(self, older_than: str) -> dict[str, int]:
        return self.store.purge_obsolete(older_than)

    def _refresh_objective_status(self, objective_id: str) -> None:
        objective = self.store.get_objective(objective_id)
        if any(item["resolved_at"] is None for item in objective.decisions):
            self.store.set_objective_status(objective_id, ObjectiveStatus.NEEDS_DECISION)
            return
        executions = self.store.list_executions(objective_id)
        if not executions or any(item.status in {
            ExecutionStatus.QUEUED, ExecutionStatus.RUNNING, ExecutionStatus.RECOVERABLE
        } for item in executions):
            self.store.set_objective_status(objective_id, ObjectiveStatus.ACTIVE)
            return
        primary = [item for item in executions if item.kind == "objective"]
        if not primary:
            self.store.set_objective_status(objective_id, ObjectiveStatus.ACTIVE)
        elif any(item.status == ExecutionStatus.FAILED for item in primary):
            self.store.set_objective_status(objective_id, ObjectiveStatus.FAILED)
        elif any(item.status == ExecutionStatus.INTERRUPTED for item in primary):
            self.store.set_objective_status(objective_id, ObjectiveStatus.INTERRUPTED)
        else:
            result = next((item.result for item in primary if item.result), None)
            self.store.set_objective_status(objective_id, ObjectiveStatus.COMPLETED, result)
