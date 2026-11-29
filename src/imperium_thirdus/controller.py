"""Deterministic objective lifecycle around independent Codex execution threads."""

from __future__ import annotations

import asyncio
import base64
from dataclasses import asdict
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import sys
import tempfile
import uuid
from typing import Any, Callable

from .capabilities import CapabilityRegistry
from .codex_runtime import CodexRuntime, RuntimeTurn, normalize_status
from .context import build_investigation_assignment
from .domain import (
    Capability,
    Execution,
    ExecutionEvent,
    ExecutionStatus,
    Objective,
    ObjectiveStatus,
    REVIEW_EVIDENCE_BUNDLE_KIND,
)
from .event_dispatch import EventDispatcher
from .store import EventReadError, StateStore


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _safe_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)


def _objective_review_criteria(objective: Objective) -> dict[str, str]:
    criteria: dict[str, str] = {}
    for line in objective.original_request.splitlines():
        match = re.match(r"^\s*[-*]\s*(AC\d+)\s*:\s*(.+?)\s*$", line, re.IGNORECASE)
        if match:
            criteria[match.group(1).upper()] = match.group(2)
    for index, requirement in enumerate(objective.requirements, start=1):
        criteria[f"R{index}"] = requirement
    return criteria


def _execution_review_snapshot(executions: list[Execution]) -> list[dict[str, Any]]:
    return [{
        "id": execution.id,
        "kind": execution.kind,
        "parent_execution_id": execution.parent_execution_id,
        "capability_id": execution.capability_id,
        "workspace": execution.workspace,
        "status": execution.status.value,
        "thread_id": execution.thread_id,
        "turn_id": execution.turn_id,
        "controller_session_id": execution.controller_session_id,
        "started_at": execution.started_at,
        "completed_at": execution.completed_at,
        "result_sha256": hashlib.sha256(execution.result.encode("utf-8")).hexdigest()
        if execution.result is not None else None,
        "error_sha256": hashlib.sha256(execution.error.encode("utf-8")).hexdigest()
        if execution.error is not None else None,
    } for execution in executions]


class ThirdusController:
    """Owns durable state and active SDK work; chat conversation IDs are never stored."""

    _WORKSPACE_MAX_FILES = 10_000
    _WORKSPACE_MAX_DIRECTORIES = 50_000
    _WORKSPACE_MAX_ENTRIES_PER_DIR = 50_000
    _WORKSPACE_MAX_FILE_BYTES = 25 * 1024 * 1024
    _WORKSPACE_MAX_HASH_BYTES = 2 * 1024 * 1024 * 1024
    _ARTIFACT_MAX_READ_BYTES = 25 * 1024 * 1024
    _REVIEW_EVIDENCE_MAX_BYTES = _ARTIFACT_MAX_READ_BYTES
    _WORKSPACE_IGNORED_DIRS = {
        ".git", ".venv", "__pycache__", ".pytest_cache", ".mypy_cache",
        ".ruff_cache", "node_modules", ".tox", ".nox", ".imperium-thirdus",
    }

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
        root = self._resolve_workspace_root(Path(workspace).expanduser())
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
        turn_attempted = False
        try:
            workspace = self._resolve_workspace_root(Path(execution.workspace))
            thread = await self.runtime.create_thread(workspace)
            # Thread creation is still pre-execution. Recheck the authorized path
            # before persisting it or allowing a turn to run.
            self._resolve_workspace_root(Path(execution.workspace))
            self.store.set_execution_runtime(
                execution.id, thread.id, None,
                controller_session_id=self._session_id if self._session_registered else None,
            )
            runtime_context = await self._execution_runtime_context(execution)
            self._assert_effective_runtime_context_matches(execution, runtime_context)
            self._record_controller_event(execution.id, "execution.thread_started", {
                "thread_id": thread.id,
                "capability_id": capability.id if capability else None,
                "workspace": execution.workspace,
                "runtime_context": runtime_context,
            })
            self._capture_workspace_baseline(execution.id)
            turn_attempted = True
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
            status = (
                ExecutionStatus.RECOVERABLE
                if turn_attempted or current.turn_id else ExecutionStatus.FAILED
            )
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
                self.store.append_event({"execution_id": execution_id, **event})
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
        await self._capture_child_history(execution_id, turn.thread_id)
        self._reconcile_workspace_artifacts(execution_id, turn.turn_id)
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
        workspace = self._resolve_workspace_root(Path(execution.workspace))
        known = {(row["path"], row["sha256"]) for row in self.store.list_artifacts(execution_id)}
        for change in item.get("changes", []):
            kind = str(change.get("kind", "file_change")) if isinstance(change, dict) else "file_change"
            if kind.casefold() == "delete":
                # The persisted fileChange event is the deletion evidence; a tombstone is
                # not a retrievable deliverable and must not poison objective acceptance.
                continue
            raw_path = change.get("path") if isinstance(change, dict) else None
            if not raw_path:
                continue
            candidate = Path(str(raw_path))
            if not candidate.is_absolute():
                candidate = workspace / candidate
            try:
                resolved = self._resolve_workspace_file(workspace, candidate)
                sha = self._hash_stable_file(
                    resolved, max_bytes=self._WORKSPACE_MAX_FILE_BYTES, workspace=workspace
                )[0]
            except (ValueError, OSError):
                # The original fileChange event remains evidence; only a safe,
                # current workspace file with an integrity hash is a deliverable.
                continue
            path_text = str(resolved)
            if (path_text, sha) not in known:
                self.store.add_artifact(execution_id, path_text, kind, "sdk_file_change", sha)
                known.add((path_text, sha))

    @staticmethod
    def _is_reparse_point(path: Path) -> bool:
        if path.is_symlink():
            return True
        try:
            attributes = getattr(path.lstat(), "st_file_attributes", 0)
            if attributes & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400):
                return True
        except OSError:
            return False
        is_junction = getattr(path, "is_junction", None)
        return bool(is_junction and is_junction())

    @classmethod
    def _resolve_workspace_root(cls, workspace: Path) -> Path:
        lexical = Path(os.path.abspath(workspace.expanduser()))
        if cls._is_reparse_point(lexical):
            raise ValueError(f"Workspace root is a symlink or junction: {lexical}")
        resolved = lexical.resolve(strict=True)
        if os.path.normcase(str(resolved)) != os.path.normcase(str(lexical)):
            raise ValueError(f"Workspace root resolves through a symlink or junction: {lexical}")
        if not resolved.is_dir():
            raise NotADirectoryError(resolved)
        return resolved

    @classmethod
    def _resolve_workspace_file(cls, workspace: Path, candidate: Path) -> Path:
        workspace = cls._resolve_workspace_root(workspace)
        if not candidate.is_absolute():
            candidate = workspace / candidate
        lexical = Path(os.path.abspath(candidate))
        lexical.relative_to(workspace)
        current = workspace
        for part in lexical.relative_to(workspace).parts:
            current = current / part
            if cls._is_reparse_point(current):
                raise ValueError(f"Artifact path crosses a symlink or junction: {current}")
        resolved = candidate.resolve(strict=True)
        resolved.relative_to(workspace)
        if not resolved.is_file():
            raise ValueError(f"Artifact is not a regular file: {resolved}")
        return resolved

    @classmethod
    def _verify_open_file_path(cls, stream: Any, workspace: Path, expected_path: Path) -> None:
        root = cls._resolve_workspace_root(workspace)
        if os.name == "nt":
            import ctypes
            import msvcrt
            from ctypes import wintypes

            get_final_path = ctypes.windll.kernel32.GetFinalPathNameByHandleW
            get_final_path.argtypes = [wintypes.HANDLE, wintypes.LPWSTR, wintypes.DWORD, wintypes.DWORD]
            get_final_path.restype = wintypes.DWORD
            buffer = ctypes.create_unicode_buffer(32768)
            result = get_final_path(msvcrt.get_osfhandle(stream.fileno()), buffer, len(buffer), 0)
            if result == 0 or result >= len(buffer):
                raise OSError("Could not validate the opened workspace file handle")
            final_text = buffer.value
            if final_text.startswith("\\\\?\\UNC\\"):
                final_text = "\\\\" + final_text[8:]
            elif final_text.startswith("\\\\?\\"):
                final_text = final_text[4:]
            final_path = Path(final_text)
        elif sys.platform == "darwin":
            import fcntl

            get_path = getattr(fcntl, "F_GETPATH", 50)
            raw_path = fcntl.fcntl(stream.fileno(), get_path, b"\0" * 1024)
            final_path = Path(raw_path.split(b"\0", 1)[0].decode(errors="strict"))
        else:
            descriptor_path = Path(f"/proc/self/fd/{stream.fileno()}")
            if descriptor_path.exists():
                final_path = Path(os.path.realpath(descriptor_path))
            else:
                raise OSError(f"Secure open-file path validation is unsupported on {sys.platform}")
        final_path.relative_to(root)
        if os.path.normcase(os.path.normpath(str(final_path))) != os.path.normcase(
            os.path.normpath(str(expected_path))
        ):
            raise ValueError("Opened file handle no longer identifies the expected workspace path")

    @classmethod
    def _hash_stable_file(
        cls, path: Path, *, max_bytes: int, workspace: Path
    ) -> tuple[str, int]:
        digest = hashlib.sha256()
        total = 0
        with path.open("rb") as stream:
            cls._verify_open_file_path(stream, workspace, path)
            before = os.fstat(stream.fileno())
            if before.st_size > max_bytes:
                raise ValueError(f"File exceeds the {max_bytes}-byte hashing limit")
            while chunk := stream.read(1024 * 1024):
                total += len(chunk)
                if total > max_bytes:
                    raise ValueError(f"File exceeds the {max_bytes}-byte hashing limit")
                digest.update(chunk)
            after = os.fstat(stream.fileno())
        current = cls._resolve_workspace_file(workspace, path).stat()
        if (before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (
            after.st_size, after.st_mtime_ns, after.st_ctime_ns
        ) or total != after.st_size or (after.st_dev, after.st_ino) != (current.st_dev, current.st_ino):
            raise ValueError(f"File changed while it was being hashed: {path}")
        return digest.hexdigest(), total

    @classmethod
    def _read_stable_file(cls, path: Path, *, workspace: Path, max_bytes: int) -> bytes:
        with path.open("rb") as stream:
            cls._verify_open_file_path(stream, workspace, path)
            before = os.fstat(stream.fileno())
            if before.st_size > max_bytes:
                raise ValueError(f"File exceeds the {max_bytes}-byte retrieval limit")
            content = stream.read(max_bytes + 1)
            after = os.fstat(stream.fileno())
        if len(content) > max_bytes:
            raise ValueError(f"File exceeds the {max_bytes}-byte retrieval limit")
        current = cls._resolve_workspace_file(workspace, path).stat()
        if (before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (
            after.st_size, after.st_mtime_ns, after.st_ctime_ns
        ) or len(content) != after.st_size or (after.st_dev, after.st_ino) != (
            current.st_dev, current.st_ino
        ):
            raise ValueError(f"File changed while it was being read: {path}")
        return content

    def _scan_workspace(self, workspace: Path) -> tuple[dict[str, dict[str, int]], dict[str, Any]]:
        workspace = self._resolve_workspace_root(workspace)
        entries: dict[str, dict[str, int]] = {}
        warnings: list[str] = []
        partial = False
        stack = [workspace]
        visited_directories = 0
        while stack and not partial:
            root = stack.pop()
            visited_directories += 1
            if visited_directories > self._WORKSPACE_MAX_DIRECTORIES:
                warnings.append(
                    f"Workspace inventory reached the {self._WORKSPACE_MAX_DIRECTORIES}-directory limit"
                )
                partial = True
                break
            try:
                with os.scandir(root) as iterator:
                    children = []
                    scanned = []
                    for index, entry in enumerate(iterator):
                        if index >= self._WORKSPACE_MAX_ENTRIES_PER_DIR:
                            warnings.append(
                                f"Directory inventory reached the {self._WORKSPACE_MAX_ENTRIES_PER_DIR}-entry limit: "
                                f"{root.relative_to(workspace) or '.'}"
                            )
                            partial = True
                            break
                        scanned.append(entry)
                    scanned.sort(key=lambda item: (item.name.casefold(), item.name))
                    for entry in scanned:
                        path = Path(entry.path)
                        try:
                            if self._is_reparse_point(path):
                                warnings.append(f"Skipped reparse point: {path.relative_to(workspace)}")
                                partial = True
                                continue
                            if entry.is_dir(follow_symlinks=False):
                                if entry.name.casefold() not in self._WORKSPACE_IGNORED_DIRS:
                                    children.append(path)
                                continue
                            if not entry.is_file(follow_symlinks=False):
                                continue
                            if len(entries) >= self._WORKSPACE_MAX_FILES:
                                warnings.append(
                                    f"Workspace inventory reached the {self._WORKSPACE_MAX_FILES}-file limit"
                                )
                                partial = True
                                break
                            resolved = path.resolve(strict=True)
                            resolved.relative_to(workspace)
                            metadata = resolved.stat()
                        except (OSError, ValueError) as exc:
                            warnings.append(f"Could not inventory {path}: {type(exc).__name__}: {exc}")
                            partial = True
                            continue
                        relative = str(resolved.relative_to(workspace)).replace("\\", "/")
                        entries[relative] = {
                            "size": int(metadata.st_size),
                            "mtime_ns": int(metadata.st_mtime_ns),
                            "ctime_ns": int(metadata.st_ctime_ns),
                        }
                    if not partial:
                        stack.extend(reversed(children))
            except OSError as exc:
                warnings.append(f"Could not scan {root}: {type(exc).__name__}: {exc}")
                partial = True
        return entries, {"status": "partial" if partial else "complete", "warnings": warnings,
                         "file_count": len(entries), "directory_count": visited_directories,
                         "ignored_directories": sorted(self._WORKSPACE_IGNORED_DIRS),
                         "max_entries_per_directory": self._WORKSPACE_MAX_ENTRIES_PER_DIR}

    def _capture_workspace_baseline(self, execution_id: str) -> None:
        if any(event.method == "execution.workspace_baseline" for event in self._all_events(execution_id)):
            return
        execution = self.store.get_execution(execution_id)
        entries, coverage = self._scan_workspace(Path(execution.workspace))
        self._record_controller_event(execution_id, "execution.workspace_baseline", {
            "workspace": execution.workspace, "entries": entries, "coverage": coverage,
        }, event_key=f"workspace-baseline:{execution_id}")

    def _reconcile_workspace_artifacts(self, execution_id: str, turn_id: str | None) -> None:
        execution = self.store.get_execution(execution_id)
        baseline_event = next((event for event in self._all_events(execution_id)
                               if event.method == "execution.workspace_baseline"), None)
        if baseline_event is None:
            payload = {
                "status": "partial", "reason": "No pre-first-turn workspace baseline was persisted; use register-artifact with an expected hash.",
                "coverage": {"status": "partial", "warnings": ["baseline unavailable"]},
            }
            payload_digest = hashlib.sha256(_safe_json(payload).encode("utf-8")).hexdigest()
            self._record_controller_event(
                execution_id, "execution.workspace_reconciled", payload,
                event_key=f"workspace-reconcile:{execution_id}:{turn_id or 'no-turn'}:{payload_digest}",
            )
            return
        try:
            current, coverage = self._scan_workspace(Path(execution.workspace))
            root = self._resolve_workspace_root(Path(execution.workspace))
        except (OSError, ValueError) as exc:
            # Workspace access is supplementary evidence collection. An SDK turn
            # may already be terminal, or recovery may be reconciling several
            # executions; an unavailable/reparse-point workspace must not prevent
            # the execution receipt or unrelated recovery records from persisting.
            warning = f"Workspace artifact reconciliation unavailable: {type(exc).__name__}: {exc}"
            self._record_controller_event(
                execution_id,
                "execution.workspace_reconciled",
                {
                    "status": "partial",
                    "baseline_file_count": len(baseline_event.payload.get("entries", {})),
                    "current_file_count": None,
                    "changed_file_count": None,
                    "registered": [],
                    "coverage": {"status": "partial", "warnings": [warning]},
                },
                event_key=(
                    f"workspace-reconcile-warning:{execution_id}:"
                    f"{turn_id or 'no-turn'}:{hashlib.sha256(warning.encode('utf-8')).hexdigest()}"
                ),
            )
            return
        baseline = baseline_event.payload.get("entries", {})
        candidates = [relative for relative, metadata in current.items()
                     if relative not in baseline or baseline.get(relative) != metadata]
        total_hashed = 0
        registered: list[dict[str, str]] = []
        known = {(row["path"], row["sha256"]) for row in self.store.list_artifacts(execution_id)}
        warnings = list(coverage.get("warnings", []))
        for relative in candidates:
            candidate = root / Path(relative)
            try:
                resolved = self._resolve_workspace_file(root, candidate)
                file_size = current[relative]["size"]
                if file_size > self._WORKSPACE_MAX_FILE_BYTES:
                    raise ValueError(f"File exceeds {self._WORKSPACE_MAX_FILE_BYTES}-byte artifact limit")
                if total_hashed + file_size > self._WORKSPACE_MAX_HASH_BYTES:
                    raise ValueError(f"Turn exceeded {self._WORKSPACE_MAX_HASH_BYTES}-byte artifact hashing limit")
                remaining = self._WORKSPACE_MAX_HASH_BYTES - total_hashed
                digest, size = self._hash_stable_file(
                    resolved, max_bytes=min(self._WORKSPACE_MAX_FILE_BYTES, remaining), workspace=root
                )
                if total_hashed + size > self._WORKSPACE_MAX_HASH_BYTES:
                    raise ValueError(f"Turn exceeded {self._WORKSPACE_MAX_HASH_BYTES}-byte artifact hashing limit")
                total_hashed += size
            except (OSError, ValueError) as exc:
                warnings.append(f"Could not register changed file {relative}: {type(exc).__name__}: {exc}")
                continue
            path_text = str(resolved)
            if (path_text, digest) not in known:
                artifact_id = self.store.add_artifact(
                    execution_id, path_text, "workspace_file", "workspace_delta", digest
                )
                known.add((path_text, digest))
                registered.append({"artifact_id": artifact_id, "path": path_text, "sha256": digest})
        if warnings:
            coverage = {**coverage, "status": "partial", "warnings": warnings}
        payload = {
            "status": coverage["status"], "baseline_file_count": len(baseline),
            "current_file_count": len(current), "changed_file_count": len(candidates),
            "registered": registered, "coverage": coverage,
        }
        payload_digest = hashlib.sha256(_safe_json(payload).encode("utf-8")).hexdigest()
        self._record_controller_event(
            execution_id, "execution.workspace_reconciled", payload,
            event_key=f"workspace-reconcile:{execution_id}:{turn_id or 'no-turn'}:{payload_digest}",
        )

    async def _capture_child_history(self, execution_id: str, thread_id: str) -> None:
        try:
            snapshot = await self.runtime.inspect_thread(thread_id)
        except Exception as exc:
            payload = {
                "thread_id": thread_id, "status": "partial",
                "warnings": [f"{type(exc).__name__}: {exc}"],
            }
            payload_digest = hashlib.sha256(_safe_json(payload).encode("utf-8")).hexdigest()
            self._record_controller_event(
                execution_id, "execution.child_history_coverage", payload,
                event_key=f"child-history:{execution_id}:{thread_id}:warning:{payload_digest}",
            )
            return
        coverage = snapshot.get("coverage", {})
        children = set(coverage.get("recovered_threads", [])) - {thread_id}
        child_events = [event for event in snapshot.get("events", [])
                        if event.get("thread_id") in children]
        self._append_recovered_events(execution_id, child_events)
        payload = {
            "thread_id": thread_id,
            "child_threads": sorted(children),
            "child_event_count": len(child_events),
            "turn_history": coverage.get("turn_history", "unknown"),
            "child_thread_enumeration": coverage.get("child_thread_enumeration", "unknown"),
            "warnings": coverage.get("warnings", []),
        }
        payload_digest = hashlib.sha256(_safe_json(payload).encode("utf-8")).hexdigest()
        self._record_controller_event(
            execution_id, "execution.child_history_coverage", payload,
            event_key=f"child-history:{execution_id}:{thread_id}:{payload_digest}",
        )

    def require_review(self, objective_id: str, *, reason: str = "") -> dict[str, Any]:
        objective = self.store.get_objective(objective_id)
        if not _objective_review_criteria(objective):
            raise ValueError("Cannot require review without at least one explicit acceptance criterion")
        return self.store.require_review(objective_id, reason.strip())

    async def continue_objective(
        self, objective_id: str, *, capability_id: str | None, kind: str, assignment: str
    ) -> dict[str, Any]:
        if not self.auth:
            raise RuntimeError("Controller has not authenticated through the existing ChatGPT subscription")
        objective = self.store.get_objective(objective_id)
        workspace = self._resolve_workspace_root(Path(objective.workspace))
        if any(item.status in {ExecutionStatus.QUEUED, ExecutionStatus.RUNNING, ExecutionStatus.RECOVERABLE}
               for item in self.store.list_executions(objective_id)):
            raise ValueError("Objective already has active or recoverable work")
        if not assignment.strip():
            raise ValueError("Follow-up execution requires an explicit assignment")
        capability = await self.registry.select(workspace, capability_id) if capability_id else None
        if capability is None and capability_id:
            raise LookupError(capability_id)
        if capability is None and not capability_id:
            raise ValueError("Select an installed capability for follow-up execution")
        execution = self.store.create_followup_execution(
            objective.id, str(workspace), capability.id if capability else None, kind=kind
        )
        review_snapshot: dict[str, Any] | None = None
        review_snapshot_sha256 = None
        try:
            runtime_context = await self._execution_runtime_context(execution)
            if kind == "review" and capability:
                prompt, review_snapshot, review_snapshot_sha256 = self._review_objective_prompt(
                    objective, capability, assignment, review_execution_id=execution.id,
                    exclude_execution_id=execution.id, runtime_context=runtime_context,
                )
            else:
                prompt = self._objective_prompt(objective, None, capability, assignment)
            assignment_payload = {
                "assignment": assignment.strip(),
                "assignment_sha256": hashlib.sha256(assignment.strip().encode("utf-8")).hexdigest(),
                "capability_id": capability.id if capability else None,
                "scope": "selected_capability_assignment",
                "objective_request_sha256": hashlib.sha256(objective.original_request.encode("utf-8")).hexdigest(),
                "followup_kind": kind,
                "runtime_context": runtime_context,
            }
            if review_snapshot_sha256 is not None:
                assignment_payload["review_snapshot_sha256"] = review_snapshot_sha256
                assignment_payload["review_snapshot"] = review_snapshot
                assignment_payload["review_evidence_package"] = review_snapshot["review_evidence_package"]
            self._record_controller_event(execution.id, "execution.assignment_prepared", {
                **assignment_payload,
            })
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"
            self._record_execution_status_with_event(
                execution.id, ExecutionStatus.FAILED, {
                    "execution_id": execution.id, "thread_id": None, "turn_id": None,
                    "status": ExecutionStatus.FAILED.value, "error": error,
                }, error=error, event_key=f"terminal:{execution.id}:no-turn", replace_result=True,
            )
            self._refresh_objective_status(objective.id)
            raise
        self._spawn(execution.id, self._execute(execution.id, prompt, capability))
        return {"objective_id": objective.id, "execution_id": execution.id,
                "kind": kind, "status": execution.status.value, "capability_id": capability.id,
                "review_evidence_package": review_snapshot.get("review_evidence_package")
                if review_snapshot else None}

    def _review_objective_prompt(
        self, objective: Objective, capability: Capability, assignment: str,
        *, review_execution_id: str, runtime_context: dict[str, Any],
        exclude_execution_id: str | None = None,
    ) -> tuple[str, dict[str, Any], str]:
        executions = [
            execution for execution in self.store.list_executions(objective.id)
            if execution.id != exclude_execution_id
        ]
        basis_snapshot = self._review_objective_snapshot(objective, executions)
        basis_sha256 = hashlib.sha256(_safe_json(basis_snapshot).encode("utf-8")).hexdigest()
        package_ref = self._prepare_review_evidence_package(
            objective, executions, basis_snapshot, basis_sha256, review_execution_id,
            runtime_context=runtime_context,
        )
        snapshot = {**basis_snapshot, "review_evidence_package": package_ref}
        persisted_snapshot = _safe_json(snapshot)
        snapshot_sha256 = hashlib.sha256(persisted_snapshot.encode("utf-8")).hexdigest()
        role_prompt = Path(capability.path).parent / "references" / "rules_lawyer.md"
        criteria = _objective_review_criteria(objective)
        requirements = "\n".join(f"- {name}: {text}" for name, text in criteria.items())
        prompt = (
            "Execute the selected skill's independent completion-review methodology for this already "
            "approved and authorized objective. This is a review-only execution; do not edit the deliverable "
            "or perform corrective work. The independent Rules Lawyer child, not the root reviewer, supplies "
            "the criterion verdicts.\n\n"
            "Original user request and exact approved contract (authoritative, immutable):\n"
            f"{objective.original_request}\n\n"
            "Acceptance rubric (every listed item must receive one exact disposition):\n"
            f"{requirements}\n\n"
            "Persisted objective and execution snapshot (artifact list shows current registered bytes; history preserves prior versions):\n"
            f"{persisted_snapshot}\n"
            f"Review basis SHA-256: {snapshot_sha256}\n\n"
            f"Direct review evidence package: `{package_ref['path']}`\n"
            f"Expected package SHA-256: `{package_ref['sha256']}`\n"
            f"Package pre-package basis SHA-256: `{package_ref['prepackage_basis_sha256']}`\n\n"
            "Review assignment:\n"
            f"{assignment.strip()}\n\n"
            "Role separation: create a separate native Codex child agent in this SDK thread for the Rules "
            "Lawyer. A separate installed skill ID is not required. Read the selected capability's Rules "
            f"Lawyer role prompt at `{role_prompt}` and give that child the immutable contract above and the "
            f"direct evidence package at `{package_ref['path']}` with expected SHA-256 "
            f"`{package_ref['sha256']}`. The child must independently hash the package bytes before parsing "
            "them, verify every included event payload hash and artifact byte hash, inspect the actual artifact "
            "contents and relevant raw source events, and report the package digest and verification counts. "
            "The child must independently "
            "report one disposition for every rubric ID above. Return a structured report with `Criterion "
            "Results` followed by one `- <ID>: PASS|FAIL|BLOCKED|NOT PROVEN` line for every listed ID; "
            "`Intent Fidelity: PASS|CONTRACT DEFECT`; and `Terminal Judgment: COMPLETE|REPAIR REQUIRED|BLOCKED|CONTRACT DEFECT`. "
            "The root must relay the child's exact result and evidence without substituting its own verdict or "
            "claiming COMPLETE.\n\n"
            "Use the evidence package directly. Do not invoke Thirdus or its CLI from this review thread. "
            "The package contains the exact contract, persisted execution/source events, provenance, and actual "
            "current artifact bytes. Never commission, continue, dispatch, or otherwise modify Thirdus from "
            "this worker thread. "
            "Search/open authoritative external sources when a criterion needs source verification; generated "
            "citations alone are not research evidence. If the child tool or evidence is unavailable, report "
            "that limitation and leave the criterion NOT PROVEN."
        )
        return prompt, snapshot, snapshot_sha256

    def _prepare_review_evidence_package(
        self,
        objective: Objective,
        executions: list[Execution],
        basis_snapshot: dict[str, Any],
        basis_sha256: str,
        review_execution_id: str,
        *,
        runtime_context: dict[str, Any],
    ) -> dict[str, Any]:
        workspace = Path(objective.workspace)
        full_artifact_history = basis_snapshot["artifact_history"]
        expected_history = iter(full_artifact_history)
        current_artifact_ids = {row["id"] for row in basis_snapshot["current_artifacts"]}
        artifacts_by_id = {
            artifact["id"]: artifact for artifact in full_artifact_history
            if artifact["id"] in current_artifact_ids
        }
        for artifact in self._iter_review_artifact_history(executions):
            try:
                expected = next(expected_history)
            except StopIteration as exc:
                raise ValueError(
                    "Persisted artifact history changed during review package preparation"
                ) from exc
            if artifact != expected:
                raise ValueError("Persisted artifact history changed during review package preparation")
        try:
            next(expected_history)
        except StopIteration:
            pass
        else:
            raise ValueError("Persisted artifact history changed during review package preparation")
        package = {
            "schema": "imperium-thirdus-review-evidence-v1",
            "prepared_at": _now(),
            "prepared_by": "Thirdus controller from SHA-256-verified persisted state",
            "review_execution_id": review_execution_id,
            "runtime_context": runtime_context,
            "objective": {
                "id": objective.id,
                "original_request": objective.original_request,
                "requirements": list(objective.requirements),
                "workspace": objective.workspace,
                "contract_sha256": basis_snapshot["contract_sha256"],
                "acceptance_criteria": basis_snapshot["acceptance_criteria"],
            },
            "review_basis_sha256": basis_sha256,
            "review_basis": basis_snapshot,
            "execution_count": len(executions),
            "event_count": 0,
            "event_manifest_sha256": "0" * 64,
            "artifact_history": full_artifact_history,
            "artifact_count": 0,
            "coverage_receipts": [],
            "coverage_limitations": [
                "The package includes every evidence event currently persisted by Thirdus; upstream Codex history omitted or unavailable before persistence cannot be reconstructed.",
                "Internal model reasoning and system-level traces that Codex does not expose are not evidence in this package.",
            ],
            "executions": [],
            "artifacts": [],
        }

        limit = self._REVIEW_EVIDENCE_MAX_BYTES
        estimated_bytes = len(_safe_json(package).encode("utf-8")) + 512

        def reserve_package_bytes(additional: int) -> None:
            nonlocal estimated_bytes
            estimated_bytes += additional
            if estimated_bytes > limit:
                raise ValueError(
                    f"Review evidence package would exceed the no-truncation limit of {limit} bytes"
                )

        manifest_hash = hashlib.sha256()
        manifest_hash.update(b"[")
        execution_rows: list[dict[str, Any]] = package["executions"]
        coverage_receipts: list[dict[str, Any]] = package["coverage_receipts"]
        event_count = 0
        for execution in executions:
            execution_row = {"execution": asdict(execution), "events": []}
            reserve_package_bytes(len(_safe_json(execution_row).encode("utf-8")) + 1)
            # The store yields one event at a time and reevaluates the remaining
            # payload budget before decoding each persisted JSON payload. The raw
            # JSON is embedded as a string in the package, so reserve a conservative
            # twofold escaping allowance and fixed event metadata before fetching it.
            for event in self.store.iter_events(
                execution.id,
                max_payload_field_bytes=lambda: max(0, (limit - estimated_bytes - 1024) // 2),
            ):
                payload_json = _safe_json(event.payload)
                payload_sha256 = hashlib.sha256(payload_json.encode("utf-8")).hexdigest()
                if payload_sha256 != event.payload_sha256:
                    raise ValueError(f"Persisted event {event.id} failed package payload verification")
                packaged = {
                    "event_id": event.id,
                    "execution_id": event.execution_id,
                    "thread_id": event.thread_id,
                    "turn_id": event.turn_id,
                    "sequence": event.sequence,
                    "method": event.method,
                    "source": event.source,
                    "observed_at": event.observed_at,
                    "payload_json": payload_json,
                    "payload_sha256": payload_sha256,
                }
                reserve_package_bytes(len(_safe_json(packaged).encode("utf-8")) + 1)
                execution_row["events"].append(packaged)
                manifest_row = {
                    "id": event.id,
                    "execution_id": event.execution_id,
                    "thread_id": event.thread_id,
                    "turn_id": event.turn_id,
                    "sequence": event.sequence,
                    "method": event.method,
                    "source": event.source,
                    "observed_at": event.observed_at,
                    "payload_sha256": payload_sha256,
                }
                if event_count:
                    manifest_hash.update(b",")
                manifest_hash.update(_safe_json(manifest_row).encode("utf-8"))
                event_count += 1
                if event.method in {"execution.child_history_coverage", "execution.recovery_reconciled"}:
                    coverage_receipt = {
                        "event_id": event.id, "execution_id": event.execution_id,
                        "method": event.method, "payload": event.payload,
                    }
                    reserve_package_bytes(len(_safe_json(coverage_receipt).encode("utf-8")) + 1)
                    coverage_receipts.append(coverage_receipt)
            execution_rows.append(execution_row)
        manifest_hash.update(b"]")
        packaged_event_history = {
            "event_count": event_count,
            "sha256": manifest_hash.hexdigest(),
        }
        if packaged_event_history != basis_snapshot["evidence_event_history"]:
            raise ValueError("Persisted execution evidence changed during review package preparation")

        for current in basis_snapshot["current_artifacts"]:
            artifact = artifacts_by_id.get(current["id"])
            if artifact is None:
                raise ValueError(f"Current artifact {current['id']} disappeared during review package preparation")
            path = self._resolve_workspace_file(workspace, Path(artifact["path"]))
            byte_count = path.stat().st_size
            if byte_count > self._ARTIFACT_MAX_READ_BYTES:
                raise ValueError(f"Current artifact {artifact['id']} exceeds the artifact read limit")
            artifact_row = {
                "artifact_id": artifact["id"],
                "execution_id": artifact["execution_id"],
                "path": artifact["path"],
                "kind": artifact["kind"],
                "source": artifact["source"],
                "sha256": artifact["sha256"],
                "byte_count": byte_count,
                "content_encoding": "base64",
                "content_base64": "",
            }
            base64_bytes = ((byte_count + 2) // 3) * 4
            reserve_package_bytes(
                len(_safe_json(artifact_row).encode("utf-8")) + base64_bytes + 1
            )
            content = self._read_stable_file(
                path, workspace=workspace, max_bytes=self._ARTIFACT_MAX_READ_BYTES
            )
            digest = hashlib.sha256(content).hexdigest()
            if digest != artifact["sha256"] or digest != current["sha256"]:
                raise ValueError(f"Current artifact {artifact['id']} changed during review package preparation")
            artifact_row["byte_count"] = len(content)
            artifact_row["content_base64"] = base64.b64encode(content).decode("ascii")
            package["artifacts"].append(artifact_row)

        package["event_count"] = event_count
        package["event_manifest_sha256"] = packaged_event_history["sha256"]
        package["artifact_count"] = len(package["artifacts"])
        serialized = _safe_json(package).encode("utf-8")
        if len(serialized) > limit:
            raise ValueError(
                f"Review evidence package is {len(serialized)} bytes; the no-truncation limit is {limit} bytes"
            )
        evidence_dir = self._managed_evidence_dir(workspace, objective.id, review_execution_id)
        evidence_dir.mkdir(parents=True, exist_ok=True)
        package_path = evidence_dir / f"review-evidence-{review_execution_id}.json"
        package_sha256 = self._write_managed_json(
            package_path, package, workspace, encoded_payload=serialized
        )
        written = self._read_stable_file(
            package_path, workspace=workspace, max_bytes=self._REVIEW_EVIDENCE_MAX_BYTES
        )
        if len(written) != len(serialized) or hashlib.sha256(written).hexdigest() != package_sha256:
            raise OSError("Review evidence package changed after atomic write")
        try:
            artifact_id = self.store.add_artifact(
                review_execution_id, str(package_path), REVIEW_EVIDENCE_BUNDLE_KIND,
                "thirdus_review_evidence", package_sha256, managed=True,
            )
        except Exception:
            if package_path.exists() and hashlib.sha256(package_path.read_bytes()).hexdigest() == package_sha256:
                package_path.unlink()
            raise
        return {
            "schema": package["schema"],
            "path": str(package_path),
            "sha256": package_sha256,
            "artifact_id": artifact_id,
            "prepackage_basis_sha256": basis_sha256,
            "execution_count": len(execution_rows),
            "event_count": event_count,
            "artifact_count": len(package["artifacts"]),
            "byte_count": len(serialized),
        }

    def _verify_review_evidence_package(
        self, objective: Objective, review_execution_id: str, reference: Any
    ) -> dict[str, Any]:
        if not isinstance(reference, dict):
            raise TypeError("Review assignment has no durable evidence-package reference")
        digest = reference.get("sha256")
        basis_digest = reference.get("prepackage_basis_sha256")
        if (not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)
                or not isinstance(basis_digest, str)
                or not re.fullmatch(r"[0-9a-f]{64}", basis_digest)):
            raise ValueError("Review evidence package reference has an invalid SHA-256 digest")
        expected_dir = self._managed_evidence_dir(
            Path(objective.workspace), objective.id, review_execution_id
        )
        expected_path = expected_dir / f"review-evidence-{review_execution_id}.json"
        package_path = self._resolve_workspace_file(Path(objective.workspace), Path(str(reference.get("path", ""))))
        if os.path.normcase(str(package_path)) != os.path.normcase(str(expected_path)):
            raise ValueError("Review evidence package path is outside its managed objective evidence directory")
        try:
            artifact = self.store.get_artifact(str(reference.get("artifact_id", "")))
        except KeyError as exc:
            raise ValueError("Review evidence package is not registered with Thirdus") from exc
        if (artifact.get("execution_id") != review_execution_id
                or artifact.get("kind") != REVIEW_EVIDENCE_BUNDLE_KIND
                or artifact.get("source") != "thirdus_review_evidence"
                or artifact.get("path") != str(package_path)
                or artifact.get("sha256") != digest
                or not artifact.get("managed")):
            raise ValueError("Review evidence package registration does not match its assignment receipt")
        content = self._read_stable_file(
            package_path, workspace=Path(objective.workspace), max_bytes=self._REVIEW_EVIDENCE_MAX_BYTES
        )
        actual = hashlib.sha256(content).hexdigest()
        if actual != digest:
            raise ValueError("Review evidence package SHA-256 changed after it was assigned")
        try:
            package = json.loads(content.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError("Review evidence package is not valid UTF-8 JSON") from exc
        if (package.get("schema") != "imperium-thirdus-review-evidence-v1"
                or package.get("review_execution_id") != review_execution_id
                or package.get("review_basis_sha256") != basis_digest
                or package.get("objective", {}).get("id") != objective.id
                or package.get("event_count") != reference.get("event_count")
                or package.get("artifact_count") != reference.get("artifact_count")
                or len(content) != reference.get("byte_count")):
            raise ValueError("Review evidence package manifest does not match its durable assignment receipt")
        return dict(reference)

    def _review_objective_snapshot(
        self, objective: Objective, executions: list[Execution]
    ) -> dict[str, Any]:
        execution_rows = []
        execution_bytes = 2
        for execution in executions:
            row = {
                "id": execution.id, "kind": execution.kind, "status": execution.status.value,
                "parent_execution_id": execution.parent_execution_id,
                "capability_id": execution.capability_id, "workspace": execution.workspace,
                "thread_id": execution.thread_id, "turn_id": execution.turn_id,
                "controller_session_id": execution.controller_session_id,
                "started_at": execution.started_at, "completed_at": execution.completed_at,
                "result": execution.result, "error": execution.error,
            }
            execution_bytes += len(_safe_json(row).encode("utf-8")) + 1
            if execution_bytes > self._REVIEW_EVIDENCE_MAX_BYTES:
                raise ValueError(
                    "Review execution history exceeds the no-truncation evidence package limit"
                )
            execution_rows.append(row)
        artifact_rows, artifact_verification, artifact_history = self._review_artifact_snapshot(
            objective, executions, outcome="changes_requested"
        )
        contract_sha256 = hashlib.sha256(_safe_json({
            "original_request": objective.original_request,
            "requirements": objective.requirements,
            "workspace": objective.workspace,
        }).encode("utf-8")).hexdigest()
        return {
            "objective_id": objective.id,
            "contract_sha256": contract_sha256,
            "acceptance_criteria": _objective_review_criteria(objective),
            "executions": execution_rows,
            "execution_state": _execution_review_snapshot(executions),
            "evidence_event_history": self._review_evidence_history_snapshot(executions),
            "current_artifacts": artifact_rows,
            "artifact_verification": artifact_verification,
            "artifact_history": artifact_history,
        }

    def _review_evidence_history_snapshot(
        self, executions: list[Execution], *, exclude_event_ids: set[int] | None = None
    ) -> dict[str, Any]:
        excluded = exclude_event_ids or set()
        digest = hashlib.sha256()
        digest.update(b"[")
        event_count = 0
        for execution in executions:
            for row in self.store.iter_event_manifest(
                execution.id, max_payload_bytes=self._REVIEW_EVIDENCE_MAX_BYTES
            ):
                if row["id"] in excluded:
                    continue
                if event_count:
                    digest.update(b",")
                digest.update(_safe_json(row).encode("utf-8"))
                event_count += 1
        digest.update(b"]")
        return {
            "event_count": event_count,
            "sha256": digest.hexdigest(),
        }

    def _iter_review_artifact_history(self, executions: list[Execution]):
        history_keys = ("id", "execution_id", "path", "kind", "source", "sha256",
                        "managed", "captured_at")
        for execution in executions:
            for artifact in self.store.iter_artifacts(
                execution.id, include_deletions=True, page_size=1
            ):
                yield {key: artifact[key] for key in history_keys}

    def _review_artifact_snapshot(
        self,
        objective: Objective,
        executions: list[Execution],
        *,
        outcome: str,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
        history: list[dict[str, Any]] = []
        history_bytes = 2
        for artifact in self._iter_review_artifact_history(executions):
            history_bytes += len(_safe_json(artifact).encode("utf-8")) + 1
            if history_bytes > self._REVIEW_EVIDENCE_MAX_BYTES:
                raise ValueError(
                    "Review artifact history exceeds the no-truncation evidence package limit"
                )
            history.append(artifact)
        groups: dict[str, list[dict[str, Any]]] = {}
        verification: list[dict[str, Any]] = []
        for artifact in history:
            if str(artifact["kind"]).casefold() == "delete":
                verification.append({
                    "artifact_id": artifact["id"], "current": False, "verified": False,
                    "reason": "historical deletion event; see persisted fileChange evidence",
                })
                continue
            if str(artifact["kind"]).casefold() == REVIEW_EVIDENCE_BUNDLE_KIND:
                # Review packages are immutable controller evidence, not user deliverables.
                # Their own digest and file are verified through the review receipt.
                continue
            key = os.path.normcase(os.path.normpath(str(artifact["path"])))
            groups.setdefault(key, []).append(artifact)

        current: list[dict[str, Any]] = []
        for artifacts in groups.values():
            path = Path(artifacts[-1]["path"])
            try:
                resolved = self._resolve_workspace_file(Path(objective.workspace), path)
            except FileNotFoundError:
                verification.append({
                    "artifact_ids": [item["id"] for item in artifacts],
                    "current": False, "verified": False,
                    "reason": "path is no longer present; historical artifact versions are retained",
                })
                continue
            except (OSError, ValueError) as exc:
                verification.append({
                    "artifact_ids": [item["id"] for item in artifacts],
                    "current": False, "verified": False,
                    "reason": f"{type(exc).__name__}: {exc}",
                })
                if outcome == "accepted" and any(
                    item["source"] in {"explicit_registration", "workspace_delta"}
                    for item in artifacts
                ):
                    raise ValueError(f"Cannot accept objective with an unsafe registered artifact: {exc}") from exc
                continue
            try:
                digest, _ = self._hash_stable_file(
                    resolved, max_bytes=self._WORKSPACE_MAX_FILE_BYTES,
                    workspace=Path(objective.workspace),
                )
            except (OSError, ValueError) as exc:
                verification.append({
                    "artifact_ids": [item["id"] for item in artifacts],
                    "current": True, "verified": False,
                    "reason": f"{type(exc).__name__}: {exc}",
                })
                if outcome == "accepted" and any(
                    item["source"] in {"explicit_registration", "workspace_delta"}
                    for item in artifacts
                ):
                    raise ValueError(f"Cannot accept objective with an unverifiable artifact: {exc}") from exc
                continue
            matches = [item for item in artifacts if item["sha256"] == digest]
            if not matches:
                verification.append({
                    "artifact_ids": [item["id"] for item in artifacts],
                    "current": True, "verified": False,
                    "sha256": digest,
                    "reason": "current bytes do not match a persisted artifact version; register this version",
                })
                if outcome == "accepted":
                    raise ValueError(
                        f"Cannot accept objective: current artifact {resolved} has no matching persisted hash; "
                        "register its current version through Thirdus"
                    )
                continue
            selected = matches[-1]
            current.append({key: selected[key] for key in ("id", "execution_id", "path", "sha256")})
            verification.append({
                "artifact_id": selected["id"],
                "artifact_ids": [item["id"] for item in artifacts],
                "current": True, "verified": True,
                "sha256": digest, "version_count": len(artifacts),
            })
        current.sort(key=lambda item: (item["execution_id"], item["id"]))
        return current, verification, history

    @staticmethod
    def _validate_review_verdict(
        objective: Objective, reviewer_text: str, outcome: str
    ) -> dict[str, Any]:
        criteria = _objective_review_criteria(objective)
        if not criteria:
            raise ValueError("Objective has no explicit criteria to verify")
        statuses: dict[str, str] = {}
        seen: set[str] = set()
        for match in re.finditer(
            r"^[ \t]*(?:[-*][ \t]*)?(?:\*\*)?(AC-?\d+|R\d+)[ \t]*:(?:\*\*)?[ \t]*(PASS|FAIL|BLOCKED|NOT PROVEN)[ \t]*$",
            reviewer_text, re.IGNORECASE | re.MULTILINE,
        ):
            criterion_id = match.group(1).upper().replace("-", "")
            verdict = match.group(2).upper()
            if criterion_id in seen:
                raise ValueError(f"Reviewer returned multiple dispositions for {criterion_id}")
            seen.add(criterion_id)
            statuses[criterion_id] = verdict
        missing = sorted(set(criteria) - statuses.keys())
        if missing:
            raise ValueError(f"Reviewer omitted structured dispositions for: {', '.join(missing)}")
        unexpected = sorted(statuses.keys() - set(criteria))
        if unexpected:
            raise ValueError(f"Reviewer returned unknown criterion IDs: {', '.join(unexpected)}")
        intent_matches = list(re.finditer(
            r"^[ \t]*(?:\*\*)?Intent Fidelity:(?:\*\*)?[ \t]*(PASS|CONTRACT DEFECT)[ \t]*$",
            reviewer_text, re.IGNORECASE | re.MULTILINE,
        ))
        judgment_matches = list(re.finditer(
            r"^[ \t]*(?:\*\*)?Terminal Judgment:(?:\*\*)?[ \t]*(COMPLETE|REPAIR REQUIRED|BLOCKED|CONTRACT DEFECT)[ \t]*$",
            reviewer_text, re.IGNORECASE | re.MULTILINE,
        ))
        if len(intent_matches) != 1 or len(judgment_matches) != 1:
            raise ValueError("Reviewer must provide exactly one structured intent-fidelity and terminal judgment")
        intent_value = intent_matches[0].group(1).upper()
        judgment_value = judgment_matches[0].group(1).upper()
        values = [statuses[key] for key in criteria]
        consistent = {
            "accepted": (
                all(value == "PASS" for value in values)
                and intent_value == "PASS" and judgment_value == "COMPLETE"
            ),
            "changes_requested": (
                any(value in {"FAIL", "NOT PROVEN"} for value in values)
                and intent_value == "PASS" and judgment_value == "REPAIR REQUIRED"
            ),
            "blocked": (
                any(value in {"BLOCKED", "NOT PROVEN"} for value in values)
                and judgment_value == "BLOCKED" and intent_value == "PASS"
            ),
            "contract_defect": (
                intent_value == "CONTRACT DEFECT" and judgment_value == "CONTRACT DEFECT"
            ),
        }
        if outcome not in consistent or not consistent[outcome]:
            raise ValueError("Requested review outcome contradicts the persisted Rules Lawyer verdict")
        return {"criteria": {key: statuses[key] for key in criteria},
                "intent_fidelity": intent_value, "terminal_judgment": judgment_value}

    def register_artifact(
        self, execution_id: str, path: str, *, expected_sha256: str, kind: str = "deliverable"
    ) -> str:
        if not expected_sha256 or len(expected_sha256) != 64:
            raise ValueError("An expected SHA-256 digest is required")
        execution = self.store.get_execution(execution_id)
        workspace = self._resolve_workspace_root(Path(execution.workspace))
        candidate = Path(path).expanduser()
        resolved = self._resolve_workspace_file(workspace, candidate)
        digest, _ = self._hash_stable_file(
            resolved, max_bytes=self._WORKSPACE_MAX_FILE_BYTES, workspace=workspace
        )
        if digest.casefold() != expected_sha256.casefold():
            raise ValueError("Artifact SHA-256 does not match the expected SHA-256")
        for row in self.store.list_artifacts(execution_id):
            if row["path"] == str(resolved) and row["sha256"] == digest:
                return row["id"]
        return self.store.add_artifact(execution_id, str(resolved), kind, "explicit_registration", digest)

    async def get_artifact(self, artifact_id: str) -> dict[str, Any]:
        artifact = self.store.get_artifact(artifact_id)
        if not artifact["sha256"]:
            raise ValueError("Artifact has no integrity hash and cannot be safely retrieved")
        execution = self.store.get_execution(artifact["execution_id"])
        objective = self.store.get_objective(execution.objective_id)
        path = self._resolve_workspace_file(Path(objective.workspace), Path(artifact["path"]))
        content = self._read_stable_file(
            path, workspace=Path(objective.workspace), max_bytes=self._ARTIFACT_MAX_READ_BYTES
        )
        digest = hashlib.sha256(content).hexdigest()
        if digest != artifact["sha256"]:
            self._invalidate_stale_acceptance(execution.objective_id)
            raise ValueError("Artifact integrity check failed; file no longer matches its stored SHA-256")
        result: dict[str, Any] = {"artifact_id": artifact_id, "path": str(path), "sha256": digest,
                                  "size_bytes": len(content), "content_base64": base64.b64encode(content).decode("ascii")}
        try:
            result["content_utf8"] = content.decode("utf-8")
        except UnicodeDecodeError:
            result["content_utf8"] = None
        return result

    async def record_review(
        self,
        objective_id: str,
        reviewer_execution_id: str,
        *,
        reviewer_thread_id: str,
        outcome: str,
        rationale: str,
    ) -> dict[str, Any]:
        if not rationale.strip():
            raise ValueError("Review rationale is required")
        objective = self.store.get_objective(objective_id)
        execution = self.store.get_execution(reviewer_execution_id)
        if execution.objective_id != objective_id or execution.kind != "review" or execution.status != ExecutionStatus.COMPLETED:
            raise ValueError("Review execution must be a completed review execution of this objective")
        for current in self.store.list_executions(objective_id):
            if current.status not in {ExecutionStatus.COMPLETED, ExecutionStatus.FAILED, ExecutionStatus.INTERRUPTED}:
                raise ValueError("All objective executions must be terminal before recording review")
        current_executions = self.store.list_executions(objective_id)
        if not current_executions or current_executions[-1].id != reviewer_execution_id:
            raise ValueError("Review execution is stale; create a new review after the latest objective work")
        if not execution.thread_id:
            raise ValueError("Review execution has no persisted Codex thread")
        snapshot = await self.runtime.inspect_thread(execution.thread_id)
        coverage = snapshot.get("coverage", {})
        if (coverage.get("turn_history") != "complete"
                or coverage.get("child_thread_enumeration") != "complete"):
            raise ValueError("Review thread history or child enumeration is incomplete")
        if reviewer_thread_id not in set(coverage.get("recovered_threads", [])) - {execution.thread_id}:
            raise ValueError("Reviewer thread is not a child of the completed review execution")
        turns = snapshot.get("thread_turns", {}).get(reviewer_thread_id)
        if not turns:
            raise ValueError("Reviewer thread turn history is unavailable")
        latest = turns[-1]
        if normalize_status(latest.get("status")) != "completed":
            raise ValueError("Reviewer child did not complete its latest turn")
        latest_turn_id = str(latest.get("id") or "")
        events = [event for event in snapshot.get("events", [])
                  if event.get("thread_id") == reviewer_thread_id and event.get("turn_id") == latest_turn_id]
        messages = [event.get("payload", {}).get("item", {}).get("text") for event in events
                    if event.get("payload", {}).get("item", {}).get("type") == "agentMessage"
                    and isinstance(event.get("payload", {}).get("item", {}).get("text"), str)]
        if not messages:
            raise ValueError("Reviewer child has no persisted final agent message")
        self._append_recovered_events(reviewer_execution_id, [
            event for event in snapshot.get("events", [])
            if event.get("thread_id") != execution.thread_id
        ])
        reviewer_text = messages[-1]
        if not self.store.has_persisted_agent_message(
            reviewer_execution_id, reviewer_thread_id, latest_turn_id, reviewer_text
        ):
            raise ValueError("Reviewer output was not persisted by the completed runtime history")
        prepared = [event for event in self._all_events(reviewer_execution_id)
                    if event.method == "execution.assignment_prepared"]
        if (len(prepared) != 1 or prepared[0].payload.get("followup_kind") != "review"
                or not re.fullmatch(r"[0-9a-f]{64}", str(
                    prepared[0].payload.get("review_snapshot_sha256", "")
                ))):
            raise ValueError(
                "Review execution has no durable review-time snapshot binding; run a fresh review"
            )
        package_ref = self._verify_review_evidence_package(
            objective, reviewer_execution_id,
            prepared[0].payload.get("review_evidence_package"),
        )
        current_executions = self.store.list_executions(objective_id)
        reviewed_executions = [item for item in current_executions if item.id != reviewer_execution_id]
        current_review_snapshot = self._review_objective_snapshot(objective, reviewed_executions)
        current_review_snapshot["review_evidence_package"] = package_ref
        current_review_snapshot_sha256 = hashlib.sha256(
            _safe_json(current_review_snapshot).encode("utf-8")
        ).hexdigest()
        assigned_review_snapshot_sha256 = prepared[0].payload["review_snapshot_sha256"]
        if current_review_snapshot_sha256 != assigned_review_snapshot_sha256:
            raise ValueError(
                "Objective artifact or execution snapshot changed after review assignment; create a fresh review"
            )
        verdict = self._validate_review_verdict(objective, reviewer_text, outcome)
        reviewer_artifacts = self.store.list_artifacts(reviewer_execution_id, include_deletions=True)
        if (len(reviewer_artifacts) != 1
                or reviewer_artifacts[0]["id"] != package_ref["artifact_id"]
                or reviewer_artifacts[0]["kind"] != REVIEW_EVIDENCE_BUNDLE_KIND
                or reviewer_artifacts[0]["path"] != package_ref["path"]
                or reviewer_artifacts[0]["sha256"] != package_ref["sha256"]):
            raise ValueError("Review execution changed workspace artifacts outside its bound evidence package")
        artifact_snapshot, artifact_verification, artifact_history = self._review_artifact_snapshot(
            objective, reviewed_executions, outcome=outcome
        )
        execution_ids = [item.id for item in current_executions]
        execution_state = _execution_review_snapshot(current_executions)
        payload = {
            "reviewer_execution_id": reviewer_execution_id,
            "reviewer_thread_id": reviewer_thread_id,
            "reviewer_turn_id": latest_turn_id,
            "reviewer_message_sha256": hashlib.sha256(reviewer_text.encode("utf-8")).hexdigest(),
            "reviewer_message": reviewer_text,
            "criteria_verdicts": verdict["criteria"],
            "intent_fidelity": verdict["intent_fidelity"],
            "terminal_judgment": verdict["terminal_judgment"],
            "review_evidence_package": package_ref,
            "artifact_verification": artifact_verification,
            "review_snapshot_sha256": assigned_review_snapshot_sha256,
            "rationale": rationale.strip(),
            "contract_sha256": hashlib.sha256(_safe_json({
                "original_request": objective.original_request, "requirements": objective.requirements,
                "workspace": objective.workspace,
            }).encode("utf-8")).hexdigest(),
        }
        review_event = self.store.record_objective_review(
            objective_id, reviewer_execution_id, outcome, payload, execution_ids,
            execution_state, artifact_snapshot, artifact_history, current_review_snapshot,
        )
        verified_objective = await self.get_objective(objective_id)
        return {"objective_id": objective_id, "execution_id": reviewer_execution_id,
                "reviewer_thread_id": reviewer_thread_id, "reviewer_turn_id": latest_turn_id,
                "review_event_id": review_event.id,
                "acceptance_status": verified_objective["acceptance_status"],
                "reviewer_message_sha256": payload["reviewer_message_sha256"]}

    def _record_controller_event(
        self, execution_id: str, method: str, payload: dict[str, Any], *, event_key: str | None = None
    ) -> ExecutionEvent:
        execution = self.store.get_execution(execution_id)
        return self.store.append_event(
            self._controller_event_record(execution, method, payload, event_key=event_key)
        )

    async def _execution_runtime_context(self, execution: Execution) -> dict[str, Any]:
        resolver = getattr(self.runtime, "workspace_runtime_context", None)
        if resolver is not None:
            workspace_context = await resolver(Path(execution.workspace))
        else:
            # Lightweight test runtimes may expose only startup metadata. Production
            # CodexRuntime always reads the effective model for this exact workspace.
            model = (self.auth or {}).get("model")
            workspace_context = {
                "model": model,
                "model_config_cwd": execution.workspace,
                "model_source": "test_runtime_startup_metadata" if model else "unavailable",
            }
        return self._runtime_context(execution, workspace_context)

    def _runtime_context(
        self, execution: Execution, workspace_context: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        auth = self.auth or {}
        keys = (
            "auth_mode", "plan_type", "requires_openai_auth", "sdk_version",
            "sandbox", "approval_mode",
        )
        return {
            **{key: auth.get(key) for key in keys},
            **(workspace_context or {}),
            "execution_workspace": execution.workspace,
        }

    def _assert_effective_runtime_context_matches(
        self, execution: Execution, actual: dict[str, Any]
    ) -> None:
        assignments = [event for event in self.store.list_events(execution.id, limit=20)
                       if event.method == "execution.assignment_prepared"]
        if not assignments:
            return
        expected = assignments[-1].payload.get("runtime_context")
        if not isinstance(expected, dict):
            return
        keys = ("model", "model_config_cwd", "model_source", "sandbox", "approval_mode")
        changed = [key for key in keys if expected.get(key) != actual.get(key)]
        if changed:
            fields = ", ".join(changed)
            raise RuntimeError(
                f"Effective Codex runtime context changed after assignment preparation ({fields}); "
                "no turn was started"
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
        results: list[dict[str, Any]] = []
        for objective in self.store.list_objectives(status):
            reason, review_event_id = self._accepted_snapshot_staleness(objective)
            if reason is None:
                results.append(self._objective_dict(objective))
                continue
            if self.store.read_only:
                effective = self._objective_dict(objective)
                effective["acceptance_status"] = "pending_review"
                effective["acceptance_stale_reason"] = reason
                results.append(effective)
                continue
            self.store.invalidate_objective_acceptance(
                objective.id, reason, expected_review_event_id=review_event_id
            )
            results.append(self._objective_dict(self.store.get_objective(objective.id)))
        return results

    async def get_objective(self, objective_id: str) -> dict[str, Any]:
        objective = self.store.get_objective(objective_id)
        stale_reason, review_event_id = self._accepted_snapshot_staleness(objective)
        if stale_reason is not None and self.store.read_only:
            objective_data = self._objective_dict(objective)
            objective_data["acceptance_status"] = "pending_review"
            objective_data["acceptance_stale_reason"] = stale_reason
        else:
            if stale_reason is not None:
                self.store.invalidate_objective_acceptance(
                    objective_id, stale_reason, expected_review_event_id=review_event_id
                )
                objective = self.store.get_objective(objective_id)
            objective_data = self._objective_dict(objective)
        executions = self.store.list_executions(objective_id)
        return {
            **objective_data,
            "executions": [asdict(item) for item in executions],
            "artifacts": [artifact for item in executions for artifact in self.store.list_artifacts(item.id)],
            "dispatches": self.store.list_dispatches(objective_id),
        }

    def _accepted_snapshot_staleness(self, objective: Objective) -> tuple[str | None, int | None]:
        if not objective.acceptance_required or objective.acceptance_status != "accepted":
            return None, None
        executions = self.store.list_executions(objective.id)
        current_ids = [item.id for item in executions]
        try:
            latest = self.store.latest_objective_event(objective.id, "objective.review_recorded")
        except EventReadError as exc:
            return f"The latest accepted review record is no longer verifiable: {exc}", exc.event_id
        except KeyError as exc:
            return f"The latest accepted review record is no longer verifiable: {exc}", None
        if latest is None or latest.payload.get("execution_ids") != current_ids:
            return "The execution set no longer matches the latest accepted review.", latest.id if latest else None
        contract_sha256 = hashlib.sha256(_safe_json({
            "original_request": objective.original_request,
            "requirements": objective.requirements,
            "workspace": objective.workspace,
        }).encode("utf-8")).hexdigest()
        if latest.payload.get("contract_sha256") != contract_sha256:
            return "The approved request or acceptance criteria changed after review.", latest.id
        if latest.payload.get("execution_state") != _execution_review_snapshot(executions):
            return "Execution state changed after the latest accepted review.", latest.id
        reviewer_execution_id = latest.payload.get("reviewer_execution_id")
        basis_execution_ids = latest.payload.get("review_basis_execution_ids")
        if (not isinstance(reviewer_execution_id, str)
                or not isinstance(basis_execution_ids, list)
                or basis_execution_ids != [item.id for item in executions if item.id != reviewer_execution_id]):
            return "The reviewed execution and evidence set is no longer identifiable.", latest.id
        basis_executions = [item for item in executions if item.id in set(basis_execution_ids)]
        try:
            if not isinstance(reviewer_execution_id, str):
                return "The accepted review package has no review execution binding.", latest.id
            self._verify_review_evidence_package(
                objective, reviewer_execution_id, latest.payload.get("review_evidence_package")
            )
            if self._review_evidence_history_snapshot(basis_executions) != latest.payload.get(
                "review_basis_evidence_event_history"
            ):
                return "Persisted source or execution evidence changed after review.", latest.id
            reviewer = next(item for item in executions if item.id == reviewer_execution_id)
            if self._review_evidence_history_snapshot(
                [reviewer], exclude_event_ids={latest.id}
            ) != latest.payload.get("review_execution_evidence_event_history"):
                return "Persisted independent-review evidence changed after review.", latest.id
        except (KeyError, OSError, ValueError) as exc:
            return f"Accepted evidence history is no longer verifiable: {exc}", latest.id
        try:
            artifacts, _, artifact_history = self._review_artifact_snapshot(
                objective, executions, outcome="accepted"
            )
        except (OSError, ValueError) as exc:
            return f"The accepted artifact set is no longer verifiable: {exc}", latest.id
        history_digest = hashlib.sha256(_safe_json(artifact_history).encode("utf-8")).hexdigest()
        if latest.payload.get("artifact_history_sha256") != history_digest:
            return "The persisted artifact history changed after review.", latest.id
        if latest.payload.get("artifacts") != artifacts:
            return "The current artifact versions no longer match the latest accepted review.", latest.id
        return None, latest.id

    def _invalidate_stale_acceptance(self, objective_id: str) -> bool:
        objective = self.store.get_objective(objective_id)
        reason, review_event_id = self._accepted_snapshot_staleness(objective)
        if reason is not None:
            return self.store.invalidate_objective_acceptance(
                objective_id, reason, expected_review_event_id=review_event_id
            )
        return False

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
            self._reconcile_workspace_artifacts(execution.id, latest_turn_id)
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

            workspace = self._resolve_workspace_root(Path(execution.workspace))
            capability = (
                await self.registry.select(workspace, execution.capability_id)
                if execution.capability_id else None
            )
            runtime_context = await self._execution_runtime_context(execution)
            try:
                self._assert_effective_runtime_context_matches(execution, runtime_context)
            except RuntimeError as exc:
                self._record_controller_event(execution.id, "execution.resume_deferred", {
                    "execution_id": execution.id,
                    "thread_id": execution.thread_id,
                    "turn_id": latest_turn_id,
                    "reason": str(exc),
                    "runtime_context": runtime_context,
                })
                raise
            if capability is None:
                turn = await self.runtime.resume_thread(
                    execution.thread_id, workspace, continuation.strip()
                )
            else:
                turn = await self.runtime.resume_thread(
                    execution.thread_id, workspace, continuation.strip(), capability
                )
            self.store.set_execution_runtime(
                execution.id, turn.thread_id, turn.turn_id,
                controller_session_id=self._session_id,
            )
            self._record_controller_event(execution.id, "execution.resumed", {
                "thread_id": turn.thread_id, "turn_id": turn.turn_id,
                "continuation_sha256": hashlib.sha256(continuation.strip().encode("utf-8")).hexdigest(),
                "runtime_context": runtime_context,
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
        self._reconcile_workspace_artifacts(execution.id, str(latest_turn_id) if latest_turn_id else None)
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
            terminal_events = [event for event in self._all_events(execution.id)
                               if event.method == "execution.terminal"]
            if terminal_events:
                event_type = "execution.completed" if execution.status == ExecutionStatus.COMPLETED else "execution.failed"
                outcomes.extend(await self.dispatcher.dispatch(terminal_events[-1], event_type, execution.id))
        return outcomes

    def _append_recovered_events(self, execution_id: str, events: list[dict[str, Any]]) -> None:
        for event in events:
            recovered = dict(event)
            source_event_key = recovered.pop("event_key", None)
            if source_event_key is None:
                self.store.append_event({"execution_id": execution_id, **recovered})
                continue
            source_event_key = str(source_event_key)
            try:
                self.store.append_event({
                    "execution_id": execution_id, **recovered, "event_key": source_event_key,
                })
                continue
            except ValueError as exc:
                if "Conflicting evidence for duplicate event key" not in str(exc):
                    raise
            identity = {
                "source_event_key": source_event_key,
                "thread_id": recovered.get("thread_id"),
                "turn_id": recovered.get("turn_id"),
                "sequence": recovered.get("sequence", 0),
                "method": recovered.get("method"),
                "source": recovered.get("source", "sdk_stream"),
                "payload": recovered.get("payload", {}),
            }
            event_digest = hashlib.sha256(_safe_json(identity).encode("utf-8")).hexdigest()
            self.store.append_event({
                "execution_id": execution_id,
                **recovered,
                "event_key": f"recovered:{event_digest}",
            })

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
        root = self._resolve_workspace_root(Path(workspace))
        target = root / ".imperium-thirdus" / "evidence" / objective_id / execution_id
        resolved_parent = target.parent.resolve()
        resolved_parent.relative_to(root)
        if target.exists() and target.is_symlink():
            raise ValueError("Refusing to write evidence through a workspace symlink")
        return target

    @classmethod
    def _write_managed_json(
        cls, path: Path, value: dict[str, Any], workspace: Path, *, encoded_payload: bytes | None = None
    ) -> str:
        root = cls._resolve_workspace_root(Path(workspace))
        lexical_path = Path(os.path.abspath(path))
        lexical_path.relative_to(root)
        current = root
        for part in lexical_path.relative_to(root).parts:
            current = current / part
            if cls._is_reparse_point(current):
                raise ValueError(f"Refusing to write evidence through a workspace reparse point: {current}")
        resolved_parent = path.parent.resolve(strict=True)
        resolved_parent.relative_to(root)
        payload = encoded_payload if encoded_payload is not None else json.dumps(
            value, indent=2, ensure_ascii=False, sort_keys=True, default=str
        ).encode("utf-8")
        if cls._is_reparse_point(lexical_path):
            raise ValueError(f"Refusing to replace evidence through a workspace reparse point: {lexical_path}")
        descriptor, temp_name = tempfile.mkstemp(
            prefix=f".{lexical_path.name}.", suffix=".tmp", dir=str(resolved_parent)
        )
        temporary = Path(temp_name)
        try:
            with os.fdopen(descriptor, "wb") as stream:
                cls._verify_open_file_path(stream, root, temporary)
                stream.write(payload)
                stream.flush()
                os.fsync(stream.fileno())
            cls._resolve_workspace_file(root, temporary)
            if cls._is_reparse_point(lexical_path):
                raise ValueError(f"Refusing to replace evidence through a workspace reparse point: {lexical_path}")
            os.replace(temporary, lexical_path)
        finally:
            if temporary.exists() and not cls._is_reparse_point(temporary):
                temporary.unlink()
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
