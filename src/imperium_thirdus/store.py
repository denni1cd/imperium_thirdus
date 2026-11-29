"""SQLite persistence for objectives, executions, evidence, decisions, and dispatches."""

from __future__ import annotations

import ctypes
import hashlib
import json
import os
import sqlite3
import stat
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from threading import RLock
from typing import Any

from .domain import (
    REVIEW_EVIDENCE_BUNDLE_KIND,
    Execution,
    ExecutionEvent,
    ExecutionStatus,
    Objective,
    ObjectiveStatus,
)

_MAX_EVENT_PAYLOAD_BYTES = 25 * 1024 * 1024
_MAX_EVENT_PAGE_PAYLOAD_BYTES = 25 * 1024 * 1024


class EventReadError(ValueError):
    """An integrity or size failure tied to a known persisted event identity."""

    def __init__(self, event_id: int, message: str) -> None:
        super().__init__(message)
        self.event_id = event_id


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)


def _event_history_snapshot_in_transaction(
    db: sqlite3.Connection, execution_ids: list[str]
) -> dict[str, Any]:
    """Hash event manifests with at most one bounded payload in memory."""
    manifest_hash = hashlib.sha256()
    manifest_hash.update(b"[")
    event_count = 0
    for execution_id in execution_ids:
        events = db.execute(
            """SELECT id, execution_id, thread_id, turn_id, sequence, method, source,
                      observed_at, payload_sha256,
                      length(CAST(payload_json AS BLOB)) AS payload_bytes
               FROM events WHERE execution_id=? ORDER BY id""",
            (execution_id,),
        )
        for event in events:
            # Preflight the payload length in SQLite before selecting its text.
            # Individual persisted events are capped at the same bound used for
            # review packages; a corrupt/unbounded row cannot cause an arbitrary
            # allocation during a transactional acceptance snapshot.
            if event["payload_bytes"] > _MAX_EVENT_PAYLOAD_BYTES:
                raise ValueError(
                    f"Evidence event {event['id']} exceeds the snapshot payload limit"
                )
            payload_row = db.execute(
                "SELECT payload_json FROM events WHERE id=?", (event["id"],)
            ).fetchone()
            if payload_row is None:
                raise ValueError(f"Evidence event {event['id']} disappeared during snapshot")
            payload_json = payload_row["payload_json"]
            if len(payload_json.encode("utf-8")) > _MAX_EVENT_PAYLOAD_BYTES:
                raise ValueError(
                    f"Evidence event {event['id']} exceeds the snapshot payload limit"
                )
            if hashlib.sha256(payload_json.encode("utf-8")).hexdigest() != event["payload_sha256"]:
                raise ValueError(f"Evidence integrity mismatch for event {event['id']}")
            row = {
                "id": event["id"], "execution_id": event["execution_id"],
                "thread_id": event["thread_id"], "turn_id": event["turn_id"],
                "sequence": event["sequence"], "method": event["method"],
                "source": event["source"], "observed_at": event["observed_at"],
                "payload_sha256": event["payload_sha256"],
            }
            if event_count:
                manifest_hash.update(b",")
            manifest_hash.update(_json(row).encode("utf-8"))
            event_count += 1
    manifest_hash.update(b"]")
    return {"event_count": event_count, "sha256": manifest_hash.hexdigest()}


def _validated_workspace_path(path: Path) -> Path:
    lexical = Path(os.path.abspath(path))
    try:
        metadata = lexical.lstat()
    except OSError as exc:
        raise ValueError(f"Objective workspace is unavailable: {lexical}: {exc}") from exc
    if lexical.is_symlink() or getattr(metadata, "st_file_attributes", 0) & getattr(
        stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400
    ):
        raise ValueError(f"Objective workspace root is a symlink or junction: {lexical}")
    resolved = lexical.resolve(strict=True)
    if os.path.normcase(str(resolved)) != os.path.normcase(str(lexical)):
        raise ValueError(f"Objective workspace resolves through a symlink or junction: {lexical}")
    if not resolved.is_dir():
        raise ValueError(f"Objective workspace is not a directory: {resolved}")
    return resolved


class StateStore:
    """Durable store with transactionally unique event-dispatch claims."""

    def __init__(self, database: Path, *, read_only: bool = False) -> None:
        self.database = Path(database).expanduser().resolve()
        self._lock = RLock()
        self.read_only = read_only
        if read_only:
            if not self.database.is_file():
                raise FileNotFoundError(f"Thirdus state database does not exist: {self.database}")
        else:
            self.database.parent.mkdir(parents=True, exist_ok=True)
            self._initialize()

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        if self.read_only:
            connection = sqlite3.connect(
                f"{self.database.as_uri()}?mode=ro", uri=True, timeout=15, isolation_level=None
            )
        else:
            connection = sqlite3.connect(self.database, timeout=15, isolation_level="IMMEDIATE")
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute("PRAGMA busy_timeout = 15000")
        try:
            yield connection
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
        finally:
            connection.close()

    def _initialize(self) -> None:
        with self._lock, self._connect() as db:
            db.execute("PRAGMA journal_mode = WAL")
            db.executescript(
                """
                CREATE TABLE IF NOT EXISTS objectives (
                    id TEXT PRIMARY KEY,
                    original_request TEXT NOT NULL,
                    requirements_json TEXT NOT NULL,
                    workspace TEXT NOT NULL,
                    status TEXT NOT NULL,
                    investigate_on_completion INTEGER NOT NULL DEFAULT 0,
                    investigation_authorized INTEGER NOT NULL DEFAULT 0,
                    investigation_authorization_id TEXT,
                    acceptance_required INTEGER NOT NULL DEFAULT 0,
                    acceptance_status TEXT NOT NULL DEFAULT 'not_required',
                    result TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS executions (
                    id TEXT PRIMARY KEY,
                    objective_id TEXT NOT NULL REFERENCES objectives(id) ON DELETE CASCADE,
                    parent_execution_id TEXT REFERENCES executions(id) ON DELETE SET NULL,
                    kind TEXT NOT NULL DEFAULT 'objective',
                    thread_id TEXT UNIQUE,
                    turn_id TEXT,
                    controller_session_id TEXT REFERENCES controller_sessions(session_id) ON DELETE SET NULL,
                    capability_id TEXT,
                    workspace TEXT NOT NULL,
                    status TEXT NOT NULL,
                    started_at TEXT,
                    completed_at TEXT,
                    result TEXT,
                    error TEXT,
                    created_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS executions_objective_idx
                    ON executions(objective_id, created_at);
                CREATE TABLE IF NOT EXISTS events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    execution_id TEXT NOT NULL REFERENCES executions(id) ON DELETE CASCADE,
                    event_key TEXT NOT NULL,
                    thread_id TEXT,
                    turn_id TEXT,
                    sequence INTEGER NOT NULL,
                    method TEXT NOT NULL,
                    source TEXT NOT NULL,
                    observed_at TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    payload_sha256 TEXT NOT NULL,
                    UNIQUE(execution_id, event_key)
                );
                CREATE INDEX IF NOT EXISTS events_execution_idx ON events(execution_id, id);
                CREATE TABLE IF NOT EXISTS decisions (
                    id TEXT PRIMARY KEY,
                    objective_id TEXT NOT NULL REFERENCES objectives(id) ON DELETE CASCADE,
                    execution_id TEXT REFERENCES executions(id) ON DELETE CASCADE,
                    text TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    resolved_at TEXT,
                    resolution TEXT
                );
                CREATE TABLE IF NOT EXISTS artifacts (
                    id TEXT PRIMARY KEY,
                    execution_id TEXT NOT NULL REFERENCES executions(id) ON DELETE CASCADE,
                    path TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    source TEXT NOT NULL,
                    sha256 TEXT,
                    managed INTEGER NOT NULL DEFAULT 0,
                    captured_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS artifacts_execution_idx ON artifacts(execution_id);
                CREATE TABLE IF NOT EXISTS dispatches (
                    dispatch_key TEXT PRIMARY KEY,
                    source_event_id INTEGER NOT NULL REFERENCES events(id) ON DELETE CASCADE,
                    source_execution_id TEXT NOT NULL REFERENCES executions(id) ON DELETE CASCADE,
                    target_execution_id TEXT REFERENCES executions(id) ON DELETE SET NULL,
                    capability_id TEXT NOT NULL,
                    trigger TEXT NOT NULL,
                    status TEXT NOT NULL,
                    error TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS dispatches_status_idx ON dispatches(status, updated_at);
                CREATE TABLE IF NOT EXISTS controller_sessions (
                    session_id TEXT PRIMARY KEY,
                    process_id INTEGER NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS execution_claims (
                    execution_id TEXT PRIMARY KEY REFERENCES executions(id) ON DELETE CASCADE,
                    owner_session_id TEXT NOT NULL REFERENCES controller_sessions(session_id) ON DELETE CASCADE,
                    operation TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS control_requests (
                    request_id TEXT PRIMARY KEY,
                    execution_id TEXT NOT NULL REFERENCES executions(id) ON DELETE CASCADE,
                    owner_session_id TEXT NOT NULL,
                    action TEXT NOT NULL CHECK(action IN ('message', 'interrupt')),
                    thread_id TEXT NOT NULL,
                    turn_id TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    status TEXT NOT NULL CHECK(status IN ('pending', 'claimed', 'delivered', 'failed', 'ambiguous')),
                    result_json TEXT,
                    error TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS control_requests_owner_status_idx
                    ON control_requests(owner_session_id, status, created_at);
                """
            )
            columns = {
                row["name"] for row in db.execute("PRAGMA table_info(objectives)").fetchall()
            }
            db.execute("BEGIN IMMEDIATE")
            execution_columns = {
                row["name"] for row in db.execute("PRAGMA table_info(executions)").fetchall()
            }
            if "controller_session_id" not in execution_columns:
                db.execute(
                    "ALTER TABLE executions ADD COLUMN controller_session_id TEXT "
                    "REFERENCES controller_sessions(session_id) ON DELETE SET NULL"
                )
            if "investigation_authorized" not in columns:
                db.execute(
                    "ALTER TABLE objectives ADD COLUMN investigation_authorized INTEGER NOT NULL DEFAULT 0"
                )
            if "investigation_authorization_id" not in columns:
                db.execute(
                    "ALTER TABLE objectives ADD COLUMN investigation_authorization_id TEXT"
                )
            if "acceptance_required" not in columns:
                db.execute(
                    "ALTER TABLE objectives ADD COLUMN acceptance_required INTEGER NOT NULL DEFAULT 0"
                )
            if "acceptance_status" not in columns:
                db.execute(
                    "ALTER TABLE objectives ADD COLUMN acceptance_status TEXT NOT NULL DEFAULT 'not_required'"
                )
            if "contract_approved" in columns:
                # Preserve explicit v1 approval as authorization while removing its
                # obsolete contract terminology and installation-manifest dependency.
                db.execute(
                    "UPDATE objectives SET investigation_authorized=contract_approved"
                )
                db.execute(
                    """UPDATE objectives SET investigation_authorization_id=(
                           SELECT id FROM decisions
                           WHERE decisions.objective_id=objectives.id
                             AND decisions.text LIKE 'Approve contract %'
                           ORDER BY decisions.created_at DESC, decisions.id DESC LIMIT 1
                       ) WHERE investigation_authorized=1"""
                )
            if "contract_id" in columns:
                db.execute("ALTER TABLE objectives DROP COLUMN contract_id")
            if "contract_approved" in columns:
                db.execute("ALTER TABLE objectives DROP COLUMN contract_approved")
            db.execute("PRAGMA user_version = 4")

    def create_objective(
        self,
        original_request: str,
        requirements: list[str],
        workspace: str,
        *,
        investigate_on_completion: bool = False,
    ) -> Objective:
        now = _now()
        objective_id = f"obj-{uuid.uuid4().hex[:12]}"
        with self._lock, self._connect() as db:
            db.execute(
                """INSERT INTO objectives
                   (id, original_request, requirements_json, workspace, status,
                    investigate_on_completion, investigation_authorized,
                    investigation_authorization_id, created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, 0, NULL, ?, ?)""",
                (objective_id, original_request, _json(requirements), str(Path(workspace).resolve()),
                 ObjectiveStatus.ACTIVE.value, int(investigate_on_completion), now, now),
            )
        return self.get_objective(objective_id)

    def create_execution(
        self,
        objective_id: str,
        workspace: str,
        capability_id: str | None,
        *,
        parent_execution_id: str | None = None,
        kind: str = "objective",
    ) -> Execution:
        execution_id = f"exe-{uuid.uuid4().hex[:12]}"
        with self._lock, self._connect() as db:
            now = _now()
            db.execute(
                """INSERT INTO executions
                   (id, objective_id, parent_execution_id, kind, capability_id, workspace,
                    status, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                (execution_id, objective_id, parent_execution_id, kind, capability_id,
                 str(Path(workspace).resolve()), ExecutionStatus.QUEUED.value, now),
            )
        return self.get_execution(execution_id)

    def create_followup_execution(
        self, objective_id: str, workspace: str, capability_id: str | None, *, kind: str
    ) -> Execution:
        """Append follow-up work without changing the objective's approved contract."""
        if kind not in {"review", "correction", "followup"}:
            raise ValueError("Follow-up kind must be review, correction, or followup")
        execution_id = f"exe-{uuid.uuid4().hex[:12]}"
        now = _now()
        with self._lock, self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            objective = db.execute(
                "SELECT workspace, acceptance_required, acceptance_status FROM objectives WHERE id=?",
                (objective_id,),
            ).fetchone()
            if objective is None:
                raise KeyError(f"Unknown objective {objective_id}")
            active = db.execute(
                "SELECT id FROM executions WHERE objective_id=? AND status IN (?, ?, ?) LIMIT 1",
                (objective_id, ExecutionStatus.QUEUED.value, ExecutionStatus.RUNNING.value,
                 ExecutionStatus.RECOVERABLE.value),
            ).fetchone()
            if active:
                raise ValueError("Objective already has active or recoverable work")
            original_workspace = _validated_workspace_path(Path(objective["workspace"]))
            requested_workspace = _validated_workspace_path(Path(workspace))
            if os.path.normcase(str(original_workspace)) != os.path.normcase(str(requested_workspace)):
                raise ValueError("Follow-up work must use the objective's original workspace")
            db.execute(
                """INSERT INTO executions
                   (id, objective_id, kind, capability_id, workspace, status, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (execution_id, objective_id, kind, capability_id,
                str(original_workspace), ExecutionStatus.QUEUED.value, now),
            )
            next_acceptance = (
                "pending_review" if objective["acceptance_required"]
                else objective["acceptance_status"]
            )
            db.execute(
                "UPDATE objectives SET acceptance_status=?, status=?, updated_at=? WHERE id=?",
                (next_acceptance, ObjectiveStatus.ACTIVE.value, now, objective_id),
            )
            self._append_event_in_transaction(db, {
                "execution_id": execution_id,
                "event_key": f"objective-followup:{execution_id}",
                "method": "objective.followup_started",
                "source": "thirdus_controller",
                "payload": {"objective_id": objective_id, "execution_id": execution_id,
                            "kind": kind, "acceptance_status": next_acceptance},
            })
        return self.get_execution(execution_id)

    def require_review(self, objective_id: str, reason: str = "") -> dict[str, Any]:
        """Opt an existing objective into explicit independent acceptance review."""
        with self._lock, self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            objective = db.execute(
                "SELECT acceptance_required, acceptance_status FROM objectives WHERE id=?",
                (objective_id,),
            ).fetchone()
            if objective is None:
                raise KeyError(f"Unknown objective {objective_id}")
            executions = db.execute(
                "SELECT id FROM executions WHERE objective_id=? ORDER BY created_at, id",
                (objective_id,),
            ).fetchall()
            if not executions:
                raise ValueError("Cannot require review before the objective has an execution")
            status = "pending_review"
            db.execute(
                "UPDATE objectives SET acceptance_required=1, acceptance_status=?, updated_at=? WHERE id=?",
                (status, _now(), objective_id),
            )
            self._append_event_in_transaction(db, {
                "execution_id": executions[-1]["id"],
                "event_key": f"objective-review-required:{objective_id}:{uuid.uuid4().hex}",
                "method": "objective.review_required",
                "source": "thirdus_controller",
                "payload": {"objective_id": objective_id, "reason": reason,
                            "acceptance_status": status},
            })
        return {"objective_id": objective_id, "acceptance_required": True,
                "acceptance_status": status}

    def record_objective_review(
        self,
        objective_id: str,
        reviewer_execution_id: str,
        outcome: str,
        payload: dict[str, Any],
        expected_execution_ids: list[str],
        expected_execution_state: list[dict[str, Any]],
        expected_artifacts: list[dict[str, Any]],
        expected_artifact_history: list[dict[str, Any]],
        expected_review_snapshot: dict[str, Any],
    ) -> ExecutionEvent:
        if outcome not in {"accepted", "changes_requested", "blocked", "contract_defect"}:
            raise ValueError("Unsupported objective review outcome")
        with self._lock, self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            objective = db.execute(
                "SELECT acceptance_required, acceptance_status, original_request, requirements_json, workspace "
                "FROM objectives WHERE id=?", (objective_id,)
            ).fetchone()
            if objective is None:
                raise KeyError(f"Unknown objective {objective_id}")
            if not objective["acceptance_required"]:
                raise ValueError("Objective acceptance review has not been required")
            if objective["acceptance_status"] != "pending_review":
                raise ValueError("Objective does not currently have a pending acceptance review")
            contract_sha256 = hashlib.sha256(_json({
                "original_request": objective["original_request"],
                "requirements": json.loads(objective["requirements_json"]),
                "workspace": objective["workspace"],
            }).encode("utf-8")).hexdigest()
            if payload.get("contract_sha256") != contract_sha256:
                raise ValueError("Approved objective contract changed while review was being recorded")
            pending = db.execute(
                "SELECT id FROM executions WHERE objective_id=? AND status IN (?, ?, ?) LIMIT 1",
                (objective_id, ExecutionStatus.QUEUED.value, ExecutionStatus.RUNNING.value,
                 ExecutionStatus.RECOVERABLE.value),
            ).fetchone()
            if pending:
                raise ValueError("All objective executions must be terminal before recording review")
            reviewer = db.execute(
                "SELECT objective_id, kind, status, capability_id FROM executions WHERE id=?",
                (reviewer_execution_id,),
            ).fetchone()
            if (reviewer is None or reviewer["objective_id"] != objective_id
                    or reviewer["kind"] != "review"
                    or reviewer["status"] != ExecutionStatus.COMPLETED.value):
                raise ValueError("Review execution must be a completed review execution of this objective")
            latest_execution = db.execute(
                "SELECT id FROM executions WHERE objective_id=? ORDER BY created_at DESC, id DESC LIMIT 1",
                (objective_id,),
            ).fetchone()
            if latest_execution is None or latest_execution["id"] != reviewer_execution_id:
                raise ValueError("Review execution is stale; create a new review after the latest objective work")
            existing_review = db.execute(
                "SELECT 1 FROM events WHERE execution_id=? AND method='objective.review_recorded' LIMIT 1",
                (reviewer_execution_id,),
            ).fetchone()
            if existing_review:
                raise ValueError("This review execution has already been recorded")
            assignment_row = db.execute(
                """SELECT payload_json, payload_sha256 FROM events
                   WHERE execution_id=? AND method='execution.assignment_prepared'
                   ORDER BY id DESC LIMIT 1""",
                (reviewer_execution_id,),
            ).fetchone()
            if (assignment_row is not None and hashlib.sha256(
                    assignment_row["payload_json"].encode("utf-8")
                ).hexdigest() != assignment_row["payload_sha256"]):
                raise ValueError("Review assignment receipt failed its persisted payload hash")
            assignment_payload = json.loads(assignment_row["payload_json"]) if assignment_row else {}
            review_snapshot_sha256 = assignment_payload.get("review_snapshot_sha256")
            assigned_review_snapshot = assignment_payload.get("review_snapshot")
            review_package = assignment_payload.get("review_evidence_package")
            if (assignment_payload.get("followup_kind") != "review"
                    or assignment_payload.get("capability_id") != reviewer["capability_id"]
                    or not isinstance(review_package, dict)
                    or not isinstance(review_snapshot_sha256, str)
                    or len(review_snapshot_sha256) != 64
                    or any(character not in "0123456789abcdef" for character in review_snapshot_sha256)
                    or payload.get("review_snapshot_sha256") != review_snapshot_sha256
                    or payload.get("review_evidence_package") != review_package
                    or not isinstance(assigned_review_snapshot, dict)
                    or expected_review_snapshot != assigned_review_snapshot
                    or hashlib.sha256(_json(expected_review_snapshot).encode("utf-8")).hexdigest()
                    != review_snapshot_sha256):
                raise ValueError("Review-time snapshot does not match the durable assignment receipt")
            current_ids = [row["id"] for row in db.execute(
                "SELECT id FROM executions WHERE objective_id=? ORDER BY created_at, id", (objective_id,)
            ).fetchall()]
            execution_rows = db.execute(
                """SELECT id, kind, parent_execution_id, capability_id, workspace, status,
                          thread_id, turn_id, controller_session_id, started_at, completed_at, result, error
                   FROM executions
                   WHERE objective_id=? ORDER BY created_at, id""", (objective_id,)
            ).fetchall()
            current_execution_state = [{
                "id": row["id"], "kind": row["kind"],
                "parent_execution_id": row["parent_execution_id"],
                "capability_id": row["capability_id"], "workspace": row["workspace"],
                "status": row["status"],
                "thread_id": row["thread_id"], "turn_id": row["turn_id"],
                "controller_session_id": row["controller_session_id"],
                "started_at": row["started_at"], "completed_at": row["completed_at"],
                "result_sha256": hashlib.sha256(row["result"].encode("utf-8")).hexdigest()
                if row["result"] is not None else None,
                "error_sha256": hashlib.sha256(row["error"].encode("utf-8")).hexdigest()
                if row["error"] is not None else None,
            } for row in execution_rows]
            reviewed_execution_rows = [{
                "id": row["id"], "kind": row["kind"], "status": row["status"],
                "parent_execution_id": row["parent_execution_id"],
                "capability_id": row["capability_id"], "workspace": row["workspace"],
                "thread_id": row["thread_id"], "turn_id": row["turn_id"],
                "controller_session_id": row["controller_session_id"],
                "started_at": row["started_at"], "completed_at": row["completed_at"],
                "result": row["result"], "error": row["error"],
            } for row in execution_rows if row["id"] != reviewer_execution_id]
            reviewed_execution_state = [row for row in current_execution_state
                                        if row["id"] != reviewer_execution_id]
            current_artifact_history = [dict(row) for row in db.execute(
                """SELECT a.id, a.execution_id, a.path, a.kind, a.source, a.sha256,
                          a.managed, a.captured_at
                   FROM artifacts a JOIN executions e ON e.id=a.execution_id
                   WHERE e.objective_id=?
                   ORDER BY e.created_at, e.id, a.captured_at, a.id""", (objective_id,)
            ).fetchall()]
            reviewer_package_rows = [row for row in current_artifact_history
                                     if row["execution_id"] == reviewer_execution_id
                                     and row["kind"].casefold() == REVIEW_EVIDENCE_BUNDLE_KIND]
            if (len(reviewer_package_rows) != 1
                    or reviewer_package_rows[0]["id"] != review_package.get("artifact_id")
                    or reviewer_package_rows[0]["path"] != review_package.get("path")
                    or reviewer_package_rows[0]["sha256"] != review_package.get("sha256")
                    or reviewer_package_rows[0]["source"] != "thirdus_review_evidence"
                    or not reviewer_package_rows[0]["managed"]):
                raise ValueError("Review evidence package registration does not match the assignment receipt")
            if any(row["execution_id"] == reviewer_execution_id
                   and row["kind"].casefold() != REVIEW_EVIDENCE_BUNDLE_KIND
                   for row in current_artifact_history):
                raise ValueError("Review execution changed workspace artifacts outside its evidence package")
            reviewed_execution_ids = [row["id"] for row in reviewed_execution_rows]
            reviewed_artifact_history = [row for row in current_artifact_history
                                         if row["execution_id"] != reviewer_execution_id]
            current_review_event_history = _event_history_snapshot_in_transaction(
                db, reviewed_execution_ids
            )
            review_artifact_verification = expected_review_snapshot.get("artifact_verification")
            deliverable_artifact_history = [
                row for row in reviewed_artifact_history
                if row["kind"].casefold() != REVIEW_EVIDENCE_BUNDLE_KIND
            ]
            artifact_history_ids = {row["id"] for row in deliverable_artifact_history}
            represented_artifact_ids: list[str] = []
            verified_artifact_ids: list[str] = []
            if isinstance(review_artifact_verification, list):
                for item in review_artifact_verification:
                    if not isinstance(item, dict):
                        continue
                    artifact_id = item.get("artifact_id")
                    artifact_ids = item.get("artifact_ids")
                    if isinstance(artifact_ids, list) and all(
                        isinstance(value, str) for value in artifact_ids
                    ):
                        represented_artifact_ids.extend(artifact_ids)
                    elif isinstance(artifact_id, str):
                        represented_artifact_ids.append(artifact_id)
                    if (item.get("current") is True and item.get("verified") is True
                            and isinstance(artifact_id, str)):
                        verified_artifact_ids.append(artifact_id)
            history_by_id = {row["id"]: row for row in deliverable_artifact_history}
            verified_current_artifacts = [{
                "id": artifact_id,
                "execution_id": history_by_id[artifact_id]["execution_id"],
                "path": history_by_id[artifact_id]["path"],
                "sha256": history_by_id[artifact_id]["sha256"],
            } for artifact_id in verified_artifact_ids if artifact_id in history_by_id]
            verified_current_artifacts.sort(key=lambda row: (row["execution_id"], row["id"]))
            review_snapshot_valid = (
                expected_review_snapshot.get("objective_id") == objective_id
                and expected_review_snapshot.get("contract_sha256") == contract_sha256
                and expected_review_snapshot.get("executions") == reviewed_execution_rows
                and expected_review_snapshot.get("execution_state") == reviewed_execution_state
                and expected_review_snapshot.get("evidence_event_history") == current_review_event_history
                and expected_review_snapshot.get("artifact_history") == reviewed_artifact_history
                and expected_review_snapshot.get("review_evidence_package") == review_package
                and expected_review_snapshot.get("current_artifacts") == expected_artifacts
                and isinstance(review_artifact_verification, list)
                and len(represented_artifact_ids) == len(set(represented_artifact_ids))
                and set(represented_artifact_ids) == artifact_history_ids
                and len(verified_artifact_ids) == len(set(verified_artifact_ids))
                and verified_current_artifacts == expected_artifacts
            )
            if not review_snapshot_valid:
                raise ValueError("Review assignment basis does not match the current objective database state")
            if (len([row for row in current_artifact_history
                     if row["execution_id"] == reviewer_execution_id]) != 1):
                raise ValueError("Review execution changed workspace artifacts outside its evidence package")
            history_by_id = {row["id"]: row for row in current_artifact_history}
            if len({row["id"] for row in expected_artifacts}) != len(expected_artifacts):
                raise ValueError("Objective review snapshot contains duplicate artifact IDs")
            for artifact in expected_artifacts:
                historical = history_by_id.get(artifact.get("id"))
                if (historical is None or historical["kind"].casefold() == "delete"
                        or any(historical[key] != artifact.get(key)
                               for key in ("id", "execution_id", "path", "sha256"))):
                    raise ValueError("Current artifact snapshot is not a matching persisted artifact version")
            if (current_ids != expected_execution_ids
                    or current_execution_state != expected_execution_state
                    or reviewed_artifact_history != expected_artifact_history):
                raise ValueError("Objective changed while review was being recorded; review snapshot is stale")
            reviewer_event_history = _event_history_snapshot_in_transaction(db, [reviewer_execution_id])
            event = self._append_event_in_transaction(db, {
                "execution_id": reviewer_execution_id,
                "event_key": f"objective-review:{reviewer_execution_id}:{uuid.uuid4().hex}",
                "method": "objective.review_recorded",
                "source": "thirdus_controller",
                "payload": {**payload, "objective_id": objective_id, "outcome": outcome,
                            "execution_ids": current_ids, "execution_state": current_execution_state,
                            "artifacts": expected_artifacts,
                            "review_basis_execution_ids": reviewed_execution_ids,
                            "review_basis_evidence_event_history": current_review_event_history,
                            "review_execution_evidence_event_history": reviewer_event_history,
                            "artifact_history_sha256": hashlib.sha256(
                                _json(current_artifact_history).encode("utf-8")
                            ).hexdigest()},
            })
            db.execute(
                "UPDATE objectives SET acceptance_status=?, updated_at=? WHERE id=?",
                (outcome, _now(), objective_id),
            )
            return event

    def invalidate_objective_acceptance(
        self, objective_id: str, reason: str, *, expected_review_event_id: int | None
    ) -> bool:
        """Mark a previously accepted snapshot stale while retaining its review event."""
        with self._lock, self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            objective = db.execute(
                "SELECT acceptance_required, acceptance_status FROM objectives WHERE id=?",
                (objective_id,),
            ).fetchone()
            if objective is None:
                raise KeyError(f"Unknown objective {objective_id}")
            if not objective["acceptance_required"] or objective["acceptance_status"] != "accepted":
                return False
            latest_review = db.execute(
                """SELECT id FROM events WHERE method='objective.review_recorded'
                   AND execution_id IN (SELECT id FROM executions WHERE objective_id=?)
                   ORDER BY id DESC LIMIT 1""", (objective_id,)
            ).fetchone()
            if (latest_review["id"] if latest_review else None) != expected_review_event_id:
                return False
            latest = db.execute(
                "SELECT id FROM executions WHERE objective_id=? ORDER BY created_at DESC, id DESC LIMIT 1",
                (objective_id,),
            ).fetchone()
            if latest is None:
                raise RuntimeError("Accepted objective has no execution for a staleness event")
            now = _now()
            db.execute(
                "UPDATE objectives SET acceptance_status='pending_review', updated_at=? WHERE id=?",
                (now, objective_id),
            )
            self._append_event_in_transaction(db, {
                "execution_id": latest["id"],
                "event_key": f"objective-acceptance-stale:{objective_id}:{uuid.uuid4().hex}",
                "method": "objective.acceptance_invalidated",
                "source": "thirdus_controller",
                "payload": {"objective_id": objective_id, "reason": reason,
                            "previous_status": "accepted", "acceptance_status": "pending_review",
                            "invalidated_review_event_id": expected_review_event_id},
            })
            return True

    def create_objective_with_execution(
        self,
        original_request: str,
        requirements: list[str],
        workspace: str,
        capability_id: str | None,
        *,
        investigate_on_completion: bool = False,
    ) -> tuple[Objective, Execution]:
        """Create the objective and its first execution as one durable unit."""
        now = _now()
        objective_id = f"obj-{uuid.uuid4().hex[:12]}"
        execution_id = f"exe-{uuid.uuid4().hex[:12]}"
        resolved_workspace = str(Path(workspace).resolve())
        with self._lock, self._connect() as db:
            db.execute(
                """INSERT INTO objectives
                   (id, original_request, requirements_json, workspace, status,
                    investigate_on_completion, investigation_authorized,
                    investigation_authorization_id, created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, 0, NULL, ?, ?)""",
                (objective_id, original_request, _json(requirements), resolved_workspace,
                 ObjectiveStatus.ACTIVE.value, int(investigate_on_completion), now, now),
            )
            db.execute(
                """INSERT INTO executions
                   (id, objective_id, kind, capability_id, workspace, status, created_at)
                   VALUES (?, ?, 'objective', ?, ?, ?, ?)""",
                (execution_id, objective_id, capability_id, resolved_workspace,
                 ExecutionStatus.QUEUED.value, now),
            )
        return self.get_objective(objective_id), self.get_execution(execution_id)

    def set_execution_runtime(
        self,
        execution_id: str,
        thread_id: str,
        turn_id: str | None,
        *,
        controller_session_id: str | None = None,
    ) -> None:
        with self._lock, self._connect() as db:
            now = _now()
            updated = db.execute(
                """UPDATE executions SET thread_id=?, turn_id=?, status=?, error=NULL, result=NULL,
                   completed_at=NULL, controller_session_id=COALESCE(?, controller_session_id),
                   started_at=COALESCE(started_at, ?) WHERE id=?""",
                (thread_id, turn_id, ExecutionStatus.RUNNING.value,
                 controller_session_id, now, execution_id),
            )
            if updated.rowcount != 1:
                raise KeyError(f"Unknown execution {execution_id}")
            db.execute(
                """UPDATE objectives SET status=CASE
                       WHEN EXISTS (SELECT 1 FROM decisions
                                    WHERE decisions.objective_id=objectives.id
                                      AND decisions.resolved_at IS NULL)
                       THEN ? ELSE ? END,
                   updated_at=? WHERE id=(SELECT objective_id FROM executions WHERE id=?)""",
                (ObjectiveStatus.NEEDS_DECISION.value, ObjectiveStatus.ACTIVE.value, now, execution_id),
            )
            db.execute(
                "UPDATE dispatches SET status='running', error=NULL, updated_at=? WHERE target_execution_id=?",
                (now, execution_id),
            )

    def set_execution_turn(self, execution_id: str, turn_id: str) -> None:
        with self._lock, self._connect() as db:
            db.execute("UPDATE executions SET turn_id=? WHERE id=?", (turn_id, execution_id))

    def set_execution_status(
        self,
        execution_id: str,
        status: ExecutionStatus,
        *,
        result: str | None = None,
        error: str | None = None,
        replace_result: bool = False,
        dispatch_key: str | None = None,
        dispatch_status: str | None = None,
    ) -> None:
        if (dispatch_key is None) != (dispatch_status is None):
            raise ValueError("dispatch_key and dispatch_status must be supplied together")
        with self._lock, self._connect() as db:
            self._set_execution_status_in_transaction(
                db, execution_id, status, result=result, error=error,
                dispatch_key=dispatch_key, dispatch_status=dispatch_status,
                replace_result=replace_result,
            )

    def set_execution_status_with_event(
        self,
        execution_id: str,
        status: ExecutionStatus,
        event: dict[str, Any],
        *,
        thread_id: str | None = None,
        turn_id: str | None = None,
        result: str | None = None,
        error: str | None = None,
        replace_result: bool = False,
        dispatch_key: str | None = None,
        dispatch_status: str | None = None,
    ) -> ExecutionEvent:
        """Persist the state transition and its controller receipt in one SQLite transaction."""
        if event.get("execution_id") != execution_id:
            raise ValueError("Terminal event execution_id must match the state transition")
        if (dispatch_key is None) != (dispatch_status is None):
            raise ValueError("dispatch_key and dispatch_status must be supplied together")
        with self._lock, self._connect() as db:
            event_key = event.get("event_key")
            if event.get("method") == "execution.terminal" and event_key:
                existing = db.execute(
                    "SELECT * FROM events WHERE execution_id=? AND event_key=?",
                    (execution_id, event_key),
                ).fetchone()
                if existing is not None:
                    persisted = self._event(existing)
                    old_payload = persisted.payload
                    new_payload = event.get("payload", {})
                    same_terminal_outcome = (
                        persisted.method == "execution.terminal"
                        and persisted.thread_id == event.get("thread_id")
                        and persisted.turn_id == event.get("turn_id")
                        and old_payload.get("execution_id") == execution_id
                        and old_payload.get("thread_id") == persisted.thread_id
                        and old_payload.get("turn_id") == persisted.turn_id
                        and old_payload.get("status") == status.value
                        and new_payload.get("execution_id") == execution_id
                        and new_payload.get("thread_id") == event.get("thread_id")
                        and new_payload.get("turn_id") == event.get("turn_id")
                        and new_payload.get("status") == status.value
                    )
                    if same_terminal_outcome:
                        self._set_execution_status_in_transaction(
                            db, execution_id, status, result=result, error=error,
                            dispatch_key=dispatch_key, dispatch_status=dispatch_status,
                            thread_id=thread_id, turn_id=turn_id,
                            replace_result=replace_result,
                        )
                        return persisted
            self._set_execution_status_in_transaction(
                db, execution_id, status, result=result, error=error,
                dispatch_key=dispatch_key, dispatch_status=dispatch_status,
                thread_id=thread_id, turn_id=turn_id,
                replace_result=replace_result,
            )
            return self._append_event_in_transaction(db, event)

    @staticmethod
    def _set_execution_status_in_transaction(
        db: sqlite3.Connection,
        execution_id: str,
        status: ExecutionStatus,
        *,
        result: str | None,
        error: str | None,
        dispatch_key: str | None,
        dispatch_status: str | None,
        thread_id: str | None = None,
        turn_id: str | None = None,
        replace_result: bool = False,
    ) -> None:
        terminal = status in {
            ExecutionStatus.COMPLETED,
            ExecutionStatus.FAILED,
            ExecutionStatus.INTERRUPTED,
        }
        row = db.execute("SELECT objective_id FROM executions WHERE id=?", (execution_id,)).fetchone()
        if row is None:
            raise KeyError(f"Unknown execution {execution_id}")
        db.execute(
            """UPDATE executions SET status=?,
               result=CASE WHEN ? THEN ? ELSE COALESCE(?, result) END, error=?,
               thread_id=COALESCE(?, thread_id), turn_id=COALESCE(?, turn_id),
               completed_at=CASE WHEN ? THEN COALESCE(completed_at, ?) ELSE completed_at END
               WHERE id=?""",
            (status.value, int(replace_result), result, result, error, thread_id, turn_id,
             int(terminal), _now(), execution_id),
        )
        db.execute("UPDATE objectives SET updated_at=? WHERE id=?", (_now(), row["objective_id"]))
        if dispatch_key is not None and dispatch_status is not None:
            db.execute(
                """UPDATE dispatches SET status=?, target_execution_id=?, error=?, updated_at=?
                   WHERE dispatch_key=?""",
                (dispatch_status, execution_id, error, _now(), dispatch_key),
            )
        else:
            dispatch_status_by_execution = {
                ExecutionStatus.QUEUED: "queued",
                ExecutionStatus.RUNNING: "running",
                ExecutionStatus.RECOVERABLE: "recoverable",
                ExecutionStatus.COMPLETED: "completed",
                ExecutionStatus.FAILED: "failed",
                ExecutionStatus.INTERRUPTED: "interrupted",
            }
            db.execute(
                """UPDATE dispatches SET status=?, error=?, updated_at=?
                   WHERE target_execution_id=?""",
                (dispatch_status_by_execution[status], error, _now(), execution_id),
            )

    def set_objective_status(
        self, objective_id: str, status: ObjectiveStatus, result: str | None = None
    ) -> None:
        with self._lock, self._connect() as db:
            db.execute(
                "UPDATE objectives SET status=?, result=COALESCE(?, result), updated_at=? WHERE id=?",
                (status.value, result, _now(), objective_id),
            )

    def authorize_investigation(self, objective_id: str) -> dict[str, Any]:
        with self._lock, self._connect() as db:
            row = db.execute(
                "SELECT investigate_on_completion, investigation_authorized, "
                "investigation_authorization_id FROM objectives WHERE id=?",
                             (objective_id,)).fetchone()
            if row is None:
                raise KeyError(f"Unknown objective {objective_id}")
            if not row["investigate_on_completion"]:
                raise ValueError("Objective must opt in to event-driven investigation first")
            if row["investigation_authorized"] and row["investigation_authorization_id"]:
                return {
                    "authorized": True,
                    "authorization_id": row["investigation_authorization_id"],
                    "already_authorized": True,
                }
            approved_at = _now()
            decision_id = f"dec-{uuid.uuid4().hex[:12]}"
            db.execute(
                """UPDATE objectives SET investigation_authorized=1,
                   investigation_authorization_id=?, updated_at=? WHERE id=?""",
                (decision_id, approved_at, objective_id),
            )
            db.execute(
                """INSERT INTO decisions(id, objective_id, text, created_at, resolved_at, resolution)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                (decision_id, objective_id, "Authorize Inquisition event investigation", approved_at,
                 approved_at, "Explicit authorization received through the controller interface."),
            )
        return {"authorized": True, "authorization_id": decision_id, "authorized_at": approved_at}

    def add_decision(self, objective_id: str, execution_id: str | None, text: str) -> str:
        decision_id = f"dec-{uuid.uuid4().hex[:12]}"
        with self._lock, self._connect() as db:
            db.execute(
                "INSERT INTO decisions(id, objective_id, execution_id, text, created_at) VALUES (?, ?, ?, ?, ?)",
                (decision_id, objective_id, execution_id, text, _now()),
            )
            db.execute("UPDATE objectives SET status=?, updated_at=? WHERE id=?",
                       (ObjectiveStatus.NEEDS_DECISION.value, _now(), objective_id))
        return decision_id

    def resolve_decision(self, decision_id: str, resolution: str) -> dict[str, Any]:
        with self._lock, self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT objective_id, resolved_at FROM decisions WHERE id=?", (decision_id,)).fetchone()
            if row is None:
                raise KeyError(f"Unknown decision {decision_id}")
            if row["resolved_at"] is not None:
                raise ValueError(f"Decision {decision_id} is already resolved")
            changed = db.execute(
                "UPDATE decisions SET resolved_at=?, resolution=? WHERE id=? AND resolved_at IS NULL",
                (_now(), resolution, decision_id),
            ).rowcount
            if changed != 1:
                raise ValueError(f"Decision {decision_id} is already resolved")
            pending = db.execute(
                "SELECT COUNT(*) FROM decisions WHERE objective_id=? AND resolved_at IS NULL",
                (row["objective_id"],),
            ).fetchone()[0]
            if not pending:
                db.execute("UPDATE objectives SET status=?, updated_at=? WHERE id=?",
                           (ObjectiveStatus.ACTIVE.value, _now(), row["objective_id"]))
        with self._connect() as db:
            result = db.execute("SELECT * FROM decisions WHERE id=?", (decision_id,)).fetchone()
        return dict(result)

    def claim_execution_resume(self, execution_id: str, session_id: str) -> bool:
        """Atomically claim a persisted execution before inspecting or resuming its Codex thread."""
        return self._claim_execution_operation(
            execution_id,
            session_id,
            operation="resume",
            eligible_statuses={ExecutionStatus.INTERRUPTED, ExecutionStatus.RECOVERABLE},
        )

    def claim_execution_recovery(
        self, execution_id: str, session_id: str, expected_status: ExecutionStatus
    ) -> bool:
        """Exclude explicit resume while startup reconciles persisted Codex state."""
        return self._claim_execution_operation(
            execution_id,
            session_id,
            operation="recovery",
            expected_status=expected_status,
            eligible_statuses={
                ExecutionStatus.QUEUED,
                ExecutionStatus.RUNNING,
                ExecutionStatus.RECOVERABLE,
            },
        )

    def _claim_execution_operation(
        self,
        execution_id: str,
        session_id: str,
        *,
        operation: str,
        expected_status: ExecutionStatus | None = None,
        eligible_statuses: set[ExecutionStatus],
    ) -> bool:
        with self._lock, self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            session = db.execute(
                "SELECT 1 FROM controller_sessions WHERE session_id=?", (session_id,)
            ).fetchone()
            if session is None:
                raise RuntimeError("Controller must be started before resuming an execution")
            execution = db.execute(
                "SELECT status, controller_session_id FROM executions WHERE id=?", (execution_id,)
            ).fetchone()
            if execution is None:
                raise KeyError(f"Unknown execution {execution_id}")
            owner_id = execution["controller_session_id"]
            if owner_id and owner_id != session_id:
                owner = db.execute(
                    "SELECT process_id FROM controller_sessions WHERE session_id=?", (owner_id,)
                ).fetchone()
                if owner and self._process_is_alive(int(owner["process_id"])):
                    return False
                self._settle_control_requests_for_dead_owner(
                    db, owner_id,
                    "Controller owner exited; requests were not replayed during resume.",
                )
                db.execute(
                    "UPDATE executions SET controller_session_id=NULL WHERE id=?",
                    (execution_id,),
                )
            if expected_status is not None and execution["status"] != expected_status.value:
                return False
            if execution["status"] not in {status.value for status in eligible_statuses}:
                return False
            cursor = db.execute(
                "INSERT OR IGNORE INTO execution_claims(execution_id, owner_session_id, operation, created_at) "
                "VALUES (?, ?, ?, ?)",
                (execution_id, session_id, operation, _now()),
            )
            return cursor.rowcount == 1

    def release_execution_claim(self, execution_id: str, session_id: str) -> None:
        with self._lock, self._connect() as db:
            db.execute(
                "DELETE FROM execution_claims WHERE execution_id=? AND owner_session_id=?",
                (execution_id, session_id),
            )

    def resolve_decisions(self, objective_id: str) -> None:
        with self._lock, self._connect() as db:
            db.execute(
                "UPDATE decisions SET resolved_at=? WHERE objective_id=? AND resolved_at IS NULL",
                (_now(), objective_id),
            )
            db.execute("UPDATE objectives SET updated_at=? WHERE id=?", (_now(), objective_id))

    def add_artifact(
        self,
        execution_id: str,
        path: str,
        kind: str,
        source: str,
        sha256: str | None = None,
        *,
        managed: bool = False,
    ) -> str:
        artifact_id = f"art-{uuid.uuid4().hex[:12]}"
        with self._lock, self._connect() as db:
            db.execute(
                """INSERT INTO artifacts(id, execution_id, path, kind, source, sha256, managed, captured_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                (artifact_id, execution_id, path, kind, source, sha256, int(managed), _now()),
            )
        return artifact_id

    def get_artifact(self, artifact_id: str) -> dict[str, Any]:
        with self._connect() as db:
            row = db.execute("SELECT * FROM artifacts WHERE id=?", (artifact_id,)).fetchone()
        if row is None:
            raise KeyError(f"Unknown artifact {artifact_id}")
        return dict(row)

    def append_event(self, event: dict[str, Any]) -> ExecutionEvent:
        with self._lock, self._connect() as db:
            return self._append_event_in_transaction(db, event)

    @staticmethod
    def _append_event_in_transaction(
        db: sqlite3.Connection, event: dict[str, Any]
    ) -> ExecutionEvent:
        payload = event.get("payload", {})
        payload_json = _json(payload)
        payload_sha = hashlib.sha256(payload_json.encode("utf-8")).hexdigest()
        event_key = event.get("event_key") or hashlib.sha256(
            "|".join((
                str(event.get("thread_id", "")), str(event.get("turn_id", "")),
                str(event.get("sequence", "")), str(event.get("method", "")),
                str(event.get("source", "sdk_stream")), payload_sha,
            )).encode("utf-8")
        ).hexdigest()
        values = (
            event["execution_id"], event_key, event.get("thread_id"), event.get("turn_id"),
            int(event.get("sequence", 0)), event["method"], event.get("source", "sdk_stream"),
            event.get("observed_at", _now()), payload_json, payload_sha,
        )
        db.execute(
            """INSERT OR IGNORE INTO events
               (execution_id, event_key, thread_id, turn_id, sequence, method, source,
                observed_at, payload_json, payload_sha256)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            values,
        )
        row = db.execute(
            "SELECT * FROM events WHERE execution_id=? AND event_key=?",
            (event["execution_id"], event_key),
        ).fetchone()
        if row is None:
            raise RuntimeError("Event insert did not produce a persisted event")
        if row["payload_sha256"] != payload_sha:
            raise ValueError(f"Conflicting evidence for duplicate event key {event_key}")
        return StateStore._event(row)

    def get_objective(self, objective_id: str) -> Objective:
        with self._connect() as db:
            row = db.execute("SELECT * FROM objectives WHERE id=?", (objective_id,)).fetchone()
            if row is None:
                raise KeyError(f"Unknown objective {objective_id}")
            executions = db.execute(
                "SELECT id FROM executions WHERE objective_id=? ORDER BY created_at, id", (objective_id,)
            ).fetchall()
            decisions = db.execute(
                "SELECT * FROM decisions WHERE objective_id=? ORDER BY created_at, id", (objective_id,)
            ).fetchall()
        return Objective(
            id=row["id"], original_request=row["original_request"],
            requirements=tuple(json.loads(row["requirements_json"])), workspace=row["workspace"],
            status=ObjectiveStatus(row["status"]), created_at=row["created_at"], updated_at=row["updated_at"],
            investigate_on_completion=bool(row["investigate_on_completion"]),
            investigation_authorized=bool(row["investigation_authorized"]),
            investigation_authorization_id=row["investigation_authorization_id"],
            result=row["result"],
            acceptance_required=(bool(row["acceptance_required"])
                                 if "acceptance_required" in row.keys() else False),
            acceptance_status=(row["acceptance_status"]
                               if "acceptance_status" in row.keys() else "not_required"),
            decisions=tuple(dict(item) for item in decisions),
            execution_ids=tuple(item["id"] for item in executions),
        )

    def list_objectives(self, status: str | None = None) -> list[Objective]:
        with self._connect() as db:
            rows = db.execute(
                "SELECT id FROM objectives" + (" WHERE status=?" if status else "") + " ORDER BY created_at, id",
                (status,) if status else (),
            ).fetchall()
        return [self.get_objective(row["id"]) for row in rows]

    def get_execution(self, execution_id: str) -> Execution:
        with self._connect() as db:
            row = db.execute("SELECT * FROM executions WHERE id=?", (execution_id,)).fetchone()
        if row is None:
            raise KeyError(f"Unknown execution {execution_id}")
        return self._execution(row)

    @staticmethod
    def _execution(row: sqlite3.Row) -> Execution:
        return Execution(
            id=row["id"], objective_id=row["objective_id"], thread_id=row["thread_id"],
            turn_id=row["turn_id"], capability_id=row["capability_id"], workspace=row["workspace"],
            status=ExecutionStatus(row["status"]), started_at=row["started_at"],
            completed_at=row["completed_at"], result=row["result"], error=row["error"],
            parent_execution_id=row["parent_execution_id"], kind=row["kind"],
            controller_session_id=row["controller_session_id"],
        )

    @staticmethod
    def _event(row: sqlite3.Row) -> ExecutionEvent:
        payload_json = row["payload_json"]
        expected = hashlib.sha256(payload_json.encode("utf-8")).hexdigest()
        if expected != row["payload_sha256"]:
            raise ValueError(f"Evidence integrity mismatch for event {row['id']}")
        return ExecutionEvent(
            id=row["id"], execution_id=row["execution_id"], thread_id=row["thread_id"],
            turn_id=row["turn_id"], sequence=row["sequence"], method=row["method"],
            source=row["source"], observed_at=row["observed_at"],
            payload=json.loads(payload_json), payload_sha256=row["payload_sha256"],
        )

    def list_events(
        self, execution_id: str, after_id: int = 0, limit: int = 100,
    ) -> list[ExecutionEvent]:
        if limit < 1 or limit > 1000:
            raise ValueError("Evidence page size must be between 1 and 1000")
        return list(self.iter_events(
            execution_id,
            after_id=after_id,
            limit=limit,
            max_total_payload_bytes=_MAX_EVENT_PAGE_PAYLOAD_BYTES,
        ))

    def latest_objective_event(self, objective_id: str, method: str) -> ExecutionEvent | None:
        """Read and verify only the latest matching objective event."""
        with self._connect() as db:
            row = db.execute(
                """SELECT ev.id, ev.execution_id, ev.thread_id, ev.turn_id, ev.sequence,
                          ev.method, ev.source, ev.observed_at, ev.payload_sha256,
                          length(CAST(ev.payload_json AS BLOB)) AS payload_bytes
                   FROM events ev JOIN executions ex ON ex.id=ev.execution_id
                   WHERE ex.objective_id=? AND ev.method=? ORDER BY ev.id DESC LIMIT 1""",
                (objective_id, method),
            ).fetchone()
            if row is None:
                return None
            if row["payload_bytes"] > _MAX_EVENT_PAYLOAD_BYTES:
                raise EventReadError(
                    row["id"],
                    f"Evidence event {row['id']} exceeds the latest-event payload limit"
                )
            payload_row = db.execute(
                "SELECT payload_json FROM events WHERE id=?", (row["id"],)
            ).fetchone()
            if payload_row is None:
                raise EventReadError(
                    row["id"], f"Evidence event {row['id']} disappeared during objective lookup"
                )
            event_row = dict(row)
            event_row["payload_json"] = payload_row["payload_json"]
            try:
                return self._event(event_row)
            except ValueError as exc:
                raise EventReadError(row["id"], str(exc)) from exc

    def iter_events(
        self, execution_id: str, *,
        after_id: int = 0,
        limit: int | None = None,
        max_payload_field_bytes: int | Callable[[], int] | None = None,
        max_total_payload_bytes: int | None = None,
    ) -> Iterator[ExecutionEvent]:
        """Yield integrity-checked events one at a time, optionally bounding each payload."""
        if limit is not None and (limit < 1 or limit > 1000):
            raise ValueError("Evidence page size must be between 1 and 1000")
        if max_total_payload_bytes is not None and max_total_payload_bytes < 1:
            raise ValueError("Evidence page has no remaining payload budget")
        with self._connect() as db:
            query = """SELECT id, execution_id, thread_id, turn_id, sequence, method, source,
                              observed_at, payload_sha256,
                              length(CAST(payload_json AS BLOB)) AS payload_bytes
                       FROM events WHERE execution_id=? AND id>? ORDER BY id"""
            parameters: tuple[Any, ...] = (execution_id, after_id)
            if limit is not None:
                query += " LIMIT ?"
                parameters += (limit,)
            cursor = db.execute(query, parameters)
            total_payload_bytes = 0
            for row in cursor:
                if (max_total_payload_bytes is not None
                        and total_payload_bytes + row["payload_bytes"] > max_total_payload_bytes):
                    raise ValueError(
                        f"Evidence page exceeds its payload limit at event {row['id']}"
                    )
                total_payload_bytes += row["payload_bytes"]
                payload_limit = (
                    max_payload_field_bytes() if callable(max_payload_field_bytes)
                    else max_payload_field_bytes
                )
                if payload_limit is not None:
                    if payload_limit < 0:
                        raise ValueError("Evidence package has no remaining payload budget")
                    if row["payload_bytes"] > payload_limit:
                        raise ValueError(
                            f"Evidence event {row['id']} exceeds the review package event payload limit"
                        )
                payload_row = db.execute(
                    "SELECT payload_json FROM events WHERE id=?", (row["id"],)
                ).fetchone()
                if payload_row is None:
                    raise ValueError(f"Evidence event {row['id']} disappeared during package creation")
                payload_json = payload_row["payload_json"]
                if (payload_limit is not None
                        and len(payload_json.encode("utf-8")) > payload_limit):
                    raise ValueError(
                        f"Evidence event {row['id']} exceeds the review package event payload limit"
                    )
                event_row = dict(row)
                event_row["payload_json"] = payload_json
                yield self._event(event_row)

    def iter_event_manifest(
        self, execution_id: str, *, max_payload_bytes: int | None = None
    ) -> Iterator[dict[str, Any]]:
        """Yield integrity-checked event metadata without decoding or retaining payload histories."""
        with self._connect() as db:
            cursor = db.execute(
                """SELECT id, execution_id, thread_id, turn_id, sequence, method, source,
                          observed_at, payload_sha256, length(CAST(payload_json AS BLOB)) AS payload_bytes
                   FROM events WHERE execution_id=? ORDER BY id""",
                (execution_id,),
            )
            for row in cursor:
                payload_limit = _MAX_EVENT_PAYLOAD_BYTES if max_payload_bytes is None else max_payload_bytes
                if row["payload_bytes"] > payload_limit:
                    raise ValueError(
                        f"Evidence event {row['id']} exceeds the review package event payload limit"
                    )
                payload_row = db.execute(
                    "SELECT payload_json FROM events WHERE id=?", (row["id"],)
                ).fetchone()
                if payload_row is None:
                    raise ValueError(f"Evidence event {row['id']} disappeared during review snapshot")
                payload_json = payload_row["payload_json"]
                if len(payload_json.encode("utf-8")) > payload_limit:
                    raise ValueError(
                        f"Evidence event {row['id']} exceeds the review package event payload limit"
                    )
                if hashlib.sha256(payload_json.encode("utf-8")).hexdigest() != row["payload_sha256"]:
                    raise ValueError(f"Evidence integrity mismatch for event {row['id']}")
                yield {
                    "id": row["id"], "execution_id": row["execution_id"],
                    "thread_id": row["thread_id"], "turn_id": row["turn_id"],
                    "sequence": row["sequence"], "method": row["method"],
                    "source": row["source"], "observed_at": row["observed_at"],
                    "payload_sha256": row["payload_sha256"],
                }

    def has_persisted_agent_message(
        self, execution_id: str, thread_id: str, turn_id: str, text: str
    ) -> bool:
        """Check a specific completed child turn without depending on page position."""
        with self._connect() as db:
            rows = db.execute(
                """SELECT payload_json, payload_sha256 FROM events
                   WHERE execution_id=? AND thread_id=? AND turn_id=? ORDER BY id""",
                (execution_id, thread_id, turn_id),
            ).fetchall()
        for row in rows:
            payload_json = row["payload_json"]
            if hashlib.sha256(payload_json.encode("utf-8")).hexdigest() != row["payload_sha256"]:
                raise ValueError("Persisted reviewer event failed its SHA-256 integrity check")
            item = json.loads(payload_json).get("item", {})
            if item.get("type") == "agentMessage" and item.get("text") == text:
                return True
        return False

    def get_event(self, event_id: int) -> ExecutionEvent:
        with self._connect() as db:
            row = db.execute("SELECT * FROM events WHERE id=?", (event_id,)).fetchone()
        if row is None:
            raise KeyError(f"Unknown event {event_id}")
        return self._event(row)

    def list_artifacts(self, execution_id: str, *, include_deletions: bool = False) -> list[dict[str, Any]]:
        with self._connect() as db:
            sql = "SELECT * FROM artifacts WHERE execution_id=?"
            if not include_deletions:
                sql += " AND lower(kind)!='delete'"
            sql += " ORDER BY captured_at, id"
            rows = db.execute(sql, (execution_id,)).fetchall()
        return [dict(row) for row in rows]

    def iter_artifacts(
        self, execution_id: str, *, include_deletions: bool = False, page_size: int = 100
    ) -> Iterator[dict[str, Any]]:
        """Yield artifact history in small ordered pages for bounded review snapshots."""
        if page_size < 1 or page_size > 1000:
            raise ValueError("Artifact page size must be between 1 and 1000")
        with self._connect() as db:
            sql = "SELECT * FROM artifacts WHERE execution_id=?"
            if not include_deletions:
                sql += " AND lower(kind)!='delete'"
            sql += " ORDER BY captured_at, id"
            cursor = db.execute(sql, (execution_id,))
            while rows := cursor.fetchmany(page_size):
                for row in rows:
                    yield dict(row)

    def list_executions(self, objective_id: str) -> list[Execution]:
        with self._connect() as db:
            rows = db.execute("SELECT * FROM executions WHERE objective_id=? ORDER BY created_at, id",
                              (objective_id,)).fetchall()
        return [self._execution(row) for row in rows]

    def all_executions(self) -> list[Execution]:
        with self._connect() as db:
            rows = db.execute("SELECT * FROM executions ORDER BY created_at, id").fetchall()
        return [self._execution(row) for row in rows]

    def active_executions(self) -> list[Execution]:
        with self._connect() as db:
            rows = db.execute("SELECT * FROM executions WHERE status IN (?, ?, ?) ORDER BY created_at",
                              (ExecutionStatus.QUEUED.value, ExecutionStatus.RUNNING.value,
                               ExecutionStatus.RECOVERABLE.value)).fetchall()
        return [self._execution(row) for row in rows]

    def claim_dispatch(
        self,
        dispatch_key: str,
        event_id: int,
        capability_id: str,
        *,
        source_execution_id: str,
        trigger: str,
    ) -> bool:
        now = _now()
        with self._lock, self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            cursor = db.execute(
                """INSERT OR IGNORE INTO dispatches
                   (dispatch_key, source_event_id, source_execution_id, capability_id, trigger,
                    status, created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, 'claimed', ?, ?)""",
                (dispatch_key, event_id, source_execution_id, capability_id, trigger, now, now),
            )
            if cursor.rowcount == 1:
                return True
            row = db.execute(
                "SELECT status, target_execution_id FROM dispatches WHERE dispatch_key=?",
                (dispatch_key,),
            ).fetchone()
            if row is None or row["status"] != "blocked":
                return False
            target_id = row["target_execution_id"]
            if target_id:
                target = db.execute(
                    "SELECT status, thread_id FROM executions WHERE id=?", (target_id,)
                ).fetchone()
                if target is None:
                    db.execute(
                        "UPDATE dispatches SET target_execution_id=NULL WHERE dispatch_key=?",
                        (dispatch_key,),
                    )
                elif target["thread_id"] is not None:
                    return False
                else:
                    db.execute(
                        "UPDATE executions SET status=?, error=NULL WHERE id=?",
                        (ExecutionStatus.QUEUED.value, target_id),
                    )
                    db.execute(
                        "UPDATE objectives SET updated_at=? WHERE id=(SELECT objective_id FROM executions WHERE id=?)",
                        (now, target_id),
                    )
            db.execute(
                "UPDATE dispatches SET status='claimed', error=NULL, updated_at=? WHERE dispatch_key=?",
                (now, dispatch_key),
            )
            return True

    def block_dispatch(self, dispatch_key: str, error: str) -> None:
        """Block one route and release any never-started queued target for a safe retry."""
        now = _now()
        with self._lock, self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT target_execution_id FROM dispatches WHERE dispatch_key=?", (dispatch_key,)
            ).fetchone()
            if row is None:
                raise KeyError(f"Unknown dispatch {dispatch_key}")
            db.execute(
                "UPDATE dispatches SET status='blocked', error=?, updated_at=? WHERE dispatch_key=?",
                (error, now, dispatch_key),
            )
            if row["target_execution_id"]:
                target_id = row["target_execution_id"]
                changed = db.execute(
                    """UPDATE executions SET status=?, error=?
                       WHERE id=? AND thread_id IS NULL AND status=?""",
                    (ExecutionStatus.RECOVERABLE.value, error, target_id,
                     ExecutionStatus.QUEUED.value),
                ).rowcount
                if changed:
                    db.execute(
                        "UPDATE objectives SET updated_at=? WHERE id=(SELECT objective_id FROM executions WHERE id=?)",
                        (now, target_id),
                    )

    def create_dispatched_execution(
        self,
        dispatch_key: str,
        objective_id: str,
        source_execution_id: str,
        capability_id: str,
        workspace: str,
    ) -> Execution:
        with self._lock, self._connect() as db:
            row = db.execute("SELECT target_execution_id FROM dispatches WHERE dispatch_key=?",
                             (dispatch_key,)).fetchone()
            if row is None:
                raise KeyError(f"Unknown dispatch {dispatch_key}")
            if row["target_execution_id"]:
                return self.get_execution(row["target_execution_id"])
            execution_id = f"exe-{uuid.uuid4().hex[:12]}"
            now = _now()
            db.execute(
                """INSERT INTO executions(id, objective_id, parent_execution_id, kind, capability_id,
                   workspace, status, created_at) VALUES (?, ?, ?, 'investigation', ?, ?, ?, ?)""",
                (execution_id, objective_id, source_execution_id, capability_id, str(Path(workspace).resolve()),
                 ExecutionStatus.QUEUED.value, now),
            )
            db.execute("UPDATE dispatches SET target_execution_id=?, status='queued', updated_at=? WHERE dispatch_key=?",
                       (execution_id, now, dispatch_key))
        return self.get_execution(execution_id)

    def set_dispatch(
        self, dispatch_key: str, status: str, *, target_execution_id: str | None = None, error: str | None = None
    ) -> None:
        with self._lock, self._connect() as db:
            db.execute(
                """UPDATE dispatches SET status=?, target_execution_id=COALESCE(?, target_execution_id),
                   error=?, updated_at=? WHERE dispatch_key=?""",
                (status, target_execution_id, error, _now(), dispatch_key),
            )

    @staticmethod
    def _process_is_alive(process_id: int) -> bool:
        if process_id <= 0:
            return False
        if os.name == "nt":
            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            kernel32.OpenProcess.argtypes = (ctypes.c_ulong, ctypes.c_int, ctypes.c_ulong)
            kernel32.OpenProcess.restype = ctypes.c_void_p
            kernel32.WaitForSingleObject.argtypes = (ctypes.c_void_p, ctypes.c_ulong)
            kernel32.WaitForSingleObject.restype = ctypes.c_ulong
            kernel32.CloseHandle.argtypes = (ctypes.c_void_p,)
            kernel32.CloseHandle.restype = ctypes.c_int
            synchronize = 0x00100000
            handle = kernel32.OpenProcess(synchronize, 0, process_id)
            if not handle:
                # Access denied can still mean a protected live process. Treat
                # uncertainty as live so startup never recovers work unsafely.
                return ctypes.get_last_error() != 87  # ERROR_INVALID_PARAMETER means no such PID.
            try:
                return kernel32.WaitForSingleObject(handle, 0) == 0x00000102  # WAIT_TIMEOUT
            finally:
                kernel32.CloseHandle(handle)
        try:
            os.kill(process_id, 0)
        except PermissionError:
            return True
        except OSError:
            return False
        return True

    def controller_session_is_alive(self, session_id: str | None) -> bool:
        if not session_id:
            return False
        with self._connect() as db:
            row = db.execute(
                "SELECT process_id FROM controller_sessions WHERE session_id=?", (session_id,)
            ).fetchone()
        return bool(row and self._process_is_alive(int(row["process_id"])))

    def retire_dead_controller_session(self, session_id: str, reason: str) -> bool:
        """Remove a confirmed-dead owner and settle its undelivered control requests."""
        with self._lock, self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT process_id FROM controller_sessions WHERE session_id=?", (session_id,)
            ).fetchone()
            if row is None:
                return True
            if self._process_is_alive(int(row["process_id"])):
                return False
            self._settle_control_requests_for_dead_owner(db, session_id, reason)
            db.execute("DELETE FROM controller_sessions WHERE session_id=?", (session_id,))
            return True

    @staticmethod
    def _settle_control_requests_for_dead_owner(
        db: sqlite3.Connection, session_id: str, reason: str
    ) -> None:
        db.execute(
            """UPDATE control_requests
               SET status=CASE WHEN status='claimed' THEN 'ambiguous' ELSE 'failed' END,
                   error=?, updated_at=?
               WHERE owner_session_id=? AND status IN ('pending','claimed')""",
            (reason, _now(), session_id),
        )

    def enqueue_control_request(
        self, execution_id: str, action: str, payload: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        if action not in {"message", "interrupt"}:
            raise ValueError(f"Unsupported controller request action: {action}")
        payload = payload or {}
        request_id = f"req-{uuid.uuid4().hex[:16]}"
        with self._lock, self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            execution = db.execute(
                "SELECT status, thread_id, turn_id, controller_session_id FROM executions WHERE id=?",
                (execution_id,),
            ).fetchone()
            if execution is None:
                raise KeyError(f"Unknown execution {execution_id}")
            if execution["status"] != ExecutionStatus.RUNNING.value:
                raise RuntimeError(f"Execution {execution_id} is not actively running")
            if not execution["thread_id"] or not execution["turn_id"]:
                raise RuntimeError(f"Execution {execution_id} has no current thread/turn to control")
            owner_id = execution["controller_session_id"]
            owner = db.execute(
                "SELECT process_id FROM controller_sessions WHERE session_id=?", (owner_id,)
            ).fetchone() if owner_id else None
            if owner is None or not self._process_is_alive(int(owner["process_id"])):
                if owner_id:
                    self._settle_control_requests_for_dead_owner(
                        db, owner_id, "The controller process exited before the request was delivered."
                    )
                raise RuntimeError(
                    f"Execution {execution_id} has no live SDK-owning controller; reconcile or resume it first"
                )
            now = _now()
            db.execute(
                """INSERT INTO control_requests
                   (request_id, execution_id, owner_session_id, action, thread_id, turn_id,
                    payload_json, status, created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?)""",
                (request_id, execution_id, owner_id, action, execution["thread_id"],
                 execution["turn_id"], _json(payload), now, now),
            )
            row = db.execute(
                "SELECT * FROM control_requests WHERE request_id=?", (request_id,)
            ).fetchone()
        return self._control_request(row)

    def claim_control_requests(self, owner_session_id: str) -> list[dict[str, Any]]:
        with self._lock, self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            rows = db.execute(
                """SELECT * FROM control_requests WHERE owner_session_id=? AND status='pending'
                   ORDER BY created_at, request_id""",
                (owner_session_id,),
            ).fetchall()
            claimed: list[dict[str, Any]] = []
            for row in rows:
                changed = db.execute(
                    "UPDATE control_requests SET status='claimed', updated_at=? "
                    "WHERE request_id=? AND status='pending'",
                    (_now(), row["request_id"]),
                ).rowcount
                if changed:
                    current = db.execute(
                        "SELECT * FROM control_requests WHERE request_id=?", (row["request_id"],)
                    ).fetchone()
                    claimed.append(self._control_request(current))
            return claimed

    def complete_control_request(
        self,
        request_id: str,
        status: str,
        *,
        result: dict[str, Any] | None = None,
        error: str | None = None,
    ) -> None:
        if status not in {"delivered", "failed", "ambiguous"}:
            raise ValueError(f"Invalid controller request completion status: {status}")
        with self._lock, self._connect() as db:
            changed = db.execute(
                """UPDATE control_requests SET status=?, result_json=?, error=?, updated_at=?
                   WHERE request_id=? AND status='claimed'""",
                (status, _json(result) if result is not None else None, error,
                 _now(), request_id),
            ).rowcount
            if changed != 1:
                raise RuntimeError(f"Controller request {request_id} is no longer claimed")

    def get_control_request(self, request_id: str) -> dict[str, Any]:
        with self._connect() as db:
            row = db.execute(
                "SELECT * FROM control_requests WHERE request_id=?", (request_id,)
            ).fetchone()
        if row is None:
            raise KeyError(f"Unknown controller request {request_id}")
        return self._control_request(row)

    @staticmethod
    def _control_request(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "request_id": row["request_id"],
            "execution_id": row["execution_id"],
            "owner_session_id": row["owner_session_id"],
            "action": row["action"],
            "thread_id": row["thread_id"],
            "turn_id": row["turn_id"],
            "payload": json.loads(row["payload_json"]),
            "status": row["status"],
            "result": json.loads(row["result_json"]) if row["result_json"] else None,
            "error": row["error"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def register_controller_session(self, session_id: str, process_id: int) -> bool:
        """Register this process and report whether it may reconcile shared executions."""
        with self._lock, self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            rows = db.execute(
                "SELECT session_id, process_id FROM controller_sessions"
            ).fetchall()
            live_controller_session = False
            for row in rows:
                existing_id = row["session_id"]
                existing_pid = int(row["process_id"])
                if existing_id == session_id:
                    continue
                if self._process_is_alive(existing_pid):
                    live_controller_session = True
                else:
                    self._settle_control_requests_for_dead_owner(
                        db, existing_id,
                        "Controller owner exited before acknowledging this request; claimed actions are ambiguous.",
                    )
                    db.execute("DELETE FROM controller_sessions WHERE session_id=?", (existing_id,))
            db.execute(
                "INSERT OR REPLACE INTO controller_sessions(session_id, process_id, created_at) VALUES (?, ?, ?)",
                (session_id, process_id, _now()),
            )
            return not live_controller_session

    def unregister_controller_session(self, session_id: str) -> None:
        with self._lock, self._connect() as db:
            self._settle_control_requests_for_dead_owner(
                db, session_id, "Controller owner stopped before delivering this request."
            )
            db.execute("DELETE FROM controller_sessions WHERE session_id=?", (session_id,))

    def list_dispatches(self, objective_id: str) -> list[dict[str, Any]]:
        with self._connect() as db:
            rows = db.execute(
                """SELECT d.* FROM dispatches d JOIN executions e ON e.id=d.source_execution_id
                   WHERE e.objective_id=? ORDER BY d.created_at, d.dispatch_key""", (objective_id,)
            ).fetchall()
        return [dict(row) for row in rows]

    def all_dispatches(self) -> list[dict[str, Any]]:
        with self._connect() as db:
            rows = db.execute("SELECT * FROM dispatches ORDER BY created_at, dispatch_key").fetchall()
        return [dict(row) for row in rows]

    def purge_obsolete(self, older_than: str) -> dict[str, int]:
        """Delete expired terminal objectives only when no decision or investigation is pending."""
        deleted_objectives: list[str] = []
        managed_files: list[tuple[str, str, str]] = []
        with self._lock, self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            rows = db.execute(
                """SELECT o.id FROM objectives o
                   WHERE o.updated_at < ?
                     AND o.status IN (?, ?, ?)
                     AND NOT EXISTS (SELECT 1 FROM decisions d WHERE d.objective_id=o.id AND d.resolved_at IS NULL)
                     AND NOT EXISTS (SELECT 1 FROM executions e WHERE e.objective_id=o.id
                       AND e.status IN (?, ?, ?))
                     AND NOT EXISTS (SELECT 1 FROM dispatches d JOIN executions e
                       ON e.id=d.source_execution_id WHERE e.objective_id=o.id
                       AND d.status IN ('claimed','queued','running','recoverable','ambiguous','blocked'))""",
                (older_than, ObjectiveStatus.COMPLETED.value, ObjectiveStatus.FAILED.value,
                 ObjectiveStatus.INTERRUPTED.value, ExecutionStatus.QUEUED.value,
                 ExecutionStatus.RUNNING.value, ExecutionStatus.RECOVERABLE.value),
            ).fetchall()
            deleted_objectives = [row["id"] for row in rows]
            if deleted_objectives:
                marks = ",".join("?" for _ in deleted_objectives)
                managed_files = [
                    (item["path"], item["sha256"], item["workspace"])
                    for item in db.execute(
                        f"""SELECT a.path, a.sha256, o.workspace FROM artifacts a
                            JOIN executions e ON e.id=a.execution_id
                            JOIN objectives o ON o.id=e.objective_id
                            WHERE a.managed=1 AND o.id IN ({marks})""",
                        deleted_objectives,
                    ).fetchall()
                ]
            db.executemany("DELETE FROM objectives WHERE id=?", ((item,) for item in deleted_objectives))
            db.commit()
        removed_files = 0
        preserved_modified_files = 0
        for raw_path, expected_sha, workspace in managed_files:
            path = Path(raw_path)
            try:
                workspace_root = Path(workspace).resolve(strict=True)
                managed_root = workspace_root / ".imperium-thirdus" / "evidence"
                managed_root.resolve(strict=True).relative_to(workspace_root)
                if managed_root.is_symlink():
                    raise ValueError("Managed evidence root is a symlink")
                resolved = path.resolve(strict=True)
                resolved.relative_to(managed_root.resolve(strict=True))
            except (OSError, ValueError):
                preserved_modified_files += 1
                continue
            if not expected_sha or not resolved.is_file():
                preserved_modified_files += 1
                continue
            actual_sha = hashlib.sha256(resolved.read_bytes()).hexdigest()
            if actual_sha != expected_sha:
                preserved_modified_files += 1
                continue
            resolved.unlink()
            removed_files += 1
        return {
            "objectives": len(deleted_objectives),
            "managed_artifacts": removed_files,
            "preserved_modified_artifacts": preserved_modified_files,
            "retained_active_or_pending": self.count_protected_records(),
        }

    def count_protected_records(self) -> int:
        with self._connect() as db:
            row = db.execute(
                """SELECT COUNT(*) FROM objectives o WHERE
                   o.status IN (?, ?) OR
                   EXISTS (SELECT 1 FROM decisions d WHERE d.objective_id=o.id AND d.resolved_at IS NULL) OR
                   EXISTS (SELECT 1 FROM executions e WHERE e.objective_id=o.id
                     AND e.status IN (?, ?, ?)) OR
                   EXISTS (SELECT 1 FROM dispatches d JOIN executions e ON e.id=d.source_execution_id
                     WHERE e.objective_id=o.id AND d.status IN ('claimed','queued','running','recoverable','ambiguous','blocked'))""",
                (ObjectiveStatus.ACTIVE.value, ObjectiveStatus.NEEDS_DECISION.value,
                 ExecutionStatus.QUEUED.value, ExecutionStatus.RUNNING.value,
                 ExecutionStatus.RECOVERABLE.value),
            ).fetchone()
        return int(row[0])
