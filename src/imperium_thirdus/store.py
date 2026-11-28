"""SQLite persistence for objectives, executions, evidence, decisions, and dispatches."""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sqlite3
from threading import RLock
from typing import Any
import uuid

from .domain import Execution, ExecutionEvent, ExecutionStatus, Objective, ObjectiveStatus


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)


class StateStore:
    """Durable store with transactionally unique event-dispatch claims."""

    def __init__(self, database: Path) -> None:
        self.database = Path(database).expanduser().resolve()
        self.database.parent.mkdir(parents=True, exist_ok=True)
        self._lock = RLock()
        self._initialize()

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.database, timeout=15, isolation_level=None)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute("PRAGMA busy_timeout = 15000")
        return connection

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
                    contract_id TEXT,
                    contract_approved INTEGER NOT NULL DEFAULT 0,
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
                PRAGMA user_version = 1;
                """
            )

    def create_objective(
        self,
        original_request: str,
        requirements: list[str],
        workspace: str,
        *,
        investigate_on_completion: bool = False,
        contract_id: str | None = None,
        contract_approved: bool = False,
    ) -> Objective:
        now = _now()
        objective_id = f"obj-{uuid.uuid4().hex[:12]}"
        with self._lock, self._connect() as db:
            db.execute(
                """INSERT INTO objectives
                   (id, original_request, requirements_json, workspace, status,
                    investigate_on_completion, contract_id, contract_approved, created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (objective_id, original_request, _json(requirements), str(Path(workspace).resolve()),
                 ObjectiveStatus.ACTIVE.value, int(investigate_on_completion), contract_id,
                 int(contract_approved), now, now),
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

    def set_execution_runtime(self, execution_id: str, thread_id: str, turn_id: str | None) -> None:
        with self._lock, self._connect() as db:
            db.execute(
                "UPDATE executions SET thread_id=?, turn_id=?, status=?, started_at=COALESCE(started_at, ?) WHERE id=?",
                (thread_id, turn_id, ExecutionStatus.RUNNING.value, _now(), execution_id),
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
    ) -> None:
        terminal = status in {
            ExecutionStatus.COMPLETED,
            ExecutionStatus.FAILED,
            ExecutionStatus.INTERRUPTED,
        }
        with self._lock, self._connect() as db:
            row = db.execute("SELECT objective_id FROM executions WHERE id=?", (execution_id,)).fetchone()
            if row is None:
                raise KeyError(f"Unknown execution {execution_id}")
            db.execute(
                """UPDATE executions SET status=?, result=COALESCE(?, result), error=?,
                   completed_at=CASE WHEN ? THEN COALESCE(completed_at, ?) ELSE completed_at END
                   WHERE id=?""",
                (status.value, result, error, int(terminal), _now(), execution_id),
            )
            db.execute("UPDATE objectives SET updated_at=? WHERE id=?", (_now(), row["objective_id"]))

    def set_objective_status(
        self, objective_id: str, status: ObjectiveStatus, result: str | None = None
    ) -> None:
        with self._lock, self._connect() as db:
            db.execute(
                "UPDATE objectives SET status=?, result=COALESCE(?, result), updated_at=? WHERE id=?",
                (status.value, result, _now(), objective_id),
            )

    def approve_contract(self, objective_id: str) -> dict[str, Any]:
        with self._lock, self._connect() as db:
            row = db.execute("SELECT contract_id, requirements_json FROM objectives WHERE id=?",
                             (objective_id,)).fetchone()
            if row is None:
                raise KeyError(f"Unknown objective {objective_id}")
            if not json.loads(row["requirements_json"]):
                raise ValueError("A contract cannot be approved without at least one requirement")
            contract_id = row["contract_id"] or f"contract-{uuid.uuid4().hex[:12]}"
            approved_at = _now()
            db.execute("""UPDATE objectives SET contract_id=?, contract_approved=1, updated_at=?
                           WHERE id=?""", (contract_id, approved_at, objective_id))
            decision_id = f"dec-{uuid.uuid4().hex[:12]}"
            db.execute(
                """INSERT INTO decisions(id, objective_id, text, created_at, resolved_at, resolution)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                (decision_id, objective_id, f"Approve contract {contract_id}", approved_at,
                 approved_at, "Explicit approval received through the controller interface."),
            )
        return {"contract_id": contract_id, "approved": True, "approved_at": approved_at,
                "decision_id": decision_id}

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
            row = db.execute("SELECT objective_id, resolved_at FROM decisions WHERE id=?", (decision_id,)).fetchone()
            if row is None:
                raise KeyError(f"Unknown decision {decision_id}")
            if row["resolved_at"] is not None:
                raise ValueError(f"Decision {decision_id} is already resolved")
            db.execute("UPDATE decisions SET resolved_at=?, resolution=? WHERE id=?",
                       (_now(), resolution, decision_id))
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

    def append_event(self, event: dict[str, Any]) -> ExecutionEvent:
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
        with self._lock, self._connect() as db:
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
            if row["payload_sha256"] != payload_sha:
                raise ValueError(f"Conflicting evidence for duplicate event key {event_key}")
            return self._event(row)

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
            contract_id=row["contract_id"], contract_approved=bool(row["contract_approved"]),
            result=row["result"], decisions=tuple(dict(item) for item in decisions),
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

    def list_events(self, execution_id: str, after_id: int = 0, limit: int = 100) -> list[ExecutionEvent]:
        if limit < 1 or limit > 1000:
            raise ValueError("Evidence page size must be between 1 and 1000")
        with self._connect() as db:
            rows = db.execute(
                "SELECT * FROM events WHERE execution_id=? AND id>? ORDER BY id LIMIT ?",
                (execution_id, after_id, limit),
            ).fetchall()
        return [self._event(row) for row in rows]

    def get_event(self, event_id: int) -> ExecutionEvent:
        with self._connect() as db:
            row = db.execute("SELECT * FROM events WHERE id=?", (event_id,)).fetchone()
        if row is None:
            raise KeyError(f"Unknown event {event_id}")
        return self._event(row)

    def list_artifacts(self, execution_id: str) -> list[dict[str, Any]]:
        with self._connect() as db:
            rows = db.execute("SELECT * FROM artifacts WHERE execution_id=? ORDER BY captured_at, id",
                              (execution_id,)).fetchall()
        return [dict(row) for row in rows]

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
            rows = db.execute("SELECT * FROM executions WHERE status IN (?, ?) ORDER BY created_at",
                              (ExecutionStatus.QUEUED.value, ExecutionStatus.RUNNING.value)).fetchall()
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
            cursor = db.execute(
                """INSERT OR IGNORE INTO dispatches
                   (dispatch_key, source_event_id, source_execution_id, capability_id, trigger,
                    status, created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, 'claimed', ?, ?)""",
                (dispatch_key, event_id, source_execution_id, capability_id, trigger, now, now),
            )
        return cursor.rowcount == 1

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
