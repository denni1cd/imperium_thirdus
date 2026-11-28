from __future__ import annotations

import asyncio
from contextlib import redirect_stdout
import hashlib
from io import StringIO
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest

from imperium_thirdus.context import (
    build_investigation_assignment,
)
from imperium_thirdus.codex_runtime import (
    CodexRuntime,
    RuntimeThread,
    RuntimeTurn,
    _codex_config_for_platform,
)
from imperium_thirdus.controller import ThirdusController
from imperium_thirdus.domain import Capability, Execution, ExecutionStatus, ObjectiveStatus
from imperium_thirdus.event_dispatch import EventDispatcher
from imperium_thirdus.cli import _load_event_rules, _status, build_parser
from imperium_thirdus.store import StateStore


class FakeRuntime:
    def __init__(self) -> None:
        self.closed = False
        self.interrupt_calls: list[tuple[str, str]] = []
        self.inspected: list[str] = []

    async def close(self) -> None:
        self.closed = True

    async def interrupt(self, thread_id: str, turn_id: str) -> None:
        self.interrupt_calls.append((thread_id, turn_id))

    async def inspect_thread(self, thread_id: str) -> dict[str, object]:
        self.inspected.append(thread_id)
        return {
            "status": "in_progress",
            "turns": [{"id": "turn-1", "status": "in_progress"}],
            "events": [],
        }


class FakeRegistry:
    def __init__(self, capability: Capability) -> None:
        self.capability = capability

    async def select(self, _workspace: str, capability_id: str) -> Capability:
        if capability_id != self.capability.id:
            raise LookupError(capability_id)
        return self.capability


class FakeExecutor:
    def __init__(self) -> None:
        self.calls: list[dict[str, object]] = []

    async def start_investigation(self, **kwargs: object) -> None:
        self.calls.append(kwargs)


class GatedRuntime(FakeRuntime):
    def __init__(self) -> None:
        super().__init__()
        self.next_id = 0
        self.started: dict[str, asyncio.Event] = {}
        self.release: dict[str, asyncio.Event] = {}
        self.messages: list[tuple[str, str, str]] = []

    async def create_thread(self, _cwd: Path) -> RuntimeThread:
        self.next_id += 1
        thread_id = f"thread-{self.next_id}"
        return RuntimeThread(thread_id, None)

    async def begin_turn(self, thread: RuntimeThread, _prompt: str, _capability=None) -> RuntimeTurn:
        turn_id = f"turn-{thread.id}"
        self.started[turn_id] = asyncio.Event()
        self.release[turn_id] = asyncio.Event()
        return RuntimeTurn(thread.id, turn_id, None)

    async def stream(self, turn: RuntimeTurn):
        self.started[turn.turn_id].set()
        await self.release[turn.turn_id].wait()
        yield {
            "thread_id": turn.thread_id,
            "turn_id": turn.turn_id,
            "sequence": 1,
            "method": "turn/completed",
            "source": "sdk_stream",
            "payload": {"turn": {"status": "completed"}},
        }

    async def message(self, thread_id: str, turn_id: str, text: str) -> None:
        self.messages.append((thread_id, turn_id, text))


class ThirdusStoreTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.store = StateStore(self.root / "state.sqlite3")

    def tearDown(self) -> None:
        self.temp.cleanup()

    def test_read_only_store_reads_existing_state_without_initialization_or_writes(self) -> None:
        objective = self.store.create_objective("request", ["criterion"], str(self.root))
        read_only = StateStore(self.store.database, read_only=True)

        self.assertTrue(read_only.read_only)
        self.assertEqual(read_only.get_objective(objective.id).original_request, "request")
        with self.assertRaisesRegex(sqlite3.OperationalError, "readonly"):
            read_only.create_objective("forbidden", [], str(self.root))

    def test_read_only_store_does_not_create_a_missing_database(self) -> None:
        missing = self.root / "absent" / "state.sqlite3"
        with self.assertRaisesRegex(FileNotFoundError, "does not exist"):
            StateStore(missing, read_only=True)
        self.assertFalse(missing.exists())
        self.assertFalse(missing.parent.exists())

    def test_event_deduplication_and_payload_integrity(self) -> None:
        objective = self.store.create_objective("request", ["criterion"], str(self.root))
        execution = self.store.create_execution(objective.id, str(self.root), None)
        value = {
            "execution_id": execution.id,
            "event_key": "sdk:thread:turn:item",
            "thread_id": "thread",
            "turn_id": "turn",
            "sequence": 3,
            "method": "item/completed",
            "source": "sdk_stream",
            "payload": {"item": {"type": "commandExecution", "exitCode": 0}},
        }
        first = self.store.append_event(value)
        second = self.store.append_event(value)
        self.assertEqual(first.id, second.id)
        self.assertEqual(len(self.store.list_events(execution.id)), 1)

        conflicting = dict(value, payload={"item": {"exitCode": 1}})
        with self.assertRaises(ValueError):
            self.store.append_event(conflicting)

        with self.store._connect() as db:
            db.execute("UPDATE events SET payload_json=? WHERE id=?", ('{"corrupt":true}', first.id))
        with self.assertRaisesRegex(ValueError, "integrity mismatch"):
            self.store.list_events(execution.id)

    def test_execution_runtime_activation_preserves_unresolved_objective_decisions(self) -> None:
        objective = self.store.create_objective("request", ["criterion"], str(self.root))
        execution = self.store.create_execution(objective.id, str(self.root), None)
        self.store.add_decision(objective.id, execution.id, "Need the user's location")

        self.store.set_execution_runtime(execution.id, "decision-thread", "decision-turn")

        self.assertEqual(self.store.get_execution(execution.id).status, ExecutionStatus.RUNNING)
        self.assertEqual(self.store.get_objective(objective.id).status, ObjectiveStatus.NEEDS_DECISION)

    def test_event_investigation_requires_opt_in_and_records_explicit_authorization(self) -> None:
        objective = self.store.create_objective("request", [], str(self.root))
        with self.assertRaisesRegex(ValueError, "opt in"):
            self.store.authorize_investigation(objective.id)
        objective = self.store.create_objective(
            "request", [], str(self.root), investigate_on_completion=True
        )
        approval = self.store.authorize_investigation(objective.id)
        stored = self.store.get_objective(objective.id)
        self.assertTrue(stored.investigation_authorized)
        self.assertEqual(stored.investigation_authorization_id, approval["authorization_id"])
        self.assertEqual(stored.decisions[0]["id"], approval["authorization_id"])
        self.assertIsNotNone(stored.decisions[0]["resolved_at"])

    def test_legacy_objective_contract_approval_migrates_to_authorization(self) -> None:
        database = self.root / "legacy-v1.sqlite3"
        with sqlite3.connect(database) as db:
            db.executescript(
                """CREATE TABLE objectives (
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
                   CREATE TABLE decisions (
                       id TEXT PRIMARY KEY,
                       objective_id TEXT NOT NULL REFERENCES objectives(id) ON DELETE CASCADE,
                       execution_id TEXT,
                       text TEXT NOT NULL,
                       created_at TEXT NOT NULL,
                       resolved_at TEXT,
                       resolution TEXT
                   );
                   PRAGMA user_version=1;"""
            )
            db.execute(
                """INSERT INTO objectives VALUES
                   ('obj-legacy', 'request', '[]', ?, 'active', 1,
                    'contract-legacy', 1, NULL, '2026-01-01', '2026-01-01')""",
                (str(self.root),),
            )
            db.execute(
                """INSERT INTO decisions VALUES
                   ('dec-legacy', 'obj-legacy', NULL, 'Approve contract contract-legacy',
                    '2026-01-01', '2026-01-01', 'Explicit approval received')"""
            )

        migrated = StateStore(database)
        objective = migrated.get_objective("obj-legacy")
        with migrated._connect() as db:
            columns = {row["name"] for row in db.execute("PRAGMA table_info(objectives)")}
            schema_version = db.execute("PRAGMA user_version").fetchone()[0]

        self.assertTrue(objective.investigation_authorized)
        self.assertEqual(objective.investigation_authorization_id, "dec-legacy")
        self.assertIn("investigation_authorized", columns)
        self.assertNotIn("contract_id", columns)
        self.assertNotIn("contract_approved", columns)
        self.assertEqual(schema_version, 3)

    def test_related_status_updates_roll_back_as_one_transaction(self) -> None:
        objective = self.store.create_objective("request", ["criterion"], str(self.root))
        execution = self.store.create_execution(objective.id, str(self.root), None)
        with self.store._connect() as db:
            db.execute(
                """CREATE TRIGGER reject_objective_update BEFORE UPDATE ON objectives
                   BEGIN SELECT RAISE(ABORT, 'forced transaction failure'); END"""
            )

        with self.assertRaisesRegex(Exception, "forced transaction failure"):
            self.store.set_execution_status(execution.id, ExecutionStatus.COMPLETED)

        self.assertEqual(self.store.get_execution(execution.id).status, ExecutionStatus.QUEUED)
        self.assertEqual(self.store.get_objective(objective.id).status, ObjectiveStatus.ACTIVE)

    def test_terminal_status_and_event_roll_back_together_when_receipt_insert_fails(self) -> None:
        objective = self.store.create_objective("request", ["criterion"], str(self.root))
        execution = self.store.create_execution(objective.id, str(self.root), None)
        with self.store._connect() as db:
            db.execute(
                """CREATE TRIGGER reject_terminal_receipt BEFORE INSERT ON events
                   WHEN NEW.method='execution.terminal'
                   BEGIN SELECT RAISE(ABORT, 'forced terminal receipt failure'); END"""
            )

        with self.assertRaisesRegex(Exception, "forced terminal receipt failure"):
            self.store.set_execution_status_with_event(
                execution.id,
                ExecutionStatus.COMPLETED,
                {
                    "execution_id": execution.id,
                    "event_key": f"terminal:{execution.id}:turn-1",
                    "thread_id": "thread-1",
                    "turn_id": "turn-1",
                    "sequence": 0,
                    "method": "execution.terminal",
                    "source": "controller_receipt",
                    "payload": {"status": "completed"},
                },
                result="done",
            )

        self.assertEqual(self.store.get_execution(execution.id).status, ExecutionStatus.QUEUED)
        self.assertEqual(self.store.get_execution(execution.id).result, None)
        self.assertEqual(self.store.list_events(execution.id), [])

    def test_terminal_event_with_inconsistent_payload_ids_is_not_treated_as_idempotent(self) -> None:
        objective = self.store.create_objective("request", ["criterion"], str(self.root))
        execution = self.store.create_execution(objective.id, str(self.root), None)
        self.store.set_execution_runtime(execution.id, "thread-1", "turn-1")
        event = {
            "execution_id": execution.id,
            "event_key": f"terminal:{execution.id}:turn-1",
            "thread_id": "thread-1",
            "turn_id": "turn-1",
            "sequence": 0,
            "method": "execution.terminal",
            "source": "controller_receipt",
            "payload": {
                "execution_id": execution.id,
                "thread_id": "thread-1",
                "turn_id": "turn-1",
                "status": "interrupted",
            },
        }
        self.store.set_execution_status_with_event(
            execution.id, ExecutionStatus.INTERRUPTED, event,
            thread_id="thread-1", turn_id="turn-1",
        )
        conflicting = {**event, "payload": {**event["payload"], "thread_id": "wrong-thread"}}

        with self.assertRaisesRegex(ValueError, "Conflicting evidence"):
            self.store.set_execution_status_with_event(
                execution.id, ExecutionStatus.INTERRUPTED, conflicting,
                thread_id="thread-1", turn_id="turn-1", result="must roll back", replace_result=True,
            )

        current = self.store.get_execution(execution.id)
        self.assertEqual(current.status, ExecutionStatus.INTERRUPTED)
        self.assertIsNone(current.result)
        self.assertEqual(current.thread_id, "thread-1")
        self.assertEqual(current.turn_id, "turn-1")
        self.assertEqual(len(self.store.list_events(execution.id)), 1)

    def test_process_liveness_probe_does_not_terminate_another_process(self) -> None:
        process = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
        try:
            self.assertTrue(StateStore._process_is_alive(process.pid))
            self.assertIsNone(process.poll())
        finally:
            process.terminate()
            process.wait(timeout=5)

    def test_session_registration_discards_a_dead_process_owner(self) -> None:
        process = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
        stale_pid = process.pid
        process.terminate()
        process.wait(timeout=5)

        self.assertTrue(self.store.register_controller_session("current-session", stale_pid))
        with self.store._connect() as db:
            rows = db.execute("SELECT session_id FROM controller_sessions").fetchall()
        self.assertEqual([row["session_id"] for row in rows], ["current-session"])

    def test_control_requests_are_bound_to_owner_and_never_replayed_after_owner_death(self) -> None:
        process = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
        try:
            self.assertTrue(self.store.register_controller_session("control-owner", process.pid))
            objective = self.store.create_objective("request", ["criterion"], str(self.root))
            execution = self.store.create_execution(objective.id, str(self.root), None)
            self.store.set_execution_runtime(
                execution.id, "owned-thread", "owned-turn", controller_session_id="control-owner"
            )
            claimed = self.store.enqueue_control_request(
                execution.id, "message", {"text": "hello", "decision": False}
            )
            self.assertEqual(claimed["status"], "pending")
            self.assertEqual((claimed["thread_id"], claimed["turn_id"]), ("owned-thread", "owned-turn"))
            self.assertEqual([item["request_id"] for item in
                              self.store.claim_control_requests("control-owner")], [claimed["request_id"]])
            pending = self.store.enqueue_control_request(execution.id, "interrupt")

            process.terminate()
            process.wait(timeout=5)
            self.store.register_controller_session("replacement-owner", os.getpid())

            self.assertEqual(self.store.get_control_request(claimed["request_id"])["status"], "ambiguous")
            self.assertEqual(self.store.get_control_request(pending["request_id"])["status"], "failed")
            self.assertEqual(self.store.claim_control_requests("replacement-owner"), [])
            self.assertIsNone(self.store.get_execution(execution.id).controller_session_id)
        finally:
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=5)

    def test_execution_and_dispatch_status_update_roll_back_together(self) -> None:
        objective = self.store.create_objective("request", ["criterion"], str(self.root))
        source = self.store.create_execution(objective.id, str(self.root), None)
        event = self.store.append_event({
            "execution_id": source.id,
            "event_key": "terminal:atomic-dispatch",
            "method": "execution.terminal",
            "source": "controller_receipt",
            "payload": {"status": "completed"},
        })
        dispatch_key = "atomic-dispatch"
        self.store.claim_dispatch(
            dispatch_key, event.id, "reviewer", source_execution_id=source.id, trigger="RETRY"
        )
        target = self.store.create_dispatched_execution(
            dispatch_key, objective.id, source.id, "reviewer", str(self.root)
        )
        self.store.set_execution_runtime(target.id, "review-thread", "review-turn")
        with self.store._connect() as db:
            db.execute(
                """CREATE TRIGGER reject_dispatch_update BEFORE UPDATE ON dispatches
                   BEGIN SELECT RAISE(ABORT, 'forced dispatch update failure'); END"""
            )

        with self.assertRaisesRegex(Exception, "forced dispatch update failure"):
            self.store.set_execution_status(
                target.id, ExecutionStatus.COMPLETED,
                dispatch_key=dispatch_key, dispatch_status="completed",
            )

        self.assertEqual(self.store.get_execution(target.id).status, ExecutionStatus.RUNNING)
        self.assertEqual(self.store.all_dispatches()[0]["status"], "running")

    def test_concurrent_processes_cannot_overwrite_decision_resolution(self) -> None:
        objective = self.store.create_objective("request", ["criterion"], str(self.root))
        decision_id = self.store.add_decision(objective.id, None, "choose one")
        gate = self.root / "decision-gate"
        gate.mkdir()
        release = gate / "release"
        worker_script = textwrap.dedent("""
            import sqlite3, sys, time
            from pathlib import Path
            import imperium_thirdus.store as store_module
            from imperium_thirdus.store import StateStore

            database, decision_id, label, gate, release = sys.argv[1:]
            gate = Path(gate)
            release = Path(release)

            class WatchedConnection(sqlite3.Connection):
                def execute(self, sql, parameters=()):
                    result = super().execute(sql, parameters)
                    normalized = " ".join(sql.lower().split())
                    if normalized.startswith("select objective_id, resolved_at from decisions"):
                        (gate / f"selected-{label}").touch()
                        deadline = time.monotonic() + 8
                        while not release.exists() and time.monotonic() < deadline:
                            time.sleep(0.01)
                    return result

            native_connect = sqlite3.connect
            def watched_connect(*args, **kwargs):
                kwargs["factory"] = WatchedConnection
                return native_connect(*args, **kwargs)
            store_module.sqlite3.connect = watched_connect
            (gate / f"started-{label}").touch()
            store = StateStore(Path(database))
            try:
                result = store.resolve_decision(decision_id, f"resolution-{label}")
                print(f"resolved:{result['resolution']}")
            except Exception as exc:
                print(f"rejected:{type(exc).__name__}:{exc}")
        """)
        repo_root = Path(__file__).resolve().parents[1]
        workers = [
            subprocess.Popen(
                [sys.executable, "-c", worker_script, str(self.store.database), decision_id,
                 label, str(gate), str(release)],
                cwd=repo_root, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
            for label in ("a", "b")
        ]
        try:
            deadline = time.monotonic() + 8
            while time.monotonic() < deadline and not all(
                (gate / f"started-{label}").exists() for label in ("a", "b")
            ):
                time.sleep(0.01)
            self.assertTrue(all(
                (gate / f"started-{label}").exists() for label in ("a", "b")
            ), "both resolution processes did not start")
            deadline = time.monotonic() + 1.0
            while time.monotonic() < deadline and not all(
                (gate / f"selected-{label}").exists() for label in ("a", "b")
            ):
                time.sleep(0.01)
            release.touch()
            outcomes = []
            for worker in workers:
                stdout, stderr = worker.communicate(timeout=12)
                self.assertEqual(worker.returncode, 0, stderr)
                outcomes.append(stdout.strip())
            self.assertEqual(sum(item.startswith("resolved:") for item in outcomes), 1, outcomes)
            self.assertEqual(sum(item.startswith("rejected:ValueError:") for item in outcomes), 1, outcomes)
            chosen = next(item.removeprefix("resolved:") for item in outcomes if item.startswith("resolved:"))
            self.assertEqual(self.store.get_objective(objective.id).decisions[0]["resolution"], chosen)
        finally:
            release.touch()
            for worker in workers:
                if worker.poll() is None:
                    worker.kill()
                try:
                    worker.communicate(timeout=5)
                except subprocess.TimeoutExpired:
                    worker.kill()
                    worker.communicate()

    def test_objective_and_first_execution_creation_roll_back_together(self) -> None:
        with self.store._connect() as db:
            db.execute(
                """CREATE TRIGGER reject_execution_insert BEFORE INSERT ON executions
                   BEGIN SELECT RAISE(ABORT, 'forced execution insert failure'); END"""
            )

        with self.assertRaisesRegex(Exception, "forced execution insert failure"):
            self.store.create_objective_with_execution(
                "request", ["criterion"], str(self.root), None
            )

        self.assertEqual(self.store.list_objectives(), [])

    def test_purge_removes_only_hash_matching_managed_files(self) -> None:
        workspace = self.root / "workspace"
        workspace.mkdir()
        evidence_root = workspace / ".imperium-thirdus" / "evidence" / "old-objective" / "old-execution"
        evidence_root.mkdir(parents=True)
        retained = evidence_root / "verified.json"
        retained.write_text("verified", encoding="utf-8")
        changed = evidence_root / "edited.json"
        changed.write_text("changed after capture", encoding="utf-8")
        objective = self.store.create_objective("request", ["criterion"], str(workspace))
        execution = self.store.create_execution(objective.id, str(workspace), None)
        self.store.set_execution_status(execution.id, ExecutionStatus.COMPLETED)
        self.store.set_objective_status(objective.id, ObjectiveStatus.COMPLETED)
        self.store.add_artifact(
            execution.id, str(retained), "bundle", "thirdus", hashlib.sha256(b"verified").hexdigest(), managed=True
        )
        self.store.add_artifact(
            execution.id, str(changed), "bundle", "thirdus", hashlib.sha256(b"original").hexdigest(), managed=True
        )
        with self.store._connect() as db:
            db.execute("UPDATE objectives SET updated_at='2000-01-01T00:00:00+00:00' WHERE id=?", (objective.id,))

        result = self.store.purge_obsolete("2020-01-01T00:00:00+00:00")
        self.assertEqual(result["objectives"], 1)
        self.assertEqual(result["managed_artifacts"], 1)
        self.assertEqual(result["preserved_modified_artifacts"], 1)
        self.assertFalse(retained.exists())
        self.assertTrue(changed.exists())

    def test_purge_protects_active_work_pending_dispatch_and_decisions(self) -> None:
        workspace = self.root / "workspace"
        workspace.mkdir()

        active = self.store.create_objective("active", ["a"], str(workspace))
        active_execution = self.store.create_execution(active.id, str(workspace), None)
        self.store.set_execution_runtime(active_execution.id, "active-thread", "active-turn")

        pending = self.store.create_objective("pending", ["b"], str(workspace))
        self.store.create_execution(pending.id, str(workspace), None)
        self.store.add_decision(pending.id, None, "need a choice")

        investigation = self.store.create_objective("investigation", ["c"], str(workspace))
        source = self.store.create_execution(investigation.id, str(workspace), None)
        self.store.set_execution_status(source.id, ExecutionStatus.COMPLETED)
        self.store.set_objective_status(investigation.id, ObjectiveStatus.COMPLETED)
        event = self.store.append_event({
            "execution_id": source.id,
            "event_key": "terminal",
            "method": "execution.terminal",
            "source": "controller_receipt",
            "payload": {"status": "completed"},
        })
        key = "event-terminal:adeptus-inquisition:review"
        self.store.claim_dispatch(
            key, event.id, "adeptus-inquisition", source_execution_id=source.id, trigger="review"
        )
        self.store.set_dispatch(key, "ambiguous")

        with self.store._connect() as db:
            db.execute("UPDATE objectives SET updated_at='2000-01-01T00:00:00+00:00'")
        result = self.store.purge_obsolete("2020-01-01T00:00:00+00:00")
        self.assertEqual(result["objectives"], 0)
        self.assertEqual(result["retained_active_or_pending"], 3)


class CodexRuntimeConfigTests(unittest.TestCase):
    def test_windows_sdk_prefers_mxc_without_changing_workspace_write_or_review(self) -> None:
        config = _codex_config_for_platform("nt")
        runtime = CodexRuntime()

        self.assertEqual(config.config_overrides, ("features.prefer_mxc=true",))
        self.assertEqual(runtime.sandbox.value, "workspace-write")
        self.assertEqual(runtime.approval_mode.value, "auto_review")

    def test_non_windows_sdk_keeps_default_sandbox_selection(self) -> None:
        config = _codex_config_for_platform("posix")
        self.assertEqual(config.config_overrides, ())

    def test_runtime_still_refuses_api_key_fallback(self) -> None:
        from unittest.mock import patch

        with patch.dict(os.environ, {"OPENAI_API_KEY": "sk-test", "CODEX_API_KEY": ""}):
            with self.assertRaisesRegex(RuntimeError, "Refusing execution"):
                asyncio.run(CodexRuntime().start())


class IsolationAndDispatchTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.workspace = self.root / "workspace"
        self.workspace.mkdir()
        self.store = StateStore(self.root / "state.sqlite3")

    async def asyncTearDown(self) -> None:
        self.temp.cleanup()

    async def test_selected_capability_requires_a_separate_assignment(self) -> None:
        runtime = GatedRuntime()
        controller = ThirdusController(
            self.store, runtime,
            FakeRegistry(Capability("strategerium", "C:/skills/strategerium/SKILL.md", "strategy")),
            event_rules=[],
        )
        controller.auth = {"auth_mode": "chatgpt"}

        with self.assertRaisesRegex(ValueError, "delegate assignment"):
            await controller.commission(
                "CONTROLLER_ONLY_ORIGINAL_REQUEST",
                ["CONTROLLER_ONLY_OBJECTIVE_REQUIREMENT"],
                self.workspace,
                "strategerium",
                delegate_assignment="",
            )

        self.assertEqual(self.store.list_objectives(), [])

    async def test_selected_capability_receives_only_the_explicit_assignment(self) -> None:
        class CompletedCaptureRuntime(GatedRuntime):
            def __init__(self) -> None:
                super().__init__()
                self.prompt: str | None = None

            async def begin_turn(self, thread: RuntimeThread, prompt: str, _capability=None) -> RuntimeTurn:
                self.prompt = prompt
                return RuntimeTurn(thread.id, "assignment-turn", None)

            async def stream(self, turn: RuntimeTurn):
                yield {
                    "thread_id": turn.thread_id,
                    "turn_id": turn.turn_id,
                    "sequence": 1,
                    "method": "turn/completed",
                    "source": "sdk_stream",
                    "payload": {"turn": {"status": "completed"}},
                }

        runtime = CompletedCaptureRuntime()
        controller = ThirdusController(
            self.store, runtime,
            FakeRegistry(Capability("strategerium", "C:/skills/strategerium/SKILL.md", "strategy")),
            event_rules=[],
        )
        controller.auth = {"auth_mode": "chatgpt"}
        original = "CONTROLLER_ONLY_ORIGINAL_REQUEST"
        requirements = ["CONTROLLER_ONLY_OBJECTIVE_REQUIREMENT"]
        assignment = "Write a household preparedness checklist with personalization fields."

        receipt = await controller.commission(
            original, requirements, self.workspace, "strategerium",
            delegate_assignment=assignment,
        )
        await controller.wait_for_local_tasks()

        stored = self.store.get_objective(receipt["objective_id"])
        self.assertEqual(stored.original_request, original)
        self.assertEqual(list(stored.requirements), requirements)
        self.assertIn(assignment, runtime.prompt or "")
        self.assertNotIn(original, runtime.prompt or "")
        self.assertNotIn(requirements[0], runtime.prompt or "")
        prepared = [event for event in self.store.list_events(receipt["execution_id"])
                    if event.method == "execution.assignment_prepared"]
        self.assertEqual(len(prepared), 1)
        self.assertEqual(prepared[0].payload["assignment"], assignment)
        self.assertEqual(
            prepared[0].payload["assignment_sha256"],
            hashlib.sha256(assignment.encode("utf-8")).hexdigest(),
        )
        self.assertEqual(
            prepared[0].payload["controller_prompt_sha256"],
            hashlib.sha256((runtime.prompt or "").encode("utf-8")).hexdigest(),
        )
        await controller.stop()

    async def test_recovery_receipt_uses_latest_server_turn_id(self) -> None:
        class LatestTurnRuntime(FakeRuntime):
            async def start(self) -> dict[str, str]:
                return {"auth_mode": "chatgpt"}

            async def inspect_thread(self, thread_id: str) -> dict[str, object]:
                self.inspected.append(thread_id)
                return {
                    "status": "idle",
                    "turns": [{"id": "actual-latest-turn", "status": "completed"}],
                    "events": [{
                        "thread_id": thread_id,
                        "turn_id": "actual-latest-turn",
                        "sequence": 1,
                        "method": "appServer/recoveredItem",
                        "source": "app_server_recovery",
                        "payload": {"turn_status": "completed", "item": {"type": "agentMessage", "text": "done"}},
                    }],
                }

        objective = self.store.create_objective("request", ["criterion"], str(self.workspace))
        execution = self.store.create_execution(objective.id, str(self.workspace), None)
        self.store.set_execution_runtime(execution.id, "persisted-thread", "stale-turn-pointer")
        self.store.set_execution_status(execution.id, ExecutionStatus.RECOVERABLE)
        controller = ThirdusController(
            self.store, LatestTurnRuntime(), FakeRegistry(Capability("x", "p", "d")), event_rules=[]
        )

        await controller.start()

        latest = self.store.get_execution(execution.id)
        terminal = next(event for event in self.store.list_events(execution.id)
                        if event.method == "execution.terminal")
        self.assertEqual(latest.turn_id, "actual-latest-turn")
        self.assertEqual(terminal.turn_id, "actual-latest-turn")
        self.assertEqual(terminal.payload["turn_id"], "actual-latest-turn")
        await controller.stop()

    async def test_incomplete_turn_history_cannot_finalize_or_replace_persisted_turn(self) -> None:
        class PartialHistoryRuntime(FakeRuntime):
            async def start(self) -> dict[str, str]:
                return {"auth_mode": "chatgpt"}

            async def inspect_thread(self, thread_id: str) -> dict[str, object]:
                self.inspected.append(thread_id)
                return {
                    "status": "idle",
                    "turns": [{"id": "possibly-latest-turn", "status": "completed"}],
                    "events": [],
                    "coverage": {"turn_history": "partial"},
                }

        objective = self.store.create_objective("request", ["criterion"], str(self.workspace))
        execution = self.store.create_execution(objective.id, str(self.workspace), None)
        self.store.set_execution_runtime(execution.id, "persisted-thread", "persisted-turn")
        self.store.set_execution_status(execution.id, ExecutionStatus.RECOVERABLE)
        runtime = PartialHistoryRuntime()
        controller = ThirdusController(
            self.store, runtime, FakeRegistry(Capability("x", "p", "d")), event_rules=[]
        )

        await controller.start()

        reconciled = self.store.get_execution(execution.id)
        methods = [event.method for event in self.store.list_events(execution.id)]
        self.assertEqual(runtime.inspected, ["persisted-thread"])
        self.assertEqual(reconciled.status, ExecutionStatus.RECOVERABLE)
        self.assertEqual(reconciled.turn_id, "persisted-turn")
        self.assertIn("execution.recovery_reconciled", methods)
        self.assertNotIn("execution.terminal", methods)
        await controller.stop()

    async def test_resuming_interrupted_turn_preserves_its_existing_terminal_receipt(self) -> None:
        class InterruptedRuntime(FakeRuntime):
            def __init__(self) -> None:
                super().__init__()
                self.resumed: list[tuple[str, str, str]] = []

            async def start(self) -> dict[str, str]:
                return {"auth_mode": "chatgpt"}

            async def inspect_thread(self, thread_id: str) -> dict[str, object]:
                self.inspected.append(thread_id)
                return {
                    "status": "idle",
                    "turns": [{"id": "interrupted-turn", "status": "interrupted"}],
                    "events": [],
                }

            async def resume_thread(self, thread_id: str, _cwd: Path, prompt: str, _capability=None) -> RuntimeTurn:
                self.resumed.append((thread_id, "interrupted-turn", prompt))
                return RuntimeTurn(thread_id, "resumed-turn", None)

            async def stream(self, turn: RuntimeTurn):
                yield {
                    "thread_id": turn.thread_id,
                    "turn_id": turn.turn_id,
                    "sequence": 1,
                    "method": "turn/completed",
                    "source": "sdk_stream",
                    "payload": {"turn": {"status": "completed"}},
                }

        objective = self.store.create_objective("request", ["criterion"], str(self.workspace))
        execution = self.store.create_execution(objective.id, str(self.workspace), None)
        self.store.set_execution_runtime(execution.id, "resume-thread", "interrupted-turn")
        receipt = {
            "execution_id": execution.id,
            "event_key": f"terminal:{execution.id}:interrupted-turn",
            "thread_id": "resume-thread",
            "turn_id": "interrupted-turn",
            "sequence": 0,
            "method": "execution.terminal",
            "source": "controller_receipt",
            "payload": {
                "execution_id": execution.id,
                "thread_id": "resume-thread",
                "turn_id": "interrupted-turn",
                "status": "interrupted",
            },
        }
        self.store.set_execution_status_with_event(
            execution.id, ExecutionStatus.INTERRUPTED, receipt,
            thread_id="resume-thread", turn_id="interrupted-turn",
        )
        runtime = InterruptedRuntime()
        controller = ThirdusController(
            self.store, runtime, FakeRegistry(Capability("x", "p", "d")), event_rules=[]
        )

        await controller.start()
        result = await controller.resume(execution.id, "continue after the interruption")
        await controller.wait_for_local_tasks()

        current = self.store.get_execution(execution.id)
        terminal = [event for event in self.store.list_events(execution.id)
                    if event.method == "execution.terminal"]
        self.assertEqual(result["status"], "running")
        self.assertEqual(runtime.resumed, [("resume-thread", "interrupted-turn", "continue after the interruption")])
        self.assertEqual(current.status, ExecutionStatus.COMPLETED)
        self.assertEqual(current.turn_id, "resumed-turn")
        self.assertEqual([(event.turn_id, event.payload["status"]) for event in terminal], [
            ("interrupted-turn", "interrupted"),
            ("interrupted-turn", "interrupted"),
            ("resumed-turn", "completed"),
        ])
        await controller.stop()

    async def test_resuming_after_legacy_recoverable_receipt_preserves_and_reconciles_it(self) -> None:
        class LegacyReceiptRuntime(FakeRuntime):
            async def start(self) -> dict[str, str]:
                return {"auth_mode": "chatgpt"}

            async def inspect_thread(self, thread_id: str) -> dict[str, object]:
                self.inspected.append(thread_id)
                return {
                    "status": "idle",
                    "turns": [{"id": "legacy-turn", "status": "interrupted"}],
                    "events": [],
                }

            async def resume_thread(self, thread_id: str, _cwd: Path, prompt: str, _capability=None) -> RuntimeTurn:
                return RuntimeTurn(thread_id, "continued-turn", prompt)

            async def stream(self, turn: RuntimeTurn):
                yield {
                    "thread_id": turn.thread_id,
                    "turn_id": turn.turn_id,
                    "sequence": 1,
                    "method": "turn/completed",
                    "source": "sdk_stream",
                    "payload": {"turn": {"status": "completed"}},
                }

        objective = self.store.create_objective("request", ["criterion"], str(self.workspace))
        execution = self.store.create_execution(objective.id, str(self.workspace), None)
        self.store.set_execution_runtime(execution.id, "legacy-thread", "legacy-turn")
        self.store.set_execution_status(execution.id, ExecutionStatus.RECOVERABLE,
                                        error="TransportClosedError from legacy controller")
        legacy_receipt = {
            "execution_id": execution.id,
            "event_key": f"terminal:{execution.id}:legacy-turn",
            "thread_id": "legacy-thread",
            "turn_id": "legacy-turn",
            "sequence": 0,
            "method": "execution.terminal",
            "source": "controller_receipt",
            "payload": {
                "execution_id": execution.id,
                "thread_id": "legacy-thread",
                "turn_id": "legacy-turn",
                "status": "recoverable",
                "error": "TransportClosedError from legacy controller",
            },
        }
        self.store.append_event(legacy_receipt)
        runtime = LegacyReceiptRuntime()
        controller = ThirdusController(
            self.store, runtime, FakeRegistry(Capability("x", "p", "d")), event_rules=[]
        )

        await controller.start()
        reconciled = self.store.get_execution(execution.id)
        legacy_event = next(event for event in self.store.list_events(execution.id)
                            if event.method == "execution.terminal"
                            and event.payload.get("status") == "recoverable")
        self.assertEqual(reconciled.status, ExecutionStatus.INTERRUPTED)
        self.assertEqual(legacy_event.payload["status"], "recoverable")

        result = await controller.resume(execution.id, "continue after exact reconciliation")
        await controller.wait_for_local_tasks()

        current = self.store.get_execution(execution.id)
        events = self.store.list_events(execution.id)
        reconciled_event = next(event for event in events
                                if event.method == "execution.recovery_reconciled")
        terminal = [event for event in events if event.method == "execution.terminal"]
        self.assertEqual(result["status"], "running")
        self.assertEqual(current.status, ExecutionStatus.COMPLETED)
        self.assertEqual(current.turn_id, "continued-turn")
        self.assertEqual(legacy_event.payload["status"], "recoverable")
        self.assertEqual(reconciled_event.payload["status"], "interrupted")
        self.assertEqual([(event.turn_id, event.payload["status"]) for event in terminal], [
            ("legacy-turn", "recoverable"),
            ("legacy-turn", "interrupted"),
            ("continued-turn", "completed"),
        ])
        await controller.stop()

    async def test_resume_with_incomplete_history_does_not_start_a_new_turn(self) -> None:
        class PartialResumeRuntime(FakeRuntime):
            def __init__(self) -> None:
                super().__init__()
                self.resume_calls: list[str] = []

            async def start(self) -> dict[str, str]:
                return {"auth_mode": "chatgpt"}

            async def inspect_thread(self, thread_id: str) -> dict[str, object]:
                self.inspected.append(thread_id)
                return {
                    "status": "idle",
                    "turns": [{"id": "unverified-newest-turn", "status": "interrupted"}],
                    "events": [],
                    "coverage": {"turn_history": "partial"},
                }

            async def resume_thread(self, thread_id: str, _cwd: Path, _prompt: str, _capability=None) -> RuntimeTurn:
                self.resume_calls.append(thread_id)
                raise AssertionError("incomplete history must defer resume")

        runtime = PartialResumeRuntime()
        controller = ThirdusController(
            self.store, runtime, FakeRegistry(Capability("x", "p", "d")), event_rules=[]
        )
        await controller.start()
        objective = self.store.create_objective("request", ["criterion"], str(self.workspace))
        execution = self.store.create_execution(objective.id, str(self.workspace), None)
        self.store.set_execution_runtime(execution.id, "resume-thread", "persisted-turn")
        self.store.set_execution_status(execution.id, ExecutionStatus.INTERRUPTED)

        result = await controller.resume(execution.id, "continue only if history is complete")

        current = self.store.get_execution(execution.id)
        deferred = [event for event in self.store.list_events(execution.id)
                    if event.method == "execution.resume_deferred"]
        self.assertEqual(result["status"], "recoverable")
        self.assertEqual(current.status, ExecutionStatus.RECOVERABLE)
        self.assertEqual(current.turn_id, "persisted-turn")
        self.assertEqual(runtime.resume_calls, [])
        self.assertEqual(len(deferred), 1)
        self.assertIn("incomplete", deferred[0].payload["reason"])
        await controller.stop()

    async def test_resuming_execution_reactivates_its_objective_atomically(self) -> None:
        class GatedResumeRuntime(FakeRuntime):
            def __init__(self) -> None:
                super().__init__()
                self.finish = asyncio.Event()

            async def start(self) -> dict[str, str]:
                return {"auth_mode": "chatgpt"}

            async def inspect_thread(self, thread_id: str) -> dict[str, object]:
                self.inspected.append(thread_id)
                return {
                    "status": "idle",
                    "turns": [{"id": "old-turn", "status": "interrupted"}],
                    "events": [],
                }

            async def resume_thread(self, thread_id: str, _cwd: Path, _prompt: str, _capability=None) -> RuntimeTurn:
                return RuntimeTurn(thread_id, "active-turn", None)

            async def stream(self, turn: RuntimeTurn):
                await self.finish.wait()
                yield {
                    "thread_id": turn.thread_id,
                    "turn_id": turn.turn_id,
                    "sequence": 1,
                    "method": "turn/completed",
                    "source": "sdk_stream",
                    "payload": {"turn": {"status": "completed"}},
                }

        runtime = GatedResumeRuntime()
        controller = ThirdusController(
            self.store, runtime, FakeRegistry(Capability("x", "p", "d")), event_rules=[]
        )
        await controller.start()
        objective = self.store.create_objective("request", ["criterion"], str(self.workspace))
        execution = self.store.create_execution(objective.id, str(self.workspace), None)
        self.store.set_execution_runtime(execution.id, "resume-thread", "old-turn")
        self.store.set_execution_status(execution.id, ExecutionStatus.INTERRUPTED)
        self.store.set_objective_status(objective.id, ObjectiveStatus.INTERRUPTED)

        result = await controller.resume(execution.id, "resume the same approved work")

        current = self.store.get_execution(execution.id)
        self.assertEqual(result["status"], "running")
        self.assertEqual(current.status, ExecutionStatus.RUNNING)
        self.assertEqual(self.store.get_objective(objective.id).status, ObjectiveStatus.ACTIVE)
        runtime.finish.set()
        await controller.wait_for_local_tasks()
        self.assertEqual(self.store.get_objective(objective.id).status, ObjectiveStatus.COMPLETED)
        await controller.stop()

    async def test_transport_close_without_terminal_receipt_stays_recoverable(self) -> None:
        class ClosingRuntime(GatedRuntime):
            async def stream(self, _turn: RuntimeTurn):
                raise OSError("transport closed before terminal receipt")
                yield  # pragma: no cover

        controller = ThirdusController(
            self.store, ClosingRuntime(), FakeRegistry(Capability("x", "p", "d")), event_rules=[]
        )
        controller.auth = {"auth_mode": "chatgpt"}
        receipt = await controller.commission("request", [], self.workspace)
        await controller.wait_for_local_tasks()

        self.assertEqual(self.store.get_execution(receipt["execution_id"]).status, ExecutionStatus.RECOVERABLE)
        methods = [event.method for event in self.store.list_events(receipt["execution_id"])]
        self.assertIn("execution.recoverable", methods)
        self.assertNotIn("execution.terminal", methods)
        await controller.stop()

    async def test_resume_cli_reports_persisted_state_after_wait(self) -> None:
        from unittest.mock import patch
        from imperium_thirdus.cli import _run

        objective = self.store.create_objective("request", ["criterion"], str(self.workspace))
        execution = self.store.create_execution(objective.id, str(self.workspace), None)

        class ResumedController:
            def __init__(self) -> None:
                self.store = StateStore(self.store_path)
                self._tasks: dict[str, asyncio.Task[object]] = {}

            async def start(self) -> None:
                return None

            async def resume(self, _execution_id: str, _continuation: str) -> dict[str, str]:
                self.store.set_execution_runtime(execution.id, "resume-thread", "actual-resume-turn")
                self.store.set_execution_status(execution.id, ExecutionStatus.COMPLETED, result="resumed result")
                return {"execution_id": execution.id, "status": "running", "turn_id": "actual-resume-turn"}

            async def wait_for_local_tasks(self) -> None:
                return None

            async def stop(self) -> None:
                return None

        ResumedController.store_path = self.store.database
        controller = ResumedController()
        args = build_parser().parse_args([
            "--data-dir", str(self.root), "resume-execution", execution.id, "continue safely"
        ])
        output = StringIO()
        with patch("imperium_thirdus.cli._controller", return_value=controller), redirect_stdout(output):
            await _run(args)

        reported = json.loads(output.getvalue())
        self.assertEqual(reported["status"], "completed")
        self.assertEqual(reported["turn_id"], "actual-resume-turn")
        self.assertEqual(reported["result"], "resumed result")

    async def test_controller_recovery_does_not_repeat_an_active_turn(self) -> None:
        class StartedRuntime(FakeRuntime):
            async def start(self) -> dict[str, str]:
                return {"auth_mode": "chatgpt"}

        objective = self.store.create_objective("request", ["criterion"], str(self.workspace))
        execution = self.store.create_execution(objective.id, str(self.workspace), None)
        self.store.set_execution_runtime(execution.id, "persisted-thread", "persisted-turn")
        runtime = StartedRuntime()
        controller = ThirdusController(self.store, runtime, FakeRegistry(Capability("x", "p", "d")))
        await controller.start()
        self.assertEqual(runtime.inspected, ["persisted-thread"])
        self.assertEqual(self.store.get_execution(execution.id).status, ExecutionStatus.RECOVERABLE)
        self.assertEqual(runtime.interrupt_calls, [])
        await controller.stop()

    async def test_start_reconciles_recoverable_execution_again(self) -> None:
        class CompletedRuntime(FakeRuntime):
            async def start(self) -> dict[str, str]:
                return {"auth_mode": "chatgpt"}

            async def inspect_thread(self, thread_id: str) -> dict[str, object]:
                self.inspected.append(thread_id)
                return {
                    "status": "loaded",
                    "turns": [{"id": "persisted-turn", "status": "completed"}],
                    "events": [],
                }

        objective = self.store.create_objective("request", ["criterion"], str(self.workspace))
        execution = self.store.create_execution(objective.id, str(self.workspace), None)
        self.store.set_execution_runtime(execution.id, "persisted-thread", "persisted-turn")
        self.store.set_execution_status(execution.id, ExecutionStatus.RECOVERABLE)
        runtime = CompletedRuntime()
        controller = ThirdusController(
            self.store, runtime, FakeRegistry(Capability("x", "p", "d")), event_rules=[]
        )

        await controller.start()

        self.assertEqual(runtime.inspected, ["persisted-thread"])
        self.assertEqual(self.store.get_execution(execution.id).status, ExecutionStatus.COMPLETED)
        await controller.stop()

    async def test_independent_process_start_does_not_recover_live_execution(self) -> None:
        database = self.root / "cross-process.sqlite3"
        ready = self.root / "owner-ready.txt"
        release = self.root / "owner-release.txt"
        owner_script = textwrap.dedent("""
            import asyncio, sys, time
            from pathlib import Path
            from imperium_thirdus.controller import ThirdusController
            from imperium_thirdus.store import StateStore

            class Runtime:
                async def start(self): return {"auth_mode": "chatgpt"}
                async def close(self): pass
                async def inspect_thread(self, thread_id):
                    return {"status": "loaded", "turns": [{"id": "live-turn", "status": "in_progress"}], "events": []}

            class Registry:
                async def select(self, *args): raise AssertionError("unexpected capability discovery")

            async def main():
                store = StateStore(Path(sys.argv[1]))
                controller = ThirdusController(store, Runtime(), Registry(), event_rules=[])
                await controller.start()
                objective = store.create_objective("live fake execution", ["hold"], str(Path(sys.argv[1]).parent))
                execution = store.create_execution(objective.id, objective.workspace, None)
                store.set_execution_runtime(execution.id, "live-thread", "live-turn")
                Path(sys.argv[2]).write_text(execution.id, encoding="utf-8")
                while not Path(sys.argv[3]).exists():
                    await asyncio.sleep(0.02)
                await controller.stop()

            asyncio.run(main())
        """)
        probe_script = textwrap.dedent("""
            import asyncio, sys
            from pathlib import Path
            from imperium_thirdus.controller import ThirdusController
            from imperium_thirdus.store import StateStore

            class Runtime:
                async def start(self): return {"auth_mode": "chatgpt"}
                async def close(self): pass
                async def inspect_thread(self, thread_id):
                    return {"status": "loaded", "turns": [{"id": "live-turn", "status": "in_progress"}], "events": []}

            class Registry:
                async def select(self, *args): raise AssertionError("unexpected capability discovery")

            async def main():
                store = StateStore(Path(sys.argv[1]))
                controller = ThirdusController(store, Runtime(), Registry(), event_rules=[])
                await controller.start()
                print(store.get_execution(sys.argv[2]).status.value)
                await controller.stop()

            asyncio.run(main())
        """)
        repo_root = Path(__file__).resolve().parents[1]
        owner = await asyncio.create_subprocess_exec(
            sys.executable, "-c", owner_script, str(database), str(ready), str(release),
            cwd=repo_root,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            deadline = time.monotonic() + 12
            while not ready.exists() and owner.returncode is None and time.monotonic() < deadline:
                await asyncio.sleep(0.025)
            self.assertTrue(ready.exists(), "owner subprocess did not reach its live execution")
            execution_id = ready.read_text(encoding="utf-8")
            probe = await asyncio.create_subprocess_exec(
                sys.executable, "-c", probe_script, str(database), execution_id,
                cwd=repo_root,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            probe_out, probe_err = await asyncio.wait_for(probe.communicate(), timeout=15)
            self.assertEqual(probe.returncode, 0, probe_err.decode("utf-8", errors="replace"))
            self.assertEqual(probe_out.decode("utf-8").strip(), ExecutionStatus.RUNNING.value)
            self.assertEqual(StateStore(database).get_execution(execution_id).status, ExecutionStatus.RUNNING)
        finally:
            release.touch()
            try:
                stdout, stderr = await asyncio.wait_for(owner.communicate(), timeout=12)
            except TimeoutError:
                owner.kill()
                stdout, stderr = await owner.communicate()
                self.fail(
                    "owner subprocess did not exit: "
                    f"{stdout.decode('utf-8', errors='replace')}\n{stderr.decode('utf-8', errors='replace')}"
                )
            self.assertEqual(
                owner.returncode, 0,
                f"owner subprocess failed: {stdout.decode('utf-8', errors='replace')}\n"
                f"{stderr.decode('utf-8', errors='replace')}",
            )

    async def test_separate_cli_routes_message_and_interrupt_to_live_owner(self) -> None:
        database = self.root / "state.sqlite3"
        ready = self.root / "live-control-ready.json"
        owner_script = textwrap.dedent("""
            import asyncio, json, sys
            from pathlib import Path
            from imperium_thirdus.controller import ThirdusController
            from imperium_thirdus.domain import ExecutionStatus
            from imperium_thirdus.store import StateStore

            class Runtime:
                def __init__(self, root):
                    self.root = Path(root)
                    self.release = asyncio.Event()
                async def start(self): return {"auth_mode": "chatgpt"}
                async def close(self): pass
                async def inspect_thread(self, thread_id):
                    return {"status": "loaded", "turns": [], "events": []}
                async def message(self, thread_id, turn_id, text):
                    (self.root / "owner-message.json").write_text(json.dumps({
                        "thread_id": thread_id, "turn_id": turn_id, "text": text
                    }), encoding="utf-8")
                async def interrupt(self, thread_id, turn_id):
                    (self.root / "owner-interrupt.json").write_text(json.dumps({
                        "thread_id": thread_id, "turn_id": turn_id
                    }), encoding="utf-8")
                    self.release.set()

            class Registry:
                async def select(self, *args): raise AssertionError("unexpected capability discovery")

            async def main():
                database = Path(sys.argv[1])
                root = database.parent
                store = StateStore(database)
                runtime = Runtime(root)
                controller = ThirdusController(store, runtime, Registry(), event_rules=[])
                await controller.start()
                objective = store.create_objective("bounded live control", [], str(root))
                execution = store.create_execution(objective.id, str(root), None)
                store.set_execution_runtime(
                    execution.id, "live-thread", "live-turn",
                    controller_session_id=controller._session_id,
                )
                async def hold():
                    await runtime.release.wait()
                    store.set_execution_status(execution.id, ExecutionStatus.INTERRUPTED)
                controller._spawn(execution.id, hold())
                Path(sys.argv[2]).write_text(json.dumps({
                    "execution_id": execution.id,
                    "thread_id": "live-thread",
                    "turn_id": "live-turn",
                }), encoding="utf-8")
                await controller.wait_for_local_tasks()
                await controller.stop()

            asyncio.run(main())
        """)
        repo_root = Path(__file__).resolve().parents[1]
        cli = Path(sys.executable).with_name("imperium-thirdus.exe")
        owner = await asyncio.create_subprocess_exec(
            sys.executable, "-c", owner_script, str(database), str(ready),
            cwd=repo_root, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        try:
            deadline = time.monotonic() + 12
            while not ready.exists() and owner.returncode is None and time.monotonic() < deadline:
                await asyncio.sleep(0.025)
            self.assertTrue(ready.exists(), "SDK owner subprocess did not register its execution")
            identity = json.loads(ready.read_text(encoding="utf-8"))

            async def cli_call(*arguments: str) -> dict[str, object]:
                process = await asyncio.create_subprocess_exec(
                    str(cli), "--data-dir", str(self.root), *arguments,
                    cwd=repo_root, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
                )
                stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=15)
                self.assertEqual(process.returncode, 0, stderr.decode("utf-8", errors="replace"))
                return json.loads(stdout.decode("utf-8"))

            message = await cli_call(
                "message-execution", identity["execution_id"], "targeted from process B"
            )
            self.assertEqual(message["status"], "delivered")
            self.assertEqual(message["thread_id"], identity["thread_id"])
            self.assertEqual(message["turn_id"], identity["turn_id"])
            owner_message = json.loads((self.root / "owner-message.json").read_text(encoding="utf-8"))
            self.assertEqual(owner_message["text"], "targeted from process B")

            interrupt = await cli_call("interrupt-execution", identity["execution_id"])
            self.assertEqual(interrupt["status"], "delivered")
            self.assertEqual(interrupt["result"]["status"], "interrupt_requested")
            self.assertEqual(
                json.loads((self.root / "owner-interrupt.json").read_text(encoding="utf-8")),
                {"thread_id": identity["thread_id"], "turn_id": identity["turn_id"]},
            )

            stdout, stderr = await asyncio.wait_for(owner.communicate(), timeout=15)
            self.assertEqual(
                owner.returncode, 0,
                f"owner failed: {stdout.decode('utf-8', errors='replace')}\n"
                f"{stderr.decode('utf-8', errors='replace')}",
            )
            final_store = StateStore(database)
            self.assertEqual(
                final_store.get_execution(identity["execution_id"]).status, ExecutionStatus.INTERRUPTED
            )
            methods = [event.method for event in final_store.list_events(identity["execution_id"])]
            self.assertIn("execution.user_message", methods)
            self.assertIn("execution.interrupt_requested", methods)
        finally:
            if owner.returncode is None:
                owner.kill()
                await owner.communicate()

    async def test_independent_processes_cannot_resume_one_execution_twice(self) -> None:
        database = self.root / "resume-cross-process.sqlite3"
        gate = self.root / "resume-gate"
        gate.mkdir()
        ready = gate / "owner-ready"
        release = gate / "release"
        worker_script = textwrap.dedent("""
            import asyncio, sys
            from pathlib import Path
            from imperium_thirdus.codex_runtime import RuntimeTurn
            from imperium_thirdus.controller import ThirdusController
            from imperium_thirdus.domain import ExecutionStatus
            from imperium_thirdus.store import StateStore

            database, role, gate_path = sys.argv[1:]
            gate = Path(gate_path)
            release = gate / "release"

            class Runtime:
                async def start(self): return {"auth_mode": "chatgpt"}
                async def close(self): pass
                async def inspect_thread(self, thread_id):
                    (gate / f"inspected-{role}").touch()
                    deadline = asyncio.get_running_loop().time() + 10
                    while not release.exists() and asyncio.get_running_loop().time() < deadline:
                        await asyncio.sleep(0.01)
                    return {
                        "status": "loaded",
                        "turns": [{"id": "old-turn", "status": "interrupted"}],
                        "events": [],
                    }
                async def resume_thread(self, thread_id, workspace, continuation):
                    (gate / f"resumed-{role}").touch()
                    return RuntimeTurn(thread_id, f"turn-{role}", None)
                async def stream(self, turn):
                    yield {"thread_id": turn.thread_id, "turn_id": turn.turn_id,
                           "sequence": 1, "method": "turn/completed", "source": "sdk_stream",
                           "payload": {"turn": {"status": "completed"}}}

            class Registry:
                async def select(self, *args): raise AssertionError("unexpected capability discovery")

            async def main():
                store = StateStore(Path(database))
                controller = ThirdusController(store, Runtime(), Registry(), event_rules=[])
                await controller.start()
                if role == "owner":
                    objective = store.create_objective("resume race", ["one turn"], str(gate))
                    execution = store.create_execution(objective.id, str(gate), None)
                    store.set_execution_runtime(execution.id, "resume-thread", "old-turn")
                    store.set_execution_status(execution.id, ExecutionStatus.RECOVERABLE)
                    (gate / "execution-id").write_text(execution.id, encoding="utf-8")
                    (gate / "owner-ready").touch()
                else:
                    execution_id = (gate / "execution-id").read_text(encoding="utf-8")
                execution_id = ((gate / "execution-id").read_text(encoding="utf-8")
                                if role == "owner" else execution_id)
                try:
                    result = await controller.resume(execution_id, f"continue from {role}")
                    print(f"resumed:{result['status']}")
                except Exception as exc:
                    print(f"rejected:{type(exc).__name__}:{exc}")
                await controller.stop()

            asyncio.run(main())
        """)
        repo_root = Path(__file__).resolve().parents[1]
        owner = await asyncio.create_subprocess_exec(
            sys.executable, "-c", worker_script, str(database), "owner", str(gate),
            cwd=repo_root, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        probe = None
        try:
            deadline = time.monotonic() + 12
            while not ready.exists() and owner.returncode is None and time.monotonic() < deadline:
                await asyncio.sleep(0.025)
            self.assertTrue(ready.exists(), "owner subprocess did not reach resume inspection")
            deadline = time.monotonic() + 8
            while not (gate / "inspected-owner").exists() and time.monotonic() < deadline:
                await asyncio.sleep(0.01)
            self.assertTrue((gate / "inspected-owner").exists(), "owner did not claim and inspect execution")
            probe = await asyncio.create_subprocess_exec(
                sys.executable, "-c", worker_script, str(database), "probe", str(gate),
                cwd=repo_root, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            )
            deadline = time.monotonic() + 10
            while probe.returncode is None and not (gate / "inspected-probe").exists() and time.monotonic() < deadline:
                await asyncio.sleep(0.01)
            release.touch()
            probe_out, probe_err = await asyncio.wait_for(probe.communicate(), timeout=15)
            owner_out, owner_err = await asyncio.wait_for(owner.communicate(), timeout=15)
            self.assertEqual(probe.returncode, 0, probe_err.decode("utf-8", errors="replace"))
            self.assertEqual(owner.returncode, 0, owner_err.decode("utf-8", errors="replace"))
            self.assertTrue(probe_out.decode("utf-8").strip().startswith("rejected:RuntimeError:"),
                            probe_out.decode("utf-8", errors="replace"))
            self.assertFalse((gate / "inspected-probe").exists(), "second process inspected a claimed execution")
            self.assertTrue((gate / "resumed-owner").exists(), "owner did not resume the execution")
            self.assertFalse((gate / "resumed-probe").exists(), "second process started a duplicate turn")
        finally:
            release.touch()
            for process in (probe, owner):
                if process is not None and process.returncode is None:
                    process.kill()
                    await process.communicate()

    async def test_explicit_resume_cannot_race_startup_recovery(self) -> None:
        database = self.root / "recovery-resume-cross-process.sqlite3"
        gate = self.root / "recovery-resume-gate"
        gate.mkdir()
        release = gate / "release"
        seed = StateStore(database)
        _, seed_execution = seed.create_objective_with_execution(
            "recovery and resume race", ["one result"], str(self.workspace), None
        )
        seed.set_execution_runtime(seed_execution.id, "recovery-thread", "persisted-turn")
        seed.set_execution_status(seed_execution.id, ExecutionStatus.RECOVERABLE)
        worker_script = textwrap.dedent("""
            import asyncio, sys
            from pathlib import Path
            from imperium_thirdus.codex_runtime import RuntimeTurn
            from imperium_thirdus.controller import ThirdusController
            from imperium_thirdus.store import StateStore

            database, role, gate_path, execution_id = sys.argv[1:]
            gate = Path(gate_path)
            release = gate / "release"

            class Runtime:
                async def start(self): return {"auth_mode": "chatgpt"}
                async def close(self): pass
                async def inspect_thread(self, thread_id):
                    (gate / f"inspected-{role}").touch()
                    deadline = asyncio.get_running_loop().time() + 10
                    while not release.exists() and asyncio.get_running_loop().time() < deadline:
                        await asyncio.sleep(0.01)
                    turns = (
                        [{"id": "persisted-turn", "status": "completed"}]
                        if role == "recovery" else
                        [{"id": "later-turn", "status": "interrupted"}]
                    )
                    return {"status": "loaded", "turns": turns, "events": []}
                async def resume_thread(self, thread_id, workspace, continuation):
                    (gate / "resumed-probe").touch()
                    return RuntimeTurn(thread_id, "probe-turn", None)
                async def stream(self, turn):
                    yield {"thread_id": turn.thread_id, "turn_id": turn.turn_id,
                           "sequence": 1, "method": "turn/completed", "source": "sdk_stream",
                           "payload": {"turn": {"status": "completed"}}}

            class Registry:
                async def select(self, *args): raise AssertionError("unexpected capability discovery")

            async def main():
                controller = ThirdusController(
                    StateStore(Path(database)), Runtime(), Registry(), event_rules=[]
                )
                await controller.start()
                if role == "probe":
                    try:
                        result = await controller.resume(execution_id, "continue once")
                        print(f"resumed:{result['status']}")
                    except Exception as exc:
                        print(f"rejected:{type(exc).__name__}:{exc}")
                await controller.stop()

            asyncio.run(main())
        """)
        repo_root = Path(__file__).resolve().parents[1]
        recovery = await asyncio.create_subprocess_exec(
            sys.executable, "-c", worker_script, str(database), "recovery", str(gate), seed_execution.id,
            cwd=repo_root, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        probe = None
        try:
            deadline = time.monotonic() + 12
            while not (gate / "inspected-recovery").exists() and recovery.returncode is None and time.monotonic() < deadline:
                await asyncio.sleep(0.025)
            self.assertTrue((gate / "inspected-recovery").exists(), "recovery process did not enter inspection")
            probe = await asyncio.create_subprocess_exec(
                sys.executable, "-c", worker_script, str(database), "probe", str(gate), seed_execution.id,
                cwd=repo_root, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            )
            deadline = time.monotonic() + 12
            while probe.returncode is None and not (gate / "inspected-probe").exists() and time.monotonic() < deadline:
                await asyncio.sleep(0.01)
            release.touch()
            probe_out, probe_err = await asyncio.wait_for(probe.communicate(), timeout=15)
            recovery_out, recovery_err = await asyncio.wait_for(recovery.communicate(), timeout=15)
            self.assertEqual(probe.returncode, 0, probe_err.decode("utf-8", errors="replace"))
            self.assertEqual(recovery.returncode, 0, recovery_err.decode("utf-8", errors="replace"))
            self.assertTrue(probe_out.decode("utf-8").strip().startswith("rejected:RuntimeError:"),
                            probe_out.decode("utf-8", errors="replace"))
            self.assertFalse((gate / "inspected-probe").exists(), "resume inspected while recovery held the claim")
            self.assertFalse((gate / "resumed-probe").exists(), "resume started a turn over startup recovery")
            self.assertEqual(seed.get_execution(seed_execution.id).status, ExecutionStatus.COMPLETED)
        finally:
            release.touch()
            for process in (probe, recovery):
                if process is not None and process.returncode is None:
                    process.kill()
                    await process.communicate()

    async def test_recovery_claim_rejects_a_later_execution_resumed_after_snapshot(self) -> None:
        database = self.root / "recovery-snapshot-race.sqlite3"
        gate = self.root / "recovery-snapshot-gate"
        gate.mkdir()
        release_recovery = gate / "release-recovery"
        release_probe = gate / "release-probe-stream"
        seed = StateStore(database)
        _, first = seed.create_objective_with_execution(
            "first recovery", ["first"], str(self.workspace), None
        )
        seed.set_execution_runtime(first.id, "first-thread", "first-turn")
        seed.set_execution_status(first.id, ExecutionStatus.RECOVERABLE)
        _, later = seed.create_objective_with_execution(
            "later recovery", ["later"], str(self.workspace), None
        )
        seed.set_execution_runtime(later.id, "later-thread", "later-turn")
        seed.set_execution_status(later.id, ExecutionStatus.RECOVERABLE)
        with seed._connect() as db:
            db.execute("UPDATE executions SET created_at='2000-01-01T00:00:00+00:00' WHERE id=?", (first.id,))
            db.execute("UPDATE executions SET created_at='2001-01-01T00:00:00+00:00' WHERE id=?", (later.id,))
        worker_script = textwrap.dedent("""
            import asyncio, sys
            from pathlib import Path
            from imperium_thirdus.codex_runtime import RuntimeTurn
            from imperium_thirdus.controller import ThirdusController
            from imperium_thirdus.store import StateStore

            database, role, gate_path, execution_id = sys.argv[1:]
            gate = Path(gate_path)
            release_recovery = gate / "release-recovery"
            release_probe = gate / "release-probe-stream"

            class Runtime:
                async def start(self): return {"auth_mode": "chatgpt"}
                async def close(self): pass
                async def inspect_thread(self, thread_id):
                    (gate / f"inspected-{role}-{thread_id}").touch()
                    if role == "recovery" and thread_id == "first-thread":
                        deadline = asyncio.get_running_loop().time() + 10
                        while not release_recovery.exists() and asyncio.get_running_loop().time() < deadline:
                            await asyncio.sleep(0.01)
                    turns = (
                        [{"id": "persisted-turn", "status": "completed"}]
                        if role == "recovery" else
                        [{"id": "later-turn", "status": "interrupted"}]
                    )
                    return {"status": "loaded", "turns": turns, "events": []}
                async def resume_thread(self, thread_id, workspace, continuation):
                    (gate / "resumed-probe").touch()
                    return RuntimeTurn(thread_id, "probe-turn", None)
                async def stream(self, turn):
                    (gate / "probe-streaming").touch()
                    deadline = asyncio.get_running_loop().time() + 10
                    while not release_probe.exists() and asyncio.get_running_loop().time() < deadline:
                        await asyncio.sleep(0.01)
                    yield {"thread_id": turn.thread_id, "turn_id": turn.turn_id,
                           "sequence": 1, "method": "turn/completed", "source": "sdk_stream",
                           "payload": {"turn": {"status": "completed"}}}

            class Registry:
                async def select(self, *args): raise AssertionError("unexpected capability discovery")

            async def main():
                store = StateStore(Path(database))
                controller = ThirdusController(store, Runtime(), Registry(), event_rules=[])
                await controller.start()
                if role == "probe":
                    result = await controller.resume(execution_id, "continue later execution")
                    print(f"resumed:{result['status']}")
                    await controller.stop()
                else:
                    await controller.stop()

            asyncio.run(main())
        """)
        repo_root = Path(__file__).resolve().parents[1]
        recovery = await asyncio.create_subprocess_exec(
            sys.executable, "-c", worker_script, str(database), "recovery", str(gate), later.id,
            cwd=repo_root, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        probe = None
        try:
            deadline = time.monotonic() + 12
            while not (gate / "inspected-recovery-first-thread").exists() and recovery.returncode is None and time.monotonic() < deadline:
                await asyncio.sleep(0.025)
            self.assertTrue((gate / "inspected-recovery-first-thread").exists(), "recovery did not claim first execution")
            probe = await asyncio.create_subprocess_exec(
                sys.executable, "-c", worker_script, str(database), "probe", str(gate), later.id,
                cwd=repo_root, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            )
            deadline = time.monotonic() + 12
            while not (gate / "probe-streaming").exists() and probe.returncode is None and time.monotonic() < deadline:
                await asyncio.sleep(0.025)
            if not (gate / "probe-streaming").exists():
                release_probe.touch()
                probe_out, probe_err = await asyncio.wait_for(probe.communicate(), timeout=15)
                self.fail(
                    "probe did not resume later execution: "
                    f"{probe_out.decode('utf-8', errors='replace')}\n"
                    f"{probe_err.decode('utf-8', errors='replace')}"
                )
            self.assertEqual(seed.get_execution(later.id).status, ExecutionStatus.RUNNING)
            release_recovery.touch()
            recovery_out, recovery_err = await asyncio.wait_for(recovery.communicate(), timeout=15)
            self.assertEqual(recovery.returncode, 0, recovery_err.decode("utf-8", errors="replace"))
            self.assertFalse((gate / "inspected-recovery-later-thread").exists(),
                             "recovery reconciled a row after its snapshotted status changed")
            self.assertEqual(seed.get_execution(later.id).status, ExecutionStatus.RUNNING)
            release_probe.touch()
            probe_out, probe_err = await asyncio.wait_for(probe.communicate(), timeout=15)
            self.assertEqual(probe.returncode, 0, probe_err.decode("utf-8", errors="replace"))
            self.assertEqual(seed.get_execution(later.id).status, ExecutionStatus.COMPLETED)
        finally:
            release_recovery.touch()
            release_probe.touch()
            for process in (probe, recovery):
                if process is not None and process.returncode is None:
                    process.kill()
                    await process.communicate()

    async def test_shutdown_does_not_mutate_an_unowned_active_execution(self) -> None:
        objective = self.store.create_objective("request", ["criterion"], str(self.workspace))
        execution = self.store.create_execution(objective.id, str(self.workspace), None)
        self.store.set_execution_runtime(execution.id, "persisted-thread", "persisted-turn")
        runtime = FakeRuntime()
        controller = ThirdusController(self.store, runtime, FakeRegistry(Capability("x", "p", "d")))
        await controller.stop()
        methods = [event.method for event in self.store.list_events(execution.id)]
        self.assertNotIn("execution.controller_detaching", methods)
        self.assertEqual(self.store.get_execution(execution.id).status, ExecutionStatus.RUNNING)
        self.assertEqual(runtime.interrupt_calls, [])
        self.assertTrue(runtime.closed)

    async def test_shutdown_waits_for_dispatched_investigation_to_finish(self) -> None:
        runtime = FakeRuntime()
        controller = ThirdusController(
            self.store, runtime, FakeRegistry(Capability("x", "p", "d")), event_rules=[]
        )
        completed = asyncio.Event()

        async def investigation() -> None:
            await asyncio.sleep(0.04)
            completed.set()

        controller._spawn("dispatched-investigation", investigation())
        await controller.stop()

        self.assertTrue(completed.is_set())
        self.assertTrue(runtime.closed)

    async def test_two_executions_run_and_interact_independently(self) -> None:
        runtime = GatedRuntime()
        controller = ThirdusController(
            self.store, runtime, FakeRegistry(Capability("x", "p", "d")), event_rules=[]
        )
        controller.auth = {"auth_mode": "chatgpt", "plan_type": "plus"}
        first_objective = self.store.create_objective(
            "Write a small summary.", ["Save one sentence."], str(self.workspace)
        )
        second_objective = self.store.create_objective(
            "Count three items.", ["Return the count."], str(self.workspace)
        )
        first_execution = self.store.create_execution(first_objective.id, str(self.workspace), None)
        second_execution = self.store.create_execution(second_objective.id, str(self.workspace), None)
        controller._spawn(
            first_execution.id,
            controller._execute(first_execution.id, "Write a small summary.", None),
        )
        controller._spawn(
            second_execution.id,
            controller._execute(second_execution.id, "Count three items.", None),
        )
        await asyncio.sleep(0)
        first_turn = f"turn-thread-1"
        second_turn = f"turn-thread-2"
        try:
            await asyncio.wait_for(
                asyncio.gather(runtime.started[first_turn].wait(), runtime.started[second_turn].wait()),
                timeout=2,
            )
            first_execution = self.store.get_execution(first_execution.id)
            second_execution = self.store.get_execution(second_execution.id)
            self.assertNotEqual(first_execution.thread_id, second_execution.thread_id)
            self.assertEqual(first_execution.status, ExecutionStatus.RUNNING)
            self.assertEqual(second_execution.status, ExecutionStatus.RUNNING)

            await controller.message(first_execution.id, "Keep the summary to one sentence.")
            self.assertEqual(runtime.messages, [(first_execution.thread_id, first_execution.turn_id,
                                                 "Keep the summary to one sentence.")])
            self.assertEqual(self.store.get_execution(second_execution.id).status, ExecutionStatus.RUNNING)

            first_task = controller._tasks[first_execution.id]
            second_task = controller._tasks[second_execution.id]
            runtime.release[first_turn].set()
            await first_task
            self.assertEqual(self.store.get_execution(first_execution.id).status, ExecutionStatus.COMPLETED)
            self.assertEqual(self.store.get_execution(second_execution.id).status, ExecutionStatus.RUNNING)
            runtime.release[second_turn].set()
            await second_task
            self.assertEqual(self.store.get_execution(second_execution.id).status, ExecutionStatus.COMPLETED)
        finally:
            for gate in runtime.release.values():
                gate.set()
            await controller.stop()

    async def test_dispatch_is_idempotent_and_source_kind_is_policy_data(self) -> None:
        objective = self.store.create_objective(
            "original objective", ["criterion"], str(self.workspace), investigate_on_completion=True,
        )
        self.store.authorize_investigation(objective.id)
        source = self.store.create_execution(objective.id, str(self.workspace), None)
        event = self.store.append_event({
            "execution_id": source.id,
            "event_key": "terminal:source",
            "method": "execution.terminal",
            "source": "controller_receipt",
            "payload": {"status": "completed"},
        })
        capability = Capability("reviewer", "C:/skills/reviewer/SKILL.md", "review")
        registry = FakeRegistry(capability)
        executor = FakeExecutor()
        routes = [{
            "event_type": "execution.completed",
            "source_kind": "objective",
            "capability_id": "reviewer",
            "assignment_type": "review",
            "condition": "objective.investigate_on_completion",
            "requires_explicit_authorization": True,
            "assignment_builder": "fixture",
        }]
        dispatcher = EventDispatcher(
            self.store, registry, executor, routes,
            assignment_builders={"fixture": lambda *_: "review"},
        )
        first = await dispatcher.dispatch(event, "execution.completed", source.id)
        second = await dispatcher.dispatch(event, "execution.completed", source.id)
        self.assertEqual(first[0]["status"], "running")
        self.assertEqual(second[0]["status"], "duplicate_ignored")
        self.assertEqual(len(executor.calls), 1)

        review_execution = self.store.create_execution(
            objective.id, str(self.workspace), capability.id, parent_execution_id=source.id, kind="investigation"
        )
        review_event = self.store.append_event({
            "execution_id": review_execution.id,
            "event_key": "terminal:review",
            "method": "execution.terminal",
            "source": "controller_receipt",
            "payload": {"status": "completed"},
        })
        skipped = await dispatcher.dispatch(review_event, "execution.completed", review_execution.id)
        self.assertEqual(skipped[0]["status"], "skipped")

    async def test_production_controller_dispatches_and_runs_investigation(self) -> None:
        objective = self.store.create_objective(
            "completed source objective", ["inspect its persisted evidence"], str(self.workspace),
            investigate_on_completion=True,
        )
        authorization = self.store.authorize_investigation(objective.id)
        source = self.store.create_execution(objective.id, str(self.workspace), None)
        self.store.set_execution_runtime(source.id, "source-thread", "source-turn")
        self.store.set_execution_status(source.id, ExecutionStatus.COMPLETED)
        source_event = self.store.append_event({
            "execution_id": source.id,
            "event_key": "terminal:production-dispatch",
            "thread_id": "source-thread",
            "turn_id": "source-turn",
            "method": "execution.terminal",
            "source": "controller_receipt",
            "payload": {"status": "completed"},
        })
        capability = Capability(
            "adeptus-inquisition", str(self.root / "skills" / "adeptus-inquisition" / "SKILL.md"),
            "Investigate an assigned execution.",
        )

        class CompletedInvestigationRuntime(FakeRuntime):
            def __init__(self) -> None:
                super().__init__()
                self.assignment: str | None = None
                self.selected_capability: Capability | None = None

            async def create_thread(self, _cwd: Path) -> RuntimeThread:
                return RuntimeThread("investigation-thread", None)

            async def begin_turn(
                self, thread: RuntimeThread, prompt: str, selected: Capability | None = None
            ) -> RuntimeTurn:
                self.assignment = prompt
                self.selected_capability = selected
                return RuntimeTurn(thread.id, "investigation-turn", None)

            async def stream(self, turn: RuntimeTurn):
                yield {
                    "thread_id": turn.thread_id,
                    "turn_id": turn.turn_id,
                    "sequence": 1,
                    "method": "item/completed",
                    "source": "sdk_stream",
                    "payload": {"item": {"type": "agentMessage", "text": "Inspected the persisted bundle."}},
                }
                yield {
                    "thread_id": turn.thread_id,
                    "turn_id": turn.turn_id,
                    "sequence": 2,
                    "method": "turn/completed",
                    "source": "sdk_stream",
                    "payload": {"turn": {"status": "completed"}},
                }

        runtime = CompletedInvestigationRuntime()
        controller = ThirdusController(
            self.store, runtime, FakeRegistry(capability), event_rules=_load_event_rules()
        )
        try:
            outcomes = await controller.dispatcher.dispatch(
                source_event, "execution.completed", source.id
            )
            self.assertEqual(outcomes[0]["status"], "running", outcomes)
            await controller.wait_for_local_tasks()

            dispatch = self.store.list_dispatches(objective.id)[0]
            target = self.store.get_execution(dispatch["target_execution_id"])
            prepared = next(
                event for event in self.store.list_events(target.id)
                if event.method == "investigation.input_prepared"
            )
            payload = prepared.payload
            bundle_path = Path(payload["evidence_bundle_path"])

            self.assertEqual(runtime.selected_capability, capability)
            self.assertIn("Assignment: review", runtime.assignment or "")
            self.assertIn(authorization["authorization_id"], runtime.assignment or "")
            self.assertIn(str(source_event.id), runtime.assignment or "")
            self.assertTrue(bundle_path.is_file())
            self.assertEqual(payload["assignment_type"], "review")
            self.assertEqual(payload["authorization_id"], authorization["authorization_id"])
            self.assertEqual(dispatch["trigger"], "review")
            self.assertEqual(dispatch["status"], "completed")
            self.assertEqual(target.status, ExecutionStatus.COMPLETED)
            self.assertEqual(target.thread_id, "investigation-thread")
            self.assertEqual(target.turn_id, "investigation-turn")
            self.assertEqual(target.result, "Inspected the persisted bundle.")
        finally:
            await controller.stop()

    async def test_blocked_dispatch_retries_after_capability_resolution_recovers(self) -> None:
        objective = self.store.create_objective(
            "original objective", ["criterion"], str(self.workspace),
            investigate_on_completion=True,
        )
        self.store.authorize_investigation(objective.id)
        source = self.store.create_execution(objective.id, str(self.workspace), None)
        event = self.store.append_event({
            "execution_id": source.id,
            "event_key": "terminal:retry-capability",
            "method": "execution.terminal",
            "source": "controller_receipt",
            "payload": {"status": "completed"},
        })
        capability = Capability("reviewer", "C:/skills/reviewer/SKILL.md", "review")

        class FailOnceRegistry:
            def __init__(self) -> None:
                self.attempts = 0

            async def select(self, _workspace: str, _capability_id: str) -> Capability:
                self.attempts += 1
                if self.attempts == 1:
                    raise RuntimeError("temporary discovery failure")
                return capability

        class StartingExecutor:
            async def start_investigation(self, **kwargs: object) -> None:
                target = kwargs["target_execution"]
                self_store.set_execution_runtime(target.id, "review-thread", "review-turn")

        self_store = self.store
        dispatcher = EventDispatcher(
            self.store,
            FailOnceRegistry(),
            StartingExecutor(),
            [{"event_type": "execution.completed", "capability_id": "reviewer",
              "assignment_type": "review", "requires_explicit_authorization": True,
              "assignment_builder": "fixture"}],
            assignment_builders={"fixture": lambda *_: "review"},
        )

        first = await dispatcher.dispatch(event, "execution.completed", source.id)
        second = await dispatcher.dispatch(event, "execution.completed", source.id)

        self.assertEqual(first[0]["status"], "blocked")
        self.assertEqual(second[0]["status"], "running")
        dispatch = self.store.list_dispatches(objective.id)[0]
        target = self.store.get_execution(dispatch["target_execution_id"])
        self.assertEqual(dispatch["status"], "running")
        self.assertEqual(target.status, ExecutionStatus.RUNNING)
        self.assertEqual(len(self.store.list_executions(objective.id)), 2)

    async def test_failed_dispatch_preparation_reuses_target_without_orphaning_queue(self) -> None:
        objective = self.store.create_objective(
            "original objective", ["criterion"], str(self.workspace),
            investigate_on_completion=True,
        )
        self.store.authorize_investigation(objective.id)
        source = self.store.create_execution(objective.id, str(self.workspace), None)
        event = self.store.append_event({
            "execution_id": source.id,
            "event_key": "terminal:retry-preparation",
            "method": "execution.terminal",
            "source": "controller_receipt",
            "payload": {"status": "completed"},
        })
        capability = Capability("reviewer", "C:/skills/reviewer/SKILL.md", "review")

        class FailOnceExecutor:
            def __init__(self) -> None:
                self.attempts = 0

            async def start_investigation(self, **kwargs: object) -> None:
                self.attempts += 1
                if self.attempts == 1:
                    raise RuntimeError("temporary package preparation failure")
                target = kwargs["target_execution"]
                self_store.set_execution_runtime(target.id, "review-thread", "review-turn")

        self_store = self.store
        dispatcher = EventDispatcher(
            self.store,
            FakeRegistry(capability),
            FailOnceExecutor(),
            [{"event_type": "execution.completed", "capability_id": "reviewer",
              "assignment_type": "review", "requires_explicit_authorization": True,
              "assignment_builder": "fixture"}],
            assignment_builders={"fixture": lambda *_: "review"},
        )

        first = await dispatcher.dispatch(event, "execution.completed", source.id)
        dispatch = self.store.list_dispatches(objective.id)[0]
        target_id = dispatch["target_execution_id"]
        self.assertEqual(first[0]["status"], "blocked")
        self.assertEqual(dispatch["status"], "blocked")
        self.assertEqual(self.store.get_execution(target_id).status, ExecutionStatus.RECOVERABLE)

        second = await dispatcher.dispatch(event, "execution.completed", source.id)

        self.assertEqual(second[0]["status"], "running")
        dispatch = self.store.list_dispatches(objective.id)[0]
        self.assertEqual(dispatch["target_execution_id"], target_id)
        self.assertEqual(self.store.get_execution(target_id).status, ExecutionStatus.RUNNING)
        self.assertEqual(len(self.store.list_executions(objective.id)), 2)

    async def test_blocked_dispatch_retries_same_target_after_controller_restart(self) -> None:
        objective = self.store.create_objective(
            "original objective", ["criterion"], str(self.workspace),
            investigate_on_completion=True,
        )
        self.store.authorize_investigation(objective.id)
        source = self.store.create_execution(objective.id, str(self.workspace), None)
        event = self.store.append_event({
            "execution_id": source.id,
            "event_key": "terminal:restart-retry",
            "method": "execution.terminal",
            "source": "controller_receipt",
            "payload": {"status": "completed"},
        })
        capability = Capability("reviewer", "C:/skills/reviewer/SKILL.md", "review")

        class FailOnceExecutor:
            def __init__(self) -> None:
                self.attempts = 0

            async def start_investigation(self, **kwargs: object) -> None:
                self.attempts += 1
                if self.attempts == 1:
                    raise RuntimeError("preparation failed after target creation")
                target = kwargs["target_execution"]
                restarted_store.set_execution_runtime(target.id, "review-thread", "review-turn")

        restarted_store = self.store
        rule = [{
            "event_type": "execution.completed",
            "capability_id": "reviewer",
            "assignment_type": "review",
            "requires_explicit_authorization": True,
            "assignment_builder": "fixture",
        }]
        first_dispatcher = EventDispatcher(
            self.store,
            FakeRegistry(capability),
            FailOnceExecutor(),
            rule,
            assignment_builders={"fixture": lambda **_: "review"},
        )
        first = await first_dispatcher.dispatch(event, "execution.completed", source.id)
        blocked = self.store.list_dispatches(objective.id)[0]
        target_id = blocked["target_execution_id"]
        self.assertEqual(first[0]["status"], "blocked")
        self.assertIsNotNone(target_id)
        self.assertEqual(self.store.get_execution(target_id).status, ExecutionStatus.RECOVERABLE)

        restarted_store = StateStore(self.store.database)

        class StartingExecutor:
            def __init__(self) -> None:
                self.attempts = 0

            async def start_investigation(self, **kwargs: object) -> None:
                self.attempts += 1
                target = kwargs["target_execution"]
                restarted_store.set_execution_runtime(target.id, "review-thread", "review-turn")

        restarted_executor = StartingExecutor()
        restarted_dispatcher = EventDispatcher(
            restarted_store,
            FakeRegistry(capability),
            restarted_executor,
            rule,
            assignment_builders={"fixture": lambda **_: "review"},
        )
        retry_event = restarted_store.get_event(event.id)
        second = await restarted_dispatcher.dispatch(retry_event, "execution.completed", source.id)

        dispatch = restarted_store.list_dispatches(objective.id)[0]
        self.assertEqual(second[0]["status"], "running")
        self.assertEqual(dispatch["target_execution_id"], target_id)
        self.assertEqual(restarted_store.get_execution(target_id).status, ExecutionStatus.RUNNING)
        self.assertEqual(restarted_executor.attempts, 1)
        self.assertEqual(len(restarted_store.list_executions(objective.id)), 2)

    async def test_investigation_assignment_excludes_commissioner_context(self) -> None:
        sentinel = "SYNTHETIC_PREFERRED_VERDICT_FAILURE_7F0A"
        assignment = build_investigation_assignment(
            evidence_path="C:/evidence/bundle.json",
            assignment_type="review",
            source_event_id=17,
            source_execution_id="exe-source",
            authorization_id="dec-explicit",
        )
        self.assertNotIn(sentinel, assignment)
        self.assertNotIn("commissioner trace", assignment.casefold())
        self.assertIn("Read the installed Adeptus Inquisition skill", assignment)
        self.assertIn("C:/evidence/bundle.json", assignment)
        self.assertIn("dec-explicit", assignment)
        self.assertNotIn("INSTALLATION.json", assignment)

    async def test_investigation_assignment_rejects_missing_authorization(self) -> None:
        with self.assertRaisesRegex(ValueError, "explicit investigation authorization"):
            build_investigation_assignment(
                evidence_path="C:/evidence/bundle.json",
                assignment_type="recovery",
                source_event_id=18,
                source_execution_id="exe-source",
                authorization_id="",
            )

    async def test_thread_recovery_pages_history_and_includes_child_threads(self) -> None:
        class PagedRuntime(CodexRuntime):
            async def _app_server_request(self, method: str, params: dict[str, object]) -> object:
                thread_id = params.get("threadId")
                if method == "thread/read":
                    return {"thread": {"id": "root", "status": "notLoaded"}}
                if method == "thread/turns/list" and thread_id == "root":
                    if params.get("cursor") == "page-2":
                        return {
                            "data": [{"id": "root-turn-2", "status": "completed", "items": []}],
                            "nextCursor": None,
                        }
                    return {
                        "data": [{
                            "id": "root-turn-1", "status": "completed",
                            "items": [{"id": "root-item", "type": "agentMessage", "text": "root result"}],
                        }],
                        "nextCursor": "page-2",
                    }
                if method == "thread/turns/list" and thread_id == "child":
                    return {
                        "data": [{
                            "id": "child-turn", "status": "completed",
                            "items": [{"id": "tool-item", "type": "commandExecution", "exitCode": 0}],
                        }],
                        "nextCursor": None,
                    }
                if method == "thread/list" and params.get("parentThreadId") == "root":
                    return {"data": [{"id": "child", "parentThreadId": "root"}], "nextCursor": None}
                if method == "thread/list" and params.get("parentThreadId") == "child":
                    return {"data": [], "nextCursor": None}
                raise AssertionError((method, params))

        snapshot = await PagedRuntime().inspect_thread("root")
        self.assertEqual([turn["id"] for turn in snapshot["turns"]], ["root-turn-1", "root-turn-2"])
        self.assertEqual(snapshot["coverage"]["turn_history"], "complete")
        self.assertEqual(snapshot["coverage"]["child_thread_enumeration"], "complete")
        self.assertIn("child", snapshot["coverage"]["recovered_threads"])
        self.assertTrue(any(event["thread_id"] == "child" for event in snapshot["events"]))


class CliPackageTests(unittest.TestCase):
    def test_cli_exposes_controller_commands(self) -> None:
        parser = build_parser()
        subparsers = next(action for action in parser._actions if action.dest == "command")
        names = set(subparsers.choices)
        self.assertEqual(names, {
            "status", "list-capabilities", "list-objectives", "get-objective", "commission",
            "authorize-investigation", "message-execution", "resolve-decision", "interrupt-execution",
            "resume-execution", "get-evidence", "get-control-request", "replay-dispatches", "purge-obsolete",
        })

    def test_status_controller_uses_read_only_state_store(self) -> None:
        import imperium_thirdus.cli as cli
        from unittest.mock import patch

        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "state.sqlite3"
            StateStore(database)
            args = cli.build_parser().parse_args(["--data-dir", directory, "status"])
            original_controller = cli._controller
            options: dict[str, bool] = {}

            def build_controller(data_dir: Path, *, read_only: bool = False) -> ThirdusController:
                options["read_only"] = read_only
                return original_controller(data_dir, read_only=read_only)

            output = StringIO()
            with patch.object(cli, "_controller", side_effect=build_controller), redirect_stdout(output):
                asyncio.run(cli._run(args))
            self.assertTrue(options["read_only"])
            self.assertEqual(json.loads(output.getvalue())["auth"]["auth_mode"], "not_checked")

    def test_install_documentation_and_skill_use_the_same_path_discovery(self) -> None:
        root = Path(__file__).resolve().parents[1]
        readme = (root / "README.md").read_text(encoding="utf-8")
        skill = (root / "skills" / "imperium-thirdus" / "SKILL.md").read_text(encoding="utf-8")
        operations = (root / "docs" / "OPERATIONS.md").read_text(encoding="utf-8")
        self.assertIn("SetEnvironmentVariable('Path'", readme)
        self.assertIn("Get-Command imperium-thirdus", readme)
        self.assertIn("Get-Command imperium-thirdus", skill)
        self.assertIn("GetFolderPath('UserProfile')", skill)
        self.assertIn("--data-dir $thirdusDataDir", skill)
        self.assertIn("same discovery path", operations)

    def test_conventional_skill_is_present_without_plugin_or_mcp_files(self) -> None:
        root = Path(__file__).resolve().parents[1]
        skill = root / "skills" / "imperium-thirdus" / "SKILL.md"
        self.assertTrue(skill.is_file())
        self.assertFalse((root / "plugins").exists())
        self.assertFalse((root / ".agents").exists())
        self.assertFalse((root / "src" / "imperium_thirdus" / "mcp_server.py").exists())
        self.assertNotIn('"mcp"', (root / "pyproject.toml").read_text(encoding="utf-8"))

    def test_skill_invocation_does_not_embed_a_machine_install_path(self) -> None:
        root = Path(__file__).resolve().parents[1]
        skill = (root / "skills" / "imperium-thirdus" / "SKILL.md").read_text(encoding="utf-8")
        self.assertNotRegex(skill, r"(?i)[A-Z]:\\Users\\")
        self.assertIn("Get-Command imperium-thirdus", skill)
        self.assertIn("mode=ro", (root / "src" / "imperium_thirdus" / "store.py").read_text(encoding="utf-8"))

    def test_status_reads_local_state_without_starting_nested_sdk_or_cli(self) -> None:
        class RuntimeThatMustNotStart:
            async def start(self) -> dict[str, object]:
                raise AssertionError("read-only status started a nested Codex SDK")

        async def exercise() -> dict[str, object]:
            with tempfile.TemporaryDirectory() as directory:
                store = StateStore(Path(directory) / "state.sqlite3")
                controller = ThirdusController(
                    store, RuntimeThatMustNotStart(),
                    FakeRegistry(Capability(id="test", description="test", path=directory)),
                )
                return await _status(controller)

        from unittest.mock import patch

        with patch.object(subprocess, "run", side_effect=AssertionError("status spawned a child process")):
            result = asyncio.run(exercise())
        self.assertEqual(result["auth"]["auth_mode"], "not_checked")
        self.assertIsNone(result["auth"]["requires_openai_auth"])
        self.assertIn("checked before execution", result["auth"]["execution_authentication"])


if __name__ == "__main__":
    unittest.main()
