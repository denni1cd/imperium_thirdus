from __future__ import annotations

import asyncio
import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest

from imperium_thirdus.context import (
    build_investigation_assignment,
    compute_installed_skill_digest,
)
from imperium_thirdus.codex_runtime import CodexRuntime, RuntimeThread, RuntimeTurn
from imperium_thirdus.controller import ThirdusController
from imperium_thirdus.domain import Capability, ExecutionStatus, ObjectiveStatus
from imperium_thirdus.event_dispatch import EventDispatcher
from imperium_thirdus.mcp_server import create_server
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

    def test_contract_requires_criteria_and_records_approval(self) -> None:
        empty = self.store.create_objective("request", [], str(self.root))
        with self.assertRaisesRegex(ValueError, "at least one requirement"):
            self.store.approve_contract(empty.id)
        objective = self.store.create_objective("request", ["build it"], str(self.root))
        approval = self.store.approve_contract(objective.id)
        stored = self.store.get_objective(objective.id)
        self.assertTrue(stored.contract_approved)
        self.assertEqual(stored.contract_id, approval["contract_id"])
        self.assertIsNotNone(stored.decisions[0]["resolved_at"])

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
        key = "event-terminal:adeptus-inquisition:MAJOR_MILESTONE"
        self.store.claim_dispatch(
            key, event.id, "adeptus-inquisition", source_execution_id=source.id, trigger="MAJOR_MILESTONE"
        )
        self.store.set_dispatch(key, "ambiguous")

        with self.store._connect() as db:
            db.execute("UPDATE objectives SET updated_at='2000-01-01T00:00:00+00:00'")
        result = self.store.purge_obsolete("2020-01-01T00:00:00+00:00")
        self.assertEqual(result["objectives"], 0)
        self.assertEqual(result["retained_active_or_pending"], 3)


class IsolationAndDispatchTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.workspace = self.root / "workspace"
        self.workspace.mkdir()
        self.store = StateStore(self.root / "state.sqlite3")

    async def asyncTearDown(self) -> None:
        self.temp.cleanup()

    async def test_controller_recovery_does_not_repeat_an_active_turn(self) -> None:
        objective = self.store.create_objective("request", ["criterion"], str(self.workspace))
        execution = self.store.create_execution(objective.id, str(self.workspace), None)
        self.store.set_execution_runtime(execution.id, "persisted-thread", "persisted-turn")
        runtime = FakeRuntime()
        controller = ThirdusController(self.store, runtime, FakeRegistry(Capability("x", "p", "d")))
        outcomes = await controller.recover()
        self.assertEqual(outcomes[0]["status"], "recoverable")
        self.assertEqual(runtime.inspected, ["persisted-thread"])
        self.assertEqual(self.store.get_execution(execution.id).status, ExecutionStatus.RECOVERABLE)
        self.assertEqual(runtime.interrupt_calls, [])

    async def test_controller_close_detaches_without_interrupting_active_execution(self) -> None:
        objective = self.store.create_objective("request", ["criterion"], str(self.workspace))
        execution = self.store.create_execution(objective.id, str(self.workspace), None)
        self.store.set_execution_runtime(execution.id, "persisted-thread", "persisted-turn")
        runtime = FakeRuntime()
        controller = ThirdusController(self.store, runtime, FakeRegistry(Capability("x", "p", "d")))
        await controller.stop()
        methods = [event.method for event in self.store.list_events(execution.id)]
        self.assertIn("execution.controller_detaching", methods)
        self.assertEqual(runtime.interrupt_calls, [])
        self.assertTrue(runtime.closed)

    async def test_two_objectives_run_and_interact_independently(self) -> None:
        runtime = GatedRuntime()
        controller = ThirdusController(
            self.store, runtime, FakeRegistry(Capability("x", "p", "d")), event_rules=[]
        )
        controller.auth = {"auth_mode": "chatgpt", "plan_type": "plus"}
        first = await controller.commission("Write a small summary.", ["Save one sentence."], self.workspace)
        second = await controller.commission("Count three items.", ["Return the count."], self.workspace)
        await asyncio.sleep(0)
        first_turn = f"turn-thread-1"
        second_turn = f"turn-thread-2"
        try:
            await asyncio.wait_for(
                asyncio.gather(runtime.started[first_turn].wait(), runtime.started[second_turn].wait()),
                timeout=2,
            )
            first_execution = self.store.get_execution(first["execution_id"])
            second_execution = self.store.get_execution(second["execution_id"])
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
            contract_id="contract-1", contract_approved=True,
        )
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
            "trigger": "MAJOR_MILESTONE",
            "condition": "objective.investigate_on_completion",
            "requires_approved_contract": True,
            "package_builder": "fixture",
            "assignment_builder": "fixture",
        }]
        dispatcher = EventDispatcher(
            self.store, registry, executor, routes,
            package_builders={"fixture": lambda **_: {}},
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

    async def test_investigation_assignment_excludes_commissioner_context(self) -> None:
        sentinel = "SYNTHETIC_PREFERRED_VERDICT_FAILURE_7F0A"
        assignment = build_investigation_assignment("C:/evidence/event.json", "MAJOR_MILESTONE")
        self.assertNotIn(sentinel, assignment)
        self.assertNotIn("commissioner trace", assignment.casefold())
        self.assertIn("Inspect that evidence directly", assignment)
        self.assertIn("C:/evidence/event.json", assignment)

    async def test_installed_skill_digest_checks_every_declared_file(self) -> None:
        skill = self.root / "skill"
        skill.mkdir()
        source = skill / "SKILL.md"
        source.write_text("review objectively", encoding="utf-8")
        digest = hashlib.sha256(source.read_bytes()).hexdigest().upper()
        manifest = {"source_files": [{"path": "SKILL.md", "sha256": digest}]}
        tree_digest = compute_installed_skill_digest(skill, manifest)
        self.assertEqual(len(tree_digest), 64)
        source.write_text("tampered", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "digest mismatch"):
            compute_installed_skill_digest(skill, manifest)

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


class McpPackageTests(unittest.TestCase):
    def test_server_exposes_objective_tools(self) -> None:
        with tempfile.TemporaryDirectory() as temp:
            server = create_server(Path(temp))
            names = {item.name for item in server._tool_manager.list_tools()}
        self.assertEqual(server.name, "imperium_thirdus")
        self.assertIn("thirdus_commission", names)
        self.assertIn("thirdus_get_evidence", names)
        self.assertIn("thirdus_replay_dispatches", names)
        self.assertEqual(len(names), 13)

    def test_local_plugin_manifests_and_skill_are_present(self) -> None:
        root = Path(__file__).resolve().parents[1]
        plugin = root / "plugins" / "imperium-thirdus"
        manifest = json.loads((plugin / "plugin.json").read_text(encoding="utf-8"))
        mcp_config = json.loads((plugin / "mcp.json").read_text(encoding="utf-8"))
        marketplace = json.loads((root / ".agents" / "plugins" / "marketplace.json").read_text(encoding="utf-8"))
        server_config = mcp_config["mcpServers"]["imperium_thirdus"]
        self.assertEqual(manifest["name"], "imperium-thirdus")
        self.assertEqual(manifest["version"], "0.1.1")
        self.assertTrue(manifest["extensions"]["com.openai"]["requires_local_executor"])
        self.assertEqual(list(mcp_config["mcpServers"]), ["imperium_thirdus"])
        self.assertEqual(server_config["type"], "stdio")
        self.assertEqual(server_config["command"], "py")
        self.assertEqual(server_config["args"], ["-3.10", "-m", "imperium_thirdus.cli", "mcp-stdio"])
        self.assertEqual(server_config["cwd"], "${PLUGIN_ROOT}")
        self.assertNotIn("env_vars", server_config)
        self.assertEqual(
            server_config["env"]["PYTHONPATH"].split(os.pathsep),
            [str(root / "src"), str(root / ".venv" / "Lib" / "site-packages")],
        )
        self.assertEqual(
            Path(server_config["env"]["IMPERIUM_THIRDUS_EVENT_RULES"]),
            root / "src" / "imperium_thirdus" / "event_routes.json",
        )
        self.assertEqual(server_config["env"]["LOCALAPPDATA"], r"C:\Users\Zero\AppData\Local")
        self.assertTrue((plugin / "skills" / "imperium-thirdus" / "SKILL.md").is_file())
        self.assertEqual(marketplace["plugins"][0]["name"], "imperium-thirdus")


if __name__ == "__main__":
    unittest.main()
