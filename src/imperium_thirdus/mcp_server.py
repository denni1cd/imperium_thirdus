"""Local MCP tools for ChatGPT Work and the Codex desktop app."""

from __future__ import annotations

from contextlib import asynccontextmanager
import json
import os
from pathlib import Path
from typing import Any, AsyncIterator

from mcp.server.mcpserver import MCPServer

from .capabilities import CapabilityRegistry
from .codex_runtime import CodexRuntime
from .controller import ThirdusController
from .store import StateStore


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, indent=2, default=str)


def default_data_dir() -> Path:
    base = os.environ.get("LOCALAPPDATA")
    return Path(base) / "ImperiumThirdus" if base else Path.home() / ".imperium-thirdus"


def _load_event_rules() -> list[dict[str, Any]]:
    configured = os.environ.get("IMPERIUM_THIRDUS_EVENT_RULES")
    path = Path(configured) if configured else Path(__file__).with_name("event_routes.json")
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict) or not isinstance(data.get("rules"), list):
        raise ValueError(f"Event routes file must contain a rules array: {path}")
    return data["rules"]


def create_server(data_dir: Path | None = None) -> MCPServer:
    """Build an MCP server. The SQLite database persists across Work conversations."""
    root = Path(data_dir or default_data_dir()).expanduser().resolve()
    store = StateStore(root / "state.sqlite3")
    runtime = CodexRuntime()
    rules = _load_event_rules()
    controller = ThirdusController(store, runtime, CapabilityRegistry(runtime), event_rules=rules)

    @asynccontextmanager
    async def lifespan(_server: MCPServer) -> AsyncIterator[None]:
        await controller.start()
        try:
            yield None
        finally:
            await controller.stop()

    server = MCPServer(
        name="imperium_thirdus",
        title="Imperium Thirdus",
        version="0.1.1",
        description="Persistent objective orchestration on the local ChatGPT subscription runtime.",
        instructions=(
            "Use these tools as the authoritative interface to persistent Thirdus objectives. "
            "Every objective is independent of this Work conversation. Save returned IDs and use "
            "them to inspect or interact with the same objective in later conversations. Ask the "
            "Emperor before approving an acceptance contract. Select a capability only when the "
            "Emperor specifies one or a supplied strategy identifies one. Never claim runtime "
            "actions without consulting their recorded evidence."
        ),
        lifespan=lifespan,
    )

    @server.tool(description="Show native subscription auth status and current execution IDs.")
    async def thirdus_status() -> str:
        auth = controller.auth or {}
        return _json({
            "auth": auth,
            "database": str(store.database),
            "objectives": await controller.list_objectives(),
            "active_executions": [
                {"id": item.id, "objective_id": item.objective_id, "status": item.status.value}
                for item in store.active_executions()
            ],
        })

    @server.tool(description="Discover native Codex skills available in the assigned workspace.")
    async def thirdus_list_capabilities(workspace: str) -> str:
        return _json(await controller.list_capabilities(Path(workspace)))

    @server.tool(description="Create a durable objective and start a new independent Codex execution.")
    async def thirdus_commission(
        original_request: str,
        requirements: list[str],
        workspace: str,
        capability_id: str | None = None,
        strategy: str | None = None,
        investigate_on_completion: bool = False,
        contract_id: str | None = None,
    ) -> str:
        return _json(await controller.commission(
            original_request,
            requirements,
            Path(workspace),
            capability_id,
            strategy,
            investigate_on_completion=investigate_on_completion,
            contract_id=contract_id,
        ))

    @server.tool(description="List durable objectives, optionally filtered by status.")
    async def thirdus_list_objectives(status: str | None = None) -> str:
        return _json(await controller.list_objectives(status))

    @server.tool(description="Inspect an objective, its executions, artifacts, decisions, and event dispatches.")
    async def thirdus_get_objective(objective_id: str) -> str:
        return _json(await controller.get_objective(objective_id))

    @server.tool(description="Explicitly approve the frozen requirements contract for an objective.")
    async def thirdus_approve_contract(objective_id: str) -> str:
        return _json(await controller.approve_objective(objective_id))

    @server.tool(description="Send a clarification or decision to one active execution.")
    async def thirdus_message_execution(
        execution_id: str, text: str, decision: bool = False
    ) -> str:
        return _json(await controller.message(execution_id, text, decision=decision))

    @server.tool(description="Resolve a pending objective decision with the Emperor's explicit resolution.")
    async def thirdus_resolve_decision(decision_id: str, resolution: str) -> str:
        return _json(await controller.resolve_decision(decision_id, resolution))

    @server.tool(description="Interrupt one selected execution without affecting other objectives.")
    async def thirdus_interrupt_execution(execution_id: str) -> str:
        return _json(await controller.interrupt(execution_id))

    @server.tool(description="Continue a selected interrupted or recoverable execution with new instructions.")
    async def thirdus_resume_execution(execution_id: str, continuation: str) -> str:
        return _json(await controller.resume(execution_id, continuation))

    @server.tool(description="Read paginated, integrity-checked runtime evidence for one execution.")
    async def thirdus_get_evidence(
        execution_id: str, after_id: int = 0, limit: int = 100
    ) -> str:
        return _json(await controller.get_evidence(execution_id, after_id=after_id, limit=limit))

    @server.tool(description="Replay eligible terminal event routes; dispatch claims remain idempotent.")
    async def thirdus_replay_dispatches(objective_id: str | None = None) -> str:
        return _json(await controller.replay_pending_dispatches(objective_id))

    @server.tool(description="Purge only expired terminal objectives with no pending work or decisions.")
    async def thirdus_purge_obsolete(older_than_utc: str) -> str:
        return _json(await controller.purge(older_than_utc))

    return server
