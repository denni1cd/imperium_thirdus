"""Native Codex skill discovery and generic capability selection."""

from __future__ import annotations

from pathlib import Path

from .codex_runtime import CodexRuntime
from .domain import Capability


class CapabilityRegistry:
    """Refreshes from App Server metadata; it does not maintain a parallel skill catalog."""

    def __init__(self, runtime: CodexRuntime) -> None:
        self.runtime = runtime

    async def discover(self, cwd: Path) -> list[Capability]:
        rows = await self.runtime.discover_skills(Path(cwd))
        return [
            Capability(
                id=str(row.get("name", "")),
                path=str(row.get("path", "")),
                description=str(row.get("description", "")),
                scope=row.get("scope"),
                plugin_id=row.get("plugin_id"),
                enabled=bool(row.get("enabled")),
            )
            for row in rows
            if row.get("name") and row.get("path")
        ]

    async def select(self, cwd: Path, capability_id: str) -> Capability:
        matches = [item for item in await self.discover(cwd) if item.id == capability_id]
        if not matches:
            raise LookupError(f"Capability {capability_id!r} was not discovered for {Path(cwd).resolve()}")
        if len(matches) > 1:
            paths = ", ".join(item.path for item in matches)
            raise LookupError(f"Capability {capability_id!r} is ambiguous; discovered paths: {paths}")
        capability = matches[0]
        if not capability.enabled:
            raise LookupError(f"Capability {capability_id!r} is disabled in native Codex discovery")
        return capability
