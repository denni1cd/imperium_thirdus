"""Official Codex SDK adapter and narrowly scoped App Server access."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from enum import Enum
import os
from pathlib import Path
from typing import Any, AsyncIterator

from openai_codex import (
    ApprovalMode,
    AsyncCodex,
    CodexConfig,
    Sandbox,
    SkillInput,
    TextInput,
    __version__ as SDK_VERSION,
)

from .domain import Capability


def _codex_config_for_platform(platform_name: str) -> CodexConfig:
    """Prefer Windows' supported native sandbox when this device can provide it."""
    overrides = ("features.prefer_mxc=true",) if platform_name == "nt" else ()
    return CodexConfig(config_overrides=overrides)


def normalize_status(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, Enum):
        value = value.value
    elif isinstance(value, dict):
        value = value.get("value", value.get("status", value.get("type")))
        if value is None:
            return None
    token = str(value).strip().rsplit(".", 1)[-1]
    folded = token.casefold().replace("-", "_").replace(" ", "_")
    return {"inprogress": "in_progress", "notloaded": "not_loaded"}.get(folded, folded)


def _payload_dict(value: Any) -> dict[str, Any]:
    if hasattr(value, "model_dump"):
        return value.model_dump(by_alias=True, exclude_none=True, mode="json")
    if isinstance(value, dict):
        return value
    return {"value": str(value)}


@dataclass(slots=True)
class RuntimeThread:
    id: str
    value: Any


@dataclass(slots=True)
class RuntimeTurn:
    thread_id: str
    turn_id: str
    handle: Any


class CodexRuntime:
    """Owns one SDK connection and starts independent persisted Codex threads."""

    def __init__(self, *, sandbox: str = "workspace-write", approval_mode: str = "auto_review") -> None:
        self.sandbox = Sandbox(sandbox)
        self.approval_mode = ApprovalMode(approval_mode)
        self._codex: AsyncCodex | None = None
        self._handles: dict[tuple[str, str], Any] = {}

    async def start(self) -> dict[str, Any]:
        if self._codex is not None:
            return await self.auth_snapshot()
        if os.environ.get("OPENAI_API_KEY") or os.environ.get("CODEX_API_KEY"):
            raise RuntimeError("Refusing execution while API-key credentials are configured in this process")
        codex = AsyncCodex(config=_codex_config_for_platform(os.name))
        await codex.__aenter__()
        self._codex = codex
        try:
            return await self.auth_snapshot()
        except BaseException:
            await self.close()
            raise

    async def close(self) -> None:
        codex, self._codex = self._codex, None
        self._handles.clear()
        if codex is not None:
            await codex.close()

    def _require_codex(self) -> AsyncCodex:
        if self._codex is None:
            raise RuntimeError("Codex runtime is not connected")
        return self._codex

    async def _app_server_request(self, method: str, params: dict[str, Any]) -> Any:
        """Use the SDK's App Server bridge only for methods without a typed SDK wrapper."""
        codex = self._require_codex()
        client = getattr(codex, "_client", None)
        sync_client = getattr(client, "_sync", None)
        request = getattr(sync_client, "_request_raw", None)
        if request is None:
            raise RuntimeError(f"Codex SDK {SDK_VERSION} has no App Server bridge for {method}")
        return await asyncio.to_thread(request, method, params)

    async def auth_snapshot(self) -> dict[str, Any]:
        codex = self._require_codex()
        response = await codex.account()
        account = response.account
        account_data = account.model_dump(
            by_alias=True, exclude={"email", "userId", "accountId"}
        ) if account else {}
        account_type = account_data.get("type")
        if account_type != "chatgpt" or not response.requires_openai_auth:
            raise RuntimeError(
                f"Refusing execution: SDK account mode is {account_type!r}; expected ChatGPT subscription auth"
            )
        limits_response = await self._app_server_request("account/rateLimits/read", {})
        limits = limits_response.get("rateLimits", {}) if isinstance(limits_response, dict) else {}
        if not limits:
            raise RuntimeError("Refusing execution: no ChatGPT rate-limit snapshot is available")
        reached = limits.get("rateLimitReachedType")
        if reached:
            raise RuntimeError(f"Refusing execution: ChatGPT subscription limit reached ({reached})")
        primary = limits.get("primary") or {}
        secondary = limits.get("secondary") or {}
        credits = limits.get("credits") or {}
        return {
            "auth_mode": account_type,
            "plan_type": account_data.get("planType") or limits.get("planType"),
            "requires_openai_auth": response.requires_openai_auth,
            "sdk_version": SDK_VERSION,
            "sandbox": self.sandbox.value,
            "approval_mode": self.approval_mode.value,
            "rate_limit_reached_type": reached,
            "primary": {
                "used_percent": primary.get("usedPercent"),
                "window_minutes": primary.get("windowDurationMins"),
            },
            "secondary": {
                "used_percent": secondary.get("usedPercent"),
                "window_minutes": secondary.get("windowDurationMins"),
            },
            "credits_available": credits.get("hasCredits"),
            "credits_unlimited": credits.get("unlimited"),
        }

    async def workspace_runtime_context(self, cwd: Path) -> dict[str, Any]:
        """Read effective Codex config using the same cwd as the execution thread."""
        lexical = Path(os.path.abspath(Path(cwd).expanduser()))
        root = lexical.resolve(strict=True)
        if os.path.normcase(str(root)) != os.path.normcase(str(lexical)):
            raise ValueError(f"Refusing workspace config lookup through a symlink or junction: {lexical}")
        if not root.is_dir():
            raise NotADirectoryError(root)
        response = await self._app_server_request("config/read", {"cwd": str(root)})
        config = response.get("config", {}) if isinstance(response, dict) else {}
        return {
            "model": config.get("model") if isinstance(config, dict) else None,
            "model_config_cwd": str(root),
            "model_source": "app_server_config_read_effective_workspace",
        }

    async def discover_skills(self, cwd: Path) -> list[dict[str, Any]]:
        root = Path(cwd).resolve()
        if not root.is_dir():
            raise NotADirectoryError(root)
        result = await self._app_server_request(
            "skills/list", {"cwds": [str(root)], "forceReload": True}
        )
        rows: list[dict[str, Any]] = []
        for cwd_row in result.get("data", []) if isinstance(result, dict) else []:
            if Path(cwd_row.get("cwd", "")).resolve() != root:
                continue
            for skill in cwd_row.get("skills", []):
                rows.append({
                    "name": skill.get("name"),
                    "path": skill.get("path"),
                    "scope": skill.get("scope"),
                    "enabled": bool(skill.get("enabled")),
                    "plugin_id": skill.get("pluginId"),
                    "description": skill.get("description") or "",
                })
        return rows

    async def create_thread(self, cwd: Path) -> RuntimeThread:
        lexical = Path(os.path.abspath(Path(cwd).expanduser()))
        root = lexical.resolve(strict=True)
        if os.path.normcase(str(root)) != os.path.normcase(str(lexical)):
            raise ValueError(f"Refusing Codex thread creation through a symlink or junction: {lexical}")
        if not root.is_dir():
            raise NotADirectoryError(root)
        thread = await self._require_codex().thread_start(
            cwd=str(root),
            approval_mode=self.approval_mode,
            sandbox=self.sandbox,
            ephemeral=False,
        )
        return RuntimeThread(id=thread.id, value=thread)

    def _input(self, prompt: str, capability: Capability | None) -> str | list[Any]:
        if capability is None:
            return prompt
        return [
            TextInput(text=f"${capability.id}\n\n{prompt}"),
            SkillInput(name=capability.id, path=capability.path),
        ]

    async def begin_turn(
        self, thread: RuntimeThread, prompt: str, capability: Capability | None = None
    ) -> RuntimeTurn:
        handle = await thread.value.turn(
            self._input(prompt, capability),
            approval_mode=self.approval_mode,
            sandbox=self.sandbox,
            source="imperium-thirdus",
        )
        self._handles[(thread.id, handle.id)] = handle
        return RuntimeTurn(thread_id=thread.id, turn_id=handle.id, handle=handle)

    async def stream(self, turn: RuntimeTurn) -> AsyncIterator[dict[str, Any]]:
        sequence = 0
        try:
            async for notification in turn.handle.stream():
                sequence += 1
                method = getattr(notification, "method", type(notification).__name__)
                payload = _payload_dict(getattr(notification, "payload", {}))
                yield {
                    "thread_id": payload.get("threadId", turn.thread_id),
                    "turn_id": payload.get("turnId", turn.turn_id),
                    "sequence": sequence,
                    "method": method,
                    "source": "sdk_stream",
                    "payload": payload,
                }
        finally:
            self._handles.pop((turn.thread_id, turn.turn_id), None)

    async def inspect_thread(self, thread_id: str, *, limit: int = 500) -> dict[str, Any]:
        thread_response = await self._app_server_request("thread/read", {"threadId": thread_id})
        thread = thread_response.get("thread", {}) if isinstance(thread_response, dict) else {}
        recovered_events: list[dict[str, Any]] = []
        warnings: list[str] = []
        root_turns: list[dict[str, Any]] = []
        thread_turns: dict[str, list[dict[str, Any]]] = {}
        page_count = 0
        thread_ids = [thread_id]
        child_enumeration_complete = True
        seen = {thread_id}

        async def collect_turns(current_thread_id: str) -> list[dict[str, Any]]:
            cursor: str | None = None
            rows: list[dict[str, Any]] = []
            nonlocal page_count
            for _ in range(1000):
                params: dict[str, Any] = {
                    "threadId": current_thread_id,
                    "limit": min(limit, 100),
                    "sortDirection": "asc",
                    "itemsView": "full",
                }
                if cursor:
                    params["cursor"] = cursor
                response = await self._app_server_request("thread/turns/list", params)
                if not isinstance(response, dict):
                    warnings.append(f"thread/turns/list returned an unexpected response for {current_thread_id}")
                    break
                page = response.get("data", [])
                if not isinstance(page, list):
                    warnings.append(f"thread/turns/list omitted its data array for {current_thread_id}")
                    break
                page_count += 1
                rows.extend(turn for turn in page if isinstance(turn, dict))
                next_cursor = response.get("nextCursor")
                if not next_cursor:
                    if len(page) >= params["limit"]:
                        warnings.append(
                            f"thread/turns/list reached its page limit without a continuation cursor for {current_thread_id}"
                        )
                    break
                if next_cursor == cursor:
                    warnings.append(f"thread/turns/list repeated a cursor for {current_thread_id}")
                    break
                cursor = str(next_cursor)
            else:
                warnings.append(f"thread/turns/list exceeded 1000 pages for {current_thread_id}")
            return rows

        queue = [thread_id]
        while queue and len(seen) <= 1000:
            current_thread_id = queue.pop(0)
            try:
                turns = await collect_turns(current_thread_id)
            except Exception as exc:
                warnings.append(
                    f"Could not recover turns for {current_thread_id}: {type(exc).__name__}: {exc}"
                )
                turns = []
                if current_thread_id == thread_id:
                    child_enumeration_complete = False
            if current_thread_id == thread_id:
                root_turns = turns
            thread_turns[current_thread_id] = [
                {
                    "id": turn.get("id"),
                    "status": normalize_status(turn.get("status")),
                    "started_at": turn.get("startedAt"),
                    "completed_at": turn.get("completedAt"),
                }
                for turn in turns
            ]
            for turn in turns:
                turn_id = turn.get("id")
                items = turn.get("items", [])
                if not isinstance(items, list):
                    warnings.append(f"Turn {turn_id} has no complete item list in {current_thread_id}")
                    continue
                for index, item in enumerate(items):
                    item_payload = item.model_dump(by_alias=True, exclude_none=True, mode="json") \
                        if hasattr(item, "model_dump") else item
                    item_id = item_payload.get("id") if isinstance(item_payload, dict) else None
                    recovered_events.append({
                        "thread_id": current_thread_id,
                        "turn_id": turn_id,
                        "sequence": index,
                        "event_key": f"recovery:{current_thread_id}:{turn_id}:{item_id or index}",
                        "method": "appServer/recoveredItem",
                        "source": "app_server_recovery",
                        "payload": {"turn_status": normalize_status(turn.get("status")), "item": item_payload},
                    })
            try:
                cursor = None
                for _ in range(100):
                    params = {"parentThreadId": current_thread_id, "limit": 100, "sortDirection": "asc"}
                    if cursor:
                        params["cursor"] = cursor
                    response = await self._app_server_request("thread/list", params)
                    if not isinstance(response, dict) or not isinstance(response.get("data"), list):
                        raise RuntimeError("thread/list did not return a data array")
                    page = response["data"]
                    for child in page:
                        if not isinstance(child, dict) or not child.get("id"):
                            continue
                        child_id = str(child["id"])
                        parent_id = child.get("parentThreadId")
                        if parent_id and str(parent_id) != current_thread_id:
                            continue
                        if child_id not in seen:
                            seen.add(child_id)
                            thread_ids.append(child_id)
                            queue.append(child_id)
                    next_cursor = response.get("nextCursor")
                    if not next_cursor:
                        if len(page) >= params["limit"]:
                            child_enumeration_complete = False
                            warnings.append(
                                f"thread/list reached its page limit without a continuation cursor for {current_thread_id}"
                            )
                        break
                    if next_cursor == cursor:
                        raise RuntimeError("thread/list repeated a cursor")
                    cursor = str(next_cursor)
                else:
                    raise RuntimeError("thread/list exceeded 100 pages")
            except Exception as exc:
                child_enumeration_complete = False
                warnings.append(
                    f"Could not enumerate child threads for {current_thread_id}: {type(exc).__name__}: {exc}"
                )
                if current_thread_id == thread_id:
                    break
        if queue:
            child_enumeration_complete = False
            warnings.append("Child-thread recovery exceeded 1000 related threads")

        return {
            "thread_id": thread_id,
            "status": normalize_status(thread.get("status")),
            "turns": [
                {
                    "id": turn.get("id"),
                    "status": normalize_status(turn.get("status")),
                    "started_at": turn.get("startedAt"),
                    "completed_at": turn.get("completedAt"),
                }
                for turn in root_turns
            ],
            "thread_turns": thread_turns,
            "events": recovered_events,
            "coverage": {
                "recovered_threads": thread_ids,
                "turn_history": "partial" if warnings else "complete",
                "child_thread_enumeration": "complete" if child_enumeration_complete else "partial",
                "turn_pages_read": page_count,
                "warnings": warnings,
            },
        }

    async def message(self, thread_id: str, turn_id: str, text: str) -> None:
        handle = self._handles.get((thread_id, turn_id))
        if handle is not None:
            await handle.steer(text)
            return
        codex = self._require_codex()
        await codex._client.turn_steer(thread_id, turn_id, text)

    async def interrupt(self, thread_id: str, turn_id: str) -> None:
        handle = self._handles.get((thread_id, turn_id))
        if handle is not None:
            await handle.interrupt()
            return
        codex = self._require_codex()
        await codex._client.turn_interrupt(thread_id, turn_id)

    async def resume_thread(
        self,
        thread_id: str,
        cwd: Path,
        prompt: str,
        capability: Capability | None = None,
    ) -> RuntimeTurn:
        lexical = Path(os.path.abspath(Path(cwd).expanduser()))
        root = lexical.resolve(strict=True)
        if os.path.normcase(str(root)) != os.path.normcase(str(lexical)):
            raise ValueError(f"Refusing Codex thread resume through a symlink or junction: {lexical}")
        thread = await self._require_codex().thread_resume(
            thread_id,
            cwd=str(root),
            include_turns=True,
            approval_mode=self.approval_mode,
            sandbox=self.sandbox,
        )
        after_resume = lexical.resolve(strict=True)
        if os.path.normcase(str(after_resume)) != os.path.normcase(str(root)):
            raise ValueError("Authorized workspace changed while resuming the Codex thread")
        handle = await thread.turn(
            self._input(prompt, capability),
            approval_mode=self.approval_mode,
            sandbox=self.sandbox,
            source="imperium-thirdus-resume",
        )
        self._handles[(thread_id, handle.id)] = handle
        return RuntimeTurn(thread_id=thread_id, turn_id=handle.id, handle=handle)
