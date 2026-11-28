"""Idempotent generic event routing; target names and conditions are policy data."""

from __future__ import annotations

from typing import Any, Awaitable, Callable


PackageBuilder = Callable[..., Awaitable[dict[str, Any]] | dict[str, Any]]


class EventDispatcher:
    def __init__(
        self,
        store: Any,
        registry: Any,
        executor: Any,
        rules: list[dict[str, Any]],
        package_builders: dict[str, PackageBuilder],
        assignment_builders: dict[str, Callable[..., str]],
    ) -> None:
        self.store = store
        self.registry = registry
        self.executor = executor
        self.rules = rules
        self.package_builders = package_builders
        self.assignment_builders = assignment_builders

    async def dispatch(self, event: Any, event_type: str, source_execution_id: str) -> list[dict[str, Any]]:
        source = self.store.get_execution(source_execution_id)
        objective = self.store.get_objective(source.objective_id)
        outcomes: list[dict[str, Any]] = []
        for rule in self.rules:
            if not rule.get("enabled", True) or rule.get("event_type") != event_type:
                continue
            source_kind = rule.get("source_kind")
            if source_kind and source_kind != source.kind:
                outcomes.append({
                    "status": "skipped",
                    "reason": f"source execution kind {source.kind!r} does not match {source_kind!r}",
                })
                continue
            condition = rule.get("condition")
            if condition == "objective.investigate_on_completion" and not objective.investigate_on_completion:
                outcomes.append({"status": "skipped", "reason": "objective did not request milestone investigation"})
                continue
            if rule.get("requires_approved_contract") and not objective.contract_approved:
                outcomes.append({"status": "skipped", "reason": "contract approval is required by the target capability"})
                continue
            capability_id = str(rule["capability_id"])
            trigger = str(rule["trigger"])
            dispatch_key = f"event-{event.id}:{capability_id}:{trigger}"
            claimed = self.store.claim_dispatch(
                dispatch_key,
                event.id,
                capability_id,
                source_execution_id=source_execution_id,
                trigger=trigger,
            )
            if not claimed:
                outcomes.append({"status": "duplicate_ignored", "dispatch_key": dispatch_key})
                continue
            try:
                capability = await self.registry.select(source.workspace, capability_id)
                package_builder_key = str(rule["package_builder"])
                assignment_builder_key = str(rule["assignment_builder"])
                package_builder = self.package_builders[package_builder_key]
                assignment_builder = self.assignment_builders[assignment_builder_key]
                target = self.store.create_dispatched_execution(
                    dispatch_key,
                    objective.id,
                    source.id,
                    capability.id,
                    source.workspace,
                )
                await self.executor.start_investigation(
                    target_execution=target,
                    source_execution=source,
                    objective=objective,
                    source_event=event,
                    capability=capability,
                    trigger=trigger,
                    package_builder=package_builder,
                    assignment_builder=assignment_builder,
                )
                self.store.set_dispatch(
                    dispatch_key, "running", target_execution_id=target.id
                )
                outcomes.append({
                    "status": "running",
                    "dispatch_key": dispatch_key,
                    "execution_id": target.id,
                    "capability_id": capability.id,
                })
            except Exception as exc:
                self.store.block_dispatch(
                    dispatch_key, f"{type(exc).__name__}: {exc}"
                )
                outcomes.append({
                    "status": "blocked",
                    "dispatch_key": dispatch_key,
                    "reason": f"{type(exc).__name__}: {exc}",
                })
        return outcomes
