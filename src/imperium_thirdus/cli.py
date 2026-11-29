"""Command-line interface for the local Imperium Thirdus controller."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
from pathlib import Path
from typing import Any

from .capabilities import CapabilityRegistry
from .codex_runtime import CodexRuntime
from .controller import ThirdusController
from .store import StateStore


_READ_ONLY_COMMANDS = frozenset({
    "status", "list-objectives", "get-objective", "get-evidence",
    "get-artifact", "get-control-request",
})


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


def _controller(data_dir: Path, *, read_only: bool = False) -> ThirdusController:
    store = StateStore(data_dir / "state.sqlite3", read_only=read_only)
    runtime = CodexRuntime()
    return ThirdusController(
        store, runtime, CapabilityRegistry(runtime), event_rules=_load_event_rules()
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="imperium-thirdus",
        description="Read and manage persistent Imperium Thirdus objectives.",
    )
    parser.add_argument("--data-dir", type=Path, default=default_data_dir())
    commands = parser.add_subparsers(dest="command", required=True)

    commands.add_parser("status", help="Read persisted controller status without starting Codex.")

    capabilities = commands.add_parser("list-capabilities", help="Discover native skills in a workspace.")
    capabilities.add_argument("workspace", type=Path)

    objectives = commands.add_parser("list-objectives", help="List persisted objectives.")
    objectives.add_argument("--status")

    objective = commands.add_parser("get-objective", help="Inspect one objective and its executions.")
    objective.add_argument("objective_id")

    commission = commands.add_parser("commission", help="Create an objective and run it in a native Codex thread.")
    commission.add_argument("--original-request", required=True)
    commission.add_argument("--requirement", action="append", default=[])
    commission.add_argument("--workspace", type=Path, required=True)
    commission.add_argument("--capability-id")
    commission.add_argument(
        "--assignment",
        dest="delegate_assignment",
        help="Complete task brief for a selected capability; kept separate from the original objective.",
    )
    commission.add_argument("--strategy")
    commission.add_argument("--investigate-on-completion", action="store_true")

    authorize = commands.add_parser(
        "authorize-investigation",
        help="Explicitly authorize event-driven Inquisition review or recovery for an objective.",
    )
    authorize.add_argument("objective_id")

    message = commands.add_parser("message-execution", help="Send a message to one active execution.")
    message.add_argument("execution_id")
    message.add_argument("text")
    message.add_argument("--decision", action="store_true")

    decision = commands.add_parser("resolve-decision", help="Resolve a recorded objective decision.")
    decision.add_argument("decision_id")
    decision.add_argument("resolution")

    interrupt = commands.add_parser("interrupt-execution", help="Interrupt one selected execution.")
    interrupt.add_argument("execution_id")

    resume = commands.add_parser("resume-execution", help="Continue a recoverable execution with new instructions.")
    resume.add_argument("execution_id")
    resume.add_argument("continuation")

    evidence = commands.add_parser("get-evidence", help="Read paginated evidence for one execution.")
    evidence.add_argument("execution_id")
    evidence.add_argument("--after-id", type=int, default=0)
    evidence.add_argument("--limit", type=int, default=100)

    control_request = commands.add_parser(
        "get-control-request", help="Inspect the durable outcome of a cross-process message or interrupt."
    )
    control_request.add_argument("request_id")

    replay = commands.add_parser("replay-dispatches", help="Replay eligible idempotent event dispatches.")
    replay.add_argument("objective_id", nargs="?")

    purge = commands.add_parser("purge-obsolete", help="Purge only safe, obsolete terminal objectives.")
    purge.add_argument("older_than_utc")

    require_review = commands.add_parser(
        "require-review", help="Require explicit acceptance review for an existing objective."
    )
    require_review.add_argument("objective_id")
    require_review.add_argument("--reason", default="")

    followup = commands.add_parser(
        "continue-objective", help="Append a review, correction, or follow-up execution to an objective."
    )
    followup.add_argument("objective_id")
    followup.add_argument("--capability-id", required=True)
    followup.add_argument("--assignment", required=True)
    followup.add_argument("--kind", choices=("review", "correction", "followup"), default="followup")

    review = commands.add_parser(
        "record-review", help="Record a completed native child review against the current objective snapshot."
    )
    review.add_argument("objective_id")
    review.add_argument("--execution-id", required=True)
    review.add_argument("--reviewer-thread-id", required=True)
    review.add_argument("--outcome", choices=("accepted", "changes_requested", "blocked", "contract_defect"), required=True)
    review.add_argument("--rationale", required=True)

    register = commands.add_parser(
        "register-artifact", help="Register a workspace artifact after validating its expected SHA-256."
    )
    register.add_argument("execution_id")
    register.add_argument("path")
    register.add_argument("--sha256", required=True)
    register.add_argument("--kind", default="deliverable")

    artifact = commands.add_parser("get-artifact", help="Retrieve a hash-verified workspace artifact.")
    artifact.add_argument("artifact_id")
    return parser


def _print_json(value: Any) -> None:
    print(json.dumps(value, ensure_ascii=False, indent=2, default=str))


async def _status(controller: ThirdusController) -> dict[str, Any]:
    # Status must not start an SDK, run recovery, or replay dispatches: Work may
    # invoke this read-only command from a sandbox without network access.
    # Execution commands still require CodexRuntime's subscription auth snapshot.
    auth = {
        "auth_mode": "not_checked",
        "requires_openai_auth": None,
        "authentication_check": "skipped by read-only status",
        "execution_authentication": "ChatGPT subscription and live rate limits are checked before execution",
    }
    controller.auth = auth
    return {
        "auth": auth,
        "database": str(controller.store.database),
        "objectives": await controller.list_objectives(),
        "active_executions": [
            {"id": item.id, "objective_id": item.objective_id, "status": item.status.value}
            for item in controller.store.active_executions()
        ],
    }


async def _route_live_control_request(
    controller: ThirdusController, args: argparse.Namespace
) -> dict[str, Any] | None:
    if args.command not in {"message-execution", "interrupt-execution"}:
        return None
    execution = controller.store.get_execution(args.execution_id)
    if execution.status.value != "running":
        return None
    action = "message" if args.command == "message-execution" else "interrupt"
    payload = (
        {"text": args.text, "decision": bool(args.decision)}
        if action == "message" else {}
    )
    request = controller.store.enqueue_control_request(execution.id, action, payload)
    owner_id = request["owner_session_id"]
    deadline = asyncio.get_running_loop().time() + 60
    while True:
        current = controller.store.get_control_request(request["request_id"])
        if current["status"] in {"delivered", "failed", "ambiguous"}:
            return {
                "execution_id": execution.id,
                "request_id": current["request_id"],
                "owner_session_id": owner_id,
                "action": action,
                "thread_id": current["thread_id"],
                "turn_id": current["turn_id"],
                "status": current["status"],
                "result": current["result"],
                "error": current["error"],
            }
        if not controller.store.controller_session_is_alive(owner_id):
            controller.store.retire_dead_controller_session(
                owner_id,
                "Controller owner exited before acknowledging this request; claimed actions are ambiguous.",
            )
            continue
        if asyncio.get_running_loop().time() >= deadline:
            return {
                "execution_id": execution.id,
                "request_id": current["request_id"],
                "owner_session_id": owner_id,
                "action": action,
                "thread_id": current["thread_id"],
                "turn_id": current["turn_id"],
                "status": current["status"],
                "error": "The request is still pending; use get-control-request with this request_id. Do not submit it again.",
            }
        await asyncio.sleep(0.05)


async def _run(args: argparse.Namespace) -> None:
    controller = _controller(
        args.data_dir.expanduser().resolve(), read_only=args.command in _READ_ONLY_COMMANDS
    )
    if args.command == "status":
        _print_json(await _status(controller))
        return

    if args.command == "list-capabilities":
        await controller.runtime.start()
        try:
            _print_json(await controller.list_capabilities(args.workspace))
        finally:
            await controller.runtime.close()
        return

    if args.command == "list-objectives":
        _print_json(await controller.list_objectives(args.status))
        return
    if args.command == "get-objective":
        _print_json(await controller.get_objective(args.objective_id))
        return
    if args.command == "get-evidence":
        _print_json(await controller.get_evidence(args.execution_id, after_id=args.after_id, limit=args.limit))
        return
    if args.command == "get-artifact":
        _print_json(await controller.get_artifact(args.artifact_id))
        return
    if args.command == "register-artifact":
        artifact_id = controller.register_artifact(
            args.execution_id, args.path, expected_sha256=args.sha256, kind=args.kind
        )
        _print_json({"artifact_id": artifact_id, "execution_id": args.execution_id})
        return
    if args.command == "require-review":
        _print_json(controller.require_review(args.objective_id, reason=args.reason))
        return
    if args.command == "get-control-request":
        _print_json(controller.store.get_control_request(args.request_id))
        return

    control_receipt = await _route_live_control_request(controller, args)
    if control_receipt is not None:
        _print_json(control_receipt)
        return

    await controller.start()
    try:
        if args.command == "commission":
            receipt = await controller.commission(
                args.original_request,
                args.requirement,
                args.workspace,
                args.capability_id,
                args.strategy,
                delegate_assignment=args.delegate_assignment,
                investigate_on_completion=args.investigate_on_completion,
            )
            task = controller._tasks.get(receipt["execution_id"])
            if task is not None:
                await task
            await controller.wait_for_local_tasks()
            _print_json({**receipt, "objective": await controller.get_objective(receipt["objective_id"])})
        elif args.command == "continue-objective":
            receipt = await controller.continue_objective(
                args.objective_id, capability_id=args.capability_id, kind=args.kind,
                assignment=args.assignment,
            )
            await controller.wait_for_local_tasks()
            _print_json({**receipt, "objective": await controller.get_objective(args.objective_id)})
        elif args.command == "record-review":
            _print_json(await controller.record_review(
                args.objective_id, args.execution_id, reviewer_thread_id=args.reviewer_thread_id,
                outcome=args.outcome, rationale=args.rationale,
            ))
        elif args.command == "authorize-investigation":
            _print_json(await controller.authorize_objective_investigation(args.objective_id))
        elif args.command == "message-execution":
            _print_json(await controller.message(args.execution_id, args.text, decision=args.decision))
        elif args.command == "resolve-decision":
            _print_json(await controller.resolve_decision(args.decision_id, args.resolution))
        elif args.command == "interrupt-execution":
            _print_json(await controller.interrupt(args.execution_id))
        elif args.command == "resume-execution":
            result = await controller.resume(args.execution_id, args.continuation)
            task = controller._tasks.get(args.execution_id)
            if task is not None:
                await task
            await controller.wait_for_local_tasks()
            current = controller.store.get_execution(args.execution_id)
            result = {
                **result,
                "status": current.status.value,
                "thread_id": current.thread_id,
                "turn_id": current.turn_id,
                "result": current.result,
                "error": current.error,
            }
            _print_json(result)
        elif args.command == "replay-dispatches":
            outcomes = await controller.replay_pending_dispatches(args.objective_id)
            await controller.wait_for_local_tasks()
            _print_json(outcomes)
        elif args.command == "purge-obsolete":
            _print_json(await controller.purge(args.older_than_utc))
        else:
            raise ValueError(f"Unsupported command: {args.command}")
    finally:
        await controller.stop()


def main() -> None:
    args = build_parser().parse_args()
    asyncio.run(_run(args))


if __name__ == "__main__":
    main()
