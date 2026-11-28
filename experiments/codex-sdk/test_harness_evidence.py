"""Offline regression tests for SDK command-output evidence handling."""

from __future__ import annotations

import argparse
from enum import Enum
import json
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from harness import (
    normalize_status,
    persist_command_outputs,
    reconstruct_command_outputs,
    summarize_notification,
    validate_preflight_outputs,
    validate_preflight_receipt,
)


class SampleStatus(Enum):
    completed = "completed"


def command_item(item_id: str, status: str, exit_code: int | None = None) -> dict:
    item = {
        "type": "commandExecution",
        "id": item_id,
        "status": status,
        "command": 'powershell.exe -NoProfile -Command "Write-Output marker"',
    }
    if exit_code is not None:
        item["exitCode"] = exit_code
    return item


def stream_event(method: str, item_id: str, *, delta: str | None = None,
                 status: str | None = None, exit_code: int | None = None) -> dict:
    event = {
        "method": method,
        "threadId": "thread-1",
        "turnId": "turn-1",
    }
    if method == "item/commandExecution/outputDelta":
        event.update({"itemId": item_id, "delta": delta or ""})
    else:
        event["item"] = command_item(item_id, status or "inProgress", exit_code)
    return event


class CommandOutputEvidenceTests(unittest.TestCase):
    def test_normalizes_stream_and_persisted_status_spellings(self) -> None:
        self.assertEqual(normalize_status("CommandExecutionStatus.completed"), "completed")
        self.assertEqual(normalize_status("TurnStatus.inProgress"), "in_progress")
        self.assertEqual(normalize_status({"type": "CommandExecutionStatus", "value": "completed"}), "completed")
        self.assertEqual(normalize_status(SampleStatus.completed), "completed")

    def test_interleaved_deltas_are_associated_by_command_execution_id(self) -> None:
        events = [
            stream_event("item/started", "exec-a", status="CommandExecutionStatus.inProgress"),
            stream_event("item/started", "exec-b", status="inProgress"),
            stream_event("item/commandExecution/outputDelta", "exec-a", delta="alpha-"),
            stream_event("item/commandExecution/outputDelta", "exec-b", delta="beta"),
            stream_event("item/commandExecution/outputDelta", "exec-a", delta="omega"),
            stream_event("item/completed", "exec-a", status="CommandExecutionStatus.completed", exit_code=0),
            stream_event("item/completed", "exec-b", status="completed", exit_code=3),
        ]

        outputs = {row["command_execution_id"]: row for row in reconstruct_command_outputs(events)}

        self.assertEqual(outputs["exec-a"]["output"], "alpha-omega")
        self.assertEqual(outputs["exec-a"]["status"], "completed")
        self.assertEqual(outputs["exec-a"]["exit_code"], 0)
        self.assertEqual(outputs["exec-a"]["delta_count"], 2)
        self.assertEqual(outputs["exec-b"]["output"], "beta")
        self.assertEqual(outputs["exec-b"]["exit_code"], 3)

    def test_sdk_output_delta_notification_fields_are_retained(self) -> None:
        notification = SimpleNamespace(
            method="item/commandExecution/outputDelta",
            payload={
                "threadId": "thread-delta",
                "turnId": "turn-delta",
                "itemId": "exec-delta",
                "delta": "genuine shell output",
            },
        )

        event = summarize_notification(notification, 7)

        self.assertEqual(event["itemId"], "exec-delta")
        self.assertEqual(event["threadId"], "thread-delta")
        self.assertEqual(event["turnId"], "turn-delta")
        self.assertEqual(event["delta"], "genuine shell output")

    def test_preflight_uses_full_deltas_even_when_excerpt_is_truncated(self) -> None:
        marker = "CODEX_RUNTIME_PREFLIGHT_OK"
        output = ("x" * 400) + marker
        events = [
            stream_event("item/started", "exec-preflight", status="CommandExecutionStatus.inProgress"),
            stream_event("item/commandExecution/outputDelta", "exec-preflight", delta=output[:-7]),
            stream_event("item/commandExecution/outputDelta", "exec-preflight", delta=output[-7:]),
            stream_event("item/completed", "exec-preflight", status="CommandExecutionStatus.completed", exit_code=0),
        ]
        captured = reconstruct_command_outputs(events)
        captured[0]["output_excerpt"] = output[:300]

        result = validate_preflight_outputs(captured, marker, r"powershell\.exe")

        self.assertTrue(result["success"], result)
        self.assertEqual(result["command_execution_id"], "exec-preflight")
        self.assertEqual(result["output_source"], "sdk_stream_output_delta")
        self.assertEqual(result["delta_count"], 2)
        self.assertEqual(result["output_char_count"], len(output))

    def test_marker_in_model_text_cannot_replace_successful_command_output(self) -> None:
        result = validate_preflight_outputs([
            {
                "command_execution_id": "exec-no-output",
                "command": "powershell.exe -NoProfile",
                "status": "completed",
                "exit_code": 0,
                "output": None,
                "output_source": None,
                "output_excerpt": "CODEX_RUNTIME_PREFLIGHT_OK",
            }
        ], "CODEX_RUNTIME_PREFLIGHT_OK", r"powershell\.exe")

        self.assertFalse(result["success"])
        self.assertIn("no genuine SDK command output", result["reason"][0])

    def test_success_requires_normalized_completed_status_and_zero_exit(self) -> None:
        base = {
            "command_execution_id": "exec-check",
            "command": "powershell.exe -NoProfile",
            "output": "CODEX_RUNTIME_PREFLIGHT_OK",
            "output_source": "sdk_stream_output_delta",
            "exit_code": 0,
        }
        success = validate_preflight_outputs([dict(base, status="CommandExecutionStatus.completed")],
                                             "CODEX_RUNTIME_PREFLIGHT_OK")
        in_progress = validate_preflight_outputs([dict(base, status="CommandExecutionStatus.inProgress")],
                                                 "CODEX_RUNTIME_PREFLIGHT_OK")
        nonzero = validate_preflight_outputs([dict(base, status="failed", exit_code=1)],
                                             "CODEX_RUNTIME_PREFLIGHT_OK")

        self.assertTrue(success["success"], success)
        self.assertFalse(in_progress["success"])
        self.assertFalse(nonzero["success"])

    def test_receipt_validator_checks_artifact_integrity_and_subscription_controls(self) -> None:
        marker = "CODEX_RUNTIME_PREFLIGHT_OK"
        events = [
            stream_event("item/started", "exec-receipt", status="inProgress"),
            stream_event("item/commandExecution/outputDelta", "exec-receipt", delta=marker),
            stream_event("item/completed", "exec-receipt", status="completed", exit_code=0),
        ]
        with tempfile.TemporaryDirectory() as temp_dir, patch.dict(os.environ, {
            "IMPERIUM_CODEX_EVIDENCE_DIR": temp_dir,
        }):
            command_outputs = persist_command_outputs("unit-test", events)
            receipt_path = Path(temp_dir) / "run.json"
            receipt = {
                "schema": "imperium-thirdus-codex-sdk-receipt-v1",
                "sdk_version": "0.172.0",
                "auth": {"auth_mode": "chatgpt"},
                "task": {"sandbox": "read-only", "approval_mode": "deny_all"},
                "execution": {"stream_error": None, "command_outputs": command_outputs},
            }
            receipt_path.write_text(json.dumps(receipt), encoding="utf-8")
            args = argparse.Namespace(
                receipt=str(receipt_path), marker=marker, command_pattern=r"powershell\.exe"
            )

            result = validate_preflight_receipt(args)

            self.assertTrue(result["success"], result)
            self.assertEqual(result["auth_mode"], "chatgpt")
            self.assertEqual(result["sandbox"], "read-only")
            self.assertEqual(result["approval_mode"], "deny_all")

    def test_receipt_validator_rejects_weakened_or_unverified_controls(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            receipt_path = Path(temp_dir) / "run.json"
            receipt_path.write_text(json.dumps({
                "schema": "imperium-thirdus-codex-sdk-receipt-v1",
                "sdk_version": "0.172.0",
                "auth": {"auth_mode": "chatgpt"},
                "task": {"sandbox": "workspace-write", "approval_mode": "deny_all"},
                "execution": {"stream_error": None, "command_outputs": []},
            }), encoding="utf-8")

            result = validate_preflight_receipt(argparse.Namespace(
                receipt=str(receipt_path), marker="marker", command_pattern=""
            ))

        self.assertFalse(result["success"])
        self.assertIn("read-only sandbox", result["reason"][0])

    def test_receipt_validator_rejects_modified_output_sidecar(self) -> None:
        marker = "CODEX_RUNTIME_PREFLIGHT_OK"
        events = [
            stream_event("item/started", "exec-tamper", status="inProgress"),
            stream_event("item/commandExecution/outputDelta", "exec-tamper", delta=marker),
            stream_event("item/completed", "exec-tamper", status="completed", exit_code=0),
        ]
        with tempfile.TemporaryDirectory() as temp_dir, patch.dict(os.environ, {
            "IMPERIUM_CODEX_EVIDENCE_DIR": temp_dir,
        }):
            command_outputs = persist_command_outputs("tamper-test", events)
            output_path = Path(command_outputs[0]["output_artifact_path"])
            output_path.write_text(marker + "-changed", encoding="utf-8")
            receipt_path = Path(temp_dir) / "run.json"
            receipt_path.write_text(json.dumps({
                "schema": "imperium-thirdus-codex-sdk-receipt-v1",
                "sdk_version": "0.172.0",
                "auth": {"auth_mode": "chatgpt"},
                "task": {"sandbox": "read-only", "approval_mode": "deny_all"},
                "execution": {"stream_error": None, "command_outputs": command_outputs},
            }), encoding="utf-8")

            result = validate_preflight_receipt(argparse.Namespace(
                receipt=str(receipt_path), marker=marker, command_pattern=r"powershell\.exe"
            ))

        self.assertFalse(result["success"])
        self.assertIn("hash mismatch", result["reason"][0])


if __name__ == "__main__":
    unittest.main()
