"""Unit and MCP protocol smoke tests for codex-bridge."""
from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import time
import threading
import sqlite3
from unittest.mock import patch, MagicMock
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
SRC_DIR = REPO_ROOT / "src"
sys.path.insert(0, str(SRC_DIR))

from codex_bridge.engine import (
    CodexBridgeEngine,
    HEADLESS_EXECUTION_MIN_TIMEOUT,
    _ActiveRun,
    _build_collaboration_mode,
    _build_user_input_answers,
    _permissions_approval_response,
)
from codex_bridge.ledger import BridgeLedger
from codex_bridge.mcp_server import MCPServer, TOOL_SPECS
from codex_bridge.rollout import classify_error, parse_rollout_summary, tail_rollout_for_completion


class TestBridgeCore(unittest.TestCase):
    def test_collaboration_mode_and_schemas(self) -> None:
        self.assertEqual(_build_collaboration_mode("plan", None, None), {
            "mode": "plan", "settings": {"model": "gpt-6.2-sol", "reasoning_effort": None, "developer_instructions": None}})
        self.assertEqual(_build_collaboration_mode("default", "custom", "high", "instructions")["settings"],
                         {"model": "custom", "reasoning_effort": "high", "developer_instructions": "instructions"})
        with self.assertRaises(ValueError):
            _build_collaboration_mode("invalid", None, None)
        specs = {tool["name"]: tool["inputSchema"]["properties"] for tool in TOOL_SPECS}
        for name in ("codex_run", "codex_send"):
            self.assertEqual(specs[name]["collaboration_mode"]["enum"], ["plan", "default"])
            self.assertIn("leader_approval", specs[name])
        self.assertFalse(specs["codex_run"]["leader_approval"]["default"])
        self.assertIn("approved_plan", specs["codex_run"])
        self.assertIn("trust_project", specs["codex_run"])
        self.assertTrue(specs["codex_run"]["trust_project"]["default"])
        self.assertEqual(specs["codex_reply_callback"]["decision"]["enum"],
                         ["accept", "acceptForSession", "decline", "cancel"])

    def test_permissions_response(self) -> None:
        params = {"permissions": {"network": {"enabled": True}}}
        for decision, success, accepted, scope in [
            ("accept", False, True, "turn"), ("acceptForSession", True, True, "session"),
            (None, True, True, "turn"), (None, False, False, "turn"),
            ("decline", True, False, "turn"), ("cancel", True, False, "turn"),
        ]:
            self.assertEqual(_permissions_approval_response(params, decision, success),
                             {"permissions": params["permissions"] if accepted else {}, "scope": scope})
        self.assertEqual(_permissions_approval_response({}, "accept"), {"permissions": {}, "scope": "turn"})

    def test_plan_items(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            rp = Path(td) / "rollout.jsonl"
            self.assertIsNone(parse_rollout_summary(str(rp))["plan"])
            for item in [{"type": "Plan", "text": "first"}, {"type": "plan", "content": [{"text": "second"}]}]:
                rp.write_text(json.dumps({"type": "event_msg", "payload": {
                    "type": "item_completed", "item": item}}), encoding="utf-8")
                self.assertEqual(parse_rollout_summary(str(rp))["plan"], item.get("text") or "second")
            rp.write_text('\n'.join(json.dumps({"type": "event_msg", "payload": payload}) for payload in [
                {"type": "turn_plan", "plan": "old"},
                {"type": "plan_update", "plan": [{"step": "latest", "status": "pending"}]},
            ]), encoding="utf-8")
            self.assertEqual(parse_rollout_summary(str(rp))["plan"], "latest")

    def test_legacy_callback_migration(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db = Path(td) / "ledger.sqlite"
            con = sqlite3.connect(str(db))
            try:
                with con:
                    con.execute("CREATE TABLE callbacks (callback_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, thread_id TEXT NOT NULL, turn_id TEXT, tool_name TEXT NOT NULL, request_json TEXT NOT NULL, status TEXT NOT NULL, reply_text TEXT, created_at REAL NOT NULL, resolved_at REAL)")
            finally:
                con.close()
            ledger = BridgeLedger(db)
            cid = ledger.create_callback("r", "t", "PermissionRequest", {})
            ledger.resolve_callback(cid, "reason", "decline")
            self.assertEqual(BridgeLedger(db).get_callback(cid)["decision"], "decline")
            cid = ledger.create_callback("r", "t", "PermissionRequest", {})
            ledger.expire_callback(cid)
            self.assertEqual(ledger.get_callback(cid)["status"], "expired")

    def test_permission_hook_round_trip(self) -> None:
        for enabled, decision, expected in [(True, "accept", "allow"), (True, "decline", "deny"),
                                             (False, None, None), (True, None, None)]:
            with self.subTest(enabled=enabled, decision=decision), tempfile.TemporaryDirectory() as td:
                ledger = BridgeLedger(Path(td) / "ledger.sqlite")
                rid = ledger.create_run("hook_thread", "desktop_live", td, meta={"leader_approval": enabled})
                engine = CodexBridgeEngine(ledger)
                env = dict(os.environ, CODEX_BRIDGE_HOME=td,
                           CODEX_BRIDGE_APPROVAL_TIMEOUT="0.3" if decision is None else "5")
                with subprocess.Popen([sys.executable, str(SRC_DIR / "codex_bridge/hook_bridge.py"), "PermissionRequest"],
                                      stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                      text=True, env=env) as proc:
                    proc.stdin.write(json.dumps({"session_id": "hook_thread", "tool_name": "Bash", "tool_input": {"command": "ls"}}))
                    proc.stdin.close()
                    proc.stdin = None
                    if decision:
                        deadline = time.monotonic() + 4
                        callbacks = []
                        while time.monotonic() < deadline:
                            callbacks = ledger.list_callbacks()
                            if callbacks and ledger.get_run(run_id=rid)["status"] == "waiting_for_leader":
                                break
                            time.sleep(0.02)
                        self.assertTrue(callbacks)
                        self.assertEqual(callbacks[0]["request"]["tool_input"], {"command": "ls"})
                        engine.reply_callback(callbacks[0]["callback_id"], "review reason", decision=decision, wait=False)
                    stdout, stderr = proc.communicate(timeout=6)
                    self.assertEqual(proc.returncode, 0, stderr)
                    self.assertEqual(stderr, "")
                    output = json.loads(stdout)
                    if expected:
                        result = output["hookSpecificOutput"]["decision"]
                        self.assertEqual(result["behavior"], expected)
                        if expected == "deny":
                            self.assertEqual(result["message"], "review reason")
                    else:
                        self.assertEqual(output, {})
                    self.assertEqual(ledger.get_run(run_id=rid)["status"], "running")
                    if enabled and decision is None:
                        self.assertEqual(ledger.list_callbacks(status=None)[0]["status"], "expired")

    def test_native_run_rpc_wiring(self) -> None:
        for mode in ("desktop_live", "headless_rpc"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as td:
                engine = CodexBridgeEngine(BridgeLedger(Path(td) / "ledger.sqlite"))
                rpc = MagicMock()
                rpc.request.side_effect = lambda method, params, **kw: (
                    {"thread": {"id": "t", "model": "resolved-model"}} if method == "thread/start" else {"turn": {"id": "turn"}})
                with patch("codex_bridge.engine.StdioAppServerClient", return_value=rpc), \
                     patch("codex_bridge.engine.is_project_trusted", return_value=False), \
                     patch("codex_bridge.engine.threading.Thread"), \
                     patch("codex_bridge.engine.find_rollout_path", return_value=None), \
                     patch("codex_bridge.engine.find_codex_bin", return_value="codex"), \
                     patch("codex_bridge.engine.subprocess.run", return_value=MagicMock(returncode=0)):
                    result = engine.run(td, prompt="test", mode=mode, collaboration_mode="plan",
                                        approved_plan="approved", leader_approval=True, wait=False, open_desktop=False)
                calls = rpc.request.call_args_list
                if mode == "desktop_live":
                    self.assertEqual(calls[0].args[0], "config/value/write")
                    self.assertEqual(calls[0].args[1]["value"], "trusted")
                    start_idx = 1
                else:
                    start_idx = 0
                self.assertEqual(calls[start_idx].args[1]["approvalPolicy"], "on-request")
                self.assertEqual(calls[start_idx].args[1]["approvalsReviewer"], "user")
                self.assertEqual(calls[start_idx + 1].args[0], "thread/prepareApprovedPlan")
                target = "thread/settings/update" if mode == "desktop_live" else "turn/start"
                settings = next(c.args[1]["collaborationMode"] for c in calls if c.args[0] == target)
                self.assertEqual(settings["settings"]["model"], "resolved-model")
                self.assertTrue(engine.ledger.get_run(run_id=result["run_id"])["meta"]["leader_approval"])

    def test_desktop_tailer_callback_wakeup(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ledger = BridgeLedger(Path(td) / "ledger.sqlite")
            rid = ledger.create_run("t", "desktop_live", td)
            engine = CodexBridgeEngine(ledger)
            active = _ActiveRun(rid, "t", "desktop_live")
            cid = ledger.create_callback(rid, "t", "PermissionRequest", {})
            ledger.update_run(rid, status="waiting_for_leader")
            def tail(**kwargs):
                kwargs["on_poll"]()
                self.assertEqual(active.status, "waiting_for_leader")
                ledger.resolve_callback(cid, "ok")
                kwargs["on_poll"]()
                self.assertEqual(active.status, "running")
                return "completed", {}, 0
            with patch("codex_bridge.engine.tail_rollout_for_completion", side_effect=tail):
                engine._tail_desktop_worker(active, "unused", 0, 1)
            self.assertEqual(active.status, "completed")

    def test_send_mode_switch_and_metadata(self) -> None:
        for mode in ("auto", "desktop_live"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as td:
                ledger = BridgeLedger(Path(td) / "ledger.sqlite")
                ledger.create_run("t", "desktop_live", td, meta={"custom": "preserved"})
                engine = CodexBridgeEngine(ledger)
                rpc = MagicMock()
                rpc.request.side_effect = lambda method, params, **kw: (
                    {"thread": {"model": "resumed-model"}} if method == "thread/resume" else {"turn": {"id": "turn"}})
                with patch("codex_bridge.engine.StdioAppServerClient", return_value=rpc), \
                     patch("codex_bridge.engine.is_project_trusted", return_value=False), \
                     patch("codex_bridge.engine.threading.Thread"), \
                     patch("codex_bridge.engine.read_thread_db_metadata", return_value={"model": "db-model"}), \
                     patch("codex_bridge.engine.find_rollout_path", return_value=None), \
                     patch("codex_bridge.engine.call_control_rpc", side_effect=lambda fn: fn(rpc)), \
                     patch("codex_bridge.engine.find_codex_bin", return_value="codex"), \
                     patch("codex_bridge.engine.subprocess.run", return_value=MagicMock(returncode=0)):
                    result = engine.send("t", "implement", mode=mode, collaboration_mode="default",
                                         leader_approval=True, wait=False, open_desktop=False)
                self.assertEqual(result["mode"], "headless_rpc" if mode == "auto" else "desktop_live")
                row = ledger.get_run(run_id=result["run_id"])
                self.assertEqual(row["meta"]["custom"], "preserved")
                self.assertTrue(row["meta"]["leader_approval"])
                self.assertGreaterEqual(row["meta"]["execution_timeout_seconds"], HEADLESS_EXECUTION_MIN_TIMEOUT)
                if mode == "auto":
                    self.assertIn("mode_switched_reason", result)
                self.assertEqual(row["approvals_reviewer"], "user")
                calls = rpc.request.call_args_list
                target = "turn/start" if mode == "auto" else "thread/settings/update"
                payload = next(c.args[1] for c in calls if c.args[0] == target)
                self.assertEqual(payload["collaborationMode"]["mode"], "default")
                self.assertEqual(payload["collaborationMode"]["settings"]["model"],
                                 "resumed-model" if mode == "auto" else "db-model")

    def test_reply_callback_resumes_before_wait(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ledger = BridgeLedger(Path(td) / "ledger.sqlite")
            rid = ledger.create_run("t", "headless_rpc", td, status="waiting_for_leader")
            engine = CodexBridgeEngine(ledger)
            active = _ActiveRun(rid, "t", "headless_rpc")
            active.status = "waiting_for_leader"
            cid = ledger.create_callback(rid, "t", "ask_leader", {})
            event, holder = threading.Event(), {}
            active.pending_callbacks[cid] = (1, event, holder)
            engine._active_runs[rid] = active
            engine._cb_to_run[cid] = rid
            def wait(**kwargs):
                self.assertEqual(active.status, "running")
                self.assertTrue(event.is_set())
                self.assertEqual(holder["reply_text"], "answer")
                return {"runs": [{"status": "completed"}]}
            with patch.object(engine, "wait", side_effect=wait):
                result = engine.reply_callback(cid, "answer", decision="accept")
            self.assertEqual(result["status"], "completed")
            self.assertEqual(ledger.get_callback(cid)["decision"], "accept")

    def test_ledger_runs_events_callbacks(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ledger = BridgeLedger(Path(td) / "ledger.sqlite")
            rid = ledger.create_run(
                thread_id="thr_test_1",
                mode="desktop_live",
                cwd="/tmp",
                leader_task_id="task_42",
                title="[Leader/task_42] Test",
                model="gpt-6.2-sol",
                effort="low",
            )
            row = ledger.get_run(run_id=rid)
            self.assertIsNotNone(row)
            assert row is not None
            self.assertEqual(row["thread_id"], "thr_test_1")
            self.assertEqual(row["leader_task_id"], "task_42")

            eid = ledger.record_event("codex_hook", "Stop", {"last_assistant_message": "done"}, thread_id="thr_test_1", run_id=rid)
            evs = ledger.list_events(thread_id="thr_test_1", unacked_only=True)
            self.assertEqual(len(evs), 1)
            self.assertEqual(evs[0]["id"], eid)
            self.assertEqual(ledger.ack_events([eid]), 1)
            self.assertEqual(len(ledger.list_events(thread_id="thr_test_1", unacked_only=True)), 0)

            cid = ledger.create_callback(rid, "thr_test_1", "ask_leader", {"arguments": {"question": "JSON or TOML?"}})
            self.assertEqual(len(ledger.list_callbacks(status="pending")), 1)
            res = ledger.resolve_callback(cid, "TOML")
            self.assertIsNotNone(res)
            assert res is not None
            self.assertEqual(res["status"], "resolved")
            self.assertEqual(len(ledger.list_callbacks(status="pending")), 0)

    def test_rollout_parser(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            rp = Path(td) / "rollout.jsonl"
            lines = [
                {"type": "event_msg", "payload": {"type": "task_started", "turn_id": "t1", "turn_attribution": {"turn_trigger": "queue"}}},
                {"type": "event_msg", "payload": {"type": "item_completed", "turn_id": "t1", "item": {"type": "UserMessage", "content": [{"text": "hi"}]}}},
                {"type": "event_msg", "payload": {"type": "item_completed", "turn_id": "t1", "item": {"type": "CommandExecution", "command": ["echo", "ok"], "exit_code": 0}}},
                {"type": "event_msg", "payload": {"type": "item_completed", "turn_id": "t1", "item": {"type": "AgentMessage", "phase": "final_answer", "content": [{"text": "ALL_OK"}]}}},
                {"type": "event_msg", "payload": {"type": "task_complete", "turn_id": "t1", "last_agent_message": "ALL_OK", "duration_ms": 1234}},
            ]
            rp.write_text("\n".join(json.dumps(x) for x in lines) + "\n", encoding="utf-8")
            summary = parse_rollout_summary(str(rp))
            self.assertTrue(summary["exists"])
            self.assertEqual(summary["turns_count"], 1)
            self.assertEqual(summary["final_message"], "ALL_OK")
            self.assertEqual(summary["turns"][0]["tool_calls"][0]["type"], "CommandExecution")

    def test_mcp_protocol_stdio_handshake_and_tools_list(self) -> None:
        mcp_script = str(SRC_DIR / "codex_bridge" / "mcp_server.py")
        proc = subprocess.Popen(
            [sys.executable, mcp_script],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            assert proc.stdin and proc.stdout
            msgs = [
                {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": "test", "version": "0.1"}}},
                {"jsonrpc": "2.0", "method": "notifications/initialized", "params": {}},
                {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
                {"jsonrpc": "2.0", "id": 3, "method": "ping", "params": {}},
            ]
            for m in msgs:
                proc.stdin.write(json.dumps(m) + "\n")
            proc.stdin.flush()
            proc.stdin.close()
            out_lines = [json.loads(l) for l in proc.stdout.read().splitlines() if l.strip()]
            self.assertEqual(len(out_lines), 3)
            self.assertEqual(out_lines[0]["result"]["serverInfo"]["name"], "codex-bridge")
            self.assertEqual(len(out_lines[1]["result"]["tools"]), len(TOOL_SPECS))
            self.assertEqual(out_lines[2]["result"], {})
        finally:
            if proc.stdout:
                proc.stdout.close()
            if proc.stderr:
                proc.stderr.close()
            proc.terminate()
            proc.wait(timeout=3)

    def test_hook_bridge_records_event_and_consumes_stop_directive(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            env = dict(os.environ)
            env["CODEX_BRIDGE_HOME"] = td
            hook_script = str(SRC_DIR / "codex_bridge" / "hook_bridge.py")

            # Plant a one-shot Stop directive
            d_dir = Path(td) / "stop_directives"
            d_dir.mkdir(parents=True, exist_ok=True)
            (d_dir / "thr_hook_1.json").write_text(json.dumps({"reason": "Run pytest once more."}), encoding="utf-8")

            payload = {
                "hook_event_name": "Stop",
                "session_id": "thr_hook_1",
                "turn_id": "turn_1",
                "cwd": "/tmp",
                "model": "gpt-6.2-sol",
                "stop_hook_active": False,
                "last_assistant_message": "Done.",
            }
            res = subprocess.run(
                [sys.executable, hook_script, "Stop"],
                input=json.dumps(payload),
                capture_output=True,
                text=True,
                env=env,
                check=True,
            )
            out = json.loads(res.stdout.strip())
            self.assertEqual(out, {"decision": "block", "reason": "Run pytest once more."})

            ledger = BridgeLedger(Path(td) / "ledger.sqlite")
            evs = ledger.list_events(thread_id="thr_hook_1")
            self.assertEqual(len(evs), 1)
            self.assertEqual(evs[0]["event_type"], "Stop")

    def test_is_project_trusted_and_desktop_settings_persistence_and_warnings(self) -> None:
        from unittest import mock
        from codex_bridge.config import is_project_trusted
        from codex_bridge.engine import CodexBridgeEngine, DESKTOP_MONITOR_MIN_TIMEOUT

        with tempfile.TemporaryDirectory() as td:
            cfg = Path(td) / "config.toml"
            trusted_dir = Path(td) / "trusted_repo"
            (trusted_dir / ".git").mkdir(parents=True)
            sub_dir = trusted_dir / "nested" / "pkg"
            plain_trusted_parent = Path(td) / "home_dir"
            plain_sub_dir = plain_trusted_parent / "workspace" / "app"
            untrusted_dir = Path(td) / "untrusted_repo"
            sub_dir.mkdir(parents=True)
            plain_sub_dir.mkdir(parents=True)
            untrusted_dir.mkdir(parents=True)
            cfg.write_text(
                f"[projects.\"{str(trusted_dir).replace(os.sep, os.sep * 2)}\"]\ntrust_level = \"trusted\"\n\n"
                f"[projects.\"{str(plain_trusted_parent).replace(os.sep, os.sep * 2)}\"]\ntrust_level = \"trusted\"\n\n"
                f"[projects.'{untrusted_dir}']\ntrust_level = \"untrusted\"\n",
                encoding="utf-8",
            )
            self.assertTrue(is_project_trusted(str(trusted_dir), config_path=cfg))
            self.assertTrue(is_project_trusted(str(sub_dir), config_path=cfg))
            self.assertTrue(is_project_trusted(str(plain_trusted_parent), config_path=cfg))
            self.assertFalse(is_project_trusted(str(plain_sub_dir), config_path=cfg))
            self.assertFalse(is_project_trusted(str(untrusted_dir), config_path=cfg))
            self.assertFalse(is_project_trusted(str(Path(td) / "other"), config_path=cfg))

            # Also verify single-quoted Windows TOML literal keys ([projects.'...'])
            cfg.write_text(
                f"[projects.'{trusted_dir}']\ntrust_level = \"trusted\"\n",
                encoding="utf-8",
            )
            self.assertTrue(is_project_trusted(str(trusted_dir), config_path=cfg))
            self.assertTrue(is_project_trusted(str(sub_dir), config_path=cfg))

            # Verify _start_desktop_live persists settings via thread/settings/update,
            # warns on untrusted project + modified PermissionRequest hook, and decouples monitor timeout.
            ledger = BridgeLedger(Path(td) / "ledger.sqlite")
            engine = CodexBridgeEngine(ledger=ledger)
            rpc_calls = []

            class FakeRPC:
                def __init__(self, *a, **kw):
                    pass
                def initialize(self, **kw):
                    return {}
                def request(self, method, params=None, timeout=10.0):
                    rpc_calls.append((method, params))
                    if method == "thread/start":
                        return {"thread": {"id": "thr_persist_1", "model": "gpt-6.2-astra", "path": str(Path(td) / "rollout.jsonl")}}
                    if method == "hooks/list":
                        return {
                            "data": [{
                                "cwd": str(untrusted_dir),
                                "hooks": [{
                                    "eventName": "permissionRequest",
                                    "command": "python3 hook_bridge.py PermissionRequest",
                                    "trustStatus": "modified",
                                }],
                            }]
                        }
                    return {}
                def close(self):
                    pass

            captured_monitor_timeout = []
            def fake_tail(active, rollout_path, start_offset, timeout_seconds):
                captured_monitor_timeout.append(timeout_seconds)

            with mock.patch("codex_bridge.engine.StdioAppServerClient", FakeRPC), \
                 mock.patch("codex_bridge.engine.is_project_trusted", return_value=False), \
                 mock.patch("codex_bridge.engine.subprocess.run", return_value=mock.Mock(returncode=0, stdout="", stderr="")), \
                 mock.patch("codex_bridge.engine.open_deep_link", return_value=True), \
                 mock.patch.object(engine, "_tail_desktop_worker", side_effect=fake_tail):
                # Default trust_project=True auto-trusts untrusted_dir without untrusted warning
                res_auto = engine.run(
                    cwd=str(untrusted_dir),
                    prompt="Do work",
                    mode="desktop_live",
                    model="gpt-6.2-astra",
                    effort="high",
                    sandbox="workspace-write",
                    wait=False,
                    timeout_seconds=120.0,
                )
                self.assertIn("config/value/write", [m for m, _ in rpc_calls])
                self.assertFalse(any("not marked trusted" in w for w in res_auto["warnings"]))
                rpc_calls.clear()

                # Explicit trust_project=False warns without writing config
                res = engine.run(
                    cwd=str(untrusted_dir),
                    prompt="Do work",
                    mode="desktop_live",
                    model="gpt-6.2-astra",
                    effort="high",
                    sandbox="workspace-write",
                    leader_approval=True,
                    trust_project=False,
                    wait=False,
                    timeout_seconds=120.0,
                )

            methods = [m for m, _ in rpc_calls]
            self.assertIn("thread/settings/update", methods)
            self.assertIn("thread/name/set", methods)
            self.assertIn("thread/unsubscribe", methods)
            self.assertLess(methods.index("thread/name/set"), methods.index("thread/settings/update"))
            self.assertLess(methods.index("thread/settings/update"), methods.index("thread/unsubscribe"))
            upd = next(p for m, p in rpc_calls if m == "thread/settings/update")
            self.assertEqual(upd["model"], "gpt-6.2-astra")
            self.assertEqual(upd["effort"], "high")
            self.assertEqual(upd["permissions"], ":workspace")
            self.assertEqual(upd["approvalPolicy"], "on-request")
            self.assertEqual(upd["approvalsReviewer"], "user")
            self.assertEqual(len(res["warnings"]), 2)
            self.assertTrue(any("not marked trusted" in w for w in res["warnings"]))
            self.assertTrue(any("trustStatus is 'modified'" in w for w in res["warnings"]))
            self.assertTrue(captured_monitor_timeout and captured_monitor_timeout[0] >= DESKTOP_MONITOR_MIN_TIMEOUT)

            # Verify _build_run_snapshot surfaces pending callbacks even if DB row is 'timeout'
            rid = res["run_id"]
            ledger.update_run(rid, status="timeout")
            cb_id = ledger.create_callback(rid, "thr_persist_1", "PermissionRequest", {"tool_name": "Bash"})
            snap = engine._build_run_snapshot(rid)
            self.assertEqual(snap["status"], "waiting_for_leader")
            self.assertEqual(snap["pending_callbacks"][0]["callback_id"], cb_id)

    def test_headless_execution_timeout_decoupled_from_wait_timeout(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ledger = BridgeLedger(Path(td) / "ledger.sqlite")
            engine = CodexBridgeEngine(ledger=ledger)
            captured_timeouts = []

            def fake_rpc_loop(active, open_desktop_on_finish, timeout_seconds):
                captured_timeouts.append(timeout_seconds)

            rpc = MagicMock()
            rpc.request.side_effect = lambda method, params=None, **kw: (
                {"thread": {"id": "thr_rpc_1", "model": "gpt-6.3-astra"}}
                if method == "thread/start"
                else {"turn": {"id": "turn_rpc_1"}}
            )
            with patch("codex_bridge.engine.StdioAppServerClient", return_value=rpc), \
                 patch.object(engine, "_rpc_worker_loop", side_effect=fake_rpc_loop):
                res = engine.run(
                    cwd=td,
                    prompt="Long headless task",
                    mode="headless_rpc",
                    wait=False,
                    timeout_seconds=15.0,
                )
            time.sleep(0.05)
            self.assertEqual(res["turn_id"], "turn_rpc_1")
            self.assertGreaterEqual(res["execution_timeout_seconds"], HEADLESS_EXECUTION_MIN_TIMEOUT)
            self.assertTrue(captured_timeouts and captured_timeouts[0] >= HEADLESS_EXECUTION_MIN_TIMEOUT)

            # Explicit execution_timeout_seconds override is honored
            captured_timeouts.clear()
            with patch("codex_bridge.engine.StdioAppServerClient", return_value=rpc), \
                 patch.object(engine, "_rpc_worker_loop", side_effect=fake_rpc_loop):
                res2 = engine.run(
                    cwd=td,
                    prompt="Short bounded task",
                    mode="headless_rpc",
                    wait=False,
                    timeout_seconds=15.0,
                    execution_timeout_seconds=45.0,
                )
            time.sleep(0.05)
            self.assertEqual(res2["execution_timeout_seconds"], 45.0)
            self.assertEqual(captured_timeouts, [45.0])

    def test_task_complete_error_and_run_turn_isolation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            rp = Path(td) / "rollout.jsonl"
            lines = [
                {"type": "event_msg", "payload": {"type": "task_started", "turn_id": "turn_1"}},
                {
                    "type": "token_usage_record",
                    "payload": {
                        "turn_id": "turn_1",
                        "turn_token_usage": {"input_tokens": 1000, "cached_input_tokens": 800, "output_tokens": 50, "total_tokens": 1050},
                        "thread_token_usage": {"input_tokens": 1000, "cached_input_tokens": 800, "output_tokens": 50, "total_tokens": 1050},
                    },
                },
                {
                    "type": "event_msg",
                    "payload": {
                        "type": "task_complete",
                        "turn_id": "turn_1",
                        "last_agent_message": None,
                        "error": {"message": "Flagged for policy risk"},
                        "duration_ms": 5000,
                    },
                },
                {"type": "event_msg", "payload": {"type": "task_started", "turn_id": "turn_2"}},
                {
                    "type": "token_usage_record",
                    "payload": {
                        "turn_id": "turn_2",
                        "turn_token_usage": {"input_tokens": 500, "cached_input_tokens": 400, "output_tokens": 80, "total_tokens": 580},
                        "thread_token_usage": {"input_tokens": 1500, "cached_input_tokens": 1200, "output_tokens": 130, "total_tokens": 1630},
                    },
                },
                {
                    "type": "event_msg",
                    "payload": {
                        "type": "task_complete",
                        "turn_id": "turn_2",
                        "last_agent_message": "Turn 2 succeeded cleanly.",
                        "duration_ms": 2000,
                    },
                },
            ]
            rp.write_text("\n".join(json.dumps(x) for x in lines) + "\n", encoding="utf-8")

            # tail_rollout_for_completion must classify Turn 1 error as 'failed', not 'completed'
            st1, payload1, _ = tail_rollout_for_completion(str(rp), start_offset=0, timeout=2.0)
            self.assertEqual(st1, "failed")
            self.assertEqual(payload1["error"]["message"], "Flagged for policy risk")

            summary = parse_rollout_summary(str(rp), target_turn_id="turn_1")
            self.assertEqual(summary["target_turn"]["status"], "failed")
            self.assertEqual(summary["target_turn"]["error"], "Flagged for policy risk")
            self.assertEqual(summary["target_turn"]["token_usage"]["uncached_input_tokens"], 200)
            self.assertEqual(summary["thread_token_usage"]["uncached_input_tokens"], 300)

            # Querying historical run_1 must NOT inherit Turn 2's final answer
            ledger = BridgeLedger(Path(td) / "ledger.sqlite")
            engine = CodexBridgeEngine(ledger=ledger)
            r1 = ledger.create_run("thr_iso", "desktop_live", td, status="failed", turn_id="turn_1", rollout_path=str(rp))
            ledger.update_run(r1, error="Flagged for policy risk")
            r2 = ledger.create_run("thr_iso", "desktop_live", td, status="completed", turn_id="turn_2", rollout_path=str(rp))
            ledger.update_run(r2, last_message="Turn 2 succeeded cleanly.")

            res1 = engine.get_result(run_id=r1)
            self.assertEqual(res1["status"], "failed")
            self.assertIsNone(res1["final_message"])
            self.assertEqual(res1["error"], "Flagged for policy risk")
            self.assertEqual(res1["error_kind"], "policy_block")
            self.assertTrue(res1["retryable"])
            self.assertIn("recovery_hint", res1)
            self.assertEqual(res1["turn_token_usage"]["uncached_input_tokens"], 200)

            res2 = engine.get_result(run_id=r2)
            self.assertEqual(res2["status"], "completed")
            self.assertEqual(res2["final_message"], "Turn 2 succeeded cleanly.")
            self.assertNotIn("error_kind", res2)
            self.assertEqual(res2["turn_token_usage"]["uncached_input_tokens"], 100)

    def test_error_classification_taxonomy(self) -> None:
        cases = [
            ("This content was flagged for possible cybersecurity risk. If this seems wrong, try rephrasing.", "failed", "policy_block", True),
            ("Codex RPC error on thread/resume: {'code': -32600, 'message': 'thread x already has an active writer'}", "failed", "writer_lock", True),
            ("HTTP 429 rate limit exceeded", "failed", "rate_limit", True),
            ("Timed out after 300s waiting for Codex completion", "timeout", "execution_timeout", True),
            ("interrupted", "aborted", "interrupted", True),
            ("Codex app-server process exited unexpectedly", "failed", "transient_network", True),
            ("Unexpected JSON schema bug", "failed", "runtime_error", False),
            (None, "completed", None, False),
        ]
        for msg, status, expected_kind, expected_retryable in cases:
            with self.subTest(expected_kind=expected_kind):
                info = classify_error(msg, status=status)
                self.assertEqual(info["error_kind"], expected_kind)
                self.assertEqual(info["retryable"], expected_retryable)
                if expected_kind is not None:
                    self.assertTrue(info["recovery_hint"])

    def test_async_user_question_detection_and_reply(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            rp = Path(td) / "rollout.jsonl"
            q_item = {
                "type": "AgentMessage",
                "id": "call_q1",
                "content": [{"type": "Text", "text": "May I update test_foo.py:194?"}],
                "phase": "final_answer",
                "delivery": "async",
                "questions": [{"title": "May I update test_foo.py:194?", "options": ["Allow", "Keep unchanged"]}],
            }
            rp.write_text(
                "\n".join(
                    json.dumps(x)
                    for x in [
                        {"type": "event_msg", "payload": {"type": "task_started", "turn_id": "turn_q1"}},
                        {"type": "event_msg", "payload": {"type": "item_completed", "turn_id": "turn_q1", "item": q_item}},
                        {"type": "event_msg", "payload": {"type": "task_complete", "turn_id": "turn_q1", "last_agent_message": "Final done."}},
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            # Async question must not overwrite final_message and must be recorded under user_questions
            summary = parse_rollout_summary(str(rp), target_turn_id="turn_q1")
            self.assertEqual(summary["final_message"], "Final done.")
            self.assertEqual(len(summary["target_turn"]["user_questions"]), 1)
            self.assertEqual(summary["target_turn"]["user_questions"][0]["tool_name"], "request_user_input_async")

            # Live detection in engine creates pending callback and replies via turn/steer (RPC) or codex queue (Desktop)
            ledger = BridgeLedger(Path(td) / "ledger.sqlite")
            engine = CodexBridgeEngine(ledger=ledger)
            r_rpc = ledger.create_run("thr_q_rpc", "headless_rpc", td, status="running", turn_id="turn_q1")
            act_rpc = _ActiveRun(r_rpc, "thr_q_rpc", "headless_rpc", any_changed=engine._any_state_changed)
            act_rpc.turn_id = "turn_q1"
            act_rpc.rpc = MagicMock()
            engine._active_runs[r_rpc] = act_rpc

            cb_id = engine._record_async_question(act_rpc, q_item, "turn_q1")
            self.assertIsNotNone(cb_id)
            assert cb_id is not None
            # Duplicate item_id is ignored
            self.assertIsNone(engine._record_async_question(act_rpc, q_item, "turn_q1"))
            self.assertEqual(act_rpc.status, "waiting_for_leader")

            reply_res = engine.reply_callback(cb_id, "Allow the one-line test update", wait=False)
            self.assertEqual(reply_res["delivered_via"], "rpc_turn_steer")
            act_rpc.rpc.request.assert_called_once()
            self.assertEqual(act_rpc.rpc.request.call_args.args[0], "turn/steer")

            # Desktop live async question reply falls back cleanly to `codex queue`
            r_desk = ledger.create_run("thr_q_desk", "desktop_live", td, status="running", turn_id="turn_qd")
            act_desk = _ActiveRun(r_desk, "thr_q_desk", "desktop_live", any_changed=engine._any_state_changed)
            act_desk.turn_id = "turn_qd"
            engine._active_runs[r_desk] = act_desk
            cb_desk = engine._record_async_question(act_desk, q_item, "turn_qd")
            self.assertIsNotNone(cb_desk)
            assert cb_desk is not None
            with patch("codex_bridge.engine.call_control_rpc", side_effect=RuntimeError("no daemon")), \
                 patch("codex_bridge.engine.find_codex_bin", return_value="codex"), \
                 patch("codex_bridge.engine.subprocess.run", return_value=MagicMock(returncode=0, stderr="")) as mock_q:
                desk_reply = engine.reply_callback(cb_desk, "Allow update", wait=False)
            self.assertEqual(desk_reply["delivered_via"], "codex_queue")
            self.assertIn("--message", mock_q.call_args.args[0])

            # Also verify structured question-id mapping for synchronous requestUserInput
            answers = _build_user_input_answers(
                {"questions": [{"id": "q_db", "header": "DB", "question": "SQLite or Postgres?"}]},
                "Use SQLite",
            )
            self.assertEqual(answers, {"q_db": {"answers": ["Use SQLite"]}})

    def test_concurrent_wait_wakes_immediately_on_any_callback_or_return_when_any(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ledger = BridgeLedger(Path(td) / "ledger.sqlite")
            engine = CodexBridgeEngine(ledger=ledger)
            r_a = ledger.create_run("thr_a", "headless_rpc", td, status="running")
            r_b = ledger.create_run("thr_b", "headless_rpc", td, status="running")
            act_a = _ActiveRun(r_a, "thr_a", "headless_rpc", any_changed=engine._any_state_changed)
            act_b = _ActiveRun(r_b, "thr_b", "headless_rpc", any_changed=engine._any_state_changed)
            engine._active_runs[r_a] = act_a
            engine._active_runs[r_b] = act_b

            def trigger_question() -> None:
                time.sleep(0.1)
                engine._record_async_question(
                    act_b,
                    {"type": "agentMessage", "id": "q_b1", "text": "Need decision", "delivery": "async", "questions": [{"title": "X or Y?"}]},
                    "turn_b1",
                )

            threading.Thread(target=trigger_question, daemon=True).start()
            t0 = time.monotonic()
            res = engine.wait(run_ids=[r_a, r_b], timeout_seconds=4.0, return_when="all")
            elapsed = time.monotonic() - t0
            self.assertLess(elapsed, 1.5)
            by_id = {r["run_id"]: r for r in res["runs"]}
            self.assertEqual(by_id[r_a]["status"], "running")
            self.assertEqual(by_id[r_b]["status"], "waiting_for_leader")
            self.assertTrue(by_id[r_b]["pending_callbacks"])

            # Clear callback, test return_when='any' wakes when B completes while A is still running
            cb_id = by_id[r_b]["pending_callbacks"][0]["callback_id"]
            ledger.resolve_callback(cb_id, "Choose X")
            ledger.update_run(r_b, status="running")
            act_b.notify("running")

            def finish_b() -> None:
                time.sleep(0.1)
                ledger.update_run(r_b, status="completed", last_message="B done")
                act_b.notify("completed")

            threading.Thread(target=finish_b, daemon=True).start()
            t1 = time.monotonic()
            res_any = engine.wait(run_ids=[r_a, r_b], timeout_seconds=4.0, return_when="any")
            self.assertLess(time.monotonic() - t1, 1.5)
            by_id2 = {r["run_id"]: r for r in res_any["runs"]}
            self.assertEqual(by_id2[r_b]["status"], "completed")
            self.assertEqual(by_id2[r_a]["status"], "running")


if __name__ == "__main__":
    unittest.main()
