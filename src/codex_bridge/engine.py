"""Core orchestration engine for codex-bridge: desktop_live + headless_rpc + full Codex control."""
from __future__ import annotations

import json
import os
import queue
import subprocess
import threading
import time
import uuid
from typing import Any, Dict, List, Optional, Tuple

from .config import (
    find_codex_bin,
    get_codex_home,
    get_daemon_socket_path,
    is_project_trusted,
    open_deep_link,
    thread_deep_link,
)
from .ledger import BridgeLedger
from .rollout import (
    classify_error,
    extract_async_question_item,
    extract_error_message,
    find_rollout_path,
    has_pending_queue_items,
    parse_rollout_summary,
    read_thread_db_metadata,
    read_thread_goal_db,
    tail_rollout_for_completion,
)
from .rpc import StdioAppServerClient, call_control_rpc


ASK_LEADER_DYNAMIC_TOOL = {
    "type": "function",
    "name": "ask_leader",
    "description": (
        "Ask the orchestrating Leader agent a question, request a design decision, "
        "or report a blocker mid-task so the Leader can guide your next step."
    ),
    "inputSchema": {
        "type": "object",
        "properties": {
            "question": {
                "type": "string",
                "description": "Concise, concrete question or decision request for the Leader agent.",
            },
            "context": {
                "type": "string",
                "description": "Optional brief context (relevant file paths, options, trade-offs).",
            },
        },
        "required": ["question"],
    },
}


def _build_collaboration_mode(
    mode_kind: str, model: Optional[str], effort: Optional[str],
    developer_instructions: Optional[str] = None,
) -> Dict[str, Any]:
    if mode_kind not in ("plan", "default"):
        raise ValueError("collaboration_mode must be 'plan' or 'default'")
    return {"mode": mode_kind, "settings": {
        "model": model or "gpt-6.2-sol", "reasoning_effort": effort,
        "developer_instructions": developer_instructions,
    }}


def _permissions_approval_response(params: Dict[str, Any], decision: Optional[str], success: bool = True) -> Dict[str, Any]:
    accepted = decision in ("accept", "acceptForSession") or (decision is None and success)
    return {"permissions": (params.get("permissions") or {}) if accepted else {},
            "scope": "session" if accepted and decision == "acceptForSession" else "turn"}


def _build_user_input_answers(
    params: Dict[str, Any],
    reply_text: str,
    explicit_answers: Optional[Dict[str, Any]] = None,
) -> Dict[str, Dict[str, List[str]]]:
    """Build protocol-compliant ToolRequestUserInputResponse.answers keyed by question id."""
    def _norm(val: Any) -> Dict[str, List[str]]:
        if isinstance(val, dict) and isinstance(val.get("answers"), list):
            return {"answers": [str(x) for x in val["answers"]]}
        if isinstance(val, list):
            return {"answers": [str(x) for x in val]}
        return {"answers": [str(val)]}

    if isinstance(explicit_answers, dict) and explicit_answers:
        return {str(k): _norm(v) for k, v in explicit_answers.items()}

    questions = params.get("questions") if isinstance(params, dict) else None
    q_ids = [
        str(q["id"])
        for q in (questions or [])
        if isinstance(q, dict) and q.get("id")
    ]

    # Allow passing a JSON mapping keyed by question IDs inside reply_text
    if reply_text and reply_text.strip().startswith("{"):
        try:
            parsed = json.loads(reply_text)
            if isinstance(parsed, dict) and parsed:
                if not q_ids or any(qid in parsed for qid in q_ids):
                    return {str(k): _norm(v) for k, v in parsed.items()}
        except Exception:
            pass

    if q_ids:
        return {qid: {"answers": [reply_text]} for qid in q_ids}
    return {"answer": {"answers": [reply_text]}}


_SANDBOX_TO_PERMISSION_PROFILE = {
    "read-only": ":read-only",
    "workspace-write": ":workspace",
    "danger-full-access": ":danger-full-access",
}

DESKTOP_MONITOR_MIN_TIMEOUT = 3600.0
HEADLESS_EXECUTION_MIN_TIMEOUT = 3600.0
ASYNC_QUESTION_TOOLS = ("request_user_input_async", "send_message_to_user_async")
TERMINAL_RUN_STATUSES = ("completed", "failed", "aborted", "timeout", "cancelled", "interrupted")


def _sandbox_to_permission_profile(sandbox: Optional[str]) -> Optional[str]:
    if not sandbox:
        return None
    if sandbox.startswith(":"):
        return sandbox
    return _SANDBOX_TO_PERMISSION_PROFILE.get(sandbox)


def _check_permission_hook_trust(rpc: Any, cwd: str) -> Optional[str]:
    """Verify the codex-bridge PermissionRequest hook is installed and trusted in Codex."""
    try:
        res = rpc.request("hooks/list", {"cwds": [cwd]}, timeout=8.0)
    except Exception:
        return None
    found = None
    for entry in (res or {}).get("data", []):
        for h in entry.get("hooks", []):
            ev = (h.get("eventName") or "").lower()
            cmd = h.get("command") or ""
            if ev == "permissionrequest" and "hook_bridge.py" in cmd:
                found = h
                break
        if found:
            break
    if not found:
        return (
            "codex-bridge PermissionRequest hook is not configured in ~/.codex/hooks.json. "
            "Run `python3 install.py --target codex-hooks` and trust it via `/hooks` in Codex "
            "for leader_approval to intercept desktop_live prompts."
        )
    status = found.get("trustStatus")
    if status != "trusted":
        return (
            f"Codex PermissionRequest hook trustStatus is '{status}' (not 'trusted'). "
            "Desktop approvals will fall back to the Codex UI until you run `/hooks` in Codex and trust PermissionRequest."
        )
    return None


class _ActiveRun:
    def __init__(
        self,
        run_id: str,
        thread_id: str,
        mode: str,
        any_changed: Optional[threading.Condition] = None,
    ):
        self.run_id = run_id
        self.thread_id = thread_id
        self.mode = mode
        self.turn_id: Optional[str] = None
        self.status: str = "running"
        self.rpc: Optional[StdioAppServerClient] = None
        self.stop_event = threading.Event()
        self.state_changed = threading.Condition()
        self._any_changed = any_changed
        self.pending_callbacks: Dict[str, Tuple[Any, threading.Event, Dict[str, Any]]] = {}
        self.seen_question_ids: set = set()
        self.final_message: Optional[str] = None
        self.error: Optional[str] = None
        self.recent_items: List[Dict[str, Any]] = []

    def notify(self, status: Optional[str] = None) -> None:
        with self.state_changed:
            if status is not None:
                self.status = status
            self.state_changed.notify_all()
        if self._any_changed is not None:
            with self._any_changed:
                self._any_changed.notify_all()


class CodexBridgeEngine:
    def __init__(self, ledger: Optional[BridgeLedger] = None):
        self.ledger = ledger or BridgeLedger()
        self._runs_lock = threading.Lock()
        self._any_state_changed = threading.Condition()
        self._active_runs: Dict[str, _ActiveRun] = {}
        self._cb_to_run: Dict[str, str] = {}

    def _record_async_question(
        self,
        active: _ActiveRun,
        item: Any,
        turn_id: Optional[str] = None,
    ) -> Optional[str]:
        q_info = extract_async_question_item(item)
        if not q_info:
            return None
        dedupe_key = q_info.get("item_id") or f"{q_info['tool_name']}:{q_info.get('text', '')[:120]}"
        if dedupe_key in active.seen_question_ids:
            return None
        active.seen_question_ids.add(dedupe_key)
        effective_turn_id = turn_id or active.turn_id
        cb_id = self.ledger.create_callback(
            run_id=active.run_id,
            thread_id=active.thread_id,
            turn_id=effective_turn_id,
            tool_name=q_info["tool_name"],
            request_payload=q_info,
        )
        self.ledger.record_event(
            source="codex_question",
            event_type="user_question_requested",
            payload={"callback_id": cb_id, **q_info},
            thread_id=active.thread_id,
            turn_id=effective_turn_id,
            run_id=active.run_id,
        )
        self.ledger.update_run(active.run_id, status="waiting_for_leader")
        active.notify("waiting_for_leader")
        return cb_id

    # ------------------------------------------------------------------
    # Capabilities & health
    # ------------------------------------------------------------------
    def capabilities(self, cwd: Optional[str] = None, include_hidden_models: bool = False) -> Dict[str, Any]:
        codex_bin = find_codex_bin()
        version = None
        try:
            v = subprocess.run(
                [codex_bin, "--version"],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=5,
            )
            if v.returncode == 0:
                version = v.stdout.strip()
        except Exception:
            pass

        def _query(rpc: Any) -> Dict[str, Any]:
            models = rpc.request("model/list", {"includeHidden": include_hidden_models, "limit": 50})
            perms = rpc.request("permissionProfile/list", {})
            hooks = rpc.request("hooks/list", {"cwds": [cwd] if cwd else []})
            return {"models": models.get("data", []), "permission_profiles": perms.get("data", []), "hooks": hooks.get("data", [])}

        data = call_control_rpc(_query)
        simplified_models = []
        for m in data["models"]:
            simplified_models.append(
                {
                    "id": m.get("id") or m.get("model"),
                    "display_name": m.get("displayName"),
                    "default_effort": m.get("defaultReasoningEffort"),
                    "supported_efforts": [
                        e.get("reasoningEffort") for e in (m.get("supportedReasoningEfforts") or [])
                    ],
                    "is_default": bool(m.get("isDefault")),
                    "hidden": bool(m.get("hidden")),
                }
            )

        return {
            "codex_bin": codex_bin,
            "codex_version": version,
            "codex_home": str(get_codex_home()),
            "daemon_socket_exists": get_daemon_socket_path().exists(),
            "models": simplified_models,
            "permission_profiles": data["permission_profiles"],
            "hooks": data["hooks"],
            "sandbox_modes": ["read-only", "workspace-write", "danger-full-access"],
            "approval_policies": ["never", "on-request", "untrusted"],
            "approvals_reviewers": ["auto_review", "user"],
            "execution_modes": ["desktop_live", "headless_rpc"],
        }

    # ------------------------------------------------------------------
    # Start a new Codex task (desktop_live or headless_rpc)
    # ------------------------------------------------------------------
    def run(
        self,
        cwd: str,
        prompt: Optional[str] = None,
        mode: str = "desktop_live",
        model: Optional[str] = None,
        effort: Optional[str] = None,
        sandbox: Optional[str] = "workspace-write",
        permissions: Optional[str] = None,
        approval_policy: str = "never",
        approvals_reviewer: str = "auto_review",
        goal: Optional[str] = None,
        goal_token_budget: Optional[int] = None,
        title: Optional[str] = None,
        leader_task_id: Optional[str] = None,
        output_schema: Optional[Dict[str, Any]] = None,
        enable_ask_leader: bool = False,
        dynamic_tools: Optional[List[Dict[str, Any]]] = None,
        open_desktop: Optional[bool] = None,
        wait: bool = True,
        timeout_seconds: float = 300.0,
        execution_timeout_seconds: Optional[float] = None,
        developer_instructions: Optional[str] = None,
        collaboration_mode: Optional[str] = None,
        approved_plan: Optional[str] = None,
        leader_approval: bool = False,
        trust_project: bool = True,
    ) -> Dict[str, Any]:
        if collaboration_mode is not None:
            _build_collaboration_mode(collaboration_mode, model, effort)
        if leader_approval:
            if approval_policy in (None, "never"):
                approval_policy = "on-request"
            approvals_reviewer = "user"
        cwd = str(os.path.abspath(os.path.expanduser(cwd)))
        if not os.path.isdir(cwd):
            raise ValueError(f"Working directory does not exist: {cwd}")

        if not prompt and not goal:
            raise ValueError("Either `prompt` or `goal` must be provided.")

        # Auto-upgrade to headless_rpc if features requiring active RPC stream are requested
        mode_switched_reason: Optional[str] = None
        if mode == "desktop_live" and (output_schema is not None or enable_ask_leader or dynamic_tools):
            reasons = []
            if output_schema is not None:
                reasons.append("output_schema")
            if enable_ask_leader:
                reasons.append("enable_ask_leader")
            if dynamic_tools:
                reasons.append("dynamic_tools")
            mode = "headless_rpc"
            mode_switched_reason = f"auto-switched from desktop_live to headless_rpc for {', '.join(reasons)}"

        if open_desktop is None:
            open_desktop = mode == "desktop_live"

        display_title = self._build_title(title, leader_task_id, prompt or goal or "Codex Task")

        thread_params: Dict[str, Any] = {
            "cwd": cwd,
            "approvalPolicy": approval_policy,
            "approvalsReviewer": approvals_reviewer,
            "threadSource": "user",
            "ephemeral": False,
        }
        if model:
            thread_params["model"] = model
        if permissions:
            thread_params["permissions"] = permissions
        elif sandbox:
            thread_params["sandbox"] = sandbox
        if effort:
            thread_params["config"] = {"model_reasoning_effort": effort}
        if developer_instructions:
            thread_params["developerInstructions"] = developer_instructions

        tools_to_attach: List[Dict[str, Any]] = []
        if enable_ask_leader:
            tools_to_attach.append(ASK_LEADER_DYNAMIC_TOOL)
        if dynamic_tools:
            tools_to_attach.extend(dynamic_tools)
        if tools_to_attach:
            thread_params["dynamicTools"] = tools_to_attach

        if mode == "desktop_live":
            return self._start_desktop_live(
                thread_params=thread_params,
                collaboration_mode=collaboration_mode,
                approved_plan=approved_plan,
                leader_approval=leader_approval,
                trust_project=trust_project,
                cwd=cwd,
                prompt=prompt,
                goal=goal,
                goal_token_budget=goal_token_budget,
                title=display_title,
                leader_task_id=leader_task_id,
                model=model,
                effort=effort,
                sandbox=permissions or sandbox,
                approval_policy=approval_policy,
                approvals_reviewer=approvals_reviewer,
                open_desktop=open_desktop,
                wait=wait,
                timeout_seconds=timeout_seconds,
                execution_timeout_seconds=execution_timeout_seconds,
            )
        if mode == "headless_rpc":
            return self._start_headless_rpc(
                thread_params=thread_params,
                collaboration_mode=collaboration_mode,
                approved_plan=approved_plan,
                leader_approval=leader_approval,
                cwd=cwd,
                prompt=prompt,
                goal=goal,
                goal_token_budget=goal_token_budget,
                title=display_title,
                leader_task_id=leader_task_id,
                model=model,
                effort=effort,
                sandbox=permissions or sandbox,
                approval_policy=approval_policy,
                approvals_reviewer=approvals_reviewer,
                output_schema=output_schema,
                open_desktop=open_desktop,
                wait=wait,
                timeout_seconds=timeout_seconds,
                execution_timeout_seconds=execution_timeout_seconds,
                mode_switched_reason=mode_switched_reason,
            )
        raise ValueError(f"Unsupported mode: {mode}. Use 'desktop_live' or 'headless_rpc'.")

    @staticmethod
    def _build_title(title: Optional[str], leader_task_id: Optional[str], fallback: str) -> str:
        base = (title or fallback.strip().splitlines()[0])[:72].strip()
        if leader_task_id and not base.startswith("["):
            return f"[Leader/{leader_task_id}] {base}"
        if not title and not base.startswith("["):
            return f"[Leader] {base}"
        return base

    def _start_desktop_live(
        self,
        thread_params: Dict[str, Any],
        collaboration_mode: Optional[str],
        approved_plan: Optional[str],
        leader_approval: bool,
        cwd: str,
        prompt: Optional[str],
        goal: Optional[str],
        goal_token_budget: Optional[int],
        title: str,
        leader_task_id: Optional[str],
        model: Optional[str],
        effort: Optional[str],
        sandbox: Optional[str],
        approval_policy: str,
        approvals_reviewer: str,
        open_desktop: bool,
        wait: bool,
        timeout_seconds: float,
        trust_project: bool = True,
        execution_timeout_seconds: Optional[float] = None,
    ) -> Dict[str, Any]:
        # Step 1: Ultra-fast (~0.15s) lightweight stdio app-server creates the thread,
        # persists settings via thread/settings/update (so Codex Desktop honors model,
        # effort, sandbox, approvalPolicy, approvalsReviewer on open), then EXITS to release FLOCK!
        effective_goal = None
        if goal:
            effective_goal = goal if (not prompt or prompt.strip() == goal.strip()) else f"{goal}\n\nAdditional instructions:\n{prompt}"

        warnings: List[str] = []
        trusted = is_project_trusted(cwd)

        rpc = StdioAppServerClient(lightweight=True)
        try:
            rpc.initialize(experimental_api=True)
            if not trusted:
                if trust_project:
                    try:
                        escaped_cwd = cwd.replace("\\", "\\\\").replace('"', '\\"')
                        rpc.request(
                            "config/value/write",
                            {
                                "keyPath": f'projects."{escaped_cwd}".trust_level',
                                "value": "trusted",
                                "mergeStrategy": "upsert",
                            },
                            timeout=10.0,
                        )
                        trusted = True
                    except Exception as e:
                        warnings.append(f"Failed to auto-trust project '{cwd}': {e}")
                elif sandbox not in ("read-only", ":read-only") or approval_policy == "never":
                    warnings.append(
                        f"Working directory '{cwd}' is not marked trusted in ~/.codex/config.toml; "
                        "Codex Desktop may downgrade sandbox to read-only and force on-request approvals. "
                        "Pass trust_project=true or trust this directory in Codex."
                    )

            t_res = rpc.request("thread/start", thread_params, timeout=15.0)
            thread_obj = t_res["thread"]
            tid = thread_obj["id"]
            if approved_plan is not None:
                rpc.request("thread/prepareApprovedPlan", {"threadId": tid, "markdown": approved_plan}, timeout=10.0)

            # Materialize the rollout JSONL before persisting settings so `thread_settings_applied`
            # is written to disk and honored when Codex Desktop resumes the thread.
            try:
                rpc.request("thread/name/set", {"threadId": tid, "name": title}, timeout=10.0)
            except Exception:
                pass

            # Persist settings into the rollout JSONL (`thread_settings_applied`) so Codex Desktop
            # preserves them instead of falling back to ~/.codex/config.toml defaults on resume.
            resolved_model = model or thread_obj.get("model") or (read_thread_db_metadata(tid) or {}).get("model")
            settings_payload: Dict[str, Any] = {
                "threadId": tid,
                "approvalPolicy": approval_policy,
                "approvalsReviewer": approvals_reviewer,
            }
            if resolved_model:
                settings_payload["model"] = resolved_model
            if effort:
                settings_payload["effort"] = effort
            perm_profile = _sandbox_to_permission_profile(sandbox)
            if perm_profile:
                settings_payload["permissions"] = perm_profile
            if collaboration_mode is not None:
                settings_payload["collaborationMode"] = _build_collaboration_mode(
                    collaboration_mode,
                    resolved_model,
                    effort,
                    thread_params.get("developerInstructions"),
                )
            settings_sent = False
            try:
                rpc.request("thread/settings/update", settings_payload, timeout=10.0)
                settings_sent = True
            except Exception as e:
                # Retry without `permissions` if an older Codex build rejects named permission profiles
                if "permissions" in settings_payload:
                    fallback_payload = {k: v for k, v in settings_payload.items() if k != "permissions"}
                    try:
                        rpc.request("thread/settings/update", fallback_payload, timeout=10.0)
                        settings_sent = True
                    except Exception as e2:
                        warnings.append(f"Failed to persist thread settings for Desktop: {e2}")
                else:
                    warnings.append(f"Failed to persist thread settings for Desktop: {e}")

            if settings_sent:
                events_q = getattr(rpc, "events", None)
                if isinstance(events_q, queue.Queue):
                    deadline = time.monotonic() + 3.0
                    while time.monotonic() < deadline:
                        try:
                            ev = events_q.get(timeout=min(0.25, max(0.05, deadline - time.monotonic())))
                        except queue.Empty:
                            continue
                        if ev is None:
                            break
                        if (
                            isinstance(ev, dict)
                            and ev.get("method") == "thread/settings/updated"
                            and (ev.get("params") or {}).get("threadId") == tid
                        ):
                            break

            if leader_approval:
                hook_warn = _check_permission_hook_trust(rpc, cwd)
                if hook_warn:
                    warnings.append(hook_warn)

            rollout_path = thread_obj.get("path")
            if effective_goal:
                goal_params: Dict[str, Any] = {
                    "threadId": tid,
                    "objective": effective_goal[:4000],
                    "origin": "user",
                    "status": "active",
                }
                if goal_token_budget is not None:
                    goal_params["tokenBudget"] = int(goal_token_budget)
                rpc.request("thread/goal/set", goal_params, timeout=10.0)

            try:
                rpc.request("thread/unsubscribe", {"threadId": tid}, timeout=5.0)
            except Exception:
                pass
        finally:
            rpc.close()

        if not rollout_path:
            rollout_path = find_rollout_path(tid)

        start_offset = os.path.getsize(rollout_path) if (rollout_path and os.path.exists(rollout_path)) else 0
        deep_link = thread_deep_link(tid)
        run_meta: Dict[str, Any] = {"leader_approval": leader_approval}
        if warnings:
            run_meta["warnings"] = warnings
        run_id = self.ledger.create_run(
            thread_id=tid,
            mode="desktop_live",
            cwd=cwd,
            status="running",
            leader_task_id=leader_task_id,
            title=title,
            model=model,
            effort=effort,
            sandbox=sandbox,
            approval_policy=approval_policy,
            approvals_reviewer=approvals_reviewer,
            goal_objective=effective_goal,
            rollout_path=rollout_path,
            deep_link=deep_link,
            meta=run_meta,
        )

        # Step 2: Queue prompt BEFORE opening Desktop (for non-goal runs, avoiding duplicate turns!)
        queue_warning = None
        if not effective_goal and prompt:
            q_cmd = [find_codex_bin(), "queue", "--thread", tid, "--message", prompt]
            q_res = subprocess.run(q_cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=15)
            if q_res.returncode != 0:
                self.ledger.update_run(run_id, status="failed", error=q_res.stderr.strip())
                raise RuntimeError(f"codex queue failed: {q_res.stderr.strip()}")

        # Step 3: Open in Codex Desktop so Desktop owns the thread & streams it LIVE!
        opened = False
        if open_desktop:
            opened = open_deep_link(deep_link)

        # Headless fallback: if deep link couldn't open (e.g., Linux without GUI), trigger daemon resume
        if not opened and not effective_goal and prompt:
            try:
                subprocess.run(
                    [find_codex_bin(), "queue", "--thread", tid, "--message", "", "--resume"],
                    capture_output=True,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    timeout=10,
                )
            except Exception as e:
                queue_warning = str(e)
                warnings.append(queue_warning)

        # Step 4: Spawn background read-only rollout tailer with decoupled long watch horizon
        active = _ActiveRun(run_id=run_id, thread_id=tid, mode="desktop_live", any_changed=self._any_state_changed)
        with self._runs_lock:
            self._active_runs[run_id] = active

        monitor_timeout = (
            float(execution_timeout_seconds)
            if execution_timeout_seconds is not None
            else max(float(timeout_seconds), DESKTOP_MONITOR_MIN_TIMEOUT)
        )
        t = threading.Thread(
            target=self._tail_desktop_worker,
            args=(active, rollout_path, start_offset, monitor_timeout),
            daemon=True,
        )
        t.start()

        if not wait:
            return {
                "run_id": run_id,
                "thread_id": tid,
                "mode": "desktop_live",
                "status": "running",
                "title": title,
                "deep_link": deep_link,
                "opened_desktop": opened,
                "execution_timeout_seconds": monitor_timeout,
                "warning": queue_warning or (warnings[0] if warnings else None),
                "warnings": warnings,
            }

        snap = self.wait(run_ids=[run_id], timeout_seconds=timeout_seconds)["runs"][0]
        if warnings and not snap.get("warnings"):
            snap["warnings"] = warnings
        return snap

    def _tail_desktop_worker(
        self,
        active: _ActiveRun,
        rollout_path: Optional[str],
        start_offset: int,
        timeout_seconds: float,
    ) -> None:
        def _poll_callbacks() -> None:
            pending = any(
                c["run_id"] == active.run_id
                and c["tool_name"] in ("PermissionRequest", *ASYNC_QUESTION_TOOLS)
                for c in self.ledger.list_callbacks(status="pending", limit=-1)
            )
            if pending:
                if active.status != "waiting_for_leader":
                    self.ledger.update_run(active.run_id, status="waiting_for_leader")
                    active.notify("waiting_for_leader")
            elif active.status == "waiting_for_leader":
                self.ledger.update_run(active.run_id, status="running")
                active.notify("running")

        try:
            rp = rollout_path
            if not rp:
                for _ in range(20):
                    _poll_callbacks()
                    rp = find_rollout_path(active.thread_id)
                    if rp:
                        self.ledger.update_run(active.run_id, rollout_path=rp)
                        break
                    time.sleep(0.25)

            def _on_ev(p: Dict[str, Any]) -> None:
                pt = p.get("type")
                if pt == "task_started":
                    tid = p.get("turn_id")
                    if tid:
                        active.turn_id = tid
                        self.ledger.update_run(active.run_id, turn_id=tid)
                elif pt == "item_completed":
                    it = p.get("item") or {}
                    itype = it.get("type")
                    if itype in ("CommandExecution", "FileChange", "McpToolCall", "AgentMessage"):
                        active.recent_items.append({"type": itype, "id": it.get("id")})
                        if len(active.recent_items) > 30:
                            active.recent_items.pop(0)
                    if itype == "AgentMessage":
                        self._record_async_question(active, it, p.get("turn_id"))

            status, payload, _ = tail_rollout_for_completion(
                rollout_path=rp or "",
                start_offset=start_offset,
                timeout=timeout_seconds,
                on_event=_on_ev,
                on_poll=_poll_callbacks,
                stop_flag=active.stop_event.is_set,
                ignore_aborted_before_started=True,
            )
            if payload.get("turn_id") and not active.turn_id:
                active.turn_id = payload.get("turn_id")
            final_msg = payload.get("last_agent_message")
            err = None if status == "completed" else (extract_error_message(payload.get("error")) or payload.get("reason"))
            active.final_message = final_msg
            active.error = err
            self.ledger.update_run(
                active.run_id,
                status=status,
                turn_id=active.turn_id,
                last_message=final_msg,
                error=err,
            )
            err_info = classify_error(err, status=status) if status != "completed" else None
            self.ledger.record_event(
                source="bridge_tailer",
                event_type=f"run_{status}",
                payload={
                    "last_agent_message": final_msg,
                    "error": err,
                    **({"error_kind": err_info["error_kind"], "retryable": err_info["retryable"]} if err_info and err_info["error_kind"] else {}),
                },
                thread_id=active.thread_id,
                turn_id=active.turn_id,
                run_id=active.run_id,
            )
            active.notify(status)
        except Exception as e:
            active.error = str(e)
            self.ledger.update_run(active.run_id, status="failed", error=str(e))
            active.notify("failed")
        finally:
            with self._runs_lock:
                self._active_runs.pop(active.run_id, None)

    # ------------------------------------------------------------------
    # Headless RPC mode (outputSchema, dynamicTools, turn/steer, parallel)
    # ------------------------------------------------------------------
    def _start_headless_rpc(
        self,
        thread_params: Dict[str, Any],
        collaboration_mode: Optional[str],
        approved_plan: Optional[str],
        leader_approval: bool,
        cwd: str,
        prompt: Optional[str],
        goal: Optional[str],
        goal_token_budget: Optional[int],
        title: str,
        leader_task_id: Optional[str],
        model: Optional[str],
        effort: Optional[str],
        sandbox: Optional[str],
        approval_policy: str,
        approvals_reviewer: str,
        output_schema: Optional[Dict[str, Any]],
        open_desktop: bool,
        wait: bool,
        timeout_seconds: float,
        execution_timeout_seconds: Optional[float] = None,
        mode_switched_reason: Optional[str] = None,
    ) -> Dict[str, Any]:
        rpc = StdioAppServerClient(lightweight=True)
        try:
            rpc.initialize(experimental_api=True)
            t_res = rpc.request("thread/start", thread_params, timeout=15.0)
            thread_obj = t_res["thread"]
            tid = thread_obj["id"]
            if approved_plan is not None:
                rpc.request("thread/prepareApprovedPlan", {"threadId": tid, "markdown": approved_plan}, timeout=10.0)
            rollout_path = thread_obj.get("path")
            try:
                rpc.request("thread/name/set", {"threadId": tid, "name": title}, timeout=10.0)
            except Exception:
                pass

            effective_goal = None
            if goal:
                effective_goal = goal if (not prompt or prompt.strip() == goal.strip()) else f"{goal}\n\nAdditional instructions:\n{prompt}"
                goal_params: Dict[str, Any] = {
                    "threadId": tid,
                    "objective": effective_goal[:4000],
                    "origin": "user",
                    "status": "active",
                }
                if goal_token_budget is not None:
                    goal_params["tokenBudget"] = int(goal_token_budget)
                rpc.request("thread/goal/set", goal_params, timeout=10.0)

            turn_id = None
            if not effective_goal and prompt:
                turn_params: Dict[str, Any] = {
                    "threadId": tid,
                    "input": [{"type": "text", "text": prompt, "text_elements": []}],
                }
                if collaboration_mode is not None:
                    turn_params["collaborationMode"] = _build_collaboration_mode(
                        collaboration_mode, model or thread_obj.get("model") or
                        (read_thread_db_metadata(tid) or {}).get("model"), effort,
                        thread_params.get("developerInstructions"))
                if effort:
                    turn_params["effort"] = effort
                if output_schema is not None:
                    turn_params["outputSchema"] = output_schema
                turn_res = rpc.request("turn/start", turn_params, timeout=20.0)
                turn_id = (turn_res.get("turn") or {}).get("id")
        except Exception:
            rpc.close()
            raise

        exec_timeout = (
            float(execution_timeout_seconds)
            if execution_timeout_seconds is not None
            else max(float(timeout_seconds), HEADLESS_EXECUTION_MIN_TIMEOUT)
        )
        run_meta: Dict[str, Any] = {
            "leader_approval": leader_approval,
            "execution_timeout_seconds": exec_timeout,
        }
        if mode_switched_reason:
            run_meta["mode_switched_reason"] = mode_switched_reason
        deep_link = thread_deep_link(tid)
        run_id = self.ledger.create_run(
            thread_id=tid,
            turn_id=turn_id,
            mode="headless_rpc",
            cwd=cwd,
            status="running",
            leader_task_id=leader_task_id,
            title=title,
            model=model,
            effort=effort,
            sandbox=sandbox,
            approval_policy=approval_policy,
            approvals_reviewer=approvals_reviewer,
            goal_objective=effective_goal,
            rollout_path=rollout_path,
            deep_link=deep_link,
            meta=run_meta,
        )

        active = _ActiveRun(run_id=run_id, thread_id=tid, mode="headless_rpc", any_changed=self._any_state_changed)
        active.rpc = rpc
        active.turn_id = turn_id
        with self._runs_lock:
            self._active_runs[run_id] = active

        t = threading.Thread(
            target=self._rpc_worker_loop,
            args=(active, open_desktop, exec_timeout),
            daemon=True,
        )
        t.start()

        if not wait:
            out: Dict[str, Any] = {
                "run_id": run_id,
                "thread_id": tid,
                "turn_id": turn_id,
                "mode": "headless_rpc",
                "status": "running",
                "title": title,
                "deep_link": deep_link,
                "execution_timeout_seconds": exec_timeout,
            }
            if mode_switched_reason:
                out["mode_switched_reason"] = mode_switched_reason
            return out

        return self.wait(run_ids=[run_id], timeout_seconds=timeout_seconds)["runs"][0]

    def _rpc_worker_loop(self, active: _ActiveRun, open_desktop_on_finish: bool, timeout_seconds: float) -> None:
        rpc = active.rpc
        assert rpc is not None
        deadline = time.time() + timeout_seconds
        final_answer: Optional[str] = None
        status = "timeout"
        err: Optional[str] = None

        try:
            while time.time() < deadline and not active.stop_event.is_set():
                try:
                    obj = rpc.events.get(timeout=0.5)
                except queue.Empty:
                    continue
                if obj is None:
                    status = "failed"
                    err = "Codex app-server process exited unexpectedly"
                    break

                # ServerRequest -> dynamicTools (ask_leader) or approval request!
                if "id" in obj and "method" in obj:
                    req_id = obj["id"]
                    method = obj["method"]
                    params = obj.get("params") or {}

                    if method == "item/tool/call":
                        tool_name = params.get("tool", "dynamic_tool")
                        cb_id = self.ledger.create_callback(
                            run_id=active.run_id,
                            thread_id=active.thread_id,
                            turn_id=params.get("turnId") or active.turn_id,
                            tool_name=tool_name,
                            request_payload=params,
                        )
                        self.ledger.record_event(
                            source="dynamic_tool",
                            event_type="callback_requested",
                            payload={"callback_id": cb_id, "tool": tool_name, "arguments": params.get("arguments")},
                            thread_id=active.thread_id,
                            turn_id=params.get("turnId") or active.turn_id,
                            run_id=active.run_id,
                        )
                        ev = threading.Event()
                        holder: Dict[str, Any] = {}
                        active.pending_callbacks[cb_id] = (req_id, ev, holder)
                        with self._runs_lock:
                            self._cb_to_run[cb_id] = active.run_id
                        self.ledger.update_run(active.run_id, status="waiting_for_leader")
                        active.notify("waiting_for_leader")

                        # Wait for Leader to call reply_callback (up to remaining deadline)
                        rem = max(1.0, deadline - time.time())
                        got_reply = ev.wait(timeout=rem)
                        active.pending_callbacks.pop(cb_id, None)
                        with self._runs_lock:
                            self._cb_to_run.pop(cb_id, None)

                        if got_reply:
                            reply_text = holder.get("reply_text", "")
                            success = holder.get("success", True)
                            rpc.reply(
                                req_id,
                                {
                                    "success": bool(success),
                                    "contentItems": [{"type": "inputText", "text": str(reply_text)}],
                                },
                            )
                            self.ledger.update_run(active.run_id, status="running")
                            active.notify("running")
                        else:
                            rpc.reply(
                                req_id,
                                {
                                    "success": False,
                                    "contentItems": [{"type": "inputText", "text": "Leader timed out replying."}],
                                },
                            )
                        continue

                    if method in (
                        "item/commandExecution/requestApproval",
                        "item/fileChange/requestApproval",
                        "item/permissions/requestApproval",
                        "item/tool/requestUserInput",
                    ):
                        cb_id = self.ledger.create_callback(
                            run_id=active.run_id,
                            thread_id=active.thread_id,
                            turn_id=params.get("turnId") or active.turn_id,
                            tool_name=method,
                            request_payload=params,
                        )
                        ev = threading.Event()
                        holder = {}
                        active.pending_callbacks[cb_id] = (req_id, ev, holder)
                        with self._runs_lock:
                            self._cb_to_run[cb_id] = active.run_id
                        self.ledger.update_run(active.run_id, status="waiting_for_leader")
                        active.notify("waiting_for_leader")

                        got_reply = ev.wait(timeout=max(1.0, deadline - time.time()))
                        active.pending_callbacks.pop(cb_id, None)
                        with self._runs_lock:
                            self._cb_to_run.pop(cb_id, None)

                        if got_reply:
                            decision = holder.get("decision") or ("accept" if holder.get("success", True) else "decline")
                            if method == "item/tool/requestUserInput":
                                rpc.reply(
                                    req_id,
                                    {
                                        "answers": _build_user_input_answers(
                                            params,
                                            str(holder.get("reply_text", "")),
                                            holder.get("answers"),
                                        )
                                    },
                                )
                            elif method == "item/permissions/requestApproval":
                                rpc.reply(req_id, _permissions_approval_response(
                                    params, holder.get("decision"), holder.get("success", True)))
                            else:
                                rpc.reply(req_id, {"decision": decision})
                            self.ledger.update_run(active.run_id, status="running")
                            active.notify("running")
                        else:
                            self.ledger.expire_callback(cb_id)
                            if method == "item/tool/requestUserInput":
                                rpc.reply(req_id, {"answers": {}})
                            else:
                                rpc.reply(req_id, _permissions_approval_response(params, "decline")
                                          if method == "item/permissions/requestApproval" else {"decision": "decline"})
                        continue

                # ServerNotification
                method = obj.get("method")
                params = obj.get("params") or {}
                if method == "turn/started":
                    tid = (params.get("turn") or {}).get("id") or active.turn_id
                    if tid:
                        active.turn_id = tid
                        self.ledger.update_run(active.run_id, turn_id=tid)
                elif method == "item/completed":
                    item = params.get("item") or {}
                    itype = item.get("type")
                    if itype == "agentMessage":
                        if extract_async_question_item(item):
                            self._record_async_question(active, item, params.get("turnId") or active.turn_id)
                        elif item.get("phase") == "final_answer":
                            final_answer = item.get("text")
                    if itype in ("commandExecution", "fileChange", "mcpToolCall", "agentMessage"):
                        active.recent_items.append({"type": itype, "id": item.get("id")})
                        if len(active.recent_items) > 30:
                            active.recent_items.pop(0)
                elif method == "turn/completed":
                    turn = params.get("turn") or {}
                    t_status = turn.get("status", "completed")
                    turn_err = extract_error_message(turn.get("error"))
                    if turn_err:
                        err = turn_err
                        status = "failed" if t_status in ("completed", None) else t_status
                    else:
                        status = "completed" if t_status in ("completed", None) else t_status
                    break
                elif method == "error":
                    err = extract_error_message(params) or json.dumps(params, ensure_ascii=False)
        except Exception as e:
            status = "failed"
            err = str(e)
        finally:
            # Close stdio app-server -> immediately releases writer FLOCK so Desktop can open freely!
            rpc.close()
            active.rpc = None
            active.final_message = final_answer
            active.error = err
            self.ledger.update_run(
                active.run_id,
                status=status,
                turn_id=active.turn_id,
                last_message=final_answer,
                error=err,
            )
            err_info = classify_error(err, status=status) if status != "completed" else None
            self.ledger.record_event(
                source="bridge_rpc",
                event_type=f"run_{status}",
                payload={
                    "last_agent_message": final_answer,
                    "error": err,
                    **({"error_kind": err_info["error_kind"], "retryable": err_info["retryable"]} if err_info and err_info["error_kind"] else {}),
                },
                thread_id=active.thread_id,
                turn_id=active.turn_id,
                run_id=active.run_id,
            )
            if open_desktop_on_finish:
                open_deep_link(thread_deep_link(active.thread_id))
            active.notify(status)
            with self._runs_lock:
                self._active_runs.pop(active.run_id, None)

    # ------------------------------------------------------------------
    # Continue an existing thread
    # ------------------------------------------------------------------
    def send(
        self,
        thread_id: str,
        prompt: str,
        mode: str = "auto",
        model: Optional[str] = None,
        effort: Optional[str] = None,
        sandbox: Optional[str] = None,
        approval_policy: Optional[str] = None,
        approvals_reviewer: Optional[str] = None,
        output_schema: Optional[Dict[str, Any]] = None,
        open_desktop: Optional[bool] = None,
        wait: bool = True,
        timeout_seconds: float = 300.0,
        execution_timeout_seconds: Optional[float] = None,
        collaboration_mode: Optional[str] = None,
        leader_approval: Optional[bool] = None,
    ) -> Dict[str, Any]:
        if collaboration_mode is not None:
            _build_collaboration_mode(collaboration_mode, model, effort)
        prev = self.ledger.get_run(thread_id=thread_id)
        db_meta = read_thread_db_metadata(thread_id)
        if not prev and not db_meta:
            raise ValueError(f"Unknown thread_id: {thread_id}")

        effective_leader_approval = (
            bool(leader_approval)
            if leader_approval is not None
            else bool((prev or {}).get("meta", {}).get("leader_approval", False))
        )
        if effective_leader_approval:
            if approval_policy in (None, "never"):
                approval_policy = "on-request"
            approvals_reviewer = "user"

        cwd = (prev or {}).get("cwd") or (db_meta or {}).get("cwd") or os.getcwd()
        rollout_path = (prev or {}).get("rollout_path") or (db_meta or {}).get("rollout_path") or find_rollout_path(thread_id)

        mode_switched_reason: Optional[str] = None
        if mode == "auto":
            if collaboration_mode is not None or output_schema is not None or any(x is not None for x in (model, effort, sandbox, approval_policy, approvals_reviewer)):
                mode = "headless_rpc"
                if (prev or {}).get("mode") == "desktop_live":
                    mode_switched_reason = "auto-switched from desktop_live to headless_rpc for per-turn overrides/schema/collaboration_mode"
            else:
                mode = (prev or {}).get("mode") or "desktop_live"

        if open_desktop is None:
            open_desktop = mode == "desktop_live"

        if mode == "desktop_live":
            start_offset = os.path.getsize(rollout_path) if (rollout_path and os.path.exists(rollout_path)) else 0
            monitor_timeout = (
                float(execution_timeout_seconds)
                if execution_timeout_seconds is not None
                else max(float(timeout_seconds), DESKTOP_MONITOR_MIN_TIMEOUT)
            )
            run_id = self.ledger.create_run(
                thread_id=thread_id,
                mode="desktop_live",
                cwd=cwd,
                status="running",
                leader_task_id=(prev or {}).get("leader_task_id"),
                title=(prev or {}).get("title") or (db_meta or {}).get("name"),
                model=(prev or {}).get("model") or (db_meta or {}).get("model"),
                effort=(prev or {}).get("effort") or (db_meta or {}).get("reasoning_effort"),
                rollout_path=rollout_path,
                deep_link=thread_deep_link(thread_id),
                approval_policy=approval_policy or (prev or {}).get("approval_policy"),
                approvals_reviewer=approvals_reviewer or (prev or {}).get("approvals_reviewer"),
                meta={
                    **(prev or {}).get("meta", {}),
                    "leader_approval": effective_leader_approval,
                    "execution_timeout_seconds": monitor_timeout,
                },
            )
            if leader_approval is True or collaboration_mode is not None:
                settings: Dict[str, Any] = {"threadId": thread_id}
                if leader_approval is True:
                    settings.update(approvalPolicy=approval_policy, approvalsReviewer="user")
                if collaboration_mode is not None:
                    settings["collaborationMode"] = _build_collaboration_mode(
                        collaboration_mode, model or (db_meta or {}).get("model") or (prev or {}).get("model"), effort)
                call_control_rpc(lambda rpc: rpc.request("thread/settings/update", settings, timeout=10.0))
            q_cmd = [find_codex_bin(), "queue", "--thread", thread_id, "--message", prompt]
            q_res = subprocess.run(q_cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=15)
            if q_res.returncode != 0:
                self.ledger.update_run(run_id, status="failed", error=q_res.stderr.strip())
                raise RuntimeError(f"codex queue failed: {q_res.stderr.strip()}")
            if open_desktop:
                open_deep_link(thread_deep_link(thread_id))

            active = _ActiveRun(run_id=run_id, thread_id=thread_id, mode="desktop_live", any_changed=self._any_state_changed)
            with self._runs_lock:
                self._active_runs[run_id] = active
            threading.Thread(
                target=self._tail_desktop_worker,
                args=(active, rollout_path, start_offset, monitor_timeout),
                daemon=True,
            ).start()
            if not wait:
                return {
                    "run_id": run_id,
                    "thread_id": thread_id,
                    "mode": "desktop_live",
                    "status": "running",
                    "deep_link": thread_deep_link(thread_id),
                    "execution_timeout_seconds": monitor_timeout,
                }
            return self.wait(run_ids=[run_id], timeout_seconds=timeout_seconds)["runs"][0]

        # headless_rpc resume + turn/start
        rpc = StdioAppServerClient(lightweight=True)
        try:
            rpc.initialize(experimental_api=True)
            resume_params: Dict[str, Any] = {"threadId": thread_id, "excludeTurns": True}
            if model:
                resume_params["model"] = model
            if sandbox:
                resume_params["sandbox"] = sandbox
            if approval_policy:
                resume_params["approvalPolicy"] = approval_policy
            if approvals_reviewer:
                resume_params["approvalsReviewer"] = approvals_reviewer
            resumed = rpc.request("thread/resume", resume_params, timeout=15.0)
            thread_obj = resumed.get("thread") or {}

            turn_params: Dict[str, Any] = {
                "threadId": thread_id,
                "input": [{"type": "text", "text": prompt, "text_elements": []}],
            }
            if collaboration_mode is not None:
                turn_params["collaborationMode"] = _build_collaboration_mode(
                    collaboration_mode, model or thread_obj.get("model") or (db_meta or {}).get("model"), effort)
            if model:
                turn_params["model"] = model
            if effort:
                turn_params["effort"] = effort
            if output_schema is not None:
                turn_params["outputSchema"] = output_schema
            turn_res = rpc.request("turn/start", turn_params, timeout=20.0)
            turn_id = (turn_res.get("turn") or {}).get("id")
        except Exception:
            rpc.close()
            raise

        exec_timeout = (
            float(execution_timeout_seconds)
            if execution_timeout_seconds is not None
            else max(float(timeout_seconds), HEADLESS_EXECUTION_MIN_TIMEOUT)
        )
        run_meta = {**(prev or {}).get("meta", {}), "leader_approval": effective_leader_approval}
        run_meta["execution_timeout_seconds"] = exec_timeout
        if mode_switched_reason:
            run_meta["mode_switched_reason"] = mode_switched_reason
        run_id = self.ledger.create_run(
            thread_id=thread_id,
            turn_id=turn_id,
            mode="headless_rpc",
            cwd=cwd,
            status="running",
            leader_task_id=(prev or {}).get("leader_task_id"),
            title=(prev or {}).get("title") or (db_meta or {}).get("name"),
            model=model or (prev or {}).get("model"),
            effort=effort or (prev or {}).get("effort"),
            sandbox=sandbox or (prev or {}).get("sandbox"),
            approval_policy=approval_policy or (prev or {}).get("approval_policy"),
            approvals_reviewer=approvals_reviewer or (prev or {}).get("approvals_reviewer"),
            rollout_path=rollout_path,
            deep_link=thread_deep_link(thread_id),
            meta=run_meta,
        )
        active = _ActiveRun(run_id=run_id, thread_id=thread_id, mode="headless_rpc", any_changed=self._any_state_changed)
        active.rpc = rpc
        active.turn_id = turn_id
        with self._runs_lock:
            self._active_runs[run_id] = active
        threading.Thread(
            target=self._rpc_worker_loop,
            args=(active, open_desktop, exec_timeout),
            daemon=True,
        ).start()
        if not wait:
            out: Dict[str, Any] = {
                "run_id": run_id,
                "thread_id": thread_id,
                "turn_id": turn_id,
                "mode": "headless_rpc",
                "status": "running",
                "deep_link": thread_deep_link(thread_id),
                "execution_timeout_seconds": exec_timeout,
            }
            if mode_switched_reason:
                out["mode_switched_reason"] = mode_switched_reason
            return out
        return self.wait(run_ids=[run_id], timeout_seconds=timeout_seconds)["runs"][0]

    # ------------------------------------------------------------------
    # Live mid-turn controls: steer, interrupt, reply_callback, wait
    # ------------------------------------------------------------------
    def _find_active(self, run_id: Optional[str] = None, thread_id: Optional[str] = None) -> Optional[_ActiveRun]:
        with self._runs_lock:
            if run_id and run_id in self._active_runs:
                return self._active_runs[run_id]
            if thread_id:
                for a in self._active_runs.values():
                    if a.thread_id == thread_id:
                        return a
        return None

    def steer(self, message: str, run_id: Optional[str] = None, thread_id: Optional[str] = None) -> Dict[str, Any]:
        active = self._find_active(run_id=run_id, thread_id=thread_id)
        if not active or not active.rpc or not active.turn_id:
            raise RuntimeError("No active headless_rpc turn found to steer (for desktop_live, use codex_send to queue).")
        res = active.rpc.request(
            "turn/steer",
            {
                "threadId": active.thread_id,
                "expectedTurnId": active.turn_id,
                "input": [{"type": "text", "text": message, "text_elements": []}],
            },
            timeout=10.0,
        )
        return {"ok": True, "run_id": active.run_id, "thread_id": active.thread_id, "result": res}

    def interrupt(self, run_id: Optional[str] = None, thread_id: Optional[str] = None) -> Dict[str, Any]:
        active = self._find_active(run_id=run_id, thread_id=thread_id)
        if not active:
            raise RuntimeError("No active run found to interrupt.")
        if active.rpc:
            try:
                active.rpc.request("turn/interrupt", {"threadId": active.thread_id}, timeout=10.0)
            except Exception:
                pass
        active.stop_event.set()
        active.notify("interrupted")
        return {"ok": True, "run_id": active.run_id, "thread_id": active.thread_id}

    def reply_callback(
        self,
        callback_id: str,
        answer: str,
        success: bool = True,
        decision: Optional[str] = None,
        wait: bool = True,
        timeout_seconds: float = 180.0,
        answers: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        with self._runs_lock:
            run_id = self._cb_to_run.get(callback_id)
            active = self._active_runs.get(run_id) if run_id else None
        callback = self.ledger.get_callback(callback_id)
        if not callback or callback["status"] != "pending":
            raise RuntimeError(f"Callback {callback_id} is not active or already expired.")
        run_id = callback["run_id"]
        thread_id = callback["thread_id"]
        tool_name = callback["tool_name"]
        active = active or self._find_active(run_id=run_id)
        run_row = self.ledger.get_run(run_id=run_id)
        resolved_decision = decision if decision is not None else ("accept" if success else "decline")
        self.ledger.resolve_callback(callback_id, answer, resolved_decision)

        delivered_via = "callback_rpc"
        note: Optional[str] = None
        if active and callback_id in active.pending_callbacks:
            _, ev, holder = active.pending_callbacks[callback_id]
            holder.update(reply_text=answer, success=success, decision=resolved_decision, answers=answers)
            ev.set()
        elif tool_name == "PermissionRequest":
            delivered_via = "permission_hook_sqlite"
        elif tool_name in ASYNC_QUESTION_TOOLS:
            # Async questions (`request_user_input_async` / `send_message_to_user_async`)
            # expect the reply as a new user message / mid-turn steer.
            if active and active.rpc and active.turn_id:
                try:
                    active.rpc.request(
                        "turn/steer",
                        {
                            "threadId": active.thread_id,
                            "expectedTurnId": active.turn_id,
                            "input": [{"type": "text", "text": answer, "text_elements": []}],
                        },
                        timeout=10.0,
                    )
                    delivered_via = "rpc_turn_steer"
                except Exception as e:
                    delivered_via = "rpc_turn_steer_failed"
                    note = f"turn/steer failed ({e}); use codex_send if follow-up is still required."
            elif (run_row or {}).get("mode") == "desktop_live":
                steered = False
                if active and active.turn_id:
                    try:
                        call_control_rpc(
                            lambda rpc: rpc.request(
                                "turn/steer",
                                {
                                    "threadId": thread_id,
                                    "expectedTurnId": active.turn_id,
                                    "input": [{"type": "text", "text": answer, "text_elements": []}],
                                },
                                timeout=5.0,
                            )
                        )
                        delivered_via = "daemon_turn_steer"
                        steered = True
                    except Exception:
                        steered = False
                if not steered:
                    q_res = subprocess.run(
                        [find_codex_bin(), "queue", "--thread", thread_id, "--message", answer],
                        capture_output=True,
                        text=True,
                        encoding="utf-8",
                        errors="replace",
                        timeout=15,
                    )
                    if q_res.returncode != 0:
                        raise RuntimeError(f"Failed to deliver async reply via codex queue: {q_res.stderr.strip()}")
                    delivered_via = "codex_queue"
            else:
                delivered_via = "turn_already_ended"
                note = "The headless_rpc turn already finished; call codex_send on this thread_id if follow-up is needed."

        already_terminal = bool(run_row and run_row.get("status") in TERMINAL_RUN_STATUSES and active is None)
        if not already_terminal:
            self.ledger.update_run(run_id, status="running")
            if active:
                active.notify("running")

        if not wait or already_terminal:
            out: Dict[str, Any] = {
                "ok": True,
                "callback_id": callback_id,
                "run_id": run_id,
                "thread_id": thread_id,
                "status": run_row["status"] if already_terminal and run_row else "resumed",
                "delivered_via": delivered_via,
            }
            if note:
                out["note"] = note
            return out
        return self.wait(run_ids=[run_id], timeout_seconds=timeout_seconds)["runs"][0]

    def wait(
        self,
        run_ids: Optional[List[str]] = None,
        thread_ids: Optional[List[str]] = None,
        timeout_seconds: float = 300.0,
        return_when: str = "all",
    ) -> Dict[str, Any]:
        if return_when not in ("all", "any"):
            raise ValueError("return_when must be 'all' or 'any'")
        target_run_ids: List[str] = list(run_ids or [])
        for tid in (thread_ids or []):
            r = self.ledger.get_run(thread_id=tid)
            if r:
                target_run_ids.append(r["run_id"])
        if not target_run_ids:
            return {"runs": []}

        deadline = time.time() + timeout_seconds
        while True:
            pending_cbs = self.ledger.list_callbacks(status="pending", limit=-1)
            pending_by_run = {c["run_id"] for c in pending_cbs}
            terminal_count = 0
            any_waiting_for_leader = False

            for rid in target_run_ids:
                active = self._find_active(run_id=rid)
                if active is not None:
                    st = active.status
                    if st == "waiting_for_leader" or rid in pending_by_run:
                        any_waiting_for_leader = True
                    elif st in TERMINAL_RUN_STATUSES:
                        terminal_count += 1
                else:
                    row = self.ledger.get_run(run_id=rid)
                    if not row:
                        terminal_count += 1
                    elif row["status"] == "waiting_for_leader" or (row["status"] == "running" and rid in pending_by_run):
                        any_waiting_for_leader = True
                    elif row["status"] != "running":
                        terminal_count += 1

            # Always surface pending Leader questions/approvals immediately, regardless of batch order.
            if any_waiting_for_leader:
                break
            if return_when == "any" and terminal_count > 0:
                break
            if terminal_count == len(target_run_ids):
                break
            rem = deadline - time.time()
            if rem <= 0:
                break
            with self._any_state_changed:
                self._any_state_changed.wait(timeout=min(0.25, rem))

        return {"runs": [self._build_run_snapshot(rid) for rid in target_run_ids]}

    def _select_run_turn(
        self,
        row: Dict[str, Any],
        parsed: Dict[str, Any],
        is_latest_run_for_thread: bool,
    ) -> Optional[Dict[str, Any]]:
        if row.get("turn_id") and parsed.get("target_turn"):
            return parsed["target_turn"]
        if is_latest_run_for_thread and not row.get("turn_id") and parsed.get("turns"):
            return parsed["turns"][-1]
        return None

    def _build_run_snapshot(self, run_id: str) -> Dict[str, Any]:
        row = self.ledger.get_run(run_id=run_id)
        if not row:
            return {"run_id": run_id, "status": "not_found"}

        latest_for_thread = self.ledger.get_run(thread_id=row["thread_id"])
        is_latest_run = bool(latest_for_thread and latest_for_thread["run_id"] == row["run_id"])
        meta = row.get("meta") or {}

        out: Dict[str, Any] = {
            "run_id": row["run_id"],
            "thread_id": row["thread_id"],
            "turn_id": row.get("turn_id"),
            "leader_task_id": row.get("leader_task_id"),
            "mode": row["mode"],
            "status": row["status"],
            "title": row.get("title"),
            "cwd": row["cwd"],
            "model": row.get("model"),
            "effort": row.get("effort"),
            "deep_link": row.get("deep_link") or thread_deep_link(row["thread_id"]),
            "final_message": row.get("last_message"),
            "error": row.get("error"),
            "plan": None,
        }
        if meta.get("warnings"):
            out["warnings"] = meta["warnings"]
        if meta.get("mode_switched_reason"):
            out["mode_switched_reason"] = meta["mode_switched_reason"]
        if meta.get("execution_timeout_seconds") is not None:
            out["execution_timeout_seconds"] = meta["execution_timeout_seconds"]

        # Surface pending callbacks scoped to this run (or thread only if this is the latest run).
        cbs = [
            c for c in self.ledger.list_callbacks(status="pending", limit=-1)
            if c["run_id"] == run_id or (is_latest_run and c["thread_id"] == row["thread_id"])
        ]
        if cbs:
            out["pending_callbacks"] = cbs
            has_blocking_cb = any(c["tool_name"] not in ASYNC_QUESTION_TOOLS for c in cbs)
            if row["status"] in ("running", "waiting_for_leader") or has_blocking_cb:
                out["status"] = "waiting_for_leader"
            else:
                out["unanswered_questions"] = [
                    c["request"] for c in cbs if c["tool_name"] in ASYNC_QUESTION_TOOLS
                ]
        elif row["status"] == "waiting_for_leader":
            out["pending_callbacks"] = []

        rp = row.get("rollout_path") or find_rollout_path(row["thread_id"])
        parsed = parse_rollout_summary(
            rp or "",
            max_turns=3,
            include_tool_outputs=False,
            target_turn_id=row.get("turn_id"),
        )
        out["plan"] = parsed.get("plan")
        matched_turn = self._select_run_turn(row, parsed, is_latest_run)

        if out["status"] in ("running", "timeout") and not self._find_active(run_id=run_id) and matched_turn:
            if matched_turn.get("status") in ("completed", "failed", "aborted"):
                out["status"] = matched_turn["status"]
                if matched_turn.get("final_message"):
                    out["final_message"] = matched_turn["final_message"]
                out["error"] = (
                    None
                    if out["status"] == "completed"
                    else (matched_turn.get("error") or matched_turn.get("abort_reason"))
                )
                self.ledger.update_run(
                    run_id,
                    status=out["status"],
                    turn_id=matched_turn.get("turn_id") or row.get("turn_id"),
                    last_message=out["final_message"],
                    error=out["error"],
                )

        if out["status"] in ("completed", "failed", "aborted"):
            if rp and parsed.get("exists"):
                out["turns_count"] = parsed.get("turns_count")
                out["thread_token_usage"] = parsed.get("thread_token_usage")
                if matched_turn:
                    out["turn_token_usage"] = matched_turn.get("token_usage")
                    out["token_usage"] = matched_turn.get("token_usage") or parsed.get("thread_token_usage")
                    if not out["final_message"] and matched_turn.get("final_message"):
                        out["final_message"] = matched_turn["final_message"]
                    if not out["error"] and matched_turn.get("error"):
                        out["error"] = matched_turn["error"]
                    out["tool_calls"] = matched_turn.get("tool_calls", [])
                    out["duration_ms"] = matched_turn.get("duration_ms")
                    if matched_turn.get("user_questions"):
                        out["user_questions"] = matched_turn["user_questions"]
                else:
                    out["token_usage"] = parsed.get("thread_token_usage")
            goal_row = read_thread_goal_db(row["thread_id"])
            if goal_row:
                out["goal"] = goal_row

        if out["status"] in ("failed", "aborted", "timeout", "cancelled", "interrupted") or out.get("error"):
            err_info = classify_error(out.get("error"), status=out["status"])
            if err_info["error_kind"]:
                out["error_kind"] = err_info["error_kind"]
                out["retryable"] = err_info["retryable"]
                out["recovery_hint"] = err_info["recovery_hint"]

        return out

    # ------------------------------------------------------------------
    # Status, results, history, goals, thread & project management
    # ------------------------------------------------------------------
    def status(
        self,
        run_id: Optional[str] = None,
        thread_id: Optional[str] = None,
        leader_task_id: Optional[str] = None,
        limit: int = 15,
    ) -> Dict[str, Any]:
        if run_id or thread_id:
            r = self.ledger.get_run(run_id=run_id, thread_id=thread_id)
            if not r:
                return {"found": False}
            snap = self._build_run_snapshot(r["run_id"])
            snap["pending_queue"] = has_pending_queue_items(r["thread_id"])
            return {"found": True, "run": snap}

        runs = self.ledger.list_runs(leader_task_id=leader_task_id, limit=limit)
        pending_cbs = self.ledger.list_callbacks(status="pending", limit=10)
        unacked_events = self.ledger.list_events(unacked_only=True, limit=20)
        return {
            "runs": [self._build_run_snapshot(r["run_id"]) for r in runs],
            "pending_callbacks": pending_cbs,
            "unacked_events_count": len(unacked_events),
        }

    def get_result(
        self,
        thread_id: Optional[str] = None,
        run_id: Optional[str] = None,
        include_tool_outputs: bool = False,
        max_turns: int = 5,
    ) -> Dict[str, Any]:
        row = self.ledger.get_run(run_id=run_id, thread_id=thread_id)
        tid = thread_id or (row["thread_id"] if row else None)
        if not tid:
            raise ValueError("Provide either `thread_id` or `run_id`.")

        db_meta = read_thread_db_metadata(tid) or {}
        rp = (row or {}).get("rollout_path") or db_meta.get("rollout_path") or find_rollout_path(tid)
        target_turn_id = (row or {}).get("turn_id") if run_id else None
        parsed = parse_rollout_summary(
            rp or "",
            max_turns=max_turns,
            include_tool_outputs=include_tool_outputs,
            target_turn_id=target_turn_id,
        )
        goal_row = read_thread_goal_db(tid)

        if run_id and row:
            latest_for_thread = self.ledger.get_run(thread_id=tid)
            is_latest_run = bool(latest_for_thread and latest_for_thread["run_id"] == row["run_id"])
            matched_turn = self._select_run_turn(row, parsed, is_latest_run)
            status = row.get("status") or (matched_turn.get("status") if matched_turn else "unknown")
            error = row.get("error") or (matched_turn.get("error") if matched_turn else None)
            if status == "completed" and error:
                status = "failed"
            # Never bleed a later turn's final answer into an earlier historical run_id.
            final_message = row.get("last_message") or (matched_turn.get("final_message") if matched_turn else None)
            turn_usage = matched_turn.get("token_usage") if matched_turn else None
            turns_out = [matched_turn] if matched_turn else []
            user_questions = matched_turn.get("user_questions", []) if matched_turn else []
        else:
            last_turn = parsed["turns"][-1] if parsed.get("turns") else None
            status = (row or {}).get("status") or (last_turn.get("status") if last_turn else ("completed" if parsed.get("final_message") else "unknown"))
            error = (row or {}).get("error") or (last_turn.get("error") if last_turn else None)
            if status == "completed" and error:
                status = "failed"
            final_message = (last_turn.get("final_message") if last_turn else None) or (row or {}).get("last_message") or parsed.get("final_message")
            turn_usage = parsed.get("turn_token_usage")
            turns_out = parsed.get("turns", [])
            user_questions = last_turn.get("user_questions", []) if last_turn else []

        out: Dict[str, Any] = {
            "thread_id": tid,
            "run_id": (row or {}).get("run_id"),
            "turn_id": (row or {}).get("turn_id"),
            "leader_task_id": (row or {}).get("leader_task_id"),
            "status": status,
            "error": error,
            "title": (row or {}).get("title") or db_meta.get("name") or db_meta.get("title"),
            "cwd": (row or {}).get("cwd") or db_meta.get("cwd"),
            "model": db_meta.get("model") or (row or {}).get("model"),
            "effort": db_meta.get("reasoning_effort") or (row or {}).get("effort"),
            "deep_link": thread_deep_link(tid),
            "final_message": final_message,
            "plan": parsed.get("plan"),
            "turns_count": parsed.get("turns_count", 0),
            "turns": turns_out,
            "token_usage": turn_usage if (run_id and turn_usage) else parsed.get("thread_token_usage"),
            "turn_token_usage": turn_usage,
            "thread_token_usage": parsed.get("thread_token_usage"),
            "goal": goal_row,
        }
        if user_questions:
            out["user_questions"] = user_questions
        if status in ("failed", "aborted", "timeout", "cancelled", "interrupted") or error:
            err_info = classify_error(error, status=status)
            if err_info["error_kind"]:
                out["error_kind"] = err_info["error_kind"]
                out["retryable"] = err_info["retryable"]
                out["recovery_hint"] = err_info["recovery_hint"]
        return out

    def list_threads(
        self,
        cwd: Optional[str] = None,
        leader_only: bool = True,
        leader_task_id: Optional[str] = None,
        search_term: Optional[str] = None,
        archived: Optional[bool] = None,
        limit: int = 20,
    ) -> Dict[str, Any]:
        if leader_only or leader_task_id:
            runs = self.ledger.list_runs(leader_task_id=leader_task_id, cwd=cwd, limit=limit)
            if search_term:
                st = search_term.lower()
                runs = [r for r in runs if st in (r.get("title") or "").lower() or st in (r.get("last_message") or "").lower()]
            return {"source": "leader_ledger", "threads": runs}

        params: Dict[str, Any] = {"limit": limit}
        if cwd:
            params["cwd"] = cwd
        if search_term:
            params["searchTerm"] = search_term
        if archived is not None:
            params["archived"] = archived

        res = call_control_rpc(lambda rpc: rpc.request("thread/list", params))
        items = []
        for t in res.get("data", []):
            items.append(
                {
                    "thread_id": t.get("id"),
                    "name": t.get("name"),
                    "preview": (t.get("preview") or "")[:160],
                    "cwd": t.get("cwd"),
                    "model": t.get("model"),
                    "effort": t.get("reasoningEffort"),
                    "source": t.get("source"),
                    "originator": t.get("originator"),
                    "project_id": t.get("projectId"),
                    "status": (t.get("status") or {}).get("type"),
                    "updated_at": t.get("updatedAt"),
                    "deep_link": thread_deep_link(t.get("id", "")),
                }
            )
        return {"source": "codex_store", "threads": items}

    def read_thread(
        self,
        thread_id: str,
        max_turns: int = 20,
        include_tool_outputs: bool = False,
    ) -> Dict[str, Any]:
        return self.get_result(
            thread_id=thread_id,
            include_tool_outputs=include_tool_outputs,
            max_turns=max_turns,
        )

    def manage_goal(
        self,
        thread_id: str,
        action: str = "get",
        objective: Optional[str] = None,
        token_budget: Optional[int] = None,
        open_desktop: bool = False,
    ) -> Dict[str, Any]:
        if action == "get":
            db_goal = read_thread_goal_db(thread_id)
            if db_goal:
                return {"thread_id": thread_id, "goal": db_goal}
            res = call_control_rpc(lambda rpc: rpc.request("thread/goal/get", {"threadId": thread_id}))
            return {"thread_id": thread_id, "goal": res.get("goal")}

        if action == "clear":
            res = call_control_rpc(
                lambda rpc: rpc.request("thread/goal/clear", {"threadId": thread_id, "origin": "user"}),
                prefer_daemon=False,
            )
            return {"thread_id": thread_id, "cleared": True, "result": res}

        status_map = {"set": "active", "resume": "active", "pause": "paused"}
        if action not in status_map:
            raise ValueError(f"Unsupported goal action: {action}. Use get|set|pause|resume|clear.")

        params: Dict[str, Any] = {
            "threadId": thread_id,
            "origin": "user",
            "status": status_map[action],
        }
        if objective:
            params["objective"] = objective[:4000]
        if token_budget is not None:
            params["tokenBudget"] = int(token_budget)

        # Use short-lived stdio so writer lock is immediately released for Desktop
        res = call_control_rpc(
            lambda rpc: rpc.request("thread/goal/set", params),
            prefer_daemon=False,
        )
        if open_desktop:
            open_deep_link(thread_deep_link(thread_id))
        return {"thread_id": thread_id, "goal": res.get("goal"), "deep_link": thread_deep_link(thread_id)}

    def manage_thread(
        self,
        thread_id: str,
        action: str,
        name: Optional[str] = None,
        last_turn_id: Optional[str] = None,
        section_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        if action == "open_desktop":
            url = thread_deep_link(thread_id)
            return {"thread_id": thread_id, "deep_link": url, "opened": open_deep_link(url)}
        if action == "rename":
            if not name:
                raise ValueError("`name` is required for rename.")
            call_control_rpc(lambda rpc: rpc.request("thread/name/set", {"threadId": thread_id, "name": name}))
            r = self.ledger.get_run(thread_id=thread_id)
            if r:
                self.ledger.update_run(r["run_id"], title=name)
            return {"thread_id": thread_id, "name": name}
        if action == "archive":
            call_control_rpc(lambda rpc: rpc.request("thread/archive", {"threadId": thread_id}))
            return {"thread_id": thread_id, "archived": True}
        if action == "unarchive":
            res = call_control_rpc(lambda rpc: rpc.request("thread/unarchive", {"threadId": thread_id}))
            return {"thread_id": thread_id, "unarchived": True, "thread": res.get("thread")}
        if action == "delete":
            call_control_rpc(lambda rpc: rpc.request("thread/delete", {"threadId": thread_id}))
            return {"thread_id": thread_id, "deleted": True}
        if action == "fork":
            params: Dict[str, Any] = {"threadId": thread_id, "excludeTurns": True}
            if last_turn_id:
                params["lastTurnId"] = last_turn_id
            res = call_control_rpc(lambda rpc: rpc.request("thread/fork", params), prefer_daemon=False)
            new_tid = (res.get("thread") or {}).get("id")
            return {"source_thread_id": thread_id, "new_thread_id": new_tid, "deep_link": thread_deep_link(new_tid or "")}
        if action == "revert":
            if not last_turn_id:
                raise ValueError("`last_turn_id` is required for revert.")
            res = call_control_rpc(
                lambda rpc: rpc.request("thread/revert", {"threadId": thread_id, "turnId": last_turn_id}),
                prefer_daemon=False,
            )
            return {"thread_id": thread_id, "reverted": True, "result": res}
        if action == "move_section":
            res = call_control_rpc(
                lambda rpc: rpc.request("thread/section/move", {"threadId": thread_id, "sectionId": section_id})
            )
            return {"thread_id": thread_id, "section_id": section_id, "result": res}
        raise ValueError(f"Unsupported manage_thread action: {action}")

    def projects(
        self,
        action: str = "list",
        project_id: Optional[str] = None,
        name: Optional[str] = None,
        roots: Optional[List[str]] = None,
        before_project_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        if action == "list":
            res = call_control_rpc(lambda rpc: rpc.request("project/list", {}))
            return {"projects": res.get("data", [])}
        if action == "read":
            if not project_id:
                raise ValueError("`project_id` is required for read.")
            return call_control_rpc(lambda rpc: rpc.request("project/read", {"projectId": project_id}))
        if action == "create":
            if not name or not roots:
                raise ValueError("`name` and `roots` (list of absolute paths) are required for create.")
            root_objs = [{"path": str(os.path.abspath(os.path.expanduser(p)))} for p in roots]
            return call_control_rpc(
                lambda rpc: rpc.request(
                    "project/create",
                    {
                        "idempotencyKey": f"cb_{uuid.uuid4().hex}",
                        "name": name,
                        "roots": root_objs,
                    },
                )
            )
        if action == "update":
            if not project_id:
                raise ValueError("`project_id` is required for update.")
            params: Dict[str, Any] = {"projectId": project_id}
            if name is not None:
                params["name"] = name
            if roots is not None:
                params["roots"] = [{"path": str(os.path.abspath(os.path.expanduser(p)))} for p in roots]
            return call_control_rpc(lambda rpc: rpc.request("project/update", params))
        if action == "delete":
            if not project_id:
                raise ValueError("`project_id` is required for delete.")
            return call_control_rpc(lambda rpc: rpc.request("project/delete", {"projectId": project_id}))
        if action == "move":
            if not project_id:
                raise ValueError("`project_id` is required for move.")
            return call_control_rpc(
                lambda rpc: rpc.request(
                    "project/move",
                    {"projectId": project_id, "beforeProjectId": before_project_id},
                )
            )
        raise ValueError(f"Unsupported projects action: {action}")

    def events(
        self,
        thread_id: Optional[str] = None,
        event_type: Optional[str] = None,
        since_id: Optional[int] = None,
        unacked_only: bool = True,
        ack: bool = False,
        limit: int = 30,
    ) -> Dict[str, Any]:
        evs = self.ledger.list_events(
            thread_id=thread_id,
            event_type=event_type,
            since_id=since_id,
            unacked_only=unacked_only,
            limit=limit,
        )
        if ack and evs:
            self.ledger.ack_events([e["id"] for e in evs])
        cbs = self.ledger.list_callbacks(status="pending", limit=10)
        return {"events": evs, "pending_callbacks": cbs}
