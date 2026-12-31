# `codex-bridge` MCP Tools Reference

All 15 tools exposed by `codex-bridge-mcp`:

| Tool | Purpose | Key Parameters |
| :--- | :--- | :--- |
| `codex_capabilities` | Inspect local models, reasoning efforts, permission profiles, and hooks | `cwd?`, `include_hidden_models?` |
| `codex_run` | Start a new Codex thread & task | `cwd`, `prompt?`, `mode` (`desktop_live`\|`headless_rpc`), `model?`, `effort?`, `sandbox?`, `permissions?`, `approval_policy?`, `approvals_reviewer?`, `trust_project?` (default `true`), `collaboration_mode?`, `approved_plan?`, `leader_approval?`, `goal?`, `goal_token_budget?`, `title?`, `leader_task_id?`, `output_schema?`, `enable_ask_leader?`, `open_desktop?`, `wait?`, `timeout_seconds?`, `execution_timeout_seconds?`, `developer_instructions?` |
| `codex_send` | Continue an existing thread | `thread_id`, `prompt`, `mode` (`auto`\|`desktop_live`\|`headless_rpc`), `model?`, `effort?`, `sandbox?`, `approval_policy?`, `approvals_reviewer?`, `collaboration_mode?`, `leader_approval?`, `output_schema?`, `open_desktop?`, `wait?`, `timeout_seconds?`, `execution_timeout_seconds?` |
| `codex_goal` | Manage `/goal` state on a thread | `thread_id`, `action` (`get`\|`set`\|`pause`\|`resume`\|`clear`), `objective?`, `token_budget?`, `open_desktop?` |
| `codex_steer` | Steer an active `headless_rpc` turn mid-flight | `message`, `run_id?`, `thread_id?` |
| `codex_interrupt` | Interrupt an active turn (`headless_rpc` sends real `turn/interrupt`; `desktop_live` stops local tailer only) | `run_id?`, `thread_id?` |
| `codex_status` | Inspect active/recent Leader runs, pending callbacks/questions, unacked Hook count | `run_id?`, `thread_id?`, `leader_task_id?`, `limit?` |
| `codex_wait` | Wait concurrently for async runs/threads; wakes immediately on any `waiting_for_leader` question/approval | `run_ids?`, `thread_ids?`, `timeout_seconds?` (default `120`, keep `<=150`), `return_when?` (`all`\|`any`) |
| `codex_get_result` | Read-only Leader summary scoped to `run_id` (exact turn) or `thread_id` (latest turn), with `turn_token_usage`, `thread_token_usage` (`uncached_input_tokens`), and structured failure fields (`error_kind`, `retryable`, `recovery_hint`) | `thread_id?`, `run_id?`, `include_tool_outputs?`, `max_turns?` |
| `codex_list_threads` | List Leader ledger threads (`leader_only=true`) or all Codex threads | `cwd?`, `leader_only?`, `leader_task_id?`, `search_term?`, `archived?`, `limit?` |
| `codex_read_thread` | Read-only multi-turn trajectory inspection | `thread_id`, `max_turns?`, `include_tool_outputs?` |
| `codex_manage_thread` | Open in Desktop, rename, archive, unarchive, delete, fork, revert, section move | `thread_id`, `action`, `name?`, `last_turn_id?`, `section_id?` |
| `codex_projects` | Manage Codex Desktop projects | `action` (`list`\|`read`\|`create`\|`update`\|`delete`\|`move`), `project_id?`, `name?`, `roots?`, `before_project_id?` |
| `codex_events` | Poll Codex Hook events (`Stop`, `PermissionRequest`, `PostToolUse`, `SessionEnd`, `Interrupt`), `user_question_requested`, & pending callbacks | `thread_id?`, `event_type?`, `since_id?`, `unacked_only?`, `ack?`, `limit?` |
| `codex_reply_callback` | Reply to a pending `ask_leader`, `request_user_input_async`, `requestUserInput`, or approval callback | `callback_id`, `answer`, `answers?`, `success?`, `decision?`, `wait?`, `timeout_seconds?` |

## Timeout & Execution Lifetime Semantics

- `timeout_seconds` on `codex_run` / `codex_send` / `codex_wait` / `codex_reply_callback` controls **synchronous waiting only**. Keep `codex_wait(timeout_seconds=...)` at `60–150s` so MCP clients with a 3-minute per-call limit never time out.
- Background worker execution (`headless_rpc`) and rollout monitoring (`desktop_live`) are decoupled and default to `max(timeout_seconds, 3600s)`. Pass `execution_timeout_seconds` only if you intentionally want a shorter or longer worker lifetime.
- When `codex_run` or `codex_send` auto-switches from `desktop_live` to `headless_rpc`, the response includes `mode_switched_reason` and `execution_timeout_seconds`.
- When a run fails, aborts, or times out, `codex_wait`, `codex_status`, and `codex_get_result` expose `error_kind` (`policy_block` | `writer_lock` | `rate_limit` | `execution_timeout` | `interrupted` | `transient_network` | `runtime_error`), `retryable`, and `recovery_hint`.

## Plan Mode and Leader Approval

Use `codex_run(..., collaboration_mode="plan")` to plan; results expose the latest `plan` text. Start implementation with `approved_plan="<approved Markdown>"` and `collaboration_mode="default"`, or switch an existing thread with `codex_send(..., collaboration_mode="default")` (`auto` mode selects `headless_rpc`).

Set `leader_approval=True` on `codex_run` or `codex_send` in **either** `desktop_live` or `headless_rpc` (CLI: `--leader-approval`). This changes an unset or `never` approval policy to `on-request` and forces reviewer `user`. On `waiting_for_leader`, inspect `pending_callbacks`, then call `codex_reply_callback(callback_id=..., answer=..., decision="accept", wait=False)`. Decisions: `accept`, `acceptForSession`, `decline`, `cancel`.

## CLI Equivalent (For Non-MCP Agents)

```bash
codex-bridge capabilities
codex-bridge run --cwd /path/to/project --model gpt-6.3-astra --effort high --no-wait --prompt "..."
codex-bridge send --thread <THREAD_ID> --no-wait --prompt "..."
codex-bridge result --thread <THREAD_ID>
codex-bridge threads --cwd /path/to/project
codex-bridge projects list
codex-bridge events --ack
```
