# Bidirectional Linkage: Mid-Turn Questions, Hooks & Leader Approvals

`codex-bridge` gives the Leader four complementary mechanisms to intercept Codex questions, approvals, and lifecycle events without dropping context on the human:

## 1. Automatic Mid-Turn Question Detection (`desktop_live` & `headless_rpc`)

Modern Codex models (e.g. `gpt-6.3-astra`) can invoke built-in mid-turn tools such as `request_user_input_async` and `send_message_to_user_async` to ask questions during ongoing work.

1. `codex-bridge` monitors rollout items (`desktop_live`) and RPC `item/completed` notifications (`headless_rpc`) in real time.
2. When Codex emits an async question or attention message, `codex-bridge` immediately:
   - Creates a pending callback (`tool_name="request_user_input_async"` or `"send_message_to_user_async"`) containing `questions` (titles + options) and `text`.
   - Records a `user_question_requested` event in SQLite.
   - Wakes any active `codex_wait` call immediately with `status="waiting_for_leader"` and `pending_callbacks`.
3. Leader answers via `codex_reply_callback(callback_id="cb_...", answer="...", wait=False)`:
   - In `headless_rpc`, the answer is injected mid-turn via `turn/steer` (`delivered_via="rpc_turn_steer"`).
   - In `desktop_live`, the bridge attempts daemon `turn/steer` and falls back cleanly to `codex queue` (`delivered_via="codex_queue"`).
   - If the turn already finished before Leader replied, the run snapshot surfaces `unanswered_questions` alongside the terminal status so Leader can follow up with `codex_send`.

## 2. Synchronous Mid-Turn Callbacks (`headless_rpc`)

- **`ask_leader` dynamic tool** (`enable_ask_leader=True` on `codex_run`):
  - Codex pauses mid-turn on `item/tool/call`, and `codex_wait` wakes immediately with `status="waiting_for_leader"`.
  - Leader replies with `codex_reply_callback(callback_id="cb_...", answer="Use TOML.", wait=False)` and Codex resumes inline.
- **Native `item/tool/requestUserInput`**:
  - Also pauses mid-turn as a `waiting_for_leader` callback.
  - Leader replies with `answer="..."` (automatically mapped to each `question.id`) or structured `answers={"q_id": "choice"}` for multi-question prompts.

## 3. Leader Approval Routing (`leader_approval=True`, Both Modes)

Enable `leader_approval=True` on `codex_run` or `codex_send`:
- In `headless_rpc`, RPC approval requests pause until `codex_reply_callback(..., decision="accept"|"acceptForSession"|"decline"|"cancel")`.
- In `desktop_live`, the `PermissionRequest` hook writes a SQLite callback and waits synchronously up to 110 seconds (`CODEX_BRIDGE_APPROVAL_TIMEOUT`, within its 120-second hook timeout). If Leader does not reply in time, the hook returns `{}` and falls back to normal Desktop human approval.
- Keep `codex_wait` timeouts short (`<=90s`) when `leader_approval=True` is active in `desktop_live` so you reply well inside the 110-second window.

## 4. Codex Lifecycle Hooks (Telemetry & Polling)

Installed into `~/.codex/hooks.json` via `python3 install.py --target codex-hooks`.
Hooks write structured records to `~/.codex-bridge/ledger.sqlite` and `~/.codex-bridge/events.jsonl`—note that hooks **persist telemetry that Leader reads via `codex_events` / `codex_status` / `codex_wait`**; they do not push unsolicited messages into an idle Leader turn.

| Hook Event | Trigger | Behavior |
| :--- | :--- | :--- |
| `Stop` | Codex finishes a turn | Persists `last_assistant_message`; if `~/.codex-bridge/stop_directives/<thread_id>.json` contains `{"reason": "..."}`, consumes it once to instruct Codex to continue (`{"decision":"block","reason":"..."}`). |
| `PermissionRequest` | Codex requests approval | Non-blocking event by default; blocks for Leader decision when `leader_approval=True`. |
| `PostToolUse` (`async: true`) | After `Bash` or `apply_patch` | Non-blocking background trajectory telemetry. |
| `SessionEnd` / `Interrupt` | Thread ends or turn interrupted | Lifecycle termination telemetry. |

> **First-time trust**: Non-managed hooks in `~/.codex/hooks.json` are hash-verified by Codex. After installing or editing `hooks.json`, run `/hooks` once inside Codex CLI/Desktop and trust the `codex-bridge` hooks.
