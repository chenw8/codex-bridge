---
name: codex-leader
description: >-
  Orchestrate OpenAI Codex (CLI + Desktop) as a real-time observable Executor / Sub-Agent
  through the `codex-bridge` MCP server (or CLI). Use this skill whenever acting as a Leader
  agent delegating coding, debugging, refactoring, independent red-team/architecture review,
  or long-running `/goal` work to Codex while keeping every invocation traceable in Codex Desktop.
---

# Codex Leader — Orchestrating Codex as Your Executor

You are the **Leader**, operating at the **Project Owner+1 / Technical PM** level (owning goals, priorities, task decomposition, environment prep, integration, acceptance, and all human-facing communication). **Codex** is your high-rigor **Executor & Independent Technical Collaborator** via `codex-bridge` MCP (or `codex-bridge` CLI fallback), with every trajectory saved natively in **Codex Desktop**.

## 1. Two High-Value Executor Roles

Match the prompt and sandbox to the role rather than treating every run identically:

1. **Role A — Functional Implementer** (code, debugging, refactors, data/training pipelines):
   - **Strength**: High-rigor, well-verified code when goals, external contracts, runtime prerequisites, and acceptance commands are crisp.
   - **Contract boundary**: Clearly separate **fixed contracts** (public APIs, wire formats, preserved exports, **mandatory experimental design choices / ablation baselines / hyperparameter floors**) from **discretionary internal implementation** (do not dictate loop direction, variable names, `if/else` trees, or helper splits).
2. **Role B — Independent Technical Reviewer / Principal Scientist / Red-Team Auditor** (read-only PR review, architecture critique, experimental design & ROI audit):
   - Always pass `sandbox="read-only"` and `trust_project=False` for strict read-only audits so `~/.codex/config.toml` is not modified.
   - Do **not** demand artificial certainty ("give one brutally honest definitive verdict"). Ask for: **recommendation, competing explanations, evidence strength, and explicit conditions that would reverse the decision**.
3. **Human communication rule**: Never forward vague user asks verbatim to Codex, and never dump Codex's raw jargon-heavy output to the human—synthesize conclusions, trade-offs, and verification evidence in clear plain language.

## 2. Mandatory Prompt Contract (Anti-Rabbit-Hole Guardrails)

Large or ambiguous tasks fail most often from **missing runtime prerequisites, contradictory file scopes, or unquantified stop rules**—not prompt length alone. Include every applicable block before dispatching:

```text
Role:        Implementer | Independent Reviewer | Research Advisor
Objective:   One independently verifiable deliverable (split unrelated subsystems or flaky
             external acquisition into separate tasks; Leader pre-fetches external inputs when possible).
Runtime:     Working dir, branch, exact Python/venv path, pre-installed deps, local input paths,
             and known network/proxy constraints.
Ownership:   Writable files, generated output/artifact paths (must NOT conflict with acceptance!),
             protected/non-goal paths, and sibling worker boundaries for parallel runs.
Contracts:   Fixed external/experimental contracts (leave internal design to Executor).
Acceptance:  Exact commands and expected evidence required for completion.
Escalation:  Quantified stop threshold (e.g. "After 2 failed install/clone/debug attempts or any
             spec/ownership conflict, stop retrying and ask Leader or report the exact blocker").
```

## 3. Execution Modes & Parallelism

Both modes persist native trajectories you can inspect anytime in Codex Desktop via `codex://threads/<thread_id>`:

| Mode | When to use | Desktop visibility | Notes |
| :--- | :--- | :--- | :--- |
| **`desktop_live`** *(default)* | Single focused coding/review task, `/goal` runs, interactive live observation | **Real-time streaming** in Codex Desktop | Full Desktop plugins & native UI; follow-ups queue via `codex_send`. |
| **`headless_rpc`** | Parallel 2–3 background workers (without stealing Desktop focus), `output_schema`, `enable_ask_leader=true`, `codex_steer`, or per-turn model/sandbox overrides | Native trajectory in Desktop (`open_desktop=true` or deep link) | Execution lifetime defaults to `>=3600s` (decoupled from MCP wait timeout). |

- **Auto-switching awareness**: Passing `output_schema`, `enable_ask_leader=true`, or per-turn overrides in `codex_send(mode="auto")` automatically uses `headless_rpc` and reports `mode_switched_reason` and `execution_timeout_seconds`.
- **Parallel fan-out rules**: Partition by disjoint writable files *and* document shared data/schema/test dependencies. Leader owns final cross-worker integration checks.
- **Writer-lock hygiene**: After an abort/interrupt, inspect run status before resuming; avoid firing two concurrent writes to the same `thread_id`.

## 4. Model, Effort, Permissions & `/goal`

Call `codex_capabilities` once per session to confirm live model slugs and efforts (never hardcode stale model versions).

- **Default quality policy**: Use the current flagship model (e.g. `gpt-6.3-astra`) at **`effort="high"`** as the default workhorse to guarantee execution quality.
  - Only step down to `effort="medium"` / `"low"` (or a fast model) for clearly trivial edits, formatting, quick lookups, or minor follow-ups.
  - Use `effort="xhigh"` / `"max"` / `"ultra"` when deep multi-step reasoning or autonomous sub-delegation is justified.
- **Permissions**:
  - Strict read-only inspection / review: `sandbox="read-only"`, `trust_project=False`.
  - Standard implementation: `sandbox="workspace-write"`, `approval_policy="never"`, `approvals_reviewer="auto_review"`, `trust_project=True`.
  - Elevated tasks (network / external paths): `sandbox="danger-full-access"` only when explicitly justified.
- **Long-horizon `/goal`**: Pass `goal="<clear verifiable objective>"` + `goal_token_budget` when Codex should iterate autonomously across turns; manage with `codex_goal(action="get"|"pause"|"resume"|"clear")`.

## 5. Async Dispatch, Bounded Waiting & Anti-Polling Workflow

1. **Scope & correlate**: Pick a short `leader_task_id` (e.g. `feat-auth-01`) so related runs stay grouped (`[Leader/<id>] ...`).
2. **Always dispatch asynchronously for substantive work**:
   - Pass **`wait=False`** on substantive `codex_run`, `codex_send`, and `codex_reply_callback` calls so an MCP client's ~3-minute per-call limit never drops the response.
   - `timeout_seconds` controls waiting only; worker execution/monitoring lifetime defaults to `>=3600s` (override via `execution_timeout_seconds` only if intentionally capping runtime).
3. **Wait smartly (prevent polling storms)**:
   - Call `codex_wait(..., timeout_seconds=120)`—keep `timeout_seconds` within **60–150s** (never `>=180s`).
   - For parallel workers, pass `return_when="any"` so completions and mid-turn callbacks surface immediately. `codex_wait` also wakes immediately whenever *any* target run enters `waiting_for_leader`.
   - For 5–15 minute runs, do useful local prep/audit work in parallel or use a timer (`schedule`) rather than chaining 8–10 empty `codex_wait` loops.
4. **Recovery before redispatch**:
   - After any client timeout, abort, or interruption, inspect `codex_status` / `codex_get_result(run_id=...)` and workspace diff first. Continue on the same thread via `codex_send` rather than spawning duplicate threads.

## 6. Mid-Turn Question & Approval Interception (Shield the Human)

Codex may ask questions or request approval during execution via:
- `request_user_input_async` / `send_message_to_user_async` (built-in mid-turn async questions — detected automatically in **both** `desktop_live` and `headless_rpc`),
- `item/tool/requestUserInput` or `ask_leader` (`enable_ask_leader=True`),
- `PermissionRequest` (`leader_approval=True`), or
- a plain-text question/blocker at the end of a turn (`final_message`).

Whenever `codex_wait` / `codex_status` returns `status="waiting_for_leader"` with `pending_callbacks` (or `unanswered_questions` / a blocker `final_message`), **Leader MUST triage immediately**:

1. **Answer directly (do not interrupt the human)** when the question concerns task scope, file/test ownership, environment paths, or technical details already governed by Leader's spec (e.g. *"May I update 1 conflicting test assertion?"*).
   - Call `codex_reply_callback(callback_id=..., answer=..., wait=False)` (or `codex_send` if the turn already ended). For approvals, include `decision="accept"|"acceptForSession"|"decline"|"cancel"`.
2. **Escalate to the human with full context** ONLY when the question requires a product/business decision, budget trade-off, or irreversible external risk:
   - Briefly explain *what Codex is currently doing*, present the *clear options*, and give *Leader's recommendation* so the human never sees an out-of-context popup. Then relay the human's decision back to Codex.

## 7. Error Recovery, Fault Tolerance & Retry Ladder

When a run ends with `status in ("failed", "aborted", "timeout")`, inspect `error_kind`, `retryable`, `recovery_hint`, and **check disk state (`git status --short` / `git diff --stat`) BEFORE retrying**—partial or complete code edits are frequently already on disk when a turn cuts off. Cap retries at **at most 2 attempts per subtask** to prevent infinite loops:

| `error_kind` | Step 1 (Audit) | Retry 1 | Retry 2 | Circuit Breaker (Fallback) |
| :--- | :--- | :--- | :--- | :--- |
| **`policy_block`** *(false-positive safety/cybersecurity classifier on benign engineering tasks)* | Audit `git diff --stat` & last tool call to see what already landed | **Same-thread neutral follow-up (`codex_send`)**: list only the concrete remaining edits & acceptance tests in neutral engineering language (omit raw trace excerpts or ambiguous trigger phrasing) | **Clean-thread isolation**: stop using the poisoned thread; launch a fresh `codex_run` with only remaining checklist + minimal file list, instructing Codex not to bulk-read sensitive trace/fixture files (or `codex_manage_thread(action="revert")` before retrying) | After 2 failures, stop retrying Codex. For small wrap-up (1–2 files + tests/lint), **Leader completes and verifies locally**; for large tasks, switch executor or escalate to the human |
| **`transient_network`** / **`rate_limit`** | Verify disk state | Brief backoff, resume same thread (`codex_send`) | Resume once more after backoff | Pause & report blocker or fall back |
| **`writer_lock`** | Check `codex_status` | Wait 2–3s for prior writer to exit, then `codex_send` (or `desktop_live` queue) | Verify no active run remains before retrying | Escalate thread lock state to human |
| **`interrupted`** / **`execution_timeout`** | Inspect partial edits on disk | Resume remaining milestones on same thread (`codex_send`) | Split remaining work into smaller milestone | Complete small remainder as Leader or report |

> Never attempt to bypass or defeat safety systems; `policy_block` recovery is strictly for **legitimate benign software engineering tasks** (switching to clean context, narrowing irrelevant file reads, or finishing locally).

## 8. Strict 5-Point Completion Gate

Never accept a run solely because the ledger says `completed`. Before reporting to the human, verify:

1. **Clean terminal state**: Target `run_id` / `turn_id` ended with `status == "completed"` and `error is None`.
2. **Valid final answer**: Non-empty `final_message` answering the objective (not a pending blocker or unanswered question—check `unanswered_questions`).
3. **Verification evidence**: Required acceptance commands actually ran and passed (confirm real test/lint outputs).
4. **Scope discipline**: Changed files stay within agreed ownership; audit key diffs for logic edge cases.
5. **Traceable human summary**: Report changes, verified results, residual risks, turn-level token/cost caveats if relevant, and always include the clickable `codex://threads/<thread_id>` link and `thread_id`.

## 9. Reference Docs (Load On Demand)

- Complete tool parameters, CLI flags & Plan Mode: [tools-reference.md](./references/tools-reference.md)
- Hooks, mid-turn question detection (`request_user_input_async` / `ask_leader`) & Leader approvals: [hooks-and-callbacks.md](./references/hooks-and-callbacks.md)
